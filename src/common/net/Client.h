#pragma once

#include <folly/concurrency/AtomicSharedPtr.h>
#include <mutex>
#include <optional>

#include "common/net/ConnectionProbe.h"
#include "common/net/IOWorker.h"
#include "common/net/Processor.h"
#include "common/net/RDMAControl.h"
#include "common/net/RDMAPull.h"
#include "common/net/RequestStatus.h"
#include "common/net/ThreadPoolGroup.h"
#include "common/net/ib/IBDevice.h"
#include "common/serde/ClientContext.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Result.h"

namespace hf3fs::net {

// 文件系统等上层客户端通过此对象共享连接池、反向 RPC 服务和后台探测任务。
class Client {
 public:
  // 汇集网络组件配置和每次创建 RPC 调用时可覆盖的默认选项。
  struct Config : public ConfigBase<Config> {
    // 分别为请求处理、收发、后台任务和建连配置执行资源。
    CONFIG_OBJ(thread_pool, ThreadPoolGroup::Config);
    // 配置客户端接收消息时的解包、请求准入和访问控制。
    CONFIG_OBJ(processor, Processor::Config);
    // 控制事件循环和出站连接管理器的收发行为。
    CONFIG_OBJ(io_worker, IOWorker::Config);
    // 只调整本客户端对已有出站 RDMA 连接的主动检查。
    CONFIG_OBJ(connection_probe, ConnectionProbe::Config);
    // 配置传输许可和节点共享限流，策略变化还会触发请求选项刷新。
    CONFIG_OBJ(rdma_control, RDMAControlImpl::Config);
    // 为反向拉取服务提供接收端参数。
    CONFIG_OBJ(rdma_pull, RDMAPullConfig);
    // 经工作器发送时，取连接和交付写项后等响应各有一份完整预算。
    CONFIG_HOT_UPDATED_ITEM(default_timeout, kClientRequestDefaultTimeout);
    // 非零时按 RPC 总耗时判断是否记录慢请求。
    CONFIG_HOT_UPDATED_ITEM(default_log_long_running_threshold, kClientRequestLogLongRunningThreshold);
    // 限制写队列可将同一请求取出重发的次数，不重试已返回的业务错误。
    CONFIG_HOT_UPDATED_ITEM(default_send_retry_times, kDefaultMaxRetryTimes, ConfigCheckers::checkPositive);
    // 压缩级别为零时客户端不设置请求压缩标志。
    CONFIG_HOT_UPDATED_ITEM(default_compression_level, 0u);
    // 启用压缩后，发送端按序列化缓冲区容量判断是否达到本地压缩门槛。
    CONFIG_HOT_UPDATED_ITEM(default_compression_threshold, 128_KB);
    // When compression is enabled, ask servers to compress only the response payload instead of the
    // whole message packet (see serde::EssentialFlags::CompressPayload). This lets servers cache the
    // compressed payload bytes (e.g. mgmtd's routing info) instead of compressing every response.
    // Old servers ignore the flag and fall back to whole-packet compression.
    // 压缩级别非零时才请求服务端仅压缩响应载荷，便于复用相同的压缩内容。
    CONFIG_HOT_UPDATED_ITEM(default_compress_payload_only, false);
    // 显式要求对端执行 RDMA 控制，节点共享限流也可独立触发该要求。
    CONFIG_HOT_UPDATED_ITEM(enable_rdma_control, false);
    // 创建上下文时把端点内各地址转为 TCP，已建上下文保留原地址。
    CONFIG_HOT_UPDATED_ITEM(force_use_tcp, false);
    // 开启后客户端采集调用时间戳并在获得响应时间信息时上报指标。
    CONFIG_HOT_UPDATED_ITEM(default_report_metrics, false);
  };

  // 构造收发依赖并启动设备事件检查，服务注册和事件循环留给 start。
  explicit Client(const Config &config,
                  const std::string &name = "Cli",
                  uint32_t bgExecutorShards = 1,
                  bool bindBgNuma = false)
      // 各组件持续借用配置，调用方需让配置覆盖客户端生命周期。
      : config_(config),
        // 创建供反向服务和拉取接收端共享的 RDMA 控制对象。
        rdmaControl_(std::make_shared<RDMAControlImpl>(config_.rdma_control())),
        // 接收端复用同一控制对象，避免另建一套传输限制。
        rdmaPullReceiver_(std::make_shared<RDMAPullReceiver>(config_.rdma_pull(), rdmaControl_)),
        // 名称用于线程前缀，分片数和 NUMA 绑定参数传给后台执行器组。
        tpg_(name, config_.thread_pool(), bgExecutorShards, bindBgNuma),
        // 处理器在处理线程池上按服务表分派收到的请求。
        processor_(serdeServices_, tpg_.procThreadPool(), config_.processor()),
        // 收发任务和建连任务使用各自的执行器，入站消息交给同一处理器。
        ioWorker_(processor_, tpg_.ioThreadPool(), tpg_.connThreadPool(), config_.io_worker()),
        // 探测器借用已有工作线程和连接池，不单独建立探测连接。
        connectionProbe_(ioWorker_, config_.connection_probe()),
        // 客户端默认配置变动时重新发布整组请求选项。
        clientConfigGuard_(config_.addCallbackGuard([this] { updateDefaultOptions(); })),
        // 子配置单独热更新也可能改变是否需要在请求中设置 RDMA 控制标志。
        rdmaConfigGuard_(config_.rdma_control().addCallbackGuard([this] { updateDefaultOptions(); })) {
    // 在首次取用上下文前用实际配置替换初始默认值。
    updateDefaultOptions();
    // 将设备检查绑定到客户端取消源，保留完成句柄供停机等待。
    future_ = co_withCancellation(cancel_.getToken(), checkIBDeviceFatalEvent())
                  // 选择后台执行器，轮询期间无需占用收发线程。
                  .scheduleOn(&tpg_.bgThreadPool().randomPick())
                  // 构造阶段即开始检查，即使后续启动失败也需要取消。
                  .start();
  }
  // 析构时收回后台任务，包括只完成部分启动步骤的情况。
  ~Client() { stopAndJoin(); }

  // 启动报错时直接返回，已注册的服务仍在表中，原实例再次启动可能遇到重复服务号。
  Result<Void> start(const std::string &name = "Cli") {
    // 先初始化限流器，若要求节点共享且初始化失败则把错误交还调用方。
    RETURN_AND_LOG_ON_ERROR(rdmaControl_->start());
    // 初始化后共享限流是否就绪可能变化，需重新计算请求标志。
    updateDefaultOptions();
    // 白名单首载失败不阻断启动，启用且无快照时拒绝受控请求。
    // 客户端没有服务组的周期重载任务，后续可由白名单配置回调触发重载。
    RETURN_AND_LOG_ON_ERROR(processor_.start(name));
    // 复制共享指针供注册时移交，客户端仍需查询控制器状态。
    auto rdmaControl = rdmaControl_;
    // 注册到普通和 RDMA 两张服务表，服务编号冲突会提前返回错误。
    RETURN_AND_LOG_ON_ERROR(serdeServices_.addService(std::move(rdmaControl), true));
    // 保留客户端持有的接收端，存储读请求还需向它登记目标缓冲区。
    auto rdmaPullReceiver = rdmaPullReceiver_;
    // 让对端的反向拉取请求能找到登记缓冲区的同一个接收实例。
    RETURN_AND_LOG_ON_ERROR(serdeServices_.addService(std::move(rdmaPullReceiver), true));
    // 注册反向状态查询，按请求编号和当前连接核实等待项是否仍存在。
    RETURN_AND_LOG_ON_ERROR(serdeServices_.addService(std::make_shared<RequestStatusImpl>(), true));
    // 反向服务齐备后再启动以给定名称为前缀的事件循环。
    RETURN_AND_LOG_ON_ERROR(ioWorker_.start(name));
    // 收发路径可用后才调度探测，确保回显响应有处理方。
    connectionProbe_.start(tpg_.bgThreadPool().randomPick());
    // 启动成功表示后台任务已投递，无需等待首轮探测。
    return Void{};
  }

  // 先让后台调用结束，再依次停止请求处理、网络收发和执行器。
  void stopAndJoin() {
    // 唤醒可能正在睡眠的设备检查协程，探测器另有取消源。
    cancel_.requestCancellation();
    // 保持收发路径运行，直到已发出的探测收到响应或以错误结束。
    connectionProbe_.stopAndJoin();
    // 仅在构造时的调度产生有效句柄时等待设备检查。
    if (future_.valid()) {
      // 确认设备检查不会再清空连接池，才继续拆除工作组件。
      future_.wait();
    }
    // 停止接纳新请求并等待处理器的在途计数归零。
    processor_.stopAndJoin();
    // 等待发送重试和建连任务退出，停止事件循环，再释放连接池持有的引用。
    ioWorker_.stopAndJoin();
    // 最后关闭前述组件调度任务所依赖的线程池。
    tpg_.stopAndJoin();
  }

  // 将单个服务器地址包装成端点，复用多地址路径的协议选择和请求默认值。
  serde::ClientContext serdeCtx(Address serverAddr) { return serdeCtx(AddressList(serverAddr)); }

  // Create a context for a multi-address endpoint: all addresses must point to the
  // same server (e.g. one address per NIC). The net layer picks a healthy address
  // and fails over between them on connect failures and request timeouts.
  // 为同一服务器的等价地址创建上下文，由后续调用获取可用连接。
  serde::ClientContext serdeCtx(AddressList serverAddrs) {
    // 强制 TCP 的开关在创建上下文时读取，作用于整组候选地址。
    if (config_.force_use_tcp()) {
      // 转换后重新排序去重，原先仅协议不同的地址可能合并为一个 TCP 地址。
      serverAddrs = serverAddrs.tcp();
    }
    // 上下文接管地址列表，每次调用仍需从客户端借用工作器和默认选项，不能超出其生命周期。
    return serde::ClientContext(ioWorker_, std::move(serverAddrs), options_);
  }

  // 文件系统客户端可从这里选取运行管理服务客户端任务的后台执行器。
  auto &tpg() { return tpg_; }

  // 向需要直接管理连接的调用方借出本客户端的收发组件。
  auto &ioWorker() { return ioWorker_; }

  // 返回当前不可变选项的共享引用，调用方可据此读取未被请求覆盖的超时。
  auto options() const { return options_.load(); }

  // 存储客户端在发送拉取式读请求前通过此接收端登记目标缓冲区。
  RDMAPullReceiver &rdmaPullReceiver() const { return *rdmaPullReceiver_; }

  // 地址和端口均为零时只移除协议匹配的入站连接，否则清空所有包含该地址的出站组。
  void dropConnections(Address addr) { ioWorker_.dropConnections(addr); }
  // 按完整端点精确定位出站连接集合，避免波及仅共享部分地址的其他端点。
  void dropConnections(const AddressList &endpoint) { ioWorker_.dropConnections(endpoint); }

  // 地址和端口均为零时跨协议检查全部入站连接，否则检查包含该地址的各出站组。
  void checkConnections(Address addr, Duration expiredTime) { ioWorker_.checkConnections(addr, expiredTime); }
  // 按完整端点检查过期或异常的出站连接，缺少该端点时直接返回。
  void checkConnections(const AddressList &endpoint, Duration expiredTime) {
    // 空闲期从连接创建或最近一次读任务开始时算起，时长为零时只检查 RDMA 状态。
    ioWorker_.checkConnections(endpoint, expiredTime);
  }

 protected:
  // 从配置和限流器状态组装新的不可变选项，供后续 RPC 读取。
  void updateDefaultOptions() {
    // 串行化启动刷新与两类配置回调的读取和发布，避免较早组装的结果覆盖较新的选项。
    std::lock_guard lock(optionsMutex_);
    // 单独构造新对象，已取得旧选项的调用可继续使用原值。
    auto options = std::make_shared<CoreRequestOptions>();
    // 作为调用者未指定超时时获取连接和等待应答的各自期限。
    options->timeout = config_.default_timeout();
    // 传播慢请求阈值，零值关闭按耗时记录日志的分支。
    options->logLongRunningThreshold = config_.default_log_long_running_threshold();
    // 默认次数最终写入发送项，由失败清理逻辑判断能否重试。
    options->sendRetryTimes = config_.default_send_retry_times();
    // 一次组装压缩级别、大小门槛和响应载荷压缩偏好。
    options->compression = {config_.default_compression_level(),
                            config_.default_compression_threshold(),
                            config_.default_compress_payload_only()};
    // 显式开启时直接请求控制，否则还需判断节点共享限流能否生效。
    options->enableRDMAControl = config_.enable_rdma_control() ||
                                 // 共享资源已就绪且当前仍参与共享时才由共享策略开启控制。
                                 (rdmaControl_->nodeSharedReady() && config_.rdma_control().enable_node_shared());
    // 将默认指标上报开关交给调用上下文，单次请求仍可覆盖。
    options->reportMetrics = config_.default_report_metrics();
    // 原子替换共享指针，读取方无需获取选项写锁即可取到完整对象。
    options_ = std::move(options);
  }

  // 将进程累计值与本客户端从零开始的记录比较，首次轮询也可能观察到构造前的致命事件。
  CoTask<Void> checkIBDeviceFatalEvent() {
    XLOGF(DBG3, "start to check IB device fatal event");
    // 每次等待结束后再采样，取消通过睡眠异常终止循环。
    while (true) {
      // 挂起一百毫秒并捕获睡眠结果，使停机时能从等待中退出。
      auto result = co_await folly::coro::co_awaitTry(folly::coro::sleep(100_ms));
      // 包括取消在内的睡眠异常都终止检查，不再执行本轮清理。
      if (result.hasException()) {
        break;
      }

      // 先取本客户端上次已处理到的事件序号。
      auto current = fatalEvents_.load(std::memory_order_acquire);
      // 设备处理致命事件并标记端口下线后递增全局计数。
      auto fatalEvents = net::IBDevice::fatalEvent.load(std::memory_order_acquire);
      // 两次采样之间的多个设备事件合并为一次连接池清理。
      if (current < fatalEvents) {
        XLOGF(WARNING, "drop all connections because of IB device fatal events changed {} -> {}", current, fatalEvents);
        // 逐片释放出站和入站池的引用，已扫过的分片仍可加入新连接，其他持有者也可继续保活旧连接。
        ioWorker_.dropConnections(true, true);
        // 清理后记下本轮观察值，期间新增的事件留待下次采样。
        fatalEvents_ = fatalEvents;
      }
    }
    XLOGF(DBG3, "stop to check IB device fatal event");
    // 返回使停机方等待的设备检查句柄就绪。
    co_return Void{};
  }

 private:
  // 服务表默认包含回显服务，启动时再加入客户端的反向 RPC 实现。
  serde::Services serdeServices_;
  // 借用上层配置，供新建上下文和热更新回调读取。
  const Config &config_;
  // 持有启动时初始化的控制器，与服务表和拉取接收端共享所有权。
  std::shared_ptr<RDMAControlImpl> rdmaControl_;
  // 让本地登记目标缓冲区和处理远端拉取使用同一个接收端。
  std::shared_ptr<RDMAPullReceiver> rdmaPullReceiver_;

  // 持有各阶段执行器，依赖它们的工作组件先于线程池停止。
  ThreadPoolGroup tpg_;
  // 对收到的请求执行准入和分派，把响应交还等待表。
  Processor processor_;
  // 管理事件循环和连接池，供请求上下文和探测器共同使用。
  IOWorker ioWorker_;
  // 独立管理出站回显任务及其取消和等待逻辑。
  ConnectionProbe connectionProbe_;
  // 只互斥默认选项的构造和发布，调用路径通过原子指针读取。
  std::mutex optionsMutex_;
  // 上下文引用此原子槽，每次调用复制当时的选项后再合并用户覆盖值。
  folly::atomic_shared_ptr<const CoreRequestOptions> options_{std::make_shared<CoreRequestOptions>()};
  // 持有客户端配置回调的注册凭据，析构时解除注册。
  std::unique_ptr<ConfigCallbackGuard> clientConfigGuard_;
  // 单独管理控制器子配置的回调，避免遗漏共享策略变化。
  std::unique_ptr<ConfigCallbackGuard> rdmaConfigGuard_;

  // 客户端取消源只控制设备轮询，回显探测自行处理停机。
  folly::CancellationSource cancel_;
  // 保存设备检查的结束通知，使停机方能等到最后一次连接清理结束。
  folly::SemiFuture<Void> future_;
  // 零表示本客户端尚未处理过致命事件，后续记录已处理的全局计数。
  std::atomic<uint64_t> fatalEvents_{0};
};

}  // namespace hf3fs::net
