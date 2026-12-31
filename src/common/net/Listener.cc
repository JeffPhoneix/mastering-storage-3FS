#include "common/net/Listener.h"

#include <algorithm>
#include <atomic>
#include <boost/filesystem/operations.hpp>
#include <chrono>
#include <fmt/format.h>
#include <folly/ScopeGuard.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/experimental/coro/AsyncGenerator.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/Invoke.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/experimental/coro/ViaIfAsync.h>
#include <folly/io/coro/ServerSocket.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <string_view>
#include <vector>

#include "common/net/IfAddrs.h"
#include "common/net/ServiceGroup.h"
#include "common/net/Transport.h"
#include "common/net/ib/IBConnect.h"
#include "common/net/ib/IBConnectService.h"
#include "common/net/ib/IBDevice.h"
#include "common/net/ib/IBSocket.h"
#include "common/utils/Address.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/Result.h"

namespace hf3fs::net {

// 按服务组网络类型匹配接口名前缀，设备能力另由建连阶段检查。
static bool checkNicType(std::string_view nic, Address::Type type) {
  // 同一网卡名在不同网络类型下可能对应不同的接入用途。
  switch (type) {
    case Address::TCP:
      // TCP 仅选取名称以 en 或 eth 开头的接口。
      return nic.starts_with("en") || nic.starts_with("eth");
    case Address::IPoIB:
      // IPoIB 选择 ib 前缀接口上的 IPv4 地址。
      return nic.starts_with("ib");
    case Address::RDMA:
      // RDMA 的握手服务通过以太网地址上的 TCP 连接接入。
      return nic.starts_with("en") || nic.starts_with("eth");
    case Address::LOCAL:
      // 本机模式只从回环接口选择地址。
      return nic.starts_with("lo");
    default:
      // 域套接字等类型不从网卡列表生成监听地址。
      return false;
  }
}

// 保存服务组传入的依赖，绑定推迟到服务器统一准备阶段。
Listener::Listener(const Config &config,
                   const IBSocket::Config &ibconfig,
                   IOWorker &ioWorker,
                   folly::IOThreadPoolExecutor &connThreadPool,
                   Address::Type networkType)
    // 保留配置引用以便后续检查读取最新超时。
    : config_(config),
      // 建连服务与收发工作器共用服务组的设备配置。
      ibconfig_(ibconfig),
      // 新连接登记到同组的事件循环与连接管理器。
      ioWorker_(ioWorker),
      // 创建、接收和释放都需要所属线程池仍在运行。
      connThreadPool_(connThreadPool),
      // 保存原始网络类型，即使本机地址稍后对外标成 TCP。
      networkType_(networkType) {}

// 从本机接口生成候选地址，在各自的事件线程完成绑定。
Result<Void> Listener::setup() {
  // IfAddrs 连首次枚举错误也会缓存，域套接字虽不用网卡地址，仍会受该错误影响。
  auto nics = IfAddrs::load();
  // 枚举失败与成功但筛选后无地址分开处理。
  if (!nics) {
    XLOGF(ERR, "nic list is empty!");
    // 将系统枚举错误统一上报为监听准备失败。
    return makeError(RPCCode::kListenFailed);
  }

  // 空集合不限制名称，非空时按完整接口名匹配。
  auto &filters = config_.filter_list();
  // 同一接口可能有多个地址，每个地址单独判断是否可用。
  for (auto [name, addr] : nics.value()) {
    // 只有接口已启用、通过名单且名称符合网络类型才进入绑定列表。
    if (addr.up && (filters.empty() || filters.count(name) != 0) && checkNicType(name, networkType_)) {
      // 将 IPv4 数值和配置端口组合成服务组可发布的地址。
      addressList_.push_back(Address{addr.ip.toLong(),
                                     config_.listen_port(),
                                     // 回环仅限制监听范围，客户端仍按 TCP 建连。
                                     networkType_ == Address::LOCAL ? Address::TCP : networkType_});
    }
  }

  // Sort addresses by numeric IP so that e.g. 10.2.x.x comes before 10.10.x.x.
  // 按保存的 IP 数值确定遍历顺序，后续逐项创建对应套接字。
  std::sort(addressList_.begin(), addressList_.end(), [](const auto &a, const auto &b) { return a.ip < b.ip; });

  // 域套接字单独构造路径地址，不依赖某个网卡的 IP。
  if (networkType_ == Address::Type::UNIX) {
    // 复用端口字段保存路径末尾的数字。
    auto port = config_.listen_port();
    // 未指定后缀时在用户态选择，不能靠读取 IP 端口回填。
    if (port == 0) {
      // 只保留随机数的低 16 位，绑定冲突时不会重新抽取后缀。
      port = folly::Random::rand32();
    }
    // 地址转换时按索引选择路径前缀，再拼接数字后缀。
    addressList_.push_back(Address{config_.domain_socket_index(), port, Address::Type::UNIX});
  }

  // 所有候选都被过滤掉时不能让服务组以空地址启动。
  if (UNLIKELY(addressList_.empty())) {
    XLOGF(ERR,
          "No available address for listener with network type: {}, filter list: {}",
          magic_enum::enum_name(networkType_),
          fmt::join(filters, ","));
    // 把无可用地址的失败传回 ServiceGroup::setup。
    return makeError(RPCCode::kListenFailed);
  }
  // 逐个绑定并原地更新地址，使套接字与地址保持相同顺序。
  for (auto &address : addressList_) {
    // Create socket and get real port.
    // 从连接线程池取得当前监听套接字后续使用的事件循环。
    auto evb = connThreadPool_.getEventBase();
    // must create socket in evb thread.
    // 引用当前地址和事件循环，下面同步等到协程完成才进入下一轮。
    auto createSocket = [&]() -> CoTask<folly::coro::ServerSocket> {
      // 在指定事件线程创建底层监听对象并交给协程接口托管。
      co_return folly::coro::ServerSocket(folly::AsyncServerSocket::newSocket(evb),
                                          // IP 地址转换为主机和端口，域地址则转换为文件系统路径。
                                          address.toFollyAddress(),
                                          // 将待接收队列深度应用到本地址的监听操作。
                                          config_.listen_queue_depth(),
                                          // 按配置决定本次绑定是否允许端口复用。
                                          config_.reuse_port());
    };
    // 调用线程等待创建结果，借助 Try 将 Folly 异常带回准备阶段。
    auto socket = folly::coro::blockingWait(folly::coro::co_awaitTry(createSocket().scheduleOn(evb)));
    // 任一地址创建失败就停止后续绑定，之前的套接字仍留在成员容器。
    if (socket.hasException()) {
      XLOGF(ERR, "create socket failed: {}", socket.exception().what());
      // 上层收到统一监听错误，已创建部分由停止路径负责释放。
      return makeError(RPCCode::kListenFailed);
    }
    // 域地址的数字是路径后缀，不能用网络端口覆盖。
    if (networkType_ != Address::Type::UNIX) {
      // 配置为零时各地址独立分配端口，不能把首个套接字的端口复用于整组地址。
      address.port = socket->getAsyncServerSocket()->getAddress().getPort();
    }
    // 暂存所有权，待工作器启动后再把套接字移入接收循环。
    serverSockets_.push_back(std::move(*socket));
  }
  XLOGF(INFO, "Listener setup: {}", fmt::join(addressList_, ", "));
  // 所有地址已绑定，接收协程由后续 start 单独调度。
  return Void{};
}

// 在服务组的处理器和事件线程启动后开放连接接收。
Result<Void> Listener::start(ServiceGroup &group) {
  // 仅 RDMA 组另需提供经 TCP 交换设备和队列对信息的入口。
  if (networkType_ == Address::RDMA) {
    // 设备管理器未初始化时无法接受后续 RDMA 握手。
    if (!IBManager::initialized()) {
      XLOGF(CRITICAL, "Address::Type is RDMA, but IBDevice not initialized!");
      // 在调度任何接收任务前报告设备未就绪。
      return makeError(RPCCode::kIBDeviceNotInitialized);
    }
    // 建连服务取得本端连接信息后通过该回调移交已接受的套接字。
    auto accept = [this](auto socket) { acceptRDMA(std::move(socket)); };
    // 传入超时读取器，使后续握手可使用更新后的配置。
    auto service = std::make_shared<IBConnectService>(ibconfig_, accept, config_.rdma_accept_timeout_getter());
    // 显式按 TCP 注册以接收握手请求，此处没有检查注册返回值。
    group.addSerdeService(std::move(service), Address::Type::TCP);
  }

  // 未完成地址准备时拒绝启动空监听器。
  if (UNLIKELY(addressList_.empty())) {
    XLOGF(ERR, "Listener address list is empty!");
    // 返回带原因的失败，避免上层误判服务已开放。
    return makeError(RPCCode::kListenFailed, "Listener address list is empty");
  }
  // 部分绑定失败或套接字已被移走时，地址与套接字数量会不一致。
  if (UNLIKELY(addressList_.size() != serverSockets_.size())) {
    XLOGF(ERR, "address list size {} != server sockets size {}", addressList_.size(), serverSockets_.size());
    // 拒绝只为部分已发布地址启动接收循环。
    return makeError(RPCCode::kListenFailed);
  }

  // 每个监听套接字独占一个可取消的长驻接收协程。
  for (auto &socket : serverSockets_) {
    // 接收协程可能在 start 返回前退出，须先加计数再允许它执行末尾的扣减。
    ++running_;
    // 移交所有权前找回创建该套接字的事件线程。
    auto evb = socket.getAsyncServerSocket()->getEventBase();
    // 把套接字移入协程并关联统一取消令牌，启动后不在这里等待。
    co_withCancellation(cancel_.getToken(), listen(std::move(socket))).scheduleOn(evb).start();
  }
  // 清掉已移走的槽位，停机时无需再为这些套接字安排释放。
  serverSockets_.clear();
  // 成功表示接收任务已提交，尚不要求有客户端连入。
  return Void{};
}

// 同时处理未移交的监听套接字和已经调度的任务。
void Listener::stopAndJoin() {
  // 正常启动后容器为空，部分准备成功时仍需逐项释放。
  for (auto &socket : serverSockets_) {
    // folly ServerSocket's destructor must call on evb thread...
    // 在移动套接字前取出其所属事件线程。
    auto evb = socket.getAsyncServerSocket()->getEventBase();
    // 将释放协程也计入停机等待范围。
    running_++;
    // 借助按值传参让套接字在原事件线程随协程释放。
    release(std::move(socket)).scheduleOn(evb).start();
  }
  // 容器不再持有待清理的套接字，重复停止不会重新排队。
  serverSockets_.clear();
  // 通知正在等待接收或休眠检查的协程退出。
  cancel_.requestCancellation();
  // 反复读取跨线程任务数，连接线程池需继续运行才能完成这些任务。
  for (auto r = running_.load(); r != 0; r = running_.load()) {
    XLOGF(INFO, "Listener {} is waiting for {} tasks to finish...", fmt::ptr(this), r);
    // 每隔十毫秒复查，避免等待线程持续占用处理器。
    std::this_thread::sleep_for(10ms);
  }
  // 计数归零后遍历全部候选地址，释放协程末尾的扣减早于套接字参数析构。
  for (auto &address : addressList_) {
    // 只有域套接字会留下需要移除的路径。
    if (address.isUNIX()) {
      // 用绑定时的索引和后缀还原路径。
      auto pathResult = address.domainSocketPath();
      // 路径索引无效时跳过删除。
      if (bool(pathResult)) {
        // 只要能还原路径就尝试删除，未核对本监听器是否成功绑定过该路径。
        boost::filesystem::remove(*pathResult);
      }
    }
  }
}

// 在套接字所属事件线程串行等待接入并移交连接。
CoTask<void> Listener::listen(folly::coro::ServerSocket socket) {
  // 单个连接登记失败仍可继续接收，只有接收操作异常才跳出。
  while (true) {
    // 异步等待下一条连接，将取消和其他异常封装在同一结果中。
    auto result = co_await co_awaitTry(socket.accept());
    // 异常结果没有可移交的连接，需要结束本地址的接收循环。
    if (UNLIKELY(result.hasException())) {
      // 区分主动停止触发的取消和其他接收错误。
      if (result.hasException<OperationCancelled>()) {
        XLOGF(DBG, "Listener::listen is cancelled.");
        // 正常取消直接进入统一的计数收尾。
        break;
      }

      XLOGF(ERR, "Listener::listen has exception: {}", result.exception().what());
      // 其他异常记录后也退出，此处不会自动重新监听。
      break;
    }

    // 等本次描述符移交结束再接收下一条，后续业务读写独立运行。
    co_await acceptTCP(std::move(result.value()));
  }
  // 当前监听循环不再使用监听器，交还启动时登记的任务计数。
  --running_;
}

// 把 Folly 接受的流连接交给工作器，此路径也承载 RDMA 握手请求。
CoTask<void> Listener::acceptTCP(std::unique_ptr<folly::coro::Transport> tr) {
  // 保存登记结果以区分单条连接失败与监听套接字异常。
  auto result =
      // 从底层异步套接字分离描述符，交由 TcpSocket 接管。
      ioWorker_.addTcpSocket(tr->getTransport()->getUnderlyingTransport<folly::AsyncSocket>()->detachNetworkSocket(),
                             // 仅域套接字需要跳过 IPv4 对端查询并读取本地进程凭据。
                             networkType_ == Address::UNIX);
  // 登记失败只记录当前连接错误，不终止外层接收循环。
  if (UNLIKELY(!result)) {
    XLOGF(ERR, "IOWorker::addTcpSocket failed: {}", result.error());
  }
  // 正常连接由入站表持有，监听协程无需为后续读写保留返回的强引用。
  co_return;
}

// 由握手服务同步回调，先登记完成队列事件再安排超时检查。
void Listener::acceptRDMA(std::unique_ptr<IBSocket> socket) {
  // 将唯一所有权移入工作器，成功时返回可供检查的传输对象。
  auto result = ioWorker_.addIBSocket(std::move(socket));
  // 回调没有错误返回通道，登记失败后 IBConnectService::connect 仍会返回移交前保存的连接参数。
  if (result.hasError()) {
    // log CRITICAL here
    XLOGF(CRITICAL, "failed to add IBSocket {}", result.error());
    // 跳过延时任务，避免增加无法对应到连接的计数。
    return;
  }

  // 先登记独立的检查任务，接收循环结束后它仍可能在等待。
  ++running_;
  // 只向检查协程传递弱引用，并让停机令牌可以中断休眠。
  co_withCancellation(cancel_.getToken(), checkRDMA(*result)).scheduleOn(&connThreadPool_).start();
}

// 延迟检查接入方是否已通过首条消息离开 ACCEPTED 状态。
CoTask<void> Listener::checkRDMA(std::weak_ptr<Transport> weak) {
  // 所有提前返回和正常结束都归还同一个检查任务计数。
  SCOPE_EXIT { --running_; };
  // 从本协程运行时另计一段等待，不读取 IBSocket::check 使用的首包截止时间。
  auto result = co_await co_awaitTry(folly::coro::sleep(config_.rdma_accept_timeout()));
  // 取消或其他休眠异常都跳过超时判定。
  if (result.hasException()) {
    XLOGF(DBG, "checkRDMA is canceled");
    // 停机中断等待时不把连接误判为握手超时。
    co_return;
  }
  // 等到期限再尝试持有连接，不为定时检查延长整个等待期的寿命。
  auto transport = weak.lock();
  // 连接已销毁时无需再次触发失效。
  if (!transport) {
    // 由作用域守卫扣减任务数后结束。
    co_return;
  }
  // 只在检查时仍为 ACCEPTED 才判超时，ERROR 和 CLOSE 也会通过此检查，不能据此认定 READY。
  if (auto ib = transport->ibSocket(); ib && !ib->checkConnectFinished()) {
    XLOGF(ERR, "IBSocket {} still in ACCEPTED state after wait {}", ib->describe(), config_.rdma_accept_timeout());
    // 首次失效会退池并补齐读写清理任务，此处不再复查首包是否刚好到达。
    transport->invalidate();
    // 发起失效后无需等待底层队列对销毁。
    co_return;
  }
}

// 通过协程帧持有未开始接收的套接字，使其在指定事件线程释放。
CoTask<void> Listener::release(folly::coro::ServerSocket /* socket */) {
  XLOGF(DBG, "release a unused TCP server socket");
  // 归还释放任务的计数，套接字参数随后随协程帧析构。
  --running_;
  // 无须执行接收操作，直接结束本次释放任务。
  co_return;
}

}  // namespace hf3fs::net
