#pragma once

#include <folly/Executor.h>
#include <folly/Synchronized.h>
#include <folly/concurrency/AtomicSharedPtr.h>
#include <folly/executors/IOThreadPoolExecutor.h>
#include <folly/net/NetworkSocket.h>
#include <memory>

#include "common/net/EventLoop.h"
#include "common/net/Network.h"
#include "common/net/Processor.h"
#include "common/net/Transport.h"
#include "common/net/TransportPool.h"
#include "common/net/WriteItem.h"
#include "common/net/http/HttpParser.h"
#include "common/net/ib/IBSocket.h"
#include "common/utils/ConcurrencyLimiter.h"
#include "common/utils/Duration.h"

namespace hf3fs::net {

class ConnectionProbeTestHelper;

// A worker that handles all I/O tasks.
// 客户端和服务组各自通过工作器衔接连接管理、事件分派与消息处理。
class IOWorker {
 public:
  // 收发任务在调度时读取热配置，循环数量在构造工作器时确定。
  class Config : public ConfigBase<Config> {
    // 开启后 TCP 类连接在发起任务的线程直接读写，域套接字也走此分支。
    CONFIG_HOT_UPDATED_ITEM(read_write_tcp_in_event_thread, false);
    // 独立控制 RDMA 是否跳过向收发线程池投递的步骤。
    CONFIG_HOT_UPDATED_ITEM(read_write_rdma_in_event_thread, false);
    // 连接管理器为 TCP 建连循环选用的默认超时。
    CONFIG_HOT_UPDATED_ITEM(tcp_connect_timeout, 1_s);
    // RDMA 建连循环和握手请求使用的超时配置。
    CONFIG_HOT_UPDATED_ITEM(rdma_connect_timeout, 5_s);
    // 无现成连接或写入需要重试时，下一次查池前的休眠时长。
    CONFIG_HOT_UPDATED_ITEM(wait_to_retry_send, 100_ms);
    // 指定独立 epoll 循环数，注册时按数量取模，需配置为正数。
    CONFIG_ITEM(num_event_loop, 1u);
    // Poll one of eight RDMA connection buckets per interval, even without notifications. Zero disables it.
    // 默认每次补查一桶后再等 50 毫秒，同一连接要等八轮才再次轮到，另计回调和调度耗时。
    CONFIG_HOT_UPDATED_ITEM(rdma_poll_interval, 50_ms, [](Duration value) {
      // 允许零关闭轮询，开启时至少一毫秒以匹配等待接口的粒度。
      return value == Duration::zero() || value >= 1_ms;
    });

    // 提供设备连接参数、路径冷却时长以及主动丢弃连接的触发值。
    CONFIG_OBJ(ibsocket, IBSocket::Config);
    // Named "transport_pool" for backwards-compatible config file keys.
    // 连接管理器从该子配置读取池容量和地址故障切换参数。
    CONFIG_OBJ(transport_pool, ConnectionManager::Config);
    // Kept for config file backwards compatibility (no longer used internally).
    // 保留旧配置的并发上限字段，当前工作器没有据此构造限流器。
    CONFIG_OBJ(connect_concurrency_limiter, ConcurrencyLimiterConfig, [](auto &c) { c.set_max_concurrency(4); });

    // 创建 TCP 套接字时读取该值，连接管理器则在构造时取值。
    CONFIG_HOT_UPDATED_ITEM(log_debug_info, false);
  };

  // 由客户端或服务组注入消息处理器、收发执行器、连接执行器和配置。
  IOWorker(Processor &processor,
           CPUExecutorGroup &executor,
           folly::IOThreadPoolExecutor &connExecutor,
           const Config &config)
      // 收到完整消息后交给所属组件的处理器分派。
      : processor_(processor),
        // 收发任务需要切换线程时从该组挑选执行器。
        executor_(executor),
        // 建连和延迟重试共享支持事件循环的连接线程池。
        connExecutor_(connExecutor),
        // 保存引用以便每次任务调度读取最新配置。
        config_(config),
        // 将保活句柄放入共享对象，供各连接只保存弱引用。
        connExectorShared_(std::make_shared<folly::Executor::KeepAlive<>>(&connExecutor_)),
        // 用连接池子配置初始化入站表、出站池和建连管理逻辑。
        connMgr_(config_.transport_pool(), config_.log_debug_info()),
        // 此时只预建循环对象，后台线程要等 start 才创建。
        eventLoopPool_(config_.num_event_loop()),
        // 注册捕获当前工作器的配置回调，守卫负责在析构时注销。
        ibsocketConfigGuard_(config.ibsocket().addCallbackGuard([this] {
          // 每次设备配置变更都读取本轮丢弃连接的触发值。
          auto newVal = config_.ibsocket().drop_connections();
          // 原子替换并比较旧值，只有触发值变化才清池，调小也会触发。
          if (dropConnections_.exchange(newVal) != newVal) {
            XLOGF(INFO, "ioworker@{} drop all connections", fmt::ptr(this));
            // 默认参数只清出站池，已有入站连接仍由工作器管理。
            dropConnections();
          }
        })) {}
  // 析构时也等待重试和事件线程退出，外部执行器应仍可用。
  ~IOWorker() { stopAndJoin(); }

  // start and stop.
  // 使用组件名前缀启动事件线程，并接入可热更新的轮询间隔。
  Result<Void> start(const std::string &name);
  // 停止重试和建连，等待事件线程后释放池引用，外部线程池另行汇合。
  void stopAndJoin();

  // add TCP socket with ownership into this IO worker. [thread-safe]
  // 接管已接收的描述符，域套接字需额外读取对端进程凭据。
  Result<TransportPtr> addTcpSocket(folly::NetworkSocket sock, bool isDomainSocket = false);

  // add IBSocket with ownership into this IO worker. [thread-safe]
  // 接管被动端 IBSocket，返回成功只确认事件登记，首个接收完成由 IBSocket::onRecved 处理。
  Result<TransportPtr> addIBSocket(std::unique_ptr<IBSocket> sock);

  // send a batch of items asynchronously to specified address group. [thread-safe]
  // 延迟重试唤醒后按非空地址组重新查池，首次 RPC 发送由 ClientContext 直接调用 Transport::send。
  void sendAsync(AddressList endpoint, WriteList list);

  // retry a batch of items asynchronously, retaining its address group. [thread-safe]
  // 保留原地址组，只为仍有等待者的请求安排下一轮发送。
  void retryAsync(AddressList endpoint, WriteList list);

  // Acquire a ready (connected) transport for the given endpoint. [coroutine, thread-safe]
  // The endpoint may expose multiple equivalent addresses (all pointing to the same
  // server); connection-level failover across them is handled by ConnectionManager.
  // This waits until a connection is established or the timeout expires.
  // RDMA handshake completion may still be pending; send() waits for writability.
  // 供 RPC 在发送前按地址组等待连接，此超时独立于后续应答等待。
  CoTryTask<TransportPtr> acquireTransport(AddressList addrs, Duration timeout);

  // Return a pooled transport immediately if ready. A pending RDMA handshake
  // returns null without closing the transport. With no connection, trigger one
  // shared background attempt, respecting failed-address cooldown. [thread-safe]
  // 非阻塞探测只交出可用连接，握手未完成时保留池中对象并返回空。
  TransportPtr tryAcquireTransport(AddressList addrs);

  // Record an address-level failure to guide multi-address failover. [thread-safe]
  // 更新具体地址的连续失败次数和时间，影响下次多地址选择。
  void markAddressFailure(Address addr) { connMgr_.markAddressFailure(addr); }

  // Reset the failure state of an address. [thread-safe]
  // 移除该地址的失败记录，解除由该记录导致的降级。
  void markAddressSuccess(Address addr) { connMgr_.markAddressSuccess(addr); }

  // Mark the RDMA path (remote NIC) of an outgoing transport as failed. [thread-safe]
  // 由连接错误清理路径调用，先排除本地故障再归因于对端网卡。
  void markTransportPathFailure(Transport &tr);

  // Whether the RDMA path of this transport is currently suppressed (failed recently).
  // Always false for TCP transports. The verdict is cached on the transport and only
  // recomputed when the path health table changes (or while suspect, to observe the
  // cooldown expiry). [thread-safe]
  // 供选连接时判断路径是否仍在冷却期，健康结论可按版本复用。
  bool transportPathSuspect(Transport &tr);

  // Whether the address is currently suppressed by multi-address failover. [thread-safe]
  // 查询地址冷却状态，RDMA 还会检查同地址的 TCP 握手通道。
  bool addressSuppressed(Address addr) { return connMgr_.addressSuppressed(addr); }

  // drop all connections.
  // 首个开关控制是否清池，只有同时打开第二个开关才清入站表。
  void dropConnections(bool dropAll = true, bool dropIncome = false) { connMgr_.dropConnections(dropAll, dropIncome); }

  // Drop all connections in groups containing this address.
  // IP 和端口全零时只移除同协议的入站连接，否则清空包含该地址的每个出站组。
  void dropConnections(Address addr) { connMgr_.dropConnections(addr); }

  // Drop or check an exact outgoing group without scanning address aliases.
  // 按完整地址组键清理，避免影响仅共享部分地址的其他组。
  void dropConnections(const AddressList &endpoint) { connMgr_.dropConnections(endpoint); }
  // 检查指定组的空闲期限和 RDMA 状态，零时长关闭空闲淘汰。
  void checkConnections(const AddressList &endpoint, Duration expiredTime) {
    // 将完整组键传给管理器，直接定位对应的出站集合。
    connMgr_.checkConnections(endpoint, expiredTime);
  }

  // Check connections in groups containing this address, or incoming connections for an invalid address.
  // IP 和端口全零时跨协议巡检全部入站连接，否则检查所有含该地址的出站组。
  void checkConnections(Address addr, Duration expiredTime) { return connMgr_.checkConnections(addr, expiredTime); }

  // Snapshot only outgoing transports without keeping them alive. [thread-safe]
  // 后台探测先取得出站连接的弱引用快照，避免等待期间占住连接。
  std::vector<ConnectionManager::OutcomeTransportRef> snapshotOutcomeTransports() {
    // 管理器按分片遍历，只把地址与弱引用带出锁区。
    return connMgr_.snapshotOutcomeTransports();
  }

  // Revalidate a snapshot entry before using its exact transport. [thread-safe]
  // 探测前核实快照仍指向池内同一条有效连接。
  TransportPtr acquireOutcomeTransport(const ConnectionManager::OutcomeTransportRef &ref) {
    // 弱引用失效、地址不符或连接已被替换时返回空。
    return connMgr_.acquireOutcomeTransport(ref);
  }

 protected:
  // 允许连接直接调度读写、移交报文并在失效时退池。
  friend class Transport;
  // 建连管理器需要访问设备配置、连接执行器及事件注册入口。
  friend class ConnectionManager;

  // remove a transport.
  // 失效时按连接身份从对应分片移除，其他持有者仍可完成收尾。
  void remove(TransportPtr transport) { connMgr_.remove(std::move(transport)); }

  // wait and retry.
  // 协程持有地址组和写链表，退出时归还一次重试计数。
  CoTryTask<void> waitAndRetry(AddressList endpoint, WriteList list);

  // start a `Transport::doRead` task in current thread or thread pool.
  // 调度已取得执行权的读任务，错误标志触发清理，日志开关只控制告警。
  void startReadTask(Transport *transport, bool error, bool logError = true);
  // start a `Transport::doWrite` task in current thread or thread pool.
  // 调度写入或写侧错误清理，异步执行时必须保留传输对象。
  void startWriteTask(Transport *transport, bool error, bool logError = true);

  // process a message received by transport.
  // 移交消息缓冲和连接，处理器解包后区分服务请求与客户端应答。
  void processMsg(MessageWrapper wrapper, TransportPtr tr) { processor_.processMsg(std::move(wrapper), std::move(tr)); }

  // process an HTTP request received by transport.
  // HTTP 解析已完成，处理器还需判断是否接纳本次请求。
  void processHttpMsg(http::HttpRequest request, TransportPtr tr) {
    // 一并移交连接，便于在原通道返回响应或拒绝状态。
    processor_.processHttpMsg(std::move(request), std::move(tr));
  }

  // 连接构造时只取得保活句柄的弱引用，工作器停机可释放共享持有者。
  std::weak_ptr<folly::Executor::KeepAlive<>> connExecutorWeak() { return connExectorShared_.load(); }

 private:
  friend class ConnectionProbeTestHelper;

  // 借用同一客户端或服务组的处理器，负责解包和业务分派。
  Processor &processor_;
  // 供非内联的读写任务选择队列，与等待内核事件的线程分开。
  CPUExecutorGroup &executor_;
  // 承载连接管理器的异步建连和本工作器的重试协程。
  folly::IOThreadPoolExecutor &connExecutor_;
  // 配置对象必须覆盖工作器读取热配置和回调注销的生命周期。
  const Config &config_;
  // 保存上次观察到的触发值，初值与设备配置默认值零对应。
  std::atomic<uint32_t> dropConnections_{0};

  // export a weak keep alive to Transport
  // 原子共享指针允许连接取弱引用与停机清空句柄并发发生。
  folly::atomic_shared_ptr<folly::Executor::KeepAlive<>> connExectorShared_;

  // Connection manager: handles both pool and connection establishment.
  // 统一持有入站连接、出站地址组及正在等待建连的请求。
  ConnectionManager connMgr_;
  // monitor I/O events for all transports.
  // 管理入站与出站连接的事件线程，RDMA 额外参与周期补查。
  EventLoopPool eventLoopPool_;

  // 守卫析构时从配置中移除捕获当前对象的回调。
  std::unique_ptr<ConfigCallbackGuard> ibsocketConfigGuard_;

 public:
  // 让建连选择和运行期故障归因访问同一份设备状态。
  IBSocketRuntime &ibsocketRuntime() { return ibsocketRuntime_; }

 private:
  // 每个工作器独立维护路径健康表及用于失效缓存的版本号。
  IBSocketRuntime ibsocketRuntime_;

  // 最低位置一后拒绝安排新的延迟重试。
  constexpr static size_t kStopFlag = 1;
  // 每个重试任务加二，增减计数时保留最低停止位。
  constexpr static size_t kCountInc = 2;
  // 高位统计已预占的重试任务，包含休眠后再次查池发送的阶段，建连由连接管理器另行计数。
  std::atomic<size_t> flags_{0};
};

}  // namespace hf3fs::net
