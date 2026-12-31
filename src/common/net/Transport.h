#pragma once

#include <folly/Executor.h>
#include <folly/IPAddressV4.h>
#include <limits>
#include <memory>
#include <optional>
#include <vector>

#include "common/net/EventLoop.h"
#include "common/net/MessageHeader.h"
#include "common/net/Socket.h"
#include "common/net/WriteItem.h"
#include "common/net/http/HttpParser.h"
#include "common/net/ib/IBSocket.h"
#include "common/net/tcp/TcpSocket.h"
#include "common/utils/Address.h"
#include "common/utils/Duration.h"
#include "common/utils/Size.h"

namespace hf3fs::net {

// 连接借用工作器调度收发任务，并将完整消息转交给它。
class IOWorker;

// A wrapper of the underlying socket with read/write states.
// 每条连接独占套接字，通过事件回调和共享引用协调异步收发与关闭。
class Transport : public EventLoop::EventHandler, public hf3fs::enable_shared_from_this<Transport> {
 protected:
  // not allowed to construct transport directly. use create instead.
  // 由工厂接管套接字，分别保存本次协商地址和连接池使用的地址组。
  explicit Transport(std::unique_ptr<Socket> socket,
                     IOWorker &io_worker,
                     Address serverAddr,
                     AddressList endpoint = {});

 public:
  // 最后一份引用释放时撤销事件监听并按套接字类型收尾。
  ~Transport() override;

  // create a transport from a socket with ownership.
  // 接管已接入的套接字，地址类型决定后续收发及关闭路径。
  static std::shared_ptr<Transport> create(std::unique_ptr<Socket> socket, IOWorker &io_worker, Address::Type addrType);
  // 为出站地址创建尚待连接的对象，不支持的地址类型返回空指针。
  static std::shared_ptr<Transport> create(Address addr, IOWorker &io_worker, AddressList endpoint = {});

  // connect. `slot` is the connection-pool slot index (stripes RDMA connections over
  // distinct remote NICs, see IBSocket::connect). rdmaSetupStarted reports whether
  // failure happened after device query. Multi-address negotiation excludes
  // shortened client budgets from remote-NIC failure attribution.
  // Optional connect-loop history steers later attempts around failed paths.
  // Prefill tracks failed handshakes while keeping its connect RPC retry policy.
  // 多地址 RDMA 协商共用本次地址的预算，单地址按 RPC 分别计时，数据通道就绪另行等待。
  CoTryTask<void> connect(Address addr,
                          Duration timeout,
                          IBSocketRuntime &runtime,
                          uint32_t slot = 0,
                          bool *rdmaSetupStarted = nullptr,
                          RDMAConnectHistory *history = nullptr,
                          RDMAPathPreference preference = {},
                          bool trackConnectRPCTimeouts = true);

  // Prepare an outgoing candidate before it is added to the event loop. Its
  // owner interprets failures until the transport is published to the pool.
  // 出站候选注册事件前先延迟故障归因，避免重复记录建连失败。
  void deferPathFailureAttribution();
  // 在剩余预算内等待握手信号，返回前再次核对连接有效性。
  CoTryTask<void> waitForRDMAReady(Duration timeout);
  // Commit publication against a concurrent provisional error or close.
  // 只有候选尚未出错或关闭时才允许连接池发布它。
  [[nodiscard]] bool enablePathFailureAttribution();

  // return the address of the server.
  // 返回本次建连选用的地址，入站连接只保留类型。
  Address serverAddr() const { return serverAddr_; }

  // Canonical address group owning this outgoing connection; empty for incoming connections.
  // 重试和路径健康检查沿用整个地址组，入站连接没有出站池标识。
  const AddressList &endpoint() const { return endpoint_; }

  // return IP of peer.
  // 从套接字获取对端 IP，供处理器按连接判断访问权限。
  folly::IPAddressV4 peerIP() const { return socket_->peerIP(); }

  // return the data-plane peer IP extracted from the RoCE GID, if any (see Socket).
  // 可选的数据面地址供访问控制按配置核对 RoCE 对端。
  std::optional<folly::IPAddressV4> peerIPFromGID() const { return socket_->peerIPFromGID(); }

  // Per-connection cache of the access-control decision, packed as
  // (AccessControlList::cacheKey() | AccessLevel): [63:16] snapshot version,
  // [15:8] AclIpMode, [7:0] AccessLevel. 0 = empty (a valid entry is never 0: the
  // snapshot version starts at 1). The peer IPs are fixed per connection, so the
  // decision only changes when the whitelist or ip_mode does — which changes the key
  // and invalidates the entry by mismatch. See Processor::peerAccessLevel.
  // 处理器按快照版本和地址模式复用同一连接上的访问级别。
  std::atomic<uint64_t> &aclCacheSlot() { return aclCacheSlot_; }

  // is TCP or RDMA connection.
  // 包括域套接字在内，使用 TcpSocket 实现的类型走此路径。
  bool isTCP() const { return serverAddr_.isTCP(); }
  // 供工作器选择 RDMA 调度及连接池探活方式。
  bool isRDMA() const { return serverAddr_.isRDMA(); }
  // 提供底层 RDMA 状态访问入口，其他套接字转换结果为空。
  IBSocket *ibSocket() { return dynamic_cast<IBSocket *>(socket_.get()); }

  // return the address of the peer.
  // 将底层连接描述用于定位收发错误。
  std::string describe() const { return socket_->describe(); }

  // send a list asynchronously. return a list to be retried if send failed. [thread-safe]
  // 有返回链表示发布时发现连接已失效，链中只含当时还能摘取并通过重试筛选的节点。
  // 并发写任务可能已取走本次请求，不能根据返回链判定该请求是否发出。
  std::optional<WriteList> send(WriteList list);

  // Resume HTTP reads, or close the connection, after this response has been written.
  // 原始响应排空后根据 keepAlive 恢复读取或主动断开。
  void sendHttpResponse(std::string response, bool keepAlive);

  // invalidate this transport. [thread-safe]
  // 标记失效并推动双向清理，传入假值只在关闭原因尚未确定时记作管理性关闭。
  void invalidate(bool logError = true);

  // is invalidated or not.
  // 供事件处理和连接池判断是否应停止使用当前连接。
  bool invalidated() const;

  // close IB socket.
  // RDMA 先等两侧清理再调用 IBSocket::close，TCP 直接返回。
  CoTask<void> closeIB();

  // Test-only: monotonic counter of how many times closeIB() actually closed an
  // RDMA socket (i.e. the path that destroys the IB QP).  Used by tests to
  // detect a "timeout -> closeIB -> reconnect -> timeout -> ..." dead loop.
  static uint64_t closeIBInvocationCount() { return sCloseIBCount_.load(std::memory_order_relaxed); }
  static void resetCloseIBInvocationCount() { sCloseIBCount_.store(0, std::memory_order_relaxed); }

  // check socket.
  // 连接池在未过期的 RDMA 连接上调用此接口检查存活性。
  Result<Void> check() { return socket_->check(); }

  // get credentials for UNIX domain socket.
  // 接入时为域套接字读取内核凭据，其他类型直接成功。
  Result<Void> getPeerCredentials();

  // return credentials for UNIX domain socket.
  // 返回连接保存的可选凭据，未采集时为空。
  auto &credentials() const { return credentials_; }

  // whether any message has ever been successfully sent on this transport.
  // 实现会在首次调用底层发送前置位，因此只能据此确认尝试过发送。
  bool hasSentMessage() const { return hasSentMessage_.load(std::memory_order_acquire); }

  // Cached RDMA-path-suspect verdict, keyed by IBSocketRuntime::pathHealthVersion.
  // Maintained by IOWorker::transportPathSuspect; see there for the protocol.
  // 与运行时健康表版本比较，决定是否可沿用旧判断。
  uint64_t pathVerdictVersion() const { return pathVerdictVersion_.load(std::memory_order_acquire); }
  // 冷却配置也参与缓存匹配，单位为纳秒。
  int64_t pathVerdictCooldownNs() const { return pathVerdictCooldownNs_.load(std::memory_order_acquire); }
  // 可疑路径需重新查询以观察冷却期是否已结束。
  bool pathSuspectCached() const { return pathSuspect_.load(std::memory_order_acquire); }
  // 将路径判断及其依赖的两个条件按顺序发布给查询方。
  void setPathVerdict(uint64_t version, Duration cooldown, bool suspect) {
    // 先记录本次查询时路径是否受抑制。
    pathSuspect_.store(suspect, std::memory_order_release);
    // 保存参与本次判断的冷却时长，配置改变后旧结果不再适用。
    pathVerdictCooldownNs_.store(cooldown.count(), std::memory_order_release);
    // 最后更新版本，让读方先检查健康表是否变化。
    pathVerdictVersion_.store(version, std::memory_order_release);
  }

  // is expired or not.
  // 连接池按给定空闲阈值检查最近读任务的启动时间。
  bool expired(Duration expiredTime) const {
    // 零时长禁用过期淘汰，达到非零期限即视为过期。
    return expiredTime != Duration::zero() && RelativeTime::now() >= lastUsedTime_.load() + expiredTime;
  }

  // file descriptor monitored by epoll. [EventHandler]
  // 事件循环通过该描述符注册或移除本连接的通知。
  int fd() const final { return socket_->fd(); }

 protected:
  // 区分本批写完、立即重试、交还执行权等待事件和进入清理。
  enum class Action { OK, Retry, Suspend, Fail };
  // 按模板指定的新通知位与待释放位决定是否挂起，名称区分统计来源。
  template <uint32_t CheckAndRemove, uint32_t WantToRemove, MethodName Name>
  Action tryToSuspend();

  // Protocol type for this connection (detected on first read).
  // 首批非空数据确定协议，后续字节沿同一解析路径处理。
  enum class ProtocolType : uint8_t { kUnknown = 0, kBinary, kHTTP };

  // there is and at most one read task is being executed.
  // 读任务独占接收缓冲，错误入口直接收尾，日志开关控制通知告警。
  void doRead(bool error, bool logError = true);

  // there is and at most one write task is being executed.
  // 写任务独占当前进度链，错误入口负责转交未发完的请求。
  void doWrite(bool error, bool logError = true);
  // 分批写到链空或短写，返回值决定外层是否继续收集消息。
  Action writeAll();

  // try to clean up the state of the socket.
  // 按读写方向收尾，只有写侧可以拆分待重发的链。
  void tryToCleanUp(bool isWrite);

  // handle the events notified by epoll. [EventHandler]
  // 把事件循环通知转换为就绪标记，并在需要时取得收发执行权。
  void handleEvents(uint32_t epollEvents) final;

  // wake up when read/write/poll finished.
  // 根据更新后的双向完成位清扫等待项并通知关闭协程。
  void wakeUpAfterLastReadAndWriteFinished(uint32_t flags);

 private:
  // 工作器可直接执行受保护的读写任务，也可持有引用异步调度。
  friend class IOWorker;

  // 统一发布消息及附带的 HTTP 状态，让写任务能识别响应结束。
  std::optional<WriteList> sendImpl(WriteList list, uint32_t extraFlags);
  // Atomically hand the paused read slot back to a read task, including on invalidation.
  // 由响应完成或连接失效的一方接管暂停中的读任务。
  void resumeHttpRead();

  // the inner socket, TCP or RDMA.
  // 持有具体连接资源，析构时 RDMA 所有权移交给设备管理器。
  std::unique_ptr<Socket> socket_;
  // the object that actually handles the io work.
  // 工作器负责调度、消息分发和重试，引用本身不延长其生命周期。
  IOWorker &ioWorker_;
  // connection executor to do RDMA socket close.
  // 弱引用不会阻止工作器停止时释放连接执行器的保活句柄。
  std::weak_ptr<folly::Executor::KeepAlive<>> connExector_;
  // address of the remote server.
  // 出站记录选中的协商地址，入站的地址和端口为零。
  Address serverAddr_;
  // Stable pool identity, independent of the address selected for negotiation.
  // 不随单次选址改变，供失败重试重新在同一端点选路。
  const AddressList endpoint_;
  // packed access-control decision cache, see aclCacheSlot().
  // 初值零表示尚未缓存访问判断，更新时整字原子替换。
  std::atomic<uint64_t> aclCacheSlot_{0};

  // protect the read and write for RDMA connection.
  // 当前收发实现通过原子标志协调任务，未在这些路径获取此互斥锁。
  std::mutex mutex_;

  // the inner state that supports atomic changes.
  // 合并失效、就绪、新通知、HTTP 暂停和双向收尾状态，初始均未置位。
  alignas(folly::hardware_destructive_interference_size) std::atomic<uint32_t> flags_{0};

  // last used time.
  // 构造时开始计时，当前实现仅在进入读任务时刷新。
  std::atomic<RelativeTime> lastUsedTime_ = RelativeTime::now();

  // whether any message has ever been successfully sent on this transport.
  // 首次尝试发送即置真，短写或底层报错也不会将其清零。
  std::atomic<bool> hasSentMessage_{false};

  // cached RDMA-path-suspect verdict (see IOWorker::transportPathSuspect).
  // 初始版本取最大值，首次查询通常需要访问运行时健康表。
  std::atomic<uint64_t> pathVerdictVersion_{std::numeric_limits<uint64_t>::max()};
  // 用最小纳秒值标识尚未记录正常的冷却时长。
  std::atomic<int64_t> pathVerdictCooldownNs_{std::numeric_limits<int64_t>::min()};
  // 仅版本和冷却时长均匹配时才可能直接复用健康结果。
  std::atomic<bool> pathSuspect_{false};

  // Latch the first failure or closure. Errors detected during candidate setup
  // belong to the connect attempt even if transport cleanup happens later.
  // 区分候选阶段、正式连接错误及管理性关闭，避免清理时重复归因。
  enum class CloseReason : uint8_t { kNone = 0, kDeferred, kError, kAdministrative, kUnpublishedError };
  // 关闭与发布竞争同一原子状态，已确定的关闭原因不会被后续通知覆盖。
  std::atomic<CloseReason> closeReason_{CloseReason::kNone};
  // 将握手完成信号的具体实现留在源文件中。
  struct RDMAReadiness;
  // 仅为延迟归因的候选创建，事件线程和等待协程共享其结果。
  std::unique_ptr<RDMAReadiness> rdmaReadiness_;

  // Protocol type (detected on first read).
  // 未收到首字节前保持未知，选定后不再逐帧猜测协议。
  ProtocolType protocolType_ = ProtocolType::kUnknown;

  // for read.
  // 读任务在此累积残帧，交出完整批次前换入下一块接收区。
  IOBufPtr readBuff_ = MessageWrapper::allocate(kMessageReadBufferSize);

  // HTTP parser (created lazily, only for HTTP connections).
  // 仅 HTTP 连接分配解析器，跨请求保留同批到达的后续字节。
  std::unique_ptr<http::HttpParser> httpParser_;

  // for UNIX domain socket.
  // 域套接字接入时缓存内核报告的进程与用户身份。
  std::optional<struct ucred> credentials_;

  // the linked list in writing.
  // 写任务独占已取出的链及首项偏移，挂起后继续使用。
  WriteListWithProgress inWritingList_;
  // the linked list to be written.
  // 多个发送方先把节点放在这里，写任务成批摘取。
  MPSCWriteList mpscWriteList_;

  // post when last read and write are finished.
  // 只通知 closeIB 两侧收尾和等待表扫描已结束，单边操作另等各自的完成通知。
  folly::coro::Baton lastReadAndWriteFinished_;

  // Test-only counter, see closeIBInvocationCount().
  static inline std::atomic<uint64_t> sCloseIBCount_{0};
};
// 异步任务、连接池及请求等待项均可持有连接的共享引用。
using TransportPtr = std::shared_ptr<Transport>;

}  // namespace hf3fs::net
