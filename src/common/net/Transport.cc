#include "common/net/Transport.h"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/SharedPromise.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/experimental/coro/Timeout.h>
#include <folly/logging/xlog.h>
#include <iostream>
#include <memory>
#include <random>
#include <thread>

#include "common/monitor/Recorder.h"
#include "common/net/IOWorker.h"
#include "common/net/MessageHeader.h"
#include "common/net/Socket.h"
#include "common/net/Waiter.h"
#include "common/net/WriteItem.h"
#include "common/net/ib/IBDevice.h"
#include "common/net/ib/IBSocket.h"
#include "common/net/tcp/TcpSocket.h"
#include "common/serde/ClientContext.h"
#include "common/utils/Address.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/Size.h"

namespace hf3fs::net {
namespace {

// 一旦失效就停止正常调度，由读写两侧分别完成清理。
constexpr uint32_t kInvalidatedFlag = 1u << 0u;       // Bit 0
// 读方向已取得执行权，HTTP 暂停期间也保留此位。
constexpr uint32_t kReadAvailableFlag = 1u << 1u;     // Bit 1
// 读任务运行时又收到可读通知，挂起前须再尝试一次。
constexpr uint32_t kReadNewWakedFlag = 1u << 2u;      // Bit 2
// 套接字具备写机会，配合有消息位决定是否启动写任务。
constexpr uint32_t kWriteAvailableFlag = 1u << 3u;    // Bit 3
// 新的可写事件可能与短写交错，供挂起前复查。
constexpr uint32_t kWriteNewWakedFlag = 1u << 4u;     // Bit 4
// 写侧有工作待处理，清空时须防止漏掉并发入队。
constexpr uint32_t kWriteHasMsgFlag = 1u << 5u;       // Bit 5
// 记录上次检查后发布的消息，迫使准备休眠的写任务重新取链。
constexpr uint32_t kWriteNewMsgFlag = 1u << 6u;       // Bit 6
// 读方向已停止使用接收状态，等待写侧也完成收尾。
constexpr uint32_t kLastReadFinished = 1u << 7u;      // Bit 7
// 写侧已处理重试链，允许最后退出的一方清扫旧连接等待项。
constexpr uint32_t kLastWriteFinished = 1u << 8u;     // Bit 8
// HTTP 已交出一笔请求，暂不读取下一笔以保持应答顺序。
constexpr uint32_t kHttpReadPaused = 1u << 9u;        // Bit 9
// 写链排空时还需完成本次 HTTP 请求的读写交接。
constexpr uint32_t kHttpResponsePending = 1u << 10u;  // Bit 10
// 当前 HTTP 响应写完后主动关闭连接，避免继续处理流水线请求。
constexpr uint32_t kHttpCloseAfterWrite = 1u << 11u;  // Bit 11

monitor::CountRecorder readCPUTime{"common_net_read_cpu_time"};
monitor::CountRecorder doWriteCPUTime{"common_net_do_write_cpu_time"};
monitor::CountRecorder writeAllCPUTime{"common_net_write_all_cpu_time"};
monitor::CountRecorder readBytes{"common_net_read_bytes"};
monitor::CountRecorder writeBytes{"common_net_write_bytes"};
monitor::DistributionRecorder batchReadSize{"common_net_batch_read_size"};
monitor::DistributionRecorder batchWriteSize{"common_net_batch_write_size"};

}  // namespace

// 出站 RDMA 候选共享一次握手结果，供事件回调和建连协程交接。
struct Transport::RDMAReadiness {
  // 让就绪、轮询失败或主动关闭中最先到达的一方发布结果。
  void signal(status_code_t code) {
    // 只有首次交换读到假值，后续通知不能改写握手结果。
    if (!signaled.exchange(true, std::memory_order_acq_rel)) {
      // 即使建连协程尚未调用 getFuture，也能在稍后取得这个状态码。
      completion.setValue(code);
    }
  }

  // 记录是否已有发布者取得结果写入权。
  std::atomic<bool> signaled{false};
  // 保存握手完成码，候选能否入池还要复查连接状态。
  folly::coro::SharedPromise<status_code_t> completion;
};

// 绑定套接字、调度工作器和选址信息，供出站与入站工厂共用。
Transport::Transport(std::unique_ptr<Socket> socket, IOWorker &io_worker, Address serverAddr, AddressList endpoint)
    // 接管具体套接字，后续收发始终针对同一对象。
    : socket_(std::move(socket)),
      // 保留工作器引用以便在事件回调中调度任务。
      ioWorker_(io_worker),
      // 弱持有连接执行器的保活对象，允许工作器独立停止。
      connExector_(io_worker.connExecutorWeak()),
      // 记录本次使用的地址类型，析构也依此选择关闭方式。
      serverAddr_(serverAddr),
      // 未传地址组时用单地址构造，入站的零地址会被地址列表过滤。
      endpoint_(endpoint.empty() ? AddressList(serverAddr) : std::move(endpoint)) {}

// 最后一个持有者退出时撤销监听并释放底层连接资源。
Transport::~Transport() {
  // 事件循环可能已经随工作器退出，先尝试提升弱引用。
  if (auto eventLoop = eventLoop_.lock()) {
    // 在套接字描述符失效前撤销本对象的事件注册。
    eventLoop->remove(this);
  }
  // RDMA 套接字的最终回收由设备管理路径接管。
  if (isRDMA()) {
    // 从基类独占指针释放所有权后交给 IBManager，避免重复销毁。
    IBManager::close(IBSocket::Ptr(dynamic_cast<IBSocket *>(socket_.release())));
    // 此处只尝试取得执行器保活引用，未通过它提交关闭任务。
    auto exec = connExector_.lock();
  } else {
    // TCP 和域套接字在这里直接关闭描述符。
    dynamic_cast<TcpSocket *>(socket_.get())->close();
  }
}

// 将工作器已接入的套接字包装成可由事件任务共享的连接。
TransportPtr Transport::create(std::unique_ptr<Socket> socket, IOWorker &io_worker, Address::Type addrType) {
  // 入站连接仅需类型占位，实际对端信息从套接字取得。
  return enable_shared_from_this::create(std::move(socket), io_worker, Address{0, 0, addrType});
}

// 按本次协商地址选择出站套接字，同时保留完整端点供重试。
std::shared_ptr<Transport> Transport::create(Address addr, IOWorker &io_worker, AddressList endpoint) {
  // 地址分类包含使用相同实现的本地和域套接字。
  if (addr.isTCP()) {
    // 只构造 TCP 连接对象，实际建连由后续协程执行。
    return enable_shared_from_this::create(std::make_unique<TcpSocket>(), io_worker, addr, std::move(endpoint));
  // RDMA 需要按工作器配置创建专用套接字。
  } else if (addr.isRDMA()) {
    // 将设备相关配置交给 IBSocket，协商仍由连接池发起。
    return enable_shared_from_this::create(std::make_unique<IBSocket>(io_worker.config_.ibsocket()),
                                           io_worker,
                                           addr,
                                           std::move(endpoint));
  }
  // 未识别的类型无法构造连接，交给连接池处理无效地址。
  return nullptr;
}

// 执行一次选定地址的建连尝试，RDMA 另经 TCP 交换设备与握手信息。
CoTryTask<void> Transport::connect(Address addr,
                                   Duration timeout,
                                   IBSocketRuntime &runtime,
                                   uint32_t slot,
                                   bool *rdmaSetupStarted,
                                   RDMAConnectHistory *history,
                                   RDMAPathPreference preference,
                                   bool trackConnectRPCTimeouts) {
  // 调用方可选择接收设备查询是否成功的阶段标记。
  if (rdmaSetupStarted) {
    // 重置上一次尝试的状态，早期失败不能算作已进入设备建立阶段。
    *rdmaSetupStarted = false;
  }
  // RDMA 数据通道建立前需要可用的控制连接。
  if (addr.isRDMA()) {
    // 保留本次选定的 IP 和端口，用 TCP 作为协商协议。
    auto tcpAddr = Address(addr.ip, addr.port, Address::TCP);
    // 取出工厂为此地址创建的 RDMA 套接字。
    auto ibSocket = dynamic_cast<IBSocket *>(socket_.get());
    // 多地址轮换时约束本地址的总耗时，给其他候选留下机会。
    if (endpoint_.size() > 1) {
      // 设备管理器未就绪时提前结束，避免先耗费 TCP 获取预算。
      if (!IBManager::initialized()) {
        // 将本地设备未初始化与网络超时分开上报。
        co_return makeError(RPCCode::kIBDeviceNotInitialized);
      }
      // One negotiation address gets one failover slice. Acquire TCP once and
      // bind both RDMA RPCs to it, so acquire/response phases cannot each restart
      // that timeout and prevent the next address from being tried.
      // 在获取控制连接前固定本次尝试的截止时间。
      const auto deadline = RelativeTime::now() + timeout;
      // 按选定的单一协商地址获取可用 TCP 连接。
      auto tcpTransport = co_await ioWorker_.acquireTransport(tcpAddr, timeout);
      // 获取失败直接返回原错误，此时尚未开始设备查询。
      CO_RETURN_ON_ERROR(tcpTransport);
      // 扣除等待 TCP 连接的耗时，剩余部分留给设备协商。
      auto remaining = deadline - RelativeTime::now();
      // 即使已取得控制连接，预算耗尽也不能再发起握手。
      if (remaining <= Duration::zero()) {
        // 返回建连超时，让上层决定是否切换地址。
        co_return makeError(RPCCode::kConnectTimeout, "RDMA negotiation timeout after TCP acquisition");
      }
      // 固定反复使用同一条 TCP 连接，避免协商中的每次调用重新获取。
      auto tcpCtx = serde::ClientContext(*tcpTransport, tcpAddr);
      // 将剩余预算、运行时选路状态和槽位传给设备协商，沿用本轮历史与路径偏好。
      co_return co_await ibSocket->connect(tcpCtx,
                                           remaining,
                                           runtime,
                                           slot,
                                           endpoint_,
                                           rdmaSetupStarted,
                                           ioWorker_.config_.rdma_connect_timeout(),
                                           history,
                                           preference,
                                           trackConnectRPCTimeouts);
    }
    // 单地址路径复用默认 RPC 选项，每次协商仍可指定自己的超时。
    static const folly::atomic_shared_ptr<const CoreRequestOptions> connectOptions{
        std::make_shared<CoreRequestOptions>()};
    // 用工作器和目标地址创建上下文，由每次调用自行获取连接。
    auto tcpCtx = serde::ClientContext(ioWorker_, tcpAddr, connectOptions);
    // 单地址沿用每次 RPC 的超时，并将路径失败所需的最小时长设为零。
    co_return co_await ibSocket->connect(tcpCtx,
                                         timeout,
                                         runtime,
                                         slot,
                                         endpoint_,
                                         rdmaSetupStarted,
                                         Duration::zero(),
                                         history,
                                         preference,
                                         trackConnectRPCTimeouts);
  // 使用 TCP 实现的地址无需设备协商。
  } else if (addr.isTCP()) {
    // 取出与地址类型匹配的流式套接字。
    auto tcpSocket = dynamic_cast<TcpSocket *>(socket_.get());
    // 把目标和本次超时直接交给非阻塞建连流程。
    co_return co_await tcpSocket->connect(addr, timeout);
  } else {
    // 未支持的类型返回明确错误，避免把未连接对象交给调用方。
    co_return makeError(StatusCode::kNotImplemented);
  }
}

// 注册事件前准备候选状态，使建连阶段自行解释路径错误。
void Transport::deferPathFailureAttribution() {
  // 创建一次性结果容器，避免首个完成事件早于等待方而丢失。
  rdmaReadiness_ = std::make_unique<RDMAReadiness>();
  // 标记为尚未发布，后续关闭或入池都将竞争这个状态。
  closeReason_.store(CloseReason::kDeferred, std::memory_order_release);
}

// 在指定时间内等候数据通道就绪，并排除通知后又关闭的候选。
CoTryTask<void> Transport::waitForRDMAReady(Duration timeout) {
  // 挂起期间保留连接强引用，避免套接字和握手结果随候选一起销毁。
  auto self = shared_from_this();
  // 后续检查依赖 RDMA 状态机的 READY 状态。
  auto *ib = self->ibSocket();
  // 套接字类型不匹配或未准备候选时没有可等待的握手结果。
  if (!ib || !self->rdmaReadiness_) {
    // 把调用前提缺失报告为参数错误。
    co_return makeError(StatusCode::kInvalidArg, "transport was not prepared for RDMA readiness");
  }
  // 连接池传入的是剩余预算，耗尽时不再挂起。
  if (timeout <= Duration::zero()) {
    // 立即返回握手超时，由候选持有方决定清理及重选。
    co_return makeError(RPCCode::kConnectTimeout, "RDMA handshake timed out");
  }

  // 获取可观察已完成结果的等待对象，兼容事件先到的情况。
  auto future = self->rdmaReadiness_->completion.getFuture();
  // 按微秒限制等待，把异步异常封装为可分类检查的结果。
  auto result = co_await folly::coro::co_awaitTry(folly::coro::timeout(std::move(future), timeout.asUs()));
  // 先识别等待计时器触发，区别于对端返回失败码。
  if (result.hasException<folly::FutureTimeout>()) {
    // 转换为连接池可识别的建连超时。
    co_return makeError(RPCCode::kConnectTimeout, "RDMA handshake timed out");
  }
  // 上层取消等待时单独报告中断。
  if (result.hasException<OperationCancelled>()) {
    // 保留取消语义，避免把它混作普通握手错误。
    co_return makeError(StatusCode::kInterrupted, "RDMA handshake interrupted");
  }
  // 其余异步异常统一进入建连失败路径。
  if (result.hasException()) {
    // 附带底层诊断文本，供连接池记录本次失败。
    co_return makeError(RPCCode::kConnectFailed, result.exception().what().toStdString());
  }
  // 即使等待正常结束，事件线程也可能发布了错误码。
  if (*result != StatusCode::kOK) {
    // 保留轮询或连接关闭给出的具体失败原因。
    co_return makeError(*result, "RDMA handshake failed");
  }
  // 成功信号发出到协程恢复之间可能已经失效或离开就绪状态。
  if (self->invalidated() || !ib->ready()) {
    // 拒绝发布已关闭的候选，避免把旧成功信号当成当前可用性。
    co_return makeError(RPCCode::kSocketClosed, "RDMA transport closed during handshake");
  }
  // 当前检查通过，最终发布仍需与并发关闭竞争。
  co_return Void{};
}

// 在连接池插入候选之前确认尚未发生临时故障或关闭。
bool Transport::enablePathFailureAttribution() {
  // 只有仍处于延迟归因阶段的连接才允许切换。
  auto expected = CloseReason::kDeferred;
  // 原子切换成功后按正式连接归因，失败则由连接池丢弃候选。
  return closeReason_.compare_exchange_strong(expected, CloseReason::kNone, std::memory_order_acq_rel);
}

// 普通消息不附加 HTTP 状态，复用同一异步排队入口。
std::optional<WriteList> Transport::send(WriteList list) { return sendImpl(std::move(list), 0); }

// 把 HTTP 响应和写完后的连接处置方式一起提交。
void Transport::sendHttpResponse(std::string response, bool keepAlive) {
  // 将完整响应作为原始节点入队，跳过二进制组包。
  sendImpl(WriteList(WriteItem::createRaw(std::move(response))),
           // 每次都标记待完成响应，仅非持久连接附带写后关闭标志。
           kHttpResponsePending | (keepAlive ? 0 : kHttpCloseAfterWrite));
}

// 发布待写链，并在消息和可写条件首次同时满足时调度写任务。
std::optional<WriteList> Transport::sendImpl(WriteList list, uint32_t extraFlags) {
  // 入队前将等待项关联到本连接，剔除期间已完成的请求。
  list.setTransport(shared_from_this());
  // 所有请求均已失效时没有节点可交给并发队列。
  if (list.empty()) {
    // 空链无需启动写任务，也不作为连接故障返回。
    return std::nullopt;
  }
  // 先入队再置位，正在运行的写任务可能在下方更新标志前就摘走节点。
  mpscWriteList_.add(std::move(list));

  // This is the first write item. Try to start a write task.
  // 原子发布工作和新消息标记，旧值用于判断谁负责启动写任务。
  auto flags = flags_.fetch_or(kWriteHasMsgFlag | kWriteNewMsgFlag | extraFlags);
  // 连接有效、原来无消息且已可写时，本次入队补齐最后一个条件。
  if ((flags & (kInvalidatedFlag | kWriteHasMsgFlag)) == 0 && (flags & kWriteAvailableFlag) != 0) {
    // 工作器可能内联执行，也可持有连接引用交给执行线程。
    ioWorker_.startWriteTask(this, false);
  // 失效可能发生在绑定和发布之间，此时不能依靠后续可写通知。
  } else if (UNLIKELY(flags & kInvalidatedFlag)) {
    // 这里摘取共享队列，返回链也可能包含其他发送方的请求，是否再投由调用方决定。
    return mpscWriteList_.takeOut().extractForRetry();
  }
  // 正常路径只确认已交接，调用方还要等待应答或失败信号。
  return std::nullopt;
}

// 将 HTTP 暂停时保留的读执行权交回给唯一一个后续任务。
void Transport::resumeHttpRead() {
  // The HTTP read task keeps kReadAvailableFlag while waiting for its response.
  // Only one of response completion and invalidation may claim that read slot.
  // 原子清除暂停位，应答写完和失效通知可能同时尝试接管。
  auto flags = flags_.fetch_and(~kHttpReadPaused);
  // 只有看到旧暂停位的一方能启动后继，防止两个任务同时解析。
  if (flags & kHttpReadPaused) {
    // 重新检查失效状态，已关闭时走静默清理，否则继续读取。
    ioWorker_.startReadTask(this, invalidated(), false);
  }
}

// 允许多方并发报告失效，固定关闭原因并补齐尚未运行的清理任务。
void Transport::invalidate(bool logError /* = true */) {
  // 先读取归因阶段，决定错误属于建连尝试还是正式连接。
  auto expected = closeReason_.load(std::memory_order_acquire);
  // 只允许未关闭的状态参与竞争，已有原因时保留第一次决定。
  while (expected == CloseReason::kNone || expected == CloseReason::kDeferred) {
    // 默认按管理性关闭处理，避免主动淘汰被记为路径故障。
    auto reason = CloseReason::kAdministrative;
    // 日志开关同时决定本次是否作为错误归因。
    if (logError) {
      // 未发布候选由建连流程处理，正式连接的错误留给清理路径上报。
      reason = expected == CloseReason::kDeferred ? CloseReason::kUnpublishedError : CloseReason::kError;
    }
    // 比较失败会刷新预期状态，下一轮按最新发布阶段重新决定原因。
    if (closeReason_.compare_exchange_weak(expected, reason, std::memory_order_acq_rel)) {
      // 成功记录原因后不再让后续失效调用覆盖它。
      break;
    }
  }
  // mask a invalidated flag and try to start a write task with error mark.
  // 同时占住读写启动条件，旧值显示哪些方向还缺少清理任务。
  auto flags = flags_.fetch_or(kInvalidatedFlag | kReadAvailableFlag | kWriteAvailableFlag | kWriteHasMsgFlag);
  // 仅首次标记失效的一方负责从连接管理器移除并通知握手等待者。
  if ((flags & kInvalidatedFlag) == 0) {
    // 先撤出连接池，防止新的获取操作继续选中此连接。
    ioWorker_.remove(shared_from_this());
    // 只有准备过握手等待对象的连接才需要发送关闭结果。
    if (rdmaReadiness_) {
      // 若尚无就绪或轮询错误通知，用关闭码结束握手等待。
      rdmaReadiness_->signal(RPCCode::kSocketClosed);
    }
  }
  // if no read task is executing, start one.
  // 暂停中的 HTTP 读侧虽然保留可读位，却没有任务在运行。
  if (flags & kHttpReadPaused) {
    // 通过暂停位竞争启动清理，避免与应答完成重复恢复。
    resumeHttpRead();
  // 普通读侧没有执行权持有者时，需要主动补一个错误任务。
  } else if ((flags & kReadAvailableFlag) == 0) {
    // 直接走读侧收尾，不再从失效套接字取数据。
    ioWorker_.startReadTask(this, true, logError);
  }
  // if no write task is executing, start one.
  // 旧状态缺少可写或有消息中的任一条件时，没有正常写任务负责清理。
  if ((flags & kWriteAvailableFlag) == 0 || (flags & kWriteHasMsgFlag) == 0) {
    // 启动错误写任务以回收或转交尚未发送的节点。
    ioWorker_.startWriteTask(this, true, logError);
  }
}

// 读取原子失效位，无需等待读写两侧全部退出。
bool Transport::invalidated() const { return flags_ & kInvalidatedFlag; }

// 为需要关闭 RDMA 通道的超时调用方提供异步收尾入口。
CoTask<void> Transport::closeIB() {
  // TCP 调用此接口直接结束，不进入队列对关闭流程。
  if (isRDMA()) {
    sCloseIBCount_.fetch_add(1, std::memory_order_relaxed);
    // 先禁止继续使用连接并推动两个方向完成清理。
    invalidate();
    XLOGF(DBG, "Wait ib socket {} last read/write finished begin", fmt::ptr(socket_.get()));
    // 等待读写任务交出执行权并完成一次等待表扫描，无需等换连接重发的请求返回。
    co_await lastReadAndWriteFinished_;
    XLOGF(DBG, "Wait ib socket {} last read/write finished end", fmt::ptr(socket_.get()));
    // 对已建立的队列对，底层尝试优雅关闭后仍会请求切到错误态，切换失败只记日志。
    co_await dynamic_cast<IBSocket *>(socket_.get())->close();
  }
}

// 接收入站连接时采集 UNIX 域对端的内核身份。
Result<Void> Transport::getPeerCredentials() {
  // 其他地址类型不适用本地进程凭据查询。
  if (!serverAddr_.isUNIX()) {
    // skip if it is not a UNIX domain socket.
    // 允许普通网络连接继续注册，凭据保持为空。
    return Void{};
  }

  // 用局部对象接收结果，只在查询成功后写回连接。
  struct ucred credentials {};
  // 向内核提供凭据结构的可写字节数。
  socklen_t len = sizeof(credentials);
  // 在已接入的描述符上查询进程号、用户号及组号。
  int ret = ::getsockopt(socket_->fd(), SOL_SOCKET, SO_PEERCRED, &credentials, &len);
  // 系统调用失败时不能将默认填充值当作真实身份。
  if (UNLIKELY(ret == -1)) {
    auto msg = fmt::format("::getsockopt({}) failed: errno {}", socket_->fd(), errno);
    XLOGF(ERR, msg);
    // 把错误传回接入方，使其停止后续注册。
    return makeError(RPCCode::kSocketError, std::move(msg));
  }
  // 缓存成功读取的凭据，供连接存续期间查询。
  credentials_ = credentials;
  // 接入流程可以继续将该连接登记到事件循环。
  return Void{};
}

// 按读就绪、写就绪或消息到达三类条件复用挂起协议。
template <uint32_t CheckAndRemove, uint32_t WantToRemove, MethodName Name>
Transport::Action Transport::tryToSuspend() {
  // 取得初始快照，后续比较交换失败时直接使用更新后的值。
  auto flags = flags_.load(std::memory_order_acquire);
  // 反复核对并发通知，直到决定重试、交还执行权或结束连接。
  while (true) {
    // 失效优先于新事件，否则清理可能一直被重试延后。
    if (UNLIKELY(flags & kInvalidatedFlag)) {
      // 通知当前任务转入对应方向的收尾流程。
      return Action::Fail;
    // 自上次检查以来有同类通知到达，不能直接清掉执行条件。
    } else if ((flags & CheckAndRemove)) {
      // 消费新通知位并保留执行权，由当前任务重新检查实际数据。
      flags_ &= ~CheckAndRemove;
      static monitor::CountRecorder recorder(fmt::format("common_{}_retry", Name.str()));
      recorder.addSample(1);
      // 不依赖下一次边沿通知，立即回到收发循环。
      return Action::Retry;
    }
    // 仅撤销调用方指定的可用位或有消息位，保留其他方向的状态。
    auto newFlags = flags & ~WantToRemove;
    // 仅当快照未变时交还执行权，否则重新检查可能插入的唤醒。
    if (LIKELY(flags_.compare_exchange_strong(flags, newFlags))) {
      // wait next epoll.
      static monitor::CountRecorder recorder(fmt::format("common_{}_suspend", Name.str()));
      recorder.addSample(1);
      // 此后由新就绪事件或消息入队负责重新启动任务。
      return Action::Suspend;
    }
  }
}

// 独占接收区，分派完整的二进制消息批次或单笔 HTTP 请求，直到暂停、暂时无数据或出错。
void Transport::doRead(bool error, bool logError /* = true */) {
  // 连接池用本次读任务进入时刻判断空闲过期。
  lastUsedTime_.store(RelativeTime::now(), std::memory_order_release);

  // 让正常挂起、HTTP 移交及错误退出都记录本轮读耗时。
  auto guard = folly::makeGuard([startTime = std::chrono::steady_clock::now()] {
    auto elapsed = std::chrono::steady_clock::now() - startTime;
    readCPUTime.addSample(std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count());
  });

  // 错误任务只负责结束读侧，无需再探测套接字。
  if (UNLIKELY(error)) {
    XLOGF_IF(WARNING, logError, "transport {} read error notified by epoll", describe());
    // 以读方向进入统一清理，未发消息由写任务接管。
    return tryToCleanUp(false);
  }

  // 消费启动时已有的通知，之后到达的可读事件留给挂起前复查。
  flags_ &= ~kReadNewWakedFlag;
  // 反复处理已缓存字节并继续接收，尽量耗尽本次边沿触发的数据。
  while (true) {
    // 已识别 HTTP 时先让解析器处理上次保留的流水线字节。
    if (UNLIKELY(protocolType_ == ProtocolType::kHTTP)) {
      // Also parse retained pipeline bytes before recv: edge-triggered epoll
      // need not notify us again for data already consumed from the socket.
      // 即使本轮没有新字节，解析器内部也可能已有完整的下一笔请求。
      auto parseResult = httpParser_->feed(readBuff_->data(), readBuff_->length());
      // 解析器保存了所需字节，接收区可从头复用，避免重复喂入。
      readBuff_->clear();
      // 格式错误后无法继续沿当前请求边界读取。
      if (parseResult == http::ParseResult::kError) {
        XLOGF_EVERY_MS(WARNING, 1000, "transport {} HTTP parse error: {}", describe(), httpParser_->errorReason());
        // 放弃连接，避免将错误请求的余量解释为下一笔请求。
        return tryToCleanUp(false);
      }
      // 仅完整请求可以移交，缺少字节时继续向下接收。
      if (parseResult == http::ParseResult::kComplete) {
        // 在重置解析器前复制当前请求，分派后不再借用其内部状态。
        auto request = httpParser_->request();
        // 丢弃已消费部分并保留同批到达的后续请求字节。
        httpParser_->reset();

        // Keep the read slot until this response drains. This gives each HTTP
        // connection one in-flight request, preserves response order and applies
        // socket backpressure without an unbounded pending-request queue.
        // 发布暂停状态但保留读执行权，限制同一连接仅处理一个 HTTP 请求。
        auto flags = flags_.fetch_or(kHttpReadPaused);
        // 若失效先发生，关闭方可能已把当前读任务视为仍在执行。
        if (flags & kInvalidatedFlag) {
          // 主动交回暂停位置，让错误读任务完成清理。
          resumeHttpRead();
          // 失效连接不再把这笔请求提交给处理器。
          return;
        }
        // Tail handoff: the response may finish synchronously and resume reading,
        // so do not access the parser or read buffer after dispatching.
        // 持有连接引用分派请求，响应可能内联写完并立即恢复读取。
        ioWorker_.processHttpMsg(std::move(request), shared_from_this());
        // 交接后立即返回，不再访问可能已由后继任务接管的缓冲。
        return;
      }
    }

    // 只向尾部空闲区接收，保留前面尚未收齐的二进制帧。
    auto result = socket_->recv(folly::MutableByteRange{readBuff_->writableTail(), readBuff_->tailroom()});
    // 底层报告关闭或收取失败时无法安全续接当前字节流。
    if (UNLIKELY(result.hasError())) {
      XLOGF(WARNING, "transport {} receive failed: {}", describe(), result.error());
      // 由读侧发起失效并推动写侧处理残余请求。
      return tryToCleanUp(false);
    }

    // 取出实际填入尾部的字节数，稍后据此扩展有效区。
    auto readSize = result.value();
    // 成功返回零表示本轮没有更多数据，需要协调下一次唤醒。
    if (readSize == 0) {
      // 在撤销读执行权前检查是否又有可读事件到达。
      auto action = tryToSuspend<kReadNewWakedFlag, kReadAvailableFlag, "read_available">();
      // 已交还执行权时不得再碰连接的接收区。
      if (action == Action::Suspend) {
        // 保留残帧，由后续读任务继续填充。
        return;
      // 并发唤醒已被当前任务接收，无需等待新的事件。
      } else if (action == Action::Retry) {
        // 回到循环重新尝试解析或读取。
        continue;
      // 挂起前发现连接已经失效，须完成读方向清理。
      } else if (action == Action::Fail) {
        XLOGF(WARNING, "transport {} ready to delete in read", describe());
        // 登记本方向已退出，让等待关闭的协程有机会继续。
        return tryToCleanUp(false);
      }
    }

    readBytes.addSample(readSize);
    batchReadSize.addSample(readSize);
    // 将实际接收量纳入有效区，解析器只能读取这些已写入字节。
    readBuff_->append(readSize);

    // Detect protocol on first data received.
    // 只在连接首次取得数据时选择协议，后续正文可能以任意字节开头。
    if (UNLIKELY(protocolType_ == ProtocolType::kUnknown) && readBuff_->length() > 0) {
      // 查看有效区起点，不消耗协议标记本身。
      uint8_t firstByte = *readBuff_->data();
      // 按首字节最高位分流，二进制魔数的两个压缩变体均满足条件。
      if (firstByte >= 0x80) {
        // 先选择按帧读取，具体魔数和校验值稍后由处理器核验。
        protocolType_ = ProtocolType::kBinary;
      } else {
        // 低于分界的首字节交由 HTTP 语法检查。
        protocolType_ = ProtocolType::kHTTP;
        // 按需创建解析器，跨多轮接收累积请求行、头部和正文。
        httpParser_ = std::make_unique<http::HttpParser>();
        XLOGF(DBG, "transport {} detected HTTP protocol", describe());
      }
    }

    // The next iteration feeds only these newly received HTTP bytes.
    // HTTP 字节必须交给循环顶部的解析器，不能按二进制长度解释。
    if (UNLIKELY(protocolType_ == ProtocolType::kHTTP)) {
      // 保持刚追加的数据，下一轮喂入后再清空。
      continue;
    }

    // Binary serde path (original logic).
    // 将接收区暂交分帧游标，扫描结束后再决定复用还是另配。
    MessageWrapper msgWrapper(std::move(readBuff_));
    // 仅在固定头完整时读取当前帧长，逐个跳过同批完整帧。
    while (msgWrapper.headerComplete()) {
      // check message size.
      // 这里检查的是线上正文长度，固定帧头不计入协议上限。
      auto size = msgWrapper.header().size;
      // 在根据对端给出的长度扩容前拒绝超限帧。
      if (UNLIKELY(size >= kMessageMaxSize)) {
        XLOGF(ERR, "transport {} receive a message with too large size: {}", describe(), size);
        // 此时尚未分派本批，前面已跳过的完整帧也随缓冲丢弃。
        return tryToCleanUp(false);
      }
      // 校验当前有效区是否已经包含完整头部和全部正文。
      if (msgWrapper.messageComplete()) {
        // read a full message.
        // 前移至下一帧，已跳过的完整帧仍保留在同一底层缓冲。
        msgWrapper.next();
      } else {
        // 一旦遇到残帧就停止扫描，留待下次接收补齐。
        break;
      }
    }

    // 游标已经前移说明至少一帧可以立即分派。
    if (msgWrapper.hasMessages()) {
      // allocate a new read buffer with remaining incomplete message.
      // 先分离残帧到新接收区，避免与处理器并发改写同一批数据。
      readBuff_ = msgWrapper.createFromRemain(kMessageReadBufferSize);
      // seek to beginning of the buffer and process this batch of messages.
      // 回到旧区首帧，使处理器能够遍历全部已收齐的消息。
      msgWrapper.seekBegin();
      // 连同连接引用移交完整批次，后续校验和请求分派由处理器负责。
      ioWorker_.processMsg(std::move(msgWrapper), shared_from_this());
    // 首帧尚未收齐且原区连完整帧都放不下，须在下次接收前扩容。
    } else if (msgWrapper.headerComplete() && msgWrapper.messageLength() > msgWrapper.capacity()) {
      // 根据已知帧长扩大接收区并复制已收前缀。
      readBuff_ = msgWrapper.createFromRemain(kMessageReadBufferSize);
    } else {
      // message is not complete, and the tail spase is enough to store the remaining part.
      // 头部不足或容量已足够时直接取回原区，避免额外复制。
      readBuff_ = msgWrapper.detach();
    }
  }
}

// 独占在写链，合并新入队数据并推进短写，空闲时交还写执行权。
void Transport::doWrite(bool error, bool logError /* = true */) {
  // 统计本轮写任务耗时，包含提前挂起和出错清理。
  auto guard = folly::makeGuard([startTime = std::chrono::steady_clock::now()] {
    auto elapsed = std::chrono::steady_clock::now() - startTime;
    doWriteCPUTime.addSample(std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count());
  });

  // 错误入口跳过正常发送，避免将残帧继续交给失效连接。
  if (UNLIKELY(error)) {
    XLOGF_IF(WARNING, logError, "transport {} write error notified by epoll", describe());
    // 按写侧职责拆分可重发请求并释放其余节点。
    return tryToCleanUp(true);
  }

  // 清除启动前的旧通知，后续并发入队和可写事件将重新置位。
  flags_ &= ~(kWriteNewMsgFlag | kWriteNewWakedFlag);
  // 每轮先摘取新批次，旧链的短写部分始终排在新批次之前。
  while (true) {
    // 1. collect items to write.
    // 从共享队列取得当前批次，之后的入队由新消息位提示。
    auto newList = mpscWriteList_.takeOut();
    // 只有新旧两条链都空时，才可以提交尾部缓存并考虑挂起。
    if (newList.empty() && inWritingList_.empty()) {
      // RDMA 在此提交未满的尾槽，相关写节点已回收，即使 flush 报错也不会在这里重发。
      socket_->flush();
      // 刷新标志快照，检查取链期间是否发布了 HTTP 响应。
      auto flags = flags_.load(std::memory_order_acquire);
      // HTTP 响应排空后还承担恢复读侧或关闭连接的职责。
      if (flags & kHttpResponsePending) {
        // 已失效时不能按持久连接恢复正常读取。
        if (flags & kInvalidatedFlag) {
          // 由写方向完成失效清理，暂停的读侧交给失效流程接管。
          return tryToCleanUp(true);
        }
        // 刚取完空链就可能有新响应入队，必须先重新收集。
        if (flags & kWriteNewMsgFlag) {
          // A response may have been published after takeOut(). Collect it
          // before treating the empty local write list as a completed response.
          // 消费本次新消息提示，保留响应待完成状态。
          flags_ &= ~kWriteNewMsgFlag;
          // 再次摘取队列，避免把尚未写出的响应视作已经排空。
          continue;
        }
        // 在同一次状态更新中释放写任务并清除本笔 HTTP 处置标记。
        auto newFlags = flags & ~(kWriteHasMsgFlag | kHttpResponsePending | kHttpCloseAfterWrite);
        // 快照已变时不能沿用旧的空队列结论。
        if (!flags_.compare_exchange_strong(flags, newFlags)) {
          // 回到取链步骤，重新判断并发消息和关闭通知。
          continue;
        }
        // Release the write slot before resuming: inline I/O can immediately
        // process another request and start its response on this same thread.
        // 使用清位前保存的策略决定当前响应之后是否允许下一笔请求。
        if (flags & kHttpCloseAfterWrite) {
          // 非持久连接按主动关闭处理，避免归因为网络错误。
          invalidate(false);
        } else {
          // 持久连接恢复暂停的读任务，可能立即解析已缓存的下一笔请求。
          resumeHttpRead();
        }
        // 写执行权已经交出，后续响应可由其他任务处理。
        return;
      }
      // 普通队列空时只撤销有消息位，保留套接字可写条件。
      auto action = tryToSuspend<kWriteNewMsgFlag, kWriteHasMsgFlag, "write_has_msg">();
      // 成功挂起后由下一次入队负责触发写任务。
      if (action == Action::Suspend) {
        // 退出当前写循环，不再访问已交还的在写链。
        return;
      // 并发生产者已发布新节点，继续沿用当前写执行权。
      } else if (action == Action::Retry) {
        // 重新摘取消息，避免依赖额外的可写事件。
        continue;
      // 挂起竞争中遇到失效，转去处理仍可能入队的节点。
      } else if (action == Action::Fail) {
        XLOGF(WARNING, "transport {} ready to delete in write", describe());
        // 由写侧完成最后一次队列清扫。
        return tryToCleanUp(true);
      }
    }

    // 2. concat write item list.
    // 本轮取得新节点时才需要修改私有链边界。
    if (!newList.empty()) {
      // 把新批次接在旧链之后，保留原首项的累计发送偏移。
      inWritingList_.concat(std::move(newList));
    }

    // 3. write remain data.
    // 仅有待写字节时才构造向量并调用底层发送。
    if (!inWritingList_.empty()) {
      // 连续提交当前链，直到写完、短写或发生错误。
      auto action = writeAll();
      // 等待可写条件时保留在写链和首项进度。
      if (action == Action::Suspend) {
        // 让下次可写事件接手续写，当前任务停止访问私有链。
        return;
      // 套接字报错或短写时发现失效都需进入重试筛选。
      } else if (action == Action::Fail) {
        XLOGF(WARNING, "transport {} ready to delete in write", describe());
        // 把剩余节点交给写侧清理，正常写完或立即重试则继续外层循环。
        return tryToCleanUp(true);
      }
    }
  }
}

// 按向量批次发送私有链，返回外层任务下一步应采取的动作。
Transport::Action Transport::writeAll() {
  // 单独统计实际推进在写链的耗时，包含短写返回。
  auto guard = folly::makeGuard([startTime = std::chrono::steady_clock::now()] {
    auto elapsed = std::chrono::steady_clock::now() - startTime;
    writeAllCPUTime.addSample(std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count());
  });

  // 单次最多提交 64 个连续片段，剩余节点由后续批次处理。
  constexpr uint32_t kMaxBatchSize = 64;
  // 栈上只存各片段的地址和长度，消息字节仍由节点持有。
  struct iovec iov[kMaxBatchSize];

  // 只要链上还有未提交节点就继续构造下一批。
  while (!inWritingList_.empty()) {
    // 本批期望量用于和底层实际接纳量比较。
    size_t expectedWriteSize = 0;
    // 首段从短写偏移开始，返回向量数并汇总各段字节数。
    uint32_t len = inWritingList_.toIOVec(iov, kMaxBatchSize, expectedWriteSize);
    // 在调用底层发送前记录曾尝试写入，即使本次返回错误也会保持置位。
    hasSentMessage_.store(true, std::memory_order_release);
    // TCP 可能只写入部分字节，RDMA 也可能仅复制到本地发送块。
    auto result = socket_->send(iov, len);
    // 出错时整批都未调用 advance，已被底层接纳的前缀也可能随原节点重发。
    if (result.hasError()) {
      // 通知外层失效连接，不能继续在同一字节流上续写。
      return Action::Fail;
    }

    writeBytes.addSample(result.value());
    batchWriteSize.addSample(result.value());
    // 仅按实际接纳量释放完整节点并记录首个残余节点的偏移。
    inWritingList_.advance(result.value());
    // 实际写入低于预期时，未交付的后缀仍在私有链上。
    if (result.value() < expectedWriteSize) {
      // 有新可写通知就重试，否则撤销可写位并保留有消息位。
      return tryToSuspend<kWriteNewWakedFlag, kWriteAvailableFlag, "write_available">();
    }
  }
  // 私有链已排空，外层还需检查并发入队和底层尾部缓存。
  return Action::OK;
}

// 任一方向出错都推动另一侧收尾，写侧先移交重试再通知双向结束。
void Transport::tryToCleanUp(bool isWrite) {
  // try to start both read and write task with error flag.
  // 先统一标记失效并补齐缺失的错误任务，已锁定的关闭原因保持不变。
  invalidate();

  // Candidate setup already handles path selection and attribution for its failures.
  // 仅正式连接错误进入路径故障判断，跳过主动关闭和未发布候选。
  if (closeReason_.load(std::memory_order_acquire) == CloseReason::kError) {
    // 由工作器进一步检查 RDMA 远端网卡、本地端口及完成通知状态。
    ioWorker_.markTransportPathFailure(*this);
  }

  // 只有写任务能接管在写链，读侧不碰部分发送的节点。
  if (isWrite) {
    // clean up write status.
    // 筛出仍有重试预算的请求，换连接后从完整帧起点重发。
    auto retryList = inWritingList_.extractForRetry();
    // 追加尚未被写任务摘取的可重发项，两批均先解除旧连接绑定。
    retryList.concat(mpscWriteList_.takeOut().extractForRetry());
    // 没有可重发请求时直接进入写完成通知。
    if (!retryList.empty()) {
      // 交给工作器按原地址组过滤存活请求并延迟重发，无需等重试完成。
      ioWorker_.retryAsync(endpoint_, std::move(retryList));
    }
    // 重试交接后再设置写完成位，避免清扫误伤已准备改绑的请求。
    wakeUpAfterLastReadAndWriteFinished(flags_ |= kLastWriteFinished);
  } else {
    // 读侧只发布自身完成位，最后到达的一侧执行共同收尾。
    wakeUpAfterLastReadAndWriteFinished(flags_ |= kLastReadFinished);
  }
}

// 事件循环回调先驱动底层轮询，再根据旧标志决定由谁启动收发。
void Transport::handleEvents(uint32_t epollEvents) {
  // 1. poll socket.
  // 将 epoll 事件交给具体套接字处理，RDMA 还可在此推进完成队列。
  auto results = socket_->poll(epollEvents);
  // 轮询错误会同时影响读写，并可能结束正在等待的握手。
  bool error = results.hasError();

  // 2. construct mask from events of poll.
  // 出错时为两个方向都生成通知，让尚未运行的任务有机会清理。
  Socket::Events events = error ? (Socket::kEventReadableFlag | Socket::kEventWritableFlag) : results.value();
  // 读方向可独立于写方向启动。
  bool doRead = events & Socket::kEventReadableFlag;
  // 写方向还需配合已有消息才能启动任务。
  bool doWrite = events & Socket::kEventWritableFlag;
  // 只有准备过候选握手的连接需要向建连协程反馈结果。
  if (rdmaReadiness_) {
    // 轮询错误可能与成功通知后的入池操作并发。
    if (error) {
      // Record a provisional CQ error before any asynchronous cleanup. If it
      // follows a readiness signal, publication may be racing with this poll.
      // 只尝试撤销仍在等待发布的候选。
      auto expected = CloseReason::kDeferred;
      // 抢先记录未发布错误可使连接池的发布检查失败，已发布状态不被覆盖。
      closeReason_.compare_exchange_strong(expected, CloseReason::kUnpublishedError, std::memory_order_acq_rel);
      // 用原轮询错误唤醒握手等待者，已发送的成功信号不会被改写。
      rdmaReadiness_->signal(results.error().code());
    // 可写通知还须配合底层真正就绪，且先前没有发布过握手结果。
    } else if (doWrite && !rdmaReadiness_->signaled.load(std::memory_order_relaxed) && ibSocket()->ready()) {
      // 允许建连协程恢复检查，最终能否入池仍由发布竞争决定。
      rdmaReadiness_->signal(StatusCode::kOK);
    }
  }
  // 先合并本轮各方向通知，再一次性更新连接状态。
  uint32_t mask = 0;
  // 可读时既要允许新任务启动，也要提醒正在运行的读任务。
  if (doRead) {
    // 保留新唤醒位，避免读任务恰在本次通知后挂起。
    mask |= (kReadAvailableFlag | kReadNewWakedFlag);
  }
  // 可写事件同样可能与正在进行的短写交错。
  if (doWrite) {
    // 同时设置可写条件和挂起前需要复查的通知位。
    mask |= (kWriteAvailableFlag | kWriteNewWakedFlag);
  }

  // 3. start read/write tasks based on flags.
  // 从原子更新前的状态判断执行权归属，避免与并发入队重复调度。
  auto flags = flags_.fetch_or(mask);
  // 已失效连接由此前启动的清理路径负责收尾。
  if (UNLIKELY(flags & kInvalidatedFlag)) {
    // broken connection. do nothing.
    // 不再根据迟到的事件安排正常收发。
    return;
  }
  // HTTP 暂停时保留了读执行权，普通事件分支无法启动错误读任务。
  if (error && (flags & kHttpReadPaused)) {
    // The paused read slot prevents epoll from starting a reader. A socket
    // error must still release that slot and discard the pending response.
    // 强制失效以接管暂停读侧，并阻止继续分派流水线请求。
    invalidate();
    // fetch_or(mask) above already claimed a suspended writer's available bit.
    // invalidate() therefore sees it as active; finish that claimed task here.
    // 旧状态有数据但不可写，本次事件已补齐可写条件，失效流程会认为写任务已在运行。
    if ((flags & kWriteAvailableFlag) == 0 && (flags & kWriteHasMsgFlag) != 0) {
      // 由取得该执行权的事件回调补发错误写任务，避免写完成位无人设置。
      ioWorker_.startWriteTask(this, true);
    }
    // 暂停异常已单独处理，跳过通用调度避免重复启动。
    return;
  }
  // 仅从原先没有读执行权的状态启动读任务，已有任务会观察新通知位。
  if (doRead && LIKELY((flags & kReadAvailableFlag) == 0)) {
    // 将轮询错误标记一并传递，决定实际读取还是清理。
    ioWorker_.startReadTask(this, error);
  }
  // 当已有消息且本次首次补齐可写条件时由事件侧启动，否则交给入队方或现有任务。
  if (doWrite && LIKELY((flags & (kWriteAvailableFlag)) == 0 && (flags & kWriteHasMsgFlag) != 0)) {
    // 写任务按轮询结果继续推进私有链或进入错误收尾。
    ioWorker_.startWriteTask(this, error);
  }
}

// 根据本方向置位后的原子结果决定是否已经可以唤醒关闭协程。
void Transport::wakeUpAfterLastReadAndWriteFinished(uint32_t flags) {
  // 两个位分别由读写任务在各自不再使用连接状态时设置。
  constexpr auto kAllFinished = (kLastReadFinished | kLastWriteFinished);
  // 先结束的一侧只记录完成，由观察到两位齐全的一侧执行通知。
  if ((flags & kAllFinished) == kAllFinished) {
    // 仍绑定本连接的请求按 kTimeout 唤醒，已解绑的重试项跳过本次扫描，原定时任务仍有效。
    Waiter::instance().clearPendingRequestsOnTransportFailure(this);
    // 最后通知等待关闭的协程，允许其进入底层 RDMA 关闭流程。
    lastReadAndWriteFinished_.post();
  }
}

}  // namespace hf3fs::net
