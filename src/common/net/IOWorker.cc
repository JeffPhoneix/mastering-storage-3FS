#include "common/net/IOWorker.h"

#include <folly/Executor.h>
#include <folly/experimental/coro/Sleep.h>
#include <memory>

#include "common/net/Transport.h"
#include "common/net/tcp/TcpSocket.h"
#include "common/utils/Address.h"

namespace hf3fs::net {

// 为客户端或服务组启动专属事件循环，实际收发可转交外部线程池。
Result<Void> IOWorker::start(const std::string &name) {
  // 线程名前缀追加 EL，传入读取器让各循环在运行中观察轮询配置。
  return eventLoopPool_.start(name + "EL", config_.rdma_poll_interval_getter());
}

// 按重试、建连、事件分派、连接引用的顺序收尾。
void IOWorker::stopAndJoin() {
  // 原子置最低位并取旧值，保留此前已登记的重试数量。
  auto flags = flags_.fetch_or(kStopFlag);
  // 高位非零表示仍有重试占用工作器，单独的停止位无需等待。
  while (flags > kStopFlag) {
    XLOGF(INFO, "Waiting for {} tasks to finish...", (flags >> 1));
    // 每 100 毫秒复查一次，停止位不取消已安排的休眠，醒来后仍会尝试发送。
    std::this_thread::sleep_for(100ms);
    // 重新读取任务退出守卫扣减后的计数。
    flags = flags_.load(std::memory_order_acquire);
  }

  // Stop the connection manager: signal stop and wait for all async tasks.
  // connectLoop checks stopped_ before each attempt and uses short timeouts
  // when stopped, so this should complete relatively quickly.
  // 管理器以 kConnectFailed 唤醒尚未完成的建连等待者，再等建连和超时任务退出。
  connMgr_.stopAndJoin();

  // 建连方不再登记新描述符后，停止并等待每个事件线程。
  eventLoopPool_.stopAndJoin();
  // 同时清空出站池和入站表，其他强引用仍可能保留传输对象。
  dropConnections(true, true);
  // 最后撤下连接执行器的共享保活句柄，外层随后可汇合线程池。
  connExectorShared_.store(std::shared_ptr<folly::Executor::KeepAlive<>>());
}

// 将监听器分离出的流套接字包装成受连接管理器跟踪的入站连接。
Result<TransportPtr> IOWorker::addTcpSocket(folly::NetworkSocket sock, bool isDomainSocket /* = false */) {
  // 以原始描述符构造 TcpSocket，由它接手底层资源。
  auto tcp = std::make_unique<TcpSocket>(sock.toFd(), config_.log_debug_info());
  // 设置非阻塞和执行时关闭标志，域套接字跳过 IPv4 查询，失败直接返回。
  RETURN_AND_LOG_ON_ERROR(tcp->init(isDomainSocket));

  // 在转移套接字前保存初始化所得的对端地址类型。
  auto type = tcp->peerAddr().type;
  // 按类型构造零 IP 和端口的服务端地址，使入站连接没有出站组键。
  auto transport = Transport::create(std::move(tcp), *this, type);
  // 仅域套接字读取对端凭据，读取失败时尚未向连接表发布。
  RETURN_AND_LOG_ON_ERROR(transport->getPeerCredentials());

  // 事件循环只保存弱引用，先用对象地址作键把连接留在入站表中。
  connMgr_.addIncome(transport);

  // 用边沿触发监听可读和可写，流连接无需周期补查。
  auto result = eventLoopPool_.add(transport, (EPOLLIN | EPOLLOUT | EPOLLET));
  // 注册失败时连接无法收到事件，不能留在入站表中。
  if (UNLIKELY(!result)) {
    // 按刚登记的对象身份撤销管理器持有的引用。
    connMgr_.remove(transport);
    // 将原始登记错误返回监听器，由它继续接收下一条连接。
    RETURN_AND_LOG_ON_ERROR(result);
  }

  // 事件线程可能已因错误将连接移出入站表，返回值只确认本次登记成功。
  return Result<TransportPtr>(std::move(transport));
}

// 接管握手服务接受的套接字，使首条消息能经完成队列被发现。
Result<TransportPtr> IOWorker::addIBSocket(std::unique_ptr<IBSocket> sock) {
  // 明确标记为 RDMA，后续事件由 IB 套接字解释。
  auto transport = Transport::create(std::move(sock), *this, Address::RDMA);
  // 在可能发生回调前先保留入站连接的强引用。
  connMgr_.addIncome(transport);

  // 最后一个参数让连接进入周期桶，通知缺失时也可轮询完成队列。
  auto result = eventLoopPool_.add(transport, (EPOLLIN | EPOLLOUT | EPOLLET), true);
  // 登记失败时不能仅靠入站表推进握手。
  if (UNLIKELY(!result)) {
    // 从入站分片移除刚发布的传输对象。
    connMgr_.remove(transport);
    // 返回失败使监听器跳过该连接的超时检查。
    RETURN_AND_LOG_ON_ERROR(result);
  }

  // 交给监听器生成检查用弱引用，此时握手可能仍未完成。
  return Result<TransportPtr>(std::move(transport));
}

// 延迟重试到期后按原地址组重新选择连接并尝试交付整批请求。
void IOWorker::sendAsync(AddressList endpoint, WriteList list) {
  // 优先复用健康路径，也可用仍有效的降级路径并尝试后台修复。
  auto transport = connMgr_.getReady(endpoint, *this);
  // 当前拿不到连接时不阻塞等待建连完成。
  if (!transport) {
    // No ready connection yet. Retry after a short delay.
    // 查池未命中可触发后台建连，这一轮没有调用 extractForRetry，不消耗写项重试次数。
    retryAsync(std::move(endpoint), std::move(list));
    // 写链表已移交重试路径，本轮不能再次发送。
    return;
  }
  // send 会先剔除休眠期间已结束的请求，即使整批被剔除也返回 nullopt。
  auto failList = transport->send(std::move(list));
  // 有返回链表表示遇到失效连接，即使其中已无可重试项也要退池。
  if (failList.has_value()) {
    // 移除本次选中的旧对象，后续重试重新查池。
    connMgr_.remove(transport);
    // 连接已按各请求的重试预算筛选，空链表无需再调度。
    if (!failList.value().empty()) {
      // 仅转交退回的写项，避免重复提交已被并发写任务取走的请求。
      retryAsync(std::move(endpoint), std::move(failList.value()));
    }
  }
}

// 在异步休眠之前筛掉没有目的地或不再被等待的请求。
void IOWorker::retryAsync(AddressList endpoint, WriteList list) {
  // 入站连接没有出站地址组，不能据此重新建连。
  if (endpoint.empty()) {
    // WriteList 析构时逐个调用 sendFail，只有仍能从 Waiter 摘下的请求会被唤醒。
    return;
  }
  // Drop requests whose waiter is gone (already completed / timed out / failed).
  // This bounds the retry loop by the RPC timeout: without it, a list destined
  // to an unreachable address would circulate here every wait_to_retry_send
  // interval forever, leaking WriteItems and repeatedly triggering connects.
  // 写侧清理已按次数筛过请求，这里只按 UUID 查 Waiter，过滤已结束的请求和非请求项。
  auto alive = list.extractAliveRequests();
  // 全部等待者已离开时停止循环，避免持续触发无用建连。
  if (alive.empty()) {
    // 无需占用任务计数或连接执行器。
    return;
  }
  // 用同一次原子加法登记任务并取得包含停止位的新值。
  auto flags = flags_ += kCountInc;
  // 若停机先置位，就不能让新任务再去等待执行器。
  if (flags & kStopFlag) {
    // 撤回预占计数，随后由 alive 析构时尝试通知发送失败。
    flags_ -= kCountInc;
  } else {
    // 将地址组和请求所有权一起交给协程，计数由协程退出守卫归还。
    waitAndRetry(std::move(endpoint), std::move(alive)).scheduleOn(&connExecutor_).start();
  }
}

// 为 ClientContext 的首次发送提供可等待的取连接入口。
CoTryTask<TransportPtr> IOWorker::acquireTransport(AddressList addrs, Duration timeout) {
  // 管理器按地址组复用或建立连接，将等待超时和失败直接传回调用方。
  return connMgr_.acquire(std::move(addrs), *this, timeout);
}

// 为缓存目录等不能等待建连的调用方提供即时探测。
TransportPtr IOWorker::tryAcquireTransport(AddressList addrs) {
  // 没有有效地址时直接返回空，避免管理器访问不存在的首地址。
  if (addrs.empty()) return nullptr;
  // 查池未命中时要求后台建连遵守失败冷却，避免探测反复拉起连接。
  auto transport = connMgr_.getReady(std::move(addrs), *this, /*respectCooldown=*/true);
  // RDMA 仍在握手时暂不交给调用方，也不将这条连接移出池。
  if (transport && transport->isRDMA() && !transport->ibSocket()->ready()) return nullptr;
  // 返回已找到的可用对象，未命中时由调用方处理空值。
  return transport;
}

// 从传输错误辨别本地通知、端口与远端路径故障，决定是否降级或补连。
void IOWorker::markTransportPathFailure(Transport &tr) {
  // 取实际选中的服务地址，区分外连和没有远端服务地址的接入连接。
  auto addr = tr.serverAddr();
  // TCP 类连接及零地址的入站 RDMA 连接不参与对端网卡归因。
  if (!addr.isRDMA() || addr.ipAndPort() == 0) {
    // 跳过路径记录和针对出站组的修复。
    return;
  }
  // 读取网卡身份前先确认连接仍提供设备套接字。
  auto *ibSocket = tr.ibSocket();
  // 没有底层 IB 对象就无法判断故障来自哪条路径。
  if (ibSocket == nullptr) {
    // 缺少判据时不更新路径表。
    return;
  }
  // 本地完成队列通知停滞也会触发错误清理，不能据此降级远端。
  if (ibSocket->cqNotificationStalled()) {
    // A local notification failure does not establish that the remote NIC is unhealthy.
    // 请求管理器检查空槽和冷却条件，允许时在后台补建连接。
    connMgr_.repairPathInBackground(tr.endpoint(), *this);
    // 保留对端网卡原有健康记录。
    return;
  }
  // 用协商得到的远端网卡标识区分同一服务的多条路径。
  auto nic = ibSocket->remoteNicId();
  // 零表示没有可用的网卡身份。
  if (nic == 0) {
    // 不把无法识别的设备合并为同一个故障目标。
    return;
  }
  // 本地端口失活时跳过远端归因和本次补连，后续建连选路会排除失活端口。
  if (!ibSocket->localPortActive()) {
    // The local port is down: don't blame the remote NIC. Reconnects already avoid
    // inactive local ports during device selection.
    XLOGF(WARNING, "skip marking RDMA path failure (local port down): addr {} local {}", addr, ibSocket->describe());
    // 跳过对端标记，避免其他正常本地端口也避开该网卡。
    return;
  }
  XLOGF(WARNING, "mark RDMA path failure: addr {} remote nic {}", addr, ibSocket->remoteNicName());
  // 按地址组和远端网卡记录失败时间，并推进共享健康版本。
  ibsocketRuntime_.markPathFailure(tr.endpoint(), nic);
  // invalidate() removed the failed transport from the pool before cleanup got
  // here. Restore the now-empty slot even when another healthy path is available.
  // 即使组内仍有可用路径，也检查是否能补上失效连接留下的空槽。
  connMgr_.repairPathInBackground(tr.endpoint(), *this);
}

// 为连接管理器选路判断当前外连的远端网卡是否仍需降级。
bool IOWorker::transportPathSuspect(Transport &tr) {
  // 先用服务端地址确定这条连接是否适用路径健康表。
  auto addr = tr.serverAddr();
  // 只有具有实际服务地址的 RDMA 连接才参与判断。
  if (!addr.isRDMA() || addr.ipAndPort() == 0) {
    // 返回无需降级，其他连接错误由各自的检查路径处理。
    return false;
  }
  // Fast path: reuse the cached verdict while the path health table is unchanged.
  // A cached *suspect* verdict is always recomputed so the cooldown expiry is observed.
  // 读取路径表更新后发布的版本，用于辨认旧的连接缓存。
  auto version = ibsocketRuntime_.pathHealthVersion.load(std::memory_order_acquire);
  // 热更新可能只改变冷却时长，故也要把它纳入缓存条件。
  auto cooldown = config_.ibsocket().path_failover_cooldown();
  // 版本和纳秒时长都匹配时仅复用健康结论，降级结论需随时间复查。
  if (tr.pathVerdictVersion() == version && tr.pathVerdictCooldownNs() == cooldown.count() && !tr.pathSuspectCached()) {
    // 直接允许选用，省去路径分片加锁查询。
    return false;
  }
  // 缓存不可复用时向实际套接字查询远端身份。
  auto *ibSocket = tr.ibSocket();
  // 未取得设备套接字时没有可查询的路径键。
  if (ibSocket == nullptr) {
    // 不凭缺失的设备信息判定网卡异常。
    return false;
  }
  // 同一地址组可连到多块网卡，必须按本连接的实际网卡判断。
  auto nic = ibSocket->remoteNicId();
  // 尚未获得远端网卡标识时跳过查表。
  if (nic == 0) {
    // 允许候选连接保留在选择范围内。
    return false;
  }
  // 在设备运行时的路径表分片锁内，比较当前时间与最近失败时间加冷却时长。
  auto suspect = ibsocketRuntime_.isPathSuppressed(tr.endpoint(), nic, cooldown);
  // 将本轮版本、时长和结论存回连接，后续健康命中可跳过查表。
  tr.setPathVerdict(version, cooldown, suspect);
  // 返回给选路方用于调整优先级，此处不关闭连接。
  return suspect;
}

// 每轮延迟重试持有独立任务计数，跨休眠保存目的地和写项。
CoTryTask<void> IOWorker::waitAndRetry(AddressList endpoint, WriteList list) {
  // 无论正常返回还是中途退出，都释放 retryAsync 预先登记的计数。
  auto flagsGuard = folly::makeGuard([this] { flags_ -= kCountInc; });
  // asMs 截去不足一毫秒的部分，本轮休眠期间不占用连接线程。
  co_await folly::coro::sleep(config_.wait_to_retry_send().asMs());
  // 醒来后直接查池，若仍需重试，下一轮先检查等待者并登记计数，本轮随后才减计数。
  sendAsync(std::move(endpoint), std::move(list));
  // 当前轮次交付结束，无需在此等待 RPC 应答。
  co_return Void{};
}

// 按连接类型决定读任务在当前线程执行还是投递到收发线程池。
void IOWorker::startReadTask(Transport *transport, bool error, bool logError /* = true */) {
  // TCP 类连接命中内联开关时省去一次排队。
  if ((transport->isTCP() && config_.read_write_tcp_in_event_thread()) ||
      // RDMA 独立读取开关，允许两类连接采用不同调度策略。
      (transport->isRDMA() && config_.read_write_rdma_in_event_thread())) {
    // 错误标志让读侧直接进入清理，日志开关只决定是否报告通知错误。
    transport->doRead(error, logError);
  } else {
    // 从最多四个候选队列中选较空者，避免读操作长时间占用事件线程。
    executor_.pickNextFree().add(
        // 排队前取得强引用，确保任务运行时连接仍在，即便期间已从池中移除。
        [tr = transport->shared_from_this(), error, logError] { tr->doRead(error, logError); });
  }
}

// 写任务可由就绪事件、首批写项或连接失效触发，统一在此选择执行位置。
void IOWorker::startWriteTask(Transport *transport, bool error, bool logError /* = true */) {
  // TCP 内联时直接使用调用线程，发送方触发时也可能在发送线程执行。
  if ((transport->isTCP() && config_.read_write_tcp_in_event_thread()) ||
      // RDMA 允许单独决定是否把推进写队列的工作留在当前线程。
      (transport->isRDMA() && config_.read_write_rdma_in_event_thread())) {
    // 正常时推进待写链表，出错时由写侧筛选可重试请求并完成清理。
    transport->doWrite(error, logError);
  } else {
    // 未启用内联时挑选收发队列，任务提交后调用方即可返回。
    executor_.pickNextFree().add(
        // 按值保存错误和日志标志，并用强引用覆盖异步等待和执行阶段。
        [tr = transport->shared_from_this(), error, logError] { tr->doWrite(error, logError); });
  }
}

}  // namespace hf3fs::net
