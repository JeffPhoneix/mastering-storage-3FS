#include "RoutingInfoRelay.h"

#include <fmt/format.h>
#include <folly/CancellationToken.h>
#include <folly/Random.h>
#include <folly/ScopeGuard.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/experimental/coro/Task.h>
#include <folly/experimental/coro/ViaIfAsync.h>
#include <folly/futures/Future.h>
#include <folly/logging/xlog.h>

#include "MgmtdConfig.h"
#include "MgmtdState.h"
#include "common/kv/WithTransaction.h"
#include "common/monitor/Recorder.h"
#include "fbs/mgmtd/Rpc.h"
#include "fdb/FDBRetryStrategy.h"

namespace hf3fs::mgmtd {
namespace {
// 监护协程休眠一百毫秒后尝试取消事务，返回前仍要等读取结束。
constexpr Duration kLeaseReadTimeout = 100_ms;

// A read of the stored lease takes a few hundred microseconds, but
// the default strategy (10 retries of up to 1s) would let a sick FDB client hold a round for
// seconds; a round only fails without one.
// 缩短租约查询的重试过程，避免同一轮次的所有路由请求长时间排队。
kv::FDBRetryStrategy::Config leaseReadRetryConfig() {
  // 从常规 FDB 策略起步，仅收紧本次只读查询的参数。
  kv::FDBRetryStrategy::Config config;
  // 将 FDB 原生重试延迟上限设为五十毫秒，本地退避从十毫秒基数起步。
  config.maxBackoff = 50_ms;
  // 初次读取失败后最多再试一次。
  config.maxRetryCount = 1;
  // 只接受确定未提交的可重试错误。
  config.retryMaybeCommitted = false;
  // 返回局部策略配置，不改变其他管理事务的重试行为。
  return config;
}

// 0.5-1s, +-20%: at most about two reads per second per follower (rounds are single-flight), and a
// new primary is followed almost at once. The cache uses the state's clock, so that a node with a
// virtual clock (chaos) does not keep a value far past its TTL; tests set it to 0.
// 为租约结果缓存和失败重试间隔分别采样，错开各从节点读取存储的时刻。
Duration randomLeaseCacheDuration() {
  // 以微秒为单位在半秒至一秒之间选择基础时长。
  auto base = Duration(std::chrono::microseconds(folly::Random::rand32(500'000, 1'000'000)));
  // 再乘以百分之八十至百分之一百二十的随机系数。
  return base * (folly::Random::rand32(80, 121) / 100.0);
}

// The whitelist of status codes reported on a failed round: enough to tell a quick refusal from a
// timeout, an ACL denial and a primary that does not know the method, without a high-cardinality
// tag.
// 将上游错误归入有限的标签集合，避免将任意错误信息写入指标。
std::string_view relayStatusCodeName(status_code_t code) {
  // 目标未通过主节点校验，可能已发生租约切换。
  if (code == MgmtdCode::kNotPrimary) return "kNotPrimary";
  // 区分等待上游超时与立即返回的错误。
  if (code == RPCCode::kTimeout) return "kTimeout";
  // 单列上游拒绝接收请求的情况。
  if (code == RPCCode::kRequestRefused) return "kRequestRefused";
  // 单列调用权限被拒绝的情况。
  if (code == StatusCode::kAccessDenied) return "kAccessDenied";
  // 单列对端无法识别转发专用方法的情况。
  if (code == RPCCode::kInvalidMethodID) return "kInvalidMethodID";
  // 其余错误共用一个类别，确认失败的处理不受分类影响。
  return "other";
}
}  // namespace

// 按客户端请求记录最终应答，与按上游轮次统计耗时分开。
void RoutingInfoRelay::recordAnswer(std::string_view result) {
  static monitor::CountRecorder answerCount("MgmtdService.RoutingInfoRelayAnswer");
  // 同一轮可服务多个版本不同的客户端，各自按实际结果计一次。
  answerCount.addSample(1, monitor::instanceTagSet(std::string(result)));
}

// 从节点收到允许转发的非零版本查询后，等待请求到达之后的主节点确认。
CoTask<RoutingInfoRelay::Snapshot> RoutingInfoRelay::confirm(MgmtdState &state) {
  // Read on arrival, before waiting for the lock: rounds up to `ticket` were started before this
  // request arrived, so what they confirmed may be older than the request.
  // 在等待互斥锁之前记下已启动的最大轮次，先前在途的确认不能证明本次查询的新鲜度。
  auto ticket = started_.load();
  // Reset at every collection: reports the requests waiting when the latest one of the period arrived.
  static monitor::ValueRecorder waitersGauge("MgmtdService.RoutingInfoRelayWaiters");
  // 将当前请求计入尚未离开确认流程的总数。
  waitersGauge.set(++waiters_);
  // 提前返回、正常完成或栈展开都会释放本次计数。
  auto leave = folly::makeGuard([this] { --waiters_; });
  // 串行检查和启动轮次，执行者跨上游等待持锁，退出作用域后下一个请求才能复查。
  auto lock = co_await mu_.co_scoped_lock();
  // 完成号与入队时的轮次号相等，说明还没有在本次请求到达后启动并完成的确认。
  if (done_ > ticket || (acceptEarlierRound_ && last_)) co_return last_;
  // 当前没有符合要求的结果，先公布新轮次号，让后来者识别这一轮已开始。
  auto seq = ++started_;
  // 等待本轮完成并覆盖上次结果，失败时保留的历史快照不能直接用于应答。
  last_ = co_await runRound(state);
  // 结果就绪后再登记完成号，排队者拿锁后可按各自的到达记录复用。
  done_ = seq;
  // 返回共享指针副本，释放轮次锁后调用方仍可检查客户端版本。
  co_return last_;
}

// 在轮次锁内确定主节点地址并请求确认，任何失败都不给本轮等待者返回旧快照。
CoTask<RoutingInfoRelay::Snapshot> RoutingInfoRelay::runRound(MgmtdState &state) {
  // instance = how the round ended: null, full, disabled, no_lease, fdb_no_lease, fdb_expired,
  // fdb_self, fdb_read_error, rpc_error, invalid_version, not_newer.
  // tag = lease_source=local / lease_source=fdb / lease_source=none: which lease picked the target.
  // status_code (rpc_error only) = kNotPrimary / kTimeout / kRequestRefused / kAccessDenied /
  // kInvalidMethodID / other.
  static monitor::LatencyRecorder roundLatency("MgmtdService.RoutingInfoRelayRound");
  // 用单调时钟测量实际执行时间，不包含进入本轮前的排队时间。
  auto begin = SteadyClock::now();
  // 汇总各出口的结果、快照、租约来源和可选 RPC 错误类别。
  auto finish =
      [&](std::string_view result, Snapshot snapshot, std::string_view leaseSource, std::string_view statusCode = {}) {
        // The value carries its own name so that the shared `tag` column can be filtered on it.
        // 同时标记本轮结局和选址依据，便于区分内存与存储租约路径。
        auto tags = monitor::instanceTagSet(std::string(result), fmt::format("lease_source={}", leaseSource));
        // 仅上游调用报错时附加归类后的状态码。
        if (!statusCode.empty()) tags.addTag(monitor::TagKey::kStatusCode, statusCode);
        // 在轮次退出前记录选址及上游等待的总耗时。
        roundLatency.addSample(SteadyClock::now() - begin, tags);
        // 将该分支选定的快照或空值原样交给 confirm。
        return snapshot;
      };

  // 每轮重新读上游超时配置，以便在请求排队期间关闭转发。
  auto timeout = state.config_.routing_info_relay_upstream_timeout();
  // 排队期间若超时配置改为零，本轮返回空指针，查询操作将原 kNotPrimary 交还客户端。
  if (timeout == 0_s) co_return finish("disabled", nullptr, "none");
  // The lease only tells whom to ask. A wrong or outdated one cannot produce a wrong answer: the
  // request below is only answered by a mgmtd that passes ensureSelfIsPrimary itself.
  // 取管理节点的 UTC 时间，作为本轮检查租约安全余量的基准。
  auto now = state.utcNow();
  // 仅未处于加载阶段且离到期仍有足够余量的本地租约可直接使用。
  auto trusted = co_await state.currentLease(now);
  // 候选租约仅提供主节点身份和服务地址。
  std::optional<flat::MgmtdLeaseInfo> lease;
  // 在选出目标前将来源记为未知。
  std::string_view source = "none";
  // 本地已有可信租约时无需再读存储。
  if (trusted) {
    // 接管当前租约副本，后续续租发布不会改写这份选址依据。
    lease = std::move(trusted);
    // 标记本轮使用的是本地租约。
    source = "local";
  } else {
    // A lease slot that this node's clock no longer trusts is followed to the store. The stored
    // lease is the newer one whenever the ExtendLease task of this node is behind (it may be
    // stuck): the primary has extended it, or another node has taken it, which by that node's
    // clock happens only after its end but by this node's clock may be earlier. An empty slot
    // (standby, disabled, first round not done) has nothing to follow, and a slot still in time is
    // untrusted only while this node has taken the lease itself and is loading its data. A node
    // switched to standby in the last interval, whose slot still holds a lease, does read and may
    // answer like any follower.
    // 重新读取独立发布的租约槽，区分没有租约和已接近到期。
    auto slot = *state.loadLease();
    // 槽为空或租约仍有充足余量时不追查存储，后者可能正在加载本机主节点数据。
    if (!slot.lease.has_value() || now + state.config_.suspicious_lease_interval().asUs() < slot.lease->leaseEnd) {
      // 无法选出可询问的主节点时拒绝本轮，不能单独依赖旧路由。
      co_return finish("no_lease", nullptr, "none");
    }
    // Test-only: legacy behavior, where a follower whose slot was not trusted never reads the store
    // and every such round fails here. The chaos test enables this for all nodes.
    if (disableFdbReadForTest_) co_return finish("no_lease", nullptr, "none");
    // 本地租约临近到期或已过期时，存储中的租约可能已续期，也可能已换主。
    auto stored = co_await readStoredLeaseCached(state);
    // 读取失败和失败冷却期都不允许沿用旧地址继续确认。
    if (stored.failed) co_return finish("fdb_read_error", nullptr, "fdb");
    // 读成功但存储无租约时同样没有可询问的主节点。
    if (!stored.lease) co_return finish("fdb_no_lease", nullptr, "fdb");
    // The same trustworthiness check as currentLease, with this node's clock: the stored lease may
    // be the one in the slot, when nobody has extended or taken it.
    // 沿用读取前的 now 检查租约余量，等于边界也拒绝，最终仍由对端自验主节点身份。
    if (now + state.config_.suspicious_lease_interval().asUs() >= stored.lease->leaseEnd) {
      // 存储中仍是临近到期的租约时放弃本轮。
      co_return finish("fdb_expired", nullptr, "fdb");
    }
    // 采用存储中读到的候选，不修改由续租任务独占写入的本地槽。
    lease = std::move(stored.lease);
    // 后续出口都保留此次选址来自存储的标记。
    source = "fdb";
  }
  // 若候选指向自身，不能把从节点请求递归转回本机。
  if (lease->primary.nodeId == state.selfId()) {
    // A stored lease that names this node is one it has committed (an extension, or taking the lease)
    // but not published to the slot yet; a lease of its own that it could not extend is not trusted
    // and has failed above. There is nobody else to ask, and it does not answer from unpublished data.
    // 存储可能先于本地发布显示本机已接任，此时仍拒绝从未确认的数据应答。
    co_return finish(source == "fdb" ? "fdb_self" : "no_lease", nullptr, source);
  }
  // 只提取主节点服务组中提供 Mgmtd 方法的地址。
  auto addrs = flat::extractAddresses(lease->primary.serviceGroups, "Mgmtd");
  // 没有可用服务地址时不创建空地址列表的客户端。
  if (addrs.empty()) co_return finish("no_lease", nullptr, source);

  // Pass all addresses of the primary; the net layer picks a healthy one and fails over.
  // 把完整地址列表交给网络层选路，桩对象由本轮持有至调用结束。
  auto stub = state.env_->mgmtdStubFactory()->create(net::AddressList::from(addrs));
  // 发给主节点的是从节点缓存的版本，首次为零，同轮各客户端的版本留到应答时比较。
  auto held = relay_ ? relay_->routingInfoVersion : flat::RoutingInfoVersion(0);
  // getRoutingInfoForRelay: only a primary answers it, so another follower never does; and the primary
  // admits it apart from its clients' getRoutingInfo, so a herd of those does not refuse this round
  // and send every request waiting for it to the primary as well.
  // 通过仅主节点可应答的独立方法发起确认，不再转给其他从节点。
  auto rsp =
      // 传入本机集群标识和持有版本，主节点据此校验集群并决定是否返回全量。
      co_await stub->getRoutingInfoForRelayWithTimeout(GetRoutingInfoReq::create(state.env_->appInfo().clusterId, held),
                                                       // 将本轮配置的时限用于上游 RPC，存储读取另有自己的超时预算。
                                                       timeout,
                                                       // 按配置决定 RPC 超时是否关闭传输连接。
                                                       state.config_.close_transport_on_timeout());
  // 上游拒绝或传输失败都不能证明当前缓存仍是最新版本。
  if (rsp.hasError()) {
    XLOGF(WARN, "RoutingInfoRelay: primary {} did not confirm v{}: {}", lease->primary.nodeId, held, rsp.error());
    // The primary is behind relay_: only possible outside the lease and version assumptions. relay_
    // is kept (it never moves back), so this follower keeps refusing until it is restarted.
    // 主节点判定所报版本领先时单独标记，不能用较旧版本覆盖本地缓存。
    if (rsp.error().code() == MgmtdCode::kInvalidRoutingInfoVersion) {
      // 本轮返回空指针，下一轮仍会携带现有版本请求确认。
      co_return finish("invalid_version", nullptr, source);
    }
    // 其他调用错误归类后结束本轮，查询操作向客户端返回原非主节点错误。
    co_return finish("rpc_error", nullptr, source, relayStatusCodeName(rsp.error().code()));
  }
  // 主节点的空响应确认的是从节点版本，落后于该版本的客户端仍会收到完整快照。
  if (!rsp->info) {
    // "No change" confirms relay_; without one there is nothing to serve.
    // 有本地快照才可复用，首次请求若收到空响应则没有可交付的数据。
    co_return relay_ ? finish("null", relay_, source) : finish("not_newer", nullptr, source);
  }
  // 已有缓存时只接受严格更新的完整快照，首次取得快照时不做这项比较。
  if (relay_ && rsp->info->routingInfoVersion <= relay_->routingInfoVersion) {
    XLOGF(ERR,
          "RoutingInfoRelay: primary {} answered v{} to a request holding v{}",
          lease->primary.nodeId,
          rsp->info->routingInfoVersion,
          held);
    // 拒绝异常响应且保持原缓存，避免版本倒退。
    co_return finish("not_newer", nullptr, source);
  }
  // 将新快照的共享所有权移入跨轮缓存，先前应答仍可持有旧对象。
  relay_ = std::move(rsp->info);
  // 把已确认的新快照交给这一轮可复用结果的等待者。
  co_return finish("full", relay_, source);
}

// 本协程持有只读事务，并发执行读取和超时监护，直到两者均结束。
CoTask<RoutingInfoRelay::StoredLease> RoutingInfoRelay::readStoredLease(MgmtdState &state) {
  // instance = how the read ended: ok, none, error, timeout (the budget ran out and cancelled it).
  static monitor::LatencyRecorder readLatency("MgmtdService.RoutingInfoRelayFdbRead");
  // 单独计量租约查询耗时，方便与整轮上游耗时区分。
  auto begin = SteadyClock::now();
  // 把读结果分类与传给缓存的结构一起收口。
  auto finish = [&](std::string_view result, StoredLease lease) {
    // 记录成功、无记录、超时或其他失败的耗时。
    readLatency.addSample(SteadyClock::now() - begin, monitor::instanceTagSet(std::string(result)));
    // 保留失败位与可选租约的区别，供外层决定缓存及重试。
    return lease;
  };

  // 显式持有事务，使监护协程可以直接取消底层 FDB 操作。
  auto txn = state.env_->kvEngine()->createReadonlyTransaction();
  // 无法创建事务时直接返回读取失败，无需启动监护。
  if (!txn) co_return finish("error", StoredLease{.failed = true});

  // The transaction is owned here rather than by the helper below, so that the watchdog can cancel
  // it: a helper that owns the transaction (the unique_ptr overload) hides it, and a coroutine
  // timeout only requests cancellation, which an FDB wait does not observe. The read is not
  // committed and takes no writer mutex, so it neither blocks nor loses an extension.
  // 取消源用于读取先结束时唤醒监护，底层事务的取消需另行调用。
  auto stop = folly::CancellationSource();
  // 读取协程按引用借用当前作用域的事务和管理状态。
  auto read = [&]() -> CoTask<StoredLease> {
    // 等待重试策略给出最终结果，外层监护覆盖整个重试过程。
    auto res =
        // 使用本路径专用的短退避和有限重试次数。
        co_await kv::WithTransaction(kv::FDBRetryStrategy(leaseReadRetryConfig()))
            // 传入事务引用以保留外层所有权，每次尝试都在传入的只读事务上执行。
            .run(*txn, [&state](kv::IReadOnlyTransaction &readTxn) -> CoTryTask<std::optional<flat::MgmtdLeaseInfo>> {
              // 从管理存储的租约键加载可选记录，不写入或延长租约。
              co_return co_await state.store_.loadMgmtdLeaseInfo(readTxn);
            });
    // 事务或解码错误统一转换为失败标志。
    if (res.hasError()) co_return StoredLease{.failed = true};
    // 成功时保留可能为空的记录，避免把键不存在误判成事务故障。
    co_return StoredLease{.lease = std::move(*res)};
  };
  // 监护返回值表示是否走到超时取消事务的路径。
  auto watchdog = [&]() -> CoTask<bool> {
    // 把停止令牌绑定到可提前结束的休眠，正常读取无需等满预算。
    co_await folly::coro::co_withCancellation(stop.getToken(),
                                              folly::coro::sleepReturnEarlyOnCancel(kLeaseReadTimeout));
    // 读侧先发出停止信号时退出，不再触碰事务。
    if (stop.isCancellationRequested()) co_return false;
    // The read below fails with operation_cancelled whatever cancel() reports; a budget that ran
    // out is what the round reports.
    // 预算耗尽后直接取消事务，取消接口自身的返回状态不改变超时分类。
    IGNORE_RESULT(co_await txn->cancel());
    // 通知汇合处监护已触发，读取失败时据此区分超时。
    co_return true;
  };

  // 取得当前执行器，为两个并发任务及其后续等待提供调度上下文。
  auto executor = co_await folly::coro::co_current_executor;
  // 立即启动读取，保留 Future 以便稍后统一接收结果。
  auto readFuture = read().scheduleOn(executor).start().via(executor);
  // 不等待读取完成就启动监护，使阻塞中的事务也能收到取消。
  auto watchdogFuture = watchdog().scheduleOn(executor).start().via(executor);
  // Await both before returning: the transaction must outlive neither coroutine, and the budget
  // must hold for every path.
  // 先把读取异常收进 Try，避免异常提前离开并销毁监护仍引用的事务。
  auto readResult = co_await folly::coro::co_awaitTry(std::move(readFuture));
  // 读取已结束，通知尚在休眠的监护提前返回。
  stop.requestCancellation();
  // 等监护完全退出后才可销毁事务，并取得是否触发超时的标志。
  bool timedOut = co_await std::move(watchdogFuture);
  // 读取协程异常也转为失败结果，若监护已触发则归为超时。
  if (readResult.hasException()) co_return finish(timedOut ? "timeout" : "error", StoredLease{.failed = true});
  // 读取正常返回时取出状态，继续区分业务失败与空租约。
  auto lease = std::move(*readResult);
  // 取消与读取完成可能重叠，监护已触发也只把失败的读取归为超时，成功结果照常使用。
  if (lease.failed) co_return finish(timedOut ? "timeout" : "error", std::move(lease));
  // 成功读取但键不存在时保留空值，不启用失败退避。
  if (!lease.lease) co_return finish("none", std::move(lease));
  // 返回实际读到的租约，是否仍可信由本轮选址逻辑检查。
  co_return finish("ok", std::move(lease));
}

// 在确认轮次锁内复用近期租约读取结果，并限制故障期间访问存储的频率。
CoTask<RoutingInfoRelay::StoredLease> RoutingInfoRelay::readStoredLeaseCached(MgmtdState &state) {
  // 用状态时钟记录读取前的时间，两个截止点均从此时起算。
  auto now = state.utcNow();
  // 缓存尚在有效期内时不创建事务。
  if (now < leaseValidUntil_) {
    // 上次失败则继续报告失败，不能把失败当成成功读到空租约。
    if (leaseReadFailed_) co_return StoredLease{.failed = true};
    // 返回缓存副本，调用方仍需检查租约自身的到期时刻。
    co_return StoredLease{.lease = leaseValue_};
  }
  // 即使缓存已过期，失败后的最小重试间隔未满也暂不访问存储。
  if (now < leaseReadRetryAfter_) co_return StoredLease{.failed = true};

  // 两道时间限制均已解除，本轮负责刷新缓存。
  auto lease = co_await readStoredLease(state);
  // 有效期同时适用于成功结果、空记录和失败。
  Duration ttl;
  // 额外的最小间隔只在本次读取失败时生效。
  Duration minInterval;
  if (leaseCacheTtlForTest_) {
    ttl = *leaseCacheTtlForTest_;
    minInterval = leaseReadMinIntervalForTest_.value_or(ttl);
  } else {
    // 正常路径随机选择结果复用时长。
    ttl = randomLeaseCacheDuration();
    // 独立抽取失败后的最短重试间隔，可能长于缓存有效期。
    minInterval = randomLeaseCacheDuration();
  }
  // 缓存从读取前计时，读取耗时也占用有效期。
  leaseValidUntil_ = now + ttl;
  // Only a failed read gets the minimum interval. A success is already cached for `ttl`; setting the
  // retry-after on it as well would make a round that arrives after `ttl` but before the
  // independently sampled `minInterval` report fdb_read_error without reading anything -- a
  // fabricated failure that the client would count as a cheap failed leg.
  // 成功后清除旧重试限制，避免缓存到期后凭空报告一次读取失败。
  leaseReadRetryAfter_ = lease.failed ? now + minInterval : UtcTime{};
  // 保存失败标记，使后续轮次能区分读取错误和无租约。
  leaseReadFailed_ = lease.failed;
  // 缓存可选租约副本，不影响本轮继续使用读取结果。
  leaseValue_ = lease.lease;
  // 将本次结果交回选址逻辑，本轮是否可应答仍取决于上游确认。
  co_return lease;
}
}  // namespace hf3fs::mgmtd
