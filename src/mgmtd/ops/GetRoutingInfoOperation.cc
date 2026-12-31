#include "GetRoutingInfoOperation.h"

#include "common/monitor/Recorder.h"
#include "mgmtd/service/MgmtdState.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
namespace {
// Distribution of the routing info versions held by requesting clients, sampled by the mgmtd that
// answers the request: the primary, or a follower for the requests it answers itself (one it refuses
// comes back to the primary). Version 0 (first fetch or forced refresh) carries no version
// information and is skipped.
// 由实际应答的副本记录客户端携带的路由版本，避免把中继自身的进度混入统计。
void recordRequestVersion(flat::RoutingInfoVersion version) {
  // 同一进程内各次应答复用这个版本分布记录器。
  static monitor::DistributionRecorder requestVersionDist("MgmtdService.GetRoutingInfoRequestVersion");
  // 零没有表达客户端实际持有的版本，跳过后再把非零版本转成采样值。
  if (version.toUnderType() != 0) requestVersionDist.addSample(static_cast<double>(version.toUnderType()));
}

// The answer of the primary to a requester holding `version`. `fromClient` is false for the round of a
// follower's RoutingInfoRelay, whose version is not one a client holds.
// 复用主节点的版本检查和快照选择，op 提供当前请求的日志上下文。
CoTryTask<GetRoutingInfoRsp> answerAsPrimary(MgmtdState &state,
                                             core::ServiceOperation &op,
                                             flat::RoutingInfoVersion version,
                                             bool fromClient) {
  // Acquire shared lock only for version check and cache lookup;
  // release it before the expensive deep copy into the response.
  // 单独保留路由对象的共享所有权，使其在管理数据快照释放后仍可用于构造响应。
  std::shared_ptr<const flat::RoutingInfo> cachedInfo;
  {
    // 当前 loadData 原子加载只读快照，无需持有管理数据共享锁，缓存另有读写锁。
    auto dataPtr = state.loadData();
    // 请求版本高于当前快照时返回 kInvalidRoutingInfoVersion，阻止向调用方回送较旧版本。
    CO_RETURN_ON_ERROR(dataPtr->checkRoutingInfoVersion(op, version));
    // 仅普通请求计入客户端版本分布，中继轮次传入 false。
    if (fromClient) recordRequestVersion(version);
    // 同版直接返回空指针，即使最近一次心跳已改变用量也不重新取样。
    // 启用缓存时，非零旧版请求可复用当前版缓存，报零时还要求年龄上限大于零且缓存未超龄。
    // 缓存不可用时从路由重建快照，并从热数据中补入可用的心跳时间和已用容量。
    cachedInfo = dataPtr->getRoutingInfo(version, state.config_, state.routingInfoCaches_, &state.hotData_);
  }
  // Lock released — cachedInfo is an immutable snapshot held by shared_ptr,
  // safe to deep-copy outside the lock.
  // 此处已离开数据快照作用域，非空指针仍持有可供服务层序列化的路由。
  if (cachedInfo) {
    XLOG_OP_DBG(op, "return {}", cachedInfo->routingInfoVersion);
    // 转成响应字段要求的指针类型并共享原对象，此处没有深拷贝，也不修改共享内容。
    co_return GetRoutingInfoRsp::create(std::const_pointer_cast<flat::RoutingInfo>(cachedInfo));
  } else {
    XLOG_OP_DBG(op, "return nullopt");
    // 以空指针表示路由版本未变，接收方可沿用已有数据。
    co_return GetRoutingInfoRsp::create(nullptr);
  }
}
}  // namespace

// 为普通路由刷新选择主节点直接应答或从节点向上游确认的路径。
CoTryTask<GetRoutingInfoRsp> GetRoutingInfoOperation::handle(MgmtdState &state) {
  // 集群不匹配时直接失败，不向上游发起确认。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));

  // 即使客户端允许从节点代答，接到请求的副本也可能已经接任主节点。
  auto handler = [&]() -> CoTryTask<GetRoutingInfoRsp> {
    // 传入客户端实际携带的版本并开启客户端版本采样。
    co_return co_await answerAsPrimary(state, *this, req.routingInfoVersion, /* fromClient = */ true);
  };

  // A follower answers only while that is enabled, and only requests that allow it and carry a
  // version: version 0 is a force refresh, whose bound on the age of the hot fields only the primary
  // can keep. Everything else is answered by the primary only, as before.
  // 上游超时配置为零、请求未授权从节点或版本为零时，都只能由主节点应答。
  if (state.config_.routing_info_relay_upstream_timeout() == 0_s || !req.allowFollower || req.routingInfoVersion == 0) {
    // 这条路径若未通过本机租约检查就返回 kNotPrimary，不尝试中继。
    co_return co_await doAsPrimary(state, std::move(handler));
  }

  // 检查本机是否持有可信主租约，保留失败结果供中继无法应答时复用。
  auto primary = co_await ensureSelfIsPrimary(state);
  // 本机为主时直接执行已准备好的查询，无需再次检查或联系上游。
  if (primary.hasValue()) co_return co_await handler();
  // Not the primary: answer from the snapshot the primary confirmed after this request arrived, the
  // way the primary would. Without one, or when the requester is ahead of it, send the requester to
  // the primary.
  // confirm 在等锁前记下已启动的轮次，只能复用此后启动的轮次，排队者也会共享该轮的失败结果。
  // 上游确认的是中继缓存的版本，主节点答复无变化时，confirm 交回中继已有的快照。
  auto confirmed = co_await state.routingInfoRelay_.confirm(state);
  // 确认失败或客户端比已确认快照更新时，从节点都不能给出有效答复。
  if (!confirmed || req.routingInfoVersion > confirmed->routingInfoVersion) {
    // 分开统计客户端版本超前和本轮未取得快照，便于区分回退原因。
    RoutingInfoRelay::recordAnswer(confirmed ? "hint_ahead" : "round_failed");
    // 向客户端返回先前的 kNotPrimary 和可能的主节点提示，客户端在本次周期刷新中改走找主路径。
    CO_RETURN_ERROR(primary);
  }
  // 仅在从节点确定可以应答后采样，避免回退时两端重复计数。
  recordRequestVersion(req.routingInfoVersion);
  // 同版说明客户端已持有主节点确认的路由。
  if (req.routingInfoVersion == confirmed->routingInfoVersion) {
    // 单独统计无需传输完整路由的中继应答。
    RoutingInfoRelay::recordAnswer("null");
    // 客户端沿用旧图并更新刷新时间，updateRoutingInfo 不通知路由监听器。
    co_return GetRoutingInfoRsp::create(nullptr);
  }
  // 剩下的请求版本较旧，计入返回完整快照的应答次数。
  RoutingInfoRelay::recordAnswer("snapshot");
  // 把本次确认取得的共享指针移入响应，中继仍可保留自己的引用。
  co_return GetRoutingInfoRsp::create(std::move(confirmed));
}

// 处理从节点发起的专用确认请求，避免从节点之间递归转发。
CoTryTask<GetRoutingInfoRsp> GetRoutingInfoForRelayOperation::handle(MgmtdState &state) {
  // 上游也独立校验集群，拒绝来自其他集群的确认请求。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));

  // 主节点检查通过后才按中继持有的版本选择响应。
  auto handler = [&]() -> CoTryTask<GetRoutingInfoRsp> {
    // 关闭客户端采样，同版空响应由发起方解释为确认已有快照。
    co_return co_await answerAsPrimary(state, *this, req.routingInfoVersion, /* fromClient = */ false);
  };
  // 忽略 allowFollower，目标不是主节点时本轮确认以错误结束。
  co_return co_await doAsPrimary(state, std::move(handler));
}
}  // namespace hf3fs::mgmtd
