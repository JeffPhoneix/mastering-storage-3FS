#include "DisableTargetOperation.h"

#include "common/utils/StringUtils.h"
#include "fbs/mgmtd/NodeConversion.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {

// 校验管理请求后，在主节点内存中按目标编号和时间戳登记禁用。
CoTryTask<DisableTargetRsp> DisableTargetOperation::handle(MgmtdState &state) {
  // 先拦截发往错误集群的请求，防止同号目标被误禁用。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));
  // 启用认证时须通过用户查询且持有可写管理员令牌，失败就退出。
  CO_RETURN_ON_ERROR(co_await state.validateAdmin(*this, req.user));

  // 禁用只查正式目标表，强制移出链后仍在表中的目标也能命中。
  auto targetId = req.targetId;
  // C++ 客户端重发时沿用首次请求的时间，随后也用它核对路由。
  auto timestamp = req.timestamp;
  // 零值表示调用者没有提供禁用时间。
  if (timestamp == UtcTime{}) {
    // 在进入主节点处理前补取一次 UTC 时间，后续写入沿用该值。
    timestamp = UtcTime::now();
  }

  // doAsPrimary 在等锁前查主，本次内存更新没有事务内的租约复核。
  auto handler = [&]() -> CoTryTask<DisableTargetRsp> {
    // 与心跳更新共用写锁，防止两个写者从同一旧快照复制并互相覆盖。
    auto writerLock = co_await state.coScopedLock<"DisableTarget">();

    // Only update the in-memory target info; no version bump here.
    // MgmtdTargetInfoPersister persists it (disabledTimestamp !=
    // disabledPersistTimestamp) and MgmtdRoutingInfoVersionUpdater then does
    // the paired stored+memory version bump. The client waits for
    // disabledPersistTimestamp to catch up with its timestamp.
    // 用错误占位接收同步回调的结果，布尔值只表示是否实际改动目标。
    Result<bool> result = makeError(StatusCode::kUnknown);
    // 未禁用时直接写入请求时间，只有已禁用的目标才比较时间先后。
    state.rcuUpdateData([&](MgmtdData &data) { result = data.routingInfo.disableTarget(targetId, timestamp); });
    // 此时副本已发布，目标缺失才返回 StorageCode::kTargetNotFound，未改动的 false 仍算成功。
    CO_RETURN_AND_LOG_ON_ERROR(result);
    XLOG_OP_INFO(*this, "{} disabled, timestamp {}", targetId, timestamp);

    // 客户端还要等 disabled 为真、两时间戳相等且不早于请求、localState 为 OFFLINE，等候超时不会撤销禁用。
    co_return DisableTargetRsp{};
  };
  // 主节点租约检查未通过时直接返回 kNotPrimary，不执行内存更新。
  co_return co_await doAsPrimary(state, std::move(handler));
}
}  // namespace hf3fs::mgmtd
