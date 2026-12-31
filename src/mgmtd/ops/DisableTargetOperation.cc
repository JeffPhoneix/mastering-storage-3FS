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

  // 这里按正式目标索引查找，只有孤立记录的编号无法禁用。
  auto targetId = req.targetId;
  // 保留客户端发起请求的时间，供其随后比较路由中的禁用进度。
  auto timestamp = req.timestamp;
  // 零值表示调用者没有提供禁用时间。
  if (timestamp == UtcTime{}) {
    // 在进入主节点处理前补取一次 UTC 时间，后续写入沿用该值。
    timestamp = UtcTime::now();
  }

  // 外层协程等待处理结束，引用捕获的目标编号和时间戳在等锁期间仍有效。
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
    // 在副本中对未禁用或禁用时间较旧的目标写入标记和时间，回调结束后原子发布。
    state.rcuUpdateData([&](MgmtdData &data) { result = data.routingInfo.disableTarget(targetId, timestamp); });
    // 目标不存在时返回 kTargetNotFound，已禁用且时间不早于请求时返回的 false 仍算成功。
    CO_RETURN_AND_LOG_ON_ERROR(result);
    XLOG_OP_INFO(*this, "{} disabled, timestamp {}", targetId, timestamp);

    // 此时不等后台写入，C++ 客户端还要求目标已禁用、两时间戳相等且不早于请求、状态为离线。
    co_return DisableTargetRsp{};
  };
  // 主节点租约检查未通过时直接返回 kNotPrimary，不执行内存更新。
  co_return co_await doAsPrimary(state, std::move(handler));
}
}  // namespace hf3fs::mgmtd
