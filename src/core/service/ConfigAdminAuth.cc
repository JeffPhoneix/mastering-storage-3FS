#include "ConfigAdminAuth.h"

#include "common/serde/CallContext.h"
#include "common/utils/SemaphoreGuard.h"
#include "fbs/core/service/Rpc.h"

namespace hf3fs::core {

// 在调用方取得应用配置锁之前完成身份校验，并拒绝已失效的校验结果。
CoTryTask<void> ConfigAdminAuth::authorize(const HotUpdateConfigReq &req, serde::CallContext &ctx) {
  // 保留当前协程的取消令牌，跨越异步校验后仍能观察等待期间的取消请求。
  const auto cancellation = co_await folly::coro::co_current_cancellation_token;
  // 已取消的请求直接中断，不占用并发名额。
  if (cancellation.isCancellationRequested()) co_return makeError(StatusCode::kInterrupted);
  // 为单次配置鉴权设置五秒上限，未声明超时的请求也受此限制。
  const Duration maxBudget = 5_s;
  // 从请求收包后的剩余时长和本地上限中取较短者，扣除已消耗的请求时间。
  const auto budget = std::min(maxBudget, ctx.remainingTime().value_or(maxBudget));
  // 请求预算已经耗尽时不再联系校验器。
  if (budget <= Duration::zero()) co_return makeError(RPCCode::kRequestExpired);
  // 先固定本地截止时刻，后续取名额和提取地址的耗时也计入预算。
  const auto deadline = RelativeTime::now() + budget;

  // 守卫跨越协程挂起点，成功取得的名额在正常返回或错误退出时自动归还。
  SemaphoreGuard slot(slots_);
  // 名额用尽就立即拒绝本次请求，避免在服务端排队等待鉴权。
  if (!slot.tryWait()) co_return makeError(RPCCode::kRequestRefused, "Too many config authentication requests");
  // 未注入校验器时返回连接失败，不能跳过身份检查。
  if (!validate_) co_return makeError(RPCCode::kConnectFailed, "Config admin validator unavailable");
  // 从实际连接提取源地址，缺失时传零让校验器判断令牌路径。
  const auto peerIP = socketPeerIP(ctx);
  // 等待注入的校验器返回身份，此时仍占用鉴权名额。
  auto identity = co_await validate_(peerIP, req.userInfo, budget);
  // 等待期间发生取消时优先返回中断，丢弃随后到达的身份结果。
  if (cancellation.isCancellationRequested()) co_return makeError(StatusCode::kInterrupted);
  // 原请求自收包起的时限已到时报告请求过期。
  if (ctx.isExpired()) co_return makeError(RPCCode::kRequestExpired);
  // 原请求尚未过期也可能超过本地鉴权时限，此时按超时拒绝更新。
  if (RelativeTime::now() >= deadline) co_return makeError(RPCCode::kTimeout);
  // 只有请求仍有效时才向上层传递校验器自身的错误。
  CO_RETURN_ON_ERROR(identity);
  // 节点身份来自登记端点匹配，令牌路径在此取不到节点号。
  const auto *node = std::get_if<flat::NodeId>(&*identity);
  // 仅令牌路径有经核实的用户号，节点路径不会把自报用户号当作验证结果。
  const auto *uid = std::get_if<flat::Uid>(&*identity);
  // 分别记录连接来源、验证身份、自报用户号和更新内容，此时尚未执行配置变更。
  XLOGF(CRITICAL,
        "Hot update config requested: source_ip={} uid={} node_id={} claimed_uid={} render={} update={:?}",
        peerIP ? folly::IPAddressV4::fromLong(peerIP).str() : "unknown",
        uid ? std::to_string(uid->toUnderType()) : "unknown",
        node ? std::to_string(node->toUnderType()) : "unknown",
        req.userInfo.uid.toUnderType(),
        req.render,
        req.update);
  // 通知热更新操作可以继续，配置是否生效由后续应用调用决定。
  co_return Void{};
}

}  // namespace hf3fs::core
