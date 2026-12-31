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
  // 最多给校验器五秒预算，本层等它返回后才判定结果是否超时。
  const Duration maxBudget = 5_s;
  // 请求超时以微秒计，扣除服务端收包后的耗时再取较短者，未提供正超时值时沿用五秒。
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
  // 校验器收到的是原预算，外层复查截止时间时才算上申请名额和取址的耗时。
  auto identity = co_await validate_(peerIP, req.userInfo, budget);
  // 恢复后依次检查取消、请求过期和本地超时，任一命中都会覆盖校验器返回的成功或错误。
  if (cancellation.isCancellationRequested()) co_return makeError(StatusCode::kInterrupted);
  if (ctx.isExpired()) co_return makeError(RPCCode::kRequestExpired);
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
  // 返回时归还名额，调用方随后才等待配置锁，锁等待和写入不受这里的五秒预算约束。
  co_return Void{};
}

}  // namespace hf3fs::core
