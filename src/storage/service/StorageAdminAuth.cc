#include "common/utils/SemaphoreGuard.h"
#include "core/service/RegisteredPeer.h"
#include "storage/service/Components.h"
#include "storage/service/StorageOperator.h"

namespace hf3fs::storage {

// 从当前连接和管理端路由快照识别存储节点，未命中时留给用户令牌路径判断。
std::optional<flat::NodeId> StorageOperator::registeredStoragePeer(const serde::CallContext &ctx) const {
  // 对 RDMA 连接取控制面握手的对端地址，避免依赖请求自报的节点信息。
  const auto peerIP = core::socketPeerIP(ctx);
  // 缺少传输对象或无法取得有效的对端 IPv4 地址时，不授予节点身份。
  if (peerIP == 0) return std::nullopt;
  // 原子取得共享引用，使本次查询期间管理客户端保持存活。
  auto mgmtd = components_.mgmtdClient.load();
  // 管理客户端尚未装配时没有可核对的节点登记表。
  if (!mgmtd) return std::nullopt;
  // 读取本地缓存的路由，节点识别本身不发起远端查询。
  auto routing = mgmtd->getRoutingInfo();
  // 路由包装对象和底层快照都存在才能遍历节点。
  if (!routing || !routing->raw()) return std::nullopt;
  // 取首个节点号非零、登记端口非零且 IP 匹配的存储节点，不比较源端口或筛选节点状态。
  return core::findRegisteredStoragePeer(peerIP, *routing->raw());
}

// 为目标变更返回可审计的节点或用户身份，调用者只在成功后启动变更协程。
CoTryTask<StorageOperator::AdminIdentity> StorageOperator::validateAdmin(const flat::UserInfo &user,
                                                                         serde::CallContext &ctx) {
  // 从操作器配置读取当前鉴权开关和远程校验时限。
  const auto &auth = config_.admin_auth();
  // 关闭鉴权时直接走兼容路径，跳过下方的取消、期限及令牌检查。
  if (!auth.enabled()) {
    // 此处记录的是请求携带的用户号，未经过管理端确认。
    co_return AdminIdentity{.uid = user.uid, .storageNode = std::nullopt};
  }
  // 保留当前协程的取消令牌，供本地查表和远程等待结束后复查。
  auto cancellation = co_await folly::coro::co_current_cancellation_token;
  // 已取消的调用无需再查路由或占用远程校验名额。
  if (cancellation.isCancellationRequested()) {
    // 用中断错误让管理入口放弃尚未运行的变更任务。
    co_return makeError(StatusCode::kInterrupted, "Storage admin authentication canceled");
  }
  // 请求本身已到期时直接拒绝，节点身份也不能绕过此检查。
  if (ctx.isExpired()) {
    // 区分进入鉴权前已过期与后续等待管理端超时。
    co_return makeError(RPCCode::kRequestExpired, "Storage admin request expired before authentication");
  }
  // 已登记的存储节点走本地授权分支，无需用户令牌。
  if (auto nodeId = registeredStoragePeer(ctx)) {
    // 查表期间也可能收到取消通知，返回身份前再次检查。
    if (cancellation.isCancellationRequested()) {
      // 即使找到了节点也不向调用方交付已取消的授权。
      co_return makeError(StatusCode::kInterrupted, "Storage admin authentication canceled");
    }
    // 节点识别消耗的时间计入原请求期限。
    if (ctx.isExpired()) {
      // 拒绝在查表期间已经到期的管理操作。
      co_return makeError(RPCCode::kRequestExpired, "Storage admin request expired during peer validation");
    }
    // 用节点号标识审计主体，忽略请求中的用户号。
    co_return AdminIdentity{.uid = {}, .storageNode = nodeId};
  }
  // 未匹配存储节点时必须提供令牌才能向管理端求证。
  if (user.token.empty()) {
    // 缺少凭据属于认证失败，不消耗远程并发额度。
    co_return makeError(StatusCode::kAuthenticationFail, "Storage admin operation requires a user token");
  }

  // 从准备远程校验开始计时，包含取名额和取得客户端的开销。
  auto start = RelativeTime::now();
  // 先取本地配置允许的最长鉴权时间。
  auto budget = auth.timeout();
  // 仅当报文带时间戳且超时微秒数为正时，才从收包时刻扣除已消耗的时间。
  if (auto remaining = ctx.remainingTime()) {
    // 让管理端候选地址间的重试共用较短的时间预算。
    budget = std::min(budget, *remaining);
  }
  // 剩余时间耗尽时不再尝试发起鉴权。
  if (budget <= Duration::zero()) {
    // 此时远端尚未收到请求，按原请求过期返回。
    co_return makeError(RPCCode::kRequestExpired, "Storage admin request expired before authentication");
  }

  // Do not queue unbounded authentication work or hold target/disk locks while awaiting mgmtd.
  // 名额覆盖远程校验和返回后的复查，离开鉴权协程即归还，后续目标变更不占用它。
  SemaphoreGuard slot(adminAuthSemaphore_);
  // 只尝试立即取一个名额，避免鉴权积压在目标变更之前。
  if (!slot.tryWait()) {
    // 额度耗尽返回请求被拒，区别于令牌无效。
    co_return makeError(RPCCode::kRequestRefused, "Too many storage admin authentication requests");
  }
  // 重新取得管理客户端的强引用并持有到异步校验结束。
  auto mgmtd = components_.mgmtdClient.load();
  // 本地查表失败可以转查令牌，但远程校验必须有可用客户端。
  if (!mgmtd) {
    // 将客户端缺失作为连接失败交给上层审计。
    co_return makeError(RPCCode::kConnectFailed, "Mgmtd client is unavailable for storage admin authentication");
  }
  // 管理客户端在同一预算内对连接失败等错误换址重试，令牌无效或权限不足时直接返回。
  auto result = co_await mgmtd->validateStorageAdmin(user, budget);
  // 等待期间的取消优先于管理端返回的成功或错误。
  if (cancellation.isCancellationRequested()) {
    // 管理客户端会等在途 RPC 收尾，即使期间收到了成功应答也不能据此放行。
    co_return makeError(StatusCode::kInterrupted, "Storage admin authentication canceled");
  }
  // A successful but late reply must never authorize a mutation after its request budget.
  // 先核对原请求期限，使请求过期与单独的鉴权超时可区分。
  if (ctx.isExpired()) {
    // 迟到的答复不能触发目标变更。
    co_return makeError(RPCCode::kRequestExpired, "Storage admin request expired during authentication");
  }
  // 客户端从调用时另行计时，这里从取名额前算起，连同协程恢复的耗时一起复查。
  if (RelativeTime::now() - start >= budget) {
    // 将鉴权阶段自身超限报告为超时。
    co_return makeError(RPCCode::kTimeout, "Storage admin authentication timed out");
  }
  // 在有效期内收到的管理端错误原样交给调用者。
  CO_RETURN_ON_ERROR(result);
  // 审计使用管理端确认的用户号，节点身份留空。
  co_return AdminIdentity{.uid = result->uid, .storageNode = std::nullopt};
}

}  // namespace hf3fs::storage
