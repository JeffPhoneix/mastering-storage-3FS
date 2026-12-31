#include "ValidateStorageAdminOperation.h"

#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/Sleep.h>

#include "common/kv/WithTransaction.h"
#include "common/kv/mem/MemKVEngine.h"
#include "core/service/RegisteredPeer.h"
#include "fdb/HybridKvEngine.h"
#include "mgmtd/service/MgmtdConfig.h"

namespace hf3fs::mgmtd {
namespace {

// 将节点登记查询和用户校验封装为有截止时间的只读任务，沿用各自回调的结果类型。
template <class Handler>
auto readAdminData(MgmtdState &state,
                   Duration budget,
                   Handler handler) -> std::invoke_result_t<Handler, kv::IReadOnlyTransaction &> {
  // 每次只读查询取传入预算与服务上限的较小值，事务重试共用这个截止点。
  const auto deadline = RelativeTime::now() + std::min(state.config_.storage_admin_validation_timeout(), budget);
  // 保留外层取消令牌，区分调用者中止与并发任务结束引起的内部取消。
  const auto cancellation = co_await folly::coro::co_current_cancellation_token;

  // This read is independent of leadership and deliberately ignores authenticate:
  // node membership and administrator credentials both require current control records.
  // 从服务环境借用引擎，此路径不以本机持有主租约或开启普通鉴权为前提。
  auto *engine = state.env_->kvEngine().get();
  // 混合引擎需显式选择读取控制记录的后端。
  if (auto *hybrid = dynamic_cast<kv::HybridKvEngine *>(engine)) {
    // 让节点登记和用户权限都通过控制引擎取得当前记录。
    engine = &hybrid->controlEngine();
  // 除混合引擎外这里只直接接受内存引擎。
  } else if (!dynamic_cast<kv::MemKVEngine *>(engine)) {
    // 其他引擎无法在此路径确认读取语义，返回不支持并拒绝用旧数据授权。
    co_return makeError(StatusCode::kNotImplemented, "Admin validation requires a fresh-read KV engine");
  }
  // 由外层协程持有只读事务，读取任务和计时任务借用同一对象。
  auto txn = engine->createReadonlyTransaction();
  // 创建事务失败时直接返回事务错误，避免后续任务解引用空指针。
  if (!txn) co_return makeError(TransactionCode::kFailed, "Cannot create admin validation transaction");

  // Transient transaction errors are retried through the transaction's reset hook, so every
  // attempt reads the control records at a fresh read version.
  // 每轮重试先重新检查外部取消和剩余预算，再执行具体查询。
  auto readAttempt = [&](kv::IReadOnlyTransaction &txn) -> std::invoke_result_t<Handler, kv::IReadOnlyTransaction &> {
    // 调用者已经取消时终止本次尝试，返回中断状态。
    if (cancellation.isCancellationRequested()) co_return makeError(StatusCode::kInterrupted);
    // 事务重置或退避可能用尽预算，开始新的读取前再次核对时间。
    if (RelativeTime::now() >= deadline) {
      // 截止后不再调用鉴权回调，向事务执行器报告超时。
      co_return makeError(RPCCode::kTimeout, "Admin validation deadline expired");
    }
    // 将当次事务传给节点扫描或令牌验证回调，让读取错误进入统一重试流程。
    co_return co_await handler(txn);
  };
  // A pending FDB read only wakes on cancellation when the transaction itself is canceled. When the read finishes
  // first, collectAnyNoDiscard cancels the timer and joins both tasks before destroying their transaction.
  // 计时任务负责在预算耗尽或外层取消时唤醒可能阻塞的事务读取。
  auto watchdog = [&]() -> CoTask<bool> {
    // 扣除引擎选择和事务创建耗时，已过期时按零等待处理。
    const auto remaining = std::max(deadline - RelativeTime::now(), Duration::zero());
    // 捕获计时器的完成状态，便于判别读取先结束时发出的取消信号。
    auto timer =
        // 将剩余时长向上取整到毫秒，最终是否超时仍按原截止时间判断。
        co_await folly::coro::co_awaitTry(folly::coro::sleep(std::chrono::ceil<std::chrono::milliseconds>(remaining)));
    // 读取先完成导致计时器被内部取消时返回 false，避免再取消已完成的事务。
    if (timer.template hasException<OperationCancelled>() && !cancellation.isCancellationRequested()) co_return false;
    // 其余情况下等待事务取消操作结束，取消结果不覆盖外层的中断或超时判定。
    IGNORE_RESULT(co_await txn->cancel());
    // 标记计时分支已走到取消事务的路径，阻止迟到的读取被采纳。
    co_return true;
  };
  // 使用管理服务的事务策略处理可重试错误，共用上面确定的截止时间。
  auto retry = kv::WithTransaction(state.createRetryStrategy());
  // 先结束的一方请求取消另一方，仍须等双方退出才能销毁事务，截止时间不保证协程届时已返回。
  auto [read, timedOut] = co_await folly::coro::collectAnyNoDiscard(retry.run(*txn, readAttempt), watchdog());
  // 外层取消优先于计时状态和读取结果，即便已经读到身份也返回中断。
  if (cancellation.isCancellationRequested()) co_return makeError(StatusCode::kInterrupted);
  // 计时任务异常、主动取消事务或汇合时已到期，任一条件都使本次身份失效。
  if (!timedOut.hasValue() || *timedOut || RelativeTime::now() >= deadline) {
    // 统一报告鉴权超时，避免采纳越过期限的成功结果。
    co_return makeError(RPCCode::kTimeout, "Admin validation deadline expired");
  }
  // 在未超时的情况下，将读取协程的取消异常映射为中断。
  if (read.template hasException<OperationCancelled>()) co_return makeError(StatusCode::kInterrupted);
  // 其他读取异常转换成事务失败，避免异常穿过鉴权接口。
  if (read.hasException()) co_return makeError(TransactionCode::kFailed, "Admin validation read failed");
  // 取出读取任务返回的业务结果，保留用户校验错误或最终事务错误。
  co_return std::move(read).value();
}

// 为两条鉴权入口共用可写管理员令牌检查，返回令牌持有者的用户号。
CoTryTask<flat::Uid> validateAdminToken(MgmtdState &state, const flat::UserInfo &user, Duration budget) {
  // 把校验回调交给限时只读任务，重试时重新读取用户权限。
  return readAdminData(state, budget, [&](kv::IReadOnlyTransaction &txn) -> CoTryTask<flat::Uid> {
    // 由令牌验证过程写回只读属性，管理员身份本身不足以授予写权限。
    bool readonly = false;
    // 从令牌解析用户号，绕过缓存读取用户记录，读完再按当时的 UTC 时间校验令牌。
    auto owner = co_await state.userStore_.getUserUncached(txn, user.token, &readonly);
    // 用户不存在、令牌无效或读取失败时不再访问用户属性。
    CO_RETURN_ON_ERROR(owner);
    // 普通用户和仅持只读令牌的管理员均不能执行写操作。
    if (!owner->admin || readonly) {
      // 两类权限不足统一返回 kNotAdmin，调用方不能据此继续管理操作。
      co_return makeError(MgmtdCode::kNotAdmin, "Operation requires a writable administrator token");
    }
    // 返回已验证记录中的用户号，忽略请求自行声明的用户号。
    co_return owner->uid;
  });
}

}  // namespace

// 处理客户端发往任一管理副本的存储管理员校验请求。
CoTryTask<ValidateStorageAdminRsp> ValidateStorageAdminOperation::handle(MgmtdState &state) {
  // 先拒绝集群标识不符的凭据请求，不进入用户查询。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));
  // 请求体不携带客户端的剩余预算，服务端按自身配置计时，客户端另行丢弃迟到的应答。
  auto uid = co_await validateAdminToken(state, req.user, state.config_.storage_admin_validation_timeout());
  // 客户端在总预算内可因超时改问其他副本，收到 kNotAdmin 则直接结束。
  CO_RETURN_ON_ERROR(uid);
  // 将核实的用户号装入响应，存储端还会复查请求是否已过期。
  co_return ValidateStorageAdminRsp::create(*uid);
}

// 供管理节点本机热更新鉴权，优先识别已登记的服务主机，再尝试管理员身份。
CoTryTask<core::ConfigAdminAuth::Identity> authorizeConfigUpdate(MgmtdState &state,
                                                                 uint32_t peerIP,
                                                                 const flat::UserInfo &user,
                                                                 Duration budget) {
  // 在识别节点前固定总期限，两种身份查询共用调用方的时间预算。
  const auto deadline = RelativeTime::now() + budget;
  // 对端地址为零、回环或链路本地地址时无法唯一识别主机，直接转入令牌路径。
  if (core::canIdentifyServiceHost(peerIP)) {
    // Followers may still hold routing data from a previous lease. All replicas can
    // confirm the registered endpoints in the control store at a fresh read version.
    // 用独立只读回调查找节点，区分查表出错与成功读取但没有匹配项。
    auto findNode = [&](kv::IReadOnlyTransaction &txn) -> CoTryTask<std::optional<flat::NodeId>> {
      // 从控制存储加载持久化节点，避免依据旧租约留下的内存路由授权。
      auto nodes = co_await state.store_.loadAllNodes(txn);
      // 扫描失败先交给读取任务处理，外层仍可在剩余预算内改验令牌。
      CO_RETURN_ON_ERROR(nodes);
      // 多个节点可能共用同一 IP，取首个符合条件的节点号，不要求地址唯一。
      for (const auto &node : *nodes) {
        // 节点须属于允许的服务类型、编号非零且无禁用标签，登记的 IP 端点须有非零端口，但不比对源端口。
        if (core::matchesRegisteredServicePeer(peerIP, node)) co_return std::optional(node.nodeId);
      }
      // 遍历结束仍无匹配时返回空候选，不能凭来源地址放行。
      co_return std::nullopt;
    };
    // 节点查询受单次读取上限约束，超时后等取消收尾结束，再判断总预算是否还够验令牌。
    auto node = co_await readAdminData(state, budget, findNode);
    // 仅读取成功且找到匹配项时，以节点号构造身份并跳过用户令牌检查。
    if (node && node->has_value()) co_return core::ConfigAdminAuth::Identity{**node};
  }
  // A missing match or a failed registry read grants no exemption. Use a separate
  // transaction for the token so a failed range read cannot poison the fallback.
  // 无匹配、读取失败或地址不可用时，在开启新事务前检查外层取消状态。
  const auto cancellation = co_await folly::coro::co_current_cancellation_token;
  // 已取消的热更新不再发起用户记录读取。
  if (cancellation.isCancellationRequested()) co_return makeError(StatusCode::kInterrupted);
  // 从总期限中扣除节点查找耗时，令牌路径只能用余下的时间。
  const auto remaining = deadline - RelativeTime::now();
  // 剩余预算耗尽时直接超时，禁止为备用路径重新分配完整时限。
  if (remaining <= Duration::zero()) co_return makeError(RPCCode::kTimeout, "Config authorization deadline expired");
  // 没有已确认的节点身份时，调用方必须提供管理员凭据。
  if (user.token.empty()) {
    // 空令牌按认证失败返回，不进入用户存储。
    co_return makeError(StatusCode::kAuthenticationFail, "Hot config updates require an administrator token");
  }
  // 使用新的只读事务验证令牌，避免复用可能已失败的节点扫描事务。
  auto uid = co_await validateAdminToken(state, user, remaining);
  // 用户校验失败时将具体错误交给 Core，不能回退到请求自报身份。
  CO_RETURN_ON_ERROR(uid);
  // 以用户号构造身份，供 Core 区分并记录管理员和节点两种热更新来源。
  co_return core::ConfigAdminAuth::Identity{*uid};
}
}  // namespace hf3fs::mgmtd
