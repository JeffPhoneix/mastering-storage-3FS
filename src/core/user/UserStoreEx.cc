#include "UserStoreEx.h"

#include "common/kv/IKVEngine.h"
#include "common/kv/WithTransaction.h"
#include "core/user_token/UserToken.h"
#include "fdb/FDBRetryStrategy.h"

namespace hf3fs::core {
// MetaOperator 与 GcManager 共享同一实例，MgmtdState 另建实例，两端的用户缓存独立。
UserStoreEx::UserStoreEx(kv::IKVEngine &kvEngine,
                         const kv::TransactionRetry &transactionRetry,
                         const UserCache::Config &cacheCfg)
    // 借用服务的键值引擎，按需创建查询事务。
    : kvEngine_(kvEngine),
      // 保存重试配置引用，具体策略在每次缓存未命中时构造。
      transactionRetry_(transactionRetry),
      // 用服务传入的缓存配置初始化桶和锁。
      userCache_(cacheCfg) {}

// 根据令牌查找所属用户并验证令牌，可同时返回本次认证的只读限制。
CoTryTask<flat::UserAttr> UserStoreEx::getUser(std::string_view token, bool *readonly) {
  // 解出的用户号只用于定位候选用户，还需核对该用户保存的令牌。
  auto uid = decodeUidFromUserToken(token);
  // 无法解码时没有可信的查库键。
  if (UNLIKELY(uid.hasError())) {
    // 将输入格式错误转换为认证失败，避免继续查库。
    co_return makeError(StatusCode::kAuthenticationFail, "Token decode failed");
  }
  // 复用按用户号的缓存查询，命中时也要执行后续令牌校验。
  auto user = co_await getUser(*uid);
  // 用户缺失或事务读取失败时保留查询返回的错误。
  CO_RETURN_ON_ERROR(user);
  // 按当前 UTC 核对主令牌、限时令牌或对应的只读派生值。
  auto res = validateUserToken(*user, token, UtcClock::now());
  // 即使查到的是轮换前的缓存副本，令牌不匹配也直接失败，不会绕过缓存再查一次。
  if (res.hasError()) {
    XLOGF(ERR, "Token validate failed: {}, uid {}", res.error(), *uid);
    // 对外统一报告认证失败，具体校验原因只在此处记录。
    co_return makeError(StatusCode::kAuthenticationFail, "Token validate failed");
  }
  // 允许只需要用户属性的调用方省略输出地址。
  if (readonly) {
    // 成功结果为真代表只读派生令牌，为假代表读写令牌。
    *readonly = *res;
  }
  // MgmtdState::validateAdmin 还要求持有者具有 admin 标志且令牌可写。
  co_return *user;
}

// 将已验证的令牌身份与元数据请求声明的身份核对，并就地填充权限信息。
CoTryTask<void> UserStoreEx::authenticate(flat::UserInfo &userInfo, bool allowAnyUidGid) {
  // 单独保存令牌限制，代理其他用户时也不随属性切换。
  bool readonly = false;
  // 先验证请求中的令牌，取得持有者属性和只读标志。
  auto userFromToken = co_await getUser(userInfo.token, &readonly);
  // 令牌无效或查库出错时终止，不能仅凭请求声明授予权限。
  CO_RETURN_ON_ERROR(userFromToken);

  // 只有显式放宽身份限制且令牌持有者具备代理资格时才信任请求中的身份。
  if (allowAnyUidGid && userFromToken->root) {
    // Trust the caller's identity only after validating the privileged token.
    // Do not load/cache randomly assigned UIDs or inherit the token owner's groups.
    // 保留请求中的用户号、组号和附加组，仅回填令牌的只读限制。
    userInfo.readonly = readonly;
    // 此处不加载目标能力，非特权属主转让需要时由 MetaOperator::prepareTransfer 按请求用户号补查。
    co_return Void{};
  }

  // 常规模式下仍允许具有代理资格的持有者切换到已登记用户。
  if (userFromToken->root) {
    XLOGF(DBG, "Root user {}, uid {}, euid {}", userFromToken->name, userFromToken->uid, userInfo.uid);
    // 仅切换用户号时另查目标属性，无论是否切换都保留请求中的主组号。
    if (userInfo.uid != userFromToken->uid) {
      // root users can act as anyone
      // 用请求用户的属性替换持有者属性，后续按目标用户填充权限。
      userFromToken = co_await getUser(userInfo.uid);
      // 目标未登记或查询失败时拒绝继续，不能回退到持有者权限。
      CO_RETURN_ON_ERROR(userFromToken);
    }
  } else {
    // 普通令牌必须同时匹配请求用户号和主组号。
    if (userInfo.uid != userFromToken->uid || userInfo.gid != userFromToken->gid) {
      // 记录请求身份与登记身份，供定位不匹配的字段。
      auto msg = fmt::format("User not match, userInfo {}, (uid {}, gid {})",
                             userInfo,
                             userFromToken->uid.toUnderType(),
                             userFromToken->gid.toUnderType());
      XLOGF(ERR, "{}", msg);
      // 身份不符时立即返回认证失败，不填充附加组或能力。
      co_return makeError(StatusCode::kAuthenticationFail, std::move(msg));
    }
  }

  // 以实际操作用户的登记组覆盖请求附加组，移动的是查询副本。
  userInfo.groups = std::move(userFromToken->groups);
  // the acting user's capabilities: a root token acting as another user gets that user's, not its own.
  // 代理时使用目标用户的能力位，供后续变更属主等操作检查。
  userInfo.capabilities = userFromToken->capabilities;
  // keep the flag even when a root user acts as another user: it reflects the presented token.
  // MetaOperator::runOp 合并服务和令牌的只读限制，可能绕过 runOp 的 create 在入口就检查此位。
  userInfo.readonly = readonly;
  // 身份填充完成后，调用方才能继续执行元数据操作。
  co_return Void{};
}

// 按调用方事务的读版本验证令牌，本函数不创建事务，也不推进读版本。
CoTryTask<flat::UserAttr> UserStoreEx::getUserUncached(kv::IReadOnlyTransaction &txn,
                                                       std::string_view token,
                                                       bool *readonly) {
  // 从令牌中取出用户号，避免依赖请求自报的身份。
  auto uid = decodeUidFromUserToken(token);
  // 解码失败直接拒绝，不发起用户键读取。
  if (!uid) co_return makeError(StatusCode::kAuthenticationFail, "Token decode failed");
  // 直接复用外层事务，绕过本地属性和缺失标记，也不回填缓存。
  auto user = co_await userStore_.getUser(txn, *uid);
  // 保留事务或解码错误，让外层按错误类别决定是否重试。
  CO_RETURN_ON_ERROR(user);
  // 成功读到空值表示令牌所属用户不存在，按认证失败处理。
  if (!user->has_value()) co_return makeError(StatusCode::kAuthenticationFail, "User not found");
  // 在读取完成后按当前时间检查令牌，避免使用查库前的过期判断。
  auto validated = validateUserToken(**user, token, UtcClock::now());
  // 令牌已过期或与记录不符时不交付用户属性。
  if (!validated) co_return makeError(StatusCode::kAuthenticationFail, "Token validate failed");
  // 调用方可据此拒绝用只读令牌执行管理写操作。
  if (readonly) *readonly = *validated;
  // validateAdminToken 再检查管理标志和只读限制，通过后返回持有者的用户号。
  co_return std::move(**user);
}

// 按用户号查询时先区分两类缓存命中，仅在无有效结论时启动只读事务。
CoTryTask<flat::UserAttr> UserStoreEx::getUser(flat::Uid uid) {
  // 同步查询返回独立结果，后续协程等待期间不持有桶锁。
  auto getResult = userCache_.get(uid);
  // 正向命中可直接使用缓存属性。
  if (getResult.attr) {
    // 交付属性副本，按令牌查询的上层仍会核验令牌。
    co_return *getResult.attr;
  }
  // 无属性但带标记说明近期已确认该用户不存在。
  if (getResult.marked) {
    // 与查库缺失返回同一码，MetaOperator::findUser 将其转为空值，GcManager::getGcUser 则用同号主组。
    co_return makeError(StatusCode::kAuthenticationFail, fmt::format("Uid {} not found", uid.toUnderType()));
  }
  // 每次回源独立计算重试次数和退避时间。
  auto strategy = kv::FDBRetryStrategy(
      // 使用配置的退避上限和重试次数，只读操作允许重试可能已提交类错误。
      {transactionRetry_.max_backoff(), transactionRetry_.max_retry_count(), /*retryMaybeCommitted=*/true});
  // 初始化失败直接返回，回调出错后只有未耗尽次数且策略判定可重试的事务错误才可能重读。
  auto result = co_await kv::WithTransaction(strategy).run(
      // 将新建只读事务的所有权交给包装器，只读路径无需提交。
      kvEngine_.createReadonlyTransaction(),
      // 每次重试在策略处理后的事务上重新读取同一用户。
      [&](kv::IReadOnlyTransaction &txn) -> CoTryTask<std::optional<UserAttr>> {
        // 保留成功空值与读取错误的区别，供外层决定是否可以缓存。
        co_return co_await userStore_.getUser(txn, uid);
      });
  // 策略初始化、读库或解码最终失败时均不能推断用户不存在。
  if (result.hasError()) {
    // 原样返回错误，不写入缺失标记，后续请求仍可重新查询。
    CO_RETURN_ERROR(result);
  } else {
    // 查库成功就回填属性或缺失标记，外层令牌校验失败也不会撤销这次写入。
    userCache_.set(uid, *result);
    // 有属性时返回本次事务读到的用户。
    if (result->has_value()) {
      // 调用方得到独立属性，后续缓存替换不影响本次结果。
      co_return **result;
    } else {
      // 空结果已写入短期缓存，本次请求也按认证失败结束。
      co_return makeError(StatusCode::kAuthenticationFail, fmt::format("Uid {} not found", uid.toUnderType()));
    }
  }
}
}  // namespace hf3fs::core
