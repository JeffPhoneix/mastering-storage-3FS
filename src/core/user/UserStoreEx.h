#pragma once

#include "UserCache.h"
#include "UserStore.h"
#include "common/kv/IKVEngine.h"
#include "common/kv/TransactionRetry.h"

namespace hf3fs::core {

// 为元数据和管理服务封装用户查询、令牌验证与请求身份填充。
class UserStoreEx {
 public:
  // 引擎、重试配置和缓存配置均由调用方持有，使用期间须保持有效。
  UserStoreEx(kv::IKVEngine &kvEngine, const kv::TransactionRetry &transactionRetry, const UserCache::Config &cacheCfg);

  // When enabled, a validated root token may supply an unregistered UID/GID and supplementary groups.
  // 普通令牌须匹配登记的用户号和主组号，root 令牌默认可代理已登记用户且不核对主组号。
  CoTryTask<void> authenticate(flat::UserInfo &userInfo, bool allowAnyUidGid = false);
  // If `readonly` is non-null, it is set to whether `token` is a read-only derived token.
  // 返回令牌所属用户，只有验证成功才向可选输出参数写入只读属性。
  CoTryTask<flat::UserAttr> getUser(std::string_view token, bool *readonly = nullptr);
  // 按用户号查属性，不校验令牌，缺失返回 kAuthenticationFail，供属主转让和回收路径分别处理。
  CoTryTask<flat::UserAttr> getUser(flat::Uid uid);

  // Always reads the supplied transaction; never consults or updates UserCache.
  // Authorization callers must supply a transaction with a fresh read version.
  // 管理授权方须提供具有新读版本的事务，并在外层控制重试和超时。
  CoTryTask<flat::UserAttr> getUserUncached(kv::IReadOnlyTransaction &txn,
                                            std::string_view token,
                                            bool *readonly = nullptr);

  // 暴露当前实例的缓存，供元数据服务清理单个用户或全部用户。
  UserCache &cache() { return userCache_; }

 private:
  // 缓存未命中时通过外部引擎创建只读事务。
  kv::IKVEngine &kvEngine_;
  // 每次回源时从借用的配置读取退避上限和重试次数。
  const kv::TransactionRetry &transactionRetry_;
  // 复用同一套用户键编码和属性解码逻辑。
  UserStore userStore_;
  // 只在当前实例内共享查询结果，不保存单次令牌验证结论。
  UserCache userCache_;
};
}  // namespace hf3fs::core
