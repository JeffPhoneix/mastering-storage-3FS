#pragma once

#include "common/kv/ITransaction.h"
#include "core/user/UserCache.h"
#include "fbs/core/user/User.h"

namespace hf3fs::core {
// 主组和附加组都使用协议定义的组号类型。
using flat::Gid;
// 用户号决定持久化键，名称只存放在值中。
using flat::Uid;
// 查库和写入接口传递同一种可序列化用户属性。
using flat::UserAttr;
// 请求身份与持久化属性分开，调用方负责请求鉴权。
using flat::UserInfo;
// 点查和列举只依赖读取接口，也可复用调用方的读写事务。
using hf3fs::kv::IReadOnlyTransaction;
// 修改用户需要可写事务，提交和重试由外层负责。
using hf3fs::kv::IReadWriteTransaction;

// 在调用方的事务中读写用户记录，写接口成功后仍需外层提交，本类不更新 UserCache。
class UserStore {
 public:
  // 存储对象不持有连接或事务，管理命令可按次创建。
  UserStore() = default;

  // 按用户号读取，成功的空结果表示键不存在，读取或解码失败另行返回错误。
  CoTryTask<std::optional<UserAttr>> getUser(IReadOnlyTransaction &txn, Uid uid);

  // 按用户号判重，已有记录返回 kExists，创建时未指定令牌则生成读写令牌。
  CoTryTask<UserAttr> addUser(IReadWriteTransaction &txn,
                              Uid uid,
                              String name,
                              std::vector<Gid> groups,
                              bool isRootUser,
                              bool isAdmin = false,
                              std::string_view token = {},
                              flat::UserCapabilities capabilities = {});

  // 删除前确认记录可读，用户不存在时返回找不到用户的错误。
  CoTryTask<void> removeUser(IReadWriteTransaction &txn, Uid uid);

  // 能力掩码可整体替换、按位追加或按位撤销。
  enum class CapsOperation { Replace, Add, Remove };

  // 只修改指定字段，空名称和空组指针保留原值，传入空组向量则清空附加组。
  CoTryTask<UserAttr> setUserAttr(IReadWriteTransaction &txn,
                                  Uid uid,
                                  std::string_view newName,
                                  const std::vector<Gid> *gids,
                                  std::optional<bool> isRootUser,
                                  std::optional<bool> isAdmin,
                                  std::optional<flat::UserCapabilities> capabilities = std::nullopt,
                                  CapsOperation capsOperation = CapsOperation::Replace);

  // 更换主令牌时，invalidateExistedToken 为真则保留原历史列表，为假则延期旧主令牌并检查总数。
  CoTryTask<UserAttr> setUserToken(IReadWriteTransaction &txn,
                                   Uid uid,
                                   std::string_view newToken,
                                   bool invalidateExistedToken,
                                   size_t maxTokens,
                                   Duration tokenLifetimeExtendLength);

  // 在同一事务中列举用户，任一记录解码失败都会使整次列举失败。
  CoTryTask<std::vector<UserAttr>> listUsers(IReadOnlyTransaction &txn);
};
}  // namespace hf3fs::core
