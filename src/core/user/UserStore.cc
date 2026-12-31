#include "UserStore.h"

#include <fmt/core.h>
#include <folly/logging/xlog.h>

#include "common/kv/KeyPrefix.h"
#include "common/serde/Serde.h"
#include "common/utils/Result.h"
#include "common/utils/SerDeser.h"
#include "core/user/UserCache.h"
#include "core/user_token/UserToken.h"
#include "fdb/FDBTransaction.h"

namespace hf3fs::core {
namespace {
// 统一构造用户键，使点查、写入和删除定位到同一条记录。
String packUid(Uid uid) {
  // 用户前缀还用于列举时划定扫描区间。
  static constexpr auto prefix = kv::KeyPrefix::User;
  // 让返回的字符串持有完整二进制键，可包含零字节。
  String buf;
  // 键共八字节，前缀和用户号各占四字节。
  buf.reserve(sizeof(prefix) + sizeof(Uid::UnderlyingType));
  // 序列化器将字段的原始字节依次追加到缓冲区。
  Serializer ser(buf);
  // 按小端内存布局写出前缀时，前四字节正好是 listUsers 扫描的 USER。
  ser.put(prefix);
  // 再写用户号的底层数值，与列举时的解码顺序一致。
  ser.put(uid.toUnderType());
  // 将完整键交给事务调用方持有。
  return buf;
}

// 创建和轮换共用写入前校验，限定令牌类型及所属用户。
Result<Void> ensureTokenMatchUid(std::string_view token, flat::Uid uid) {
  // 解码时检查格式、类型标识和校验码，再取出所属用户号。
  auto decoded = decodeUserToken(token);
  // 解码失败时保留原始格式错误，阻止写入。
  RETURN_ON_ERROR(decoded);
  // 只读令牌由读写令牌派生，不能充当持久化主令牌。
  if (decoded->readonly) {
    // stored tokens must be read-write: read-only tokens are derived on the fly, never stored
    // 将误传派生令牌报告为输入格式错误。
    return makeError(StatusCode::kInvalidFormat, "Could not set a read-only token");
  }
  // 比较令牌中的用户号和即将写入的键，避免跨用户保存。
  if (flat::Uid(decoded->uid) != uid) {
    // 所属用户不符时拒绝本次设置。
    return makeError(StatusCode::kInvalidFormat, "Could not set token from other uid");
  }
  // 通过校验只表明令牌可用于该用户的写入。
  return Void{};
}
}  // namespace

// 在调用方事务中读取用户，将缺失与读取失败分别交给上层处理。
CoTryTask<std::optional<UserAttr>> UserStore::getUser(IReadOnlyTransaction &txn, Uid uid) {
  // 按请求用户号生成精确键。
  auto key = packUid(uid);
  // 等待事务读取完成，结果内层可选值表示键是否存在。
  auto getResult = co_await txn.get(key);
  // 将读取错误返回给调用方，避免上层把故障缓存为用户不存在。
  CO_RETURN_ON_ERROR(getResult);
  // 只有成功读取且没有值时才进入缺失分支。
  if (!getResult->has_value()) {
    // 让认证缓存记录缺失，也让更新操作自行转换为未找到错误。
    co_return std::nullopt;
  }
  // 取出已存在的值供下方调试日志使用。
  auto value = **getResult;
  XLOGF(DBG,
        "key value {:02x} {:02x}",
        fmt::join(key.data(), key.data(), ","),
        fmt::join(value.data(), value.data(), ","));
  // 用独立属性对象接收解码结果。
  UserAttr attr;
  // 记录损坏时终止查询，不返回部分填充的属性。
  CO_RETURN_ON_ERROR(serde::deserialize(attr, **getResult));
  // 以键中的用户号为准，兼容值中未记录用户号的旧数据。
  attr.uid = uid;  // old versions of UserAttr didn't persist uid
  // 将完整属性交给认证或后续的读改写操作。
  co_return attr;
}

// 在同一读写事务内检查用户号占用情况并准备新记录。
CoTryTask<UserAttr> UserStore::addUser(IReadWriteTransaction &txn,
                                       Uid uid,
                                       String name,
                                       std::vector<Gid> groups,
                                       bool isRootUser,
                                       bool isAdmin,
                                       std::string_view token,
                                       flat::UserCapabilities capabilities) {
  // 用户号决定唯一键，重名检查不在此处执行。
  auto key = packUid(uid);
  // 先用普通事务读检查目标键，避免直接覆盖现有用户。
  auto getResult = co_await txn.get(key);
  // 无法确定键是否存在时不继续创建。
  CO_RETURN_ON_ERROR(getResult);
  // 只要键已有值就报告重复，无需反序列化旧记录。
  if (getResult->has_value()) co_return makeError(MetaCode::kExists);

  // 从协议默认值开始组装属性，历史令牌列表初始为空。
  UserAttr attr;
  // 接管调用方传入的名称，避免再次复制字符串。
  attr.name = std::move(name);
  // 新记录在值中也保存与键一致的用户号。
  attr.uid = uid;
  // 初始主组号取用户号的数值，与附加组列表分开保存。
  attr.gid = flat::Gid(uid);
  // 接管附加组，认证成功后可用于组权限判断。
  attr.groups = std::move(groups);
  // 此标志决定令牌持有者在认证时能否代理其他用户。
  attr.root = isRootUser;
  // 管理权限独立设置，管理服务另行检查此位。
  attr.admin = isAdmin;
  // 保存初始能力位，供元数据服务按实际操作用户加载。
  attr.capabilities = capabilities;

  // 非空输入表示调用方已指定主令牌。
  if (!token.empty()) {
    // 写入前拒绝只读令牌及其他用户的令牌。
    CO_RETURN_ON_ERROR(ensureTokenMatchUid(token, uid));
    // 将借用的令牌内容复制进用户属性。
    attr.token = token;
  } else {
    // 未指定时为该用户生成带随机盐的读写令牌。
    attr.token = encodeUserToken(uid);
  }

  // 序列化整条属性并等待事务接受写入，失败时不向外返回新用户。
  CO_RETURN_ON_ERROR(co_await txn.set(key, serde::serialize(attr)));
  // 返回本次尝试的属性，外层重试时若用户仍不存在且未指定令牌，会重新生成令牌。
  co_return attr;
}

// 删除前读取并解码现有用户，区分不存在、损坏和可删除三种情况。
CoTryTask<void> UserStore::removeUser(IReadWriteTransaction &txn, Uid uid) {
  // 在将要清除键的同一事务中确认目标用户。
  auto fetchResult = co_await getUser(txn, uid);
  // 查询或解码失败时保留记录并向外传错。
  CO_RETURN_ON_ERROR(fetchResult);
  // 已经缺失的用户不能再次按成功删除处理。
  if (!fetchResult->has_value()) {
    // 将查询的空结果转换为携带用户号的未找到错误。
    co_return makeError(MetaCode::kNotFound, fmt::format("Uid {} not found", uid.toUnderType()));
  }
  // 重新构造与读取时完全相同的用户键。
  auto key = packUid(uid);
  // 将清除操作的结果直接交给外层，提交后删除才生效。
  co_return co_await txn.clear(key);
}

// 以当前属性为基础应用局部修改，未指定的字段沿用原值。
CoTryTask<UserAttr> UserStore::setUserAttr(IReadWriteTransaction &txn,
                                           Uid uid,
                                           std::string_view newName,
                                           const std::vector<Gid> *gids,
                                           std::optional<bool> isRootUser,
                                           std::optional<bool> isAdmin,
                                           std::optional<flat::UserCapabilities> capabilities,
                                           CapsOperation capsOperation) {
  // 每次事务尝试都从当前读版本重新获取属性。
  auto fetchResult = co_await getUser(txn, uid);
  // 读取失败时不能用默认值覆盖旧用户。
  CO_RETURN_ON_ERROR(fetchResult);
  // 属性修改只适用于已登记的用户。
  if (!fetchResult->has_value()) {
    // 报告具体缺失的用户号，不隐式创建记录。
    co_return makeError(MetaCode::kNotFound, fmt::format("Uid {} not found", uid.toUnderType()));
  }

  // 保留原属性供能力位运算和最终比较使用。
  const auto &user = **fetchResult;
  // 在副本上逐项修改，令牌和主组等未指定字段随副本保留。
  auto newUser = user;

  // 空名称表示跳过改名，因此不能借此接口改为空字符串。
  if (!newName.empty()) {
    // 将名称视图复制到待写回的属性中。
    newUser.name = newName;
  }

  // 空指针表示保留附加组，指向空向量则表示清空。
  if (gids) {
    // 整体替换附加组，不改变主组号。
    newUser.groups = *gids;
  }
  // 判断可选值是否存在，显式传入 false 也会进入分支。
  if (isRootUser) {
    // 按请求授予或撤销代理其他用户的资格。
    newUser.root = *isRootUser;
  }
  // 未指定管理标志时沿用原来的管理权限。
  if (isAdmin) {
    // 写入可选值本身，允许显式撤销管理权限。
    newUser.admin = *isAdmin;
  }
  // 只有提供能力掩码时才解释操作类型。
  if (capabilities) {
    // 从修改前的属性取出当前能力位。
    auto current = user.capabilities.toUnderType();
    // 将输入能力转换为参与位运算的掩码。
    auto mask = capabilities->toUnderType();
    // 根据管理命令指定的模式决定如何合并新旧权限。
    switch (capsOperation) {
      // 替换只涉及能力位，不改变上面单独设置的 root 和 admin 标志。
      case CapsOperation::Replace:
        // 输入零掩码时撤销全部能力。
        newUser.capabilities = *capabilities;
        break;
      // 追加模式保留已有能力。
      case CapsOperation::Add:
        // 按位或只开启掩码指定的能力。
        newUser.capabilities = current | mask;
        break;
      // 移除模式只影响本次点名的能力。
      case CapsOperation::Remove:
        // 与反向掩码相交以清除对应位。
        newUser.capabilities = current & ~mask;
        break;
    }
  }
  // 比较完整属性，所有变更均无实际效果时省去写入。
  if (newUser != user) {
    // 在原用户键上写回序列化副本，写入失败由外层事务处理。
    CO_RETURN_ON_ERROR(co_await txn.set(packUid(uid), serde::serialize(newUser)));
  }
  // 即使没有触发写入也返回最终属性，供管理命令展示。
  co_return newUser;
}

// 为已有用户轮换主令牌，历史令牌的保留规则由用户属性实现。
CoTryTask<UserAttr> UserStore::setUserToken(IReadWriteTransaction &txn,
                                            Uid uid,
                                            std::string_view newToken,
                                            bool invalidateExistedToken,
                                            size_t maxTokens,
                                            Duration tokenLifetimeExtendLength) {
  // 在写事务中读取主令牌和已有的限时令牌。
  auto fetchResult = co_await getUser(txn, uid);
  // 读取错误直接结束本次尝试，不进行轮换。
  CO_RETURN_ON_ERROR(fetchResult);
  // 缺失用户没有可供轮换的主令牌。
  if (!fetchResult->has_value()) {
    // 将空查询结果转换为管理命令可识别的未找到错误。
    co_return makeError(MetaCode::kNotFound, fmt::format("Uid {} not found", uid.toUnderType()));
  }

  // 保留轮换前的用户记录作为比较基准。
  const auto &user = **fetchResult;
  // 在副本上整理历史列表，失败时不会写入中间状态。
  auto newUser = user;

  // 复制传入的视图，为显式指定和自动生成提供同一份字符串存储。
  String newTokenStr(newToken);
  // 指定令牌时先验证其是否可持久化。
  if (!newTokenStr.empty()) {
    // 拒绝格式错误、只读或所属用户不匹配的令牌。
    CO_RETURN_ON_ERROR(ensureTokenMatchUid(newTokenStr, uid));
  } else {
    // 空输入表示为目标用户重新生成读写令牌。
    newTokenStr = encodeUserToken(uid);
  }
  // 换成不同令牌时，失效标志为真会原样保留历史列表，跳过旧主令牌延期和数量检查。
  // 需要延期时先剔除过期项和与新令牌相同的历史项，再以当前 UTC 加宽限期（微秒）作为旧主令牌的截止时间。
  // 延期后连同新主令牌在内的总数达到或超过上限即返回 kTooManyTokens，丢弃副本，不写事务。
  CO_RETURN_ON_ERROR(
      newUser.addNewToken(newTokenStr, UtcClock::now(), invalidateExistedToken, maxTokens, tokenLifetimeExtendLength));
  // 重复设置当前主令牌会保持属性不变，无需重新写入。
  if (newUser != user) {
    // 用一次事务写入同时保存新主令牌和历史列表。
    CO_RETURN_ON_ERROR(co_await txn.set(packUid(uid), serde::serialize(newUser)));
  }
  // 把轮换结果交给外层提交，缓存中的旧属性不会在这里同步更新。
  co_return newUser;
}

// 按用户前缀列举记录，管理命令也据此判断是否正在创建首个用户。
CoTryTask<std::vector<UserAttr>> UserStore::listUsers(IReadOnlyTransaction &txn) {
  // 默认在传入事务内用快照范围读分批取全用户键，不限制总条数。
  auto listRes = co_await kv::TransactionHelper::listByPrefix(txn, kv::toStr(kv::KeyPrefix::User), {});
  // 任一批读取失败都不能把已读部分当作完整用户列表。
  CO_RETURN_ON_ERROR(listRes);

  // 单独收集已解码属性，空扫描对应空向量。
  std::vector<UserAttr> res;
  // 按范围读取的顺序逐条还原用户，遇到坏记录即终止。
  for (const auto &kv : *listRes) {
    // 接收键首的用户前缀，使后续读取对齐用户号。
    kv::KeyPrefix keyPrefix;
    // 按写键时的底层整数宽度接收用户号。
    Uid::UnderlyingType uid;
    // 前缀范围已由扫描限定，这里按字段宽度解包，键过短或有多余字节都会终止列举。
    CO_RETURN_ON_ERROR(Deserializer::deserRawArgs(kv.key, keyPrefix, uid));

    // 每轮使用新的属性对象，避免混入上一条记录的字段。
    UserAttr attr;
    // 解码失败直接返回错误，不跳过损坏用户。
    CO_RETURN_ON_ERROR(serde::deserialize(attr, kv.value));
    // 与点查保持一致，使用键中用户号补齐旧记录。
    attr.uid = Uid(uid);
    // 将完整属性移入列表，保留扫描顺序。
    res.push_back(std::move(attr));
  }
  // 所有键值均解码成功后才向调用方交付列表。
  co_return res;
}

}  // namespace hf3fs::core
