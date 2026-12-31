#pragma once

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <folly/Likely.h>
#include <folly/logging/xlog.h>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "common/kv/ITransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Path.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Schema.h"

namespace hf3fs::meta::server {
// 快照读和普通读共用只读接口，是否登记读冲突由具体读方法决定。
using hf3fs::kv::IReadOnlyTransaction;
// 写入、清除和显式补读冲突都需要调用方的读写事务。
using hf3fs::kv::IReadWriteTransaction;

// 在协议层的 inode 数据上提供服务端键值存取和目录回溯能力。
class Inode : public meta::Inode {
 public:
  // 复用协议对象的编号和属性布局，避免另存一份持久化状态。
  using Base = meta::Inode;
  // 保留按编号构造对象的入口，调用方可只凭编号登记冲突。
  using Base::Base;

  // 接收已有的协议对象，连同文件布局或目录名一起移入服务端对象。
  Inode(Base base)
      : Base(std::move(base)) {}
  // 四类新节点的初始链接数均为一，访问、状态变更和修改时间均取创建时间。
  Inode(InodeId id, Acl acl, UtcTime time, decltype(InodeData::type) type)
      : Base{id, InodeData{std::move(type), acl, 1, time, time, time}} {}

  // 创建普通文件的内存表示，目录项和文件属性由创建事务分别写入。
  static Inode newFile(InodeId id, Acl acl, Layout layout, UtcTime time) {
    // 文件接管布局，后续客户端按该布局把字节偏移映射到数据块。
    return Inode(id, acl, time, File(std::move(layout)));
  }

  // 新目录同时保存父编号和本级名称，方便从目录反查路径。
  static Inode newDirectory(InodeId id, InodeId parent, std::string name, Acl acl, Layout layout, UtcTime time) {
    // 将目录布局与名称移入目录分支，子项创建时可据此选择布局。
    return Inode(id, acl, time, Directory{parent, std::move(layout), std::move(name)});
  }

  // 创建符号链接时保存目标路径本身，留待路径解析时跟随。
  static Inode newSymlink(InodeId id, Path target, Uid uid, Gid gid, UtcTime time) {
    // 链接自身的权限位固定为全开放，目标文件的访问权限另行检查。
    static constexpr Permission perm{0777};  // permission of symlink is never used, and won't changed
    // 用创建者的用户和组构造链接属性，目标路径随节点持有。
    return Inode(id, Acl(uid, gid, perm), time, Symlink{std::move(target)});
  }

  // 为命名管道或本地套接字保留创建请求指定的种类和访问属性。
  static Inode newSpecial(InodeId id, Special::Kind kind, Acl acl, UtcTime time) {
    // 特殊节点只在类型分支保存种类，无需普通文件的数据布局。
    return Inode(id, acl, time, Special{kind});
  }

  /** key format: kInodePrefx + InodeId.key */
  // 仅凭编号构造可供点读和冲突登记共用的完整键。
  static std::string packKey(InodeId id);
  // 用当前编号生成写入或删除所需的同一个键。
  std::string packKey() const;
  // 从存储键恢复当前对象的编号，二进制解析失败按数据损坏上报。
  Result<Void> unpackKey(std::string_view key);

  // 从已有键值对还原节点，供元数据缓存解码，命中校验由缓存层另行完成。
  static Result<Inode> newUnpacked(std::string_view key, std::string_view value);

  // The difference of `snapshotLoad` and `load` is the former won't add key of inode into read conflict set.
  // 快照查询允许键缺失，若稍后依赖该状态写回须先补读冲突。
  static CoTryTask<std::optional<Inode>> snapshotLoad(IReadOnlyTransaction &txn, InodeId id);
  // 普通查询把该键纳入事务读冲突检查，成功但无值表示节点不存在。
  static CoTryTask<std::optional<Inode>> load(IReadOnlyTransaction &txn, InodeId id);

  // 将此前快照读到的节点纳入提交检查，无需重读属性。
  CoTryTask<void> addIntoReadConflict(IReadWriteTransaction &txn) {
#ifndef NDEBUG
    // 调试标记先行清除，调用方仍须检查下方登记结果才能继续写入。
    snapshotLoaded_ = false;
#endif
    // 只保护本节点键，涉及名称映射时还要单独保护目录项。
    co_return co_await txn.addReadConflict(packKey());
  }

  // 校验节点约束并向跟踪元数据变更的事务写入属性，提交由上层负责。
  CoTryTask<void> store(IReadWriteTransaction &txn) const;
  /** Remove this inode */
  // 只清除节点键，树根和不可变节点禁止经此入口删除。
  CoTryTask<void> remove(IReadWriteTransaction &txn) const;

  // 按目录反查父目录项并核对编号，名称缺失时允许扫描父目录。
  CoTryTask<DirEntry> snapshotLoadDirEntry(IReadOnlyTransaction &txn) const;

  // Conflict-read from parent through the first unlinked directory or self-parented root,
  // including that boundary. Callers must inspect it before treating the chain as a live path.
  // 从指定父目录向上追加祖先，调用方须检查末项是否已脱链或属于回收树。
  static CoTryTask<Void> loadAncestors(IReadWriteTransaction &txn, std::vector<Inode> &ancestors, InodeId parent);

 private:
  // 以模板参数统一两种读取的解码和错误路径，仅切换读冲突行为。
  template <const bool SNAPSHOT>
  static CoTryTask<std::optional<Inode>> loadImpl(IReadOnlyTransaction &txn, InodeId id);

#ifndef NDEBUG
  // 调试构建用此标记拦截未经冲突登记的快照写回，标记不随属性持久化。
  mutable bool snapshotLoaded_ = false;
#endif
};

// 编译期检查服务端扩展后仍能按协议对象输出 JSON。
static_assert(serde::SerializableToJson<Inode>);
}  // namespace hf3fs::meta::server
