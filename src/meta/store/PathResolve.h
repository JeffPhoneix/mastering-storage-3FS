#pragma once

#include <folly/Overload.h>
#include <folly/Utility.h>
#include <gtest/gtest_prod.h>
#include <optional>
#include <utility>
#include <variant>

#include "common/kv/ITransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/Path.h"
#include "fbs/meta/Common.h"
#include "meta/components/AclCache.h"
#include "meta/store/DirEntry.h"
#include "meta/store/Inode.h"
#include "meta/store/Utils.h"

namespace hf3fs::meta::server {

/**
 * Path Resolution.
 *
 * Note: PathResolveOp always use snapshotLoad, so it won't add any key into read conflict set.
 * User should add keys into read conflict set manually if needed.
 */
// 一次解析及其嵌套链接共用事务和计数，写操作需自行登记依赖的冲突键。
class PathResolveOp : folly::NonCopyableNonMovable {
 public:
  // 将最后一次查找的父目录信息与可缺失的目标分开返回。
  struct ResolveResult {
    // for parent, we may already got it's Inode, or just dirEntry points to it, or just cached acl
    // 按已有信息保存编号和缓存权限、完整节点或指向父目录的目录项，避免为取权限重复读库。
    std::variant<std::pair<InodeId, Acl>, Inode, DirEntry> parent;
    // 空值表示本次查名未命中，若跟随了末尾链接，父目录对应链接目标所在的位置。
    std::optional<DirEntry> dirEntry;

    // 接管两份结果，使调用者无需持有遍历过程中临时构造的对象。
    ResolveResult(std::variant<std::pair<InodeId, Acl>, Inode, DirEntry> parent, std::optional<DirEntry> dirEntry)
        : parent(std::move(parent)),
          dirEntry(std::move(dirEntry)) {}

    // 返回查找所在目录的编号，即使末项不存在也能据此构造新键。
    InodeId getParentId() const { return getInodeId(parent); }
    // 从现有表示取目录权限副本，不额外读取节点。
    Acl getParentAcl() const { return getDirectoryAcl(parent); }
    // 需要检查链接数、目录锁或布局时才补齐父节点。
    CoTryTask<Inode> getParentInode(kv::IReadOnlyTransaction &txn) const {
      // 已有完整节点时直接返回副本，保留解析结果供后续使用。
      if (std::holds_alternative<Inode>(parent)) {
        co_return std::get<Inode>(parent);
      // 目录项能提供预期类型，补读时可一起检查指向关系。
      } else if (std::holds_alternative<DirEntry>(parent)) {
        // 快照读取目标并区分真实目录项悬空与虚拟项缺失。
        co_return co_await std::get<DirEntry>(parent).snapshotLoadInode(txn);
      } else {
        // 缓存只带编号和权限，不能从中推断节点是否仍存在。
        auto parentId = std::get<std::pair<InodeId, Acl>>(parent).first;
        // 按编号补读并将空结果转成未找到错误。
        co_return (co_await Inode::snapshotLoad(txn, parentId)).then(checkMetaFound<Inode>);
      }
    }
  };

  // 递归建目录需要同时知道已解析的父目录和待创建的后缀。
  struct ResolveRangeResult : ResolveResult {
    // 从首个未命中分量开始保存剩余路径，全部命中时为空。
    Path missing;
    // 移入已有解析结果并复制后缀，使返回值不依赖原路径的迭代器。
    ResolveRangeResult(ResolveResult result, Path missing)
        : ResolveResult(std::move(result)),
          missing(missing) {}
  };

  // 仅此重载固定为累计四次、嵌套八层、缓存五秒，生产操作由 Operation::resolve 另传配置。
  PathResolveOp(IReadOnlyTransaction &txn, AclCache &aclCache, const UserInfo &userInfo, Path *trace = nullptr)
      : PathResolveOp(txn, aclCache, userInfo, trace, 4, 8, 5_s) {}
  // 操作层传入服务配置并借出事务、权限缓存、用户及可选的轨迹输出。
  PathResolveOp(IReadOnlyTransaction &txn,
                AclCache &aclCache,
                const UserInfo &userInfo,
                Path *trace,
                size_t maxSymlinkCount,
                size_t maxSymlinkDepth,
                Duration aclCacheTime)
      : txn_(txn),
        user_(userInfo),
        aclCache_(aclCache),
        trace_(trace),
        // 每个解析器从零开始累计链接展开和分量访问，嵌套调用沿用同一组状态。
        depth_(0),
        symlinkCnt_(0),
        maxSymlinkCount_(maxSymlinkCount),
        maxSymlinkDepth_(maxSymlinkDepth),
        aclCacheTime_(aclCacheTime),
        pathComponents_(0) {}
  // 结束时按本次累计的非点分量数记录统计，包括提前失败的解析。
  ~PathResolveOp();

  // checkRefCnt 检查目标链接数，checkParentRefCnt 仅在按路径查找时检查末项的非根父目录。
  CoTryTask<Inode> inode(const PathAt &path, AtFlags flags, bool checkRefCnt, bool checkParentRefCnt = false);
  // 要求给出路径且最终命中目录项，末尾链接由请求标志决定是否展开。
  CoTryTask<DirEntry> dirEntry(const PathAt &path, AtFlags flags);

  // 允许仅末项不存在，方便创建方检查父目录后写入新名称。
  CoTryTask<ResolveResult> path(const PathAt &path, AtFlags flags);
  // 按目录编号反查其在父目录中的名字，供无路径的删除请求使用。
  CoTryTask<ResolveResult> byDirectoryInodeId(InodeId inodeId);
  // 首次缺名时返回所在目录及从该名称开始的后缀，全部命中时保留末项本身。
  CoTryTask<ResolveRangeResult> pathRange(const PathAt &path);

  // 从链接所在目录展开目标，连续链接共享本次解析的总次数限制。
  CoTryTask<ResolveResult> symlink(DirEntry entry);

 private:
  template <typename>
  FRIEND_TEST(TestResolve, ResolveComponent);

  // 在路径解析基础上按需跟随最后一个链接，并把空末项转为错误。
  CoTryTask<DirEntry> dirEntry(InodeId parent, const Path &path, bool followLastSymlink);

  // 解析中间链接并保留末项本身，供链接展开循环判断是否继续。
  CoTryTask<ResolveResult> path(InodeId parent, const Path &path);
  // 仅在明确要求跟随时将末项链接替换为目标的解析结果。
  CoTryTask<ResolveResult> path(InodeId parent, const Path &path, bool followLastSymlink);
  // 检查当前目录搜索权后解析一个名称，父目录既可传编号也可传上一轮目录项。
  CoTryTask<ResolveResult> pathComponent(const std::variant<InodeId, DirEntry> &parent, const Path &name);
  // 按引用推进起点，停在首个缺失分量或区间末端。
  CoTryTask<ResolveResult> pathRange(InodeId parent, Path::const_iterator &begin, const Path::const_iterator &end);

  // 借用外层操作的事务，嵌套展开和补读沿用同一事务视图。
  IReadOnlyTransaction &txn_;
  // 借用请求身份用于逐级鉴权和析构时按用户统计。
  const UserInfo &user_;
  // 共享的分片缓存只保存目录权限，跨协程等待时不持有分片锁。
  AclCache &aclCache_;
  // GetRealPathOp 借出轨迹缓冲区，解析成功且未要求绝对路径时才将轨迹化简后返回。
  Path *trace_;

  // 记录链接解析的嵌套层数，同层连续跳转不另占一层。
  size_t depth_;
  // 累计所有层尝试跟随的链接次数，退出内层时不回退。
  size_t symlinkCnt_;

  // 限制整次解析的链接跳转，循环引用也会消耗该额度。
  size_t maxSymlinkCount_;
  // 限制链接目标的中间分量再次触发链接展开的层数。
  size_t maxSymlinkDepth_;
  // AclCache 每次查询在此时长的八成至全长间随机取有效期，零值禁用查询和回填。
  Duration aclCacheTime_;

  // 统计进入单分量解析的非点名称次数，包含双点和链接目标中的名称。
  size_t pathComponents_;
};

}  // namespace hf3fs::meta::server
