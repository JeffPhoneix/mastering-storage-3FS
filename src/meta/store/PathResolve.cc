#include "meta/store/PathResolve.h"

#include <cstddef>
#include <fcntl.h>
#include <folly/Overload.h>
#include <folly/ScopeGuard.h>
#include <folly/functional/Partial.h>
#include <folly/logging/xlog.h>
#include <functional>
#include <iterator>
#include <map>
#include <numeric>
#include <variant>

#include "common/monitor/Recorder.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/FaultInjection.h"
#include "common/utils/Result.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Schema.h"
#include "meta/components/AclCache.h"
#include "meta/store/DirEntry.h"
#include "meta/store/Inode.h"
#include "meta/store/Utils.h"

namespace hf3fs::meta::server {

namespace {
// 统计一次解析器生命周期内访问的分量数。
monitor::DistributionRecorder pathComponentsDist("meta_server.path_components");
// 按请求用户拆分同一分量数样本。
monitor::DistributionRecorder pathComponentsDistUser("meta_server.path_components_by_user");
// 记录缓存权限拒绝搜索后触发的回源次数。
monitor::CountRecorder aclCacheDenyReload("meta_server.aclcache_deny_reload");
// 仅统计回源后改为允许搜索的拒绝记录。
monitor::CountRecorder aclCacheDenyStale("meta_server.aclcache_deny_stale");
}  // namespace

// 单次查找同时携带父目录和可选的末项。
using ResolveResult = PathResolveOp::ResolveResult;
// 区间查找还保留从首次缺失处开始的路径。
using ResolveRangeResult = PathResolveOp::ResolveRangeResult;

// 选择父目录权限来源并验证目录类型，搜索权限留给单分量解析检查。
static CoTryTask<std::variant<std::pair<InodeId, Acl>, Inode, DirEntry>> loadParentAcl(
    IReadOnlyTransaction &txn,
    AclCache &cache,
    const UserInfo &user,
    const std::variant<InodeId, DirEntry> &parent,
    Duration cacheTime,
    bool bypassCache = false) {
  // 上一轮传入目录项时取其目标编号作为本轮父目录键。
  auto parentId = getInodeId(parent);
  // 保留权限来源，后续仅对缓存中的拒绝结果重新读库。
  std::variant<std::pair<InodeId, Acl>, Inode, DirEntry> parentInfo;
  // 已拿到目录项时可直接使用其中的权限，无需查询缓存。
  if (std::holds_alternative<DirEntry>(parent)) {
    // we already have Acl in DirEntry
    // 保存目录项副本，以便后续按需校验并加载对应节点。
    parentInfo = std::get<DirEntry>(parent);
    // 仅在缓存启用且确为目录时读取目录专有的权限字段。
    if (cacheTime.count() != 0 && std::get<DirEntry>(parent).isDirectory()) {
      // 按目录项的目标编号回填其自带权限，分片锁只保护本次替换，不核对事务版本。
      cache.set(parentId, getDirectoryAcl(parentInfo));
    }
  } else {
    // 仅有根编号时使用内建根权限，省去普通节点查询。
    if (parentId == InodeId::root()) {
      // 构造指回自身的根目录项，使后续类型判断与普通目录一致。
      parentInfo = DirEntry::root();
    } else {
      // 强制回源时跳过缓存，否则在分片锁内复制记录并在锁外判断时效。
      auto cached = bypassCache ? std::nullopt : cache.get(parentId, cacheTime);
      // 命中时只掌握目录权限，保留这一来源供拒绝后复查。
      if (cached.has_value()) {
        // 连同编号保存权限副本，后续补读无需再次访问缓存。
        parentInfo = std::pair<InodeId, Acl>{parentId, *cached};
      } else {
        // 未命中或绕过缓存时从事务快照读节点，缺失按未找到处理。
        auto loadResult = (co_await Inode::snapshotLoad(txn, parentId)).then(checkMetaFound<Inode>);
        // 读取失败时不回填缓存，也不继续使用默认构造的权限。
        CO_RETURN_ON_ERROR(loadResult);
        // 禁用缓存或读到非目录时不能把该节点记为可搜索的目录。
        if (cacheTime.count() != 0 && loadResult->isDirectory()) {
          // 将快照中的目录权限回填，供后续按编号查找使用。
          cache.set(parentId, loadResult->acl);
        }
        // 保留完整节点，解析双点或调用者索取父节点时可复用。
        parentInfo = std::move(*loadResult);
      }
    }
  }

  // 缓存中的编号和权限只代表目录，其他来源则要按节点或目录项的实际类型判断。
  if (getInodeType(parentInfo) != InodeType::Directory) {
    // 拒绝把文件或链接编号直接当作起始目录。
    co_return makeError(MetaCode::kNotDirectory);
  }
  // 返回带来源的父目录信息，此处尚未检查用户搜索权。
  co_return parentInfo;
}

// 解析器退出时统一汇总各层访问量，无需在每条返回路径分别上报。
PathResolveOp::~PathResolveOp() {
  // 直接按编号取节点等未访问分量的操作不计入分布。
  if (pathComponents_) {
    // 每个有访问记录的解析器贡献一个总量样本。
    pathComponentsDist.addSample(pathComponents_);
    // 用仍由外层请求持有的用户编号标记同一份样本。
    pathComponentsDistUser.addSample(pathComponents_,
                                     {{monitor::TagKey::kUid, folly::to<std::string>(user_.uid.toUnderType())}});
  }
}

// 将编号或路径解析到完整节点，并按调用方要求检查链接数。
CoTryTask<Inode> PathResolveOp::inode(const PathAt &path, AtFlags flags, bool checkRefCnt, bool checkParentRefCnt) {
  // 先放入内部错误占位，两个读取分支都会替换它或提前返回。
  Result<Inode> inode = makeError(MetaCode::kFoundBug);
  // 省略路径时直接查编号，显式传空串则还须设置 AT_EMPTY_PATH 才走此分支。
  if (!path.path.has_value() || (path.path->empty() && flags.contains(AT_EMPTY_PATH))) {
    // 编号查询没有目录项可供比对，快照中缺失即返回未找到。
    inode = (co_await Inode::snapshotLoad(txn_, path.parent)).then(checkMetaFound<Inode>);
  } else {
    // 路径查询先取得必定存在的末项，跟随策略来自请求标志。
    auto entry = co_await this->dirEntry(path, flags);
    // 中间路径、权限或末项查找失败时不再读取目标。
    CO_RETURN_ON_ERROR(entry);
    // 要求跟随时，成功结果不应仍是符号链接。
    assert(!flags.followLastSymlink() || !entry->isSymlink());
    // HardLinkOp 对源路径额外检查最终目录项的直接父目录，按编号取源或父目录为根时跳过。
    if (checkParentRefCnt && entry->parent != InodeId::root()) {
      // reject entries that are only reachable through a removed directory (e.g. a directory
      // pending GC that a client still addresses by cached inode id)
      // 目录项可能仍在待回收的目录下，需读取其父节点确认链接数。
      auto parent = (co_await Inode::snapshotLoad(txn_, entry->parent)).then(checkMetaFound<Inode>);
      // 父节点缺失或读失败时不能凭残留目录项继续。
      CO_RETURN_ON_ERROR(parent);
      // 父目录已摘除时，即便子项还在也按路径不可达处理。
      if (parent->nlink == 0) {
        // 向调用者报告未找到并指出被摘除的父目录。
        co_return makeError(MetaCode::kNotFound,
                            fmt::format("path {}, parent directory {} is removed", path, entry->parent));
      }
    }
    // 按最终目录项读取目标，核对节点存在性和类型。
    inode = co_await entry->snapshotLoadInode(txn_);
    // XLOGF_IF(DFATAL, (inode.hasValue() && inode->nlink == 0), "entry {} -> inode {}, nlink == 0", *entry, *inode);
  }

  // 只对成功读出的目标按需检查链接数，保留原有读取错误。
  if (!inode.hasError() && checkRefCnt && inode->nlink == 0) {
    // 零链接节点即便尚未回收也不能作为要求存活的目标返回。
    co_return makeError(MetaCode::kNotFound,
                        fmt::format("path {}, inode {} is removed", path, inode->id.toHexString()));
  }
  // 返回已核对的节点或此前的读取错误。
  co_return inode;
}

// 将带标志的请求转换为要求末项存在的名称查找。
CoTryTask<DirEntry> PathResolveOp::dirEntry(const PathAt &path, AtFlags flags) {
  // 单个编号不足以确定文件的哪一个硬链接名称。
  if (!path.path.has_value()) {
    // 缺少路径字段是参数错误，与给出路径但查无此项分开。
    co_return makeError(StatusCode::kInvalidArg, "path not set");
  } else {
    // 仅设置跟随且未设置禁止跟随时才展开末尾链接。
    co_return co_await dirEntry(path.parent, *path.path, flags.followLastSymlink());
  }
}

// 将允许末项缺失的解析结果收紧为一个实际命中的目录项。
CoTryTask<DirEntry> PathResolveOp::dirEntry(InodeId parent, const Path &path, bool followLastSymlink) {
  // 先保留最后一个链接本身，以便根据调用策略决定是否展开。
  auto resolveResult = co_await this->path(parent, path);
  // 父路径解析失败时不能按末项未命中处理。
  CO_RETURN_ON_ERROR(resolveResult);

  // 只有已命中链接且允许跟随时才解析其目标。
  if (auto &entry = resolveResult->dirEntry; entry.has_value() && entry->isSymlink() && followLastSymlink) {
    XLOGF(DBG, "Resolve dir entry get symlink, follow it.");
    // 用目标所在目录及目标项替换原链接的查找结果。
    resolveResult = co_await this->symlink(*entry);
    // 链接超限或目标路径访问失败时原样返回错误。
    CO_RETURN_ON_ERROR(resolveResult);
  }

  // 原名称或最终链接目标缺失都无法提供必需的目录项。
  if (!resolveResult->dirEntry.has_value()) {
    // 将可选结果中的空值转成元数据未找到错误。
    co_return makeError(MetaCode::kNotFound);
  }

  // 把最终目录项交给调用者，父目录信息随临时结果释放。
  co_return std::move(*resolveResult->dirEntry);
}

// 为仅提供目录编号的操作恢复父目录信息和指向它的目录项。
CoTryTask<ResolveResult> PathResolveOp::byDirectoryInodeId(InodeId inodeId) {
  // 先取得目录自身记录的父编号和名称，缺失即终止反查。
  auto inode = (co_await Inode::snapshotLoad(txn_, inodeId)).then(checkMetaFound<Inode>);
  // 节点读取错误不能降级为按空名称扫描。
  CO_RETURN_ON_ERROR(inode);
  // 有名称时点查，无名称时分页按编号匹配，并验证反查结果仍指向该节点。
  auto entry = co_await inode->snapshotLoadDirEntry(txn_);
  // 非目录、目录项消失或指向改变时不返回过期映射。
  CO_RETURN_ON_ERROR(entry);
  // 反查不经过逐级搜索鉴权，RemoveOp 随后用 getParentInode 取得父节点检查写权限和目录锁。
  auto parentAcl = co_await loadParentAcl(txn_, aclCache_, user_, entry->parent, aclCacheTime_);
  // 父目录不可用时不能构造完整的删除定位结果。
  CO_RETURN_ON_ERROR(parentAcl);
  // 返回父目录信息和实际名称，供调用方定位要改动的键。
  co_return ResolveResult(*parentAcl, *entry);
}

// 将请求路径和末尾链接策略交给允许末项缺失的解析入口。
CoTryTask<ResolveResult> PathResolveOp::path(const PathAt &path, AtFlags flags) {
  // 只有编号时无法确定需要查询或创建的名称。
  if (!path.path.has_value()) {
    // 未设置路径直接报参数错误，不启动分量遍历。
    co_return makeError(StatusCode::kInvalidArg, "path not set");
  } else {
    // 禁止跟随标志优先于跟随标志，中间分量仍按目录遍历。
    co_return co_await this->path(path.parent, *path.path, flags.followLastSymlink());
  }
}

/**
 * Resolve path, return parentInode of last path component and dirEntry if presents.
 * Don't follow last symlink link.
 */
// 通过剩余分量数区分可创建的末项和缺失的中间目录。
CoTryTask<ResolveResult> PathResolveOp::path(InodeId parent, const Path &path) {
  XLOGF(DBG, "Resolve path {}/{}", parent, path);
  // 保留可推进的迭代器，路径对象仍归调用方所有。
  auto begin = path.begin();
  // 遍历会把起点推进到首个未命中名称或末尾。
  auto resolveResult = co_await this->pathRange(parent, begin, path.end());
  // 权限、类型或链接错误不能当成可创建的缺失名称。
  CO_RETURN_ON_ERROR(resolveResult);

  XLOGF(DBG,
        "Resolve path {}, {} components, {} found, {} missing",
        path,
        std::distance(path.begin(), path.end()),
        std::distance(path.begin(), begin),
        std::distance(begin, path.end()));

  // 短路避免递增尾迭代器，未到末尾时再探一步判断是否只缺最后一项。
  if (begin == path.end() || ++begin == path.end()) {
    // 全部命中或只缺末项时都保留最后一次查找的父目录。
    co_return resolveResult;
  } else {
    // some middle path components missing, return kNotFound
    // 首个缺失名称之后还有分量，普通路径操作无法直接在其下查找。
    co_return makeError(MetaCode::kNotFound);
  }
}

// 在普通路径查找完成后应用调用方的末尾链接策略。
CoTryTask<ResolveResult> PathResolveOp::path(InodeId parent, const Path &path, bool followLastSymlink) {
  // 先解析到原末项，允许其不存在。
  auto resolveResult = co_await this->path(parent, path);
  // 中间分量失败时没有可展开的末项。
  CO_RETURN_ON_ERROR(resolveResult);
  // 仅跟随已存在的末尾链接，空项留给创建方判断。
  if (auto &entry = resolveResult->dirEntry; followLastSymlink && entry.has_value() && entry->isSymlink()) {
    // 返回链接目标的父目录和可选末项，目标末名也可能缺失。
    co_return co_await symlink(*entry);
  }
  // 普通项、未命中或要求保留链接时沿用原结果。
  co_return resolveResult;
}

// 为递归创建保留首个缺失名称及其后的全部分量。
CoTryTask<ResolveRangeResult> PathResolveOp::pathRange(const PathAt &path) {
  // 请求必须携带路径才能计算未匹配后缀。
  if (!path.path.has_value()) {
    // 缺少路径字段时不把起点编号解释成待创建路径。
    co_return makeError(StatusCode::kInvalidArg, "path not set");
  } else {
    // 起点会被遍历协程更新，返回后仍指向原路径中的位置。
    auto begin = path.path->begin();
    // 固定右边界供遍历和后缀拼接共用。
    auto end = path.path->end();
    // 从请求起点逐级查找，遇到首个空目录项即停。
    auto result = co_await pathRange(path.parent, begin, end);
    // 只有正常未命中才生成后缀，读取和鉴权错误直接上送。
    CO_RETURN_ON_ERROR(result);
    // MkdirsOp 用后缀长度判断是否需要递归创建，后缀为空时检查末项的非零 UUID 能否匹配请求。
    co_return ResolveRangeResult(std::move(*result), std::accumulate(begin, end, Path(), std::divides()));
  }
}

/**
 * Walk along and resolve path components from begin to end.
 * If parent doesn't exists or path is empty, return kNotFound.
 * If parent is symlink, return kNotDirectory, if any middle path component points to a symlink, try to resolve it.
 * If parent or any middle path component is symlink that points to a non-exist path, return kNotFound.
 * If parent or any middle path component is a file, return kNotDirectory.
 * If parent or any middle path component points to a deleted directory, return kNotFound.
 * If user does not have search permission on directory, return kNoPermission.
 * If there is too much symlink during path resolution, return kTooManySymlinks.
 * If any path component is missing, begin will points to corresponding path component, and returns its parent Inode.
 * If resolution success, begin will point to end and returns last parent Inode and DirEntry.
 */
// 逐分量推进调用者的游标，保留首次缺失位置和末尾链接。
CoTryTask<ResolveResult> PathResolveOp::pathRange(InodeId parentId,
                                                  Path::const_iterator &begin,
                                                  const Path::const_iterator &end) {
  // 无论正常结束还是提前报错，都在退出时观察尚未消费的区间。
  SCOPE_EXIT {
    // 按最终游标计算剩余长度，故障退出时也可能还有未访问分量。
    auto dis = std::distance(begin, end);
    XLOGF_IF(DBG,
             dis,
             "PathResolveOp::pathRange {} components missing, {}!",
             dis,
             std::accumulate(begin, end, Path(), std::divides()));
  };
  // 首轮只持有起点编号，后续轮次可复用已命中目录项的权限。
  std::variant<InodeId, DirEntry> parent(parentId);
  // 空区间没有末项可返回，直接按编号查询由另一入口处理。
  if (begin == end) {
    // 已给出空路径但未走空路径特例时返回未找到。
    co_return makeError(MetaCode::kNotFound);
  }
  // 绝对路径的根分量覆盖请求起点，也适用于绝对链接目标。
  if (*begin == "/") {
    // lookup from root;
    // 丢弃相对起点，从文件系统根继续解析。
    parent = InodeId::root();
    // 消费根标记后若已到末尾，整条路径就只指向根。
    if (++begin == end) {
      // 仅在调用者提供轨迹缓冲区时写入根路径。
      if (trace_) {
        // 重置之前的相对轨迹，避免链接展开残留旧前缀。
        *trace_ = "/";
      }
      // special case: path range only contains "/", just load root inode and make a fake directory entry
      // 根没有普通父项，以两个合成根项分别表示父目录和目标。
      co_return ResolveResult(DirEntry::root(), DirEntry::root());
    }
  }

  // 用去掉根标记后的剩余分量数设置故障注入因子。
  FAULT_INJECTION_SET_FACTOR(std::distance(begin, end));
  // 每轮处理当前名称，命中后推进，缺失时保留游标供调用者续建。
  while (begin != end) {
    // do not need to handle "."
    // 中间单点不改变所在目录，末尾单点则需要返回可用的目录项。
    if (begin->filename_is_dot()) {
      // 先消费单点，再判断是否还会有后续名称承担目录搜索检查。
      if (++begin == end) {
        // 末尾单点经正常鉴权后合成指回当前目录的项。
        co_return co_await pathComponent(parent, ".");
      }
      // 保留原父目录直接处理下一分量。
      continue;
    }
    // resolve current path component
    // 对当前父目录鉴权并尝试查找当前名称，此时游标尚未前移。
    auto resolveResult = co_await pathComponent(parent, *begin);
    // 权限或存储错误终止整次遍历，不返回可创建的路径后缀。
    CO_RETURN_ON_ERROR(resolveResult);
    // 正常未命中时保留当前名称作为缺失后缀的起点。
    if (!resolveResult->dirEntry.has_value()) {
      // dirEntry not found, just means this path component is missing,
      // return parentInode and let caller decide create missing path components or not
      // 交还已知父目录，由上层决定是否允许缺失多级。
      co_return resolveResult;
    }

    // 成功消费当前名称后先判断是否到末尾，以免强制跟随末尾链接。
    if (++begin == end) {
      // this is last component, return here
      // 最后一项可以是任意类型，其跟随策略由外层入口决定。
      co_return resolveResult;
    }

    // middle path component
    // 还有后续名称时必须先把中间链接展开到可遍历的目标。
    if (resolveResult->dirEntry->isSymlink()) {
      // 在同一解析器中展开，嵌套目标继续消耗共享的跳转额度。
      resolveResult = co_await this->symlink(*resolveResult->dirEntry);
      // 链接读取、目标遍历或额度检查失败时停止原路径解析。
      CO_RETURN_ON_ERROR(resolveResult);
      // 链接目标末项缺失意味着原路径缺少中间目录。
      if (!resolveResult->dirEntry.has_value()) {
        // 即使是递归建目录，也不能把链接目标缺失的部分当作原路径的待建后缀。
        co_return makeError(MetaCode::kNotFound);
      }
    }

    // 普通文件和特殊节点都无法承载剩余路径。
    if (resolveResult->dirEntry->isFile() || resolveResult->dirEntry->isSpecial()) {
      // 此时名称存在但类型不对，向调用者报告非目录。
      co_return makeError(MetaCode::kNotDirectory);
    }

    // update parent and continue.
    // 将已解析目录项移作下一轮父目录，沿用其中携带的权限。
    parent = std::move(resolveResult->dirEntry.value());
  }

  // 每条消费最后一个分量的路径都已返回，循环不应自然落出。
  __builtin_unreachable();
}

/**
 * Resolve a single path component.
 * If parent doesn't exist, return kNotFound or kInconsistent.
 * If parent exists but is deleted, return kNotFound.
 * If parent is file or symlink, return kNotDirectory.
 * If parent is directory, but user doesn't have search permission, return kNoPermission.
 * Else return parentInode and dirEntry if exists.
 */
// 先检查父目录搜索权，再区分虚拟名称与需要访问目录键的普通名称。
CoTryTask<ResolveResult> PathResolveOp::pathComponent(const std::variant<InodeId, DirEntry> &parent, const Path &name) {
  // todo: For each directory, we need load it's Inode to check permission,
  // this adds performance overhead to path resolution.
  // A simple way to mitigate this is cache Inode permission information,
  // if we can tolerate chmod doesn't make effect for several seconds.
  // 统一提取本轮查找所在目录的编号，用于轨迹和目录键。
  auto parentId = getInodeId(parent);
  // 可选轨迹记录尝试访问的分量，后续鉴权失败也已写入。
  if (trace_) {
    // 从根下查找时重新建立绝对轨迹，覆盖先前链接所在路径。
    if (parentId == InodeId::root()) {
      // todo: many for other root?
      // 清除旧前缀，以根作为当前轨迹起点。
      *trace_ = "/";
    }
    // 在权限检查前追加当前名称，便于定位失败位置。
    *trace_ /= name;
  }

  // 单点不计入访问量，双点和普通名称即便查找失败也计数。
  if (!name.filename_is_dot()) pathComponents_++;

  // 这里只核对父目录类型和搜索权限，不逐层检查链接数，缓存命中时可省去父节点读取。
  auto result = co_await loadParentAcl(txn_, aclCache_, user_, parent, aclCacheTime_);
  // 非目录或读取失败时不能继续提取目录权限。
  CO_RETURN_ON_ERROR(result);
  // 只有缓存副本拒绝搜索才回源复查，缓存允许时不会在这里重新确认。
  if (getDirectoryAcl(*result).checkPermission(user_, AccessType::EXEC).hasError() &&
      std::holds_alternative<std::pair<InodeId, Acl>>(*result)) {
    // The cached acl may be stale: setattr only invalidates the cache of the Meta server that handled it, so a
    // directory opened up through another server can still look restrictive here. Never reject EXEC on a cached
    // acl, reload the inode (which also refreshes the cache) and check again.
    // 先记下拒绝触发的回源尝试，读取失败也计入尝试数。
    aclCacheDenyReload.addSample(1);
    // 强制绕过旧缓存，在本事务视图中重新取得目录权限并按配置回填。
    result = co_await loadParentAcl(txn_, aclCache_, user_, parent, aclCacheTime_, true /* bypassCache */);
    // 回源失败时保留实际错误，不继续使用先前拒绝的副本。
    CO_RETURN_ON_ERROR(result);
    // 回源后允许搜索说明两份权限对本次请求给出了不同结论。
    if (getDirectoryAcl(*result).checkPermission(user_, AccessType::EXEC).hasValue()) {
      // 只把由拒绝转为允许的情况计入过期拒绝指标。
      aclCacheDenyStale.addSample(1);
    }
  }
  // 以最终选用的权限检查搜索权，拒绝时不探测子项是否存在。
  CO_RETURN_ON_ERROR(getDirectoryAcl(*result).checkPermission(user_, AccessType::EXEC));
  // 单点表示当前目录本身，无需在键空间中查找同名记录。
  if (name.filename_is_dot()) {
    // 用同一编号作为父目录和目标，并携带刚检查过的权限。
    DirEntry dirEntry = DirEntry::newDirectory(parentId, ".", parentId, getDirectoryAcl(*result));
    // 保留父目录原有表示和合成项，供后续按需补读。
    co_return ResolveResult(*result, dirEntry);
  // 双点需要当前目录节点中记录的上级编号。
  } else if (name.filename_is_dot_dot()) {
    // 权限查询已读取完整节点时可直接取得目录的父指针。
    if (std::holds_alternative<Inode>(*result)) {
      // 借用变体里的当前目录，返回时再移交其所有权。
      auto &parent = std::get<Inode>(*result);
      // 取目录元数据记录的上级编号作为双点目标。
      auto ppId = parent.asDirectory().parent;
      // 在移出节点前复制当前目录的权限，此处没有读取上级权限。
      auto parentAcl = parent.acl;
      // 继续解析 ../name 时按上级编号查找 name，搜索权限却取自当前目录。
      co_return ResolveResult(std::move(parent), DirEntry::newDirectory(parentId, "..", ppId, parentAcl));
    } else {
      // 缓存或目录项缺少可靠的目录父指针，按当前编号补读完整节点。
      auto loadInodeResult = (co_await Inode::snapshotLoad(txn_, getInodeId(*result))).then(checkMetaFound<Inode>);
      // 当前目录已不存在时无法继续向上遍历。
      CO_RETURN_ON_ERROR(loadInodeResult);
      // 复用补读结果，同时作为本轮的父目录信息返回。
      auto &parent = *loadInodeResult;
      // 从补读的目录记录提取上级编号，避免依赖文本路径回退。
      auto ppId = parent.asDirectory().parent;
      // 此分支也沿用当前目录的权限，若继续解析且缓存已启用，loadParentAcl 会按上级编号回填这份权限。
      auto parentAcl = parent.acl;
      // 在移动节点后通过已复制的编号和权限构造虚拟目录项。
      co_return ResolveResult(std::move(parent), DirEntry::newDirectory(parentId, "..", ppId, parentAcl));
    }
  } else {
    // 普通名称按父编号和原生名字节做快照点查，不自动登记读冲突。
    auto loadEntryResult = co_await DirEntry::snapshotLoad(txn_, parentId, name.native());
    // 读取失败和解码失败逐层返回，只有正常缺键才保留空项。
    CO_RETURN_ON_ERROR(loadEntryResult);
    // 一并移交父目录和可选目录项，避免本层替创建方决定缺键是否报错。
    co_return ResolveResult(std::move(*result), std::move(loadEntryResult.value()));
  }
}

// 链接文本保存在目标节点中，先通过目录项校验节点再取出路径。
static CoTryTask<Path> loadSymLinkTarget(IReadOnlyTransaction &txn, const DirEntry &entry) {
  // 在当前快照核对链接节点存在且类型与目录项一致。
  auto symlinkResult = co_await entry.snapshotLoadInode(txn);
  // 悬空目录记录或类型不符时不能按链接结构读取。
  CO_RETURN_ON_ERROR(symlinkResult);
  // 移出目标路径，使其在临时节点销毁后仍可供遍历使用。
  co_return std::move(symlinkResult.value().asSymlink().target);
}

// 同层循环跟随末尾链接，目标中的中间链接则递归进入新层。
CoTryTask<ResolveResult> PathResolveOp::symlink(DirEntry entry) {
  // 先计入本层再比较上限，恰好达到配置值仍可展开。
  if (++depth_ > maxSymlinkDepth_) {
    // 超深分支在安装守卫前返回，本次自增不会回退，错误沿调用链退出本次解析。
    co_return makeError(MetaCode::kTooManySymlinks);
  }
  // 通过深度检查后，无论成功或出错都在退出本层时回退一级。
  SCOPE_EXIT { depth_--; };

  // 每轮消费一个链接，直到目标缺失、变为非链接或出现错误。
  while (true) {
    // 累计次数跨层共享，循环引用即使不增加深度也会超限。
    if (++symlinkCnt_ > maxSymlinkCount_) {
      // 超过总次数时停止读取下一份链接文本。
      co_return makeError(MetaCode::kTooManySymlinks);
    }
    // 先读出当前链接指向的路径，再决定从何处继续查找。
    auto symlinkTarget = co_await loadSymLinkTarget(txn_, entry);
    // 读取失败时保留当前轨迹并向外返回节点错误。
    CO_RETURN_ON_ERROR(symlinkTarget);
    // 记录轨迹时需要用目标路径替换刚访问的链接名称。
    if (trace_) {
      // 退回链接所在目录，给相对目标保留正确的前缀。
      trace_->remove_filename();
    }
    // 相对目标从链接所在目录开始，绝对目标由区间解析重置到根。
    auto resolveResult = co_await this->path(entry.parent, *symlinkTarget);
    // 目标中间目录缺失或无法搜索时不再尝试下一跳。
    CO_RETURN_ON_ERROR(resolveResult);
    // 未命中末项或已到达非链接节点时结束当前链接链。
    if (!resolveResult->dirEntry.has_value() || !resolveResult->dirEntry->isSymlink()) {
      // 保留目标所在目录，让调用者按自身契约处理缺失末项。
      co_return resolveResult;
    }
    // 接管下一跳目录项及其父编号，在同一深度继续展开。
    entry = std::move(*resolveResult->dirEntry);
  }
}

}  // namespace hf3fs::meta::server
