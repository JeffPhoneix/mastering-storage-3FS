#include <algorithm>
#include <cassert>
#include <fcntl.h>
#include <folly/Likely.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/logging/xlog.h>
#include <linux/fs.h>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <sys/stat.h>
#include <utility>
#include <vector>

#include "common/kv/ITransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/FaultInjection.h"
#include "common/utils/Path.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "fbs/core/user/User.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Service.h"
#include "meta/components/GcManager.h"
#include "meta/store/DirEntry.h"
#include "meta/store/Inode.h"
#include "meta/store/MetaStore.h"
#include "meta/store/Operation.h"
#include "meta/store/PathResolve.h"
#include "meta/store/Utils.h"
#include "meta/store/ops/SetAttr.h"

namespace hf3fs::meta::server {

/** MetaStore::rename */
/**
 * Note: rename operation in POSIX and HDFS has different semantic when destination exists.
 * In POSIX, if destination is a file or empty directory, it will be replaced automatilally (special case:
 * set RENAME_NOREPLACE flags in renameat2).
 * In HDFS,
 * - if destination is a file, rename operation will raise FileAlreadyExistsException;
 * - if destination is a directory and source is file, source will be moved under destination (eg: mv file dir ->
 * dir/file);
 * - if both source and destination are directories, all children of source will be moved under destination recursively
 * (we have decided to not provide this semantic because it's too complicated).
 *
 * This function implements POSIX semantic.
 */
// 将移动、覆盖或交换两端名字所需的检查和写入组织在同一个元数据事务中。
class RenameOp : public Operation<RenameRsp> {
 public:
  // 上层协程保留请求，驱动可在提交冲突后用同一操作对象重新执行。
  RenameOp(MetaStore &meta, const RenameReq &req)
      : Operation<RenameRsp>(meta),
        req_(req) {}

  // 让驱动从请求取得操作名和用户编号，统计重命名的最终结果。
  OPERATION_TAGS(req_);

  // 根据从父目录向上排列的祖先链识别根目录直属的回收站。
  static bool underTrash(const std::vector<Inode> &ancestors) {
    // 链尾必须是活跃树根且至少还有一级，避免把任意深度的同名目录当成回收站。
    return ancestors.size() >= 2 && ancestors[ancestors.size() - 1].id == InodeId::root() &&
           ancestors[ancestors.size() - 2].asDirectory().name == "trash";
  }

  // 选择是否用独立的幂等记录查重，未启用时仍可在执行中核对目标目录项的请求标识。
  bool needIdempotent(Uuid &clientId, Uuid &requestId) const override {
    // 客户端或请求标识为零时不能组成有效键，交换和移入回收站还会在校验时失败。
    if (!req_.checkUuid()) return false;
    // Exchange leaves both names present, so a retry could swap them again
    // after another rename overwrites the directory-entry UUIDs.
    // 交换和移入回收站强制查重，即使后续改名覆盖了目录项标识，也可凭尚存的记录识别重发。
    if (req_.flags != RENAME_EXCHANGE && !req_.moveToTrash && !config().idempotent_rename()) return false;
    // 客户端 UUID 确定幂等记录所属的调用方。
    clientId = req_.client.uuid;
    // 请求 UUID 区分同一客户端发起的不同重命名。
    requestId = req_.uuid;
    // 成功应答与改名一起提交，遇到预期或不可重试的错误时，驱动重置事务并再次查重，未命中才单独保存错误。
    return true;
  }

  // 检查目录移动是否成环或进入已删除的树，目标在回收站内时还要还原源路径。
  CoTryTask<Void> checkLoop(IReadWriteTransaction &txn,
                            const PathResolveOp::ResolveResult &srcResult,
                            const PathResolveOp::ResolveResult &dstResult,
                            std::optional<Path> &origPath) {
    // 从新父目录开始保存祖先节点，目标末项尚不存在也能检查。
    auto dstAncestors = std::vector<Inode>();
    // 普通读沿父指针走到自指根或零链接节点，把沿途祖先纳入读冲突集，防止并发改名绕过判环。
    CO_RETURN_ON_ERROR(co_await Inode::loadAncestors(txn, dstAncestors, dstResult.getParentId()));
    // 成功加载至少包含起始父节点，后续据此判断树根。
    assert(!dstAncestors.empty());

    // 从近到远检查每个目标祖先，直到确认活跃根或发现非法落点。
    for (auto &ancestor : dstAncestors) {
      // src is not dst's ancestor
      // 新父目录等于源目录或位于源目录内部时，改写父指针会形成环。
      if (ancestor.id == srcResult.dirEntry->id) {
        // try to move directory into it's descendent
        co_return makeError(StatusCode::kInvalidArg, "try to move directory into it's descendent");
      }

      // move into a deleted directory
      // 零链接目录仍可能保留历史父指针，不能再往这条已摘除的路径中移动。
      if (ancestor.nlink == 0) {
        co_return makeError(MetaCode::kNotFound);
      }

      // check root
      // 自指的父编号标记树根，还需辨别所属命名空间。
      if (ancestor.id == ancestor.asDirectory().parent) {
        // 只有到达活跃树根才能正常结束祖先检查。
        if (ancestor.id == InodeId::root()) {
          break;
        // 回收树中的目录虽然仍有元数据，也不允许接收新对象。
        } else if (ancestor.id == InodeId::gcRoot()) {
          XLOGF(ERR, "RenameOp: {} move directory into a removed directory", req_);
          co_return makeError(MetaCode::kNoPermission);
        // 其他自指节点不属于可写的活跃命名空间，同样拒绝移动。
        } else {
          co_return makeError(MetaCode::kNoPermission, "rename destination is outside the live namespace");
        }
      }
    }

    // 只有目标父链经过根下的 trash 时才应用回收站策略。
    if (underTrash(dstAncestors)) {
      // 调用方应只对目录执行此检查，因为后续权限检查依赖目录项中的权限副本。
      XLOGF_IF(FATAL, !srcResult.dirEntry->isDirectory(), "{} not directory", *srcResult.dirEntry);
      // 源父链既用于区分站内改名，也用来恢复移动前的位置。
      auto srcAncestors = std::vector<Inode>();
      // 同一事务读取源祖先，避免用并发改名之前的祖先信息拼接原路径。
      CO_RETURN_ON_ERROR(co_await Inode::loadAncestors(txn, srcAncestors, srcResult.getParentId()));

      // 目标在 /trash 下且请求显式指定移入时，即便源也在站内，仍按递归删除检查目录权限。
      if (req_.moveToTrash) {
        // 从源目录项取出随目录保存的访问控制信息。
        auto acl = srcResult.dirEntry->dirAcl;
        // 目录缺少权限副本违反目录项约束，不能跳过授权继续移动。
        if (!acl) {
          XLOGF(DFATAL, "DirEntry {} is directory, but don't have acl", *srcResult.dirEntry);
          // 将元数据约束异常作为内部错误返回。
          co_return makeError(MetaCode::kFoundBug);
        }
        // try to move a directory into trash directory, should be owner and have rwx permission
        // 要求目录可读写执行且未设不可变标志，配置或粘滞位还可要求所有权。
        CO_RETURN_ON_ERROR(acl->checkRecursiveRmPerm(req_.user, config().recursive_remove_check_owner()));

        // 读取对子目录进行权限抽查的列举批次预算。
        auto recursiveCheck = config().recursive_remove_perm_check();
        // 预算为零时只执行上面的源目录权限检查。
        if (recursiveCheck) {
          // 每页请求 128 项，子目录按快照中的权限检查，不继承源目录的强制所有者配置，但仍检查粘滞位。
          auto res =
              co_await DirEntryList::recursiveCheckRmPerm(txn, srcResult.dirEntry->id, req_.user, recursiveCheck, 128);
          // 任一已检查的子目录拒绝访问或列举失败，整次移动都要中止。
          CO_RETURN_ON_ERROR(res);
        }
      // 未显式要求移入时仅允许回收站内部改名，防止从外部绕过递归权限检查。
      } else if (!underTrash(srcAncestors)) {
        co_return makeError(MetaCode::kNoPermission, "try to move into trash directory without moveToTrash");
      }

      // 先以源名字作为路径末项，保留移动前的名称。
      origPath = Path(srcResult.dirEntry->name);
      // 源祖先按从父目录到根的顺序逐级参与拼接。
      for (auto &ancestor : srcAncestors) {
        // 将当前祖先名放在已有路径前面，使路径仍按从根到叶的方向排列。
        origPath = ancestor.asDirectory().name / *origPath;
      }
    }

    // moveToTrash 本身不验证目标位置，目标父链未经过 /trash 时跳过递归权限检查和原路径拼接。
    co_return Void{};
  }

  // 在本轮事务内按需加载一端的节点快照，让类型判断、授权和覆盖复用同一副本。
  CoTryTask<Void> snapshotLoadInode(IReadWriteTransaction &txn, const DirEntry &entry, std::optional<Inode> &inode) {
    // 调用方已为这个目录项加载过节点时跳过重复读取。
    if (!inode.has_value()) {
      // 按目录项编号读取快照，同时核验节点存在且类型匹配。
      auto result = co_await entry.snapshotLoadInode(txn);
      // 读取失败时保持输出为空，不能用缺失的节点继续检查。
      CO_RETURN_ON_ERROR(result);
      // 将节点移交给调用方的可选值，使其生命周期跨过后续协程等待。
      inode = std::move(*result);
    }
    co_return Void{};
  }

  // Returns the parent inode, which the rename then updates.
  // 对移动的每一端检查父目录和现有对象，成功时交回可更新时间的父节点副本。
  CoTryTask<Inode> checkPermission(IReadWriteTransaction &txn,
                                   PathResolveOp::ResolveResult &resolve,
                                   std::optional<Inode> &inode) {
    // 解析结果若只含目录项或编号，就补读父节点以取得锁和链接状态。
    auto parent = co_await resolve.getParentInode(txn);
    // 无法取得父节点时不能判断该端是否允许变更名字。
    CO_RETURN_ON_ERROR(parent);
    // 源端要移除名字，目标端要写入名字，两端都要求父目录写权限。
    CO_RETURN_ON_ERROR(parent->acl.checkPermission(req_.user, AccessType::WRITE));
    // 比较目录锁持有者与请求客户端的 UUID，其他客户端持锁时拒绝操作。
    CO_RETURN_ON_ERROR(parent->asDirectory().checkLock(req_.client));
    // 父目录已被摘除时按路径不存在返回，避免继续使用尚未回收的节点。
    if (!parent->nlink) {
      // can't rename from or into a removed directory
      co_return makeError(MetaCode::kNotFound);
    }
    // Blob 目录的子项由存储端管理，不能用元数据目录项从中移出或向其移入。
    if (parent->asDirectory().isBlobDir()) {
      // blobs are not visible to meta, rename can't move anything from or into a blob dir
      co_return makeError(StatusCode::kNotSupported, "blob dir doesn't support rename");
    }
    // 目标名字尚不存在时只需验证父目录，没有旧对象需要额外授权。
    if (!resolve.dirEntry.has_value()) {
      // 把已通过检查的父节点交给后续时间更新步骤。
      co_return std::move(*parent);
    }

    // 借用已解析的目录项，源对象和被覆盖的目标都受下列约束。
    auto &entry = *resolve.dirEntry;
    // 复用前面判定目录类型时的快照，或首次加载该端节点。
    CO_RETURN_ON_ERROR(co_await snapshotLoadInode(txn, entry, inode));
    // 检查客户端能否识别文件布局、Blob 目录数据布局或特殊节点等特性。
    CO_RETURN_ON_ERROR(req_.checkInodeFeatures(*inode));
    // 不可变节点既不能移走，也不能作为被覆盖或交换的对象。
    if (inode->acl.iflags & FS_IMMUTABLE_FL) {
      auto msg = fmt::format("rename can't move {}, FS_IMMUTABLE_FL set on inode", entry);
      XLOG(DBG, msg);
      co_return makeError(MetaCode::kNoPermission, msg);
    }

    // The sticky bit (S_ISVTX) on a directory means that a file in that directory can be renamed or deleted
    // only by the owner of the file, by the owner of the directory, and by a privileged process.
    // 粘滞目录的所有者和特权用户可直接通过，其余用户还要核对对象归属。
    if ((parent->acl.perm & S_ISVTX) && req_.user.uid != parent->acl.uid && !req_.user.isRoot()) {
      // not owner of directory and not owner of privileged process, should be owner of file
      // 调用者也不拥有该对象时，父目录写权限不足以允许改名。
      if (req_.user.uid != inode->acl.uid) {
        auto msg = fmt::format("rename can't move {} {}, S_ISVTX set on parent {} {}",
                               entry,
                               inode->acl,
                               resolve.getParentId(),
                               parent->acl);
        XLOG(DBG, msg);
        co_return makeError(MetaCode::kNoPermission, msg);
      }
    }

    // 返回父目录供本轮事务更新，目标节点快照仍留在调用方的可选值中。
    co_return std::move(*parent);
  }

  // 处理被覆盖的旧对象，返回其编号及摘掉目标名字后的链接数供事件记录。
  CoTryTask<std::optional<std::pair<InodeId, uint16_t>>> removeDst(IReadWriteTransaction &txn,
                                                                   PathResolveOp::ResolveResult &dst,
                                                                   std::optional<Inode> &dstInode,
                                                                   UtcTime now) {
    // 目标原本空缺时无需释放引用，也不应记录被覆盖对象。
    if (!dst.dirEntry.has_value()) {
      co_return std::nullopt;
    }

    // 核对解析出的旧名字与即将写入的目标键一致。
    assert(dst.dirEntry->name == req_.dest.path->filename().native());
    // 被覆盖的普通文件可能还有其他硬链接，不能直接清除其节点或数据。
    if (dst.dirEntry->isFile()) {
      // let GC task free file chunks.
      // 取回权限检查阶段的文件快照，供回收管理器就地更新。
      CO_RETURN_ON_ERROR(co_await snapshotLoadInode(txn, *dst.dirEntry, dstInode));
      // 在同一事务内摘名并减链接数，仅最后一个链接消失时才为文件安排回收。
      CO_RETURN_ON_ERROR(co_await gcManager().removeEntry(txn,
                                                          *dst.dirEntry,
                                                          *dstInode,
                                                          GcInfo{req_.user.uid, dst.dirEntry->name},
                                                          now));
      // 回收操作改变链接数，返回的仍应是原目标节点。
      assert(dstInode->id == dst.dirEntry->id);
      // 将递减后的计数交给事件，非零表示还有其他名字引用文件。
      co_return std::pair<InodeId, uint16_t>{dstInode->id, dstInode->nlink};
    // 目录覆盖由调用方先判空，此处区分能否直接清除节点。
    } else if (dst.dirEntry->isDirectory()) {
      // defense in depth: run() already refuses a blob dir as a replace target (blob
      // emptiness is not checked at meta yet), but if an unexpected path ever gets
      // here, hand it to GC (tombstone + delayed scavenge) instead of dropping the
      // inode and leaking its chunks forever
      // 复用判空后读取的目录快照，区分普通目录与需要延迟清扫的 Blob 目录。
      CO_RETURN_ON_ERROR(co_await snapshotLoadInode(txn, *dst.dirEntry, dstInode));
      // 正常入口已拒绝覆盖 Blob 目录，意外进入时仍不能丢掉存储回收依据。
      if (dstInode->isBlobDir()) {
        // 通过回收管理器保留零链接节点并排队，避免遗留存储块。
        CO_RETURN_ON_ERROR(
            co_await gcManager().removeEntry(txn, *dst.dirEntry, *dstInode, GcInfo{req_.user.uid, dst.dirEntry->name}));
        // 事件按旧目录已失去名字记录零链接，不表示存储端已经清理完毕。
        co_return std::pair<InodeId, uint16_t>{dst.dirEntry->id, 0};
      }
      // empty directory, can remove Inode directly
      // 按编号直接清除普通空目录节点，旧目标名字由后续写入覆盖，不经过回收队列。
      CO_RETURN_ON_ERROR(co_await Inode(dst.dirEntry->id).remove(txn));
      // 返回已删除目录的编号，事件中的剩余链接数为零。
      co_return std::pair<InodeId, uint16_t>{dst.dirEntry->id, 0};
    } else {
      // 文件和目录之外只预期符号链接或特殊节点，其他类型触发诊断。
      XLOGF_IF(DFATAL,
               !dst.dirEntry->isSymlink() && !dst.dirEntry->isSpecial(),
               "{} not symlink or special, shouldn't happen",
               *dst.dirEntry);
      // need load inode and check refcnt
      // 这里需要读改写链接数，使用带读冲突的普通读取来检测并发链接变动。
      auto inode = co_await dst.dirEntry->loadInode(txn);
      // 旧目标无法加载时退出，不能继续覆盖其名字。
      CO_RETURN_ON_ERROR(inode);
      // 目录项仍存在却没有链接说明计数异常，继续递减将发生下溢。
      if (UNLIKELY(inode->nlink == 0)) {
        auto msg = fmt::format("entry {} exists, but inode {} nlink == 0", *dst.dirEntry, inode);
        XLOG(DFATAL, msg);
        // 报告内部一致性错误，放弃本轮已经准备的改名写入。
        co_return makeError(MetaCode::kFoundBug, msg);
      }
      // NOTE: The fuse client may have cached this symlink. If delete it immediately, kNotFound will be reported for
      // subsequent visits. The temporary solution is not to delete the symlink inode. This problem needs to be resolved
      // later.
      // 旧名字即将被覆盖，按本轮时间样本单调推进节点状态时间。
      SetAttr::advanceAuto(inode->ctime, now);
      // 只扣除目标名字贡献的一个链接，并保留新计数用于事件。
      auto refcnt = --inode->nlink;
      // 为兼容缓存了符号链接编号的客户端，这里即使归零也写回节点，特殊节点同样保留且不入队。
      CO_RETURN_ON_ERROR(co_await inode->store(txn));
      // if (refcnt != 0) {
      //   CO_RETURN_ON_ERROR(co_await inode->store(txn));
      // } else {
      //   CO_RETURN_ON_ERROR(co_await inode->remove(txn));
      // }
      // 将保留节点的编号和实际剩余链接数返回给上层。
      co_return std::pair<InodeId, uint16_t>{dst.dirEntry->id, refcnt};
    }
  }

  // 本轮在同一事务内完成重放判断、两端校验和名字迁移，提交由外层驱动负责。
  CoTryTask<RenameRsp> run(IReadWriteTransaction &txn) override {
    XLOGF(DBG, "RenameOp: {}", req_);

    // 两端都要有合法末项，移入回收站只能用零标志，交换和移入回收站都要求两个 UUID 非零。
    CHECK_REQUEST(req_);

    // 在同一事务中并发解析两端并等待两者完成，末级符号链接均按链接本身处理。
    auto [srcResult, dstResult] =
        co_await folly::coro::collectAll(resolve(txn, req_.user).path(req_.src, AtFlags(AT_SYMLINK_NOFOLLOW)),
                                         resolve(txn, req_.user).path(req_.dest, AtFlags(AT_SYMLINK_NOFOLLOW)));
    // 优先传播源路径解析错误，单独缺失末项则留到重放检查之后处理。
    CO_RETURN_ON_ERROR(srcResult);
    // 目标父路径解析失败时无法确定写入位置或查验目标上的请求标识。
    CO_RETURN_ON_ERROR(dstResult);

    // check dst, transaction may already executed.
    // 两端父路径解析成功后，先比对目标上的非零请求 UUID，即使源末项已消失也可识别重发。
    if (dstResult->dirEntry.has_value() && dstResult->dirEntry->uuid != Uuid::zero() &&
        dstResult->dirEntry->uuid == req_.uuid) {
      // this may happens when FDB returns commit_unknown_result, or we failed to send response to client
      XLOGF(CRITICAL, "Rename already finished, dst {}, req {}, uuid {}", *dstResult->dirEntry, req_, req_.uuid);
      // 这里重读目标当前属性，可能与独立幂等记录中保存的原始应答不同。
      auto inode = co_await dstResult->dirEntry->snapshotLoadInode(txn);
      // 已找到请求标识但节点不可读时仍须返回读取错误。
      CO_RETURN_ON_ERROR(inode);
      // 直接交回目标属性，跳过所有名字变更。
      co_return RenameRsp(std::move(*inode));
    }

    // src should exists
    // 排除已完成的重发后，缺失源末项意味着没有可移动的对象。
    if (!srcResult->dirEntry.has_value()) {
      co_return MAKE_ERROR_F(MetaCode::kNotFound, "rename src {} not found", req_.src);
    }
    // check src InodeId
    // 移入回收站前客户端可预查源编号，失配时拒绝移动后来占用同名的对象。
    if (req_.inodeId && srcResult->dirEntry->id != req_.inodeId) {
      co_return MAKE_ERROR_F(MetaCode::kNotFound, "rename src {}, inodeId != {}", *srcResult->dirEntry, *req_.inodeId);
    }
    // NOREPLACE must reject every existing destination, including the source
    // itself and another hard link to the same inode. Check before the no-op.
    // 禁止覆盖时只要目标存在就报已存在，同名或同节点也不能绕过此限制。
    if (req_.flags == RENAME_NOREPLACE && dstResult->dirEntry.has_value()) {
      co_return MAKE_ERROR_F(MetaCode::kExists, "rename dest {} exist", req_.dest);
    }
    // if src and dst points to same dir entry, do nothing
    // 父编号和末级名字都相等表示两条路径定位到同一个目录项。
    if (dstResult->dirEntry.has_value() && dstResult->dirEntry->parent == srcResult->dirEntry->parent &&
        dstResult->dirEntry->name == srcResult->dirEntry->name) {
      // 即使无需改名也要读取目标节点，以满足客户端对返回属性的要求。
      auto inode = co_await dstResult->dirEntry->snapshotLoadInode(txn);
      // 节点读取失败时不能仅凭目录项存在报告成功。
      CO_RETURN_ON_ERROR(inode);
      // 返回原节点，父目录时间和链接数均保持不变。
      co_return RenameRsp(std::move(*inode));
    }
    // move to trash shouldn't replace file already exists
    // 排除同一目录项后，moveToTrash 禁止覆盖已有普通文件，即使目标路径不在 /trash 下。
    if (dstResult->dirEntry.has_value() && dstResult->dirEntry->isFile() && req_.moveToTrash) {
      co_return MAKE_ERROR_F(MetaCode::kExists, "rename dest {} exist", req_.dest);
    }
    // cas operation
    // 用源符号链接名字的固定前缀标识带比较条件的改名。
    static constexpr std::string_view kCasPrefix = "__hf3fs_symlink_cas:";
    // 只有符号链接且名字匹配前缀才解释附带的条件，普通文件同名不触发比较。
    if (srcResult->dirEntry->isSymlink() && srcResult->dirEntry->name.starts_with(kCasPrefix)) {
      // 字符串条件保存目标符号链接应当包含的路径文本。
      std::optional<std::string> expectedTarget;
      // 数值条件保存目标目录项应当指向的节点编号。
      std::optional<InodeId> expectedInode;
      try {
        // 去掉协议前缀后解析剩余 JSON，从 expected 字段取得比较依据。
        auto json = folly::parseJson(srcResult->dirEntry->name.substr(kCasPrefix.size()));
        // 字符串要求比较符号链接保存的内容，无需跟随链接。
        if (json["expected"].isString()) {
          // 保留原始路径字符串，后面按文本逐字比较。
          expectedTarget = json["expected"].asString();
        } else {
          // 非字符串值按整数转换为节点编号，转换失败由下方统一处理。
          expectedInode = InodeId(json["expected"].asInt());
        }
      // 将解析库抛出的异常转换为参数错误，避免带着无效条件执行覆盖。
      } catch (std::exception &ex) {
        co_return makeError(StatusCode::kInvalidArg, "parse json failed");
      }
      // 该条件操作要求目标已经是符号链接，不能用于创建全新的目标名字。
      if (!dstResult->dirEntry || !dstResult->dirEntry->isSymlink()) {
        co_return makeError(StatusCode::kInvalidArg, "dst not exists or is not symlink");
      }
      // 按内容比较时需要读取目标节点，单靠目录项无法知道链接文本。
      if (expectedTarget) {
        // 通过快照获取链接内容，后面改名时再登记目标目录项的读冲突。
        auto dstInode = co_await dstResult->dirEntry->snapshotLoadInode(txn);
        // 读取错误与条件不匹配分别返回，前者保留底层状态。
        CO_RETURN_ON_ERROR(dstInode);
        // 访问符号链接专属字段前再次核对节点类型。
        if (!dstInode->isSymlink()) {
          co_return makeError(StatusCode::kInvalidArg, "dst is not symlink");
        }
        // 路径文本不相等就拒绝改名，即使两条路径最终能解析到同一对象。
        if (dstInode->asSymlink().target.string() != *expectedTarget) {
          co_return makeError(StatusCode::kInvalidArg, "cas failed");
        }
      }
      // 按编号比较时不需要读取链接内容。
      if (expectedInode) {
        // 同名目标已被换成其他节点时条件失败，保留现有目标。
        if (dstResult->dirEntry->id != *expectedInode) {
          co_return makeError(StatusCode::kInvalidArg, "cas failed");
        }
      }
    }

    // POSIX rename (and Linux exchange) of two hard links to the same inode
    // succeeds without removing either name or changing the link count.
    // 两个名字指向同一节点时，普通移动和交换都保留两个名字，禁止覆盖模式已在前面返回冲突。
    if (dstResult->dirEntry.has_value() && dstResult->dirEntry->id == srcResult->dirEntry->id) {
      // 从共同节点读取属性，供客户端按一次成功改名处理。
      auto inode = co_await srcResult->dirEntry->snapshotLoadInode(txn);
      // 节点缺失或类型异常时不能仅凭编号相等报告成功。
      CO_RETURN_ON_ERROR(inode);
      // 直接返回属性，避免进入覆盖分支误减一次链接数。
      co_return RenameRsp(std::move(*inode));
    }

    // 两端各自持有本轮快照，事务重试时重新创建，避免跨版本复用。
    std::optional<Inode> srcInode, dstInode;
    // 仅在目录移动检查恢复了原路径时才为事件附带该信息。
    std::optional<Path> origPath;
    // 无标志的普通改名允许覆盖，但两端的目录类型必须相容。
    if (req_.flags == 0) {
      // rename replace dst
      // dst shouldn't be a non-empty directory
      // 已有目标是目录时必须同时检查源类型、目标子项和存储布局。
      if (dstResult->dirEntry.has_value() && dstResult->dirEntry->isDirectory()) {
        // 非目录不能覆盖目录，优先向调用者报告目标是目录。
        if (!srcResult->dirEntry->isDirectory()) {
          co_return makeError(MetaCode::kIsDirectory);
        }
        // 对目标子项键范围做限一条的事务读，判空与后续覆盖受同一事务保护。
        auto checkResult = co_await DirEntryList::checkEmpty(txn, dstResult->dirEntry->id);
        // 无法列举子项时不能推断目录为空。
        CO_RETURN_ON_ERROR(checkResult);
        // 取出实际判空结果，读取成功本身并不表示目录为空。
        bool empty = checkResult.value();
        // 发现子项就拒绝覆盖，避免让目标子树失去入口。
        if (!empty) {
          co_return MAKE_ERROR_F(MetaCode::kNotEmpty, "rename dest {} not empty", req_.dest);
        }
        // a blob dir always passes the dentry-based emptiness check above (blobs live
        // on storage, invisible to it). Only rmdir probes storage for emptiness;
        // rename-replace always rejects a blob directory destination. Callers must
        // rmdir it first so potentially live data is not handed to tombstone GC.
        // 读取目录节点的布局信息，目录项范围判空无法识别存储端内容。
        CO_RETURN_ON_ERROR(co_await snapshotLoadInode(txn, *dstResult->dirEntry, dstInode));
        // 重命名不探测 Blob 索引，即使元数据判空也按非空拒绝覆盖。
        if (dstInode->isBlobDir()) {
          co_return MAKE_ERROR_F(MetaCode::kNotEmpty,
                                 "rename dest {} is a blob dir, blob emptiness not checked at meta yet",
                                 req_.dest);
        }
      }
      // now, dst can be safely replaced (not exist, empty directory, file, symlink).
      // 源为目录时还要排除用目录覆盖非目录的反向类型冲突。
      if (srcResult->dirEntry->isDirectory()) {
        // 允许目标空缺，已有目标若不是目录则返回目标非目录错误。
        if (dstResult->dirEntry.has_value() && !dstResult->dirEntry->isDirectory()) {
          // man 2 rename: oldpath can specify a directory. In this case, newpath must either not exist, or it must
          // specify an empty directory.
          co_return makeError(MetaCode::kNotDirectory);
        }
      }
    // 交换保留两个对象，允许两端类型不同且不要求目录为空。
    } else if (req_.flags == RENAME_EXCHANGE) {
      // RENAME_EXCHANGE
      // 目标名字必须存在，否则没有可移回源位置的对象。
      if (!dstResult->dirEntry.has_value()) {
        co_return MAKE_ERROR_F(MetaCode::kNotFound, "rename dest {} not found", req_.dest);
      }
      // 源目录将移到目标父目录下，需要排除向自身子树移动的情况。
      if (srcResult->dirEntry->isDirectory()) {
        // 交换只需要检查结果，不把这个方向恢复出的路径传入事件。
        std::optional<Path> tmp;
        // 沿目标父链检查源目录移动后是否成环或违反回收站策略。
        CO_RETURN_ON_ERROR(co_await checkLoop(txn, *srcResult, *dstResult, tmp));
      }
      // 目标若也是目录，反向移动同样可能把祖先接到后代下面。
      if (dstResult->dirEntry->isDirectory()) {
        // 用独立的临时路径接收反向检查结果，避免与正向路径混用。
        std::optional<Path> tmp;
        // 交换源和目标参数，按目标目录移到源位置的方向检查。
        CO_RETURN_ON_ERROR(co_await checkLoop(txn, *dstResult, *srcResult, tmp));
      }
    // 剩余合法模式只有禁止覆盖，其目标存在的情况已经提前拒绝。
    } else if (req_.flags != RENAME_NOREPLACE) {
      // 未支持的标志不能继续落入普通移动的写入流程。
      co_return makeError(StatusCode::kInvalidArg);
    }

    // Both moving modes need ancestor reads (including read conflicts), loop
    // detection and the trash policy. NOREPLACE only changes replacement rules.
    // 普通移动和禁止覆盖都可能改变目录层级，交换已在上面按方向分别检查。
    if (req_.flags != RENAME_EXCHANGE && srcResult->dirEntry->isDirectory()) {
      // 校验新父链并接收回收站原路径，失败时尚未写入任何目录项。
      CO_RETURN_ON_ERROR(co_await checkLoop(txn, *srcResult, *dstResult, origPath));
    }

    // permission check
    // 先确认允许从源父目录摘名，并保留通过检查的父节点用于更新时间。
    auto srcParent = co_await checkPermission(txn, *srcResult, srcInode);
    // 源端权限或节点特性检查失败时不再处理目标端。
    CO_RETURN_ON_ERROR(srcParent);
    // 目标即使不存在也要检查父目录，存在时还要验证能否改动旧对象。
    auto dstParent = co_await checkPermission(txn, *dstResult, dstInode);
    // 任一端拒绝变更都不能执行单边移动。
    CO_RETURN_ON_ERROR(dstParent);

    // NOTE: add src/dst's parent inode and dirEntry into read conflict set.
    // 将源父节点加入读冲突集，检测授权后并发修改的目录权限或锁状态。
    CO_RETURN_ON_ERROR(co_await Inode(srcResult->getParentId()).addIntoReadConflict(txn));
    // 保护解析时看到的源名字，防止摘掉别的事务刚换入的对象。
    CO_RETURN_ON_ERROR(co_await srcResult->dirEntry->addIntoReadConflict(txn));
    // 同样保护目标父目录，即使时间更新受粒度限制而跳过写回也要检查。
    CO_RETURN_ON_ERROR(co_await Inode(dstResult->getParentId()).addIntoReadConflict(txn));
    // 用目标父编号和末级名字构造冲突键，目标原本不存在也能检测并发创建。
    CO_RETURN_ON_ERROR(
        co_await DirEntry(dstResult->getParentId(), req_.dest.path->filename().native()).addIntoReadConflict(txn));

    // 两端目录时间和被改动的节点状态共用本轮时间样本。
    auto ts = now();
    // 按配置粒度推进源父目录的修改和状态时间，需要写回时也在本事务内完成。
    CO_RETURN_ON_ERROR(co_await SetAttr::touchParent(txn, *srcParent, ts, config().dir_time_granularity()));
    // 同目录改名只更新一次父节点，避免拿第二份副本重复写回。
    if (dstResult->getParentId() != srcResult->getParentId()) {
      // 跨目录移动还改变了目标目录的内容，独立判断其时间是否需要推进。
      CO_RETURN_ON_ERROR(co_await SetAttr::touchParent(txn, *dstParent, ts, config().dir_time_granularity()));
    }

    // 保留源目录项的内存引用，删除事务中的旧键后还要复制其数据。
    auto &srcEntry = srcResult->dirEntry.value();
    // 以普通读重新取得源节点，登记读冲突以保护目录反向信息和返回属性。
    auto inodeResult = co_await srcEntry.loadInode(txn);
    // 源节点读取失败时前面的父目录修改也不会单独提交。
    CO_RETURN_ON_ERROR(inodeResult);
    // 本地结果持有源节点，目录分支写回后仍可把更新后的副本移入响应。
    auto &inode = inodeResult.value();
    // 只有目录在节点内保存父编号和自身名字，其他类型只需迁移目录项。
    if (srcEntry.isDirectory()) {
      // NOTE: add src's inode into read conflict set.
      // load inode and update it's parent, read modify write, should use load.
      // 把目录向上查找所用的父指针切换到新父目录。
      inode.asDirectory().parent = dstResult->getParentId();
      // 同步保存目标末级名字，保证从目录编号反查时能定位到新键。
      inode.asDirectory().name = req_.dest.path->filename().native();
      // A directory changes its "..": a ctime event, only because its inode is written anyway.
      // 目录节点发生改写，状态时间至少向前推进一微秒，达到上限时饱和。
      SetAttr::advanceAuto(inode.ctime, ts);
      // 将反向信息和状态时间写入与目录项相同的事务。
      auto updateInodeResult = co_await inode.store(txn);
      // 节点写入失败就停止，避免新名字与目录反向信息分离。
      CO_RETURN_ON_ERROR(updateInodeResult);
    }

    // remove src entry
    // 清除原名字对应的键，交换模式稍后会在同一位置写入另一端对象。
    CO_RETURN_ON_ERROR(co_await srcEntry.remove(txn));

    // 仅实际覆盖旧对象时保存其编号和剩余链接数，交换没有被删除的对象。
    std::optional<std::pair<InodeId, uint16_t>> oldDst;
    // 单向移动可以占用空位置，也可能需要释放旧目标的一次引用。
    if (req_.flags != RENAME_EXCHANGE) {
      // remove dst inode
      // 按旧目标的类型执行摘名、回收或计数更新，空目标返回空值。
      auto removeDstResult = co_await removeDst(txn, *dstResult, dstInode, ts);
      // 覆盖失败时本轮源键删除也会被丢弃，不产生只删源名的提交。
      CO_RETURN_ON_ERROR(removeDstResult);
      // 保存覆盖结果供事件使用，目标原本不存在时仍为空。
      oldDst = *removeDstResult;
    } else {
      // 前面的交换校验保证目标存在，缺失说明内部流程违反前提。
      XLOGF_IF(FATAL, !dstResult->dirEntry.has_value(), "BUG");
      // 在覆盖目标键之前保留旧目标数据，供重建源位置的目录项。
      auto &dstEntry = *dstResult->dirEntry;
      // 反向移动的目标目录也要同步修改自身记录的父编号和名字。
      if (dstEntry.isDirectory()) {
        // update dst inode's parent
        // 对目标目录做带读冲突的读取，避免从授权快照直接覆盖并发更新。
        auto dstInode = co_await dstEntry.loadInode(txn);
        // 反向节点读取失败时不能只提交已准备的正向移动。
        CO_RETURN_ON_ERROR(dstInode);
        // 旧目标目录的新父节点是原源目录项所在的父目录。
        dstInode->asDirectory().parent = srcResult->getParentId();
        // 反向查找应使用源路径的末级名字，不能沿用旧目标名。
        dstInode->asDirectory().name = req_.src.path->filename().native();
        // 双向移动共用时间样本，各目录按自己的旧状态时间单调推进。
        SetAttr::advanceAuto(dstInode->ctime, ts);
        // 写回反向移动后的目录属性，与两端目录项一起提交。
        auto updateInodeResult = co_await dstInode->store(txn);
        // 写回失败时放弃整次交换，避免两端只更新一侧。
        CO_RETURN_ON_ERROR(updateInodeResult);
      }
      // create new src entry
      // 用源父编号和原源名字重建刚刚清除的目录项键。
      DirEntry newSrcEntry(srcResult->getParentId(), req_.src.path->filename().native());
      // 只复制旧目标的值，键仍指向源位置，因而不会改变旧目标的链接数。
      newSrcEntry.data() = dstEntry.data();
      // 用当前请求标识替换旧目标数据携带的历史标识。
      newSrcEntry.uuid = req_.uuid;
      // 在源位置写入旧目标，另一半交换由下方公共路径完成。
      CO_RETURN_ON_ERROR(co_await newSrcEntry.store(txn));
    }

    // create new dst entry
    // 用目标父编号和目标末级名字定位移动后的目录项键。
    DirEntry newDstEntry(dstResult->getParentId(), req_.dest.path->filename().native());
    // 复制源对象编号、类型和附属字段，保留新键中的目标位置。
    newDstEntry.data() = srcEntry.data();
    // 写入本次请求标识，供提交结果未知或应答丢失后的重发检查。
    newDstEntry.uuid = req_.uuid;
    // 目标名字与源位置变更同事务提交，写入失败不会留下半次移动。
    CO_RETURN_ON_ERROR(co_await newDstEntry.store(txn));

    // 暂存两端位置、移动的节点和请求标志，驱动成功收尾时才输出事件。
    auto &event = addEvent(Event::Type::Rename)
                      .addField("srcParent", srcEntry.parent)
                      .addField("srcName", srcEntry.name)
                      .addField("dstParent", newDstEntry.parent)
                      .addField("dstName", newDstEntry.name)
                      .addField("inode", newDstEntry.id)
                      .addField("user", req_.user.uid)
                      .addField("host", req_.client.hostname)
                      .addRequestIps(req_)
                      .addField("flags", req_.flags);
    // 驱动重试只清空普通事件，最终成功时可能一并追加先前尝试暂存的跟踪记录。
    addTrace(
        MetaEventTrace{
            .eventType = Event::Type::Rename,
            .inodeId = newDstEntry.id,
            .parentId = srcEntry.parent,
            .entryName = srcEntry.name,
            .dstParentId = newDstEntry.parent,
            .dstEntryName = newDstEntry.name,
            .userId = req_.user.uid,
            .client = req_.client,
            // 复用打开标志字段保存改名模式，解读时应按重命名标志区分。
            .oflags = OpenFlags(req_.flags),  // use open flags record rename flags
            // 未恢复回收站原路径时以空路径填充跟踪字段。
            .origPath = origPath.value_or(Path()),
        },
        req_);

    // 只有确实覆盖旧目标时才补充其身份和剩余引用信息。
    if (oldDst.has_value()) {
      // 这里取的是旧目标的摘名后计数，与移到目标位置的源节点无关。
      auto [oldDstInode, oldDstNlink] = *oldDst;
      // 保留旧节点编号和剩余链接数，便于区分覆盖最后一个名字与移除单个硬链接。
      event.addField("oldDstInode", oldDstInode).addField("oldDstNlink", oldDstNlink);
    }

    // 回收站移动检查填过原路径时才为事件增加该字段。
    if (origPath.has_value()) {
      // 使用改名前重建的路径，避免从已更新的父指针反查到新位置。
      event.addField("origPath", origPath->string());
    }

    // 响应携带移到目标位置的源节点，客户端仅在响应缺少属性时才另行查询目标路径。
    co_return RenameRsp(std::move(inode));
  }

 private:
  // 借用服务协程中的请求，驱动在多轮事务尝试间保持其路径和标识不变。
  const RenameReq &req_;
};

// 创建由调用方独占的重命名操作，驱动在其生命周期内负责执行、提交和重试。
MetaStore::OpPtr<RenameRsp> MetaStore::rename(const RenameReq &req) { return std::make_unique<RenameOp>(*this, req); }

}  // namespace hf3fs::meta::server
