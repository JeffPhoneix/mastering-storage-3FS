#include <algorithm>
#include <cassert>
#include <fcntl.h>
#include <fmt/core.h>
#include <folly/Likely.h>
#include <folly/ScopeGuard.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/CurrentExecutor.h>
#include <folly/experimental/coro/Invoke.h>
#include <folly/fibers/BatchSemaphore.h>
#include <folly/fibers/Semaphore.h>
#include <folly/futures/Future.h>
#include <folly/logging/xlog.h>
#include <iostream>
#include <limits>
#include <linux/fs.h>
#include <memory>
#include <optional>
#include <queue>
#include <utility>
#include <vector>

#include "common/kv/ITransaction.h"
#include "common/kv/WithTransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/FaultInjection.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Service.h"
#include "fdb/FDBRetryStrategy.h"
#include "meta/components/GcManager.h"
#include "meta/components/SessionManager.h"
#include "meta/event/Event.h"
#include "meta/store/DirEntry.h"
#include "meta/store/Inode.h"
#include "meta/store/MetaStore.h"
#include "meta/store/Operation.h"
#include "meta/store/PathResolve.h"
#include "meta/store/ops/SetAttr.h"

namespace hf3fs::meta::server {

/** Remove. */
// 删除操作在一个元数据事务内摘除名字，按对象类型决定是否留下后台回收任务。
class RemoveOp : public Operation<RemoveRsp> {
 public:
  // 借用服务协程持有的请求，事务重试时驱动继续使用这个操作实例。
  RemoveOp(MetaStore &meta, const RemoveReq &req)
      : Operation<RemoveRsp>(meta),
        req_(req) {}

  // 从请求提取 RPC 名和用户编号，供驱动按操作和用户记录结果。
  OPERATION_TAGS(req_);

  // 告知驱动是否要按客户端和请求标识查询并保存本次删除的结果。
  bool needIdempotent(Uuid &clientId, Uuid &requestId) const override {
    // 任一 UUID 为零都无法区分独立请求，递归删除还会在请求校验时被拒绝。
    if (!req_.checkUuid()) {
      return false;
    }
    // 递归删除始终保存结果，普通删除按配置决定是否为重发请求保留应答。
    if (req_.recursive || config().idempotent_remove()) {
      // 以客户端标识隔离不同调用方的幂等记录。
      clientId = req_.client.uuid;
      // 同一次删除重发时沿用请求标识，避免再次作用于同名新对象。
      requestId = req_.uuid;
      return true;
    }
    // 未启用幂等记录时，重发的普通删除将重新解析路径。
    return false;
  }

  // 本轮只准备删除所需的事务修改，成功返回后仍由驱动提交并处理冲突。
  CoTryTask<RemoveRsp> run(IReadWriteTransaction &txn) override {
    XLOGF(DBG, "RemoveOp: {}", req_);

    // 校验可选路径的末项，并要求递归请求携带非零客户端和请求标识。
    CHECK_REQUEST(req_);

    // 两种寻址方式共用解析结果，后续都按父目录和末级目录项操作。
    Result<PathResolveOp::ResolveResult> resolveResult = makeError(MetaCode::kFoundBug);
    // 有路径时从给定起点解析到最后一个名字。
    if (req_.path.path.has_value()) {
      // 保留末级符号链接本身，避免把删除作用到链接指向的对象。
      resolveResult = co_await resolve(txn, req_.user)
                          .path(req_.path, AtFlags(AT_SYMLINK_NOFOLLOW) /* remove shouldn't follow symlink */);
    } else {
      // 省略路径时把 parent 当作待删目录编号，从目录自身反查名字和父目录。
      resolveResult = co_await resolve(txn, req_.user).byDirectoryInodeId(req_.path.parent);
    }
    // 中间路径解析失败或反查失败时保留原错误，不能当作仅末项缺失。
    CO_RETURN_ON_ERROR(resolveResult);

    // 父目录解析成功仍可能找不到末项，此时没有可摘除的名字。
    if (!resolveResult->dirEntry.has_value()) {
      co_return makeError(MetaCode::kNotFound);
    // 活跃树根和回收树根都不能作为普通目录项删除。
    } else if (resolveResult->dirEntry->id.isTreeRoot()) {
      // don't permit remove root
      co_return MAKE_ERROR_F(MetaCode::kNoPermission, "Can't remove tree root {}", *resolveResult->dirEntry);
    }
    // check src InodeId
    // 递归客户端预查的编号若已失配，按原对象消失返回，保护同名替代对象。
    if (req_.inodeId && resolveResult->dirEntry->id != req_.inodeId) {
      co_return MAKE_ERROR_F(MetaCode::kNotFound, "remove {}, inodeId != {}", *resolveResult->dirEntry, *req_.inodeId);
    }

    // check permission, must have write permission to parent directory, and not locked
    // 复用解析时取得的父目录或补读快照，后面还要用它更新目录时间。
    auto parent = co_await resolveResult->getParentInode(txn);
    // 父目录缺失时无法验证名字的修改权限。
    CO_RETURN_ON_ERROR(parent);
    // 删除修改的是父目录中的名字，因此要检查调用者对父目录的写权限。
    CO_RETURN_ON_ERROR(parent->acl.checkPermission(req_.user, AccessType::WRITE));
    // 目录锁按客户端 UUID 判断归属，其他客户端持锁时返回锁错误，当前操作不接管锁。
    CO_RETURN_ON_ERROR(parent->asDirectory().checkLock(req_.client));
    // 保留解析结果中的目录项引用，后面用同一组父编号和名字删除键。
    auto &entry = resolveResult->dirEntry.value();
    // 通用 remove 可跳过类型限制，unlink 和 rmdir 会打开此检查。
    if (req_.checkType) {
      // 带目录删除标志时这里明确拒绝普通文件和特殊节点，条件未包含符号链接。
      if (req_.atFlags.contains(AT_REMOVEDIR) && (entry.isFile() || entry.isSpecial())) {
        co_return makeError(MetaCode::kNotDirectory);
      }
      // 不带目录删除标志的 unlink 不能摘除目录。
      if (!req_.atFlags.contains(AT_REMOVEDIR) && entry.isDirectory()) {
        co_return makeError(MetaCode::kIsDirectory);
      }
    }

    // The sticky bit (S_ISVTX) on a directory means that a file in that directory can be renamed or deleted
    // only by the owner of the file, by the owner of the directory, and by a privileged process.
    // 快照读取目标并校验目录项与节点类型，取得判断所有权和不可变标志所需的属性。
    auto loadInodeResult = co_await entry.snapshotLoadInode(txn);
    // 节点丢失或类型不一致时停止，避免仅删除名字而掩盖元数据异常。
    CO_RETURN_ON_ERROR(loadInodeResult);
    // 引用本轮读取的节点副本，回收管理器会在该副本上递减链接数。
    auto &inode = *loadInodeResult;
    // 粘滞目录中，非特权用户必须拥有父目录或目标本身才能移除名字。
    if ((parent->acl.perm & S_ISVTX) && req_.user.uid != parent->acl.uid && !req_.user.isRoot() &&
        req_.user.uid != inode.acl.uid) {
      auto msg = fmt::format("can't remove {}, S_ISVTX set on parent {} {}", entry, parent->id, parent->acl);
      XLOG(DBG, msg);
      // 即使有父目录写权限，未满足粘滞位限制也要拒绝删除。
      co_return makeError(MetaCode::kNoPermission, msg);
    }
    // 目标标为不可变时连直接删除空目录的路径也必须拦截。
    if (inode.acl.iflags & FS_IMMUTABLE_FL) {
      auto msg = fmt::format("can't remove {}, FS_IMMUTABLE_FL set on inode", entry);
      XLOG(DBG, msg);
      co_return makeError(MetaCode::kNoPermission, msg);
    }
    // Any error below discards this together with the removal.
    // 父目录时间和后续节点状态变更共用本轮的时间样本。
    auto ts = now();
    // 仅在时间粒度允许时登记父节点读冲突并推进修改时间和状态时间，后续失败会丢弃这些写入。
    CO_RETURN_ON_ERROR(co_await SetAttr::touchParent(txn, *parent, ts, config().dir_time_granularity()));

    // 用节点实际类型生成事件中的小写类型名。
    auto type = std::string(magic_enum::enum_name(inode.getType()));
    folly::toLowerAscii(type);

    // 在改变链接数前准备删除事件，具体记录时机取决于是否直接删除空目录。
    auto event = Event(Event::Type::Remove);
    // 保存摘除前的父目录、名字和节点编号，便于重建这次名字变更。
    event.addField("parent", entry.parent)
        .addField("name", entry.name)
        .addField("inode", entry.id)
        .addField("type", type)
        // 这里直接解引用目录项的可选权限字段，按目录项约束非目录没有该值。
        .addField("owner", entry.dirAcl->uid)
        // 事件预记摘除一个名字后的链接数，此时节点本身尚未修改。
        .addField("nlink", inode.nlink - 1)
        .addField("user", req_.user.uid)
        .addField("host", req_.client.hostname)
        .addRequestIps(req_)
        .addField("requestId", req_.uuid.toHexString());
    // 跟踪记录从节点权限取所有者，并保留删除前的链接数和递归标志。
    auto trace = MetaEventTrace{.eventType = Event::Type::Remove,
                                .inodeId = entry.id,
                                .parentId = entry.parent,
                                .entryName = entry.name,
                                .ownerId = inode.acl.uid,
                                .userId = req_.user.uid,
                                .client = req_.client,
                                .inodeType = inode.getType(),
                                .nlink = inode.nlink,
                                .recursiveRemove = req_.recursive,
                                .requestId = req_.uuid};
    // 将请求携带的地址写入跟踪记录，便于关联发起端。
    trace.setRequestIps(req_);

    // 回收信息先保留执行者和末级名字，需要回收目录时再补齐祖先路径。
    auto gcInfo = GcInfo{req_.user.uid, entry.name};
    // 目录还要区分直接删除、拒绝非空目录和交给后台回收三种情况。
    if (entry.isDirectory()) {
      // 记录调用者是否要求递归，即使目录最终判空也保留请求意图。
      event.addField("recursive", req_.recursive);

      // 仅非递归删除 Blob 目录且本操作尚未确认该编号为空时才访问存储端。
      if (inode.isBlobDir() && !req_.recursive && emptyBlobDir_ != inode.id) {
        // Enforce this on meta for all callers, including old/disabled FUSE mounts.
        // A concurrent put may still race the probe (rmdir wins); delayed GC covers it.
        // 按布局批量列举各条链的 Blob 名字索引，每条链只需返回一项即可证明非空。
        auto containsBlob = co_await fileHelper().containsAnyBlob(req_.user, inode);
        // 客户端缺失、格式不受支持或探测失败都要保留目录，不能把错误当成空结果。
        CO_RETURN_ON_ERROR(containsBlob);
        // 任一链发现索引就拒绝非递归删除，即使元数据中没有子目录项。
        if (*containsBlob) {
          co_return makeError(MetaCode::kNotEmpty, "blob directory not empty");
        }
        // OperationDriver retains this operation across transaction retries. The
        // directory id/layout are immutable, so reuse a successful empty probe for
        // this inode only; a recreated pathname must be probed again. Concurrent
        // puts after the probe retain the existing rmdir-wins semantics.
        // 仅缓存成功判空的目录编号，冲突重试遇到同名新目录仍需重新探测。
        emptyBlobDir_ = inode.id;
      }

      // 在事务内按目录项键前缀最多读一项，用范围读检测并发插入。
      auto result = co_await DirEntryList::checkEmpty(txn, entry.id);
      // 范围读取错误不能作为进入递归回收的依据。
      CO_RETURN_ON_ERROR(result);
      // 元数据判空仅说明没有子目录项，无法证明存储端没有 Blob。
      if (auto empty = *result; empty) {
        // 直接删除依赖目录只有一个链接，异常计数会触发诊断。
        XLOGF_IF(DFATAL, inode.nlink != 1, "Directory {} nlink != 1", inode);
        // a blob dir always looks empty to meta but may hold chunks on storage: skip the direct
        // removal and fall through to gcManager().removeEntry, so the inode becomes a tombstone
        // scavenged after blob_dir_gc_delay
        // 普通空目录无需排队，Blob 目录仍需保留零链接节点供延迟清理。
        if (!inode.isBlobDir()) {
          // remove directory directly
          // 对快照解析出的名字补登记读冲突，避免误删并发替换后的目录项。
          CO_RETURN_ON_ERROR(co_await entry.addIntoReadConflict(txn));
          // 同时保护待删节点，防止根据过期属性直接清除节点记录。
          CO_RETURN_ON_ERROR(co_await inode.addIntoReadConflict(txn));
          // 先在本事务中清除父目录下的名字。
          CO_RETURN_ON_ERROR(co_await entry.remove(txn));
          // 再清除空目录节点，两次删除随同一事务提交。
          CO_RETURN_ON_ERROR(co_await inode.remove(txn));

          // 将事件留给驱动成功收尾时记录，重试会清空待发事件。
          addEvent(event);
          // 把跟踪记录移入操作对象，成功收尾时追加到跟踪日志。
          addTrace(std::move(trace));

          // 空目录的元数据已在本轮安排删除，无需再调用回收管理器。
          co_return RemoveRsp{};
        }
      // 非递归请求发现子项时报告目录非空，前面准备的父目录更新不会提交。
      } else if (!req_.recursive) {
        co_return makeError(MetaCode::kNotEmpty);
      }

      // 非空目录和显式递归删除的 Blob 目录都要过递归权限检查。
      if (!*result || (inode.isBlobDir() && req_.recursive)) {
        // Blob contents are invisible to FDB: explicit recursive removal always needs
        // recursive-remove permission, without an additional storage emptiness probe.
        // 检查不可变标志和读写执行权限，配置或粘滞位还可要求非特权用户是所有者。
        CO_RETURN_ON_ERROR(inode.acl.checkRecursiveRmPerm(req_.user, config().recursive_remove_check_owner()));
        // 配置值限制子树检查的列举批次，零值跳过额外扫描。
        auto recursiveCheck = config().recursive_remove_perm_check();
        // Blob 内容没有对应的子目录项，只有普通目录能通过遍历检查下级权限。
        if (recursiveCheck && !inode.isBlobDir()) {
          // 按每批 128 项广度优先抽查子目录权限，预算耗尽不代表已扫描整棵树。
          auto res = co_await DirEntryList::recursiveCheckRmPerm(txn, inode.id, req_.user, recursiveCheck, 128);
          // 已发现的权限不足或读取错误会阻止本次递归删除。
          CO_RETURN_ON_ERROR(res);
        }
      }

      // recursive remove, save original path
      // 祖先列表从直接父目录开始，供回收任务保留删除前的位置。
      auto ancestors = std::vector<Inode>();
      // 沿父指针做带读冲突的查询，遇到断链或环时不使用残缺的查询结果。
      CO_RETURN_ON_ERROR(co_await Inode::loadAncestors(txn, ancestors, entry.parent));
      // 按从近到远的顺序逐级恢复路径，直至已加载的最上层目录。
      for (const auto &ancestor : ancestors) {
        // 每轮把祖先名字放到已有后缀之前，保留原始层级顺序。
        gcInfo.origPath = ancestor.asDirectory().name / gcInfo.origPath;
      }
      // 事件采用字符串形式，便于按原路径查找删除操作。
      event.addField("origPath", gcInfo.origPath.string());
      // 跟踪记录保留与回收任务相同的路径。
      trace.origPath = gcInfo.origPath;
    }

    // 同事务摘名并减链接数，文件和目录归零才入队，符号链接和特殊节点归零则直接删节点。
    auto result = co_await gcManager().removeEntry(txn, entry, inode, gcInfo, ts);
    // 摘名、节点写回或入队失败都会阻止本轮删除提交。
    CO_RETURN_ON_ERROR(result);

    // log remove event immediately, otherwise we may missing it
    // 此路径在提交前直接记事件，后续提交失败或重试时仍可能留下记录。
    event.log();
    // 跟踪也立即追加，不经过操作对象的成功收尾队列。
    meta_.getEventTraceLog().append(trace);

    // 空应答交给驱动提交，客户端取得成功时后台数据清理仍可能尚未完成。
    co_return RemoveRsp{};
  }

 private:
  // 请求由上层服务协程持有，借用期覆盖本操作的全部事务尝试。
  const RemoveReq &req_;
  // 空值表示没有可复用的存储判空结果，缓存仅在这次请求的重试间共享。
  std::optional<InodeId> emptyBlobDir_;
};

// 为每次删除创建独立操作对象，由调用方持有到事务驱动收尾。
MetaStore::OpPtr<RemoveRsp> MetaStore::remove(const RemoveReq &req) { return std::make_unique<RemoveOp>(*this, req); }

}  // namespace hf3fs::meta::server
