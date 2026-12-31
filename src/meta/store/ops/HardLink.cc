#include <algorithm>
#include <cassert>
#include <fcntl.h>
#include <fmt/core.h>
#include <folly/logging/xlog.h>
#include <limits>
#include <linux/fs.h>
#include <memory>
#include <utility>

#include "common/kv/ITransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "fbs/meta/Service.h"
#include "meta/store/MetaStore.h"
#include "meta/store/Operation.h"
#include "meta/store/ops/SetAttr.h"

namespace hf3fs::meta::server {

// 为已有 inode 增加一个名称，在同一事务内维护新目录项和共享链接数。
class HardLinkOp : public Operation<HardLinkRsp> {
 public:
  // 基类持有元数据服务引用，操作对象借用本次调用的请求供重试使用。
  HardLinkOp(MetaStore &meta, const HardLinkReq &req)
      : Operation<HardLinkRsp>(meta),
        req_(req) {}

  // 向操作记录器提供硬链接的 RPC 名和发起用户编号。
  OPERATION_TAGS(req_);

  // 每次事务尝试先识别已成功的新名称，再决定是否修改源 inode。
  CoTryTask<HardLinkRsp> run(IReadWriteTransaction &txn) override {
    XLOGF(DBG, "HardLinkOp: {}", req_);

    // HardLinkReq 校验新名称，AtFlags::valid 当前不排斥同时设置跟随和禁止跟随。
    CHECK_REQUEST(req_);
    // check name valid
    // 再次限定新路径必须有可创建的末段，排除根、点和双点。
    CO_RETURN_ON_ERROR(req_.newPath.validForCreate());

    // 新旧路径共用跟随规则，只有设置 AT_SYMLINK_FOLLOW 且未设置 AT_SYMLINK_NOFOLLOW 才展开末段链接。
    auto resolveResult = co_await resolve(txn, req_.user).path(req_.newPath, req_.flags);
    // 中间目录缺失或无搜索权限时不能把解析失败当作名称空闲。
    CO_RETURN_ON_ERROR(resolveResult);
    // 先检查新名称是否已占用，重试成功时无需旧路径仍能解析。
    if (resolveResult->dirEntry.has_value()) {
      auto &entry = *resolveResult->dirEntry;
      // 仅非零且相同的请求标识能证明上次已建链，不能仅凭 inode 相同判定。
      if (entry.uuid != Uuid::zero() && entry.uuid == req_.uuid) {
        // this may happens when FDB returns commit_unknown_result, or we failed to send response to client
        XLOGF(CRITICAL, "HardLink already created, dst {}, req {}, uuid {}", entry, req_, req_.uuid);
        // 从已建好的新名称读取当前 inode，避免重放时再次增加链接数。
        auto inode = co_await entry.snapshotLoadInode(txn);
        // 目录项指向的 inode 无法读取时原样返回错误。
        CO_RETURN_ON_ERROR(inode);
        // 直接交回已有 inode，跳过后续写入和本轮建链事件。
        co_return HardLinkRsp(std::move(*inode));
      }
      // 标识为零或不匹配都报重名，即使新旧名称已经指向同一 inode。
      co_return makeError(MetaCode::kExists, fmt::format("hardlink exists, req {}, uuid {}", req_, entry));
    }

    // 旧路径可直接指定 inode，按名称查找时还会检查非根父目录是否已被移除。
    auto target = co_await resolve(txn, req_.user)
                      .inode(req_.oldPath, req_.flags, true /* checkRefCnt */, true /* checkParentRefCnt */);
    // 源 inode 链接数为零或解析失败时终止，避免恢复已删除对象。
    CO_RETURN_ON_ERROR(target);
    // 后续计数修改和响应共用这份源 inode，不为硬链接分配新编号。
    auto &inode = *target;
    // 在写入前确认客户端能理解源文件布局或特殊节点等返回属性。
    CO_RETURN_ON_ERROR(req_.checkInodeFeatures(inode));

    // check permission and lock
    // 从目标解析结果取得完整父 inode，用于检查权限、目录锁和存活状态。
    auto parent = co_await resolveResult->getParentInode(txn);
    // 父目录读取失败时不能继续使用路径解析阶段的缓存属性。
    CO_RETURN_ON_ERROR(parent);
    // 新增名称需要对目标父目录有写权限。
    CO_RETURN_ON_ERROR(parent->acl.checkPermission(req_.user, AccessType::WRITE));
    // 父目录已锁且持有者 UUID 不同时返回 kNoLock，不等待解锁。
    CO_RETURN_ON_ERROR(parent->asDirectory().checkLock(req_.client));
    // 即使仍可按编号读取父目录，零链接数也表示它已被移除。
    if (!parent->nlink) {
      // can't create hardlink in a removed directory
      co_return makeError(MetaCode::kNotFound, fmt::format("parent directory {} is removed", parent->id));
    }
    // Blob 目录禁止接收指向已有 inode 的硬链接。
    if (parent->asDirectory().isBlobDir()) {
      co_return makeError(StatusCode::kNotSupported, "blob dir doesn't support hardlink");
    }
    // 源 inode 的不可变标志禁止通过增加名称来改变链接数。
    if (inode.acl.iflags & FS_IMMUTABLE_FL) {
      co_return makeError(MetaCode::kNoPermission, fmt::format("FS_IMMUTABLE_FL set on target inode {}", inode.id));
    }

    // 源解析已检查链接数，进入构造阶段时源对象应仍有引用。
    assert(inode.nlink);

    // 跟随末段链接后，父编号来自目标所在目录，构造目录项时仍取 newPath 的原末段。
    InodeId parentId = resolveResult->getParentId();
    DirEntry entry;
    // 后续按目录项加载 inode 时会核对类型，新名称须与源 inode 类型一致。
    switch (inode.getType()) {
      case InodeType::File:
        // 用新路径末段指向原文件编号，不复制文件内容。
        entry = DirEntry::newFile(parentId, req_.newPath.path->filename().native(), inode.id);
        break;
      // 目录不能有第二个硬链接父路径。
      case InodeType::Directory:
        co_return makeError(MetaCode::kIsDirectory);
      // 源解析保留符号链接时，新增名称也指向链接自身。
      case InodeType::Symlink:
        // 复用符号链接 inode，其中保存的目标路径保持不变。
        entry = DirEntry::newSymlink(parentId, req_.newPath.path->filename().native(), inode.id);
        break;
      case InodeType::Special:
        // 复制源节点的管道或套接字类别，供读取目录项时识别。
        entry =
            DirEntry::newSpecial(parentId, req_.newPath.path->filename().native(), inode.id, inode.asSpecial().kind);
        break;
      // 未知类型违反 inode 类型约束，进入致命日志分支。
      default:
        XLOGF(FATAL, "Found invalid inode type {}", (int)inode.getType());
    }

    // 把本次请求标识留在新名称上，供提交结果不明时重新查找。
    entry.uuid = req_.uuid;

    // 链接数达到十六位无符号上限时拒绝递增，避免回绕到零。
    if (inode.nlink == std::numeric_limits<uint16_t>::max()) {
      XLOGF(ERR, "Inode {} has {} links, can't add more hard link!", inode.id, inode.nlink);
      // 计数耗尽在此映射为权限错误，尚未写入新名称。
      co_return makeError(MetaCode::kNoPermission, "nlink == uint16_t::max");
    }

    // NOTE: create dirEntry, add parent inode and dirEntry into read conflict set.
    // add parent inode into read conflict set to prevent parent is removed concurrently
    // 把目标父 inode 键加入读冲突集，提交时检测并发删除或锁状态变更。
    CO_RETURN_ON_ERROR(co_await Inode(parentId).addIntoReadConflict(txn));
    // add directory entry into read conflict set to prevent concurrent create
    // 把父编号和新名称组成的键纳入冲突检测，防止两个创建者覆盖彼此。
    CO_RETURN_ON_ERROR(co_await entry.addIntoReadConflict(txn));
    // 校验名称长度并暂存新目录项，后续计数更新失败时不会单独提交它。
    CO_RETURN_ON_ERROR(co_await entry.store(txn));
    // 取一次按服务端时间精度对齐的时刻，供父目录和源 inode 共用。
    auto ts = now();
    // 按目录时间粒度决定是否更新父目录的修改时间和状态变更时间。
    CO_RETURN_ON_ERROR(co_await SetAttr::touchParent(txn, *parent, ts, config().dir_time_granularity()));

    // NOTE: add link count of inode, add inode into read conflict set since this is a read modify write
    // 目录分支已提前返回，下面只修改非目录对象的链接计数。
    assert(!inode.isDirectory());
    // 只在共享 inode 上加一，已有目录项无需逐个改写。
    inode.nlink++;
    // 链接数变化只推进源对象的状态变更时间，保留数据修改时间。
    SetAttr::advanceAuto(inode.ctime, ts);
    // 为快照读出的源 inode 补读冲突，避免覆盖并发建链或删链后的计数。
    CO_RETURN_ON_ERROR(co_await inode.addIntoReadConflict(txn));
    // 把新计数与新名称交给同一次事务提交。
    CO_RETURN_ON_ERROR(co_await inode.store(txn));

    // 暂存新名称、属主、操作者和更新后的链接数，操作成功收尾时输出事件。
    addEvent(Event::Type::HardLink)
        .addField("parent", entry.parent)
        .addField("name", entry.name)
        .addField("inode", inode.id)
        .addField("owner", inode.acl.uid)
        .addField("user", req_.user.uid)
        .addField("host", req_.client.hostname)
        .addRequestIps(req_)
        .addField("nlink", inode.nlink);
    // 把源编号和新名称关联到跟踪记录，由请求补入来源地址。
    addTrace(
        MetaEventTrace{
            .eventType = Event::Type::HardLink,
            .inodeId = inode.id,
            .parentId = entry.parent,
            .entryName = entry.name,
            .ownerId = inode.acl.uid,
            .userId = req_.user.uid,
            .client = req_.client,
            .nlink = inode.nlink,
        },
        req_);
    // 驱动提交后客户端从 stat 取共享 inode，若仍需探测文件长度，建链已生效也可能返回探测错误。
    co_return HardLinkRsp(std::move(inode));
  }

 private:
  // 请求由外层协程持有，引用在各次事务尝试间保留相同的路径和标识。
  const HardLinkReq &req_;
};

// MetaOperator::runOp 持有操作对象，驱动为每次尝试传入事务。
MetaStore::OpPtr<HardLinkRsp> MetaStore::hardLink(const HardLinkReq &req) {
  return std::make_unique<HardLinkOp>(*this, req);
}

}  // namespace hf3fs::meta::server
