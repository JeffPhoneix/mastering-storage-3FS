#include <cassert>
#include <folly/logging/xlog.h>
#include <memory>
#include <sys/stat.h>

#include "common/kv/ITransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/Result.h"
#include "meta/event/Event.h"
#include "meta/store/MetaStore.h"
#include "meta/store/Operation.h"
#include "meta/store/ops/SetAttr.h"

namespace hf3fs::meta::server {

/** MetaStore::mknod: create a FIFO or Unix domain socket inode. */
// 为命名管道或 Unix 域套接字创建特殊 inode 和带类别的目录项。
class MknodOp : public Operation<MknodRsp> {
 public:
  // 从服务获得分配器等资源，借用同一份请求完成各次尝试。
  MknodOp(MetaStore &meta, const MknodReq &req)
      : Operation<MknodRsp>(meta),
        req_(req) {}

  // 把操作名称和用户编号提供给驱动的统计记录器。
  OPERATION_TAGS(req_);

  // 先确认客户端能接收特殊节点属性，再在同一事务中建立名称和实体。
  CoTryTask<MknodRsp> run(IReadWriteTransaction &txn) override {
    XLOGF(DBG, "MknodOp {}", req_);

    // 检查末段能否作为新名称，并限定节点类别为管道或套接字。
    CHECK_REQUEST(req_);
    // The reply holds the new inode: check before creating it, not when replying.
    // 缺少 SpecialInode 能力时返回 kNotSupported，连同一 UUID 的重试也不会进入查名分支。
    if (!(req_.clientFeatures & uint8_t(ClientFeature::SpecialInode))) {
      co_return makeError(StatusCode::kNotSupported, "client lacks SpecialInode feature");
    }

    // 不跟随末段符号链接，已有链接本身就占用了希望创建的名称。
    auto resolveResult = co_await resolve(txn, req_.user).path(req_.path, AtFlags(AT_SYMLINK_NOFOLLOW));
    // 路径中间项缺失或搜索受阻时不尝试补建目录。
    CO_RETURN_ON_ERROR(resolveResult);
    // 名称已占用时先核对是否为原请求重试，不覆盖已有节点。
    if (resolveResult->dirEntry.has_value()) {
      auto &entry = *resolveResult->dirEntry;
      // 非零 UUID 相同就按重放处理，这里不再比较请求的节点类别和权限。
      if (entry.uuid != Uuid::zero() && entry.uuid == req_.uuid) {
        // this may happens when FDB returns commit_unknown_result, or we failed to send response to client
        XLOGF(CRITICAL, "Mknod already created, dst {}, req {}, uuid {}", entry, req_, req_.uuid);
        // 从原目录项快照读取对应 inode，跳过新编号分配。
        auto inode = co_await entry.snapshotLoadInode(txn);
        // 读取或类型核对失败时把错误交还驱动。
        CO_RETURN_ON_ERROR(inode);
        // 返回本次快照中的节点属性，跳过父目录写权限、锁检查和时间更新。
        co_return MknodRsp(std::move(*inode));
      }
      // 无法识别为原请求时以重名结束。
      co_return makeError(MetaCode::kExists);
    }

    // check permission and lock
    // 取得完整父目录以核验写权限、锁归属和属组继承条件。
    auto parent = co_await resolveResult->getParentInode(txn);
    // 父 inode 读取失败时无法确定新节点应继承的属性。
    CO_RETURN_ON_ERROR(parent);
    // 新增特殊节点要求创建者可写入所在目录。
    CO_RETURN_ON_ERROR(parent->acl.checkPermission(req_.user, AccessType::WRITE));
    // 父目录被其他客户端锁定时拒绝写入，未加锁或持有者 UUID 相同则放行。
    CO_RETURN_ON_ERROR(parent->asDirectory().checkLock(req_.client));
    // 拒绝通过缓存的父编号向链接数已归零的目录添加节点。
    if (!parent->nlink) {
      co_return makeError(MetaCode::kNotFound,
                          fmt::format("{}, Directory {} is removed", req_.path, resolveResult->getParentId()));
    }
    // Blob 目录不支持管道或套接字目录项。
    if (parent->asDirectory().isBlobDir()) {
      co_return makeError(StatusCode::kNotSupported, "blob dir doesn't support mknod");
    }

    // 为特殊节点分配编号，按配置在当前事务中检查编号是否重复。
    auto inodeId = co_await allocateInodeId(txn);
    // 编号不可用时直接退出，尚未写入任何节点记录。
    CO_RETURN_ON_ERROR(inodeId);

    // 前面的创建路径校验已保证可以取得末段名称。
    assert(req_.path.path.has_value());
    // 使用解析后的实际父编号，允许中间路径经过符号链接。
    InodeId parentId = resolveResult->getParentId();
    // 在目录项中同时保存特殊节点编号和类别，列目录时即可区分管道与套接字。
    DirEntry entry = DirEntry::newSpecial(parentId, req_.path.path->filename().native(), *inodeId, req_.kind);
    // 让同一请求在提交结果未知后能用目录项识别已创建的节点。
    entry.uuid = req_.uuid;
    // 为节点初始化和父目录时间更新采集同一个服务端时刻。
    auto ts = now();
    // 以创建者的用户和组初始化节点，权限只取模式中的权限位和特殊位。
    Inode inode =
        Inode::newSpecial(*inodeId, req_.kind, Acl(req_.user.uid, req_.user.gid, Permission(req_.perm & ALLPERMS)), ts);
    // 父目录带 S_ISGID 时继承其属组，节点模式仍从请求权限开始计算。
    if (parent->acl.perm & S_ISGID) {
      // like create: inherit the group of a set-group-ID directory
      inode.acl.gid = parent->acl.gid;
      // 组信息可信且非 root 创建者不在继承组时，仅在设置了组执行位的情况下清除 S_ISGID。
      inode.acl.perm =
          SetAttr::inheritedGroupPerm(inode.acl.perm, parent->acl.gid, req_.user, config().userGroupsTrusted());
    }

    // NOTE: add parent inode and dirEntry into read conflict set.
    // add parent inode into read conflict set to prevent parent is removed concurrently
    // 为父 inode 添加读冲突，避免并发删除、改组或改锁后仍按旧属性提交。
    CO_RETURN_ON_ERROR(co_await Inode(parentId).addIntoReadConflict(txn));
    // add directory entry into read conflict set to prevent concurrent create
    // 对目标名称登记读冲突，防止并发创建覆盖同一路径。
    CO_RETURN_ON_ERROR(co_await entry.addIntoReadConflict(txn));
    // 按目录时间粒度决定是否在本事务中写回父目录的修改和状态变更时间。
    CO_RETURN_ON_ERROR(co_await SetAttr::touchParent(txn, *parent, ts, config().dir_time_granularity()));

    // create inode and dirEntry
    // 写入时复核名称并保存节点类别，父目录时间即使已暂存也不能在建项失败时单独提交。
    CO_RETURN_ON_ERROR(co_await entry.store(txn));
    // 将对应的特殊 inode 一并暂存，驱动只在操作成功时提交两项写入。
    CO_RETURN_ON_ERROR(co_await inode.store(txn));

    // 暂存带具体节点类别、创建者和请求来源的事件，供成功收尾时记录。
    addEvent(Event::Type::Mknod)
        .addField("parent", entry.parent)
        .addField("name", entry.name)
        .addField("inode", inode.id)
        .addField("kind", std::string(magic_enum::enum_name(req_.kind)))
        .addField("user", req_.user.uid)
        .addField("host", req_.client.hostname)
        .addRequestIps(req_);
    // 跟踪记录用特殊类型标记该 inode，并关联父目录、名称和客户端。
    addTrace(
        MetaEventTrace{
            .eventType = Event::Type::Mknod,
            .inodeId = inode.id,
            .parentId = entry.parent,
            .entryName = entry.name,
            .userId = req_.user.uid,
            .client = req_.client,
            .inodeType = InodeType::Special,
        },
        req_);

    // MetaClientImpl::mknod 从响应的 stat 取回节点类别和继承后的属组、权限。
    co_return MknodRsp(std::move(inode));
  }

 private:
  // 服务协程保留请求所有权，操作重试时仍能读取原类别、权限和标识。
  const MknodReq &req_;
};

// 构造独占的特殊节点操作对象，交给服务层驱动执行。
MetaStore::OpPtr<MknodRsp> MetaStore::mknod(const MknodReq &req) { return std::make_unique<MknodOp>(*this, req); }

}  // namespace hf3fs::meta::server
