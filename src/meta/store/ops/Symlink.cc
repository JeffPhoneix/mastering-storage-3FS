#include <cassert>
#include <fcntl.h>
#include <folly/logging/xlog.h>
#include <memory>

#include "common/kv/ITransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "meta/event/Event.h"
#include "meta/store/MetaStore.h"
#include "meta/store/Operation.h"
#include "meta/store/ops/SetAttr.h"

namespace hf3fs::meta::server {

/** MetaStore::symlink */
// 为链接自身分配 inode，把目标路径作为内容保存，允许目标尚不存在。
class SymlinkOp : public Operation<SymlinkRsp> {
 public:
  // 借用服务和请求，让不同事务尝试使用相同的链接名和目标文本。
  SymlinkOp(MetaStore &meta, const SymlinkReq &req)
      : Operation<SymlinkRsp>(meta),
        req_(req) {}

  // 向操作统计提供符号链接的 RPC 名称和创建者编号。
  OPERATION_TAGS(req_);

  // 在一次事务尝试中检查新名称并建立符号链接，不访问目标对象。
  CoTryTask<SymlinkRsp> run(IReadWriteTransaction &txn) override {
    XLOGF(DBG, "SymlinkOp {}", req_);

    // 请求校验限定链接名称可创建，此处不解析目标路径。
    CHECK_REQUEST(req_);

    // 末段禁止跟随符号链接，即使已有链接指向不存在的目标也算占名。
    auto resolveResult = co_await resolve(txn, req_.user).path(req_.path, AtFlags(AT_SYMLINK_NOFOLLOW));
    // 中间路径无法解析时传回错误，不能改在其他父目录下创建。
    CO_RETURN_ON_ERROR(resolveResult);
    // 末项存在时只允许恢复原请求的结果。
    if (resolveResult->dirEntry.has_value()) {
      // 借用解析结果中的现有目录项核对创建标识。
      auto &entry = *resolveResult->dirEntry;
      // 标识非零且与请求一致才判为重放，目标文本相同也不能替代此判断。
      if (entry.uuid != Uuid::zero() && entry.uuid == req_.uuid) {
        // this may happens when FDB returns commit_unknown_result, or we failed to send response to client
        XLOGF(CRITICAL, "Symlink already created, dst {}, req {}, uuid {}", entry, req_, req_.uuid);
        // 读取已有链接自身的 inode，保留其中实际存储的目标路径。
        auto inode = co_await entry.snapshotLoadInode(txn);
        // 目录项与 inode 不匹配或读取失败时不能返回成功。
        CO_RETURN_ON_ERROR(inode);
        // 直接移交已创建的链接属性，跳过再次分配和写入。
        co_return SymlinkRsp(std::move(*inode));
      }
      // 其他请求占用末项时返回已存在，保留旧链接或其他类型的节点。
      co_return makeError(MetaCode::kExists);
    }

    // check permission and lock
    // 补齐链接所在父目录的属性，目标路径所在目录不参与这些检查。
    auto parent = co_await resolveResult->getParentInode(txn);
    // 父 inode 不可读时停止，不能仅凭解析到的父编号写入。
    CO_RETURN_ON_ERROR(parent);
    // 检查调用者能否向链接所在目录添加名称。
    CO_RETURN_ON_ERROR(parent->acl.checkPermission(req_.user, AccessType::WRITE));
    // 只核对目录锁持有者的客户端标识，锁属于其他客户端时立即失败。
    CO_RETURN_ON_ERROR(parent->asDirectory().checkLock(req_.client));
    // 链接数为零的父目录已经移除，不能通过残留编号继续创建。
    if (!parent->nlink) {
      co_return makeError(MetaCode::kNotFound,
                          fmt::format("{}, Directory {} is removed", req_.path, resolveResult->getParentId()));
    }
    // Blob 目录不允许添加符号链接记录。
    if (parent->asDirectory().isBlobDir()) {
      co_return makeError(StatusCode::kNotSupported, "blob dir doesn't support symlink");
    }

    // 为链接本身申请独立编号，按配置检查编号唯一性。
    auto inodeId = co_await allocateInodeId(txn);
    // 分配失败时没有可供目录项引用的编号，直接传回错误。
    CO_RETURN_ON_ERROR(inodeId);

    // 请求校验已确保链接路径存在且有可用的末段。
    assert(req_.path.path.has_value());
    // 采用解析中间路径后得到的实际父编号作为目录项键的一部分。
    InodeId parentId = resolveResult->getParentId();
    // 用链接名称指向新分配的符号链接编号，不引用目标的 inode。
    DirEntry entry = DirEntry::newSymlink(parentId, req_.path.path->filename().native(), *inodeId);
    // 记录本次请求标识，响应丢失后的同一请求可凭它找回链接。
    entry.uuid = req_.uuid;
    // 统一采样链接的初始时间和父目录的变更时间。
    auto ts = now();
    // 按创建者身份和固定权限 0777 构造链接，原样保存目标以便以后解析相对路径。
    Inode inode = Inode::newSymlink(*inodeId, req_.target, req_.user.uid, req_.user.gid, ts);

    // NOTE: add parent inode and dirEntry into read conflict set.
    // add parent inode into read conflict set to prevent parent is removed concurrently
    // 为父目录键补读冲突，检测快照读取后发生的移除或目录锁变更。
    CO_RETURN_ON_ERROR(co_await Inode(parentId).addIntoReadConflict(txn));
    // add directory entry into read conflict set to prevent concurrent create
    // 对链接名称登记读冲突，避免两个事务从同一空缺位置提交不同节点。
    CO_RETURN_ON_ERROR(co_await entry.addIntoReadConflict(txn));
    // 按配置的时间粒度更新父目录，未达到间隔时跳过父 inode 写回。
    CO_RETURN_ON_ERROR(co_await SetAttr::touchParent(txn, *parent, ts, config().dir_time_granularity()));

    // create inode and dirEntry
    // 校验名称长度并暂存从链接名到新编号的映射。
    CO_RETURN_ON_ERROR(co_await entry.store(txn));
    // 把保存目标路径的实体写入同一事务，失败时不会单独提交名称。
    CO_RETURN_ON_ERROR(co_await inode.store(txn));

    // 事件保留链接名和目标文本，操作成功收尾时才输出。
    addEvent(Event::Type::Symlink)
        .addField("parent", entry.parent)
        .addField("name", entry.name)
        .addField("target", inode.asSymlink().target.native())
        .addField("user", req_.user.uid)
        .addField("host", req_.client.hostname)
        .addRequestIps(req_);
    // 将链接位置、目标和客户端写入跟踪记录，并从请求补充来源地址。
    addTrace(
        MetaEventTrace{
            .eventType = Event::Type::Symlink,
            .parentId = entry.parent,
            .entryName = entry.name,
            .userId = req_.user.uid,
            .client = req_.client,
            .symLinkTarget = inode.asSymlink().target,
        },
        req_);

    // 响应携带链接自身的属性，驱动提交后由客户端用于构造内核目录项。
    co_return SymlinkRsp(std::move(inode));
  }

 private:
  // 外层服务协程持有请求，引用在挂起和事务重试期间保持有效。
  const SymlinkReq &req_;
};

// 向服务层提供符号链接操作的创建入口。
MetaStore::OpPtr<SymlinkRsp> MetaStore::symlink(const SymlinkReq &req) {
  // 将操作对象的唯一所有权交给调用方，执行时再传入事务。
  return std::make_unique<SymlinkOp>(*this, req);
}

}  // namespace hf3fs::meta::server
