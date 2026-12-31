#include "fuse/virt/BlobDeleteNode.h"

#include <fcntl.h>
#include <folly/ScopeGuard.h>

#include "common/utils/StatusCode.h"
#include "fuse/AsyncFuse.h"
#include "fuse/FuseNotify.h"

namespace hf3fs::fuse {
namespace {
// 删除会话复用挂载端的对象索引客户端、名称缓存和通知队列。
FuseClients &d = AsyncFuse::getFuseClientsInstance();

// 删除标签同时标识目录和文件，载荷中的会话位决定应查哪张表。
bool isSession(meta::InodeId ino) { return ino.virtPayload() & meta::InodeId::kBlobDeleteEntryBit; }
}  // namespace

// 分开查询操作入口和独立删除请求的属性。
CoTryTask<VirtAttrs> BlobDeleteNode::getattr(meta::InodeId ino, const meta::UserInfo &ui) {
  // 载荷未置会话位时，编号表示操作目录。
  if (!isSession(ino)) {
    // 交由基类检查真实目录存活并合成入口属性。
    co_return co_await BlobPortalDirNode::getattr(ino, ui);
  }
  // 取出共享会话快照，离开表锁后仍能安全读取。
  auto entry = entries_.get(ino);
  // 引用已归零的会话不能根据目标名重新构造。
  if (!entry) {
    co_return makeError(MetaCode::kNotFound, "delete session forgotten");
  }
  // 按创建时的目录权限合成只写文件属性，无需查询目标是否存在。
  co_return entry->attrs();
}

// 创建只记录删除意图，把索引变更推迟到显式同步。
CoTryTask<std::pair<VirtAttrs, std::unique_ptr<VirtFileHandle>>>
BlobDeleteNode::createSession(const meta::Inode &dir, const std::string &name, int flags, const meta::UserInfo &ui) {
#ifdef FUSE_READ_ONLY
  // 只读构建不分配可触发删除的句柄。
  co_return makeError(StatusCode::kReadOnlyMode, "read-only fuse build");
#else
  // 当前用户受挂载只读限制时，在占用会话编号前拒绝。
  if (d.userConfig.readonly(ui)) {
    co_return makeError(StatusCode::kReadOnlyMode, "fuse mounted read-only");
  }
  // 对象目录功能关闭后不接受缓存入口上的新请求。
  if (!d.blobDirActive()) {
    co_return makeError(MetaCode::kNotFound, "blob directory support is disabled");
  }
  // 删除只允许纯写创建，截断或追加都不符合会话协议。
  if ((flags & O_ACCMODE) != O_WRONLY || (flags & (O_TRUNC | O_APPEND))) {
    co_return makeError(MetaCode::kNoPermission, "blob delete requires write-only create without truncate or append");
  }
  // 按对象命名规则筛除无法作为索引键的目标。
  if (blobdir::BlobDirectory::validateName(name).hasError()) {
    // 名称过长单独报告，其余非法名称按无权创建拒绝。
    co_return name.size() > blobdir::BlobDirectory::kMaxNameLength
        ? makeError(MetaCode::kNameTooLong, "blob name too long")
        : makeError(MetaCode::kNoPermission, "invalid blob name");
  }
  // 删除目录项要求同时具备真实目录的写入和搜索权限。
  CO_RETURN_ON_ERROR(d.checkBlobAcl(dir.acl, ui, meta::AccessType(meta::AccessType::WRITE | meta::AccessType::EXEC)));
  // The common directory path has already checked liveness. CREATE holds the
  // parent i_rwsem: allocate local state only, without touching the blob index.
  // 创建时记下目录和名称，不锁定代际，显式同步时才查该名称指向的对象。
  auto handle = std::make_unique<BlobDeleteFileHandle>();
  // 保存创建者身份，后续即使由其他进程同步也按原身份访问存储。
  handle->ui = ui;
  // 复制真实目录和名称，初始两份引用分别属于查找应答和打开句柄。
  handle->entry = entries_.bind(dir, name);
  // 交付前若提前退出，同时撤回尚未移交的两份引用。
  auto rollback = folly::makeGuard([&] { entries_.release(handle->entry->vino, 2); });
  // 只根据会话生成属性，目标不存在也能成功创建删除请求。
  auto attrs = handle->entry->attrs();
  // 解除本地回滚，若内核应答失败则由上层分别关闭并遗忘。
  rollback.dismiss();
  // 把私有编号和唯一句柄一起返回给创建应答路径。
  co_return std::make_pair(std::move(attrs), std::move(handle));
#endif
}

// 执行一次按名删除，并在应答前通知内核重新查找真实名称。
CoTryTask<void> BlobDeleteNode::commit(BlobDeleteFileHandle &fh) {
#ifdef FUSE_READ_ONLY
  // 只读构建在提交入口同样禁止修改索引。
  co_return makeError(StatusCode::kReadOnlyMode, "read-only fuse build");
#else
  // 以创建者身份再次检查只读策略，进入提交后的错误会被同步路径保存。
  if (d.userConfig.readonly(fh.ui)) {
    co_return makeError(StatusCode::kReadOnlyMode, "fuse mounted read-only");
  }
  // Like put, authority is acquired at CREATE. Commit rechecks liveness, not
  // the open-time ACL. The session snapshot does not pin the portal table.
  // 句柄持有不可变会话记录，入口目录被遗忘也不会丢失删除目标。
  const auto &entry = fh.entry;
  // 从创建快照取得真实目录号和索引布局。
  const auto &dir = entry->dir;
  // 复核目录存活，沿用创建时已取得的删除权限。
  CO_RETURN_ON_ERROR(co_await d.ensureBlobDirAlive(dir.id, fh.ui));
  // 记录请求前的缓存修订号，防止迟到的删除结果覆盖并发新建。
  const auto before = d.blobTable.observation();
  // 标签冲突时重新读取并尝试删除新代，最多八轮，带修订序号的标签不支持删除。
  auto removed = co_await d.blobDir->removeBlob(fh.ui, dir.id, dir.asDirectory().layout, entry->name);
  // 存储错误直接交给同步路径保存，不把失败当作目标不存在。
  CO_RETURN_ON_ERROR(removed);
  // 只有确认移除了索引才返回被删代际，其他删除者抢先完成或去重应答都可能返回空值。
  if (*removed) {
    // 若缓存已换成更新的不同代际，解绑操作会保留它。
    d.blobTable.unbindName(dir.id, entry->name, **removed, before);
  } else {
    // 无代际表示没有删到索引，按缺失更新缓存且仍视为成功。
    d.blobTable.observe(dir.id, entry->name, {}, before);
  }
  // Update existence for the deletion, but expire the real name even when
  // absent. Wait outside the table lock before completing the one-shot commit.
  // 在协程帧中保留完成信号，等待通知线程用完其引用。
  folly::coro::Baton notified;
  // 按值持有目标记录，通知在表锁外执行，避免占住名称缓存等待内核。
  d.notifier.add([entry, &notified] {
    // 即使未删到索引，也请求内核让真实目录下的名称过期，操作入口下的私有文件不受影响。
    notify_inval_entry(entry->dir.id, entry->name);
    // 通知函数返回后唤醒同步协程，通知接口不向这里传递错误码。
    notified.post();
  });
  // 等待回调执行完通知再完成删除请求，仅入队还不足以应答。
  co_await notified;
  // 已删除和原本缺失都向显式同步报告成功。
  co_return Void{};
#endif
}

// 同一删除句柄只执行一次提交，后续显式同步重放其结果。
CoTryTask<void> BlobDeleteNode::sync(VirtFileHandle &fh, bool isFsync, uint64_t) {
  // 创建时绑定的具体句柄保存了本次请求独有的结果。
  auto &handle = static_cast<BlobDeleteFileHandle &>(fh);
  // 关闭触发的刷新直接成功，不消耗显式同步机会。
  if (!isFsync) {
    co_return Void{};
  }
  // 同一句柄的同步在锁内等到通知结束再共享结果，独立创建的同名删除会话不受这把锁约束。
  auto lock = co_await handle.mtx.co_scoped_lock();
  // 尚未保存结果时才允许本次同步发起提交。
  if (!handle.result) {
    // 锁内预检失败不填结果，挂载恢复可写后仍能再次尝试。
    if (d.userConfig.readonly(handle.ui)) {
      co_return makeError(StatusCode::kReadOnlyMode, "fuse mounted read-only");
    }
    // 一旦进入提交，连同失败结果一起缓存，后续同步不再发起删除。
    handle.result = co_await commit(handle);
  }
  // 向本次和排队的同步请求返回同一个最终状态。
  co_return *handle.result;
}

// 关闭只归还句柄引用，不触发删除或重试。
CoTask<void> BlobDeleteNode::release(meta::InodeId ino, VirtFileHandle &) {
  // 查找引用尚在时保留会话供属性查询。
  entries_.release(ino, 1);
  co_return;
}

// 根据会话标志归还正确类型的查找引用。
CoTask<void> BlobDeleteNode::forget(meta::InodeId ino, uint64_t n) {
  // 私有删除文件与入口目录各有独立计数。
  if (isSession(ino)) {
    // 扣除内核归还的次数，最后一份引用消失时移除会话。
    entries_.release(ino, n);
  } else {
    // 入口的打开目录引用由基类另行管理。
    co_await BlobPortalDirNode::forget(ino, n);
  }
}
}  // namespace hf3fs::fuse
