#include "fuse/virt/BlobPortalDirNode.h"

#include "fuse/AsyncFuse.h"

namespace hf3fs::fuse {
namespace {
// 入口与真实目录共用挂载端的存活记录和权限检查。
FuseClients &d = AsyncFuse::getFuseClientsInstance();
}

// 从绑定快照生成入口目录属性，使路径检查沿用真实目录的身份与权限。
VirtAttrs BlobPortalDirNode::directoryAttrs(const meta::Inode &dir) const {
  // 用带操作标签的编号区分两个入口，只从原模式中提取权限位。
  auto attrs = makeVirtDir(vino(dir.id), dir.acl.perm.toUnderType() & ALLPERMS);
  // 同步属主和所属组，让内核选择正确的权限组。
  attrs.uid = dir.acl.uid.toUnderType();
  attrs.gid = dir.acl.gid.toUnderType();
  return attrs;
}

// 为本次查找增加引用，并用表内保留的快照应答重复查找。
VirtAttrs BlobPortalDirNode::bind(const meta::Inode &dir) { return directoryAttrs(*dirs_.bind(dir)); }

// 先从入口找到真实目录，再取得存活检查之后仍有效的绑定。
CoTryTask<std::shared_ptr<const meta::Inode>> BlobPortalDirNode::directory(meta::InodeId ino,
                                                                           const meta::UserInfo &ui) {
  // 表锁只覆盖查表和复制共享指针，等待元数据服务时不占用它。
  auto dir = dirs_.get(ino);
  // 没有绑定就无法取得可信的目录布局和权限。
  if (!dir) {
    co_return makeError(MetaCode::kNotFound, "blob portal directory forgotten");
  }
  // Reuse the liveness stat to refresh ACLs even when only a virtual dirfd
  // remains. Reacquire the snapshot after the observation updates the table.
  // 没有可复用的存活记录时按真实目录号查询，确认间隔为零时每次都查。
  CO_RETURN_ON_ERROR(co_await d.ensureBlobDirAlive(dir->id, ui));
  // 查询可能触发权限快照替换，旧指针即使仍有效也不能代表最新授权。
  dir = dirs_.get(ino);
  // 等待期间最后一份引用可能已归还，此时不能用旧快照恢复入口。
  if (!dir) {
    co_return makeError(MetaCode::kNotFound, "blob portal directory forgotten");
  }
  // 共享指针让调用者在离开表锁后仍能使用同一份目录信息。
  co_return dir;
}

// 为入口本身的属性查询重新确认真实目录。
CoTryTask<VirtAttrs> BlobPortalDirNode::getattr(meta::InodeId ino, const meta::UserInfo &ui) {
  // 按请求用户身份完成可能需要的元数据查询。
  auto dir = co_await directory(ino, ui);
  // 入口已遗忘或真实目录失效时不返回旧属性。
  CO_RETURN_ON_ERROR(dir);
  // 用检查后的快照重建入口权限和属主。
  co_return directoryAttrs(**dir);
}

// 操作目录可以枚举，但不对外展示由创建请求产生的私有文件。
CoTryTask<VirtEntries> BlobPortalDirNode::list(meta::InodeId ino, const meta::UserInfo &ui) {
  // 即使结果固定为空也先检查入口和真实目录是否有效。
  auto dir = co_await directory(ino, ui);
  // 将目录消失与合法的空目录区分开。
  CO_RETURN_ON_ERROR(dir);
  // 只有具备真实目录读取权限的用户才可列出入口内容。
  CO_RETURN_ON_ERROR(d.checkBlobAcl((*dir)->acl, ui, meta::AccessType::READ));
  // 返回有效的空快照，供目录句柄按正常分页流程消费。
  co_return std::make_shared<std::vector<VirtEntry>>();
}

// 将虚拟父目录换成真实目录快照，再交给相应操作创建句柄。
CoTryTask<std::pair<VirtAttrs, std::unique_ptr<VirtFileHandle>>> BlobPortalDirNode::create(meta::InodeId parent,
                                                                                           const std::string &name,
                                                                                           mode_t,
                                                                                           int flags,
                                                                                           const meta::UserInfo &ui) {
  // 入口编号只用于查表，后续对象寻址必须使用真实目录号。
  auto dir = co_await directory(parent, ui);
  // 存活检查失败时不创建任何私有绑定。
  CO_RETURN_ON_ERROR(dir);
  // 传递原始名称和打开标志，私有属性由操作类型决定，无需创建模式位。
  co_return co_await createSession(**dir, name, flags, ui);
}

// 消费内核可能合并发送的多次入口查找归还。
CoTask<void> BlobPortalDirNode::forget(meta::InodeId ino, uint64_t n) {
  // 表内在锁下扣减总引用，仍有打开句柄时保留绑定。
  dirs_.release(ino, n);
  co_return;
}

// 目录句柄保留入口绑定，期间权限更新仍可替换表内快照。
CoTask<void> BlobPortalDirNode::opendir(DirHandle &dh) {
  // The kernel still owns a lookup credit while OPENDIR is in flight.
  // 在查找引用仍有效时增加一次持有，防止遗忘请求提前移除绑定。
  dirs_.get(dh.ino, true);
  co_return;
}

// 结束目录句柄对入口的独立持有。
CoTask<void> BlobPortalDirNode::releasedir(DirHandle &dh) {
  // 每次打开只增加一份引用，关闭不代替内核归还查找次数。
  dirs_.release(dh.ino, 1);
  co_return;
}
}  // namespace hf3fs::fuse
