#include "fuse/virt/BlobUsrbioNode.h"

#include <fcntl.h>

#include "common/utils/StatusCode.h"
#include "fuse/AsyncFuse.h"
#include "fuse/virt/BlobDirNode.h"

namespace hf3fs::fuse {
namespace {
// 打开检查与队列消费共用同一挂载端的目录缓存。
FuseClients &d = AsyncFuse::getFuseClientsInstance();

// Counts the open in the directory's userOpens: a ring may address a directory only
// while its user holds the control file open, which the kernel reached by path.
// 每个句柄贡献一份打开计数，关闭只影响后续检查，不撤回已通过检查的操作。
struct BlobUsrbioHandle : VirtFileHandle {
  // 保持登记表所属的缓存节点存活，避免撤销登记时访问已销毁的表。
  std::shared_ptr<RcInode> dir;
  // 成员逆序析构，先归还用户打开计数再释放目录引用。
  std::shared_ptr<void> userOpen;  // in dir->userOpens, released before dir
};
}  // namespace

// 从真实目录合成供用户态库打开和注册的控制文件。
VirtAttrs BlobUsrbioNode::attrs(const meta::Inode &dir) {
  VirtAttrs attrs;
  // 载荷直接编码目录号，队列可从注册编号反查目录。
  attrs.id = meta::InodeId::blobUsrbio(dir.id);
  // 将目录授权映射为普通文件的读写权限，控制文件自身不可执行。
  attrs.mode = S_IFREG | permissions(dir.acl);
  // 继承属主和所属组，使权限组的选择与目录一致。
  attrs.uid = dir.acl.uid.toUnderType();
  attrs.gid = dir.acl.gid.toUnderType();
  return attrs;
}

// 属性查询根据控制文件编号重新取得对应目录的缓存快照。
CoTryTask<VirtAttrs> BlobUsrbioNode::getattr(meta::InodeId ino, const meta::UserInfo &) {
  // 先去掉虚拟标签，避免拿控制文件号查询真实节点表。
  auto dir = co_await blobDirInode(dirOf(ino));
  // 目录缺失或格式不兼容时不再合成控制文件。
  CO_RETURN_ON_ERROR(dir);
  // 与路径查找共用属性生成规则，反映缓存中的权限变化。
  co_return attrs(*dir);
}

// 验证打开方式和目录授权，成功后为该用户登记可用方向。
CoTryTask<std::unique_ptr<VirtFileHandle>> BlobUsrbioNode::open(meta::InodeId ino,
                                                                int flags,
                                                                const meta::UserInfo &ui) {
  // 入口被禁用后，即使内核仍缓存旧编号也不能取得新资格。
  if (!d.blobDirActive()) {
    co_return makeError(MetaCode::kNotFound, "blob directory support is disabled");
  }
  // 控制文件没有数据流，截断和追加均属于无效参数。
  if (flags & (O_TRUNC | O_APPEND)) {
    co_return makeError(StatusCode::kInvalidArg, "the blob usrbio control file takes no truncate or append");
  }
  // 只读对象需要目录搜索权限，按名称读不要求列出目录。
  meta::AccessType access = meta::AccessType::EXEC;
  // 任何非只读打开都要经过写入限制。
  if ((flags & O_ACCMODE) != O_RDONLY) {
#ifdef FUSE_READ_ONLY
    // 只读构建直接拒绝带写意图的控制句柄。
    co_return makeError(StatusCode::kReadOnlyMode, "read-only fuse build");
#else
    // 可写构建仍受当前用户的挂载只读策略约束。
    if (d.userConfig.readonly(ui)) {
      co_return makeError(StatusCode::kReadOnlyMode, "fuse mounted read-only");
    }
    // 修改对象同时需要目录写入和搜索权限。
    access = meta::AccessType(meta::AccessType::WRITE | meta::AccessType::EXEC);
#endif
  }
  // 先用独占指针托管句柄，后续校验失败时自动释放其成员。
  auto handle = std::make_unique<BlobUsrbioHandle>();
  // 已按标签分派的编号应指向对象目录，同时取回持有打开表的缓存节点。
  auto dir = co_await blobDirInode(dirOf(ino), true, &handle->dir);
  // 缓存未命中或目录格式不兼容时，在登记之前返回。
  CO_RETURN_ON_ERROR(dir);
  // 打开时可沿用内核权限检查，队列准备每项操作时仍直接校验目录快照的 ACL。
  CO_RETURN_ON_ERROR(d.checkBlobAcl(dir->acl, ui, access));
  // 读写打开同时增加两个方向的计数，队列按环用户和方向检查，多个句柄可共同维持资格。
  handle->userOpen = handle->dir->userOpens.open(ui.uid, flags);
  // 把登记凭据交给文件句柄，打开应答失败时随句柄一起释放。
  co_return handle;
}

}  // namespace hf3fs::fuse
