#pragma once

#include "fuse/virt/VirtNode.h"
#include "lib/api/hf3fs_blob_usrbio.h"

namespace hf3fs::fuse {

// The per-blob-dir USRBIO control file `.hf3fs_usrbio`,
// tag kBlobUsrbio, payload = the real directory id. A lookup-only regular file: opening it
// yields an fd to register with hf3fs_reg_fd(); the fd carries no data through the kernel.
// The directory comes from the inode cache, which keeps it while the kernel holds the
// control file below it.
// 应用注册控制文件描述符，队列从控制文件的虚拟编号还原目录号，再核对打开记录和权限。
class BlobUsrbioNode : public VirtNode {
 public:
  // 与用户态库共用保留文件名，避免查找入口和注册路径不一致。
  static constexpr std::string_view kName = HF3FS_BLOB_USRBIO_NAME;

  // 从控制文件编号还原真实目录号，队列提交仍需验证该目录。
  static meta::InodeId dirOf(meta::InodeId ino) { return meta::InodeId(ino.virtPayload()); }
  // 合成普通文件属性，让内核按目录授权检查打开方式。
  static VirtAttrs attrs(const meta::Inode &dir);

  // 重新读取目录缓存，以当前权限生成控制文件属性。
  CoTryTask<VirtAttrs> getattr(meta::InodeId ino, const meta::UserInfo &ui) override;
  // 按用户和打开方向登记访问资格，句柄销毁时自动撤销。
  CoTryTask<std::unique_ptr<VirtFileHandle>> open(meta::InodeId ino, int flags, const meta::UserInfo &ui) override;
  // The control file has no data and nothing to commit: close's FLUSH/FSYNC succeed.
  // 控制句柄没有待发布的数据，两种同步请求都直接成功。
  CoTryTask<void> sync(VirtFileHandle &fh, bool isFsync, uint64_t lockOwner) override { co_return Void{}; }

  // Read bits where the directory grants EXEC (blob reads), write bits where it grants
  // WRITE and EXEC (puts and deletes), so the kernel's open check matches the daemon's.
  // 目录可搜索就授予读位，同时可写才授予写位。
  static mode_t permissions(const meta::Acl &acl) {
    const auto perm = acl.perm.toUnderType();
    // 只合成读写位，不把目录的执行位和特殊模式位带到控制文件上。
    mode_t mode = 0;
    // 依次计算属主、所属组和其他用户的权限，各组互不借用。
    for (int shift : {6, 3, 0}) {
      const auto bits = (perm >> shift) & 07;
      // 允许按名称搜索目录即可读取对象，无需列目录权限。
      if (bits & 01) mode |= 04 << shift;          // EXEC: read blobs
      // 只有同组同时具备写入和搜索权限才可提交修改。
      if ((bits & 03) == 03) mode |= 02 << shift;  // WRITE | EXEC: put and delete
    }
    // 返回合并后的访问位，文件类型由属性构造处补上。
    return mode;
  }
};

}  // namespace hf3fs::fuse
