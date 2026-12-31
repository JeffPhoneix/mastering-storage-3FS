#pragma once

#include "fuse/virt/BlobPortalDirNode.h"

namespace hf3fs::fuse {

// CREATE allocates a private session; only its first FSYNC attempts deletion.
// 删除入口和私有会话共用一个标签，靠载荷中的标志位区分。
class BlobDeleteNode : public BlobPortalDirNode {
 public:
  // 查找这个保留名只取得操作目录，目标名由后续创建请求提供。
  static constexpr std::string_view kName = ".hf3fs_delete";
  // 指定删除标签，让目录和会话的请求都回到本节点。
  BlobDeleteNode()
      : BlobPortalDirNode(meta::InodeId::VirtTag::kBlobDelete) {}
  // 入口属性随目录更新，会话属性取自创建时保存的快照。
  CoTryTask<VirtAttrs> getattr(meta::InodeId ino, const meta::UserInfo &ui) override;
  // 关闭不触发删除，显式同步通过只读预检后只提交一次，失败也会重放。
  CoTryTask<void> sync(VirtFileHandle &fh, bool isFsync, uint64_t lockOwner) override;
  // 归还打开引用，未同步的会话也不会在此补删。
  CoTask<void> release(meta::InodeId ino, VirtFileHandle &fh) override;
  // 区分入口和会话，向各自的表归还内核查找引用。
  CoTask<void> forget(meta::InodeId ino, uint64_t n) override;

 private:
  // 校验写权限并分配独立编号，同名请求各自持有删除结果。
  CoTryTask<std::pair<VirtAttrs, std::unique_ptr<VirtFileHandle>>> createSession(const meta::Inode &dir,
                                                                                 const std::string &name,
                                                                                 int flags,
                                                                                 const meta::UserInfo &ui) override;
  // 按名删除，目标缺失也算成功，返回前等待真实目录项的通知调用结束。
  CoTryTask<void> commit(BlobDeleteFileHandle &fh);
  // 按会话编号保存删除目标，打开引用与查找引用都归还后移除。
  BlobDeleteSessionTable entries_;
};
}  // namespace hf3fs::fuse
