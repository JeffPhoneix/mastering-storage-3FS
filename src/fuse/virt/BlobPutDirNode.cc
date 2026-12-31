#include "fuse/virt/BlobPutDirNode.h"

#include "fuse/virt/BlobDirNode.h"

namespace hf3fs::fuse {
// 将入口下的文件名解释成真实对象目录中的发布目标。
CoTryTask<std::pair<VirtAttrs, std::unique_ptr<VirtFileHandle>>>
BlobPutDirNode::createSession(const meta::Inode &dir, const std::string &name, int flags, const meta::UserInfo &ui) {
  // 原子写无需指定截断标志，指定 O_EXCL 时仍在提交索引时裁决同名冲突。
  co_return co_await BlobDirNode::createPut(dir, name, flags, ui, BlobPutContext::Origin::AtomicPut);
}
}  // namespace hf3fs::fuse
