#pragma once

#include "fuse/virt/BlobPortalDirNode.h"

namespace hf3fs::fuse {

// 原子写目录只接管创建动作，后续数据和同步请求由对象文件节点接管。
class BlobPutDirNode : public BlobPortalDirNode {
 public:
  // 真实目录查找优先识别这个保留名，普通对象列表不枚举它。
  static constexpr std::string_view kName = ".hf3fs_put";
  // 入口使用专属目录标签，创建出的私有文件仍使用对象条目标签。
  BlobPutDirNode()
      : BlobPortalDirNode(meta::InodeId::VirtTag::kBlobAtomicPut) {}

 private:
  // 只有显式同步才发起提交，写入后由所有者先关闭则中止，未写入时关闭刷新不发布空对象。
  CoTryTask<std::pair<VirtAttrs, std::unique_ptr<VirtFileHandle>>> createSession(const meta::Inode &dir,
                                                                                 const std::string &name,
                                                                                 int flags,
                                                                                 const meta::UserInfo &ui) override;
};
}  // namespace hf3fs::fuse
