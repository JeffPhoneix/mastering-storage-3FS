#pragma once

#include "fuse/BlobDir.h"

namespace hf3fs::fuse {

// Common directory lifecycle for blob operation portals. Child LOOKUP remains
// ENOENT; CREATE returns a private file served by the concrete operation node.
// 写入和删除入口各自保存真实目录快照，查找子项始终返回不存在，只有创建才分配私有句柄。
class BlobPortalDirNode : public VirtNode {
 public:
  // 用操作标签隔离同一真实目录下的写入入口和删除入口。
  explicit BlobPortalDirNode(meta::InodeId::VirtTag tag)
      : dirs_(tag) {}
  // 为这次路径查找保留一份引用，返回内核可见的目录属性。
  VirtAttrs bind(const meta::Inode &dir);
  // 将真实目录号编码到入口编号中，供权限变动时定位缓存。
  meta::InodeId vino(meta::InodeId dir) const { return dirs_.vino(dir); }
  // 过滤较早发起的查询回包，仅在权限改变并替换快照时通知调用方刷新入口属性。
  bool updateAcl(const meta::Inode &dir, SteadyTime requestedAt) { return dirs_.updateAcl(dir, requestedAt); }
  // 查询入口属性时还要确认背后的真实目录存活。
  CoTryTask<VirtAttrs> getattr(meta::InodeId ino, const meta::UserInfo &ui) override;
  // 校验列目录权限后返回空集合，隐藏其他调用者的会话。
  CoTryTask<VirtEntries> list(meta::InodeId ino, const meta::UserInfo &ui) override;
  // 统一完成父目录检查，再由具体入口选择会话类型。
  CoTryTask<std::pair<VirtAttrs, std::unique_ptr<VirtFileHandle>>> create(meta::InodeId parent,
                                                                          const std::string &name,
                                                                          mode_t mode,
                                                                          int flags,
                                                                          const meta::UserInfo &ui) final;
  // 按内核归还的查找次数扣减引用，打开的目录仍可持有快照。
  CoTask<void> forget(meta::InodeId ino, uint64_t n) override;
  // 为目录句柄单独保留绑定，允许路径引用先被遗忘。
  CoTask<void> opendir(DirHandle &dh) override;
  // 关闭目录时只归还该句柄取得的一份引用。
  CoTask<void> releasedir(DirHandle &dh) override;

 protected:
  // 派生类用真实目录和目标名创建会话，自行校验操作权限与打开标志。
  virtual CoTryTask<std::pair<VirtAttrs, std::unique_ptr<VirtFileHandle>>> createSession(const meta::Inode &dir,
                                                                                         const std::string &name,
                                                                                         int flags,
                                                                                         const meta::UserInfo &ui) = 0;

 private:
  // 返回跨协程等待仍有效的只读快照，入口消失时报告找不到。
  CoTryTask<std::shared_ptr<const meta::Inode>> directory(meta::InodeId ino, const meta::UserInfo &ui);
  // 用真实目录的属主和权限合成入口属性，编号使用本入口的标签。
  VirtAttrs directoryAttrs(const meta::Inode &dir) const;
  // 每个入口按虚拟目录号保存快照及查找和打开引用的合计数。
  BlobPortalTable dirs_;
};
}  // namespace hf3fs::fuse
