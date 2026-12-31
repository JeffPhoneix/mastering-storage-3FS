#pragma once

#include <folly/Synchronized.h>
#include <unordered_map>

#include "fuse/virt/VirtNode.h"

namespace hf3fs::fuse {

// a path on this mount resolved against the meta service: the server-side
// parent dir inode + the final component's name
// 把挂载内路径拆成服务端可寻址的父 inode 和最后一级名称。
struct NameInode {
  // 待操作的末级名字，交给 remove 或移动命令作为源名称。
  std::string name;
  // 父路径的查询结果，调用方用其编号定位目录项。
  meta::Inode inode;
};

#ifndef FUSE_READ_ONLY
// resolve an absolute path on this mount (under the mount point or the
// remount prefix) to its server-side parent dir + entry name. shared by
// rm-rf and the mv: symlink command in AsyncFuse.cc
// 可写构建中供删除和移动命令共用，返回路径校验或父目录查询错误。
CoTask<Result<NameInode>> extractServerDirPath(const char *link, const meta::UserInfo &userInfo);
#endif

// /3fs-virt/rm-rf for removing dirs directly without removing dir entries first
// 接收链接和移入两种递归删除命令，仅链接命令需要临时应答属性。
class RmRfNode : public VirtNode {
 public:
  // 查询固定目录或结果表中仍有记录的临时链接。
  CoTryTask<VirtAttrs> getattr(meta::InodeId ino, const meta::UserInfo &ui) override;
  // 按链接目标解析待删路径，成功时预记临时链接的查询引用。
  CoTryTask<VirtAttrs> symlink(meta::InodeId parent,
                               const std::string &link,
                               const std::string &name,
                               const meta::UserInfo &userInfo,
                               const VirtCaller &caller) override;
  // handleRename 已排除只读用户、被接管的源目录和非零标志，目标名只供上层清理缓存。
  CoTryTask<void> renameInto(meta::InodeId srcParent,
                             const std::string &srcName,
                             const std::string &dstName,
                             const meta::UserInfo &userInfo) override;
  // 按内核归还次数扣减同一编号的临时结果引用。
  CoTask<void> forget(meta::InodeId ino, uint64_t n) override;
  // 提示 AsyncFuse 在回复后异步失效命令目录中的名称。
  bool isRmRf() const override { return true; }

 private:
  // The one-shot reply symlinks handed to the kernel, kept until the kernel
  // forgets them: their link text exists nowhere else (the id only encodes
  // the removed entry's parent), so a getattr/readlink arriving while the
  // kernel still holds the inode is answered from here. Ids collide for
  // removals under the same parent dir, so entries carry the kernel's
  // lookup count and the latest link text wins. The mv: reply symlink from
  // the normal-parent path is deliberately not recorded (its forgets fall
  // through the clamp below), matching its long-standing throwaway behavior.
  // 同一源父目录的多次删除共用一个临时编号和计数。
  struct OneShot {
    // 保留最后一次在写锁内登记的目标，并发命令的应答次序可能不同。
    VirtAttrs attrs;
    // 累计尚未由 forget 结算的引用数，初建为零。
    uint64_t nlookup{0};
  };
  // 读锁保护属性复制，写锁把结果替换、计数变更与删除互斥起来。
  folly::Synchronized<std::unordered_map<meta::InodeId, OneShot>> oneShots_;
};
}  // namespace hf3fs::fuse
