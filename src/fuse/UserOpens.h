#pragma once

#include <algorithm>
#include <fcntl.h>
#include <folly/Synchronized.h>
#include <folly/small_vector.h>
#include <memory>

#include "fbs/meta/Common.h"

namespace hf3fs::fuse {

// The opens of one file through this mount, by user. A usrbio ring names its files by inode id
// rather than through a file descriptor, so the kernel checks nothing for it: IoRing::process()
// asks here whether the ring's user holds the file open for the IO.
// usrbio 按编号提交请求，普通文件在自身的 RcInode 上登记，Blob 控制文件则在对应目录的 RcInode 上登记。
class UserOpens {
 public:
  // Counts an open with `flags` by `uid` until the returned guard, which must not outlive this,
  // is destroyed.
  // 为一次打开登记用户和访问模式，返回由文件句柄保存的共享清理凭据。
  std::shared_ptr<void> open(meta::Uid uid, int flags) {
    // 先增加对应方向的计数，让后续队列检查能够看到这次打开。
    count(uid, flags, 1);
    // 空指针仍有共享控制块，最后一份销毁时通过 this 扣回计数，句柄须先销毁 userOpen 再释放所属节点。
    return std::shared_ptr<void>(nullptr, [this, uid, flags](void *) { count(uid, flags, -1); });
  }

  // Whether `uid` holds an open that reads (or else writes) the file.
  // read 为真查读资格，否则查写资格，Blob 请求缺少对应登记就返回 kNoPermission，通过后还要检查目录权限。
  bool allows(meta::Uid uid, bool read) const {
    // 读锁覆盖查找与计数判断，返回后不再阻止其他线程关闭文件。
    auto opens = opens_.rlock();
    // 只检查提交队列所属用户的记录，不能借用其他用户在同一文件上的打开权限。
    auto it = std::find_if(opens->begin(), opens->end(), [&](const Open &open) { return open.uid == uid; });
    // 普通文件未通过检查时，IoRing 仅在 usrbio_enforce_access 开启时拒绝该项，否则记录告警后继续。
    return it != opens->end() && (read ? it->readers : it->writers) > 0;
  }

 private:
  // 同一用户的多个句柄合并计数，关掉其中一个不会撤销其他句柄的访问能力。
  struct Open {
    // 打开时的用户编号，也是队列检查时的匹配键。
    meta::Uid uid;
    // 仍持有的只读和读写打开总数，零表示没有可读句柄。
    int readers = 0;
    // 仍持有的只写和读写打开总数，零表示没有可写句柄。
    int writers = 0;
  };

  // 打开时传入正一，最后一份清理凭据销毁时传入负一，以原模式对称更新。
  void count(meta::Uid uid, int flags, int n) {
    // 只保留访问模式位，追加、截断等标志不改变读写计数的归类。
    const auto access = flags & O_ACCMODE;
    // 独占锁覆盖查找、增删及双向计数变化，读者不会看到读写句柄只更新一半。
    auto opens = opens_.wlock();
    // 在写锁下重新按用户定位，避免沿用其他操作扩容或删除前的迭代器。
    auto it = std::find_if(opens->begin(), opens->end(), [&](const Open &open) { return open.uid == uid; });
    // 首次遇到该用户时插入两个计数均为零的记录，并使用插入返回的新位置。
    if (it == opens->end()) it = opens->insert(it, Open{uid});
    // 只读和读写句柄都贡献一份读资格，关闭时按相同条件撤销。
    if (access == O_RDONLY || access == O_RDWR) it->readers += n;
    // 单独判断写资格，使读写句柄同时计入两个方向。
    if (access == O_WRONLY || access == O_RDWR) it->writers += n;
    // 两个方向都归零才移除用户，避免关闭最后一个读句柄时误删仍有效的写资格。
    if (!it->readers && !it->writers) opens->erase(it);
  }

  // 每个 inode 独立保护用户列表，内联容纳一条记录，多用户同时打开时再扩容。
  folly::Synchronized<folly::small_vector<Open, 1>> opens_;
};

}  // namespace hf3fs::fuse
