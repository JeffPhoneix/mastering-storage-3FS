#pragma once
#include <algorithm>
#include <folly/experimental/coro/SharedMutex.h>
#include <folly/small_vector.h>
#include <mutex>
#include <utility>

#include "common/utils/Coroutine.h"
#include "fbs/meta/Common.h"

namespace hf3fs::fuse {
// Lock order: IO gate -> write buffer -> meta-client lease state.
// A writer owns a shared lock until storage completion and local hint publication.
// 每个 RcInode 用这把进程内锁协调本挂载的写入、截断及与截断重叠后的重读。
class InodeIoGate {
 public:
  // 写操作共享持锁，允许并发写入，同时阻止截断插入存储操作与本地长度更新之间。
  using WriteLock = folly::coro::SharedLock<folly::coro::SharedMutexFair>;
  // 截断独占持锁，须等同一 inode 上已取得共享锁的操作退出。
  using TruncateLock = std::unique_lock<folly::coro::SharedMutexFair>;
  // 批次按 inode 编号携带借用的锁地址，IoRing 持有对应 inode 以维持地址有效。
  using Gates = folly::small_vector<std::pair<meta::InodeId, InodeIoGate *>, 4>;
  // 批量返回可移动的持锁对象，调用方清空容器或离开作用域时释放这些共享锁。
  using WriteLocks = folly::small_vector<WriteLock, 4>;
  // 共享与独占申请在此排队，需先取得此锁再进入写缓冲和租约相关的临界区。
  folly::coro::SharedMutexFair mutex;
  // The caller supplies one gate per inode. Only this small, deduplicated list is sorted.
  // 为批量写或慢路径重读取得整组共享锁，调用方须先按 inode 去重。
  static CoTask<WriteLocks> lockWrites(Gates gates) {
    // 按编号统一获取顺序，避免不同批次在有独占请求排队时相互等待。
    std::sort(gates.begin(), gates.end(), [](const auto &lhs, const auto &rhs) { return lhs.first < rhs.first; });
    // 跨协程挂起点保存已取得的锁，等待下一个 inode 时前面的锁仍有效。
    WriteLocks locks;
    // 按去重后的 inode 数预留空间，同一文件的多个请求共用一个锁对象。
    locks.reserve(gates.size());
    // One lock per inode and a stable order avoid recursive reader acquisition
    // behind a waiting writer and cycles between multi-inode IO Ring batches.
    // 逐个等待共享锁，重复申请同一把锁可能排在等本批释放的独占请求之后。
    for (auto &[id, gate] : gates) locks.push_back(co_await gate->mutex.co_scoped_lock_shared());
    // 把解锁责任移交给批次，写路径在完成各项 finishWrite 后才清空锁集合。
    co_return locks;
  }
};
}  // namespace hf3fs::fuse
