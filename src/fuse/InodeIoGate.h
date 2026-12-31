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
// 同一 RcInode 的写入与截断通过此锁互斥，直接读先看截断序号，遇到截断才取共享锁。
class InodeIoGate {
 public:
  // 写操作共享持锁，允许并发写入，同时阻止截断插入存储操作与本地长度更新之间。
  using WriteLock = folly::coro::SharedLock<folly::coro::SharedMutexFair>;
  // 截断从刷写缓冲到发布新长度都独占此锁，同步或关闭需要从存储确定长度时也用独占模式。
  using TruncateLock = std::unique_lock<folly::coro::SharedMutexFair>;
  // 批次按 inode 编号携带借用的锁地址，IoRing 持有对应 inode 以维持地址有效。
  using Gates = folly::small_vector<std::pair<meta::InodeId, InodeIoGate *>, 4>;
  // 批量返回可移动的持锁对象，调用方清空容器或离开作用域时释放这些共享锁。
  using WriteLocks = folly::small_vector<WriteLock, 4>;
  // 共享与独占申请在此排队，需先取得此锁再进入写缓冲和租约相关的临界区。
  folly::coro::SharedMutexFair mutex;
  // The caller supplies one gate per inode. Only this small, deduplicated list is sorted.
  // IoRing 按 inode 去重后批量取锁，读前截断序号为奇数的项在锁内首读，读中序号改变的项在锁内重读。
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
    // 写批次等所有已领写凭据的项完成 finishWrite 才解锁，慢读批次则持锁到各项返回长度确定。
    co_return locks;
  }
};
}  // namespace hf3fs::fuse
