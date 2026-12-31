#pragma once

#include <folly/concurrency/AtomicSharedPtr.h>
#include <folly/experimental/coro/Mutex.h>
#include <folly/hash/Hash.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <mutex>
#include <shared_mutex>

#include "common/utils/Coroutine.h"
#include "common/utils/FairSharedMutex.h"
#include "common/utils/RobinHood.h"

namespace hf3fs {

// 无键时为诊断信息提供空串，递归模板也可在参数耗尽时匹配此重载。
template <typename Hash>
inline std::string hashKeyToString(const Hash &) noexcept {
  return "";
}

// 将组合键和桶号拼成等待日志中的标识，便于区分哈希到同一桶的不同请求。
template <typename Hash, typename T, typename... Ts>
std::string hashKeyToString(const Hash &h, const T &t, const Ts &...ts) {
  // 最后一个键分量后附十六进制桶号，避免每层递归都重复输出。
  if (sizeof...(ts) == 0) return fmt::format("{}#{:#x}", t, h);
  // 按传入顺序用斜杠连接余下分量，所有层共用同一桶号。
  return fmt::format("{}/{}", t, hashKeyToString(h, ts...));
}

// 用固定数量的互斥量保护哈希桶，落入同一桶的不同键也会相互制约。
template <class Mutex = std::mutex>
class LockManager {
 public:
  // 调用方须提供非零桶数，用户缓存用相同数量分配数据桶。
  LockManager(uint32_t numBuckets = 4099u)
      // 固定取模范围，保证管理器存续期间同一组键映射不变。
      : numBuckets_(numBuckets),
        // 一次分配所有锁，返回给调用者的锁对象会引用数组中的元素。
        mutexes_(std::make_unique<Mutex[]>(numBuckets)),
        // 每个桶另存一份可供竞争方读取的诊断标识。
        owners_(numBuckets) {
    // 首次记录持有者之前也提供可解引用的字符串。
    for (auto &owner : owners_) owner = std::make_shared<std::string>("(unknown)");
  }

  // 独占组合键所在桶，用户缓存查找时也需在锁内删除过期条目。
  auto lock(auto &&...args) { return std::unique_lock{mutexes_[idx(args...)]}; }
  // 不等待忙桶，返回的独占锁须检查持有状态后才能访问数据。
  auto try_lock(auto &&...args) { return std::unique_lock{mutexes_[idx(args...)], std::try_to_lock}; }

  // 需要支持共享模式的互斥量，允许同桶只读访问并行。
  auto lock_shared(auto &&...args) { return std::shared_lock{mutexes_[idx(args...)]}; }
  // 尝试加入同桶读者，失败时返回未持有的共享锁。
  auto try_lock_shared(auto &&...args) { return std::shared_lock{mutexes_[idx(args...)], std::try_to_lock}; }

  // 候选块收集先等 UUID 所在桶的锁，拿到锁后才用剩余时间申请块并发名额。
  auto co_scoped_lock(auto &&...args) { return mutexes_[idx(args...)].co_scoped_lock(); }

  // 协程申请独占桶并在竞争时记录诊断信息，引用参数要能跨越挂起点。
  CoTask<std::unique_lock<folly::coro::Mutex>> co_scoped_lock_log_owner(auto &&...args) {
    // 只计算一次下标，让锁与日志始终对应同一桶。
    auto index = idx(args...);
    // 直接引用桶内协程互斥量，等待期间管理器不能销毁。
    auto &mutex = mutexes_[index];
    // 等待者尚未持有桶锁，需通过原子指针读取诊断字符串。
    auto &owner = owners_[index];

    // 先尝试立即获得所有权，无竞争时省去挂起路径。
    std::unique_lock<folly::coro::Mutex> lock{mutex, std::try_to_lock};

    // 快速尝试失败才读取上次记录的键并排队。
    if (!lock) {
      // 该快照可能滞后于实际解锁，只用于定位竞争。
      XLOGF(DBG3, "Key {} is waiting on mutex #{} ownerd by {}", hashKeyToString(index, args...), index, *owner.load());
      // 恢复时返回的临时锁已经拥有该桶。
      auto waitLock = co_await mutex.co_scoped_lock();
      // 把所有权转入统一的返回对象，避免离开分支就释放桶锁。
      lock.swap(waitLock);
      XLOGF(DBG3, "Key {} just got a lock on mutex #{}", hashKeyToString(index, args...), index);
    }

    // 仅调试日志开启时更新标识，普通解锁不会清除该快照。
    if (XLOG_IS_ON(DBG3)) owner = std::make_shared<std::string>(hashKeyToString(index, args...));

    // 由调用协程决定临界区终点，返回时仍持有锁。
    co_return lock;
  }

  // 直接独占合法下标对应的桶，供用户缓存逐桶清理时跳过哈希。
  auto lock_at(uint64_t index) { return std::unique_lock{mutexes_[index]}; }
  // 按下标尝试独占，调用者负责检查范围和是否获锁。
  auto try_lock_at(uint64_t index) { return std::unique_lock{mutexes_[index], std::try_to_lock}; }

  // 按既有桶号共享访问，不能再将该桶号当作键重新哈希。
  auto lock_shared_at(uint64_t index) { return std::shared_lock{mutexes_[index]}; }
  // 扫描已知下标时可借返回锁的持有状态判断能否立即读取。
  auto try_lock_shared_at(uint64_t index) { return std::shared_lock{mutexes_[index], std::try_to_lock}; }

  // 等待指定下标的协程锁，调用方须保证下标小于桶数。
  auto co_scoped_lock_at(uint64_t index) { return mutexes_[index].co_scoped_lock(); }

  // 数据分桶和加锁共用此映射，键分量及顺序必须一致。
  uint64_t idx(auto &&...args) const {
    // 未传键时所有这类调用共用一个固定桶。
    if constexpr (sizeof...(args) == 0) {
      // 即使没有键，实际取锁仍要求第零桶存在。
      return 0;
    } else {
      // 不同键取模后可能共用一把锁，持有独占锁时再按另一个键取锁也可能等到自己。
      return folly::hash::hash_combine(args...) % numBuckets_;
    }
  }

  // 返回逐桶遍历的排他上界，单次加锁不覆盖其他桶。
  uint32_t numBuckets() const { return numBuckets_; }

 private:
  // 构造时确定的桶数同时约束锁数组和诊断表。
  uint32_t numBuckets_{};
  // 数组拥有真实互斥量，所有借用这些锁的守卫须先于管理器退出。
  std::unique_ptr<Mutex[]> mutexes_;
  // 以桶号索引最近记录的键，原子替换使未获锁的线程也能读取快照。
  std::vector<folly::atomic_shared_ptr<std::string>> owners_;
};

// 用户缓存使用普通线程互斥量串行化同桶查询、替换和删除。
using UniqueLockManager = LockManager<std::mutex>;
// 共享版本选择写优先的读写锁，支持同桶并发读取。
using SharedLockManager = LockManager<FairSharedMutex>;
// 协程版本在竞争时可挂起当前任务，供候选块收集等路径使用。
using CoUniqueLockManager = LockManager<folly::coro::Mutex>;

}  // namespace hf3fs
