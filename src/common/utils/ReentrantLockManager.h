#pragma once

#include <condition_variable>
#include <folly/Hash.h>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <vector>

#include "common/utils/RobinHood.h"

namespace hf3fs {

// 按编号计数，不识别持锁线程，持写锁再阻塞取同键锁或持读锁直接升级都会等自己。
class ReentrantLockManager {
  // 守卫用空、读、写三态决定退出时应执行哪种归还操作。
  enum class LockType { NONE, READ, WRITE };

 public:
  // 首次使用前传入非零分片数，仍有持有者或等待者时不能重建分片。
  void init(uint32_t shardsNum = 4099u);

  // 每个有效守卫对应一次成功申请，转移后仅接收方负责归还。
  class LockGuard {
   public:
    // 默认空守卫可先占位，稍后再接收申请结果。
    LockGuard() = default;
    // 记录已取得的模式及所属管理器和编号，构造本身不修改计数。
    LockGuard(ReentrantLockManager *locker, uint64_t id, LockType type);
    // 复制会产生两个指向同一次申请的释放者。
    LockGuard(const LockGuard &) = delete;
    // 移动后源守卫成为空态，可安全析构。
    LockGuard(LockGuard &&o);
    // 作用域结束时归还尚未显式释放的读权或写权。
    ~LockGuard() { unlock(); }
    // 允许提前结束临界区，释放后再次调用不再改变状态。
    void unlock();
    // 尝试申请的调用者据此区分成功与空守卫。
    bool locked() const { return type_ != LockType::NONE; }
    // 判断当前守卫是否承担一份共享读计数。
    bool readLocked() const { return type_ == LockType::READ; }
    // 判断当前守卫是否持有该编号的独占写权。
    bool writeLocked() const { return type_ == LockType::WRITE; }
    // 接收另一份申请之前先归还自身原有的锁。
    LockGuard &operator=(LockGuard &&o);

   private:
    // 借用管理器完成归还，有效守卫不能超过它的生命周期。
    ReentrantLockManager *locker_ = nullptr;
    // 释放时用原编号重新定位分片，零本身不表示申请失败。
    uint64_t id_ = 0;
    // 仅模式决定是否需要解锁，移动或释放后恢复为空态。
    LockType type_ = LockType::NONE;
  };

  // 等到没有写者持有或等候时取得一份读权。
  LockGuard readLock(uint64_t id);
  // 取得分片互斥量后，若同编号有写者持有或等待就返回空守卫。
  LockGuard tryReadLock(uint64_t id);
  // 按编号归还一份读权，须避免与同一守卫的析构重复归还。
  void readUnlock(uint64_t id);
  // 阻塞到该编号无人持有，等待期间阻止后来的读者加入。
  LockGuard writeLock(uint64_t id);
  // 只检查当前占用状态，不等待已有读者或写者退出。
  LockGuard tryWriteLock(uint64_t id);
  // 释放独占权时优先通知写者，无写者等待才通知读者。
  void writeUnlock(uint64_t id);

 private:
  // 单个编号的状态由所属分片互斥量保护，等待期间也要保留记录。
  struct Status {
    // 零为空闲，正数为并发读者数，正常写入期间为负一。
    int currentLock = 0;  // positive for read locked, negative for write locked.
    // 已登记且尚未通过读条件的线程数，防止等待期间记录被主动清除。
    int waitingReadLock = 0;
    // 等待写入的线程数，只要非零就不再接纳新的读者。
    int waitingWriteLock = 0;

    // 持有和两类等待全部结束后才允许从表中删除该编号。
    bool readyToErase() const { return currentLock == 0 && waitingReadLock == 0 && waitingWriteLock == 0; }
    // 等待写者挡住所有新读申请，原读者若再阻塞取读锁，就会与写者互等。
    bool readyToReadLock() const { return currentLock >= 0 && waitingWriteLock == 0; }
    // 每次授予读权都新增一份需要单独释放的计数。
    void readLock() { ++currentLock; }
    // 最后一份读权归还后写者才有机会进入。
    void readUnlock() { --currentLock; }
    // 这里只判断读者是否值得唤醒，调用处先判断写者且醒后仍须复查。
    bool wakeUpWaitingReadLock() { return currentLock >= 0 && waitingReadLock > 0; }
    // 写入要求完全空闲，条件中没有按写者到达次序排序。
    bool readyToWriteLock() const { return currentLock == 0; }
    // 从空闲减到负一，后续读写检查都将失败。
    void writeLock() { --currentLock; }
    // 从独占恢复为零，后续通知由解锁路径选择。
    void writeUnlock() { ++currentLock; }
    // 最后一名持有者退出且有人等写时需要通知写条件变量。
    bool wakeUpWaitingWriteLock() { return currentLock == 0 && waitingWriteLock > 0; }
  };
  // 分片共享一对条件变量，各编号独立判断自己的读写条件。
  struct Shard {
    // 串行化状态表增删、计数变更和等待登记，不跨业务临界区持有。
    std::mutex mutex;
    // 不同编号的读者共用通知，醒来后只检查各自编号。
    std::condition_variable readCond;
    // 写者收到广播还须重新竞争分片锁并检查是否空闲。
    std::condition_variable writeCond;
    // 以完整编号索引占用和等待计数，哈希同片不会合并读写权。
    robin_hood::unordered_map<uint64_t, Status> map;
  };
  // 将编号混合后对初始化时指定的分片数取模，申请和归还走同一路径。
  Shard &getShard(uint64_t id) { return shards_[folly::hash::twang_32from64(id) % shardsNum_]; }

 private:
  // 调用初始化后才有有效除数，必须与数组长度一致。
  uint32_t shardsNum_;
  // 数组持有锁、条件变量和状态表，销毁前须结束所有等待。
  std::unique_ptr<Shard[]> shards_;
};

}  // namespace hf3fs
