#include "common/utils/ReentrantLockManager.h"

#include <chrono>
#include <utility>

#include "common/monitor/Recorder.h"

namespace hf3fs {
namespace {
// 读申请总耗时涵盖取得分片锁和等待同编号写者的时间。
monitor::LatencyRecorder readLockLatency("common_read_lock_latency");
// 写申请总耗时截至返回守卫，不包含之后的业务临界区。
monitor::LatencyRecorder writeLockLatency("common_write_lock_latency");
// 仅进入读条件等待的申请才贡献这一项样本。
monitor::LatencyRecorder readLockWaitingLatency("common_read_lock_waiting_latency");
// 单独统计写者登记等待到重新获准进入的时长。
monitor::LatencyRecorder writeLockWaitingLatency("common_write_lock_waiting_latency");
// 读侧按广播次数计数，一次广播可能唤醒多名线程。
monitor::CountRecorder wakeUpWaitingReadLockTimes("common_wakeup_waiting_read_lock");
// 读者或写者释放后通知写侧都累计到这里。
monitor::CountRecorder wakeUpWaitingWriteLockTimes("common_wakeup_waiting_write_lock");
}  // namespace

// 在任何申请之前建立固定分片，重复初始化会替换原有状态表。
void ReentrantLockManager::init(uint32_t shardsNum) {
  // 取模定位依赖非零分片数，后续访问不再校验。
  shardsNum_ = shardsNum;
  // 每片独立拥有互斥量和读写条件变量，初始没有活跃编号。
  shards_ = std::make_unique<Shard[]>(shardsNum);
}

// 将申请结果封装为守卫，尝试失败时也可携带编号但模式为空。
ReentrantLockManager::LockGuard::LockGuard(ReentrantLockManager *locker, uint64_t id, LockType type)
    // 只借用管理器，释放时由它重新定位状态表。
    : locker_(locker),
      // 保存完整编号以区分映射到同一分片的请求。
      id_(id),
      // 以实际授予的模式选择将来的释放路径。
      type_(type) {}

// 转交同一份读写权，无需再次修改分片内的占用计数。
ReentrantLockManager::LockGuard::LockGuard(LockGuard &&o)
    : locker_(o.locker_),
      id_(o.id_),
      // 取出原模式的同时清空源守卫，避免其析构时重复归还。
      type_(std::exchange(o.type_, LockType::NONE)) {}

// 将守卫的单次释放责任分派到对应编号的读写路径。
void ReentrantLockManager::LockGuard::unlock() {
  // 只看模式即可处理默认构造、申请失败和移走后的对象。
  switch (type_) {
    // 空态无需解引用可能为空的管理器指针。
    case LockType::NONE:
      break;
    // 读守卫只代表本次申请的一份共享权。
    case LockType::READ:
      // 扣除一名读者，最后退出者可能触发写侧广播。
      locker_->readUnlock(id_);
      // 标为已归还，使显式释放后的析构不再扣减。
      type_ = LockType::NONE;
      break;
    // 写守卫退出时需要重新选择下一批可进入的请求。
    case LockType::WRITE:
      // 恢复空闲状态并按写优先顺序通知等待方。
      locker_->writeUnlock(id_);
      // 消除本守卫再次释放独占权的可能。
      type_ = LockType::NONE;
      break;
  }
}

// 移动赋值要同时处理目标原有的锁与源对象交出的锁。
ReentrantLockManager::LockGuard &ReentrantLockManager::LockGuard::operator=(LockGuard &&o) {
  // 自移动时保留现有权利，避免先解锁再接收空态。
  if (std::addressof(o) != this) {
    // 覆盖定位信息前先归还原编号对应的读写权。
    unlock();
    // 新的锁可能来自另一管理器，归还路径也随之改变。
    locker_ = o.locker_;
    // 后续释放改用源守卫的编号。
    id_ = o.id_;
    // 最后接收模式并撤销源守卫的释放责任。
    type_ = std::exchange(o.type_, LockType::NONE);
  }
  // 返回接收方本身，后续状态查询反映移入的锁。
  return *this;
}

// 同一编号允许多个读者并行，已登记的写者会挡住后来的读申请。
ReentrantLockManager::LockGuard ReentrantLockManager::readLock(uint64_t id) {
  // 在定位分片前开始计时，退出函数时统一记录读申请耗时。
  auto guard = folly::makeGuard(
      [now = std::chrono::steady_clock::now()] { readLockLatency.addSample(std::chrono::steady_clock::now() - now); });

  // 用编号选取共享状态表及其配套条件变量。
  auto &shard = getShard(id);
  // 将条件检查与读者登记放在同一临界区，避免漏掉写者释放通知。
  auto lock = std::unique_lock(shard.mutex);
  // 首次访问按零值建项，当前引用指向表内的读写状态。
  auto &status = shard.map[id];

  // 写者持有或等待时，都要等到读条件重新成立。
  if (!status.readyToReadLock()) {
    // 单独计量条件等待，排除之前竞争分片互斥量的耗时。
    auto start = std::chrono::steady_clock::now();
    // 在释放分片锁前登记等待读者，防止解锁方把记录当作空闲项删除。
    ++status.waitingReadLock;
    // 等待时释放分片锁，每次醒来重新加锁并按编号过滤无关广播。
    shard.readCond.wait(lock, [&] { return shard.map[id].readyToReadLock(); });
    // 这里沿用等待前的引用，若同片其他键使表项搬移，引用可能已失效。
    --status.waitingReadLock;
    // 从登记前计到通过读条件并撤销登记，包含睡眠和重新竞争分片锁的时间。
    auto elapsed = std::chrono::steady_clock::now() - start;
    // 仅慢路径上报读等待样本。
    readLockWaitingLatency.addSample(elapsed);
  }
  // 仍在分片锁内把本次申请计入在读人数，避免写者抢先进入。
  status.readLock();
  // 返回后由守卫维持读权，分片互斥量随局部锁析构释放。
  return LockGuard(this, id, LockType::READ);
}

// 尝试读仍需取得分片互斥量，但不在读条件变量上等待。
ReentrantLockManager::LockGuard ReentrantLockManager::tryReadLock(uint64_t id) {
  // 与阻塞读路径使用同一编号映射。
  auto &shard = getShard(id);
  // 防止条件检查成功后、计入读者前有写者改变状态。
  auto lock = std::unique_lock(shard.mutex);
  // 尚无记录的编号从空闲状态开始判定。
  auto &status = shard.map[id];

  // 即使仅尝试也不能越过已经等待的写者。
  if (status.readyToReadLock()) {
    // 成功时增加读计数，其他读者仍可按条件进入。
    status.readLock();
    // 交给调用者一份需要归还的读权。
    return LockGuard(this, id, LockType::READ);
  }
  // 冲突时不增加等待人数，空守卫析构也不会发出通知。
  return LockGuard(this, id, LockType::NONE);
}

// 每名读者退出时检查本次是否已经腾空该编号。
void ReentrantLockManager::readUnlock(uint64_t id) {
  // 按原编号找到申请时使用的读写状态表。
  auto &shard = getShard(id);
  // 与新申请互斥，确保减计数和决定通知之间状态不变。
  auto lock = std::unique_lock(shard.mutex);
  // 调用方须配对归还，缺失编号会由下标访问新建零值项。
  auto &status = shard.map[id];

  // 只撤销当前守卫登记的那一份共享权。
  status.readUnlock();
  // 合法归还不能让读者计数变负，否则会被解释成独占状态。
  assert(status.currentLock >= 0);
  // 没有持有者也没有等待者时可以直接回收。
  if (status.readyToErase()) {
    // 删除本编号，保留同片其他编号的活动记录。
    shard.map.erase(id);
  // 尚有等待写者时，仅最后一位读者负责通知。
  } else if (status.wakeUpWaitingWriteLock()) {
    // 同片多个编号共用写条件，需广播让目标编号的写者也能复查。
    shard.writeCond.notify_all();
    // 记录本次通知，实际取得写权的线程还要通过谓词检查。
    wakeUpWaitingWriteLockTimes.addSample(1);
  }
}

// 写入前等待当前所有读者或独占写者退出。
ReentrantLockManager::LockGuard ReentrantLockManager::writeLock(uint64_t id) {
  // 退出时记录整次写申请延迟，包含分片互斥量的竞争。
  auto guard = folly::makeGuard(
      [now = std::chrono::steady_clock::now()] { writeLockLatency.addSample(std::chrono::steady_clock::now() - now); });

  // 用与读路径一致的分片才能观察到所有在读计数。
  auto &shard = getShard(id);
  // 在分片锁内决定立即独占还是先登记等待。
  auto lock = std::unique_lock(shard.mutex);
  // 新编号默认空闲，已有编号沿用读写双方维护的计数。
  auto &status = shard.map[id];

  // 只要该编号仍有人持有，就不能授予写权。
  if (!status.readyToWriteLock()) {
    // 写条件等待从首次发现占用时开始计量。
    auto start = std::chrono::steady_clock::now();
    // 先登记写者，使等待期间新来的读者无法继续加入。
    ++status.waitingWriteLock;
    // 睡眠时让持有者能够解锁，醒来后重查本编号避免多个写者同时通过。
    shard.writeCond.wait(lock, [&] { return shard.map[id].readyToWriteLock(); });
    // 减回等待人数时仍使用旧引用，等待期间同片表项搬移可能使其失效。
    --status.waitingWriteLock;
    // 等待时长包含被其他写者抢先后再次等待的时间。
    auto elapsed = std::chrono::steady_clock::now() - start;
    // 立即取得写权的申请不进入等待耗时统计。
    writeLockWaitingLatency.addSample(elapsed);
  }
  // 在放开分片锁前标为独占，使后续读写申请看到占用。
  status.writeLock();
  // 将恢复空闲状态的责任交给写守卫。
  return LockGuard(this, id, LockType::WRITE);
}

// 尝试写不登记等待人数，冲突时不会为本次申请阻挡后续读者。
ReentrantLockManager::LockGuard ReentrantLockManager::tryWriteLock(uint64_t id) {
  // 在原分片内检查本编号，其他编号的业务持锁不影响判断。
  auto &shard = getShard(id);
  // 只在检查和登记过程中持有分片互斥量。
  auto lock = std::unique_lock(shard.mutex);
  // 首次申请可直接在新建的零值项上竞争写权。
  auto &status = shard.map[id];

  // 判断只要求当前无人持有，未给已唤醒的写者预留位置。
  if (status.readyToWriteLock()) {
    // 把空闲计数改为独占状态，截住并发申请。
    status.writeLock();
    // 成功返回的守卫将在退出时选择下一类等待者。
    return LockGuard(this, id, LockType::WRITE);
  }
  // 已有持有者时不排队，调用者可检查空态后自行决定是否再试。
  return LockGuard(this, id, LockType::NONE);
}

// 写者退出时优先广播给等写的线程，收到通知的线程仍须重新竞争。
void ReentrantLockManager::writeUnlock(uint64_t id) {
  // 按原编号定位本次独占所在的分片。
  auto &shard = getShard(id);
  // 恢复空闲与选择通知对象必须使用和申请方相同的锁。
  auto lock = std::unique_lock(shard.mutex);
  // 有效写守卫对应的记录此时应仍为独占态。
  auto &status = shard.map[id];

  // 撤销本次写占用，允许下一名申请者通过条件检查。
  status.writeUnlock();
  // 正确配对的独占释放应恰好从负一回到零。
  assert(status.currentLock == 0);
  // 无人等待读写时无需保留这一编号的记录。
  if (status.readyToErase()) {
    // 删除空闲项，后续访问会从默认状态重新开始。
    shard.map.erase(id);
  // 有写者等待时不同时通知读者，读条件仍被等待写者数阻挡。
  } else if (status.wakeUpWaitingWriteLock()) {
    // 唤醒同片写者重新竞争，只有谓词成立的线程可以取得写权。
    shard.writeCond.notify_all();
    // 本次只计一次写广播，即使多个编号的线程被唤醒。
    wakeUpWaitingWriteLockTimes.addSample(1);
  // 没有写者在等且有人等读时，可以放行一批读者。
  } else if (status.wakeUpWaitingReadLock()) {
    // 广播让所有符合各自读条件的线程都有机会登记读权。
    shard.readCond.notify_all();
    // 记录一次读侧通知，实际读者数量由各次申请登记。
    wakeUpWaitingReadLockTimes.addSample(1);
  }
}

}  // namespace hf3fs
