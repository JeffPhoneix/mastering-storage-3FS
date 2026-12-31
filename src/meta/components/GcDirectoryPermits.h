#pragma once

#include <cassert>
#include <cstddef>
#include <folly/experimental/coro/Baton.h>
#include <list>
#include <mutex>
#include <optional>
#include <utility>

#include "common/utils/Coroutine.h"

namespace hf3fs::meta::server {

// Owned by GcManager until all directory tasks and their child batches have joined.
// 同一管理器下，每个执行中的目录任务占一个基础名额，辅助协程每批另借一个。
class GcDirectoryPermits {
 public:
  // 一个有效句柄负责归还一个名额，移动时只转移归还责任。
  class Permit {
   public:
    // 接管池指针并清空源句柄，防止两次析构归还同一名额。
    Permit(Permit &&other) noexcept
        : owner_(std::exchange(other.owner_, nullptr)) {}
    // 移动赋值还要处理目标句柄原先占用的名额。
    Permit &operator=(Permit &&other) noexcept {
      // 自身移动时保留原许可，避免先归还再接管。
      if (this != &other) {
        // 覆盖前先交还旧名额，等待基础许可的任务此时可能获授。
        if (owner_) owner_->release();
        // 源句柄已占用一个名额，转移归还责任时无需再增加计数。
        owner_ = std::exchange(other.owner_, nullptr);
      }
      return *this;
    }
    // 正常返回和提前退出都由析构收回仍持有的许可。
    ~Permit() {
      // 已移走的空句柄不再访问池。
      if (owner_) owner_->release();
    }

   private:
    // 只允许许可池在预留名额后签发句柄。
    friend class GcDirectoryPermits;
    // 构造只记录归还目标，占用数由发放方维护。
    explicit Permit(GcDirectoryPermits *owner)
        : owner_(owner) {}
    // 非空时借用管理器内的池，管理器须等所有持证协程结束后才能销毁它。
    GcDirectoryPermits *owner_;
  };

  // 管理器用正数配置 gc_directory_concurrent 同时设置许可上限和目录工作协程数。
  explicit GcDirectoryPermits(size_t limit)
      : limit_(limit) {}

  // 目录任务为整次执行申请基础名额，关闭导致的未获授以空值返回。
  CoTask<std::optional<Permit>> acquireBase() {
    // 等待节点留在申请协程帧中，池仅借用其地址。
    Waiter waiter;
    {
      // 把检查余量和登记等待放在同一临界区，避免错过并发归还。
      std::lock_guard lock(mutex_);
      // 关闭后即使仍有空位也不接纳新任务。
      if (closed_) co_return std::nullopt;
      // 有余量就直接发放，无需排队挂起。
      if (held_ < limit_) {
        // 解锁前先占位，其他申请者会看到更新后的占用数。
        ++held_;
        // 将归还责任交给目录任务的基础句柄。
        co_return Permit(this);
      }
      // 满额时按到达顺序登记，等待归还、扩容或关闭。
      waiters_.push_back(&waiter);
    }
    // 释放互斥锁后才等待，让发放方能取出节点并通知本协程。
    co_await waiter.ready;
    // 获授的名额已在锁内预留或转交，恢复时不能再次递增。
    if (waiter.granted) co_return Permit(this);
    // 关闭唤醒的排队者没有名额，调用方保留持久任务退出。
    co_return std::nullopt;
  }

  // 辅助协程在选取单元和采样前尝试借用，拿不到就退出，不排入基础申请队列。
  std::optional<Permit> tryBorrow() {
    // 与基础申请共用锁，使余量判断和占用不可分割。
    std::lock_guard lock(mutex_);
    // 关闭、满额或缩容后仍超额时都不能再借。
    if (closed_ || held_ >= limit_) return std::nullopt;
    // 借用与基础许可一起计入池的总占用。
    ++held_;
    // 未领到工作时随局部句柄归还，领到后由 runBatch 在合并结果前归还。
    return Permit(this);
  }

  // An advisory count of additional permits, for bounding the sample before borrowing.
  // 调度器据此估算可增开的协程数，实际领取仍须调用 tryBorrow。
  size_t available() const {
    // 锁内一起读取开关、上限和占用数，避免混用不同时间的状态。
    std::lock_guard lock(mutex_);
    // 关闭或满额时返回零，先比较再相减也避免缩容后无符号下溢。
    return !closed_ && held_ < limit_ ? limit_ - held_ : 0;
  }

  // Whether a directory task dispatched to the worker pool has not started yet. A base request
  // here needs no rotation: it receives the next permit a borrowed batch returns.
  // 配额耗尽时，当前任务可让出工作协程给未开工的作业，已排队的基础申请则靠 release 接收名额。
  bool queued() const {
    // 与派发及开工计数同步，结果只反映读取这一刻。
    std::lock_guard lock(mutex_);
    // 非零表示有作业尚未开工，已等待基础许可的任务不在其中。
    return queued_;
  }
  // More permits are held than the current limit allows, after a hot shrink.
  // 热缩容后供任务判断是否应在配额边界轮换。
  bool overLimit() const {
    // 锁内对照最新上限和仍未归还的名额。
    std::lock_guard lock(mutex_);
    // 恰好满额不触发缩容轮换，是否续跑还取决于待开工作业和会话快照。
    return held_ > limit_;
  }
  // 派发方先登记再向工作池投递，避免开工回调早于登记。
  void queueTask() {
    // 串行化派发方与工作协程对排队数的修改。
    std::lock_guard lock(mutex_);
    // 此时只增加待开工数，尚未占用基础许可。
    ++queued_;
  }
  // 工作池进入作业回调时结束排队，随后才进入任务执行路径。
  void startTask() {
    // 与入队登记共用锁，避免并发开工丢失减计数。
    std::lock_guard lock(mutex_);
    // 调试构建检查每次开工都有对应的派发记录。
    assert(queued_);
    // 即使未启用断言，也避免排队数从零下溢。
    if (queued_) --queued_;
  }

  // 热更新时优先满足已等待的基础申请，缩容不撤销在用句柄。
  void resize(size_t limit) {
    // 暂存已获授权的节点，解锁后再逐个通知。
    std::list<Waiter *> wake;
    {
      // 调整上限和预留空位必须对临时借用者同时可见。
      std::lock_guard lock(mutex_);
      // 新上限立即约束后续申请，超出的占用由归还逐步消化。
      limit_ = limit;
      // 每轮把一个空位给队首，直到满额或无人等待。
      while (held_ < limit_ && !waiters_.empty()) {
        // 协程尚未恢复也要计入占用，防止重复发放。
        ++held_;
        // 标记已获授，等待者恢复时据此接管预留名额。
        waiters_.front()->granted = true;
        // 将队首移入本地通知链表，关闭路径不能再取到它。
        wake.splice(wake.end(), waiters_, waiters_.begin());
      }
    }
    // 锁外逐个唤醒，恢复的协程可以立即归还名额。
    for (auto *waiter : wake) waiter->ready.post();
  }

  // 管理器停机时封闭入口并解除等待，已发许可仍由句柄归还。
  void close() {
    // 收集本次关闭需要通知的未获授节点。
    std::list<Waiter *> wake;
    {
      // 与申请和交接互斥，划定关闭前已获授的范围。
      std::lock_guard lock(mutex_);
      // 关闭标记不会因后续调整上限而清除。
      closed_ = true;
      // 一次移走全部等待者并保留未授权状态，后续归还不会再选中它们。
      wake.swap(waiters_);
    }
    // 锁外通知每个等待者返回空值，让工作池能结束这些作业。
    for (auto *waiter : wake) waiter->ready.post();
  }

 private:
  // 每次基础申请独占一个节点，生命周期由申请协程维持。
  struct Waiter {
    // 一次性通知连接锁内决策与锁外恢复，即使先通知后等待也能继续。
    folly::coro::Baton ready;
    // 默认无授权，只有扩容或直接转交才在通知前置真。
    bool granted = false;
  };

  // 有等待者时可直接转交名额，缩容超额期间优先减少占用。
  void release() {
    // 只在交接时保存即将唤醒的队首节点。
    Waiter *next = nullptr;
    {
      // 锁内完成回收或转交，避免借用者抢走交接中的名额。
      std::lock_guard lock(mutex_);
      // 超额时先收缩，无人等待时则把名额退回空闲池。
      if (held_ > limit_ || waiters_.empty()) {
        // 两种情况都没有接手者，实际持有数减少一个。
        --held_;
        // 无需发通知，退出作用域即释放锁。
        return;
      }
      // Transfer the existing permit before unlocking. Borrowers cannot take it while
      // the waiting task is scheduled, and shrinking absorbs excess releases first.
      // 选择等待最久的基础申请，沿用原句柄已计入的占用。
      next = waiters_.front();
      // 恢复前解除队列引用，避免协程帧销毁后留下悬空节点。
      waiters_.pop_front();
      // 交接已确定，随后关闭也不会撤回这个名额。
      next->granted = true;
    }
    // 解锁再通知，此后不再访问可能已随协程销毁的节点。
    next->ready.post();
  }

  // 保护全部计数、关闭标记和等待队列，不跨协程挂起点持有。
  mutable std::mutex mutex_;
  // 当前允许同时持有的名额总数，由配置回调热更新。
  size_t limit_;
  // 已签发或已预留的名额数，包含尚未恢复的获授者，缩容时可暂时超限。
  size_t held_ = 0;
  // 从 dispatch 投递前登记到工作回调调用 startTask 为止的作业数，不含等待基础许可的协程。
  size_t queued_ = 0;
  // 一旦关闭就拒绝基础申请和临时借用，直到池销毁。
  bool closed_ = false;
  // 按到达顺序借用协程帧内的节点，只有基础申请可以排队。
  std::list<Waiter *> waiters_;
};

}  // namespace hf3fs::meta::server
