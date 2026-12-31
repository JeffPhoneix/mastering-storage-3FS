#pragma once

#include <atomic>
#include <chrono>
#include <folly/experimental/coro/Timeout.h>
#include <folly/experimental/symbolizer/Symbolizer.h>
#include <folly/fibers/Semaphore.h>
#include <folly/logging/xlog.h>

namespace hf3fs {

/* Semaphore with changeable effective capacity and fixed max capacity.
 * Reducing capacity never blocks: available tokens are reclaimed immediately and the
 * shortfall is recorded in deficit_, paid off as current holders signal(). Invariant:
 * tokens circulating in semaphore_ (available + held) == usableTokens_ + deficit_. */
// 用固定上限承载可热调的并发额度，持有者退出时可逐步兑现缩容。
class Semaphore : public folly::NonCopyableNonMovable {
 public:
  // usableTokens 是初始并发目标，maxTokens 限制后续扩容的最大值。
  Semaphore(size_t usableTokens, size_t maxTokens = 4096)
      // 先让底层持有全部许可，再取走初始不开放的部分。
      : semaphore_(maxTokens),
        // 保存构造上限，配置更新不会重建正在被等待的信号量。
        maxTokens_(maxTokens),
        // 初始目标超限时按上限生效，避免记录超过底层容量的额度。
        usableTokens_(std::min(usableTokens, maxTokens)) {
    // 配置越界时记录原始值和调用栈，便于追查哪个限流点请求过多许可。
    XLOGF_IF(CRITICAL,
             usableTokens > maxTokens,
             "usableTokens {} > maxTokens {}, stack trace:\n{}",
             usableTokens,
             maxTokens,
             folly::symbolizer::getStackTraceStr());
    // 每次预取一份暂不开放的许可，目标为零时先收回全部额度。
    for (size_t i = usableTokens_; i < maxTokens_; i++) semaphore_.wait();
  }

  // 固定上限不随当前持有量或配置变化。
  size_t getMaxTokens() const { return maxTokens_; }

  // 查询配置生效的目标额度，不能据此判断现在能否立即进入。
  size_t getUsableTokens() const {
    // 与调容操作串行，避免在调整底层许可期间读出中间目标。
    std::scoped_lock<std::mutex> lock(usableTokensMutex_);
    // 缩容欠额尚未抵完时，在途请求数可以高于这个目标。
    return usableTokens_;
  }

  // 读取尚待回收的份数快照，归还或扩容都可能使它减少。
  size_t getDeficit() const { return deficit_.load(std::memory_order_acquire); }

  // 归还一份已经取得的许可，优先抵扣尚未完成的缩容。
  void signal() {
    // 归还路径独立于调容互斥量，先读取当前回收需求。
    auto deficit = deficit_.load(std::memory_order_acquire);
    // 存在欠额时循环竞争一份回收机会，失败后按更新的值重新判断。
    while (deficit > 0) {
      // 原子扣减确保并发归还和扩容不会重复抵扣同一份欠额。
      if (deficit_.compare_exchange_weak(deficit, deficit - 1, std::memory_order_acq_rel, std::memory_order_acquire)) {
        // 本次许可已经收回，不能再交给等待者。
        return;
      }
    }
    // 没有观察到待抵扣份额时，把许可交回底层供下一次申请使用。
    semaphore_.signal();
  }

  // 同步等待直至取得一份许可，使用完需配对归还。
  void wait() { semaphore_.wait(); }

  // 立即尝试取得许可，失败不会留下等待请求。
  bool try_wait() { return semaphore_.try_wait(); }

  // 允许协程挂起等待，正常完成后由调用方负责归还。
  folly::coro::Task<void> co_wait() { return semaphore_.co_wait(); }

  // 返回真表示已取得一份许可，不能据此断定业务截止时间尚未到达。
  template <typename Duration>
  folly::coro::Task<bool> co_try_wait_for(Duration timeout) {
    // 先尝试取现成的许可，即使传入零或负时长也可能成功。
    if (try_wait()) {
      // 快速路径已扣除一份许可，不能再进入下方等待。
      co_return true;
    }
    // 将调用方的时长换算为微秒，低于微秒的尾数会被截去。
    auto timeoutUs = std::chrono::duration_cast<std::chrono::microseconds>(timeout);
    // timeoutNoDiscard is required here: plain folly::coro::timeout discards the result if
    // the timer fired, even when co_wait() had already been handed a token by a concurrent
    // signal(), which would leak that token permanently.
    // 超时通知与授予许可可能并发，保留实际等待结果才能识别已到手的许可。
    auto result = co_await folly::coro::co_awaitTry(folly::coro::timeoutNoDiscard(semaphore_.co_wait(), timeoutUs));
    // 捕获的异常统一返回假，Forward 将其记作排队超时，此时尚未发起转发。
    co_return !result.hasException();
  }

  // 配置回调按新旧目标差量增减许可，缩容时不等在途请求退出。
  void changeUsableTokens(size_t newUsableTokens) {
    // 串行化多次配置变更，避免两个更新都从同一旧目标计算差量。
    std::scoped_lock<std::mutex> lock(usableTokensMutex_);
    // 将外部目标限制在构造上限内，再决定调整方向。
    newUsableTokens = std::min(newUsableTokens, maxTokens_);

    // 目标降低时先回收当前可取的许可。
    if (newUsableTokens < usableTokens_) {
      // 旧目标与新目标之差是这次额外要收回的总数。
      size_t need = usableTokens_ - newUsableTokens;
      // 只统计本轮从底层实际取回的份数。
      size_t reclaimed = 0;
      // 逐份尝试，达到目标或暂时无空闲许可就停止，避免阻塞配置回调。
      while (reclaimed < need && semaphore_.try_wait()) reclaimed++;
      // 只把差额累加到待回收数，试取失败与记账之间若有人归还，空闲许可和欠额可能并存。
      if (reclaimed < need) deficit_.fetch_add(need - reclaimed, std::memory_order_acq_rel);
    // 目标提高时先撤销尚未兑现的回收计划，相等时无需调整许可。
    } else if (newUsableTokens > usableTokens_) {
      // 本轮增量既可抵扣欠额，也可用于发放新许可。
      size_t grow = newUsableTokens - usableTokens_;
      // 与正在归还许可的持有者共享同一个原子欠额。
      auto deficit = deficit_.load(std::memory_order_acquire);
      // 任一方余额用尽即停止抵扣，竞争失败时按最新欠额重算。
      while (grow > 0 && deficit > 0) {
        // 本次最多撤销剩余增量和未回收份数中较小的一方。
        const size_t pay = std::min(deficit, grow);
        // 只有欠额仍与快照相符才提交，失败时比较交换会更新本地快照。
        if (deficit_.compare_exchange_weak(deficit,
                                           deficit - pay,
                                           std::memory_order_acq_rel,
                                           std::memory_order_acquire)) {
          // 成功撤销的份数已在流通，无需再次发放。
          grow -= pay;
          // 成功时比较交换保留旧快照，手动扣除本次抵扣量再判断循环。
          deficit -= pay;
        }
      }
      // 只有超过待回收额度的净增量才需要逐份唤醒等待者或增加空闲数。
      for (size_t i = 0; i < grow; i++) semaphore_.signal();
    }

    XLOGF(WARN,
          "Updated usableTokens from {} to {}, outstanding deficit {}",
          usableTokens_,
          newUsableTokens,
          deficit_.load(std::memory_order_acquire));
    // 在调整完成后保存新基准，下一次配置回调从这里计算差量。
    usableTokens_ = newUsableTokens;
  }

 private:
  // 底层维护可取许可及等待者，业务路径的同步和协程申请共享这份预算。
  folly::fibers::Semaphore semaphore_;
  // 单个实例的最大许可数，初始化后只读。
  const size_t maxTokens_;
  // 受调容锁保护的目标并发数，不能代替空闲许可计数。
  size_t usableTokens_;
  // 初始无欠额，缩容未收回的部分由并发归还和后续扩容共同消化。
  std::atomic<size_t> deficit_{0};
  // 保护目标读写和整轮调容，普通申请与归还无需持有它。
  mutable std::mutex usableTokensMutex_;
};
}  // namespace hf3fs
