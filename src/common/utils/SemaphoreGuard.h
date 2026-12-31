#pragma once

#include <folly/logging/xlog.h>

#include "Semaphore.h"

namespace hf3fs {
// 将一份并发许可绑定到作用域，协程提前返回时也会归还已取得的额度。
class SemaphoreGuard : public folly::NonCopyableNonMovable {
 public:
  // 构造只绑定外部信号量，调用方随后选择同步、尝试或协程等待。
  SemaphoreGuard(Semaphore &semaphore)
      // 原信号量须覆盖整个等待过程和守卫析构。
      : semaphore_(semaphore),
        // 初始没有归还责任，未申请就退出不会增加额度。
        acquired_(false) {}

  // 无论业务成功还是错误返回，都通过同一释放路径收尾。
  ~SemaphoreGuard() { release(); }

  // 可在作用域结束前主动让出名额，之后析构不会重复归还。
  void release() {
    // 获取失败或已经释放时不允许凭空增加一份许可。
    if (acquired_) {
      // 归还交给信号量决定是抵扣缩容欠额还是供其他请求使用。
      semaphore_.signal();
      // 清除本次归还责任，使后续释放成为空操作。
      acquired_ = false;
    }
  }

  // 同步取得一份许可，已有许可时应先释放再复用守卫。
  void wait() {
    // 底层可能等待其他持有者退出，返回时才取得名额。
    semaphore_.wait();
    // 从此处起由守卫负责归还这份许可。
    acquired_ = true;
  }

  // 存储写入口每个请求只试一次，取不到名额就返回 kRequestRefused，不进入可靠更新。
  bool tryWait() {
    // 失败也写回未持有状态，调用前不能有尚未归还的许可。
    acquired_ = semaphore_.try_wait();
    // 调用者可在失败时直接返回，析构不会发出通知。
    return acquired_;
  }

  // 协程先尝试直接占用名额，竞争时才挂起。
  folly::coro::Task<void> coWait() {
    // 将即时申请结果同时作为快速返回和析构的依据。
    acquired_ = semaphore_.try_wait();
    // 已经拿到一份额度，继续等待会重复占用。
    if (acquired_) co_return;

    XLOGF(DBG5, "Cannot acquire semaphore {} right now, waiting", fmt::ptr(&semaphore_));
    // 当前没有名额，挂起期间守卫仍处于未持有状态。
    co_await semaphore_.co_wait();
    // 正常恢复后才接管归还责任，等待异常不会误发许可。
    acquired_ = true;
  }

  // 时长只用于等待许可，候选块收集成功取得名额后还会复查停止标志和截止时间。
  template <typename Duration>
  folly::coro::Task<bool> coTryWaitFor(Duration timeout) {
    // 有空闲名额时无需走限时等待路径。
    acquired_ = semaphore_.try_wait();
    // 即时成功已经记入守卫，直接告知调用方可以继续。
    if (acquired_) co_return true;

    XLOGF(DBG5, "Cannot acquire semaphore {} right now, waiting with timeout", fmt::ptr(&semaphore_));
    // 底层会再试取一次，仍无许可才启动计时，计时器触发时已获授的许可仍须归还。
    acquired_ = co_await semaphore_.co_try_wait_for(timeout);
    // 返回值与析构采用同一状态，失败时调用方无需补偿释放。
    co_return acquired_;
  }

 private:
  // 借用具体限流点的信号量，归还必须回到申请时的同一预算。
  Semaphore &semaphore_;
  // 仅能跟踪一份许可，不能用同一守卫并发申请或累积多份。
  bool acquired_;
};
}  // namespace hf3fs
