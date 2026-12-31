#pragma once

#include <atomic>
#include <folly/experimental/coro/Baton.h>

#include "common/utils/Coroutine.h"

namespace hf3fs {
// 用剩余任务数汇合并发退出路径，默认通过协程信号通知等待方。
template <typename BatonType = folly::coro::Baton>
class CountDownLatch {
 public:
  // 初值是尚未完成的份数，默认零允许没有任务时直接结束等待。
  explicit CountDownLatch(int64_t count = 0)
      : count_(count) {}

  // 完成方一次交还 n 份，后台任务在清空捕获资源后才调用这里。
  void countDown(int64_t n = 1) {
    // 原子减法返回扣减前的值，并把各完成方此前的写入传到最后一方。
    auto remaining = count_.fetch_sub(n, std::memory_order_acq_rel);
    // 调用者必须按登记份数扣减，断言只检查超扣而不会回滚。
    assert(remaining >= n);
    // 对正数扣减，旧值恰等于本次份数才意味着这一轮归零。
    if (remaining == n) {
      // 唤醒等待整组结束的协程，中间任务退出无需逐次通知。
      baton_.post();
    }
  }

  // 返回增加前的计数，后台运行器据此识别从零开始的新一轮并重置信号。
  int64_t increase(int64_t n = 1) { return count_.fetch_add(n, std::memory_order_acq_rel); }

  // 等待本轮任务全部退出，调用方需先阻止新的任务加入该轮。
  CoTask<void> wait() {
    // 已归零时直接通过，否则即使通知早于挂起也能观察到已就绪的信号。
    if (count_.load(std::memory_order_acquire) > 0) co_await baton_;
  }

  // 只探测计数是否归零，析构方据此决定是否需要同步等待停机。
  bool tryWait() { return count_.load(std::memory_order_acquire) == 0; }

  // 只清除旧通知，调用方需另行登记份数并协调跨轮的通知和等待。
  void reset() { baton_.reset(); }

 private:
  // 剩余份数由各任务并发扣减，计数为零时无需依赖信号状态。
  std::atomic<int64_t> count_;
  // 保存本轮最后一次扣减发出的通知，增加计数不会自动清除它。
  BatonType baton_;
};
}  // namespace hf3fs
