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

  // 一次扣减 n 份，BackgroundRunner 每个运行循环清空两个回调后只扣一次。
  void countDown(int64_t n = 1) {
    // 原子减法返回扣减前的值，并把各完成方此前的写入传到最后一方。
    auto remaining = count_.fetch_sub(n, std::memory_order_acq_rel);
    // 调用者必须按登记份数扣减，断言只检查超扣而不会回滚。
    assert(remaining >= n);
    // 对正数扣减，旧值恰等于本次份数才意味着这一轮归零。
    if (remaining == n) {
      // tryWait 可能已读到零，此时最后一个完成方仍要访问 baton_。
      baton_.post();
    }
  }

  // 返回增加前的计数，后台运行器据此识别从零开始的新一轮并重置信号。
  int64_t increase(int64_t n = 1) { return count_.fetch_add(n, std::memory_order_acq_rel); }

  // stopAll 先关闭登记入口再等计数归零，这里不等待各协程帧销毁。
  CoTask<void> wait() {
    // 已归零时直接通过，否则即使通知早于挂起也能观察到已就绪的信号。
    if (count_.load(std::memory_order_acquire) > 0) co_await baton_;
  }

  // 只探测计数是否归零，析构方据此决定是否需要同步等待停机。
  bool tryWait() { return count_.load(std::memory_order_acquire) == 0; }

  // 只清除通知，若上一轮归零后的 post 晚于本次重置，新一轮等待可能提前通过。
  void reset() { baton_.reset(); }

 private:
  // 剩余份数由各任务并发扣减，计数为零时无需依赖信号状态。
  std::atomic<int64_t> count_;
  // 保存本轮最后一次扣减发出的通知，增加计数不会自动清除它。
  BatonType baton_;
};
}  // namespace hf3fs
