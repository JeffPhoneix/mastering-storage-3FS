#pragma once

#include <folly/synchronization/ThrottledLifoSem.h>
#include <folly/synchronization/WaitOptions.h>

namespace hf3fs {
// Adapts the no-argument wait interface used by UnboundedBlockingQueue to
// Folly's per-wait options, without changing the semaphore algorithm.
// 让执行器的阻塞队列在每次等待任务时沿用建队时配置的自旋策略。
class ConfigurableThrottledLifoSem {
 public:
  // 将唤醒节奏和等待线程的自旋参数分开传给各自的使用者。
  struct Options {
    // 线程组可通过这里的 wakeUpInterval 调整底层唤醒间隔。
    folly::ThrottledLifoSem::Options semaphore;
    // SHARED_QUEUE_THROTTLED 仅在指定 spinMax 时使用此适配器，零也算显式指定。
    folly::WaitOptions wait;
  };

  // 创建队列时复制两组选项，调用方的临时配置随后可以销毁。
  explicit ConfigurableThrottledLifoSem(const Options &options)
      // 唤醒节流由底层信号量在构造时配置。
      : semaphore_(options.semaphore),
        // 等待参数留在适配器中，后续取任务无需调用方再次传入。
        waitOptions_(options.wait) {}

  // 入队方发布一个许可，原样返回底层通知结果。
  bool post() { return semaphore_.post(); }
  // 立即尝试消费许可，失败时不进入带自旋选项的等待。
  bool try_wait() { return semaphore_.try_wait(); }
  // 队列无参阻塞取任务时使用预存的等待策略。
  void wait() { semaphore_.wait(waitOptions_); }
  // 以毫秒为单位限制本次等待，调用者据返回值决定能否取任务。
  bool try_wait_for(std::chrono::milliseconds timeout) { return semaphore_.try_wait_for(timeout, waitOptions_); }

 private:
  // 许可计数和后进先出的等待者调度均由此实例管理。
  folly::ThrottledLifoSem semaphore_;
  // 同一队列的多个消费线程只读共享这份等待配置。
  const folly::WaitOptions waitOptions_;
};
}  // namespace hf3fs
