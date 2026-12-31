#pragma once

#include <folly/MPMCQueue.h>
#include <folly/ProducerConsumerQueue.h>
#include <folly/Utility.h>
#include <folly/concurrency/PriorityUnboundedQueueSet.h>
#include <folly/experimental/coro/Task.h>
#include <folly/fibers/Semaphore.h>
#include <optional>

#include "common/utils/Semaphore.h"

namespace hf3fs {

/** Like folly::PriorityUnboundedBlockingQueue, but work with coroutine. */
// 为协程池提供严格优先级调度，普通任务按优先级分桶，退出消息有专用入口。
template <typename T>
class PriorityUnboundedQueue {
 public:
  // 调用方使用有符号优先级，数值越大对应的普通桶越靠前。
  using Priority = int8_t;

  // 普通桶默认三个且至少需要一个，GcManager 的目录回收池只用一个普通桶接收优先级为零的任务。
  explicit PriorityUnboundedQueue(uint8_t numPriorities = 3)
      // 所有桶共用可读计数，初始没有任务。
      : sem_(0),
        // 额外分配第零桶，使最高优先级的普通任务也排在紧急消息之后。
        queue_(numPriorities + 1u) {}  // one extra bucket in front, reserved for urgent items

  // 只向调用者报告常规优先级数，隐藏保留桶。
  uint8_t getNumPriorities() { return queue_.priorities() - 1; }

  // Strict priority needs no per-worker state or concurrency accounting.
  // 每个工作协程直接消费同一个队列，无需创建独立的消费者对象。
  PriorityUnboundedQueue &consumer() { return *this; }
  // 协程池在处理函数结束后调用此接口，严格优先级模式无需归还执行配额。
  void complete() {}
  // 调整工作协程数不会改变本队列的分桶和取件规则。
  void setConcurrency(uint32_t) {}

  // 把普通任务移入映射后的桶，入队路径没有容量等待。
  void addWithPriority(T item, int8_t priority) {
    // 先将越界优先级限制到普通范围，再移交任务所有权。
    queue_.at_priority(translatePriority(priority)).enqueue(std::move(item));
    // 元素进入桶后才发放许可，取得许可的消费者会重新选择优先级最高的可读桶。
    sem_.signal();
  }

  // enqueued ahead of all prioritized items, so that no backlog can delay it: addWithPriority
  // can never reach the reserved bucket. meant for control messages such as worker-exit
  // sentinels.
  // 协程池缩容或停机时投递空可选值，工作协程下次取件时优先退出，已在执行的任务不会被抢占。
  void addUrgent(T item) {
    // 直接写入第零桶，绕开普通优先级的限幅和偏移。
    queue_.at_priority(0).enqueue(std::move(item));
    // 每个退出标记也要补一份可读许可，否则共享计数会少于实际入队项数。
    sem_.signal();
  }

  // 同步等待任意桶出现可读项，再按优先级取出。
  T dequeue() {
    // 先扣减共享许可，避免多个工作线程领取同一份可读额度。
    sem_.wait();
    // 具体读取哪个桶由取件时的队列状态决定。
    return dequeueImpl();
  }

  // PriorityCoroutinePool::stopAndJoin 等工作协程全部退出后反复取出并销毁积压任务，不再调用处理函数。
  std::optional<T> try_dequeue() {
    // 若所有可读许可都已用完，就不访问底层桶。
    if (!sem_.try_wait()) {
      // 外层空值表示未取得元素，区别于元素本身携带的退出标记。
      return std::nullopt;
    }
    // 取得许可便进入与同步等待相同的选桶路径。
    return dequeueImpl();
  }

  // 工作协程等待下一项，取到退出标记后由池决定结束循环。
  folly::coro::Task<T> co_dequeue() {
    // 所有桶都没有可用额度时挂起，普通和紧急入队均可使等待继续。
    co_await sem_.co_wait();
    // 将取出的任务或控制消息交给等待方。
    co_return dequeueImpl();
  }

  // 汇总所有桶的排队项，包括尚未消费的退出标记。
  size_t size() const { return queue_.size(); }

  // 兼容调用方的估算接口，这里与 size 使用相同的底层统计。
  size_t sizeGuess() const { return queue_.size(); }

 private:
  // 把有符号优先级转换成从一开始的普通桶下标。
  size_t translatePriority(int8_t const priority) {
    // like folly::PriorityUnboundedBlockingQueue::translatePriority, but shifted by one because
    // bucket 0 is reserved for urgent items
    // 计算上下界前扣除紧急桶，避免普通任务被映射到第零桶。
    size_t const priorities = queue_.priorities() - 1;
    // 检查普通桶数量在八位无符号数能够表达的范围内。
    assert(priorities <= 255);
    // 以零附近为中心求最高优先级，三个普通桶时上界为一。
    int8_t const hi = (priorities + 1) / 2 - 1;
    // 向下展开恰好覆盖所有普通桶，三个桶时下界为负一。
    int8_t const lo = hi - (priorities - 1);
    // 先截断再反向编号，最高优先级落入第一桶，最低落入最后一桶。
    return 1 + hi - folly::constexpr_clamp(priority, lo, hi);
  }

  // 仅供已取得一份可读许可的路径调用。
  T dequeueImpl() {
    // must follow a successful sem wait
    // 从靠前的非空桶取一项，持续到来的高优先级任务可推迟低优先级任务。
    if (auto obj = queue_.try_dequeue()) {
      // 移出可选值中的元素，把任务的持有权交给消费者。
      return std::move(*obj);
    }
    // 已有许可却取不到元素被视为内部计数失配，直接终止进程。
    folly::terminate_with<std::logic_error>("bug in PriorityUnboundedQueue");
  }

  // 跨桶共享的可读许可不绑定具体任务，也不统计执行中的任务。
  folly::fibers::Semaphore sem_;
  // 底层队列集允许多个生产者和消费者并发操作，桶号决定扫描次序。
  folly::PriorityUnboundedQueueSet<T, false, false, true /* MayBlock */> queue_;
};

}  // namespace hf3fs
