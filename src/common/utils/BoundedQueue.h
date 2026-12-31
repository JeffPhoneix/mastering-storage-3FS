#pragma once

#include <folly/MPMCQueue.h>
#include <folly/ProducerConsumerQueue.h>
#include <folly/Utility.h>
#include <folly/experimental/coro/Task.h>
#include <folly/fibers/Semaphore.h>

namespace hf3fs {

// 用空位和可读项两组许可协调多生产者、多消费者，线程与协程共享同一队列。
template <typename T>
class BoundedQueue {
 public:
  // 容量按元素计，初始所有槽位可写，没有可消费的元素。
  explicit BoundedQueue(uint32_t capacity)
      : queue_(capacity),
        // 每个空槽对应一次入队许可，取走元素后才补回。
        enqueueSemaphore_{capacity},
        // 可读计数从零开始，第一笔写入前消费者需要等待。
        dequeueSemaphore_{0} {}
  // 队列与许可计数必须一起使用，禁止复制出另一套状态。
  BoundedQueue(const BoundedQueue &) = delete;
  // 禁止赋值替换正被生产者或消费者等待的队列。
  BoundedQueue &operator=(const BoundedQueue &) = delete;

  // 同步入队可转发左值或右值，队满时先等消费者腾出空间。
  template <typename U = T>
  void enqueue(U &&item) {
    // 先占用一个空位，防止多个生产者同时使用最后一份容量。
    enqueueSemaphore_.wait();
    // 取得许可后才转交元素，代码依赖空位计数与底层队列一致，未检查写入返回值。
    queue_.writeIfNotFull(std::forward<U>(item));
    // 写入后发放一份可读许可，生产者无需等待消费者执行任务。
    dequeueSemaphore_.signal();
  }

  // 协程入队可能挂起，调用者需让 item 引用的对象存活到转发完成。
  template <typename U = T>
  folly::coro::Task<void> co_enqueue(U &&item) {
    // 没有空位时挂起协程，等出队路径归还许可。
    co_await enqueueSemaphore_.co_wait();
    // UpdateWorker 在这里仅入队 UpdateJob 指针，调用方还需让任务本身存活到工作线程用完它。
    queue_.writeIfNotFull(std::forward<U>(item));
    // 这里只通知消费者取件，提交任务要等 StorageTarget::commitChunks 写好结果后逐项调用 wakeUp。
    dequeueSemaphore_.signal();
  }

  // 同步取出一个元素并按值交给调用者。
  T dequeue() {
    // 先等待一份可读许可，空队列不会直接返回默认值。
    dequeueSemaphore_.wait();
    // 为底层读取准备接收对象，此重载要求 T 能默认构造。
    T item;
    // 每份许可对应一次读取，此处没有独立的读取失败分支。
    queue_.readIfNotEmpty(item);
    // 读取结束就允许生产者复用空位，无需等调用者处理完元素。
    enqueueSemaphore_.signal();
    // 把元素交给同步消费者，UpdateWorker 还会检查空指针退出标记。
    return item;
  }

  // 按值异步取出任务，FUSE 工作协程用它等待下一批环请求。
  folly::coro::Task<T> co_dequeue() {
    // 没有可读项时让出执行权，直到获得消费许可。
    co_await dequeueSemaphore_.co_wait();
    // 获得许可后才构造临时接收对象。
    T item;
    // 从多消费者队列移出本轮领取的元素。
    queue_.readIfNotEmpty(item);
    // 普通协程池在这里腾出槽位，DynamicCoroutinesPool 随后才检查退出标记或等待任务执行。
    enqueueSemaphore_.signal();
    // 等待方拿到的是待执行的任务，后续仍需调用处理函数。
    co_return item;
  }

  // 同步读取到调用者提供的对象，省去队列内部的默认构造。
  void dequeue(T &item) {
    // 等待并消耗一份生产者发出的可读许可。
    dequeueSemaphore_.wait();
    // 把队列内容直接写入外部接收对象。
    queue_.readIfNotEmpty(item);
    // 输出对象取得内容后再唤醒可能等待的写入方。
    enqueueSemaphore_.signal();
  }

  // 异步写入外部引用，调用者必须让接收对象跨挂起点保持有效。
  folly::coro::Task<void> co_dequeue(T &item) {
    // 可读许可到达前不修改调用者的对象。
    co_await dequeueSemaphore_.co_wait();
    // 恢复执行后将领取的元素交给引用参数。
    queue_.readIfNotEmpty(item);
    // 回补一个空位并结束本次异步读取。
    enqueueSemaphore_.signal();
  }

  // 只尝试一次空位许可，失败时 FuseClients::ioRingWorker 仍能就地处理已认领的作业。
  template <typename U = T>
  bool try_enqueue(U &&item) {
    // 直接竞争空位许可，避免先查满再写入之间被其他生产者抢占。
    auto waitSuccess = enqueueSemaphore_.try_wait();
    // 此刻没有可领的空位时不进入等待路径。
    if (!waitSuccess) {
      // 此处未移动参数，但 DynamicCoroutinesPool::tryEnqueue 传入的临时独占指针会随表达式结束而销毁。
      return false;
    }
    // 成功占位后才按参数原有的值类别写入。
    queue_.writeIfNotFull(std::forward<U>(item));
    // 为新写入的项增加一份消费许可。
    dequeueSemaphore_.signal();
    // 成功只表示已入队，不能据此判断任务执行结果。
    return true;
  }

  // 用可选值区分无可读项与读到空指针这类有效控制消息。
  std::optional<T> try_dequeue() {
    // 临时对象只在读取成功时交给调用方。
    T item;
    // 复用引用重载完成抢占许可、读取和归还空位。
    if (try_dequeue(item)) {
      // UpdateWorker::writeDB 凑批时若取到空指针，会先提交已收集的任务再退出。
      return item;
    }
    // 暂无许可才返回空值，writeDB 配置了非零延时时每批最多等待并重试一次。
    return std::nullopt;
  }

  // 即时尝试把一项读入外部对象，返回值表示是否取得消费许可。
  bool try_dequeue(T &item) {
    // 用一次尝试同时完成可读性判断和额度扣减。
    auto waitSuccess = dequeueSemaphore_.try_wait();
    // 其他消费者可能已抢走最后一个可读项。
    if (!waitSuccess) {
      // 未取得许可时不修改输出，也不增加空位。
      return false;
    }
    // 占到许可后才覆盖调用方提供的接收对象。
    queue_.readIfNotEmpty(item);
    // 与阻塞读取一样，每读出一项就恢复一个写入名额。
    enqueueSemaphore_.signal();
    // 调用者现在可以使用 item 中的新内容。
    return true;
  }

  // 判空只观察底层队列，不能为后续读取保留元素。
  bool empty() const { return queue_.isEmpty(); }
  // 判满仅作调度提示，真正尝试写入时仍需取得空位许可。
  bool full() const { return queue_.isFull(); }
  // 返回底层队列的即时计数，FUSE 据此判断积压是否达到合并阈值。
  size_t size() const { return queue_.size(); }

 private:
  // 多生产者多消费者队列保存实际元素，信号量只负责控制何时访问。
  folly::MPMCQueue<T> queue_;
  // 生产者领取、消费者归还的空槽额度。
  folly::fibers::Semaphore enqueueSemaphore_;
  // 生产者写入后发放、消费者读取前领取的可读额度。
  folly::fibers::Semaphore dequeueSemaphore_;
};

}  // namespace hf3fs
