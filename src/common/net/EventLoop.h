#pragma once

#include <array>
#include <atomic>
#include <folly/concurrency/UnboundedQueue.h>
#include <functional>
#include <list>
#include <memory>
#include <sys/epoll.h>
#include <thread>

#include "common/utils/Duration.h"
#include "common/utils/FdWrapper.h"
#include "common/utils/Result.h"
#include "common/utils/TypeTraits.h"

namespace hf3fs::net {

// EventLoop provides a main loop that notifies EventHandler callback objects when I/O is ready on a file descriptor.
// 单线程分派描述符事件，并为选择周期轮询的连接补查完成队列。
class EventLoop : public hf3fs::enable_shared_from_this<EventLoop> {
  // 内核回传包装节点地址，节点与业务对象可分开回收。
  struct HandlerWrapper;

 protected:
  // 由共享对象工厂创建，注册时才能向处理器提供循环的弱引用。
  EventLoop() = default;

 public:
  // 循环线程通过该函数在每批事件后重读间隔。
  using IntervalGetter = std::function<Duration()>;

  // 先等待线程退出，再析构它仍可能使用的桶和描述符。
  ~EventLoop() { stopAndJoin(); }

  // Each interval polls one of eight buckets; zero disables periodic polling.
  // IBManager 沿用零间隔，只等内核通知，正间隔则用于相邻两桶之间的等待。
  Result<Void> start(const std::string &threadName = "EventLoop", Duration periodicPollInterval = Duration::zero());
  // Read updated intervals after epoll_wait returns. Captures must outlive stopAndJoin().
  // 首次取值用于启动校验，捕获的配置需保持到循环退出。
  Result<Void> start(const std::string &threadName, IntervalGetter periodicPollIntervalGetter);
  // 通知阻塞中的线程返回，成功只表示通知已写入。
  Result<Void> wakeUp();
  // 置位并等待线程结束，停止位不会在后续启动时重置。
  void stopAndJoin();

  // 连接与设备管理对象通过同一接口提供监听目标和回调。
  class EventHandler {
   public:
    // 允许通过基类释放派生处理器持有的资源。
    virtual ~EventHandler() = default;
    // 注册与撤销均查询此描述符，撤销前应保持其身份不变。
    virtual int fd() const = 0;
    // 普通回调接收内核事件位，周期回调以零提示主动检查。
    virtual void handleEvents(uint32_t epollEvents) = 0;

   protected:
    // 由循环维护处理器归属和节点位置。
    friend class EventLoop;
    // Transport 析构时尝试锁定所属循环，循环已销毁则跳过撤销。
    std::weak_ptr<EventLoop> eventLoop_;
    // 指向注册节点，移交删除队列后置空以防重复入队。
    std::list<HandlerWrapper>::iterator it_;
  };

  // Opted-in handlers also receive handleEvents(0) periodically on this loop's thread.
  // Their callback must be non-blocking even when the fd is not ready.
  // 按事件掩码登记弱引用，调用方仍需持有处理器。
  Result<Void> add(const std::shared_ptr<EventHandler> &handler, uint32_t interestEvents, bool periodicPoll = false);

  // Remove a handler from the loop. Already-dispatched callbacks may still run.
  // 即使撤销成功，已取回的普通事件仍可通过节点弱引用发起回调。
  Result<Void> remove(EventHandler *handler);

 private:
  // 持续轮询时每八次扫描才会再访问同一桶。
  static constexpr size_t kPeriodicPollBucketCount = 8;
  // 下标八专门存放只接收内核通知的处理器。
  static constexpr size_t kNonPeriodicBucketIndex = kPeriodicPollBucketCount;

  // 为内核事件和轮询快照保留稳定地址，允许回调目标先行销毁。
  struct HandlerWrapper {
    // 注册时同时记录回调目标和回收时所需的桶号。
    HandlerWrapper(const std::shared_ptr<EventHandler> &handler, size_t bucketIndex)
        : handler(handler),
          bucketIndex(bucketIndex) {}

    // 分派时临时获取强引用，避免监听关系长期留住连接。
    std::weak_ptr<EventHandler> handler;
    // Wrappers never move between buckets, including while awaiting deferred deletion.
    // 删除队列只传迭代器，消费方靠此下标选择链表。
    const size_t bucketIndex;
    // Published after successful registration and cleared before queuing removal.
    // 锁外回调前重读该位，识别取快照后发生的撤销。
    std::atomic<bool> periodicPoll{false};
  };

  // 依次分派事件、回收节点并检查轮询期限。
  void loop();
  // 获取一桶存活对象的快照，在锁外回调以允许重入撤销路径。
  void pollNextBucket();

 private:
  // 每个循环独占一个等待集合，包含业务描述符与内部通知。
  FdWrapper epfd_;
  // 停机和删除积压共用此计数器唤醒线程。
  FdWrapper eventfd_;
  // 启动时的初值，运行中的间隔变化保存在循环局部变量里。
  Duration periodicPollInterval_;
  // 动态模式即使暂停轮询也定期调用读取器。
  IntervalGetter periodicPollIntervalGetter_;

  // 每次 epoll_wait 返回后只检查一次，分派途中置位不会截断当前批次。
  std::atomic<bool> stop_{false};
  // 线程入口借用当前对象，须在成员释放前汇合。
  std::jthread thread_;

  // 注册、撤销、生成快照和实际删除共用此锁，回调在锁外执行。
  std::mutex mutex_;
  // The last list owns non-periodic handlers and is never scanned for periodic polling.
  // 链表插入不移动已有节点，交给内核的地址保持到延迟删除。
  std::array<std::list<HandlerWrapper>, kPeriodicPollBucketCount + 1> handlerBuckets_;
  // 仅成功登记周期处理器时推进，分摊各轮扫描的连接数。
  size_t nextRegistrationBucket_ = 0;  // Protected by mutex_.
  // 扫描位置独立于注册进度，即使桶为空也推进。
  size_t nextPollBucket_ = 0;          // Used only by the loop thread.

  // wake up the event loop to do deletion if the size of delete queue greater than this threshold.
  // 积压达到该值主动唤醒线程，每轮也最多回收这么多节点。
  constexpr static size_t kDeleteQueueWakeUpLoopThreshold = 128u;
  // deletion of the wrapper object is done in the loop thread.
  // 多个撤销方提交节点位置，只有循环线程在用完本批事件指针后消费。
  folly::UMPSCQueue<std::list<HandlerWrapper>::iterator, true> deleteQueue_;
};

// 将连接轮流交给多个独立的事件循环。
class EventLoopPool {
 public:
  // 预建指定数量的循环，调用 add 前池大小必须大于零。
  EventLoopPool(size_t numThreads);

  // start and stop.
  // 各线程采用相同固定间隔，首个启动错误会中断后续启动。
  Result<Void> start(const std::string &threadName, Duration periodicPollInterval = Duration::zero());
  // 每个循环持有读取器副本，各自按事件批次观察配置变化。
  Result<Void> start(const std::string &threadName, EventLoop::IntervalGetter periodicPollIntervalGetter);
  // 逐个请求停止并等待，尚未轮到的循环仍可处理事件。
  void stopAndJoin();

  // add a event handler with interest events into event loop. Handlers go to the loops in turn, so N handlers
  // (connections) use min(N, numThreads) loops.
  // 只在选中的循环注册一次，传递事件位与周期轮询选择。
  Result<Void> add(const std::shared_ptr<EventLoop::EventHandler> &handler,
                   uint32_t interestEvents,
                   bool periodicPoll = false);

 private:
  // 池持有循环的强引用，处理器通过弱引用找到实际归属。
  std::vector<std::shared_ptr<EventLoop>> eventLoops_;
  // 并发注册用原子递增领取序号，失败也消耗本次序号。
  std::atomic<size_t> next_{0};
};

}  // namespace hf3fs::net
