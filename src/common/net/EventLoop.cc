#include "common/net/EventLoop.h"

#include <algorithm>
#include <chrono>
#include <folly/logging/xlog.h>
#include <limits>
#include <sys/epoll.h>
#include <sys/eventfd.h>

#include "common/net/Network.h"
#include "common/utils/Size.h"

namespace hf3fs::net {

// 为支持热更新的循环保存读取器，并复用固定间隔的初始化路径。
Result<Void> EventLoop::start(const std::string &threadName, IntervalGetter periodicPollIntervalGetter) {
  // 空函数无法取得首次等待时间。
  if (!periodicPollIntervalGetter) {
    // 在创建任何描述符前报告参数错误。
    return makeError(StatusCode::kInvalidArg, "periodic poll interval getter must be set");
  }
  // 把读取器移入循环，后台线程此后不依赖形参本身。
  periodicPollIntervalGetter_ = std::move(periodicPollIntervalGetter);
  // 在调用线程读取初值，让首次等待就采用当前配置。
  auto result = start(threadName, periodicPollIntervalGetter_());
  // 初始化失败时没有循环线程需要继续访问配置。
  if (!result) {
    // 释放读取器及其捕获，避免留下动态模式状态。
    periodicPollIntervalGetter_ = {};
  }
  // 将首次取值校验或内核初始化的结果交还启动方。
  return result;
}

// 建立等待集合和唤醒通道，准备完毕后才启动分派线程。
Result<Void> EventLoop::start(const std::string &threadName, Duration periodicPollInterval) {
  // 允许零表示禁用，负间隔无法作为轮询周期。
  if (periodicPollInterval < Duration::zero()) {
    // 拒绝无效初值，避免带错误期限进入等待循环。
    return makeError(StatusCode::kInvalidArg, "periodic poll interval must be non-negative");
  }
  // 在线程启动前保存首轮计算截止时间所需的间隔。
  periodicPollInterval_ = periodicPollInterval;

  // 1. init epoll fd.
  // 创建本线程独立的 epoll 实例，由成员托管其描述符。
  epfd_ = ::epoll_create(16_KB);
  // 创建失败时后续通知和业务描述符都无处登记。
  if (UNLIKELY(!epfd_.valid())) {
    XLOGF(ERR, "create epoll failed");
    // 将内核实例创建失败归为事件循环初始化错误。
    return makeError(RPCCode::kEpollInitError, "create epoll failed");
  }

  // 2. init event fd for notify.
  // 计数从零开始，非阻塞模式允许循环读尽通知后立即返回。
  eventfd_ = ::eventfd(0, EFD_NONBLOCK);
  // 没有可写的唤醒通道时不能启动可能无限等待的线程。
  if (UNLIKELY(!eventfd_.valid())) {
    XLOGF(ERR, "create eventfd failed");
    // 已创建的 epoll 描述符仍由成员负责释放。
    return makeError(RPCCode::kEpollInitError, "create eventfd failed");
  }

  // 3. add event fd into epoll.
  // 用空指针区分内部唤醒与持有包装节点的业务事件。
  struct epoll_event evt = {EPOLLIN | EPOLLET, {nullptr}};
  // 先登记通知通道，使线程进入等待后即可被停机方唤醒。
  int ret = ::epoll_ctl(epfd_, EPOLL_CTL_ADD, eventfd_, &evt);
  // 注册失败时内核无法把通知传给本循环。
  if (UNLIKELY(ret == -1)) {
    auto msg = fmt::format("add eventfd into epoll failed, epoll {}, eventfd {}, errno {}", epfd_, eventfd_, errno);
    XLOG(ERR, msg);
    // 向上返回添加失败及两个描述符的现场信息。
    return makeError(RPCCode::kEpollAddError, std::move(msg));
  }

  // 4. start loop in background thread.
  // 后台入口直接借用当前对象，析构前须等待它退出。
  thread_ = std::jthread(&EventLoop::loop, this);
  // 使用调用方提供的名称区分所属组件及循环编号。
  folly::setThreadName(thread_.get_id(), threadName);
  // 此时线程已创建，尚无须等待第一批事件到达。
  return Void{};
}

// 通过可累加的计数器打断等待，一次读取可以取走多次通知的累计值。
Result<Void> EventLoop::wakeUp() {
  // 每次唤醒只贡献一个计数，具体工作由停止位和删除队列指示。
  uint64_t val = 1;
  // 按 eventfd 要求一次写入完整的八字节计数。
  int ret = ::write(eventfd_, &val, sizeof(val));
  // 写失败时此处不重试，也不改变调用方已发布的状态。
  if (ret == -1) {
    auto msg = fmt::format("wake up epoll loop failed, eventfd {}, errno {}", eventfd_, errno);
    XLOG(ERR, msg);
    // 保留内核错误信息供调用方判断唤醒是否成功。
    return makeError(RPCCode::kEpollWakeUpError, std::move(msg));
  }
  // 写入完成无需等待循环实际处理通知。
  return Void{};
}

// 停止请求与等待线程结束分开，返回后线程不再触碰成员。
void EventLoop::stopAndJoin() {
  // 未启动或已经汇合时跳过通知和等待。
  if (thread_.joinable()) {
    // 先发布退出条件，使被唤醒的线程能在分派前退出。
    stop_ = true;
    // 唤醒失败也直接进入 join，若线程正无限期等待，就得靠其他事件或中断使其返回。
    wakeUp();
    // 等待当前回调和循环真正结束后再交还控制权。
    thread_.join();
  }
}

// 将处理器挂到稳定节点，再把该节点地址交给内核。
Result<Void> EventLoop::add(const std::shared_ptr<EventHandler> &handler, uint32_t interestEvents, bool periodicPoll) {
  // Serialize publication with both periodic snapshots and removal from callbacks.
  // 持锁直到注册成功或回滚，防止扫描或回调撤销看到半成品。
  auto lock = std::unique_lock(mutex_);
  // 只给主动轮询的连接分配轮转桶，其余统一放在末桶。
  auto bucketIndex = periodicPoll ? nextRegistrationBucket_ : kNonPeriodicBucketIndex;
  // 后续插入和失败回滚必须针对同一条链表。
  auto &bucket = handlerBuckets_[bucketIndex];
  // 在表头构造节点，其他已登记节点的地址不受影响。
  bucket.emplace_front(handler, bucketIndex);
  // 保存位置供撤销直接入队，无需遍历连接集合。
  handler->it_ = bucket.begin();
  // 记录实际所属循环，便于处理器析构时找回撤销入口。
  handler->eventLoop_ = weak_from_this();
  // 此地址在循环线程执行延迟删除前保持有效。
  auto *wrapper = &bucket.front();

  // 为本次注册组装内核要保存的掩码和回传数据。
  struct epoll_event event;
  // 由调用方选择读写事件和触发方式。
  event.events = interestEvents;
  // 事件返回时通过节点弱引用判断处理器是否仍然存活。
  event.data.ptr = wrapper;
  // 普通事件分派不取桶锁，内核接受注册后即可能回调，不能等 add 返回再填归属。
  int ret = ::epoll_ctl(epfd_, EPOLL_CTL_ADD, handler->fd(), &event);
  // 内核接受注册后才允许周期扫描选中该节点。
  if (ret == 0) {
    // 以释放语义发布参与状态，与扫描方的获取读取配对。
    wrapper->periodicPoll.store(periodicPoll, std::memory_order_release);
    // 非周期处理器不占用八个轮转位置。
    if (periodicPoll) {
      // 下一次周期注册进入相邻桶，末桶后回到零。
      nextRegistrationBucket_ = (nextRegistrationBucket_ + 1) % kPeriodicPollBucketCount;
    }
    // 返回时释放注册锁，后续快照可以看到完整节点。
    return Void{};
  }

  // remove from list if fail to add.
  // 内核未接受节点指针，可在当前锁内直接撤销插入。
  bucket.erase(handler->it_);
  // 清空已失效的位置，避免后续重复删除。
  handler->it_ = std::list<HandlerWrapper>::iterator{};
  // 解除失败注册留下的循环关联。
  handler->eventLoop_.reset();
  auto msg = fmt::format("add fd into epoll failed, epoll {}, fd {}, errno {}", epfd_, handler->fd(), errno);
  XLOG(ERR, msg);
  // 让接入方据此回滚连接池里已保存的强引用。
  return makeError(RPCCode::kEpollAddError, std::move(msg));
}

// 先撤销内核兴趣，再把节点交给用完当前事件批次的线程回收。
Result<Void> EventLoop::remove(EventHandler *handler) {
  // 将检查位置、撤销和置空串行化，避免两个调用方重复排队。
  auto lock = std::unique_lock(mutex_);
  // 默认迭代器表示没有仍需撤销的注册。
  if (handler->it_ == std::list<HandlerWrapper>::iterator{}) {
    XLOGF(DBG, "try to remove a invalid event handler, epoll {}, fd {}", epfd_, handler->fd());
    // 已移交回收的节点无需再次通知内核。
    return Void{};
  }

  // 使用登记时的描述符删除关注项，已返回的事件仍可能携带节点地址。
  int ret = ::epoll_ctl(epfd_, EPOLL_CTL_DEL, handler->fd(), nullptr);
  // 删除失败时保留原位置和轮询状态，避免提前释放内核可能引用的节点。
  if (ret == -1) {
    auto msg = fmt::format("remove fd from epoll failed, epoll {}, fd {}, errno {}", epfd_, handler->fd(), errno);
    XLOG(ERR, msg);
    // Transport 析构时不重试此错误，未入队的节点可留到循环析构。
    return makeError(RPCCode::kEpollDelError, std::move(msg));
  }

  // 先关闭周期入口，让持有旧快照的线程能观察到撤销。
  handler->it_->periodicPoll.store(false, std::memory_order_release);
  // 仅提交迭代器，当前批次的普通回调仍可访问节点。
  deleteQueue_.enqueue(handler->it_);
  // 在释放互斥锁前标记已撤销，后来的调用不会重复入队。
  handler->it_ = std::list<HandlerWrapper>::iterator{};
  // 队列自身支持并发访问，写通知时无需占用桶锁。
  lock.unlock();

  // wake up event loop if size of delete queue is greater than threshold.
  // 少量积压留到下次自然唤醒，达到阈值才主动通知。
  if (deleteQueue_.size() >= kDeleteQueueWakeUpLoopThreshold) {
    // 通知失败也不会撤回已排队的删除请求。
    wakeUp();
  }
  // 此时内核注册已撤销，节点回收可以晚于本次返回。
  return Void{};
}

// 每批先用完内核返回的指针，再清理节点并按期限补查一桶。
void EventLoop::loop() {
  XLOGF(INFO, "EventLoop::loop() started.");

  // 用线程局部副本跟踪动态间隔，避免每次计算都访问配置。
  auto periodicPollInterval = periodicPollInterval_;
  // 单调时钟使首次扫描期限不受系统时间校准影响。
  auto nextPoll = std::chrono::steady_clock::now() + periodicPollInterval;
  // 每次等待返回后检查停止位，包括超时和系统调用出错的情况。
  while (true) {
    // 1. wait events.
    // 限制一次分派的事件数，批次之间仍有机会清理和轮询。
    constexpr int kMaxEvents = 64;
    // 本轮只访问内核实际填充的前几个元素。
    struct epoll_event events[kMaxEvents];
    // While dynamically disabled, recheck at low frequency so idle loops can be enabled again.
    // 动态禁用时将等待超时设为一秒以便空闲时重新启用，固定禁用时可无限等待。
    int timeout = periodicPollIntervalGetter_ ? 1000 : -1;
    // 正间隔用下一桶的截止时间限制本次等待。
    if (periodicPollInterval > Duration::zero()) {
      // 剩余时间向上取整到毫秒，避免不足一毫秒时连续空转。
      auto remaining =
          std::chrono::ceil<std::chrono::milliseconds>(nextPoll - std::chrono::steady_clock::now()).count();
      // 正间隔覆盖上面的一秒默认值，已到期时传零，超长等待截到 int 可表示的毫秒数。
      timeout = std::clamp<int64_t>(remaining, 0, std::numeric_limits<int>::max());
    }
    // 就绪数为零时跳过分派，仍要执行删除和期限检查。
    int n = ::epoll_wait(epfd_, events, kMaxEvents, timeout);
    // 出错时循环下标不会进入事件数组，非信号中断才记录错误。
    if (n == -1) {
      XLOGF_IF(ERR, errno != EINTR, "epoll_wait failed, errno {}, retry", errno);
      // Still check the deadline when interrupted, so signals cannot starve polling.
    }
    // 停止优先于本批就绪事件和待删除队列。
    if (stop_) {
      // 直接退出，剩余链表节点随循环对象释放。
      break;
    }

    // 2. handle events.
    // 逐个消费本批事件，期间不从链表摘除任何包装节点。
    for (int i = 0; i < n; ++i) {
      // 取出登记时的指针以及内核报告的实际事件位。
      auto &evt = events[i];
      // 空指针专属于内部通知，无需尝试锁定业务对象。
      if (evt.data.ptr == nullptr) {
        // waked up by event fd. read all.
        // 只需消费累计计数，通知原因另由共享状态表示。
        uint64_t val;
        // 边沿触发下连续读取累计值，读到非正结果即停，未单独重试 EINTR。
        while (::read(eventfd_, &val, sizeof(val)) > 0) {
        }
        // 跳过业务回调，继续检查同批其他描述符。
        continue;
      }

      // 还原注册时交给内核的链表节点地址。
      auto wrapper = reinterpret_cast<HandlerWrapper *>(evt.data.ptr);
      // 普通事件只检查弱引用，即使 remove 已清除周期标志，本批仍可回调存活的对象。
      if (auto handler = wrapper->handler.lock()) {
        // 在循环线程传递真实事件位，连接据此决定是否启动读写任务。
        handler->handleEvents(evt.events);
      }
    }

    // 3. handle remove.
    // 没有积压时跳过加锁，后到的撤销可留给下一轮。
    if (!deleteQueue_.empty()) {
      // 与注册和撤销共用桶锁，避免修改链表时其他线程也在访问。
      auto lock = std::unique_lock(mutex_);
      // 每次出队取得待回收节点的原始位置。
      std::list<HandlerWrapper>::iterator it;
      // limit the number of deletions in a single iteration.
      // 每批最多摘除 128 个节点，剩余积压不会缩短下一次 epoll_wait 的等待时间。
      for (auto i = 0ul; i < kDeleteQueueWakeUpLoopThreshold && deleteQueue_.try_dequeue(it); ++i) {
        // 本批内核指针已用完，可按节点保存的桶号安全摘除。
        handlerBuckets_[it->bucketIndex].erase(it);
      }
    }

    // 仅动态模式在每批结束时重新读取间隔。
    if (periodicPollIntervalGetter_) {
      // 每批只取一次值，使本轮比较和期限更新使用同一配置。
      auto interval = periodicPollIntervalGetter_();
      // 间隔不变就保留原期限，防止频繁事件不断推迟扫描。
      if (interval != periodicPollInterval) {
        // 新间隔影响本轮到期判断和下一次内核等待。
        periodicPollInterval = interval;
        // 从观察到变化时重新计时，重新启用时不追补暂停期间的扫描。
        nextPoll = std::chrono::steady_clock::now() + periodicPollInterval;
      }
    }

    // Check after every batch, including when other fds keep epoll continuously ready.
    // 仅启用且到期时扫描，即使内核持续返回事件也检查时钟。
    if (periodicPollInterval > Duration::zero() && std::chrono::steady_clock::now() >= nextPoll) {
      // 本轮只推进一个桶，限制一次补查的工作量。
      pollNextBucket();
      // This is a per-bucket delay. Do not catch up by scanning multiple buckets at once.
      // 从回调结束后计算下一次期限，慢回调不会引起连续追赶。
      nextPoll = std::chrono::steady_clock::now() + periodicPollInterval;
    }
  }

  XLOGF(INFO, "EventLoop::loop() stopped.");
}

// 在锁内选出候选对象，在锁外逐项确认是否仍需补查。
void EventLoop::pollNextBucket() {
  // 同时保留可复查标志的节点地址和维持对象生命的强引用。
  std::vector<std::pair<HandlerWrapper *, std::shared_ptr<EventHandler>>> handlers;
  {
    // 在同一临界区内读取桶大小和遍历，阻止并发插入改动快照范围。
    auto lock = std::unique_lock(mutex_);
    // 仅选中当前周期桶，永远不扫描最后的非周期链表。
    auto &bucket = handlerBuckets_[nextPollBucket_];
    // 即使本桶为空也前进，避免其他桶长期得不到检查。
    nextPollBucket_ = (nextPollBucket_ + 1) % kPeriodicPollBucketCount;
    // 以节点数作为快照容量上限，减少锁内扩容。
    handlers.reserve(bucket.size());
    // 逐一筛掉已申请撤销或处理器已销毁的节点。
    for (auto &wrapper : bucket) {
      // 撤销方在同一把锁内先清标志再入队，尚未摘除的待删节点在此跳过。
      if (wrapper.periodicPoll.load(std::memory_order_acquire)) {
        // 成功提升弱引用才能让回调目标存活至锁外分派。
        if (auto handler = wrapper.handler.lock()) {
          // 转移强引用，避免在持锁区释放最后一个持有者而重入撤销。
          handlers.emplace_back(&wrapper, std::move(handler));
        }
      }
    }
  }

  // Callbacks and shared_ptr destruction must run outside mutex_: either may remove
  // a handler. Wrappers remain alive until this thread next consumes deleteQueue_.
  // 此时已释放桶锁，前一个回调也可能撤销后面的处理器。
  for (auto &[wrapper, handler] : handlers) {
    // 再检查一次撤销标志，检查通过后仍可能与撤销并发。
    if (wrapper->periodicPoll.load(std::memory_order_acquire)) {
      // Transport 将零掩码传给 IBSocket::poll，未读到通道通知也会在重新订阅前后各查一次完成队列。
      handler->handleEvents(0);
    }
  }
}

// 按线程预算预建同样数量的循环对象，暂不启动线程。
EventLoopPool::EventLoopPool(size_t numThreads)
    // 先确定槽位数，后续轮转直接按该长度取模。
    : eventLoops_(numThreads, nullptr) {
  // 各槽独立创建，避免多个线程共用同一组内核事件。
  for (auto &eventLoop : eventLoops_) {
    // 共享所有权使处理器可以通过弱引用反查循环。
    eventLoop = EventLoop::create();
  }
}

// 为所有循环采用统一的固定轮询间隔。
Result<Void> EventLoopPool::start(const std::string &threadName, Duration periodicPollInterval) {
  // 线程名后缀从零起，便于对应池内位置。
  int idx = 0;
  // 逐个启动，已启动的循环在后续失败时仍由池持有。
  for (auto &eventLoop : eventLoops_) {
    // 首个错误立即记录并返回，此处不会回滚先前线程。
    RETURN_AND_LOG_ON_ERROR(eventLoop->start(threadName + std::to_string(idx++), periodicPollInterval));
  }
  // 所有槽位均已完成启动调用。
  return Void{};
}

// 让各循环独立读取同一配置来源的最新间隔。
Result<Void> EventLoopPool::start(const std::string &threadName, EventLoop::IntervalGetter periodicPollIntervalGetter) {
  // 动态模式同样按启动顺序为线程编号。
  int idx = 0;
  // 逐个传入读取器副本，避免首个循环移走后续循环的配置来源。
  for (auto &eventLoop : eventLoops_) {
    // 任一循环启动失败即返回，剩余槽位不会启动。
    RETURN_AND_LOG_ON_ERROR(eventLoop->start(threadName + std::to_string(idx++), periodicPollIntervalGetter));
  }
  // 完成所有读取器初值校验及对应线程启动。
  return Void{};
}

// 等待池内每个循环停止后再让上层清理连接。
void EventLoopPool::stopAndJoin() {
  // 按槽位顺序停止，未启动的循环会自行跳过。
  for (auto &eventLoop : eventLoops_) {
    // 当前线程汇合后才向下一个循环请求停止。
    eventLoop->stopAndJoin();
  }
}

// 每次注册只选择一个循环，由该循环承担后续分派。
Result<Void> EventLoopPool::add(const std::shared_ptr<EventLoop::EventHandler> &handler,
                                uint32_t interestEvents,
                                bool periodicPoll) {
  // 原子操作仅分配轮转序号，池必须非空且槽位在注册期间保持固定。
  auto &eventLoop = eventLoops_[next_.fetch_add(1, std::memory_order_relaxed) % eventLoops_.size()];
  // 直接返回所选循环的登记结果，失败时不换线程重试。
  return eventLoop->add(handler, interestEvents, periodicPoll);
}

}  // namespace hf3fs::net
