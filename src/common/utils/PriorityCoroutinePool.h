#pragma once

#include <folly/Random.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/experimental/coro/Baton.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/logging/xlog.h>
#include <mutex>
#include <optional>

#include "common/app/ApplicationBase.h"
#include "common/utils/CPUExecutorGroup.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/PriorityUnboundedQueue.h"

namespace hf3fs {

/** Like CoroutinePool, but use PriorityUnboundedQueue in order to support tasks with priority. */
// 元数据回收池沿用通用池配置名，实际调度策略由队列类型决定。
struct PriorityCoroutinePoolConfig : public ConfigBase<PriorityCoroutinePoolConfig> {
  // 配置只接受正并发数，停机时由池内部直接指定零。
  CONFIG_HOT_UPDATED_ITEM(coroutines_num, 64u, ConfigCheckers::checkPositive);
  // unused, just for compatibility
  // 保留旧配置键，默认无界队列不按该值限制积压。
  CONFIG_HOT_UPDATED_ITEM(queue_size, 1024u);
  // 当前池只使用一个队列对象，不按此开关建立窃取队列。
  CONFIG_HOT_UPDATED_ITEM(enable_work_stealing, false);
};

// 默认队列按优先级取件，文件回收可替换为按类别分配运行名额的 GcWorkerQueue。
template <class Job, class Queue = PriorityUnboundedQueue<std::optional<Job>>>
class PriorityCoroutinePool {
 public:
  // 各种任务和队列共用同一套热更新配置。
  using Config = PriorityCoroutinePoolConfig;

  // 借用外部配置，队列采用自身的默认构造方式。
  PriorityCoroutinePool(const Config &config)
      : config_(config) {}
  // 目录回收传入一个业务优先级，默认队列另留紧急通道。
  PriorityCoroutinePool(const Config &config, uint8_t numPriorities)
      : config_(config),
        queue_(numPriorities) {}
  // 析构前等待消费者结束并释放尚未执行的任务。
  ~PriorityCoroutinePool() { stopAndJoin(); }

  // 处理函数接管已选任务，返回后才能归还所属类别的运行名额。
  using Handler = std::function<CoTask<void>(Job job)>;
  // 安装处理函数和执行器组后启动消费者，再订阅并发数更新。
  Result<Void> start(Handler handler, CPUExecutorGroup &grp) {
    // 所有工作协程共用此回调，回收服务在其中运行 runGcJob。
    handler_ = std::move(handler);
    // 后续扩容仍要从该组选择执行器，组的寿命须覆盖池的使用期。
    executorGroup_ = &grp;
    // 首次按当前配置补足消费者。
    auto result = setCoroutinesNum(config_.coroutines_num());
    // 配置更新回调重新读取目标数，单独调用配置的 setter 不触发此回调。
    guard_ = config_.addCallbackGuard([this] { setCoroutinesNum(config_.coroutines_num()); });
    // 返回首次调整的结果，不等待消费者开始取件。
    return result;
  }

  // 调用方先停止投递和手动调容，池等待已取走的任务收尾，再销毁剩余积压。
  void stopAndJoin() {
    // 只让首次调用执行停机，重复调用直接返回。
    if (stopped_.test_and_set()) {
      XLOGF(DBG, "coroutines pool {} is already stopped.", fmt::ptr(this));
      return;
    }
    // 未启动的池没有注册配置回调，也能直接析构。
    if (guard_) {
      // callbacks run under the config mutex, so after dismiss() returns no resize can be in
      // flight anymore
      // 等在途配置回调离开配置锁，防止缩到零后又被回调扩容。
      guard_->dismiss();
    }
    // ask every worker to exit right after its current job: the sentinels take the urgent lane
    // ahead of all queued jobs, so the backlog is dropped instead of drained and a restart is
    // never delayed by it
    // 按当前目标数补发紧急退出标记，先前缩容已发出的标记仍然有效。
    setCoroutinesNum(0);
    // 释放池自身的计数，即使从未启动也能触发完成通知。
    afterCoroutineStop();  // release the self token
    // 等最后一个计数释放后再由停机线程独占清理队列。
    folly::coro::blockingWait(baton_);
    // jobs still in the queue will never run: drop them now so that destroying them (e.g.
    // breaking their promises) unblocks anyone waiting on results, instead of hanging until the
    // pool itself is destructed
    // 逐个销毁剩余的 GC 闭包，不调用 runGcJob，也不会在这里改写持久化回收记录。
    while (queue_.try_dequeue());
    XLOGF(INFO, "coroutines pool {} is stopped", fmt::ptr(this));
  }

  // 业务优先级交给队列解释，提交方需在停机前停止生产。
  void enqueue(Job job, typename Queue::Priority priority) { queue_.addWithPriority(std::move(job), priority); }

  // resizes the pool. hot updates of config_.coroutines_num() arrive here via the callback
  // registered in start(), but only ConfigBase::update() fires config callbacks: owners holding
  // a standalone config copy must call this directly, set_coroutines_num() alone resizes nothing.
  // GcManager 持有独立配置副本时直接调用此接口调整工作协程数。
  Result<Void> setCoroutinesNum(uint32_t num) {
    // 串行计算目标差额和投递退出信号，避免并发调整重复增减。
    auto lock = std::unique_lock(mutex_);
    // 目标未变就无需再投递，之前安排退出的协程可能仍在运行。
    if (num == coroutinesNum_) {
      return Void{};
    }
    XLOGF(INFO, "pool {} coroutines num {} -> {}", fmt::ptr(this), coroutinesNum_, num);
    // 文件回收并发数少于五时交替按优先级和轮转顺序取件，至少五时优先补足各通道保留名额。
    queue_.setConcurrency(num);
    // 扩容只需补齐相对上次目标的差额。
    if (coroutinesNum_ < num) {
      // 每安排一个新循环就推进一次目标计数。
      for (; coroutinesNum_ < num; ++coroutinesNum_) {
        // count first so that currentRunning_ can never reach zero while a spawn is pending
        // 调度前登记存活计数，防止新协程先退出再被计入。
        ++*currentRunning_.lock();
        // 在外部执行器组轮流启动循环，退出由作用域清理统一报告。
        run().scheduleOn(&executorGroup_->pickNext()).start();
      }
    } else {
      // ask the extra workers to exit; the urgent lane is ahead of all user jobs
      // 每减少一个目标名额就要求任意一个消费者退出。
      for (; coroutinesNum_ > num; --coroutinesNum_) {
        // 空任务走紧急通道，已开始的业务不会被中断。
        queue_.addUrgent(std::nullopt);
      }
    }
    // 调整指令已发出，缩容完成要等消费者实际读到哨兵。
    return Void{};
  }

 private:
  // 每个循环持有自己的消费上下文，取件和归还名额配对进行。
  CoTask<void> run() {
    // 取件失败和读到哨兵都会释放一次存活计数。
    SCOPE_EXIT { afterCoroutineStop(); };
    // 默认队列返回自身引用，文件回收队列返回记录当前类别的消费者对象。
    auto &&consumer = queue_.consumer();
    // 完成上一项后再选下一项，避免覆盖尚未归还的类别记录。
    while (true) {
      // 把取件异常和成功取到的空哨兵分开判断。
      auto result = co_await co_awaitTry(consumer.co_dequeue());
      // 取件异常使本循环退出，目标数不变，再次设置相同目标也不会补建消费者。
      if (UNLIKELY(result.hasException())) {
        XLOGF(ERR, "a coroutine in pool {} is stopped (exception: {})", fmt::ptr(this), result.exception().what());
        break;
      // 成功取到空值表示缩容或停机，无需归还业务名额。
      } else if (!result->has_value()) {
        XLOGF(DBG, "a coroutine in pool {} exits on sentinel", fmt::ptr(this));
        break;
      }
      // 等业务协程返回并保留异常，确保后面仍能归还名额。
      auto handlerResult = co_await co_awaitTry(handler_(std::move(**result)));
      // 文件回收按取件时记下的通道归还名额，即使处理协程报错也先归还，目录回收队列无需记账。
      consumer.complete();
      // 处理异常触发 DFATAL，若日志未终止进程则循环继续取件。
      if (UNLIKELY(handlerResult.hasException())) {
        // keep the worker alive: losing it silently would desync coroutinesNum_ from the real
        // number of workers and break later resizes
        XLOGF(DFATAL, "pool {} handler has exception: {}", fmt::ptr(this), handlerResult.exception().what());
      }
    }
  }

  // 池自身与每个退出的消费者共用同一计数释放路径。
  void afterCoroutineStop() {
    // the pool may be destructed as soon as stopAndJoin() is unblocked, so the post must happen
    // after the lock is released and must be the last member access; unlike DynamicCoroutinesPool
    // there is no owned-executor join() to keep the pool alive while a worker unwinds
    // 把是否需要唤醒停机方的判断带出锁的作用域。
    bool last;
    {
      // 与扩容登记共用计数锁，避免多个退出者丢失减量。
      auto guard = currentRunning_.lock();
      // 只有最后一个释放者能观察到减后为零。
      last = --*guard == 0;
    }
    // 其余释放者无需访问完成信号。
    if (last) {
      // 必须先释放计数锁，发出信号后停机线程即可清理队列并销毁池及其锁。
      baton_.post();
    }
  }

  // 外部配置必须在回调注销前保持有效。
  const Config &config_;
  // 队列封装优先级选择和紧急退出通道。
  Queue queue_;
  // 启动时保存的业务入口，可被多个消费者同时调用。
  Handler handler_;
  // 借用执行器组，池本身不负责关闭组内线程。
  CPUExecutorGroup *executorGroup_ = nullptr;
  // 保护目标协程数及调整操作，消费者退出只拿独立的计数锁。
  std::mutex mutex_;
  // 记录已安排的目标数量，可能小于尚未读到哨兵的实际存活数。
  uint32_t coroutinesNum_{0};
  // starts at 1: the extra self token is released in stopAndJoin, which also covers pools that
  // are destructed without ever being started
  // 初值一代表池自身，另计所有已登记但尚未退出的消费者。
  folly::Synchronized<uint32_t, std::mutex> currentRunning_{1};
  // 计数归零时一次性通知停机线程。
  folly::coro::Baton baton_;
  // 持有配置订阅，停机时先注销再缩容。
  std::unique_ptr<ConfigCallbackGuard> guard_;
  // 防止重复投递哨兵和重复释放池自身的计数。
  std::atomic_flag stopped_{false};
};

}  // namespace hf3fs
