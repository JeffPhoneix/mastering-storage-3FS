#pragma once

#include <folly/Random.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/CurrentExecutor.h>
#include <folly/experimental/coro/Sleep.h>

#include "common/utils/BoundedQueue.h"
#include "common/utils/CPUExecutorGroup.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"

namespace hf3fs {

// 各种任务共用同一配置类型，调用方无需为每种 Job 重定义参数。
struct CoroutinesPoolBase {
  // 分队时构造函数和各个 run 都按协程数推算队列下标，初始化期间须保持分队开关和协程数一致。
  class Config : public ConfigBase<Config> {
    // 每次 start 启动的消费者数，设为零时即使启动返回成功也无人取件。
    CONFIG_ITEM(coroutines_num, 64u);
    // 共享时为整队容量，分队时用作计算每队容量的总预算。
    CONFIG_ITEM(queue_size, 1024u);
    // 开启后消费者优先取本队任务，等待超时才尝试其他队列。
    CONFIG_ITEM(enable_work_stealing, false);

   public:
    // FUSE 的周期同步配置在默认值上单独调整协程数。
    Config() = default;
    // 显式构造允许调用方同时指定并发数、积压预算和窃取策略。
    Config(uint32_t coroutinesNum, uint32_t queueSize, bool enableWorkStealing = false) {
      // 协程数也决定启用窃取时需要多少个队列。
      set_coroutines_num(coroutinesNum);
      // 队列满后提交者要等消费者归还空位。
      set_queue_size(queueSize);
      // 省略最后一个参数时所有协程竞争同一队列。
      set_enable_work_stealing(enableWorkStealing);
    }
  };
};

// 固定数量的消费者接收可移动任务，例如 FUSE 周期同步提交的 inode 编号。
template <class Job>
class CoroutinesPool : public CoroutinesPoolBase {
 public:
  // 借用配置并接管可选的执行器保活令牌，此时只建队列。
  CoroutinesPool(const Config &config, std::optional<folly::CPUThreadPoolExecutor::KeepAlive<>> executor = std::nullopt)
      : config_(config),
        executor_(std::move(executor)) {
    // 分队模式让每个工作协程拥有一个首选队列。
    if (config_.enable_work_stealing()) {
      // 此路径要求协程数非零，下面按它平分容量。
      auto coroutinesNum = config_.coroutines_num();
      // 向上取整使各队等长，实际总容量可能超过配置预算。
      auto queueSizePerCoroutine = (config_.queue_size() + coroutinesNum - 1) / coroutinesNum;
      // 按启动时传给 run 的序号依次建队。
      for (auto i = 0u; i < coroutinesNum; ++i) {
        // 各队单独限制积压，其他队有空位也不会解除本队的背压。
        funcQueues_.push_back(std::make_unique<Queue>(queueSizePerCoroutine));
      }
    } else {
      // 共享模式只分配下标为零的队列，全部容量都可供任意消费者使用。
      funcQueues_.push_back(std::make_unique<Queue>(config_.queue_size()));
    }
  }
  // 在队列和取消源销毁前等工作协程退出。
  ~CoroutinesPool() { stopAndJoin(); }

  // 池只等待处理函数结束，例如 SessionManager 的回调等待 CloseTask::run，但不把关闭结果传回清理协程。
  using Handler = std::function<CoTask<void>(Job job)>;
  // 此重载把所有消费者调度到构造时指定的执行器。
  Result<Void> start(Handler handler) {
    // 未传保活令牌时无法选定执行器，须改用执行器组重载。
    if (UNLIKELY(!executor_.has_value())) {
      auto msg = fmt::format("CoroutinesPool@{} does not have an executor", fmt::ptr(this));
      XLOG(ERR, msg);
      // 在启动任何协程前向调用者返回配置错误。
      return makeError(StatusCode::kInvalidConfig, std::move(msg));
    }
    // 读取本轮要启动的消费者总数。
    auto coroutinesNum = config_.coroutines_num();
    // 每个序号启动一个长驻的取件循环。
    for (auto i = 0u; i < coroutinesNum; ++i) {
      // 保存循环的完成句柄，供停机时逐个等待。
      futures_.push_back(run(handler, i).scheduleOn(*executor_).start());
    }
    // 启动成功只表示已提交这些循环。
    return Void{};
  }

  // SessionManager 等调用方提供外部执行器组，由组轮流分配消费者。
  Result<Void> start(Handler handler, CPUExecutorGroup &executor) {
    // 消费者数由池配置决定，可以与组内执行器数不同。
    auto coroutinesNum = config_.coroutines_num();
    // 每个循环持有处理函数副本，只有分队模式才用序号选择首选队列。
    for (auto i = 0u; i < coroutinesNum; ++i) {
      // 每次启动都推进组的轮选游标，结束时仍由本池等待句柄。
      futures_.push_back(run(handler, i).scheduleOn(&executor.pickNext()).start());
    }
    // 无需等待首个任务到达即可返回。
    return Void{};
  }

  // 请求停止取件并等待循环结束，调用方应先停止投递，池不保证清空积压。
  void stopAndJoin() {
    // 只有首次调用负责等待，后续调用不会再次等待首个调用完成。
    if (stopped_.test_and_set()) {
      XLOGF(DBG, "coroutines pool {} is already stopped.", fmt::ptr(this));
      return;
    }
    // 取消只传给取件操作，若取件同时成功，run 仍会等待这项业务结束。
    cancel_.requestCancellation();
    // 对照启动时保存的句柄等待每一个消费者。
    for (auto &future : futures_) {
      // 这里只等待就绪，不提取或重抛处理函数的异常。
      future.wait();
    }
    // 循环均已结束，释放句柄持有的状态。
    futures_.clear();
    // 仅构造时传入的执行器令牌由本池持有。
    if (executor_.has_value()) {
      // 释放保活引用，执行器本身的关闭由其所有者负责。
      executor_->reset();
    }
    XLOGF(INFO, "coroutines pool {} is stopped", fmt::ptr(this));
  }

  // 同步提交会阻塞到选中队列有空位，不等待任务执行。
  void enqueueSync(Job job) { pickQueue().enqueue(std::move(job)); }
  // 满队时挂起等空位，停池用的取消令牌不会传给等待入队的协程。
  CoTask<void> enqueue(Job job) { co_await pickQueue().co_enqueue(std::move(job)); }

 protected:
  // 有界队列用两个信号量分别记录可写空位和可读任务。
  using Queue = BoundedQueue<Job>;
  // 池独占队列对象，消费者只借用队列集合。
  using QueuePtr = std::unique_ptr<Queue>;

  // 提交端只选一次目标队列，不探测其他队列的负载。
  Queue &pickQueue() {
    // 随机下标落在现有队列范围内，共享模式必定选中零。
    auto n = folly::Random::rand32(0, funcQueues_.size());
    // 返回引用供两种提交接口共用。
    return *funcQueues_[n];
  }

  // 每个消费者独立维护探测顺序，跨多次取件保留游标。
  struct WorkStealingJobTaker {
    // 用自身序号和消费者总数构造候选表，队列仍归池所有。
    WorkStealingJobTaker(bool enableWorkStealing,
                         size_t selfIndex,
                         size_t totalRunners,
                         const std::vector<QueuePtr> &qs)
        // 共享时所有序号都映射到唯一队列。
        : self(enableWorkStealing ? selfIndex : 0),
          queues(qs) {
      // 关闭窃取时保留空候选表，取件无需启动计时器。
      if (enableWorkStealing) {
        // 遍历所有消费者对应的队列序号。
        for (size_t i = 0; i < totalRunners; ++i) {
          // 本队在每轮开头已经等待过，排除重复探测。
          if (i != selfIndex) {
            // 只保存索引，窃取时再访问对应队列。
            others.push_back(i);
          }
        }
        // 各消费者分别打乱顺序，减少同时访问同一个候选队列的机会。
        std::shuffle(others.begin(), others.end(), folly::ThreadLocalPRNG{});
      }
    }

    // 优先等待本队，若有其他队列则每次超时只探测一个。
    CoTask<Job> take() {
      // 共享队列或只有一个消费者时没有可窃取的目标。
      if (others.empty()) {
        // 直接挂起到取得任务或收到池的取消请求。
        co_return co_await queues[self]->co_dequeue();
      }

      // 探测失败就重新等待本队，直至拿到任务或等待抛出异常。
      while (true) {
        // 限时等待有值说明已经从本队取走任务。
        if (auto maybeJob = co_await timedWait(*queues[self]); maybeJob) {
          // 将已出队任务交给处理循环，避免再次消费。
          co_return std::move(*maybeJob);
        }

        // 取模循环访问候选表，成功窃取后下次仍从后继位置开始。
        auto otherIndex = others[nextIndex++ % others.size()];
        // 只尝试立即出队，避免因别队为空而错过本队的新任务。
        if (auto maybeJob = queues[otherIndex]->try_dequeue(); maybeJob) {
          // 将窃取成功的任务交给当前消费者执行。
          co_return std::move(*maybeJob);
        }
      }
      __builtin_unreachable();
    }

    // 区分已出队、局部超时和池级取消，避免超时竞争吞掉任务。
    CoTask<std::optional<Job>> timedWait(Queue &queue) {
      // 每轮给首选队列五毫秒等待时间。
      static constexpr auto timeout = std::chrono::milliseconds(5);
      // 同时保留睡眠和出队结果，便于检查计时结束时出队是否也已成功。
      auto [sleepResult, dequeueResult] =
          co_await folly::coro::collectAnyNoDiscard(folly::coro::sleep(timeout), queue.co_dequeue());
      // 先检查出队结果，即使计时结束或停池取消同时到达，也不能丢掉已取出的任务。
      if (dequeueResult.hasValue()) {
        co_return std::move(dequeueResult).value();
      }
      // the pool is being stopped: propagate the cancellation to the caller.
      // 读取外层取件令牌，区分停机与本轮竞速引发的取消。
      auto token = co_await folly::coro::co_current_cancellation_token;
      // 池已要求停止时不能再转向其他队列。
      if (token.isCancellationRequested()) {
        // 将停机信号传到 run 的取件异常分支。
        throw OperationCancelled{};
      }
      // rethrow unexpected exceptions from co_dequeue. an OperationCancelled here (or an empty Try)
      // just means the dequeue was cancelled by collectAnyNoDiscard after the sleep timed out.
      // 非取消类异常意味着出队失败，不能当成普通超时继续探测。
      if (dequeueResult.hasException() && !dequeueResult.template hasException<OperationCancelled>()) {
        // 交给外层的 co_awaitTry 记录并终止该消费者。
        dequeueResult.throwUnlessValue();
      }
      // 局部等待超时用空值通知 take 尝试窃取。
      co_return std::nullopt;
    }

    // 当前消费者优先等待的队列下标。
    size_t self;
    // 下一次探测的位置，跨任务递增。
    size_t nextIndex = 0;
    // 随机排列的其他队列下标，空表关闭限时等待。
    std::vector<size_t> others;
    // 借用池成员，停机等待所有循环后才能销毁。
    const std::vector<QueuePtr> &queues;
  };

  // 每个工作协程串行取件并等待对应的业务处理结束。
  CoTask<void> run(Handler handler, size_t queueIndex) {
    // 取件器只初始化一次，使随机顺序和游标跨轮次有效。
    WorkStealingJobTaker taker(config_.enable_work_stealing(), queueIndex, config_.coroutines_num(), funcQueues_);
    // 只有取件终止或处理函数异常才结束长驻循环。
    while (true) {
      // 只给取件操作绑定池令牌，并将其异常包装为可检查的结果。
      auto result = co_await co_awaitTry(co_withCancellation(cancel_.getToken(), taker.take()));
      // 收到取消后正常结束，本轮没有任务交给处理函数。
      if (UNLIKELY(result.template hasException<OperationCancelled>())) {
        XLOGF(DBG, "a coroutine in pool {} is stopped", fmt::ptr(this));
        break;
      // 其他取件异常也终止该循环，池不会自动补建消费者。
      } else if (result.hasException()) {
        XLOGF(ERR, "a coroutine in pool {} is stopped (exception: {})", fmt::ptr(this), result.exception().what());
        break;
      }
      // 业务重试由处理函数决定，例如 MetaClientImpl::runCloseTask 会将需重试的请求放回定时表。
      // 处理函数的异常不在上面的取件检查范围内，会结束本循环并存入对应的 future。
      co_await handler(std::move(*result));
    }
  }

 private:
  // 配置由外部持有，至少要覆盖建队和消费者初始化。
  const Config &config_;
  // 单执行器重载依靠此令牌维持执行器生命周期。
  std::optional<folly::CPUThreadPoolExecutor::KeepAlive<>> executor_;
  // 构造后队列布局固定，生产者与消费者并发访问队列内容。
  std::vector<QueuePtr> funcQueues_;

  // 一次停机请求通知全部取件等待者。
  CancellationSource cancel_;
  // 每个元素代表一个工作循环的结束，不能用来等待某个任务。
  std::vector<folly::SemiFuture<Void>> futures_;
  // 原子标记只分配一次收尾责任，不拦截后续提交。
  std::atomic_flag stopped_{false};
};

}  // namespace hf3fs
