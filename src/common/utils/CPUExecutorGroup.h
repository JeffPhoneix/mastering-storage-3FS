#pragma once

#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/executors/thread_factory/ThreadFactory.h>
#include <folly/lang/Align.h>

#include "common/utils/ConfigBase.h"
#include "common/utils/ConstructLog.h"
#include "common/utils/Duration.h"

namespace hf3fs {
// 将线程预算组织为若干 CPU 线程池，分片内的队列共享方式由策略决定。
class CPUExecutorGroup {
 public:
  // 策略同时决定每池线程数量以及空闲线程可以访问哪些任务队列。
  enum class ExecutorStrategy {
    // 分片内所有线程共用 Folly 默认队列。
    SHARED_QUEUE,            // fallback to CPUThreadPoolExecutor
    // 分片内共用一条队列，并用节流信号量控制唤醒。
    SHARED_QUEUE_THROTTLED,  // shared queue with ThrottledLifoSem to avoid thundering wakeups
    // 每个线程只消费自己的队列。
    SHARED_NOTHING,
    // 每线程一条队列，可尝试从同分片其他线程取任务。
    WORK_STEALING,
    // 在含本队列的至多四条相邻队列间探测。
    ROUND_ROBIN,
    // 每四个线程共用一个池和一条队列。
    GROUP_WAITING_4,
    // 每八个线程共用一个池和一条队列。
    GROUP_WAITING_8,
    // Same queue topology as the corresponding strategy, with ThrottledLifoSem.
    // Uses Folly defaults unless wakeUpInterval/spinMax is configured. A single-worker queue has no
    // inter-worker wakeup chain; it still benefits from the semaphore fast path.
    // 独立队列使用可配置的节流信号量。
    SHARED_NOTHING_LIFO_THROTTLED,
    // 四线程共享队列使用节流唤醒。
    GROUP_4_LIFO_THROTTLED,
    // 八线程共享队列使用节流唤醒。
    GROUP_8_LIFO_THROTTLED,
  };

  // 从配置创建执行器组时采用这里的默认值和时长校验。
  struct Config : public ConfigBase<Config> {
    // 全组线程总数，分组策略要求能拆成完整的小组。
    CONFIG_ITEM(threadCount, 32);
    // 配置入口默认轮询邻近队列，显式线程数构造入口另有默认值。
    CONFIG_ITEM(strategy, ExecutorStrategy::ROUND_ROBIN);
    // Applies only to ThrottledLifoSem strategies; unset preserves Folly defaults.
    // 可选的唤醒间隔，只有节流策略会传给信号量。
    CONFIG_ITEM(wakeUpInterval, std::optional<Duration>{}, [](const auto &value) {
      // 缺省保留库默认值，显式指定时允许零并拒绝负数。
      return !value || value->count() >= 0;
    });
    // 等待信号量时的自旋时长上限，未设置和显式零值分别传递。
    CONFIG_ITEM(spinMax, std::optional<Duration>{}, [](const auto &value) { return !value || value->count() >= 0; });
  };

  // 按完整线程组切分预算，分片校验失败或任一可选时长为负时抛出 StatusException。
  CPUExecutorGroup(uint32_t threadCount,
                   std::string name,
                   ExecutorStrategy executorStrategy = ExecutorStrategy::SHARED_QUEUE,
                   std::shared_ptr<folly::ThreadFactory> threadFactory = nullptr,
                   uint32_t shardCount = 1,
                   bool bindNuma = false,
                   std::optional<Duration> wakeUpInterval = std::nullopt,
                   std::optional<Duration> spinMax = std::nullopt);

  // Partition the thread budget into independent queue groups, preserving each strategy within a shard.
  // 预检分组整除性和分片数量，失败以参数错误返回，尚未创建线程。
  static Result<Void> validateShardCount(uint32_t threadCount, ExecutorStrategy strategy, uint32_t shardCount);

  // 从配置创建单分片组，可用外部工厂接管线程创建。
  CPUExecutorGroup(std::string name,
                   const Config &config,
                   std::shared_ptr<folly::ThreadFactory> threadFactory = nullptr)
      // 委托主构造函数统一校验线程预算和节流时长。
      : CPUExecutorGroup(config.threadCount(),
                         std::move(name),
                         config.strategy(),
                         std::move(threadFactory),
                         // 配置入口固定一个分片并关闭额外的节点绑定。
                         1,
                         false,
                         // 透传两个可选时长，保留未设置状态。
                         config.wakeUpInterval(),
                         config.spinMax()) {}

  // 析构时逐池等待工作线程退出。
  ~CPUExecutorGroup();

  // 按扁平池下标借用执行器，调用者负责确保下标有效。
  folly::CPUThreadPoolExecutor &get(size_t i) const { return *executors_[i]; };

  // 从非空组随机选池，不读取排队长度。
  folly::CPUThreadPoolExecutor &randomPick() const;

  // 以原子递增序号轮选池，协程池用它分散各个消费者的启动位置。
  folly::CPUThreadPoolExecutor &pickNext() const {
    // 并发提交者取得递增前的序号，与负载探测共用计数器。
    auto pos = next_.fetch_add(1, std::memory_order_acq_rel);
    // 按池数回绕，调用前需确保至少存在一个池。
    return get(pos % size());
  }

  // 从非空组中最多采样四个池，返回队列最短的池，等长时保留先遇到的池。
  folly::CPUThreadPoolExecutor &pickNextFree() const;

  // 返回池的个数，共享队列时通常小于线程总数。
  size_t size() const { return executors_.size(); }

  // 按存储顺序调用各池的阻塞收尾接口。
  void join();

  // 返回底层池列表的可写引用，外部修改需与选池操作隔离。
  auto &getAll() { return executors_; }
  // 允许只读遍历池列表，避免复制独占所有权。
  auto &getAll() const { return executors_; }

  // 取得构造时保存的组名，生命周期随本组。
  const std::string &getName() const { return name_; }
  // 返回所有分片共同使用的建池策略。
  ExecutorStrategy getStrategy() const { return strategy_; }
  // 合并各池计数并保留最大空闲时长，采样时间可能不同。
  folly::ThreadPoolExecutor::PoolStats getPoolStats() const;

 private:
  // 随成员构造和销毁记录执行器组的生命周期。
  ConstructLog<"CPUExecutorGroup"> constructLog_;
  // 保存调用方提供的名称，也用作默认线程工厂的命名依据。
  const std::string name_;
  // 建池后保持不变，供查询实际选用的策略。
  const ExecutorStrategy strategy_;
  // 按分片依次持有各池，轮选和长度探测均使用这份扁平列表。
  std::vector<std::unique_ptr<folly::CPUThreadPoolExecutor>> executors_;
  // Written by every pick: keep it off the line holding executors_, which every pick reads.
  // 从零开始分配轮转起点，单独对齐以减少与只读池列表的缓存行争用。
  alignas(folly::hardware_destructive_interference_size) mutable std::atomic<size_t> next_{0};
};
}  // namespace hf3fs
