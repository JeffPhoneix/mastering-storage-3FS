#include "CPUExecutorGroup.h"

#include <folly/executors/task_queue/UnboundedBlockingQueue.h>
#include <folly/logging/xlog.h>

#include "common/utils/NumaThreadFactory.h"
#include "common/utils/SimpleSemaphore.h"
#include "common/utils/StringUtils.h"
#include "common/utils/WorkStealingBlockingQueue.h"

namespace hf3fs {
namespace {

// 队列元素使用 Folly 线程池的任务类型，其中包含退出标记。
using Task = folly::CPUThreadPoolExecutor::CPUTask;

// 识别线程池发出的退出任务，防止被其他工作线程当作普通任务取走。
auto isEndTask = [](const Task &task) { return task.poison; };
// 将判断函数的具体类型传给队列模板，供每个队列保存一份。
using EndTaskPredicate = std::decay_t<decltype(isEndTask)>;

// 为单线程池策略按分片创建共享状态，额外参数转交给相应队列实现。
template <template <typename, typename> typename QueueTemplate, typename... QueueArgs>
std::vector<std::unique_ptr<folly::CPUThreadPoolExecutor>>
createExecutors(std::shared_ptr<folly::ThreadFactory> threadFactory, size_t count, QueueArgs &&...queueArgs) {
  // 在本次调用内收集该分片独占的线程池。
  std::vector<std::unique_ptr<folly::CPUThreadPoolExecutor>> executors;
  // 每个线程对应一个池，预留与线程数相同的槽位。
  executors.reserve(count);

  // 将普通任务类型和退出判断绑定到选定的队列策略。
  using Queue = QueueTemplate<Task, EndTaskPredicate>;

  // 同一次建池调用共用底层队列集合，跨分片不会共享窃取目标。
  auto sharedState = std::make_shared<typename Queue::SharedState>(count, std::forward<QueueArgs>(queueArgs)...);
  // 每个池的线程数上下限均为一，队列包装器只有一个直接消费者。
  auto pair = std::make_pair(1U, 1U);

  // 逐个分配分片内的本地队列编号。
  for (size_t i = 0; i < count; ++i) {
    // 每个包装器按编号选出本队列，并单独保存退出任务。
    auto queue = std::make_unique<Queue>(sharedState, i, isEndTask);
    // 把包装器交给单线程池，线程创建行为沿用分片工厂。
    auto executor = std::make_unique<folly::CPUThreadPoolExecutor>(pair, std::move(queue), threadFactory);
    // 转移池所有权，同时保持池的顺序与本地编号一致。
    executors.push_back(std::move(executor));
  }
  // 将整批池交给外层组统一管理。
  return executors;
};

// 每个完整线程小组创建一条共享队列，信号量模板决定等待方式。
template <typename Semaphore = SimpleSemaphore>
std::vector<std::unique_ptr<folly::CPUThreadPoolExecutor>> createGroupWaitingExecutors(
    std::shared_ptr<folly::ThreadFactory> threadFactory,
    size_t threadCount,
    size_t groupSize,
    const typename Semaphore::Options &options = {}) {
  // 同一分片内不同小组拥有独立线程池。
  std::vector<std::unique_ptr<folly::CPUThreadPoolExecutor>> executors;
  // 验证阶段已保证整除，每轮消耗一整个小组的线程预算。
  for (size_t i = 0; i < threadCount / groupSize; ++i) {
    // 构造一个固定大小的池并直接转交给结果列表。
    executors.push_back(std::make_unique<folly::CPUThreadPoolExecutor>(
        // 线程数上下限相同，避免改变每条队列的消费者数量。
        std::make_pair(groupSize, groupSize),
        // 每个池单独构造无界队列，传入对应信号量的等待参数。
        std::make_unique<folly::UnboundedBlockingQueue<Task, Semaphore>>(options),
        threadFactory));
  }
  // 返回的池数等于该分片线程数除以小组大小。
  return executors;
}

// 计算分片分配时不可拆分的最小线程数，供校验与实际切分共用。
uint32_t threadGroupSize(CPUExecutorGroup::ExecutorStrategy strategy) {
  using enum CPUExecutorGroup::ExecutorStrategy;
  // 只按队列分组方式分类，是否节流不改变分配粒度。
  switch (strategy) {
    // 两种四线程策略都必须整组分配。
    case GROUP_WAITING_4:
    case GROUP_4_LIFO_THROTTLED:
      // 使用四的倍数校验总预算。
      return 4;
    // 两种八线程策略都保留完整小组。
    case GROUP_WAITING_8:
    case GROUP_8_LIFO_THROTTLED:
      // 每个小组占用八个线程名额。
      return 8;
    // 其他策略允许按单线程粒度拆分预算。
    default:
      // 这里的一表示分配粒度，共享队列仍可有多个线程。
      return 1;
  }
}

// 将一个分片的线程额度和工厂转换为策略要求的线程池集合。
std::vector<std::unique_ptr<folly::CPUThreadPoolExecutor>> createShardExecutors(
    uint32_t threadCount,
    CPUExecutorGroup::ExecutorStrategy executorStrategy,
    std::shared_ptr<folly::ThreadFactory> factory,
    std::optional<Duration> wakeUpInterval,
    std::optional<Duration> spinMax) {
  // 保存当前分片产生的一个或多个池。
  std::vector<std::unique_ptr<folly::CPUThreadPoolExecutor>> executors;
  // 先使用默认信号量和等待选项，未配置的部分保持原值。
  ConfigurableThrottledLifoSem::Options throttledOptions;
  // 显式唤醒间隔作用于信号量本身，包括指定为零的情况。
  if (wakeUpInterval) throttledOptions.semaphore.wakeUpInterval = *wakeUpInterval;
  // 自旋上限作用于每次等待，需由支持等待选项的队列传递。
  if (spinMax) throttledOptions.wait.spin_max(*spinMax);
  using enum CPUExecutorGroup::ExecutorStrategy;
  // 每个分支只创建一种队列拓扑，分片之间没有共同的底层队列。
  switch (executorStrategy) {
    // 普通共享模式直接使用 Folly 自带队列。
    case SHARED_QUEUE:
      // 将分片的全部线程分给同一个固定大小的池。
      executors.push_back(
          std::make_unique<folly::CPUThreadPoolExecutor>(std::make_pair(threadCount, threadCount), std::move(factory)));
      break;
    // 节流共享模式根据是否覆盖自旋时长选择队列实现。
    case SHARED_QUEUE_THROTTLED:
      // 即使自旋时长为零，也需显式传入等待选项。
      if (spinMax) {
        // 让全部线程共用支持自定义等待参数的池。
        executors.push_back(std::make_unique<folly::CPUThreadPoolExecutor>(
            std::make_pair(threadCount, threadCount),
            // 适配器把唤醒配置和每次等待的自旋上限分别传给 Folly。
            std::make_unique<folly::UnboundedBlockingQueue<Task, ConfigurableThrottledLifoSem>>(throttledOptions),
            std::move(factory)));
        // 已创建自定义队列，跳过下方的默认工厂路径。
        break;
      }
      // 未指定自旋上限时使用线程池提供的节流队列工厂。
      executors.push_back(std::make_unique<folly::CPUThreadPoolExecutor>(
          std::make_pair(threadCount, threadCount),
          // 只在提供间隔时调用带参数重载，否则保留库的默认间隔。
          wakeUpInterval ? folly::CPUThreadPoolExecutor::makeThrottledLifoSemQueue(*wakeUpInterval)
                         : folly::CPUThreadPoolExecutor::makeThrottledLifoSemQueue(),
          std::move(factory)));
      break;
    // 每个线程独占其消费队列，空闲时不探测邻居。
    case SHARED_NOTHING:
      // 按线程数构造互相隔离的单线程池。
      executors = createExecutors<SharedNothingBlockingQueue>(std::move(factory), threadCount);
      break;
    // 保留队列隔离，同时替换等待用的信号量。
    case SHARED_NOTHING_LIFO_THROTTLED:
      // 通过共享状态构造参数将节流选项传给每条独立队列。
      executors =
          createExecutors<ThrottledSharedNothingBlockingQueue>(std::move(factory), threadCount, throttledOptions);
      break;
    // 允许工作线程从本分片其他队列尝试取走普通任务。
    case WORK_STEALING:
      // 为所有单线程池建立可相互访问的队列集合。
      executors = createExecutors<WorkStealingBlockingQueue>(std::move(factory), threadCount);
      break;
    // 每个消费者只探测由自身及相邻队列组成的窗口。
    case ROUND_ROBIN:
      // 各池按本地编号建立轮询窗口，窗口不会跨越分片。
      executors = createExecutors<RoundRobinBlockingQueue>(std::move(factory), threadCount);
      break;
    // 四个工作线程共同等待一条队列。
    case GROUP_WAITING_4:
      // 用默认信号量为每四个线程建立一个池。
      executors = createGroupWaitingExecutors(std::move(factory), threadCount, 4);
      break;
    // 四线程一组，使用带等待选项的节流信号量。
    case GROUP_4_LIFO_THROTTLED:
      // 同一分片的各个四线程池分别应用相同的节流配置。
      executors = createGroupWaitingExecutors<ConfigurableThrottledLifoSem>(std::move(factory),
                                                                            threadCount,
                                                                            4,
                                                                            throttledOptions);
      break;
    // 八个工作线程共同等待一条队列。
    case GROUP_WAITING_8:
      // 用默认信号量为每八个线程建立一个池。
      executors = createGroupWaitingExecutors(std::move(factory), threadCount, 8);
      break;
    // 八线程一组，并限制共享队列的唤醒节奏。
    case GROUP_8_LIFO_THROTTLED:
      // 为每个八线程池创建独立的节流队列。
      executors = createGroupWaitingExecutors<ConfigurableThrottledLifoSem>(std::move(factory),
                                                                            threadCount,
                                                                            8,
                                                                            throttledOptions);
      break;
  }
  // 返回本分片池列表，池数取决于队列共享粒度。
  return executors;
}
}  // namespace

// 在分配线程前检查总线程数是否能按策略分成指定数量的分片。
Result<Void> CPUExecutorGroup::validateShardCount(uint32_t threadCount,
                                                  ExecutorStrategy strategy,
                                                  uint32_t shardCount) {
  // 将策略换算为不可拆分的小组大小。
  auto groupSize = threadGroupSize(strategy);
  // Validate before creating thread factories or executors, including a single shard.
  // 有剩余线程时无法组成完整小组，单分片也不例外。
  if (threadCount % groupSize != 0) {
    // 向配置校验方返回参数错误并指出所需倍数。
    return makeError(StatusCode::kInvalidArg,
                     fmt::format("{} requires threadCount ({}) to be a multiple of {}",
                                 magic_enum::enum_name(strategy),
                                 threadCount,
                                 groupSize));
  }
  // 单分片不做后续的小组数量下限检查。
  if (shardCount == 1) {
    // 整除即通过此分支，零线程也能通过这项校验。
    return Void{};
  }
  // 分片数不能为零，多分片还要求每片至少分到一个完整小组。
  if (shardCount == 0 || threadCount / groupSize < shardCount) {
    // 报告无法切分的预算和粒度，避免后续除零或创建空分片。
    return makeError(StatusCode::kInvalidArg,
                     fmt::format("cannot split {} threads into {} shards with thread group size {}",
                                 threadCount,
                                 shardCount,
                                 groupSize));
  }
  // 通过后允许小组数在各分片间相差一组。
  return Void{};
}

// 按总预算创建执行器组，先校验配置，再分配工厂和各分片的池。
CPUExecutorGroup::CPUExecutorGroup(uint32_t threadCount,
                                   std::string name,
                                   ExecutorStrategy executorStrategy,
                                   std::shared_ptr<folly::ThreadFactory> threadFactory,
                                   uint32_t shardCount,
                                   bool bindNuma,
                                   std::optional<Duration> wakeUpInterval,
                                   std::optional<Duration> spinMax)
    // 接管组名以供工厂命名和外部查询。
    : name_(std::move(name)),
      // 保存统一策略，确保分组校验与建池使用同一规则。
      strategy_(executorStrategy) {
  // 直接构造也会检查唤醒间隔，避免绕过配置项校验。
  if (wakeUpInterval && wakeUpInterval->count() < 0) {
    // 负间隔在任何线程池创建之前以参数异常终止构造。
    throw StatusException(Status(StatusCode::kInvalidArg, "wakeUpInterval must be non-negative"));
  }
  // 指定自旋上限时同样不接受负时长。
  if (spinMax && spinMax->count() < 0) {
    // 将无效自旋配置作为参数错误交给构造调用方。
    throw StatusException(Status(StatusCode::kInvalidArg, "spinMax must be non-negative"));
  }
  // 复用配置预检逻辑，确认能够按整组切分。
  auto valid = validateShardCount(threadCount, strategy_, shardCount);
  // 切分失败时不再创建工厂或查询节点。
  if (!valid) {
    // 构造入口把校验结果中的状态转为现有的状态异常。
    throw StatusException(valid.error());
  }
  // 优先接管外部工厂，缺省使用组名为线程命名。
  auto factory = threadFactory ? std::move(threadFactory) : std::make_shared<folly::NamedThreadFactory>(name_);
  // 开启绑定时为各片包装初始化动作，关闭时所有片复用同一工厂。
  auto factories = bindNuma ? createNumaThreadFactories(name_, shardCount, factory)
                            : std::vector<std::shared_ptr<folly::ThreadFactory>>(shardCount, factory);
  // 以校验时的粒度计算每片实际可分配的线程数。
  auto groupSize = threadGroupSize(strategy_);
  // Keep GROUP_WAITING groups intact, including when the division is uneven.
  // 将总线程数换算为完整小组数，余量也按组分配。
  auto groups = threadCount / groupSize;
  // 按分片编号依次建池，工厂索引与分片一一对应。
  for (uint32_t i = 0; i < shardCount; ++i) {
    // 单片直接用总数，多片则把除不尽的小组依次分给靠前的分片。
    auto threads = shardCount == 1 ? threadCount : (groups / shardCount + (i < groups % shardCount)) * groupSize;
    // 仅传入本片线程额度，每片单独构造队列及等待状态。
    auto executors = createShardExecutors(threads, strategy_, factories[i], wakeUpInterval, spinMax);
    // 遍历该策略在本片创建的全部池。
    for (auto &executor : executors) {
      // 将池移入全组列表，选池时可以跨分片轮转。
      executors_.push_back(std::move(executor));
    }
  }
}

// 销毁组之前依次等待各线程池结束。
CPUExecutorGroup::~CPUExecutorGroup() { join(); }

// 供不需要比较负载的调用者随机选择调度目标。
folly::CPUThreadPoolExecutor &CPUExecutorGroup::randomPick() const {
  // 按非空池列表的长度生成有效下标。
  auto pos = folly::Random::rand32(size());
  // 返回池引用，所有权仍归执行器组。
  return get(pos);
};

// 为网络读写等提交路径用有限次探测选择排队较少的池。
folly::CPUThreadPoolExecutor &CPUExecutorGroup::pickNextFree() const {
  // 仅有一个池时负载比较不会改变结果。
  if (size() == 1) {
    // 直接返回唯一目标，无需更新轮转序号。
    return get(0);
  }
  // 与 pickNext 共用序号，每次选池只推进一位，与本轮实际探测数无关。
  auto start = next_.fetch_add(1, std::memory_order_acq_rel);
  // 在全组扁平列表中最多探测四个池，可跨分片，池数不足四个时只走一圈。
  auto probeSize = std::min(size(), 4UL);
  // 初始化为范围外的位置，依赖非空组中的有效探测更新。
  auto minPos = size() + 1;
  // 以最大可表示长度作为首次比较的上界。
  auto minSize = std::numeric_limits<size_t>::max();
  // 依次比较候选队列，遇到空队列时提前结束。
  for (size_t i = 0; i < probeSize; ++i) {
    // 到达扁平列表末尾后从首池继续。
    auto pos = (start + i) % size();
    // 读取当前积压量，采样不会预留执行位置，也不代表正在运行的任务数。
    auto queueSize = get(pos).getTaskQueueSize();
    // 空队列已经是最小值，无需再读其他队列的竞争计数器。
    if (queueSize == 0) {
      // Nothing beats an empty queue and ties keep the first probe, so the pick is the same: skip the remaining
      // probes, each of which reads a contended queue counter.
      // 立即把第一个空队列所在池返回给提交者。
      return get(pos);
    }
    // 仅当队列严格更短时替换候选，平局保留先探测到的池。
    if (queueSize < minSize) {
      // 更新后续比较所用的最短观测长度。
      minSize = queueSize;
      // 记下与该长度对应的池下标。
      minPos = pos;
    }
  }
  // 未发现空队列时返回本次样本中的最短者。
  return get(minPos);
}

// 逐个等待所持有的池结束，调用期间仍保留池对象。
void CPUExecutorGroup::join() {
  XLOGF(DBG, "CPUExecutorGroup {} start join", fmt::ptr(this));

  // 按分片和建池顺序访问扁平列表。
  for (auto &executor : executors_) {
    XLOGF(DBG, "CPUExecutorGroup {} join executor {} ...", fmt::ptr(this), fmt::ptr(executor.get()));
    // 等当前池的工作线程收尾后再进入下一个池。
    executor->join();
    XLOGF(DBG, "CPUExecutorGroup {} join executor {} done", fmt::ptr(this), fmt::ptr(executor.get()));
  }
  XLOGF(DBG, "CPUExecutorGroup {} join done", fmt::ptr(this));
}

// 汇总供执行器统计上报读取的计数和最长空闲时长。
folly::ThreadPoolExecutor::PoolStats CPUExecutorGroup::getPoolStats() const {
  // 从值初始化的汇总结构开始累加。
  auto total = folly::ThreadPoolExecutor::PoolStats{};
  // 遍历所有分片的池，按池采样而非对全组同时加锁。
  for (const auto &e : getAll()) {
    // 本轮各字段来自同一次池统计查询。
    auto stats = e->getPoolStats();
    // 累加实际线程数，共享队列池可能贡献多个线程。
    total.threadCount += stats.threadCount;
    // 合并当前空闲的工作线程数量。
    total.idleThreadCount += stats.idleThreadCount;
    // 合并各池正在工作的线程数量。
    total.activeThreadCount += stats.activeThreadCount;
    // 累加尚待执行的任务数量。
    total.pendingTaskCount += stats.pendingTaskCount;
    // 直接合并各池给出的任务总数。
    total.totalTaskCount += stats.totalTaskCount;
    // 最长空闲时间取各池最大值，避免把并行空闲时段相加。
    total.maxIdleTime = std::max(total.maxIdleTime, stats.maxIdleTime);
  }
  // 返回逐池采样结果，统计期间队列仍可变化。
  return total;
}
}  // namespace hf3fs
