#pragma once

#include <folly/Random.h>
#include <folly/Synchronized.h>
#include <folly/executors/task_queue/UnboundedBlockingQueue.h>

#include "common/utils/ConfigurableThrottledLifoSem.h"
#include "common/utils/SimpleSemaphore.h"

namespace hf3fs {
namespace details {
// 单独保存本池的退出任务，使相邻消费者只能从底层队列取走普通任务。
template <typename EndPredicate, typename T>
class EndValueHolder {
 public:
  // 接管线程池提供的判断器，用它区分退出标记与普通工作。
  explicit EndValueHolder(EndPredicate predicate)
      : isEndPredicate_(std::move(predicate)) {}

  // 尝试截留退出任务，返回假时调用方仍可移动原任务入队。
  bool add(T &&item) {
    // CPU 执行器组传入的判断器检查任务的 poison 标志。
    if (UNLIKELY(isEndPredicate_(item))) {
      {
        // 与取出路径共用互斥锁，防止读者在赋值过程中移动同一对象。
        auto guard = endValue_.lock();
        // 本地只有一个退出槽，重复写入会覆盖此前保存的值。
        *guard = std::move(item);
      }
      // 写完并解锁后发布可读标志，让消费者先做无锁检查。
      isEnd_.store(true, std::memory_order_release);
      // 退出任务不触发普通队列的信号量，正在等待的线程要等本轮取件返回后才能再检查。
      return true;
    }
    // 普通任务未被移动，继续交给调度策略。
    return false;
  }

  // 以获取语义检查发布状态，供轮询策略在确认本队列为空后使用。
  bool hasValue() const { return isEnd_.load(std::memory_order_acquire); }

  // 调用者已确认退出槽有效，此处直接接管内容。
  T forceTake() {
    // 和生产者互斥，避免移动退出值时被另一写入覆盖。
    auto guard = endValue_.lock();
    // 移动后不清除发布标志，依赖本池消费者收到退出任务后结束。
    return std::move(**guard);
  }

  // 将发布检查和取值组合为可选结果，供本地等待结束后调用。
  folly::Optional<T> take() {
    // 尚未收到退出任务时省去互斥锁开销。
    if (UNLIKELY(isEnd_.load(std::memory_order_acquire))) {
      // 在槽位锁内与退出任务的写入串行化。
      auto guard = endValue_.lock();
      // 交给本池消费者，槽位及标志不会在此复位。
      return std::move(**guard);
    }
    // 当前没有退出信号，策略可继续探测或重试。
    return {};
  }

 private:
  // 保存任务类型对应的退出判定，普通队列无需理解线程池协议。
  EndPredicate isEndPredicate_;
  // 初始未发布，写方存入退出值之后才置真。
  std::atomic<bool> isEnd_{false};
  // 用互斥量保护可选任务本体，原子标志只指示是否已经发布。
  folly::Synchronized<std::optional<T>, std::mutex> endValue_;
};

// 每个消费者只访问分配给自己的队列，等待机制可替换为节流信号量。
template <typename T, typename Semaphore = SimpleSemaphore>
class SharedNothingQueueStrategy {
 public:
  // 向通用阻塞队列接口暴露实际任务类型。
  using ItemType = T;
  // 每条无界队列各自持有等待普通任务所需的信号量。
  using Queue = folly::UnboundedBlockingQueue<T, Semaphore>;
  // 使本地策略可以在建池阶段结束后继续持有自己的队列。
  using QueuePtr = std::shared_ptr<Queue>;

  // 建池时按分片一次分配所有独立队列。
  struct SharedState {
    // 每个线程对应一个槽位，所有队列使用相同的信号量参数。
    explicit SharedState(size_t count, const typename Semaphore::Options &options = {}) {
      // 按本分片线程预算预留指针空间。
      queues.reserve(count);
      // 逐槽创建不同的队列对象，避免多个消费者共用同一任务流。
      for (uint32_t i = 0; i < count; ++i) queues.push_back(std::make_shared<Queue>(options));
    }

    // 以分片内的池编号为下标，供各策略构造时领取队列。
    std::vector<QueuePtr> queues;
  };

  // 只保留自身编号对应的队列，不保留邻居的消费入口。
  SharedNothingQueueStrategy(const std::shared_ptr<SharedState> &state, uint32_t selfPos)
      : self_(state->queues[selfPos]) {}

  // 普通任务直接移交给本池的无界队列。
  void add(T &&item) { self_->add(std::move(item)); }

  // 用本队列的积压量参与执行器组的负载比较。
  size_t queueSize() const { return self_->size(); }

  // 每轮仅在本地等待给定毫秒数，未取到普通任务再检查退出槽。
  template <typename EndValueHolder>
  folly::Optional<T> tryTake(std::chrono::milliseconds time, EndValueHolder &endValue) {
    // 先尝试消费普通任务，等待期间由本队列信号量唤醒。
    if (auto item = self_->try_take_for(time); item) {
      // 有普通任务时优先交给执行线程。
      return item;
    }
    // 本地等待未命中时返回退出任务或空值，由上层决定是否重试。
    return endValue.take();
  }

 private:
  // 独立持有本队列，构造用的共享状态释放后仍可工作。
  QueuePtr self_;
};

// 让单线程池在本地取任务之外，有机会分担同分片其他队列的积压。
template <typename T>
class WorkStealingQueueStrategy {
 public:
  // 声明本地取出与跨队列取出使用相同的任务类型。
  using ItemType = T;
  // 普通任务存入可阻塞等待也可立即探测的无界队列。
  using Queue = folly::UnboundedBlockingQueue<T, SimpleSemaphore>;
  // 多个策略可分别持有指向同一底层队列的引用。
  using QueuePtr = std::shared_ptr<Queue>;

  // 每个分片独立创建共享状态，限定可窃取任务的范围。
  struct SharedState {
    // 按本片单线程池数量建立候选队列集合。
    explicit SharedState(size_t count) {
      // 预留所有本地队列的指针槽位。
      queues.reserve(count);
      // 为每个池单独创建队列，后续通过共享指针互相访问。
      for (uint32_t i = 0; i < count; ++i) queues.push_back(std::make_shared<Queue>());
    }

    // 按本地池编号保存队列，构造策略时会复制这组引用。
    std::vector<QueuePtr> queues;
  };

  // 根据自身位置划分本地等待目标和可窃取的邻居。
  WorkStealingQueueStrategy(const std::shared_ptr<SharedState> &state, uint32_t selfPos)
      // 本地队列承担本池的所有常规入队和限时等待。
      : self_(state->queues[selfPos]),
        // 复制引用列表，便于各消费者独立调整探测顺序。
        siblings_(state->queues) {
    // 移除本队列，确保分给邻居的探测不会再次选中自己。
    siblings_.erase(siblings_.begin() + selfPos);
    // 每个消费者独立打乱候选次序，减少集中探测同一队列的机会。
    std::shuffle(siblings_.begin(), siblings_.end(), folly::ThreadLocalPRNG{});
  }

  // 提交时固定写入本队列，负载转移发生在消费端。
  void add(T &&item) { self_->add(std::move(item)); }

  // 只上报本地积压，邻居任务不重复计入本池。
  size_t queueSize() const { return self_->size(); }

  // 在限时本地等待与单次非阻塞窃取之间切换。
  template <typename EndValueHolder>
  folly::Optional<T> tryTake(std::chrono::milliseconds time, EndValueHolder &endValue) {
    // 每个调用线程独立累计尝试次数，外层重试也算一次。
    static thread_local size_t called = 0;
    // 每第五次跳过本地等待和退出检查，单线程分片此轮会直接返回空值。
    if (LIKELY(called++ % 5 != 4)) {
      // 在本轮给定的等待时长内优先接收本地普通任务。
      if (auto item = self_->try_take_for(time); item) {
        // 本地命中即结束本轮，不再占用邻居工作。
        return std::move(item);
      }

      // 本队列等待未命中时先检查专属退出槽。
      if (auto item = endValue.take(); item) {
        // 已收到退出指令就交回线程池，跳过本次窃取。
        return std::move(item);
      }
    }

    // 单线程分片没有其他可供探测的队列。
    if (!siblings_.empty()) {
      // 首次探测时随机选择线程本地游标起点。
      static thread_local size_t next = folly::Random::rand32();
      // 每轮只尝试一个邻居，取不到也推进游标，且不阻塞等待邻居。
      return siblings_[next++ % siblings_.size()]->try_take();
    }

    // 无邻居可查时返回空值，让外层重试或判断超时。
    return {};
  }

 private:
  // 持有接收本池提交任务的队列。
  QueuePtr self_;
  // 持有本分片除自身外的队列引用，顺序在构造后固定。
  std::vector<QueuePtr> siblings_;
};

// 将每个消费者的轮询范围限制在以自身为起点的环形窗口内。
template <typename T>
class RoundRobinQueueStrategy {
 public:
  // 轮询窗口内各队列交付同一种任务。
  using ItemType = T;
  // 候选队列支持立即尝试，本队列还承担限时阻塞等待。
  using Queue = folly::UnboundedBlockingQueue<T, SimpleSemaphore>;
  // 同一底层队列可同时出现在多个消费者的窗口内。
  using QueuePtr = std::shared_ptr<Queue>;

  // 分片内所有窗口从同一队列列表按编号取引用。
  struct SharedState {
    // 按分片线程数创建一一对应的底层队列。
    explicit SharedState(size_t count) {
      // 为完整分片的队列指针预留空间。
      queues.reserve(count);
      // 逐个创建独立的任务存储和等待信号量。
      for (uint32_t i = 0; i < count; ++i) queues.push_back(std::make_shared<Queue>());
    }

    // 该共享计数器初值为零，下面实际轮询使用线程局部游标。
    std::atomic<size_t> next{0};
    // 保存按本地池编号排列的队列，作为各个轮询窗口的来源。
    std::vector<QueuePtr> queues;
  };

  // 以当前池为首项，按环形顺序挑选最多三个邻居。
  RoundRobinQueueStrategy(const std::shared_ptr<SharedState> &state, uint32_t selfPos)
      // 保留共享状态，延长分片内整组队列的生命周期。
      : state_(state),
        // 记录分片内编号，窗口中的本地位置始终为零。
        selfPos_(selfPos) {
    // 最多选四条，分片更小时每条队列只加入一次。
    for (size_t i = 0; i < 4 && i < state->queues.size(); ++i) {
      // 通过取模从分片末尾绕回开头，首项对应自身。
      queues_.push_back(state->queues[(selfPos + i) % state->queues.size()]);
    }
    // 仅打乱邻居顺序，保留零号位置用于本地入队和退出判断。
    std::shuffle(queues_.begin() + 1, queues_.end(), folly::ThreadLocalPRNG{});
  }

  // 提交一律进入本地队列，轮询发生在取任务时。
  void add(T &&item) { queues_[0]->add(std::move(item)); }

  // 只向负载探测报告本池收到且尚未取走的任务数。
  size_t queueSize() const { return queues_[0]->size(); }

  // 通常先快速扫描窗口，再按需在本队列限时等待。
  template <typename EndValueHolder>
  folly::Optional<T> tryTake(std::chrono::milliseconds time, EndValueHolder &endValue) {
    // 线程独立统计调用次数，控制跳过快速扫描的频率。
    static thread_local uint64_t called = 0;
    // 线程局部游标从本地开始，跨调用保留上次的探测进度。
    static thread_local uint64_t next = 0;
    // 每第五次直接进入本地等待，同时跳过本轮的退出槽检查。
    if (LIKELY(called++ % 5 != 4)) {
      // 最多扫描窗口一圈，只有走完循环体才推进游标。
      for (size_t i = 0; i < queues_.size(); ++i, ++next) {
        // 将累计游标折回当前窗口的有效下标。
        auto pos = next % queues_.size();
        // 快速扫描不在任何候选队列上阻塞。
        if (auto item = queues_[pos]->try_take(); item) {
          // 命中时提前返回，循环增量未执行，下次扫描仍从该位置开始。
          return std::move(item);
        }

        // 只在本地探测落空时检查退出槽，若先命中邻居，本次调用就不会看到退出信号。
        if (UNLIKELY(pos == 0 && endValue.hasValue())) {
          // 从本池专属槽移出退出指令，邻居无法通过共享队列取走它。
          return endValue.forceTake();
        }
      }
    }

    // 扫描落空或跳过扫描时额外前进一位，改变下次起点。
    ++next;
    // 只在本地做限时等待，空结果交给外层再次尝试或结束。
    return queues_[0]->try_take_for(time);
  }

 private:
  // 保有整个分片的共享队列集合。
  std::shared_ptr<SharedState> state_;
  // 零号元素固定为本地队列，其余为已打乱的邻居。
  std::vector<QueuePtr> queues_;
  // 保存构造时的分片内池编号，实际取任务使用窗口下标。
  const size_t selfPos_;
};

// NOTE: BlockingQueueBase should be used as a MPSC queue
// 为单线程池实现 Folly 阻塞队列接口，统一管理普通任务与退出指令。
template <typename Strategy, typename EndPredicate>
class BlockingQueueBase : public folly::BlockingQueue<typename Strategy::ItemType> {
 public:
  // 指定入队、探测范围和取任务顺序的具体策略。
  using StrategyType = Strategy;
  // 将策略的分片状态类型提供给执行器组的建池模板。
  using SharedState = typename Strategy::SharedState;
  // 从策略取得任务类型，保持入队和取出接口一致。
  using T = typename Strategy::ItemType;

  // 根据本地编号初始化策略，并为本池建立独立的退出槽。
  BlockingQueueBase(const std::shared_ptr<SharedState> &state, uint32_t selfPos, EndPredicate isEnd)
      // 用分片共享状态选择自身及可能访问的邻居。
      : strategy_(state, selfPos),
        // 退出判断器仅交给本地槽，其他池不共享此槽。
        endValue_(std::move(isEnd)) {}

  // 接收线程池提交的任务并按退出标记分流。
  folly::BlockingQueueAddResult add(T item) override {
    // 退出槽未接管时，原任务仍可移入普通队列。
    if (!endValue_.add(std::move(item))) {
      // 普通任务通过策略入队，底层信号量负责通知等待线程。
      strategy_.add(std::move(item));
    }
    // 返回值固定为真，连不触发信号量的退出任务也一样，不能据此判断是否唤醒了线程。
    return true;
  }

  // 实现不限总时长的阻塞取任务接口。
  T take() override {
    // 每次短等待结束都重新进入策略，给独立退出槽被检查的机会。
    for (;;) {
      // 策略可以返回本地任务、邻居任务或本池退出指令。
      if (auto item = strategy_.tryTake(timeout_, endValue_); item) {
        // 命中后移出实际任务，结束本次阻塞取出。
        return std::move(*item);
      }
    }
    // 循环只通过返回任务退出，不存在正常落到底部的路径。
    __builtin_unreachable();
  }

  // 将调用方的总等待时间拆为短轮次，空轮次之后复查截止时间。
  folly::Optional<T> try_take_for(std::chrono::milliseconds time) override {
    // 以单调时钟作为总等待预算的起点。
    auto start = std::chrono::steady_clock::now();
    // 先用原始毫秒数计算截止点，避免单轮上限截短总预算。
    auto deadline = start + time;
    // 每轮传给策略的等待参数最多一毫秒，临近截止点也不再按剩余预算缩短。
    time = std::min(time, timeout_);
    // 即使预算为零也先尝试取一次，再判断是否到期。
    for (;;) {
      // 每轮让策略重新决定本地等待或探测邻居。
      if (auto item = strategy_.tryTake(time, endValue_); item) {
        // 命中优先于截止检查，因此最后一轮可能跨过截止点。
        return std::move(item);
      }
      // 只有本轮无任务时才检查总预算是否耗尽。
      if (std::chrono::steady_clock::now() >= deadline) {
        // 返回空值向线程池表示本次等待超时。
        return {};
      }
    }
    // 所有退出路径均已返回任务或空值。
    __builtin_unreachable();
  }

  // 只暴露策略报告的普通队列长度，退出槽不参与负载比较。
  size_t size() override { return strategy_.queueSize(); }

 private:
  // 一毫秒只限制本地等待参数，策略可能跳过退出检查，无法据此推算停机时限。
  static constexpr auto timeout_ = std::chrono::milliseconds(1);

  // 保存当前消费者的队列引用及访问规则。
  Strategy strategy_;
  // 每个包装器独占一个退出槽，避免线程池之间误收停止指令。
  EndValueHolder<EndPredicate, T> endValue_;
};
}  // namespace details

// 为独立消费模式组合默认信号量和本地退出处理。
template <typename T, typename EndPredicate>
using SharedNothingBlockingQueue = details::BlockingQueueBase<details::SharedNothingQueueStrategy<T>, EndPredicate>;

// 保持独立消费范围，仅替换底层队列使用的节流信号量。
template <typename T, typename EndPredicate>
using ThrottledSharedNothingBlockingQueue =
    details::BlockingQueueBase<details::SharedNothingQueueStrategy<T, ConfigurableThrottledLifoSem>, EndPredicate>;

// 组合分片内窃取策略与每池独立的退出槽。
template <typename T, typename EndPredicate>
using WorkStealingBlockingQueue = details::BlockingQueueBase<details::WorkStealingQueueStrategy<T>, EndPredicate>;

// 组合有限窗口轮询策略与每池独立的退出槽。
template <typename T, typename EndPredicate>
using RoundRobinBlockingQueue = details::BlockingQueueBase<details::RoundRobinQueueStrategy<T>, EndPredicate>;
}  // namespace hf3fs
