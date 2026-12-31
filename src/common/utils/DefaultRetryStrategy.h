#pragma once

#include <chrono>
#include <folly/experimental/coro/Sleep.h>

#include "common/kv/ITransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/Status.h"
#include "common/utils/UtcTime.h"
#include "fdb/FDBTransaction.h"

namespace hf3fs {
// 默认等待器把重试间隔交给协程定时器。
struct CoroSleeper {
  // 按传入的毫秒数挂起，恢复后策略才推进重试计数。
  CoTask<void> operator()(std::chrono::milliseconds d) const { co_await folly::coro::sleep(d); }
};

// 一组事务重试参数，次数预算与单次等待上限分别控制。
struct RetryConfig {
  // 初始间隔与封顶间隔均以毫秒表示。
  using TimeUnit = std::chrono::milliseconds;
  // 首次获准重试前的等待值，零起步时后续翻倍仍为零。
  TimeUnit minRetryInterval{0};
  // 从第二次等待开始限制翻倍结果，构造时不裁剪首次间隔。
  TimeUnit maxRetryInterval{0};
  // 只统计首次尝试之后的重试，默认零次使错误直接返回。
  size_t maxRetryCount{0};
};

// 每个策略实例维护一轮操作的重试进度，重新初始化会清空进度。
struct RetryState {
  // 与配置使用相同的毫秒单位，等待器直接接收此时长。
  using TimeUnit = std::chrono::milliseconds;

  // 按值保存不可变的参数快照，调用方后续改动不会改变本轮预算。
  const RetryConfig config;
  // 下一次获准重试前要等待的时长。
  TimeUnit retryInterval;
  // 已完成等待并获准重试的次数，首次执行前为零。
  size_t retryCount = 0;

  // 将初始等待值与本轮配置一起保存。
  RetryState(const RetryConfig &config)
      : config(config),
        // 第一次失败直接使用配置下限，尚未执行翻倍。
        retryInterval(config.minRetryInterval) {}

  // 达到上限即停止，避免在预算耗尽后再休眠一次。
  bool canRetry() const { return retryCount < config.maxRetryCount; }

  // 新操作复用策略时同时恢复间隔和次数。
  void reset() {
    // 丢弃上一轮累积的退避时长。
    retryInterval = config.minRetryInterval;
    // 让新的操作重新拥有完整的次数预算。
    retryCount = 0;
  }

  // 当前等待结束后更新下一次失败要使用的状态。
  void next() {
    // 此次获准重试消耗一个名额。
    ++retryCount;
    // 间隔逐次翻倍，到达配置上限后维持封顶值。
    retryInterval = std::min(2 * retryInterval, config.maxRetryInterval);
  }
};

// 通过可替换的等待器实现按次数退避，事务的重新执行由外层调用者负责。
template <typename Sleeper = CoroSleeper>
class DefaultRetryStrategy {
 public:
  // 策略对外使用的时间单位与重试配置一致。
  using TimeUnit = std::chrono::milliseconds;
  // 配置复制进独立状态，等待器随策略保存以供多次失败复用。
  DefaultRetryStrategy(RetryConfig config, Sleeper sleeper = Sleeper{})
      : state_(config),
        // 接管传入的等待器，保留它在各次调用之间的内部状态。
        sleeper_(std::move(sleeper)) {}

  // 初始化只重置策略进度，不读取或重置传入的事务。
  template <typename Txn>
  Result<Void> init(Txn * /* txn */) {
    // 清除上一轮错误处理留下的计数与退避间隔。
    state_.reset();
    // 返回初始化成功，首次尝试无需等待。
    return Void{};
  }

  // 带事务的错误入口要求传入可重置的有效事务指针，并在等待期间保持其存活。
  template <typename Txn>
  CoTryTask<void> onError(Txn *txn, Status error) {
    // 先检查错误和预算并等待，拒绝重试时直接透传错误，保留事务当前状态。
    CO_RETURN_ON_ERROR(co_await onError(error));
    // 只有准备再次执行时才清理上次尝试的事务状态。
    txn->reset();
    // 成功表示事务可供下一次尝试，提交结果仍由外层判断。
    co_return Void{};
  }

  // 不带事务的入口只决定是否重试并执行退避。
  CoTryTask<void> onError(Status error) {
    // false 排除提交结果未知的 kMaybeCommitted，冲突等可重试错误还须有剩余次数。
    if (!kv::TransactionHelper::isRetryable(error, false) || !state_.canRetry()) {
      // 将本次失败原样交还调用者，不消耗预算也不触发等待。
      co_return makeError(std::move(error));
    }
    // 即使初始间隔为零也会调用等待器，等待异常退出时不会推进计数或重置事务。
    co_await sleeper_(state_.retryInterval);
    // 等待正常完成后才消耗次数并计算下轮间隔。
    state_.next();
    // 通知外层可以重试，本方法自身不重放事务操作。
    co_return Void{};
  }

  // 返回实际使用的等待器引用，调用方可访问其跨轮保存的状态。
  Sleeper &getSleeper() { return sleeper_; }

 private:
  // 同一实例的错误处理共享这份可变进度，未对并发调用加锁。
  RetryState state_;
  // 持有等待器本体，默认通过协程休眠让出执行线程。
  Sleeper sleeper_;
};
}  // namespace hf3fs
