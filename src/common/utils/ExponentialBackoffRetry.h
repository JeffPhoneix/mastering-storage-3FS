#pragma once

#include <algorithm>
#include <chrono>
#include <fmt/format.h>
#include <string>

#include "common/utils/UtcTime.h"

namespace hf3fs {

// 按单调时钟维护一组尝试的总预算，调用方决定把每轮额度用于请求超时还是重试前等待。
class ExponentialBackoffRetry {
 public:
  // 三个毫秒参数依次指定首次额度、单轮上限和从构造时起计算的总时限。
  ExponentialBackoffRetry(std::chrono::milliseconds initWaitTime,
                          std::chrono::milliseconds maxWaitTime,
                          std::chrono::milliseconds maxRetryTime)
      // 在首次取额度前开始计时，构造后的准备工作也会消耗总预算。
      : startTime_(SteadyClock::now()),
        // 保留初始值作为判断剩余时间是否值得再试的基准。
        initWaitTime_(initWaitTime),
        // 单轮上限至少容纳首次额度，较小的配置值会被抬高。
        maxWaitTime_(std::max(initWaitTime_, maxWaitTime)),
        // 总时限至少等于修正后的单轮上限，不能用更小的总时限单独压低首轮。
        maxRetryTime_(std::max(maxWaitTime_, maxRetryTime)),
        // 第一次取值从初始额度开始，此后才逐次翻倍。
        nextWaitTime_(initWaitTime) {}

  // 调用只计算时长，不会休眠或中断在途请求，初始值为零时即使还有总预算也会一直返回零。
  std::chrono::milliseconds getWaitTime() {
    // 按实际耗时扣减预算，已执行的请求和两轮间的等待都计入其中。
    auto elapsedTime = getElapsedTime();

    // give up if the remaining budget is less than initWaitTime_ / 2: an attempt with a tiny
    // timeout cannot plausibly complete, and its timeout error would clobber the more
    // informative error from the last completed attempt
    // 剩余时间等于或小于初始额度的一半即停止，毫秒整数除法舍去余数。
    if (elapsedTime + initWaitTime_ / 2 >= maxRetryTime_) {
      // sendOpsWithRetry 收到零就停止发包，仅给未初始化的操作补超时，已有错误原样保留。
      // VerifyWorker::handleBatch 仍会读取本批，若本次读取超时才用零值阻止再试。
      return std::chrono::milliseconds::zero();
    }

    // 本轮最多用尽剩余预算，即使名义退避间隔更长也要截短。
    std::chrono::milliseconds waitTime = std::min(nextWaitTime_, maxRetryTime_ - elapsedTime);
    // 下一轮按未截短的间隔翻倍并封顶，避免把本轮剩余预算当作新基数。
    nextWaitTime_ = std::min(nextWaitTime_ * kWaitTimeMultiplier, maxWaitTime_);

    // 存储客户端以此设请求超时，扣除请求耗时后，快速重试或同批中止还可缩短等待。
    return waitTime;
  }

  // 重同步转发将起点与总时限相加，得到等待链版本变化的最晚时刻。
  hf3fs::SteadyTime getStartTime() const { return startTime_; }

  // 返回本轮操作从构造至今累计消耗的整毫秒数。
  std::chrono::milliseconds getElapsedTime() const {
    // 用同一单调时钟求差，系统日历时间调整不会改变经过时长。
    return std::chrono::duration_cast<std::chrono::milliseconds>(SteadyClock::now() - startTime_);
  }

  // 输出修正及缩放后的三项参数，便于区分配置上限和当前剩余时间。
  std::string describe() const {
    // 各项均取毫秒计数，未包含已用时间或下一轮额度。
    return fmt::format("initWait={}ms, maxWait={}ms, maxRetry={}ms",
                       initWaitTime_.count(),
                       maxWaitTime_.count(),
                       maxRetryTime_.count());
  }

  // 存储客户端仅在首次发现连接超时且倍数大于一时调用，已算出的本轮等待不变。
  void scaleTimeouts(uint32_t multiplier) {
    // 初始值同步放大，下一次检查剩余时间时停止阈值也随之变化。
    initWaitTime_ *= multiplier;
    // 后续轮次按放大后的单轮上限封顶。
    maxWaitTime_ *= multiplier;
    // 放大从原起点算起的总时限，已经消耗的时间仍计入预算。
    maxRetryTime_ *= multiplier;
    // 保留已经翻倍的进度，下一轮直接使用按比例放大的额度。
    nextWaitTime_ *= multiplier;
  }

  // 读取当前初始额度，不消耗一次退避机会。
  std::chrono::milliseconds getInitWaitTime() const { return initWaitTime_; }
  // 返回已修正的单轮上限，实际取值还受剩余时间约束。
  std::chrono::milliseconds getMaxWaitTime() const { return maxWaitTime_; }
  // 返回整个操作的有效时限，调用方可据此计算截止时刻。
  std::chrono::milliseconds getMaxRetryTime() const { return maxRetryTime_; }

 private:
  // 未触及上限时，每次取出额度后把下一轮间隔扩大到两倍。
  static constexpr uint32_t kWaitTimeMultiplier = 2;

  // 整组尝试共用的单调时钟起点，缩放参数时也不重置。
  const hf3fs::SteadyTime startTime_;
  // 首轮基准兼作停止阈值的计算依据。
  std::chrono::milliseconds initWaitTime_;
  // 限制指数增长的单轮毫秒上限。
  std::chrono::milliseconds maxWaitTime_;
  // 包含请求执行和等待时间的总毫秒预算。
  std::chrono::milliseconds maxRetryTime_;
  // 下次取值前的名义额度，尚未按剩余总时间裁剪。
  std::chrono::milliseconds nextWaitTime_;
};
}  // namespace hf3fs
