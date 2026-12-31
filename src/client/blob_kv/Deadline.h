#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <string_view>

#include "common/utils/Duration.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"

namespace hf3fs::blob_kv {

// 同一批请求的缓冲区等待和多次存储派发共用单调时钟上的截止点。
class Deadline {
 public:
  // 用最大时间点表示无限等待，传给分配器时仍可使用同一种时间类型。
  static Deadline infinite() { return Deadline(SteadyClock::time_point::max()); }

  // 前台批请求先由 ClientConfig::resolveTimeout 将零或缺省值换成默认微秒数，并限制最大时长。
  static Deadline fromTimeout(std::optional<uint64_t> timeout_us) {
    // 直接调用此工厂时，空参数表示无限，零微秒则立即到期。
    if (!timeout_us) {
      return infinite();
    }
    // 固定起算点，让上限检查和实际加法使用同一时刻。
    const auto now = SteadyClock::now();
    // 将时钟剩余的可表示区间向下取整到微秒。
    const auto maxDeltaUs = std::chrono::duration_cast<std::chrono::microseconds>(SteadyClock::time_point::max() - now);
    // 先按无符号数比较，避免超大输入转为有符号微秒后回绕。
    if (*timeout_us >= static_cast<uint64_t>(maxDeltaUs.count())) {
      // 达到取整后的上界也按无限处理，避免加法越界。
      return infinite();
    }
    // 只有可表示的有限间隔才加到起算点上。
    return Deadline(now + std::chrono::microseconds(static_cast<int64_t>(*timeout_us)));
  }

  // 判断是否持有无限期限的哨兵值。
  bool isInfinite() const { return timePoint_ == SteadyClock::time_point::max(); }
  // 有限期限到点即过期，此查询不会取消已提交的存储操作。
  bool expired() const { return !isInfinite() && SteadyClock::now() >= timePoint_; }
  // 缓冲区分配器按这个绝对时间等待，下一轮不会重新获得整段预算。
  SteadyClock::time_point timePoint() const { return timePoint_; }

  // 派发前重新计算剩余时间，用空值和零分别表示无限与用尽。
  std::optional<Duration> remaining() const {
    // 无限期限只解除本批预算的限制，存储客户端仍按配置限制重试。
    if (isInfinite()) {
      return std::nullopt;
    }
    // 取本次检查时刻，扣除先前排队和执行已花的时间。
    const auto now = SteadyClock::now();
    // 到期后避免把负时差交给退避算法。
    if (now >= timePoint_) {
      // 返回有值的零时长，使派发方能明确拒绝下一步。
      return Duration::zero();
    }
    // 保留纳秒精度，交给具体等待接口按需要截断。
    return Duration(std::chrono::duration_cast<std::chrono::nanoseconds>(timePoint_ - now));
  }

 private:
  // 仅允许工厂传入已换算的时间点，避免混用相对时长。
  explicit Deadline(SteadyClock::time_point timePoint)
      : timePoint_(timePoint) {}

  // PreparedBatchGet 保存这个截止点，等待调用方绑定缓冲区和缺块后重查索引都消耗原预算。
  SteadyClock::time_point timePoint_;
};

// 在下一步开始前用步骤名标明耗尽预算的位置。
inline Status deadlineExceeded(std::string_view nextStep) {
  // 返回存储客户端的超时码，供上层归入批次或逐项错误。
  return Status(StorageClientCode::kTimeout, fmt::format("Blob KV operation deadline expired before {}", nextStep));
}

}  // namespace hf3fs::blob_kv
