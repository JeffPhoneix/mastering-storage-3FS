#pragma once

#include <chrono>
#include <cstdint>
#include <string>
#include <string_view>

#include "common/utils/Result.h"

namespace hf3fs {

// 用纳秒统一保存时间间隔，配置文本中的多种单位都归一到这个计数。
class Duration : public std::chrono::nanoseconds {
 public:
  // 允许二进制序列化按可复制类型处理，文本输入输出另走可读接口。
  using is_serde_copyable = void;

  // 显式接收可换算为纳秒的间隔，缺省构造得到零时长。
  explicit constexpr Duration(std::chrono::nanoseconds duration = {})
      : std::chrono::nanoseconds(duration) {}

  // 只取完整秒数，不足一秒的部分向零截断。
  auto asSec() const { return std::chrono::duration_cast<std::chrono::seconds>(*this); }
  // 不足一微秒的正预算截为零，TableEventLog::append 遇到这种剩余预算会跳过写入。
  auto asUs() const { return std::chrono::duration_cast<std::chrono::microseconds>(*this); }
  // 将间隔截为整毫秒，供按毫秒统计耗时的调用方取值。
  auto asMs() const { return std::chrono::duration_cast<std::chrono::milliseconds>(*this); }

  // 将非负间隔按从大到小的单位拆成可读文本。
  std::string toString() const;
  // 可读序列化沿用 toString 的无符号拆分规则，不保留负号。
  std::string serdeToReadable() const { return toString(); }
  // 配置读入直接转交解析器，保留格式错误的状态码。
  static Result<Duration> serdeFromReadable(std::string_view input) { return from(input); }

  // 以纳秒相加并保留封装类型，结果仍可用项目的单位转换接口。
  auto operator+(Duration o) const { return Duration{std::chrono::nanoseconds(*this) + std::chrono::nanoseconds(o)}; }
  // 从当前间隔扣除另一段时长，结果可以为负。
  auto operator-(Duration o) const { return Duration{std::chrono::nanoseconds(*this) - std::chrono::nanoseconds(o)}; }
  // 按调用方给出的倍数缩放，例如用秒字面量构造多秒预算。
  auto operator*(auto times) const {
    // 乘法后再转回整纳秒，舍去不足一纳秒的部分。
    return Duration{std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::nanoseconds(*this) * times)};
  }

  // 接受微秒间隔的接口可隐式触发与 asUs 相同的截断。
  operator std::chrono::microseconds() const { return asUs(); }
  // 传给毫秒接口时，小于一毫秒的正间隔会变为零。
  operator std::chrono::milliseconds() const { return asMs(); }

  // 按基类的纳秒计数比较，原始输入单位不参与排序。
  constexpr auto operator<=>(const Duration &) const = default;

  // 各段用空白分隔，单位须严格递减，数量可带符号且不受进位基数限制。
  static Result<Duration> from(std::string_view input);

  // TokenBucketRateLimiter::reserveWithin 用零时长表示可立即放行，用空 optional 表示拒绝。
  static Duration zero() { return Duration(std::chrono::nanoseconds::zero()); }
};

// 纳秒字面量直接指定底层计数。
inline constexpr Duration operator""_ns(unsigned long long v) { return Duration(std::chrono::nanoseconds(v)); }
// 微秒字面量以每微秒一千纳秒换算。
inline constexpr Duration operator""_us(unsigned long long v) { return Duration(std::chrono::microseconds(v)); }
// 毫秒字面量可直接指定元数据时间戳的对齐粒度。
inline constexpr Duration operator""_ms(unsigned long long v) { return Duration(std::chrono::milliseconds(v)); }
// 秒字面量可与相对时刻相加得到超时截止点。
inline constexpr Duration operator""_s(unsigned long long v) { return Duration(std::chrono::seconds(v)); }
// 分钟字面量与配置中的 min 使用相同长度。
inline constexpr Duration operator""_min(unsigned long long v) { return Duration(std::chrono::minutes(v)); }
// 小时字面量按固定的六十分钟计算。
inline constexpr Duration operator""_h(unsigned long long v) { return Duration(std::chrono::hours(v)); }
// 天字面量按二十四小时计算，配置文本对应的标签是 day。
inline constexpr Duration operator""_d(unsigned long long v) { return Duration(std::chrono::days(v)); }

// 记录单调时钟相对其纪元的纳秒数，用于本地耗时与截止时间判断。
class RelativeTime : public std::chrono::nanoseconds {
 public:
  // 默认从相对纪元零点开始，传入值须与后续比较的时钟同源。
  explicit constexpr RelativeTime(std::chrono::nanoseconds timestamp = {})
      : std::chrono::nanoseconds(timestamp) {}

  // 进程内令牌桶用此读数与预留队尾比较，两者都按同一单调时钟的纳秒数计量。
  static auto now() { return RelativeTime{std::chrono::steady_clock::now().time_since_epoch()}; }
  // 显式取得相对零点，不对当前时间采样。
  static auto zero() { return RelativeTime{std::chrono::nanoseconds::zero()}; }

  // 两个同源时刻相减得到带符号间隔，例如缓存距上次更新的时长。
  auto operator-(RelativeTime time) const {
    // 直接相减保留纳秒精度，截止点早于当前时刻时差值可为负。
    return Duration{std::chrono::nanoseconds(*this) - std::chrono::nanoseconds(time)};
  }

  // 将预算加到起始读数上，得到仍可与 now 比较的截止点。
  auto operator+(Duration time) const {
    // 偏移后保留相对时刻类型，避免把截止点当成等待时长。
    return RelativeTime{std::chrono::nanoseconds(*this) + std::chrono::nanoseconds(time)};
  }
  // 从相对时刻回退一段间隔，结果仍在原时钟坐标中。
  auto operator-(Duration time) const {
    // 两个操作数都按纳秒计算，无需先截为整秒。
    return RelativeTime{std::chrono::nanoseconds(*this) - std::chrono::nanoseconds(time)};
  }
};

}  // namespace hf3fs

FMT_BEGIN_NAMESPACE

// 让格式化输出沿用字符串的宽度和对齐规则。
template <>
struct formatter<hf3fs::Duration> : formatter<std::string_view> {
  // 格式化时才展开时长，调用方无需预先保存文本。
  template <typename FormatContext>
  auto format(const hf3fs::Duration &duration, FormatContext &ctx) const {
    // 将组合单位文本直接写入当前格式化上下文。
    return formatter<std::string_view>::format(duration.toString(), ctx);
  }
};

FMT_END_NAMESPACE
