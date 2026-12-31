#pragma once

#include <chrono>
#include <cstdint>
#include <fmt/chrono.h>
#include <folly/Math.h>
#include <folly/io/async/HHWheelTimer.h>
#include <limits>

#include "common/utils/Duration.h"

namespace hf3fs {
// 先声明项目时间点，使时钟接口可直接返回带序列化能力的类型。
class UtcTime;
// UtcClock is similar to std::chrono::system_clock except that it's based on UTC.
// UtcClock only provides microsecond-level timestamps.
// 封装系统实时时钟，用于记录可持久化的日历时刻。
class UtcClock {
 public:
  // 有符号计数允许表示 Unix 纪元之前的时间。
  using rep = int64_t;
  // 每个计数单位为百万分之一秒，与元数据中的微秒值一致。
  using period = std::ratio<1, 1000000>;
  // 由计数类型和周期定义时钟原生间隔。
  using duration = std::chrono::duration<rep, period>;
  // 读时钟直接得到项目时间点，无需调用者另做单位转换。
  using time_point = UtcTime;
  // 系统校时可能使读数倒退，不能依赖它判断单调超时。
  static constexpr bool is_steady = false;

  // 读取当前 Unix 时刻，精度止于微秒。
  static time_point now() noexcept;

  // 取当前整秒数，供只需要秒精度的调用方使用。
  static std::time_t secondsSinceEpoch() noexcept;

  // 把已有时刻转成日历格式化接口接受的秒数，不重新读取时钟。
  static std::time_t to_time_t(const time_point &t) noexcept;
};

// 在标准时间点上补充元数据时间对齐、整数转换和文本读写接口。
class UtcTime : public std::chrono::time_point<UtcClock> {
  // 基类保存从 Unix 纪元起的微秒间隔。
  using Base = std::chrono::time_point<UtcClock>;

 public:
  // 保留标准时间点从兼容间隔构造的能力。
  using Base::Base;
  // 声明可按值复制，具体序列化表示还取决于可见的 SerdeMethod 特化。
  using is_serde_copyable = void;
  // 默认值是纪元零点，与 isZero 和缺省时间标记一致。
  constexpr UtcTime()
      : Base(std::chrono::microseconds(0)) {}
  // 接回标准时间点运算产生的基类值，保留原来的时钟和精度。
  constexpr UtcTime(const Base &base)
      : Base(base) {}

  // 已携带微秒单位的间隔可直接作为相对纪元的偏移。
  static constexpr UtcTime from(std::chrono::microseconds us) { return UtcTime(us); }
  // 将协议中的有符号整数解释为微秒，避免误当作秒。
  static constexpr UtcTime fromMicroseconds(int64_t us) { return UtcTime(std::chrono::microseconds(us)); }
  // 导出可用于序列化或算术的纪元微秒数。
  constexpr int64_t toMicroseconds() const {
    // 先统一为微秒间隔，再取出无单位的整数计数。
    return std::chrono::duration_cast<std::chrono::microseconds>(time_since_epoch()).count();
  }

  // 输入为整秒时交给 chrono 换算成底层微秒。
  static constexpr UtcTime fromSeconds(int64_t secs) { return UtcTime(std::chrono::seconds(secs)); }
  // 导出整秒，负数的零头同样向零截断。
  constexpr int64_t toSeconds() const {
    // 这里按秒转换，不执行时间粒度对齐中的负值下取整修正。
    return std::chrono::duration_cast<std::chrono::seconds>(time_since_epoch()).count();
  }

  // Floor, also before 1970: the greatest multiple of gran not above this time, or the next one up
  // where that multiple is below the int64 range.
  // 元数据操作按配置粒度对齐时间，例如粒度为 1 毫秒时，纪元前 1 微秒对齐到纪元前 1000 微秒。
  UtcTime castGranularity(Duration gran) const {
    // 在时间戳的原生微秒尺度上处理余数。
    auto us = toMicroseconds();
    // 粒度先截到整微秒，非正或不足一微秒时取一，防止模零。
    auto res = std::max((int64_t)1, gran.asUs().count());
    // 减去带符号余数得到向零对齐值，负时间可能因此移向未来。
    auto t = us - us % res;
    // 负值若被向上对齐且再减一步不会下溢，就退回前一个边界。
    return UtcTime::fromMicroseconds(t > us && t >= std::numeric_limits<int64_t>::min() + res ? t - res : t);
  }

  // 以时间点类型为入口读取 UtcClock 的当前值。
  static UtcTime now() noexcept;

  // 可读格式使用进程本地时区，保留到毫秒。
  std::string serdeToReadable() const;

  // 从本地日期时间或缺省标记恢复时刻，解析失败通过 Result 报告。
  static Result<UtcTime> serdeFromReadable(std::string_view str);

  // 输出到秒的日期时间，零值单独显示为缺省标记。
  std::string YmdHMS() const;

  // 检查是否等于默认时间点，纪元零点也会命中。
  bool isZero() const;

  // 偏移量先截为整微秒，再加到绝对时间上。
  auto operator+(Duration time) const { return fromMicroseconds(toMicroseconds() + time.asUs().count()); }
  // 回退时同样舍弃亚微秒余量，保持时间点的存储精度。
  auto operator-(Duration time) const { return fromMicroseconds(toMicroseconds() - time.asUs().count()); }
};

// 本地超时使用标准单调时钟，避免日历校时影响截止判断。
using SteadyClock = std::chrono::steady_clock;
// 为操作驱动器等持有的绝对截止点保留时钟类型。
using SteadyTime = SteadyClock::time_point;

// Monotonic clock backed by CLOCK_BOOTTIME: unlike SteadyClock it keeps counting
// while the system is suspended, so a timeout cannot be extended by suspending.
// Use it for deadlines shared between processes.
// 使用本机开机以来的时间，客户端检查 Blob 写入期限时也计入系统挂起时长。
class BootClock {
 public:
  // 用有符号整数保存纳秒读数和时间差。
  using rep = int64_t;
  // 一个时钟刻度对应十亿分之一秒。
  using period = std::nano;
  // 原生间隔与系统返回的纳秒字段同精度。
  using duration = std::chrono::nanoseconds;
  // 独立的时钟类型使开机时间点与日历时间点不能直接混算。
  using time_point = std::chrono::time_point<BootClock, duration>;
  // 声明读数单调，适合比较同一次开机期间的先后。
  static constexpr bool is_steady = true;

  // 获取包含挂起时间的读数，供同机同次启动内比较。
  static time_point now() noexcept;
};

// checkBlobPut 在目录复查前后沿用同一个 openedAt，上传总耗时恰好等于上限时仍通过 checkAge。
using BootTime = BootClock::time_point;
}  // namespace hf3fs

FMT_BEGIN_NAMESPACE

// 复用日历格式规则，让 UtcTime 可直接作为 fmt 参数。
template <>
struct formatter<hf3fs::UtcTime> : formatter<std::tm> {
  // 默认格式显示年月日和时分秒，不带小数部分。
  FMT_CONSTEXPR formatter() { this->format_str = "%F %T"; }

  // 将给定时间点写入调用方提供的格式化上下文。
  template <typename FormatContext>
  auto format(hf3fs::UtcTime val, FormatContext &ctx) const -> decltype(ctx.out()) {
    // 先截成整秒，再按本地时区展开为日历字段供格式器使用。
    return formatter<std::tm>::format(localtime(hf3fs::UtcClock::to_time_t(val)), ctx);
  }
};

FMT_END_NAMESPACE
