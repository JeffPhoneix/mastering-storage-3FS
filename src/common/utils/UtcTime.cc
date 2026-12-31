#include <common/utils/UtcTime.h>
#include <ctime>
#include <iomanip>

namespace hf3fs {
// 读取系统日历时间并转换成项目统一的微秒时间点。
UtcTime UtcClock::now() noexcept {
  // 分开接收整秒和秒内纳秒，避免以浮点数表示时间。
  struct timespec ts;
  // 使用可校准的实时时钟，当前实现没有检查系统调用返回值。
  clock_gettime(CLOCK_REALTIME, &ts);
  // 整秒先扩展到六十四位再乘，秒内纳秒只保留完整微秒。
  int64_t val = static_cast<int64_t>(ts.tv_sec) * 1000000 + ts.tv_nsec / 1000;
  // 将合并后的纪元偏移交给时间点工厂，供元数据等调用方保存。
  return UtcTime::fromMicroseconds(val);
}

// 截去不足一秒的部分，纪元前一微秒也会得到零秒。
std::time_t UtcClock::to_time_t(const UtcTime &t) noexcept {
  // 直接对纪元间隔做整秒转换，此处不应用时区偏移。
  return std::time_t(std::chrono::duration_cast<std::chrono::seconds>(t.time_since_epoch()).count());
}

// 取一次当前读数再复用整秒转换，避免混用不同的精度规则。
std::time_t UtcClock::secondsSinceEpoch() noexcept { return to_time_t(now()); }

// 时间点入口委托给时钟，所有调用方共用相同的取时精度。
UtcTime UtcTime::now() noexcept { return UtcClock::now(); }

// 提供含系统挂起时间的单调读数，用来核算跨等待的实际耗时。
BootClock::time_point BootClock::now() noexcept {
  // 调用方只收到时间点，这里没有向上传递取时错误的通道。
  struct timespec ts {};
  // CLOCK_BOOTTIME cannot fail on Linux; keep this noexcept like UtcClock::now().
  clock_gettime(CLOCK_BOOTTIME, &ts);
  // 把整秒和余量合成纳秒，返回绑定 BootClock 的时间点。
  return time_point(duration(static_cast<int64_t>(ts.tv_sec) * 1000000000 + ts.tv_nsec));
}

// 按本地时区输出到毫秒，零值也展开为日期，只有 YmdHMS 会把零值显示为 N/A。
std::string UtcTime::serdeToReadable() const {
  // 先截到整毫秒，为整秒日历和小数部分提供同一份读数。
  auto ms = toMicroseconds() / 1000;
  // 非负余数按三位补零，纪元前的负余数会带负号，不能按普通毫秒小数读回。
  auto ret = fmt::format("{:%Y-%m-%d %H:%M:%S}.{:03d}", fmt::localtime(ms / 1000), ms % 1000);
  // 返回不含时区偏移的文本，读回时依赖解析进程的本地时区。
  return ret;
}

// 将可读日期与毫秒字段还原为相对 Unix 纪元的微秒数。
Result<UtcTime> UtcTime::serdeFromReadable(std::string_view str) {
  // 清零日历结构，未从输入取得的字段先保持默认值。
  std::tm tm = {};
  // 毫秒字段用无符号整数接收，与日期字段分开解析。
  uint32_t ms = 0;
  std::istringstream ss(std::string{str});
  // 日期后按整数提取毫秒，例如“.1”表示一毫秒，提取成功后不检查尾部是否还有字符。
  ss >> std::get_time(&tm, "%Y-%m-%d %H:%M:%S.") >> ms;

  // 任一字段提取失败都进入缺省值或错误分支。
  if (ss.fail()) {
    // 仅在提取失败且原串恰好是 N/A 时回退到纪元零点。
    if (str == "N/A") {
      return UtcTime::fromMicroseconds(0);
    }
    // 其余提取失败将原串附在参数错误中返回。
    return makeError(StatusCode::kInvalidArg, fmt::format("invalid UTC string: {}", str));
  }

  // serdeToReadable() formats with fmt::localtime, so parse as local time and
  // let mktime determine whether DST is in effect for the given timestamp.
  // 夏令时结束时同一本地时间可能出现两次，文本没有保留区分它们的时区偏移。
  tm.tm_isdst = -1;
  // 按本地时区换回纪元秒数，日历字段可由系统归一化。
  std::time_t tt = std::mktime(&tm);
  // 实现把返回值负一视为失败，纪元前一秒也会命中此判断。
  if (tt == std::time_t(-1)) {
    // 日历转换失败时不再叠加毫秒字段。
    return makeError(StatusCode::kInvalidArg, fmt::format("invalid UTC string: {}", str));
  }
  // 未限制毫秒为 0 到 999，例如“.1000”会加一整秒，过大的值还可能使 1000 * ms 回绕。
  return UtcTime::fromMicroseconds(1000000l * tt + 1000 * ms);
}

// 生成适合按秒显示的时间文本，与带毫秒的可读序列化格式有别。
std::string UtcTime::YmdHMS() const {
  // 零微秒直接显示为缺省标记，跳过本地日历转换。
  if (toMicroseconds() == 0) return "N/A";
  // 非零时刻经 UtcTime 格式器输出本地年月日和时分秒。
  return fmt::format("{:%Y-%m-%d %H:%M:%S}", *this);
}

// 直接比较底层时间点，只有恰好位于纪元才算零值。
bool UtcTime::isZero() const { return *this == UtcTime{}; }

}  // namespace hf3fs
