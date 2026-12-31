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

// 将指定时间点缩减到本地日历转换所需的秒精度。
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
  // 先将接收秒数和纳秒余量的结构清零。
  struct timespec ts {};
  // CLOCK_BOOTTIME cannot fail on Linux; keep this noexcept like UtcClock::now().
  // 选择开机时钟，使休眠期间消耗的超时预算也能被观察到。
  clock_gettime(CLOCK_BOOTTIME, &ts);
  // 把整秒和余量合成纳秒，返回绑定 BootClock 的时间点。
  return time_point(duration(static_cast<int64_t>(ts.tv_sec) * 1000000000 + ts.tv_nsec));
}

// 可读序列化保留毫秒，往返转换会丢失更细的微秒部分。
std::string UtcTime::serdeToReadable() const {
  // 先截到整毫秒，为整秒日历和小数部分提供同一份读数。
  auto ms = toMicroseconds() / 1000;
  // 用本地时区展开秒数，非负毫秒余数按三位补零。
  auto ret = fmt::format("{:%Y-%m-%d %H:%M:%S}.{:03d}", fmt::localtime(ms / 1000), ms % 1000);
  // 返回不含时区偏移的文本，读回时依赖解析进程的本地时区。
  return ret;
}

// 将可读日期与毫秒字段还原为相对 Unix 纪元的微秒数。
Result<UtcTime> UtcTime::serdeFromReadable(std::string_view str) {
  // 清零日历结构，未从输入取得的字段先保持默认值。
  std::tm tm = {};
  // 点号后的数字按整数毫秒读取，不按十进制小数位数缩放。
  uint32_t ms = 0;
  // 复制输入视图到流中，解析范围由视图长度决定。
  std::istringstream ss(std::string{str});
  // 先匹配日期、时间和点号，再读毫秒，未额外要求流到达末尾。
  ss >> std::get_time(&tm, "%Y-%m-%d %H:%M:%S.") >> ms;

  // 任一字段提取失败都进入缺省值或错误分支。
  if (ss.fail()) {
    // 仅完整匹配缺省标记时接受非日期输入。
    if (str == "N/A") {
      // 恢复 YmdHMS 对零时间点使用的特殊表示。
      return UtcTime::fromMicroseconds(0);
    }
    // 其余提取失败将原串附在参数错误中返回。
    return makeError(StatusCode::kInvalidArg, fmt::format("invalid UTC string: {}", str));
  }

  // serdeToReadable() formats with fmt::localtime, so parse as local time and
  // let mktime determine whether DST is in effect for the given timestamp.
  // 让系统根据输入日期推断夏令时，避免把所有日期固定为标准时间。
  tm.tm_isdst = -1;
  // 按本地时区换回纪元秒数，日历字段可由系统归一化。
  std::time_t tt = std::mktime(&tm);
  // 实现把返回值负一视为失败，纪元前一秒也会命中此判断。
  if (tt == std::time_t(-1)) {
    // 日历转换失败时不再叠加毫秒字段。
    return makeError(StatusCode::kInvalidArg, fmt::format("invalid UTC string: {}", str));
  }
  // 将秒和毫秒分别换算为微秒后相加，此处没有单独限制毫秒字段上界。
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
