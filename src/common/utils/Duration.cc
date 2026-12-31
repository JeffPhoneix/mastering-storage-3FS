#include "common/utils/Duration.h"

#include <folly/String.h>
#include <scn/tuple_return.h>
#include <unordered_map>

namespace hf3fs {
namespace {

// 各单位都用纳秒表示，解析时作乘数，输出时作除数。
constexpr std::chrono::nanoseconds kUnitNanoSec = std::chrono::nanoseconds(1);
// 一微秒对应一千个最小计数。
constexpr std::chrono::nanoseconds kUnitMicroSec = std::chrono::microseconds(1);
// 一毫秒是输出亚秒余量时优先尝试的最大单位。
constexpr std::chrono::nanoseconds kUnitMilliSec = std::chrono::milliseconds(1);
// 以一秒为界，决定从整秒及以上单位还是从毫秒开始拆分。
constexpr std::chrono::nanoseconds kUnitSec = std::chrono::seconds(1);
// 分钟按固定六十秒折算，不涉及本地时区。
constexpr std::chrono::nanoseconds kUnitMin = std::chrono::minutes(1);
// 小时阈值用于从不足一天的余量中提取整小时。
constexpr std::chrono::nanoseconds kUnitHour = std::chrono::hours(1);
// 最大可解析单位为固定二十四小时的一天。
constexpr std::chrono::nanoseconds kUnitDay = std::chrono::days(1);

// 纳秒标签也用于零时长的规范输出。
constexpr std::string_view kLabelNanoSec = "ns";
// 微秒采用两个 ASCII 字母，查表时按原样匹配。
constexpr std::string_view kLabelMicroSec = "us";
// 毫秒标签与分钟标签区分，解析器不做前缀匹配。
constexpr std::string_view kLabelMilliSec = "ms";
// 整秒仅用单个小写字母表示。
constexpr std::string_view kLabelSec = "s";
// 分钟必须写成 min，单字母 m 不在表内。
constexpr std::string_view kLabelMin = "min";
// 小时沿用代码字面量去掉下划线后的写法。
constexpr std::string_view kLabelHour = "h";
// 天使用完整单词 day，区别于代码中的 _d。
constexpr std::string_view kLabelDay = "day";

// 解析和格式化共用标签到纳秒长度的映射，单位顺序由长度判断。
const std::unordered_map<std::string_view, std::chrono::nanoseconds> kUnitMap = {
    {kLabelNanoSec, kUnitNanoSec},
    {kLabelMicroSec, kUnitMicroSec},
    {kLabelMilliSec, kUnitMilliSec},
    {kLabelSec, kUnitSec},
    {kLabelMin, kUnitMin},
    {kLabelHour, kUnitHour},
    {kLabelDay, kUnitDay},
};

}  // namespace

// 逐段解析配置，任一段无效都拒绝整串输入。
Result<Duration> Duration::from(std::string_view input) {
  // 先在局部累加，全部通过后才构造返回值。
  std::chrono::nanoseconds ns(0);
  // 初始上界大于一天，允许第一段从任意受支持的单位开始。
  std::chrono::nanoseconds lastUnit = kUnitDay * 10;  // ensure initial lastUnit larger than any valid unit
  // 只移动输入视图边界，保留原串供报错使用。
  auto remaining = folly::trimWhitespace(input);
  // 空白被清除后仍须至少有一段数值和单位。
  if (remaining.empty()) {
    // 空输入没有时长含义，不能按零超时接受。
    return makeError(StatusCode::kInvalidConfig, "empty duration string");
  }
  // 每轮消费一个整数及单位，上一轮的单位限制本轮可选范围。
  while (!remaining.empty()) {
    // 扫描有符号数和单位字符串，扫描结果还携带未消费的尾部。
    auto [r, i, s] = scn::scan_tuple<int64_t, std::string>(remaining, "{}{}");
    // 无法同时取得两个字段时，不能使用本轮的部分匹配。
    if (!r) {
      // 将原始配置附在错误中，便于定位多段输入中的格式问题。
      return makeError(StatusCode::kInvalidConfig, fmt::format("wrong duration format '{}'", input));
    }
    // 用完整单位串查表，取出该单位对应的纳秒长度。
    auto it = kUnitMap.find(s);
    // 未知拼写没有可用换算比例。
    if (it == kUnitMap.end()) {
      // 即使前几段合法，也不返回被截短的时长。
      return makeError(StatusCode::kInvalidConfig, fmt::format("wrong duration format '{}'", input));
    }
    // 后续排序和累加都按实际长度进行。
    auto unit = it->second;
    // 单位相等表示重复，更大则表示顺序倒置。
    if (unit >= lastUnit) {
      // 拒绝重复或逆序段，避免接受与输出顺序不符的配置。
      return makeError(StatusCode::kInvalidConfig, fmt::format("wrong duration format '{}'", input));
    }
    // 将本段长度设为下一段不可达到的上界。
    lastUnit = unit;
    // 数量按有符号值参与换算，此处没有额外的非负或溢出检查。
    ns += i * unit;
    // 后续要从地址和长度构造视图，因此非空余串必须连续。
    assert(r.range().empty() || r.range().is_contiguous);
    // 本段已消费全部输入时无需再构造尾部视图。
    if (r.range().empty())
      // 结束扫描并交付已累加的纳秒数。
      break;
    else
      // 跳过段间空白，若只剩空白则下一次循环判断自然结束。
      remaining = folly::trimWhitespace(std::string_view(r.range().data(), r.range().size()));
  }
  // 所有段均有效才返回统一单位的间隔。
  return Duration{ns};
}

// 每轮输出余量能容纳的最大整单位，跳过数量为零的中间单位。
std::string Duration::toString() const {
  // 拆分使用无符号计数，负时长转换后会按大正数输出。
  uint64_t v = count();
  // 零值无法进入后面的拆分循环。
  if (v == 0) {
    // 显式保留单位，使零值也能由配置解析器读回。
    return "0ns";
  }

  // 逐段追加到同一字符串，段间以空格分隔。
  std::string result;
  // 只要还有未输出的纳秒就继续选择单位。
  while (v != 0) {
    // 标签引用静态字符串，在本轮查表和格式化期间有效。
    std::string_view label;
    // 至少有一整秒时先检查更大的固定单位。
    if (v >= kUnitSec.count()) {
      // 达到一天就先取出全部整天。
      if (v >= kUnitDay.count()) {
        label = kLabelDay;
      // 不足一天但够一小时的部分按小时输出。
      } else if (v >= kUnitHour.count()) {
        label = kLabelHour;
      // 不足一小时则检查能否提取整分钟。
      } else if (v >= kUnitMin.count()) {
        label = kLabelMin;
      } else {
        // 剩下的一至五十九整秒由秒标签承载。
        label = kLabelSec;
      }
    // 余量不足一秒时优先提取整毫秒。
    } else if (v >= kUnitMilliSec.count()) {
      label = kLabelMilliSec;
    // 不足一毫秒再尝试提取整微秒。
    } else if (v >= kUnitMicroSec.count()) {
      label = kLabelMicroSec;
    } else {
      // 最小单位能耗尽最后不足一微秒的余量。
      label = kLabelNanoSec;
    }
    // 取出与解析时一致的纳秒换算因子。
    auto unit = kUnitMap.at(label);
    // 整除得到本段数量，尾随空格预留作下一段的分隔符。
    fmt::format_to(std::back_inserter(result), "{}{} ", v / unit.count(), label);
    // 只保留比本段单位小的余数，确保下一段单位严格递减。
    v %= unit.count();
  }
  // 非零输入至少追加过一段，此时可以检查末字符。
  if (result.back() == ' ') {
    // 去掉最后一段多出的分隔符，保留段间空格。
    result.pop_back();
  }
  // 返回按单位从大到小排列的完整文本。
  return result;
}

}  // namespace hf3fs
