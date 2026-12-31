#include "common/utils/Size.h"

#include <scn/scan/scan.h>
#include <scn/tuple_return.h>

namespace hf3fs {
namespace {

// 以区分大小写的后缀查找字节倍率，键视图引用静态标签。
const std::unordered_map<std::string_view, uint64_t> kUnitMap = {
    // 字节及带 B 的二进制单位共用这一组入口。
    {Size::kLabelB, Size::kUnitB},
    {Size::kLabelKB, Size::kUnitKB},
    {Size::kLabelMB, Size::kUnitMB},
    {Size::kLabelGB, Size::kUnitGB},
    {Size::kLabelTB, Size::kUnitTB},

    // 单字母后缀另按十进制换算，同样的数值可能代表不同容量。
    {Size::kLabelK, Size::kUnitK},
    {Size::kLabelM, Size::kUnitM},
    {Size::kLabelG, Size::kUnitG},
    {Size::kLabelT, Size::kUnitT},
};
// 解析与输出共用小写的无限值标记。
constexpr std::string_view kLabelInfinity = "infinity";

}  // namespace

// 把输入折算为字节数，速率配置中的时间单位由使用该值的限流器约定。
Result<Size> Size::from(std::string_view input) {
  // 在扫描数字前先匹配完整的无限值标记。
  if (input == kLabelInfinity) {
    // 直接返回保留值，跳过数字和单位解析。
    return infinity();
  }
  // 先尝试读出无符号整数和单位字符串，两种读法都未额外检查输入是否耗尽。
  auto [r, i, s] = scn::scan_tuple<uint64_t, std::string>(input, "{}{}");
  // 两项未能同时读出时，仍允许只给出字节数。
  if (!r) {
    // 从原输入重读整数，避免沿用上一次扫描停下的位置。
    r = scn::scan(input, "{}", i);
    // 省略单位时按字节解释，后续仍走统一查表路径。
    s = kLabelB;
  }
  // 单项扫描也失败时不能使用尚未解析出的数值。
  if (!r) {
    // 将格式错误返回给配置或命令参数解析方。
    return makeError(StatusCode::kInvalidConfig, "wrong duration format");
  }

  // 用读出的完整单位查倍率，不对后缀做大小写转换。
  auto it = kUnitMap.find(s);
  // 未知后缀不能按无单位的字节数继续处理。
  if (it == kUnitMap.end()) {
    // 状态码与格式错误相同，错误文本区分单位不受支持。
    return makeError(StatusCode::kInvalidConfig, "wrong duration unit");
  }
  // 按无符号乘法换算，超出 64 位时这里没有额外的溢出检查。
  return Size{i * it->second};
}

// 为非零值选择能精确整除的最大受支持二进制单位。
static std::string toStringBase1024(uint64_t s) {
  // 每十个末尾零位允许无余数地再除一次 1024。
  auto level = __builtin_ctzll(s) / 10;
  // 按可整除的档数输出整数，避免引入小数舍入。
  switch (level) {
    // 字节数不是 1024 的整数倍时，二进制候选只能使用 B。
    case 0:
      return fmt::format("{}B", s);
    // 恰能消去一组十个零位，按 KB 表示。
    case 1:
      return fmt::format("{}{}", s / Size::kUnitKB, Size::kLabelKB);
    // 可整除 MB 但不能整除 GB，保留整数兆字节。
    case 2:
      return fmt::format("{}{}", s / Size::kUnitMB, Size::kLabelMB);
    // 以 GB 表示仍能精确还原原始字节数。
    case 3:
      return fmt::format("{}{}", s / Size::kUnitGB, Size::kLabelGB);
    // 四档以上统一停在 TB，不生成解析表以外的单位。
    default:
      return fmt::format("{}{}", s / Size::kUnitTB, Size::kLabelTB);
  }
}

// 为同一字节数构造十进制候选文本。
static std::string toStringBase1000(uint64_t s) {
  // 只有千的整数倍才可能使用任一十进制后缀。
  if (s % Size::kUnitK == 0) {
    // 从最大单位向下试除，优先缩短整数部分。
    if (s % Size::kUnitT == 0) {
      return fmt::format("{}{}", s / Size::kUnitT, Size::kLabelT);
    // 不能整除万亿时再检查十亿倍率。
    } else if (s % Size::kUnitG == 0) {
      return fmt::format("{}{}", s / Size::kUnitG, Size::kLabelG);
    // 若百万倍率仍能整除，就无需退回千级。
    } else if (s % Size::kUnitM == 0) {
      return fmt::format("{}{}", s / Size::kUnitM, Size::kLabelM);
    } else {
      // 已知能整除一千，剩余情形均可用 K 精确表示。
      return fmt::format("{}{}", s / Size::kUnitK, Size::kLabelK);
    }
  }
  // 无法缩放时省去字节后缀，解析端默认按字节读回。
  return fmt::format("{}", s);
}

// 为容量选择可无损读回的简短文本。
std::string Size::toString(uint64_t s) {
  // 零值单独返回，避免将零传给统计尾零的内建函数。
  if (s == 0) {
    return "0";
  }
  // 最大值保留给无限容量，不能按普通整数缩写。
  if (s == infinity()) {
    // 返回拥有自身存储的标记文本。
    return std::string{kLabelInfinity};
  }

  // 计算按二进制单位精确缩写的候选。
  auto base1024 = toStringBase1024(s);
  // 同时计算十进制候选，其中可能只有数字。
  auto base1000 = toStringBase1000(s);
  // 只有十进制候选更短时才选它，例如 1536 字节输出为 1536，省去 B。
  return base1000.length() < base1024.length() ? base1000 : base1024;
}

// 根据量级生成近似值，此路径不单独识别无限标记。
std::string Size::around(uint64_t s) {
  // use higher units if the size is greater than or equal to 512 current units.
  // 置最低位使零也能安全统计前导零，位长每满十位升一档。
  auto level = (std::numeric_limits<uint64_t>::digits - __builtin_clzll(s | 1)) / 10;
  // 按位长选档，无需像精确输出那样检查整除性。
  switch (level) {
    // 小于 512 字节时直接显示原整数。
    case 0:
      return fmt::format("{}", s);

    // 从 512 字节起可显示为带两位小数的 KB。
    case 1:
      return fmt::format("{:.2f}{}", double(s) / kUnitKB, kLabelKB);

    // 达到 512 KB 后改用 MB，浮点除法保留不足一整单位的部分。
    case 2:
      return fmt::format("{:.2f}{}", double(s) / kUnitMB, kLabelMB);

    // 达到 512 MB 后以 GB 显示。
    case 3:
      return fmt::format("{:.2f}{}", double(s) / kUnitGB, kLabelGB);

    // 从 512 GB 起统一用 TB，数值继续增长也不再换档。
    default:
      return fmt::format("{:.2f}{}", double(s) / kUnitTB, kLabelTB);
  }
}

}  // namespace hf3fs
