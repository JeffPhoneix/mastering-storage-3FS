#pragma once

#include <fmt/core.h>
#include <limits>
#include <string>
#include <string_view>

#include "common/utils/Result.h"

namespace hf3fs {

// 以字节保存容量，配置解析、可读序列化和显示共用这套单位约定。
class Size {
 public:
  // 字节是内部计量基准，无后缀输入也使用该倍率。
  static constexpr uint64_t kUnitB = 1ul << 0;
  // 带 B 的千级单位按 1024 字节换算。
  static constexpr uint64_t kUnitKB = 1ul << 10;
  // 每 MB 对应 1024 个 KB。
  static constexpr uint64_t kUnitMB = 1ul << 20;
  // 每 GB 对应 1024 个 MB。
  static constexpr uint64_t kUnitGB = 1ul << 30;
  // TB 是二进制格式化支持的最高档。
  static constexpr uint64_t kUnitTB = 1ul << 40;

  // 不带 B 的 K 按一千字节换算。
  static constexpr uint64_t kUnitK = 1000ull;
  // 十进制 M 对应一百万字节。
  static constexpr uint64_t kUnitM = 1000'000ull;
  // 十进制 G 对应十亿字节。
  static constexpr uint64_t kUnitG = 1000'000'000ull;
  // 十进制 T 对应一万亿字节。
  static constexpr uint64_t kUnitT = 1000'000'000'000ull;

  // 显式字节后缀与省略单位时含义相同。
  static constexpr std::string_view kLabelB = "B";
  // KB 与 K 在解析表中是不同的键。
  static constexpr std::string_view kLabelKB = "KB";
  // 精确输出使用 MB 时，原字节数一定是 2^20 的整数倍。
  static constexpr std::string_view kLabelMB = "MB";
  // GB 标识二进制的吉字节倍率。
  static constexpr std::string_view kLabelGB = "GB";
  // TB 也承接超出最高二进制档位的整数倍。
  static constexpr std::string_view kLabelTB = "TB";

  // K 作为十进制千字节的精确输出后缀。
  static constexpr std::string_view kLabelK = "K";
  // M 与带 B 的兆字节写法使用不同倍率。
  static constexpr std::string_view kLabelM = "M";
  // G 标识十进制的十亿字节单位。
  static constexpr std::string_view kLabelG = "G";
  // T 是十进制输出允许的最大单位。
  static constexpr std::string_view kLabelT = "T";

  // 让二进制序列化识别该类型可按内存复制，可读格式另走字符串接口。
  using is_serde_copyable = void;

  // allow implicit conversion
  // 可从原始字节数隐式构造，默认容量为零。
  constexpr Size(uint64_t value = 0) noexcept
      : value_(value) {}
  // 隐式转换只交出字节数，例如每盘读带宽把 1M 和 1MB 分别计为每秒 1000000 和 1048576 字节。
  constexpr operator uint64_t() const { return value_; }
  // 显式取出原始字节数，不做单位缩放。
  constexpr uint64_t toInt() const { return value_; }
  // 按精确表示输出，适合重新读入配置。
  std::string toString() const { return toString(value_); }
  // 可读序列化复用精确输出，避免近似显示造成精度损失。
  std::string serdeToReadable() const { return toString(); }
  // 可读反序列化先解析临时值，Serde 只在转换成功后替换目标对象。
  static Result<Size> serdeFromReadable(std::string_view input) { return from(input); }
  // 以两位小数显示较大容量，仅供估读。
  std::string around() const { return around(value_); }

  // 接收带可选单位的非负整数或无限值标记，解析失败返回配置错误。
  static Result<Size> from(std::string_view input);
  // 比较两种进制的精确写法，等长时选二进制。
  static std::string toString(uint64_t s);
  // 按字节数的有效位数选单位，允许显示时舍入。
  static std::string around(uint64_t s);

  // 最大值经 toString 输出为 infinity，是否允许该值由配置项另行校验。
  static constexpr Size infinity() { return std::numeric_limits<uint64_t>::max(); }

 private:
  // 这里只保存折算后的字节数，不保留输入使用的单位。
  uint64_t value_ = 0;
};

// 字节字面量直接构造容量。
inline constexpr Size operator""_B(unsigned long long value) { return Size(value * Size::kUnitB); }
// 将二进制千字节常量折算到字节。
inline constexpr Size operator""_KB(unsigned long long value) { return Size(value * Size::kUnitKB); }
// 按每 MB 含二的二十次方个字节展开。
inline constexpr Size operator""_MB(unsigned long long value) { return Size(value * Size::kUnitMB); }
// 将 GB 常量按二进制倍率计入容量。
inline constexpr Size operator""_GB(unsigned long long value) { return Size(value * Size::kUnitGB); }
// 用二的四十次方作为每 TB 的字节数。
inline constexpr Size operator""_TB(unsigned long long value) { return Size(value * Size::kUnitTB); }

// 无 B 的千级字面量采用十进制。
inline constexpr Size operator""_K(unsigned long long value) { return Size(value * Size::kUnitK); }
// 将每个 M 计为一百万字节。
inline constexpr Size operator""_M(unsigned long long value) { return Size(value * Size::kUnitM); }
// 将每个 G 计为十亿字节。
inline constexpr Size operator""_G(unsigned long long value) { return Size(value * Size::kUnitG); }
// 将每个 T 计为一万亿字节。
inline constexpr Size operator""_T(unsigned long long value) { return Size(value * Size::kUnitT); }

}  // namespace hf3fs

// 在 fmt 自己的命名空间注册容量格式化器，供日志等调用直接传入 Size。
FMT_BEGIN_NAMESPACE

// 沿用字符串格式规则，使容量文本支持相同的对齐与宽度设置。
template <>
struct formatter<hf3fs::Size> : formatter<std::string_view> {
  // 接受只读容量和当前输出上下文，返回写入后的迭代位置。
  template <typename FormatContext>
  auto format(const hf3fs::Size &size, FormatContext &ctx) const {
    // 临时精确文本在本次格式化调用内有效，直接写入目标上下文。
    return formatter<std::string_view>::format(size.toString(), ctx);
  }
};

FMT_END_NAMESPACE
