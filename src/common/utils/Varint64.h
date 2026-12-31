#pragma once

#include <cstdint>
#include <fmt/format.h>

namespace hf3fs {

// 二进制输出用此类型前置长度，表和字符串按正文字节数计，数组按元素个数计。
struct Varint64 {
  // 解码器从低位起合入七位组，输入耗尽或读满十字节仍未终止时返回 kSerdeInsufficientLength。
  uint64_t value;

  // 局部变量写作 Varint64 v 时没有初值，解码时先清零再逐字节更新，失败后不会恢复原值或输入位置。
  Varint64() = default;
  // 将长度或偏移包装为变长字段，避免按固定八字节写出小数值。
  Varint64(uint64_t value)
      // 保留原始整数，字节数或元素数由写入该字段的上层决定。
      : value(value) {}

  // 返回底层整数的引用，允许调用方就地修改长度。
  operator uint64_t &() { return value; }
  // 只读转换复制数值，编码器可在副本上逐次右移而不改变原字段。
  operator uint64_t() const { return value; }
};

}  // namespace hf3fs

FMT_BEGIN_NAMESPACE

// 让长度和偏移沿用 64 位无符号整数的格式说明。
template <>
struct formatter<hf3fs::Varint64> : formatter<uint64_t> {
  // 接收字段副本和输出上下文，展示解码后的数值。
  template <typename FormatContext>
  auto format(hf3fs::Varint64 val, FormatContext &ctx) const {
    // 委托整数格式化器写入并交回下一处输出位置。
    return formatter<uint64_t>::format(static_cast<uint64_t>(val), ctx);
  }
};

FMT_END_NAMESPACE
