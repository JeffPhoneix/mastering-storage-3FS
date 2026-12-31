#pragma once

#include <cstdint>
#include <fmt/format.h>

namespace hf3fs {

// 用独立类型让 SerdeMethod 按每字节七个有效位编码，BlobKV 用它保存块索引和键索引。
struct Varint32 {
  // 保存解码后的整数，解码器先清零再逐组累加，未读到终止字节时不能使用部分结果。
  uint32_t value;

  // 普通默认初始化不赋初值，需要零值的字段可用 Varint32{}。
  Varint32() = default;
  // 接受现成的 32 位索引，实际编码推迟到序列化时。
  Varint32(uint32_t value)
      // 这里只保存数值，编码占用的一至五个字节由数值大小决定。
      : value(value) {}

  // 可变对象允许通过整数引用直接更新底层值。
  operator uint32_t &() { return value; }
  // 只读对象按值取出整数，供编码器判断需要写出几组有效位。
  operator uint32_t() const { return value; }
};

}  // namespace hf3fs

FMT_BEGIN_NAMESPACE

// 继承无符号整数的格式选项，日志展示索引数值。
template <>
struct formatter<hf3fs::Varint32> : formatter<uint32_t> {
  // 将包装值写到调用方提供的格式化上下文。
  template <typename FormatContext>
  auto format(hf3fs::Varint32 val, FormatContext &ctx) const {
    // 转回普通整数后沿用已解析的格式，返回输出迭代器。
    return formatter<uint32_t>::format(static_cast<uint32_t>(val), ctx);
  }
};

FMT_END_NAMESPACE
