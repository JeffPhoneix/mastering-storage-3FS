#pragma once

#include "common/serde/Serde.h"

namespace hf3fs::serde {

// 通过包装类型选择换序编码，业务侧仍按本机数值使用 T。
template <class T>
struct BigEndian {
  // 对标量 T，声明 BigEndian<T> x 时 value 未初始化，使用空花括号初始化则会置零。
  BigEndian() = default;
  // 从本机值构造时把换序留给二进制转换。
  BigEndian(T v)
      : value(v) {}

  // 保存未换序的数值，文本输出也直接取此值。
  T value;
  // 隐式转回 T 时无需再次交换字节。
  operator T() const { return value; }
};

}  // namespace hf3fs::serde

// 为通用分派提供二进制和可读格式各自的双向转换。
template <class T>
struct hf3fs::serde::SerdeMethod<hf3fs::serde::BigEndian<T>> {
  // 无条件翻转 T 的字节，在小端主机上由此得到大端排列。
  static auto serdeTo(const BigEndian<T> &o) { return folly::Endian::swap(o.value); }
  // JSON 和 TOML 展示原值，避免把换序后的位模式当作数值。
  static auto serdeToReadable(const BigEndian<T> &o) { return o.value; }
  // 通用解码按此形参读取 sizeof(size_t) 字节，只有与写端 T 等宽时才对齐下一字段。
  static Result<BigEndian<T>> serdeFrom(size_t value) { return BigEndian<T>{folly::Endian::swap(value)}; }
  // 文本整数先转为 size_t，再直接构造包装对象，不做字节交换。
  static Result<BigEndian<T>> serdeFromReadable(size_t value) { return BigEndian<T>{value}; }
};
