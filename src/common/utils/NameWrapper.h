#pragma once

#include <algorithm>
#include <string_view>

namespace hf3fs {
// 将字段名、服务名或方法名字面量保存为可用作非类型模板实参的值。
template <size_t N>
struct NameWrapper {
  // 按数组长度复制全部字符和末尾空字符，包装对象无需借用输入数组。
  constexpr NameWrapper(const char (&str)[N]) { std::copy_n(str, N, string); }
  // 视图省去末尾一字节并借用内部数组，FieldInfo 和 MethodInfo 的 name 借用的是静态存储期的模板参数对象。
  constexpr operator std::string_view() const { return {string, N - 1}; }
  // 公开的定长数组把名称内容纳入模板实参，N 包含字面量的终止符。
  char string[N];
};
}  // namespace hf3fs
