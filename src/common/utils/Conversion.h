#pragma once

#include <cstdint>
#include <limits>
#include <type_traits>

namespace hf3fs {
// 判断整数能否用 To 原样表示，SerDeser 仅在启用断言时据此检查短串字节数与 char 的互转。
template <typename To, typename From>
inline constexpr bool isSafeConvertTo(From from) noexcept {
  // 只接受整数类型，后续上下界比较不处理浮点舍入。
  static_assert(std::is_integral_v<From> && std::is_integral_v<To>);
  // 异号比较统一借用 uint64_t，限制两端宽度以免比较前就丢失高位。
  static_assert(sizeof(From) <= sizeof(uint64_t) && sizeof(To) <= sizeof(uint64_t));
  // 符号性相同时可以直接在共同整数类型中比较。
  if constexpr (std::is_signed_v<From> == std::is_signed_v<To>) {
    // 同时检查两端，窄化有符号数时负值也可能低于目标下限。
    return from <= std::numeric_limits<To>::max() && from >= std::numeric_limits<To>::min();
  } else if constexpr (std::is_signed_v<From>) {
    // 先排除负值再转无符号，剩余数值只需检查目标上限。
    return from >= 0 && static_cast<uint64_t>(from) <= std::numeric_limits<To>::max();
  } else {
    // 无符号源值不会低于有符号目标的下限，只需把目标上限转到无符号域比较。
    return from <= static_cast<uint64_t>(std::numeric_limits<To>::max());
  }
}
}  // namespace hf3fs
