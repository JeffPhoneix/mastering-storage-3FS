#pragma once

#include <cstdint>
#include <limits>
#include <type_traits>

namespace hf3fs {
// 判断整数值能否原样存入 To，短串长度读写用这个结果做断言，实际转换由调用方执行。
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
  // 源有符号而目标无符号时，负数不能按原值保存。
  } else if constexpr (std::is_signed_v<From>) {
    // 先排除负值再转无符号，剩余数值只需检查目标上限。
    return from >= 0 && static_cast<uint64_t>(from) <= std::numeric_limits<To>::max();
  // 无符号源值天然不低于有符号目标的下限。
  } else {
    // 把目标正上限扩成无符号数比较，避免先把过大的源值转成负数。
    return from <= static_cast<uint64_t>(std::numeric_limits<To>::max());
  }
}
}  // namespace hf3fs
