#pragma once

#include <folly/Hash.h>

namespace hf3fs {

// 为有符号宽整数提供统一类型名，下方哈希按其完整位模式计算。
using int128_t = __int128;
// 洗牌的 GCC11 分支在乘法前扩宽随机数，用乘积低 64 位判断是否重抽，高 64 位给出候选下标。
using uint128_t = unsigned __int128;

}  // namespace hf3fs

// 为使用无符号 128 位键的标准哈希容器提供散列函数。
template <>
struct std::hash<hf3fs::uint128_t> {
  // 从同一个键取两段参与混合，避免只截取低位而丢掉高位差异。
  constexpr size_t operator()(hf3fs::uint128_t const &i) const noexcept {
    // 无符号右移把原来的高半部移到最低 64 位。
    auto const hi = static_cast<uint64_t>(i >> 64);
    // 直接窄化得到原键的低半部。
    auto const lo = static_cast<uint64_t>(i);
    // 按高位在前的顺序混合为 64 位，再按容器要求返回 size_t。
    return folly::hash::hash_128_to_64(hi, lo);
  }
};
// 有符号键沿用无符号键的混合规则。
template <>
struct std::hash<hf3fs::int128_t> {
  // 接收有符号原值，负数也保留高位对散列的影响。
  constexpr size_t operator()(hf3fs::int128_t const &i) const noexcept {
    // 先按模 2 的 128 次方转换，再复用无符号特化拆分两半。
    return hash<hf3fs::uint128_t>{}(static_cast<hf3fs::uint128_t>(i));
  }
};
