#pragma once

#include <cstdint>
#include <string_view>

namespace hf3fs::kv {
// fixed size prefix
// 输入数组容纳四个字符和末尾空字符，只有前四字节参与编码。
inline constexpr uint32_t makePrefixValue(const char (&s)[5]) {
  // 首字符占最低八位，例如 INOD 对应 0x444f4e49，按小端写出后与 toStr 返回的字节一致。
  return s[0] + (static_cast<uint32_t>(s[1]) << 8) + (static_cast<uint32_t>(s[2]) << 16) +
         (static_cast<uint32_t>(s[3]) << 24);
}

// use enum for avoiding duplicated prefixes.
// 同一份键族清单生成枚举和反查分支，编码重复会产生同值的 case。
enum class KeyPrefix : uint32_t {
  // Unknown 单独定义，不参与下方清单生成的 case 重复检查。
  Unknown = makePrefixValue("UNKW"),
// 枚举值由持久化前缀决定，与声明次序无关。
#define DEFINE_PREFIX(name, s) name = makePrefixValue(s),

// 第一次展开后清单会撤销宏定义，留给下方反向映射重新定义。
#include "KeyPrefix-def.h"
};

// 返回指向字面量的视图，供拼键、前缀扫描和元数据写入检查直接使用。
inline constexpr std::string_view toStr(KeyPrefix prefix) {
  // 每个已登记的枚举值都映射到生成它的原始四字符前缀。
  switch (prefix) {
#define DEFINE_PREFIX(name, s) \
  case KeyPrefix::name:        \
    return s;

// 再次展开同一清单，避免为新键族另行维护字符串表。
#include "KeyPrefix-def.h"
    // 显式的 Unknown 和未登记的整数值共用兜底表示。
    default:
      // 保持四字节长度，避免把未知类型表示为空前缀。
      return "UNKW";
  }
}

}  // namespace hf3fs::kv
