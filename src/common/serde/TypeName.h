#pragma once

#include <variant>

#include "common/utils/Nameof.hpp"
#include "common/utils/TypeTraits.h"

namespace hf3fs::serde {

// 为变体编码选取类型标签，解码端用同一规则建立候选表。
template <class T>
inline constexpr std::string_view type_name_v = [] {
  // 检查类型是否提供可直接构造字符串视图的自定义名称。
  if constexpr (requires { std::string_view{T::kTypeNameForSerde}; }) {
    // 显式标签优先，可让协议名独立于 C++ 类型名。
    return std::string_view{T::kTypeNameForSerde};
  } else {
    // 未指定标签时使用短类型名，候选类型需留意同名冲突。
    return nameof::nameof_short_type<T>();
  }
}();

// 非变体默认没有候选名，遍历时不会访问任何元素。
template <class T>
inline constexpr auto variant_type_names_v = std::array<std::string_view, 0>{};
// 按模板参数顺序展开标签，使数组下标与变体分支编号对应。
template <class... Ts>
inline constexpr auto variant_type_names_v<std::variant<Ts...>> = std::array{type_name_v<Ts>...};

// 把输入标签转换成 Serde 交给 callByIdx 的八位分支号。
template <class T>
inline uint8_t variantTypeNameToIndex(std::string_view in) {
  // 从第一个候选开始计数，索引和未命中哨兵都受八位宽度限制。
  uint8_t i = 0;
  // 按声明顺序扫描当前变体的所有候选名称。
  for (auto &name : variant_type_names_v<T>) {
    // 完整匹配字符串，不做大小写或前缀转换。
    if (name == in) {
      // 同名时保留首个命中的分支。
      break;
    }
    // 每个未命中的候选使下标前进一位。
    ++i;
  }
  // 候选数能用八位表示时，未命中就返回该数量，AutoFallbackVariant 只保留未知标签，普通变体报越界。
  return i;
}

}  // namespace hf3fs::serde
