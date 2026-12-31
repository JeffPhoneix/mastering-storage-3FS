#pragma once

#include <folly/hash/Hash.h>

#include "RobinHood.h"

namespace hf3fs {
// 让表中持有的字符串与查询时借用的视图走同一套哈希。
struct StringHash {
  // 配合透明比较器启用按视图查找，避免为查询临时构造字符串。
  using is_transparent = void;  // enable heterogeneous overloads

  // 按视图指定的长度读取键，内嵌零字节也参与计算。
  [[nodiscard]] auto operator()(std::string_view str) const noexcept -> uint64_t {
    // 统一调用视图的哈希实现，使相同内容落到相同的探测起点。
    return robin_hood::hash<std::string_view>{}(str);
  }
};

// 键值对直接放在槽位中，表重排时元素地址可能改变。
template <typename T>
using RHStringHashFlatMap = robin_hood::unordered_flat_map<std::string, T, StringHash, std::equal_to<>>;

// 以独立节点存放键值，槽位重排时移动节点指针。
template <typename T>
using RHStringHashNodeMap = robin_hood::unordered_node_map<std::string, T, StringHash, std::equal_to<>>;

// 键值对不超过六个 size_t 且移动构造和移动赋值均不抛异常时用平表，否则用节点表。
template <typename T>
using RHStringHashMap = robin_hood::unordered_map<std::string, T, StringHash, std::equal_to<>>;

// 只保存唯一字符串键，查询成员时同样允许传入视图。
using RHStringHashSet = robin_hood::unordered_set<std::string, StringHash, std::equal_to<>>;

// 为组合键的每个分量选择哈希器，供垃圾回收索引等调用。
struct RobinHoodHasher {
  // 按分量的静态类型分派，无需先把不同字段拼成字符串。
  template <typename T>
  size_t operator()(const T &x) const {
    // 这里只检查哈希器能否默认构造，若随后调用不合法，编译器不会改走备用分支。
    if constexpr (requires { robin_hood::hash<T>{}; }) {
      // 优先采用与表实现配套的分量哈希。
      return robin_hood::hash<T>{}(x);
    } else {
      // 无法构造时要求该类型提供可用的标准哈希。
      return std::hash<T>{}(x);
    }
  }
};

// 按传入顺序组合各字段，相等的键须使用相同的字段顺序。
template <typename... Args>
auto robinhoodCombineHash(Args &&...args) {
  // 例如回收索引依次传入表和键，由 Folly 混合各自的哈希值。
  return folly::hash::hash_combine_generic(RobinHoodHasher{}, std::forward<Args>(args)...);
}
}  // namespace hf3fs
