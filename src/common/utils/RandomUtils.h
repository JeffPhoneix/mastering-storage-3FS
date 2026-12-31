#pragma once

#include <cassert>
#include <folly/Random.h>
#include <span>
#include <vector>

namespace hf3fs {

// 为事务等路径从给定候选值中随机取一项。
struct RandomUtils {
  // 按元素位置抽样并按值返回，临时候选向量销毁后返回值仍可用。
  template <typename T>
  static T randomSelect(const std::vector<T> &vec) {
    // 调用方必须提供非空列表，关闭断言时这里没有空列表兜底。
    assert(!vec.empty());
    // 以元素数为排他上界生成下标，重复值占据的每个位置都参与抽样。
    return vec[folly::Random::rand64(vec.size())];
  }
};

}  // namespace hf3fs