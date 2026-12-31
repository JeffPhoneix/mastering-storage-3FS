#pragma once

#include <cassert>
#include <folly/Random.h>
#include <span>
#include <vector>

namespace hf3fs {

// 从候选列表中抽取一项，各位置等概率，重复值会增加该值被选中的机会。
struct RandomUtils {
  // 返回选中元素的副本，若元素本身是视图，复制不会延长底层数据的寿命。
  template <typename T>
  static T randomSelect(const std::vector<T> &vec) {
    // 调用方必须提供非空列表，关闭断言时这里没有空列表兜底。
    assert(!vec.empty());
    // rand64 的上界不包含在结果中，可直接用作零基下标。
    return vec[folly::Random::rand64(vec.size())];
  }
};

}  // namespace hf3fs