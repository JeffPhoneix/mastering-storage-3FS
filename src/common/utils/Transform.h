#pragma once

#include <span>

#include "TypeTraits.h"

namespace hf3fs {
// 借用输入区间逐项转换，UserInfo 的格式化器借此收集各个 Gid 的底层值。
template <template <typename...> typename DstContainer, typename T, typename F>
auto transformTo(std::span<T> src, F &&transformer) {
  // 用只读元素引用推导返回类型 R，目标容器直接以 R 为元素类型。
  using R = std::invoke_result_t<F, const T &>;
  // 编译期区分标准 vector，只有这个分支会把容器返回给调用方。
  if constexpr (std::is_same_v<DstContainer<R>, std::vector<R>>) {
    // 单独构造输出，源区间的存储仍由调用方持有。
    std::vector<R> dst;
    // 每个输入对应一个输出，按元素数预留容量但不提前构造元素。
    dst.reserve(src.size());
    // 从头到尾把转换结果追加到对应位置，保留原有的组列表顺序。
    std::transform(src.begin(), src.end(), std::back_inserter(dst), std::forward<F>(transformer));
    // 返回填好的向量，空区间得到空向量。
    return dst;
  // 其他目标容器需要支持尾部插入，这个分支推导出的返回类型为 void。
  } else {
    // 局部容器只在本次转换期间存在。
    DstContainer<R> dst;
    // 转换仍会执行，分支结束时局部结果随容器一起销毁。
    std::transform(src.begin(), src.end(), std::back_inserter(dst), std::forward<F>(transformer));
  }
}
}  // namespace hf3fs
