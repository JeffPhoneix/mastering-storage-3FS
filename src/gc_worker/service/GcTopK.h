#pragma once

#include <algorithm>
#include <cstddef>
#include <vector>

namespace hf3fs::gc_worker::server {

/// Select entries in ranking order without copying the map's keys or values.
/// compare(a, b) is true when a ranks ahead of b. The heap keeps its lowest
/// ranked entry at the front, using O(k) additional memory. Returned pointers
/// remain valid only while the corresponding map entries remain valid.
// 每张物理表内按映射表分别选出总字节数最大的 k 个根，多个物理表映射到同一表时热点数可超过 k。
template <typename Map, typename Compare>
std::vector<const typename Map::value_type *> selectTopK(const Map &entries, size_t k, Compare compare) {
  // 候选项包含根键及其计数和大小，调用方还要用这些字段建立热点记录。
  using Entry = typename Map::value_type;
  // 只移动原映射中元素的地址，返回结果依赖原映射的元素继续有效。
  std::vector<const Entry *> top;
  // 根的数量不足 k 时只为实际可选的根分配空间。
  k = std::min(k, entries.size());
  // 禁用热点或没有候选时不建堆，也不会访问空堆的堆顶。
  if (k == 0) {
    // 空结果表示没有需要分配热点下标的根。
    return top;
  }
  // 堆满后原位替换末项，整个筛选过程最多保留 k 个指针。
  top.reserve(k);
  // 把调用方的领先关系用于指针比较，使入选项中排名最低的根位于堆顶。
  auto rankBefore = [&](const Entry *left, const Entry *right) { return compare(*left, *right); };
  // 每个根只考察一次，已淘汰的根不会再进入后续比较。
  for (const auto &entry : entries) {
    // 名额未满时先接纳当前根，无需达到大小门槛。
    if (top.size() < k) {
      // 保存映射内元素的地址，避免复制可能很长的根键。
      top.push_back(&entry);
      // 恢复堆序，使下一轮能直接取得当前入选门槛。
      std::push_heap(top.begin(), top.end(), rankBefore);
    // 链处理器只比较总字节数，与堆顶等大的根不会替换它，同分时入选集合可能受遍历顺序影响。
    } else if (compare(entry, *top.front())) {
      // 把排名最低的指针移到末尾，其余候选仍构成堆。
      std::pop_heap(top.begin(), top.end(), rankBefore);
      // 用新根覆盖出局项，保持入选数量不变。
      top.back() = &entry;
      // 将替换项纳入堆，重新确定下一轮要比较的最小总字节数。
      std::push_heap(top.begin(), top.end(), rankBefore);
    }
  }
  // 把堆转成从高到低的排名序列，调用方按此顺序向热点数组追加记录。
  std::sort_heap(top.begin(), top.end(), rankBefore);
  // finishPhysicalTable 用已有热点数加本次排名回填下标，再复制根信息，换表清空映射后指针即失效。
  return top;
}

}  // namespace hf3fs::gc_worker::server
