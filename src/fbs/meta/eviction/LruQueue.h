#pragma once

#include <boost/intrusive/list.hpp>
#include <cstddef>
#include <cstdint>

namespace hf3fs::meta::eviction {

// Least recently used first. A lookup or a new value moves the entry to the
// front; the back is evicted. It needs no per-entry state.
// 每个 ValueCache 分片在自己的互斥锁内维护访问顺序，索引和字节账由分片管理，LRU 无需调用 Ops。
template <class Entry, class Ops>
class LruQueue {
 public:
  // 条目的新旧关系完全由链表位置表示，make 分配键值时无需预留尾部状态字节。
  static constexpr size_t kStateBytes = 0;
  // 沿用分片共享的调参接口，LRU 没有可热更新的阈值。
  struct Tuning {};

  // get 在索引中找到条目就把原节点移到队首，后续调用者仍需判断该版本能否使用。
  void hit(Entry &entry, const Tuning &) { list_.splice(list_.begin(), list_, list_.iterator_to(entry)); }
  // 分片已为新键腾出空间，直接排在最近访问端，计费字节和键哈希都不参与排序。
  void insert(Entry &entry, size_t, uint64_t, const Tuning &) { list_.push_front(entry); }
  // 同键回填通过版本和预算检查后视作一次新访问，新旧大小的差额由分片结算。
  void replace(Entry &old, Entry &fresh, size_t, size_t, const Tuning &) {
    // 先摘下旧节点，让分片随后能用同一链表挂钩把它转入待释放列表。
    list_.erase(list_.iterator_to(old));
    // 新副本从队首开始排队，替换后若超出预算，分片会继续从队尾回收。
    list_.push_front(fresh);
  }
  // 显式失效或新值超出分片预算时只摘下指定节点，调用方随后移除索引并扣费。
  void erase(Entry &entry, size_t, const Tuning &) { list_.erase(list_.iterator_to(entry)); }
  // 分片决定要回收多少，单次调用只按访问顺序选出并摘下一个条目。
  Entry *evict(size_t, const Tuning &) {
    // 空指针让批量回收停止扫描本分片，也让 shrink 结束本轮收缩。
    if (list_.empty()) return nullptr;
    // 队尾是本分片中最久未被查到或写入的条目。
    auto &victim = list_.back();
    // 侵入式链表摘链不会销毁对象，此时索引仍持有引用。
    list_.pop_back();
    // 分片据此移除索引，解锁后由 Change 释放缓存引用，已有 Handle 可继续读旧值。
    return &victim;
  }

 private:
  // 链表复用 Entry 自带的挂钩，按字节收缩只需判断队列是否为空，无需维护链长。
  boost::intrusive::list<Entry, boost::intrusive::constant_time_size<false>> list_;
};

}  // namespace hf3fs::meta::eviction
