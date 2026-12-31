#pragma once

#include <cstddef>
#include <cstdint>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <string_view>
#include <vector>

#include "common/monitor/Recorder.h"
#include "common/utils/String.h"
#include "fbs/meta/Common.h"

namespace hf3fs::meta::server {

// Blocks of consecutive directory entries with raw values. A block covers
// (prev, last name], or everything after prev when eof is set.
// 按父目录保存连续的目录项原始数据，查到的块还要由 MetaCache 校验目录版本。
class ListRangeCache {
 public:
  // 一个区间可同时证明有哪些名字及其间没有其他名字，空尾块也能证明已到目录末端。
  struct Range {
    // 排他起点，续读只返回字典序严格大于它的名字。
    String prev;
    // 为真时覆盖到目录末尾，即使没有条目也可结束分页。
    bool eof = false;
    // 父前缀桶的发布版本与分片版本下限取较大值，同一目录的驻留块共用此戳。
    uint64_t cacheStamp = 0;
    // The snapshot that supplied the bytes; production fills must supply it.
    // cacheStamp is only a lower bound of it.
    // 提供原始数据的实际快照版本，用于刷新下限和审计检查。
    uint64_t readVersion = 0;
    // The names and raw values, back to back: entry i's name ends at
    // ends[2i] and its value at ends[2i + 1].
    // 名称和原始值交替拼入同一缓冲区，每项省去相同的父目录键前缀。
    String bytes;
    // 按字节记录每段的排他结束偏移，名称和值各占一个位置。
    std::vector<uint32_t> ends;

    // 每两个偏移对应一条目录项，空尾块的条数为零。
    size_t size() const { return ends.size() / 2; }
    // 偶数下标记录名称的结束偏移，返回视图借用当前块的存储。
    std::string_view name(size_t index) const { return piece(2 * index); }
    // 奇数位置对应同一项的序列化值，解码时再与父目录和名字组合。
    std::string_view value(size_t index) const { return piece(2 * index + 1); }
    // Requires an entry.
    // 非空块的末名可作为下一块的排他起点。
    std::string_view last() const { return name(size() - 1); }
    // The first entry whose name follows `cursor`.
    // 找到游标后的第一项，返回条数表示本块已无可取条目。
    size_t upperBound(std::string_view cursor) const;
    // 按目录顺序复制一对名称和值并补齐两个偏移。
    void add(std::string_view name, std::string_view value);

   private:
    // 用相邻结束偏移切出一段，不复制底层字节。
    std::string_view piece(size_t index) const {
      // 首段从零开始，其他段紧接前一段。
      const uint32_t begin = index ? ends[index - 1] : 0;
      // 段长为结束偏移之差，允许空值占用零字节。
      return std::string_view(bytes).substr(begin, ends[index] - begin);
    }
  };
  // 共享只读块使校验协程挂起时即使发生淘汰，切片引用仍然有效。
  using Handle = std::shared_ptr<const Range>;

  // One instance per prefix and process.
  // 同一指标前缀下的多个缓存通过增减量共同维护驻留规模。
  class Metrics {
   public:
    // 用调用方前缀注册采集后不清零的四个计数。
    explicit Metrics(std::string_view prefix);

   private:
    // 允许缓存内部统一更新这些私有计数。
    friend class ListRangeCache;
    // 汇总索引内各块的估算字节数。
    monitor::CountRecorder bytes_;
    // 记录驻留块数，空尾块也占一个块。
    monitor::CountRecorder blocks_;
    // 记录各块实际包含的目录项总数。
    monitor::CountRecorder entries_;
    // 汇总各片取整后的可用字节预算。
    monitor::CountRecorder capacity_;  // summed over the caches sharing it
  };

  // 总字节预算分摊到各片，每块条数至少为一，指标指针可空且由外部持有。
  ListRangeCache(size_t capacityBytes, size_t shardCount, size_t blockEntries, Metrics *metrics = nullptr);
  // 销毁时从共享指标中扣回本实例的预算与剩余用量。
  ~ListRangeCache();

  // 每次只取一个候选块，MetaCache 固定整页切片后再统一校验父前缀桶。
  Handle lookup(InodeId parent, std::string_view cursor);
  // Ignored if `parent` holds a newer stamp or `range` predates a nonzero
  // `minReadVersion`. Drops the blocks of older stamps.
  // 校验输入次序后按条数拆块，非零下限约束实际快照版本。
  void put(InodeId parent, Range range, uint64_t minReadVersion = 0);
  // 清除该目录下低于观察戳的块，最后一块移除后不再保留戳，空尾块仍算驻留块。
  void discardOlder(InodeId parent, uint64_t cacheStamp);
  // Only while `range` is still cached.
  // 仅删除仍指向原对象的索引项，避免晚到的失效操作误删新块。
  void erase(InodeId parent, const Handle &range);

  // Walks every shard: not for request paths.
  // 逐片加锁合计驻留字节，不能当作全局瞬时快照。
  size_t bytes() const;

 private:
  // 最近使用链表的节点同时保留反查索引和归还预算所需的信息。
  struct Slot {
    // 淘汰时与块起点一起定位有序索引。
    InodeId parent;
    // 节点持有块的共享所有权，移出缓存后读者仍可持有它。
    Handle range;
    // 插入时计入分片的估算字节，删除时按原数扣回。
    size_t bytes = 0;
  };
  // 链表允许命中提升和退役转移时保持其他节点迭代器有效。
  using Slots = std::list<Slot>;

  // 有序索引按目录和区间起点定位游标的前驱。
  struct Key {
    // 同一父目录的区间在索引中连续排列。
    InodeId parent;
    // 起点视图借用节点所持块的字符串，释放块前须先撤销索引。
    std::string_view prev;  // owned by the immutable Range in the indexed slot
  };
  // 统一查找与插入使用的目录、起点排序规则。
  struct KeyLess {
    // 先比较目录编号，再比较同一目录内的起点。
    bool operator()(const Key &left, const Key &right) const {
      // 不同目录按数值排序，使范围扫描可在目录切换处停止。
      if (left.parent != right.parent) return left.parent.u64() < right.parent.u64();
      // 同目录内按名称字典序选择游标前最近的起点。
      return left.prev < right.prev;
    }
  };
  // 索引直接指向链表节点，命中后无需再搜索即可提升位置。
  using Index = std::map<Key, Slots::iterator, KeyLess>;

  // 同一父目录所有区间归入同片，版本替换与重叠检查可在一把锁下完成。
  struct Shard {
    // 互斥保护索引、链表和用量，防止查找看到只更新一侧的节点。
    std::mutex mutex;
    // 表头最近使用，超预算时从表尾淘汰。
    Slots slots;  // MRU at the front
    // 从目录与起点映射到当前驻留节点。
    Index index;
    // 当前已计费字节，不含退役后仍被读者引用的块。
    size_t bytes = 0;
    // 构造时分得的固定字节上限，不能借用其他分片的余额。
    size_t budget = 0;
  };
  // Applied and freed after the shard lock is released.
  // 汇集一次操作的净变化，并把移除节点的析构推迟到解锁后。
  struct Change {
    // 借用缓存提供的指标对象，空指针仍允许暂存退役节点。
    explicit Change(Metrics *metrics)
        : metrics(metrics) {}
    // 离开作用域时上报净变化，随后由成员析构释放节点。
    ~Change();
    // 按正负方向累加块数和目录项数，字节数由增删路径另记。
    void count(const Slot &slot, int64_t sign);
    // 可选的共享计数目标，生命周期须覆盖本次操作。
    Metrics *const metrics;
    // 移出的链表节点在这里保留最后一份缓存引用直到解锁。
    Slots retired;
    // 本轮驻留字节净增量，可因淘汰为负。
    int64_t bytes = 0;
    // 新增与移除的块数之差。
    int64_t blocks = 0;
    // 按每块实际条数合计的目录项净增量。
    int64_t entries = 0;
  };

  // 估算单块连同索引、链表与动态缓冲区的占用。
  static size_t slotBytes(const Range &range);
  // 仅按父目录选片，使跨页的重叠检查和失效操作只需锁一片。
  Shard &shardFor(InodeId parent);
  // 单块发布前重新核对目录戳、已有覆盖范围及分片预算。
  void putBlock(InodeId parent, Range range, uint64_t minReadVersion);
  // Require the shard lock. discardOlder() returns false if the parent holds a
  // newer stamp.
  // 持锁比较现存版本，返回假表示新来的块比驻留块更旧。
  bool discardOlder(Shard &shard, InodeId parent, uint64_t cacheStamp, Change &change);
  // 持锁腾出预算并把新块同时登记到链表和有序索引。
  void insert(Shard &shard, InodeId parent, const Handle &range, size_t need, Change &change);
  // 持锁撤销当前索引并返回后继，供连续删除区间时使用。
  Index::iterator remove(Shard &shard, Index::iterator current, Change &change);
  // 尝试移除片内最久未用的块，空片返回假。
  bool evict(Shard &shard, Change &change);

  // 每次拆分允许放入一块的最大条数。
  const size_t blockEntries_;
  // 实例独占各分片，向量内保存指针以保持互斥锁所在对象稳定。
  std::vector<std::unique_ptr<Shard>> shards_;
  // 分片数减一，用于截取父目录哈希的低位。
  size_t mask_ = 0;
  // 外部共享的计数器，可为空，析构时仍需访问。
  Metrics *const metrics_;
};

}  // namespace hf3fs::meta::server
