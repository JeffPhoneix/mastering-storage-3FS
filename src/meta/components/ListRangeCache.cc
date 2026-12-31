#include "meta/components/ListRangeCache.h"

#include <algorithm>
#include <fmt/format.h>
#include <folly/logging/xlog.h>
#include <functional>
#include <iterator>
#include <ranges>
#include <utility>

namespace hf3fs::meta::server {
namespace {

// Include allocation bookkeeping even for short strings whose storage may be
// inline. Overcounting those strings keeps accounting conservative without
// depending on a particular standard library's small-string representation.
// 每次动态分配按两个指针宽度估算额外开销，短字符串也按此计费。
constexpr size_t kAllocationOverhead = 2 * sizeof(void *);

// 按预留容量加终止字节和分配开销计费，避免只统计已写入长度。
size_t stringBytes(const String &value) { return value.capacity() + 1 + kAllocationOverhead; }

// 判断块能否回答游标之后的读取，而非仅判断游标是否落在名称区间内。
bool covers(const ListRangeCache::Range &range, std::string_view cursor) {
  // 游标等于起点时可从首项读起，等于末名时只有带 EOF 的块能证明后面已无条目。
  return range.prev <= cursor && (range.eof || (range.size() && cursor < range.last()));
}

}  // namespace

// 在有序名称中定位严格晚于游标的第一项。
size_t ListRangeCache::Range::upperBound(std::string_view cursor) const {
  // 对连续下标二分查找分界点，全部跳过时得到条数作为结束下标。
  return *std::ranges::partition_point(std::views::iota(size_t(0), size()),
                                       // 游标是排他边界，即使块中没有同名项也要跳过所有更小的名字。
                                       [&](size_t index) { return name(index) <= cursor; });
}

// 把借入的名称和值复制进本块，使其脱离原始查询结果独立存活。
void ListRangeCache::Range::add(std::string_view name, std::string_view value) {
  // 先追加名称，保持每项的名称段在值段之前。
  bytes.append(name);
  // 记录名称结束位置，同时作为值的起点。
  ends.push_back(uint32_t(bytes.size()));
  // 原样保留序列化内容，读取选中条目时再解码。
  bytes.append(value);
  // 记下值末端，下一项名称将从这里开始。
  ends.push_back(uint32_t(bytes.size()));
}

// 注册按前缀共享的常驻计数，采集后保留当前值以继续累加差额。
ListRangeCache::Metrics::Metrics(std::string_view prefix)
    : bytes_(fmt::format("{}.list_bytes", prefix), std::nullopt, /*resetWhenCollect=*/false),
      blocks_(fmt::format("{}.list_blocks", prefix), std::nullopt, false),
      entries_(fmt::format("{}.list_entries", prefix), std::nullopt, false),
      capacity_(fmt::format("{}.list_capacity_bytes", prefix), std::nullopt, false) {}

// 初始化按字节限额的分片，并把每块条数限制在至少一条以保证拆分前进。
ListRangeCache::ListRangeCache(size_t capacityBytes, size_t shardCount, size_t blockEntries, Metrics *metrics)
    : blockEntries_(std::max<size_t>(blockEntries, 1)),
      metrics_(metrics) {
  // 即使请求零片也要保留可寻址的第一片。
  size_t count = 1;
  // 逐次翻倍到不小于请求值的二次幂，使低位掩码覆盖所有分片。
  while (count < std::max<size_t>(shardCount, 1)) count <<= 1;
  // 二次幂减一得到分片下标掩码。
  mask_ = count - 1;
  // 一次预留全部分片指针的位置。
  shards_.reserve(count);
  // 为每片独立创建互斥锁、索引和最近使用链表。
  for (size_t i = 0; i < count; ++i) {
    auto shard = std::make_unique<Shard>();
    // 平分预算后舍弃余数，单片无法容纳的块不能跨片存储。
    shard->budget = capacityBytes / count;
    // 将分片所有权移交缓存实例。
    shards_.push_back(std::move(shard));
  }
  // 指标只登记实际分配的预算，舍去的余数不算可用容量。
  if (metrics_) metrics_->capacity_.addSample(int64_t(capacityBytes / count * count));
}

// 缓存销毁时撤回自身对进程共享指标的贡献。
ListRangeCache::~ListRangeCache() {
  // The metrics are process-wide: take back what this cache still holds.
  // 汇总所有分片的负增量，循环结束后统一上报。
  Change change(metrics_);
  // 逐片核算销毁时仍驻留的数据。
  for (auto &shard : shards_) {
    // 在同一片锁下读取用量和节点，保证两类计数对应同一批块。
    std::lock_guard lock(shard->mutex);
    // 有共享指标时扣回本片的固定配额。
    if (metrics_) metrics_->capacity_.addSample(-int64_t(shard->budget));
    // 直接扣回已累计的片内字节，避免再次估算每个块。
    change.bytes -= int64_t(shard->bytes);
    // 遍历尚未淘汰的节点，逐个扣掉块及其条目。
    for (const auto &slot : shard->slots) change.count(slot, -1);
  }
}

// 插入传正一，移除传负一，以同一口径计算数量差额。
void ListRangeCache::Change::count(const Slot &slot, int64_t sign) {
  // 每个节点都计为一块，包括不含名称的尾块。
  blocks += sign;
  // 条目按实际数量折算，空块对条目计数没有影响。
  entries += sign * int64_t(slot.range->size());
}

// 局部锁先析构，再上报本轮净变化并释放退役链表。
ListRangeCache::Change::~Change() {
  // 未配置指标时跳过上报，成员仍照常析构。
  if (!metrics) return;
  // 字节净变化非零才修改共享用量。
  if (bytes) metrics->bytes_.addSample(bytes);
  // 块数抵消时省去一次计数更新。
  if (blocks) metrics->blocks_.addSample(blocks);
  // 即使块数相同，替换前后的条目数也可能不同。
  if (entries) metrics->entries_.addSample(entries);
}

// 按片汇总预算内的用量，不追踪已移出索引的在读副本。
size_t ListRangeCache::bytes() const {
  size_t total = 0;
  // 只依次访问各片，允许先访问的分片在汇总期间变化。
  for (const auto &shard : shards_) {
    // 持片锁读取与插入和淘汰同步更新的字节计数。
    std::lock_guard lock(shard->mutex);
    // 将本片当前用量计入本次合计。
    total += shard->bytes;
  }
  return total;
}

// 用父目录选片，避免一次目录失效操作跨越多把锁。
ListRangeCache::Shard &ListRangeCache::shardFor(InodeId parent) {
  // 用构造时的掩码把哈希值限制在向量下标范围内。
  return *shards_[std::hash<InodeId>()(parent) & mask_];
}

// 将节点、共享控制块和各缓冲区容量合并估算为一次入缓存的成本。
size_t ListRangeCache::slotBytes(const Range &range) {
  // One LRU list node and one ordered-index tree node per range. The shared
  // range allocation includes its control block.
  // 除对象本身外还计入链表链接和树节点指针。
  return sizeof(Slot) + 2 * sizeof(void *) + sizeof(Index::value_type) + 4 * sizeof(void *) + sizeof(Range) +
         4 * sizeof(void *) + 3 * kAllocationOverhead + stringBytes(range.prev) + stringBytes(range.bytes) +
         // 偏移表按已分配的整数容量计费，包含暂未填入的位置。
         range.ends.capacity() * sizeof(uint32_t) + kAllocationOverhead;
}

// 从游标附近的有序索引取得一个能继续分页的只读块。
ListRangeCache::Handle ListRangeCache::lookup(InodeId parent, std::string_view cursor) {
  // 同一目录的所有起点都在本片查找。
  auto &shard = shardFor(parent);
  // 锁住索引和链表直到复制句柄，防止查找与并发移除交错。
  std::lock_guard lock(shard.mutex);
  // 找到严格大于游标的第一个起点，其前驱才可能覆盖本次读取。
  auto next = shard.index.upper_bound(Key{parent, cursor});
  // 位于全表开头时没有前驱，不能向前移动迭代器。
  if (next != shard.index.begin()) {
    // 取起点不晚于游标的最后一个候选。
    auto previous = std::prev(next);
    // 通过索引迭代器直接访问链表上的块。
    auto slot = previous->second;
    // 前驱可能属于上一个目录，或已在游标之前结束，两种情况都不能命中。
    if (previous->first.parent == parent && covers(*slot->range, cursor)) {
      // 将命中节点移到表头，索引保存的迭代器仍然有效。
      shard.slots.splice(shard.slots.begin(), shard.slots, slot);
      // 在解锁前增加共享引用，调用方可跨协程等待保留原块。
      return slot->range;
    }
  }
  // 返回空句柄，分页调用方不能用不连续的后续块补上缺口。
  return {};
}

// 整批检查回填结果，再按块独立发布连续区间。
void ListRangeCache::put(InodeId parent, Range range, uint64_t minReadVersion) {
  // Reject before splitting or retiring blocks, even if this fill's directory
  // stamp is newer. Normal admission does not inspect the snapshot version.
  // 快照早于非零刷新下限时整批拒绝，不能让它先淘汰现有块。
  if (minReadVersion != 0 && range.readVersion < minReadVersion) return;
  // 固定输入条数作为校验和拆分的边界。
  const auto size = range.size();
  // 没有条目又不能证明结束的区间无法推进游标。
  if (!size && !range.eof) return;
  // 发布首块前检查全部名称，避免后半段出错时已缓存前半段。
  for (size_t index = 0; index < size; ++index) {
    // 首名必须越过排他起点，后续名称必须逐项严格递增。
    if (range.name(index) <= (index ? range.name(index - 1) : std::string_view(range.prev))) {
      XLOGF(DFATAL, "invalid cached listing interval for {}", parent);
      // 顺序异常时放弃整次回填。
      return;
    }
  }
  // 不超过单块上限时可直接转移已有缓冲区，包括空尾块。
  if (size <= blockEntries_) {
    // 交由单块路径执行版本比较与预算检查。
    putBlock(parent, std::move(range), minReadVersion);
    return;
  }

  // 第一块继承请求游标，后续块改用前一块的末名。
  String prev = std::move(range.prev);
  // 每轮消费从首个未处理条目开始的一段，直到输入耗尽。
  for (size_t first = 0; first < size;) {
    // 取本轮排他终点，最后一块允许不足上限。
    const size_t end = std::min(first + blockEntries_, size);
    // 子块共用版本信息，只有最后一块能继承目录结束标记。
    Range block{std::move(prev), range.eof && end == size, range.cacheStamp, range.readVersion, {}, {}};
    // 用末项值的结束偏移减去前一项末端，首块从字节零开始。
    block.bytes.reserve(range.ends[2 * end - 1] - (first ? range.ends[2 * first - 1] : 0));
    // 每条记录需要两个相对于新块的偏移。
    block.ends.reserve(2 * (end - first));
    // 按原顺序复制本段并重建从零起算的偏移表。
    for (size_t index = first; index < end; ++index) block.add(range.name(index), range.value(index));
    // 在移交块之前复制末名，让下一块的排他起点独立存活。
    prev = String(block.last());
    // 每块单独获取分片锁，允许其他回填在拆分期间插入。
    putBlock(parent, std::move(block), minReadVersion);
    // 下一轮从刚才的排他终点继续，不重复末项。
    first = end;
  }
}

// 发布单块时保证同一目录的驻留区间同戳且互不重叠。
void ListRangeCache::putBlock(InodeId parent, Range range, uint64_t minReadVersion) {
  // 先定位目标片以取得不随请求变化的预算。
  auto &shard = shardFor(parent);
  // 锁外估算整块成本，缩短片锁占用时间。
  const auto need = slotBytes(range);
  // 移动区间前保存版本戳，超大块也要参与版本比较。
  const auto cacheStamp = range.cacheStamp;
  // 空句柄表示尚无可发布的只读块。
  Handle handle;
  // 只有单片能容纳时才在锁外分配共享块。
  if (need <= shard.budget) handle = std::make_shared<const Range>(std::move(range));
  // 先构造变更记录，确保所有早退都先解锁再释放退役节点。
  Change change(metrics_);
  // 在同一片锁内完成版本复核、区间替换和预算更新。
  std::lock_guard lock(shard.mutex);
  // Recheck for every block: another fill may publish a newer stamp while a
  // large result is being split. Even an oversized fill retires older blocks.
  // 驻留戳更高就拒绝迟到的块，传入戳更高则先清空该目录的旧块，即使新块放不下。
  if (!discardOlder(shard, parent, cacheStamp, change) || !handle) return;
  // 后续比较借用共享句柄中的不可变区间。
  const auto &incoming = *handle;

  // 定位起点不早于新区间的首块，作为向后扫描的起点。
  auto current = shard.index.lower_bound(Key{parent, incoming.prev});
  // 若有前驱，还要检查从更早位置开始的重叠块。
  if (current != shard.index.begin()) {
    // 互不重叠的区间中只有紧邻前驱可能跨过新起点。
    auto previous = std::prev(current);
    // 仅同目录且能覆盖新起点之后内容的前驱需要纳入替换。
    if (previous->first.parent == parent && covers(*previous->second->range, incoming.prev)) current = previous;
  }

  // Only the first overlap can contain the incoming range. All retained
  // blocks already share its stamp, so other overlaps can be removed directly.
  // After a manual refresh, an obsolete covering block must not suppress a
  // fresh fill. Still reuse valid coverage, even from an older snapshot.
  // 只有索引仍在本目录内才可尝试复用已有块。
  if (current != shard.index.end() && current->first.parent == parent) {
    // 读取第一个候选的边界和快照版本。
    const auto &old = *current->second->range;
    // 旧块须满足刷新下限且起点足够早，过期覆盖不能阻止新数据进入。
    if ((minReadVersion == 0 || old.readVersion >= minReadVersion) && old.prev <= incoming.prev &&
        // 旧尾块可覆盖任意后缀，有限块只能包含末名不晚于它的有限新区间。
        (old.eof || (!incoming.eof && old.last() >= incoming.last()))) {
      // 已有完整覆盖时只提升该块的最近使用顺序。
      shard.slots.splice(shard.slots.begin(), shard.slots, current->second);
      // 同戳且满足下限时，即使新块来自更新的快照也不替换完整覆盖它的旧块。
      return;
    }
  }

  // 沿同目录删除重叠区间，遇到相接的起点即停止，新尾块则清到目录末端。
  while (current != shard.index.end() && current->first.parent == parent &&
         (incoming.eof || current->first.prev < incoming.last())) {
    // 删除整块并接续后继，不保留重叠块两侧的残片。
    current = remove(shard, current, change);
  }
  // 重叠区间清空后再按分片余额执行插入。
  insert(shard, parent, handle, need, change);
}

// 目录版本观察成功后，即使本页未触及的旧块也需清除。
void ListRangeCache::discardOlder(InodeId parent, uint64_t cacheStamp) {
  // 将该目录的版本比较限制在所属分片。
  auto &shard = shardFor(parent);
  // 让批量移除的节点在退出片锁后统一释放。
  Change change(metrics_);
  // 持锁期间禁止新回填改变正在比较的目录戳。
  std::lock_guard lock(shard.mutex);
  // 此处只做清理，遇到更新的驻留版本也无需发布任何内容。
  discardOlder(shard, parent, cacheStamp, change);
}

// 持锁判断传入版本能否写入，必要时先清空整个目录的旧版本。
bool ListRangeCache::discardOlder(Shard &shard, InodeId parent, uint64_t cacheStamp, Change &change) {
  // 用空起点找到该目录在索引中可能出现的首个位置。
  auto current = shard.index.lower_bound(Key{parent, {}});
  // 没有驻留块就没有版本限制，允许本次发布。
  if (current == shard.index.end() || current->first.parent != parent) return true;
  // 同目录所有块共享一个戳，读取首块即可比较。
  const auto retainedStamp = current->second->range->cacheStamp;
  // 同戳时留给调用方判断区间是否重叠，驻留戳更高则拒绝迟到的旧回填。
  if (retainedStamp >= cacheStamp) return retainedStamp == cacheStamp;
  // 传入戳更高时连续移除本目录所有旧块，不能与新块拼页。
  while (current != shard.index.end() && current->first.parent == parent) {
    // 使用删除返回的后继继续扫描，直到切换目录。
    current = remove(shard, current, change);
  }
  // 旧版本已清空，允许插入新版本。
  return true;
}

// 在已确认单块不超预算的前提下腾出空间并登记新节点。
void ListRangeCache::insert(Shard &shard, InodeId parent, const Handle &range, size_t need, Change &change) {
  // 先从预算扣掉新块成本，再与当前用量比较，避免两者相加溢出。
  while (shard.bytes > shard.budget - need) {
    // 无法再腾出空间时放弃插入，避免突破片内上限。
    if (!evict(shard, change)) return;
  }

  // 新块放在最近使用端，节点持有区间和本次计费值。
  auto slot = shard.slots.emplace(shard.slots.begin(), Slot{parent, range, need});
  // 用节点持有的起点视图建立索引，省去第二份名称拷贝。
  const bool inserted = shard.index.emplace(Key{parent, range->prev}, slot).second;
  // 同起点仍存在说明重叠清理不完整，继续执行会留下无索引节点。
  XLOGF_IF(FATAL, !inserted, "overlapping cached listing interval for {}", parent);
  // 在片锁内立即更新用量，供下一次准入判断使用。
  shard.bytes += need;
  // 把同一笔费用加入锁外上报的净变化。
  change.bytes += int64_t(need);
  // 同步累计新增的一块及其中的目录项数。
  change.count(*slot, 1);
}

// 撤销一条索引并移交节点所有权，供批量清除与单块淘汰复用。
ListRangeCache::Index::iterator ListRangeCache::remove(Shard &shard, Index::iterator current, Change &change) {
  // 索引失效前先保存对应的链表迭代器。
  auto slot = current->second;
  // 先撤销借用起点字符串的索引，再转移持有字符串的节点。
  auto next = shard.index.erase(current);
  // 按插入时记录的成本立即归还片内预算。
  shard.bytes -= slot->bytes;
  // 共享指标扣减与片内计费保持一致。
  change.bytes -= int64_t(slot->bytes);
  // 从净变化中扣除该块及其包含的条目。
  change.count(*slot, -1);
  // 将节点移交退役链表，避免在片锁内析构大块数据。
  change.retired.splice(change.retired.end(), shard.slots, slot);
  // 返回有序索引后继，调用方可从此处继续检查。
  return next;
}

// 从本片所有目录中选择最久未用的一块回收预算。
bool ListRangeCache::evict(Shard &shard, Change &change) {
  // 空链表无法继续淘汰，通知插入方停止。
  if (shard.slots.empty()) return false;
  // 命中和新插入都移到表头，因此表尾最久未使用。
  const auto &slot = shard.slots.back();
  // 用目录和起点反查索引，统一撤销两处记录及计费。
  remove(shard, shard.index.find(Key{slot.parent, slot.range->prev}), change);
  // 已移除一块，调用方可再次检查剩余空间。
  return true;
}

// 校验失败时按原句柄删除，避免误伤等待期间发布的新块。
void ListRangeCache::erase(InodeId parent, const Handle &range) {
  // 未命中没有待清理对象，也不能解引用空句柄。
  if (!range) return;
  // 按调用方给出的父目录定位原块所在片。
  auto &shard = shardFor(parent);
  // 将移除后的计数上报推迟到解锁之后。
  Change change(metrics_);
  // 锁内连续完成重查、身份比较和删除，防止新块在比较后插入。
  std::lock_guard lock(shard.mutex);
  // 用原句柄保留的起点查找当前驻留节点。
  auto found = shard.index.find(Key{parent, range->prev});
  // 相同起点也可能已被替换，只有对象身份仍相同才移除。
  if (found != shard.index.end() && found->second->range == range) remove(shard, found, change);
}

}  // namespace hf3fs::meta::server
