#include "fbs/meta/ValueCache.h"

#include <algorithm>
#include <cstring>
#include <fmt/format.h>
#include <folly/container/F14Set.h>
#include <folly/hash/Hash.h>
#include <folly/memory/Malloc.h>
#include <limits>
#include <new>

#include "common/utils/MurmurHash3.h"

namespace hf3fs::meta {

namespace {
// 固定条目头部大小，避免每个小对象的固定开销悄然增长。
static_assert(sizeof(ValueCache::Entry) == 32);

// Shapes: an inode, a raw name of 0 to 16 bytes, a name digest.
// 零号形态只存 inode 编号。
constexpr uint8_t kInodeShape = 0;
// 父编号后最多直接保存十六字节原名。
constexpr size_t kInlineName = 16;
// 短名占用一到十七号，摘要另占一号以区别同长原名。
constexpr uint8_t kDigestShape = kInlineName + 2;
// 上限与头部二十一位值长字段一致。
constexpr size_t kMaxValue = (size_t(1) << 21) - 1;
// The index share of an entry: one 8-byte F14 slot at its usual load, plus
// chunk headers.
// 每项另计十六字节索引开销，属于预算估算。
constexpr size_t kIndexBytes = 16;

// 根据形态还原实际复制、比较和分配的键长。
size_t keySize(uint8_t shape) {
  // 编号固定八字节，短名减去编码偏移，长名追加固定摘要。
  return sizeof(uint64_t) + (shape == kInodeShape ? 0 : shape == kDigestShape ? 16 : shape - 1);
}

// 查询键和驻留条目必须从相同字节得到一致散列。
uint64_t hashOf(uint8_t shape, const char *key) {
  // 清零短键未覆盖的高位，防止未初始化内容影响结果。
  uint64_t words[3] = {};
  // 只复制有效字节，也避免对键地址作整数对齐假设。
  std::memcpy(words, key, keySize(shape));
  // 混入形态以区分零填充后内容相同的不同长度键。
  return folly::hash::hash_128_to_64(folly::hash::hash_128_to_64(words[0], words[1] ^ shape), words[2]);
}

// Retained amounts are cumulative per-thread counters, summed when collected.
// 用可加减的累计计数表示当前驻留量。
monitor::CountRecorder retained(std::string name, std::optional<std::string_view> tag = std::nullopt) {
  // 容量和总字节数默认不附带条目类别。
  std::optional<monitor::TagSet> tags;
  // 仅分类计数需要把类别文本复制进标签。
  if (tag) tags = monitor::TagSet{{monitor::TagKey::kTag, String(*tag)}};
  // 采集后保留余额，后续淘汰才能抵扣之前的插入。
  return monitor::CountRecorder(name, tags, /*resetWhenCollect=*/false);
}
}  // namespace

// 为按编号访问的 inode 建立进程内查询键。
ValueCache::Key ValueCache::Key::inode(InodeId id) {
  Key key;
  // 指定仅含编号的形态，后续不会读取名称区。
  key.shape_ = kInodeShape;
  // 进程内散列直接使用原始整数。
  const auto raw = id.u64();
  // 将编号复制到键首，查询不再依赖传入对象。
  std::memcpy(key.bytes_.data(), &raw, sizeof(raw));
  // 预计算分片和索引共用的散列。
  key.hash_ = hashOf(key.shape_, key.bytes_.data());
  return key;
}

// 用父目录与名称共同确定目录项，避免不同目录下的同名项混用。
ValueCache::Key ValueCache::Key::entry(InodeId parent, std::string_view name) {
  Key key;
  // 同名条目以父目录编号区分，长名也只对名称部分取摘要。
  const auto raw = parent.u64();
  std::memcpy(key.bytes_.data(), &raw, sizeof(raw));
  // 按名称字节数决定是否能在键内完整保留。
  if (name.size() <= kInlineName) {
    // 长度加一使空名称也区别于纯 inode 键。
    key.shape_ = uint8_t(name.size() + 1);
    // 原名紧跟编号保存，不额外写结束符。
    std::memcpy(key.bytes_.data() + sizeof(raw), name.data(), name.size());
  } else {
    // 超长名称使用独立形态，索引比较时只保留摘要。
    key.shape_ = kDigestShape;
    // 以零为种子写入十六字节摘要，同一父目录下的摘要碰撞无法再靠原名区分。
    MurmurHash3_x64_128(name.data(), int(name.size()), 0, key.bytes_.data() + sizeof(raw));
  }
  // 确定最终形态后再混合父编号和名称部分。
  key.hash_ = hashOf(key.shape_, key.bytes_.data());
  return key;
}

// 从条目本身借用值字节，调用方需在视图用完前持有引用。
std::optional<std::string_view> ValueCache::Entry::value() const {
  // 负缓存表示快照中没有该键。
  if (negative_) return std::nullopt;
  // 跳过变长键区，按值长截取，排除末尾策略字节。
  return std::string_view(key() + keySize(shape_), valueSize_);
}

// 重建申请时的精确长度，不包含索引摊销或分配器取整。
size_t ValueCache::Entry::allocated() const { return sizeof(Entry) + keySize(shape_) + valueSize_ + stateBytes_; }

// 索引退出和外部句柄销毁都在此归还引用。
void intrusive_ptr_release(const ValueCache::Entry *entry) {
  // 原子递减前若不止一份引用，仍有其他持有者负责后续释放。
  if (entry->refs_.fetch_sub(1, std::memory_order_acq_rel) != 1) return;
  // 最后一个持有者在析构前读出整块大小。
  const auto size = entry->allocated();
  // 只在独占销毁阶段恢复可写指针。
  auto *owned = const_cast<ValueCache::Entry *>(entry);
  // 显式结束定位构造的头部对象生命周期。
  owned->~Entry();
  // 连同尾随键值和可选状态一起归还分配器。
  folly::sizedFree(owned, size);
}

// 索引重排时通过条目内的键还原散列，无需额外保存散列字段。
size_t ValueCache::Hash::operator()(const Entry *entry) const { return hashOf(entry->shape_, entry->key()); }

// 用栈上的查询键匹配索引中的驻留对象。
bool ValueCache::Equal::operator()(const Key &key, const Entry *entry) const {
  // 先核对形态以确定两侧长度相同，再逐字节比较有效区。
  return key.shape_ == entry->shape_ && std::memcmp(key.bytes_.data(), entry->key(), keySize(key.shape_)) == 0;
}

// 索引按内容识别同键对象，不比较指针身份。
bool ValueCache::Equal::operator()(const Entry *a, const Entry *b) const {
  // 版本和值的变化不会让同一个键占据多个槽位。
  return a->shape_ == b->shape_ && std::memcmp(a->key(), b->key(), keySize(a->shape_)) == 0;
}

// 以拥有者指定的前缀分别登记占用、分类数量和容量。
ValueCache::Metrics::Metrics(std::string_view prefix)
    : bytes_(retained(fmt::format("{}.bytes", prefix))),
      // 分类计数的排列必须与 Kind 枚举下标一致。
      entries_{retained(fmt::format("{}.entries", prefix), "inode"),
               retained(fmt::format("{}.entries", prefix), "dentry"),
               retained(fmt::format("{}.entries", prefix), "negative")},
      capacity_(retained(fmt::format("{}.capacity_bytes", prefix))) {}

// 增减条目时使用相同分类，确保替换前后能分别记账。
ValueCache::Metrics::Kind ValueCache::Metrics::kindOf(const Entry &entry) {
  // 两类键的缺失结果都计入负缓存。
  if (entry.negative_) return kNegative;
  // 有值时才区分纯编号和目录项。
  return entry.shape_ == kInodeShape ? kInode : kDentry;
}

// 每个分片在自己的互斥锁下维护以下四项状态。
template <class Queue>
struct ValueCache::Shards<Queue>::Shard {
  // 策略队列决定命中后的变化和下一次淘汰对象。
  Queue queue;
  // 索引以原始指针存放条目，每个槽位另由缓存显式持有引用。
  folly::F14ValueSet<Entry *, Hash, Equal> index;
  // 当前驻留条目的计费总字节数。
  size_t bytes = 0;
  // 本片独享的容量，不能借用其他分片的空闲空间。
  size_t budget = 0;
};

// 初始化同一种策略的全部分片。
template <class Queue>
ValueCache::Shards<Queue>::Shards(size_t capacityBytes, size_t count)
    // 外层已将片数取整到二次幂，减一即可形成下标掩码。
    : mask_(count - 1) {
  // 头部只能表示零或一个附加字节，拒绝更大的策略状态。
  static_assert(Queue::kStateBytes <= 1, "Entry::stateBytes_ has 1 bit");
  // 一次预留所有分片指针的位置。
  shards_.reserve(count);
  // 每轮建立一个独立的锁和队列。
  for (size_t i = 0; i < count; ++i) {
    // 单独分配含互斥锁的分片，移动指针不会移动锁。
    auto shard = std::make_unique<SynchronizedShard>();
    // 在片锁下设置均分后的整数预算，余数舍弃。
    shard->lock()->budget = capacityBytes / count;
    // 将分片所有权交给缓存。
    shards_.push_back(std::move(shard));
  }
}

// 选择分片时避免与片内索引重复使用相同的低位。
template <class Queue>
typename ValueCache::Shards<Queue>::SynchronizedShard &ValueCache::Shards<Queue>::shardFor(const Key &key) {
  // F14 takes its chunk index from the low bits.
  // 高半部经掩码截取后直接作为分片下标。
  return *shards_[(key.hash_ >> 32) & mask_];
}

// 按片汇总占用，避免同时锁住全部请求路径。
template <class Queue>
size_t ValueCache::Shards<Queue>::bytes() const {
  size_t total = 0;
  // 每次只锁一片，读完即释放，前面的片可能已再次变化。
  for (const auto &shard : shards_) total += shard->lock()->bytes;
  return total;
}

// 析构扣减容量时按各片实际收到的预算计算。
template <class Queue>
size_t ValueCache::Shards<Queue>::capacity() const {
  // 空组返回零，其余分片等额，只需锁首片读取一次。
  return shards_.empty() ? 0 : shards_.size() * shards_.front()->lock()->budget;
}

// 同步查询只返回快照句柄，版本有效性留给外层确认。
template <class Queue>
ValueCache::Handle ValueCache::Shards<Queue>::get(const Key &key) {
  // 锁住目标片，避免查到指针后被另一请求替换或淘汰。
  auto shard = shardFor(key).lock();
  // 用查询键直接匹配索引指针指向的键区。
  auto found = shard->index.find(key);
  // 未命中返回空句柄，区别于命中负缓存。
  if (found == shard->index.end()) return {};
  // 索引引用保证持锁时对象仍存活。
  auto &entry = **found;
  // 在锁内更新 LRU 顺序或 S3FIFO 命中次数。
  shard->queue.hit(entry, tuning);
  // 解锁前取得独立引用，调用方可在锁外等待版本校验。
  return Handle(&entry);
}

// 为本次快照生成句柄，再决定是否把它纳入共享索引。
template <class Queue>
ValueCache::Handle ValueCache::Shards<Queue>::put(const Key &key,
                                                  uint64_t version,
                                                  std::optional<std::string_view> value,
                                                  Metrics *metrics) {
  // Copy the bytes outside the lock.
  // 在锁外复制调用方提供的可选值，并按策略预留状态区。
  auto result = make(key, version, value, Queue::kStateBytes);
  // 值长无法编码时直接返回空句柄，已有索引不变。
  if (!result) return result;
  // 新条目尚未发布，允许队列设置挂钩和内部状态。
  auto &entry = const_cast<Entry &>(*result);
  // 入片前先算出分配空间和索引合计开销。
  const auto need = Ops::charge(entry);
  // 同一键的并发回填将竞争这一个分片。
  auto &synchronized = shardFor(key);
  // 变更对象先于锁创建，提前返回也会先解锁再释放旧引用。
  Change change(metrics);
  {
    // 将版本比较、队列更改和索引替换放在同一临界区。
    auto shard = synchronized.lock();
    // 锁外复制期间可能已有其他请求回填，须以拿到片锁后查到的版本为准。
    auto found = shard->index.find(key);
    // 未命中用空指针区分首次插入与同键替换。
    auto *old = found == shard->index.end() ? nullptr : *found;
    // A delayed snapshot fill must not replace a newer cached value. The
    // caller still receives its own snapshot, even when it is not admitted.
    // 旧快照迟到时仅交还本次快照，相同版本仍允许替换。
    if (old && old->readVersion_ > version) return result;
    // 旧条目的实际开销用于更新队列和分片余额。
    const auto oldCharge = old ? Ops::charge(*old) : 0;
    // 零预算或单项超过整片预算时无法驻留新值。
    if (shard->budget == 0 || need > shard->budget) {
      // 若已有同版本或更早的副本，即使新值放不下也要撤销旧副本。
      if (old) {
        // 先通知策略摘链并更新内部计数。
        shard->queue.erase(*old, oldCharge, tuning);
        // 同步撤销索引并延迟归还其引用。
        remove(*shard, *old, oldCharge, change);
      }
      // 即使没有驻留，本次请求仍能解码新快照。
      return result;
    }
    // 能容纳新值时根据是否同键选择队列操作。
    if (old) {
      // LRU 将新值前移，S3FIFO 继承原位置与命中状态。
      shard->queue.replace(*old, entry, oldCharge, need, tuning);
      // 先移除旧索引，避免插入同键时被判重复。
      remove(*shard, *old, oldCharge, change);
    } else {
      // 新键先腾出所需空间，此前已确认减法不会下溢。
      shrink(*shard, shard->budget - need, change);
      // 将新条目交给策略，S3FIFO 可凭散列识别历史命中。
      shard->queue.insert(entry, need, key.hash_, tuning);
    }
    // 队列已接纳条目，现将它加入同片索引。
    shard->index.insert(&entry);
    // 原始指针索引不自动计数，须为缓存另持一份引用。
    intrusive_ptr_add_ref(&entry);
    // 立即更新锁内余额，供随后的缩减判断使用。
    shard->bytes += need;
    // 锁外统计只需合并本次操作的净变化。
    change.bytes += int64_t(need);
    // 按新条目的正负和键形态增加对应类别。
    ++change.entries[Metrics::kindOf(entry)];
    // A replacement keeps its place and may have grown.
    // 替换后若体积增长则再次收缩，新条目也可能被淘汰。
    if (old) shrink(*shard, shard->budget, change);
  }
  // 句柄独立于驻留状态，离开临界区后仍持有本次值。
  return result;
}

// 同一入口支持按键撤销和验证失败后的条件撤销。
template <class Queue>
void ValueCache::Shards<Queue>::erase(const Key &key, const Entry *only, Metrics *metrics) {
  // 先定位可能保存该键的唯一分片。
  auto &synchronized = shardFor(key);
  // 锁外保留回收清单，让释放动作晚于解锁。
  Change change(metrics);
  {
    // 把身份复查与摘除放在同一把锁内，禁止替换穿插。
    auto shard = synchronized.lock();
    // 校验期间同键可能已换成新对象，即便两个对象的读版本相同也要区分。
    auto found = shard->index.find(key);
    // 未命中直接返回，按句柄删除还要求当前指针与校验时相同。
    if (found == shard->index.end() || (only && *found != only)) return;
    // 取出仍符合条件的驻留对象。
    auto &entry = **found;
    // 分片扣除整项开销，若条目在 S3FIFO 的小队列中，还要从小队列扣除相同字节数。
    const auto charge = Ops::charge(entry);
    // 先让策略解除挂钩，供回收链表复用。
    shard->queue.erase(entry, charge, tuning);
    // 从索引撤销可见性，外部持有的引用不受影响。
    remove(*shard, entry, charge, change);
  }
}

// 主动清理按条目数限制工作量，不以空闲字节数为终止条件。
template <class Queue>
size_t ValueCache::Shards<Queue>::evict(size_t maxEntries, Metrics *metrics) {
  // 所有分片共用同一个已移除计数。
  size_t evicted = 0;
  // 依次清理分片，不同时持有两把片锁。
  for (auto &synchronized : shards_) {
    // 已达到上限时连下一片的锁也无需获取。
    if (evicted == maxEntries) break;
    // 每片单独收集并释放，避免待回收列表跨片累积。
    Change change(metrics);
    {
      // 在本片锁内连续选取淘汰对象。
      auto shard = synchronized->lock();
      // 每成功移除一项才消耗一个额度。
      for (; evicted < maxEntries; ++evicted) {
        // 传入完整分片预算供策略判断小队列份额。
        auto *victim = shard->queue.evict(shard->budget, tuning);
        // 本片已空则转向下一片，不增加移除数。
        if (!victim) break;
        // 队列已脱链，继续清除索引和对应占用。
        remove(*shard, *victim, Ops::charge(*victim), change);
      }
    }
  }
  // 客户端停用条件 stat 缓存后，每批只要有移除就让出执行权，下一轮再检查开关。
  return evicted;
}

// 调用者持片锁，将驻留量压到本次插入或替换所需的上限。
template <class Queue>
void ValueCache::Shards<Queue>::shrink(Shard &shard, size_t limit, Change &change) {
  // 每次扣减后重新比较，达到目标立即结束。
  while (shard.bytes > limit) {
    // 策略按原预算选取对象，不用临时上限改变队列比例。
    auto *victim = shard.queue.evict(shard.budget, tuning);
    // 无对象可淘汰时停止，避免空转。
    if (!victim) return;
    // 按本次选中对象的实际计费量减少余额。
    remove(shard, *victim, Ops::charge(*victim), change);
  }
}

// 在片锁内收尾，前提是策略已释放该条目的挂钩。
template <class Queue>
void ValueCache::Shards<Queue>::remove(Shard &shard, Entry &entry, size_t charge, Change &change) {
  // 先扣减分片用量，让下一轮收缩看到最新余额。
  shard.bytes -= charge;
  // 记录延后反映到共享统计的负增量。
  change.bytes -= int64_t(charge);
  // 从旧对象所属类别扣除一项。
  --change.entries[Metrics::kindOf(entry)];
  // 删除索引后新查询不再能取得该对象。
  shard.index.erase(&entry);
  // 暂时保留索引引用，解锁后才可能触发最后一次释放。
  change.retired.push_back(entry);
}

// 按活动变体调用回调，读写路径共用同一分派逻辑。
template <size_t I, class Self, class F>
decltype(auto) ValueCache::visit(Self &self, F &&f) {
  // A chain of predictable branches, inlined, rather than std::visit's table
  // of calls.
  // 前面的类型都未匹配时，最后一个必为已构造的策略。
  if constexpr (I + 1 == std::variant_size_v<AnyShards>) {
    // 直接传入最后一种分片组并透传回调结果。
    return f(*std::get_if<I>(&self.shards_));
  } else {
    // 当前下标匹配就完成操作，不再检查其他策略。
    if (auto *shards = std::get_if<I>(&self.shards_)) return f(*shards);
    // 未匹配时保留回调的值类别继续查找。
    return visit<I + 1>(self, std::forward<F>(f));
  }
}

// 创建时固定分片数和队列类型，统计对象由外部持有。
ValueCache::ValueCache(size_t capacityBytes, size_t shardCount, Metrics *metrics, Eviction eviction)
    : metrics_(metrics) {
  // 即使请求零片也保留一个可寻址分片。
  size_t count = 1;
  // 向上取到二次幂以便用位掩码选片。
  while (count < std::max<size_t>(shardCount, 1)) count <<= 1;
  // 仅实例化配置所选的分片组。
  switch (eviction) {
    // 默认采用最近最少使用策略。
    case Eviction::LRU:
      // 在对应变体槽内按总容量创建 LRU 分片。
      shards_.emplace<size_t(Eviction::LRU)>(capacityBytes, count);
      break;
    // 选择带命中历史的双队列策略。
    case Eviction::S3FIFO:
      // 创建带状态字节的 S3FIFO 分片组。
      shards_.emplace<size_t(Eviction::S3FIFO)>(capacityBytes, count);
      break;
  }
  // 按均分后可用的总量入账，不计舍弃的余数。
  if (metrics_) metrics_->capacity_.addSample(int64_t(capacityBytes / count * count));
}

// 缓存退出时先归还所有索引引用，再注销容量。
ValueCache::~ValueCache() {
  // The index holds a reference to each entry: evict releases them, and takes
  // their share back from the process-wide metrics.
  // 以条目数上限遍历清空各片，已有外部句柄仍可继续使用。
  evict(std::numeric_limits<size_t>::max());
  // 按构造时相同的有效预算冲减共享容量。
  if (metrics_) metrics_->capacity_.addSample(-int64_t(visit(*this, [](auto &shards) { return shards.capacity(); })));
}

// 片锁已释放，此时统一回收并结算净变化。
ValueCache::Change::~Change() {
  // 逐项解除回收链挂钩并归还索引引用，最后一份引用才释放内存。
  retired.clear_and_dispose([](Entry *entry) { intrusive_ptr_release(entry); });
  // 未接入统计时也必须先完成上述回收。
  if (!metrics) return;
  // 只有净占用变化才写入累计计数。
  if (bytes) metrics->bytes_.addSample(bytes);
  // 分别检查三类驻留数量，替换可能跨类别。
  for (size_t kind = 0; kind < Metrics::kKinds; ++kind)
    // 同类等量替换无需更新计数。
    if (entries[kind]) metrics->entries_[kind].addSample(entries[kind]);
}

// 提供当前策略下所有分片的计费用量。
size_t ValueCache::bytes() const {
  // 通过只读分片接口逐片汇总。
  return visit(*this, [](const auto &shards) { return shards.bytes(); });
}

// 按分配器取整后的大小加索引摊销计费，不包含历史散列表。
size_t ValueCache::Ops::charge(const Entry &entry) { return folly::goodMallocSize(entry.allocated()) + kIndexBytes; }

// 策略状态位于申请区最后一字节，调用前必须已预留。
uint8_t &ValueCache::Ops::state(Entry &entry) { return *(reinterpret_cast<uint8_t *>(&entry) + entry.allocated() - 1); }

// 热更新仅调整现有队列参数，不重建缓存。
void ValueCache::setS3Fifo(const S3FifoOptions &options) {
  // 将新参数交给当前活动策略。
  visit(*this, [&](auto &shards) {
    // 编译期跳过没有设置接口的 LRU，S3FIFO 分别原子更新各参数。
    if constexpr (requires { shards.tuning.set(options); }) shards.tuning.set(options);
  });
}

// 为不允许回填的读取提供相同的快照所有权。
ValueCache::Handle ValueCache::make(const Key &key, uint64_t version, std::optional<std::string_view> value) {
  // 独立句柄不进入队列，无需策略字节。
  return make(key, version, value, 0);
}

// 按头部、有效键、值和可选状态的顺序构造单块对象。
ValueCache::Handle ValueCache::make(const Key &key,
                                    uint64_t version,
                                    std::optional<std::string_view> value,
                                    size_t stateBytes) {
  // 缺失时不分配值区，稍后另用负标记区分空字符串。
  auto stored = value.value_or(std::string_view());
  // 超过二十一位可表示的长度就返回空句柄，防止截短。
  if (stored.size() > kMaxValue) return {};
  // 一次申请全部空间，在开头定位构造带挂钩的头部。
  auto *entry = new (folly::checkedMalloc(sizeof(Entry) + keySize(key.shape_) + stored.size() + stateBytes)) Entry;
  // 记录数据所属快照，负结果同样需要版本校验。
  entry->readVersion_ = version;
  // 保存有效字节数，读取时无需寻找结束符。
  entry->valueSize_ = stored.size();
  // 保留形态以便重建键长和值起点。
  entry->shape_ = key.shape_;
  // 只有可选值缺席才标为负缓存。
  entry->negative_ = !value;
  // 先写入状态长度，后续才能按总长度定位尾字节。
  entry->stateBytes_ = stateBytes;
  // 仅在存在额外字节时清零，避免覆盖值或键的末尾。
  if (stateBytes) Ops::state(*entry) = 0;
  // 跳过完整头部，定位连续的键值存储区。
  auto *bytes = reinterpret_cast<char *>(entry + 1);
  // 只保存有效键字节，忽略查询键未使用的尾部。
  std::memcpy(bytes, key.bytes_.data(), keySize(key.shape_));
  // 拷贝非空值，调用方返回后即可释放原缓冲区。
  if (!stored.empty()) std::memcpy(bytes + keySize(key.shape_), stored.data(), stored.size());
  // 第一份句柄将引用计数从零增至一。
  return Handle(entry);
}

// 按构造时选定的策略执行查询。
ValueCache::Handle ValueCache::get(const Key &key) {
  // 直接返回分片持有后交出的句柄，不在这里验证版本。
  return visit(*this, [&](auto &shards) { return shards.get(key); });
}

// 提交同一快照的键、读版本和可选值。
ValueCache::Handle ValueCache::put(const Key &key, uint64_t version, std::optional<std::string_view> value) {
  // 将统计对象一并传给分片以合并替换及淘汰的影响。
  return visit(*this, [&](auto &shards) { return shards.put(key, version, value, metrics_); });
}

// MetaCache::erase 按已提交的键撤销本地副本，客户端也用此入口撤销无法继续验证的副本。
void ValueCache::erase(const Key &key) {
  // 空限定指针表示不检查对象身份。
  visit(*this, [&](auto &shards) { shards.erase(key, nullptr, metrics_); });
}

// 服务端发现版本低于刷新下限或目录校验未通过时，只撤销当时读到的对象。
void ValueCache::erase(const Key &key, const Handle &entry) {
  // 空句柄直接忽略，避免被内部接口解释为无条件删除。
  if (!entry) return;
  // 传入仍由句柄保活的地址，在分片锁内比较身份。
  visit(*this, [&](auto &shards) { shards.erase(key, entry.get(), metrics_); });
}

// 为后台分批释放和析构清空提供统一入口。
size_t ValueCache::evict(size_t maxEntries) {
  // 返回所选策略实际从索引移除的条目数。
  return visit(*this, [&](auto &shards) { return shards.evict(maxEntries, metrics_); });
}

}  // namespace hf3fs::meta
