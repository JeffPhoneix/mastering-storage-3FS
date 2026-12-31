#pragma once

#include <array>
#include <atomic>
#include <boost/intrusive/list.hpp>
#include <boost/smart_ptr/intrusive_ptr.hpp>
#include <cstddef>
#include <cstdint>
#include <folly/CPortability.h>
#include <folly/Synchronized.h>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "common/monitor/Recorder.h"
#include "common/utils/ConfigBase.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/eviction/LruQueue.h"
#include "fbs/meta/eviction/S3FifoQueue.h"

namespace hf3fs::meta {

// A byte-budgeted cache of FDB-version-labeled inode and directory entry
// values, evicting with the algorithm chosen when it is created.
// It does not judge freshness: users validate the version before use.
// 服务端保存快照字节，客户端的单名副本只存目标编号，条件 stat 还需另取该编号的属性副本。
class ValueCache {
 public:
  // A name longer than 16 bytes is keyed by its 128-bit MurmurHash3. Two such
  // names of one parent collide, and one is served the other's entry, with
  // probability about 2^-128 unless they are crafted to: that takes choosing
  // both names, so it is not defended against.
  // 查询键自带散列和有效字节，查找时无需先分配缓存条目。
  class Key {
   public:
    // 按真实编号定位 inode 的序列化内容。
    static Key inode(InodeId id);
    // 父编号和单个名称共同定位目录项，构造后无需保留名称视图。
    static Key entry(InodeId parent, std::string_view name);

   private:
    // 只向缓存内部开放编码细节，让索引与分片共用同一表示。
    friend class ValueCache;
    // 预先算好的散列同时供分片选择和索引查找使用。
    uint64_t hash_;
    // 区分 inode、不同长度的短名和长名摘要，也决定有效键长。
    uint8_t shape_;
    // 前八字节保存编号，其余最多十六字节保存名称或摘要。
    std::array<char, 24> bytes_;
  };

  // One allocation: this header, then the key and value bytes, then the
  // eviction algorithm's state bytes if it has any.
  // 将队列挂钩嵌入条目，退出淘汰队列后复用它串联待释放对象。
  class Entry : public boost::intrusive::list_base_hook<> {
   public:
    // 返回读到该值时的版本，调用方用它向缓存目录验证或发起条件请求。
    uint64_t readVersion() const { return readVersion_; }
    // A cached absence.
    // 真表示在该版本读到键不存在，服务端允许缓存缺失的目录项，缺失的 inode 只作临时结果。
    bool negative() const { return negative_; }
    // Empty when negative.
    // 返回借用条目存储的视图，读取期间须保留句柄。
    std::optional<std::string_view> value() const;

   private:
    // 缓存负责在发布前填充头部和尾随数据。
    friend class ValueCache;
    // 已持有引用或分片锁时只需原子增加计数，无需借此发布内容。
    friend void intrusive_ptr_add_ref(const Entry *entry) { entry->refs_.fetch_add(1, std::memory_order_relaxed); }
    // 索引和外部句柄共用释放入口，最后一个引用负责销毁。
    friend void intrusive_ptr_release(const Entry *entry);
    // 由内部构造函数在整块分配的起始处初始化头部。
    Entry() = default;
    // 头部之后紧接有效键字节，没有单独的键指针。
    const char *key() const { return reinterpret_cast<const char *>(this + 1); }
    // 返回原始分配请求的字节数，供定长释放和预算估算使用。
    size_t allocated() const;

    // 仅与同键当前驻留条目比较，淘汰后索引不再保留版本下限。
    uint64_t readVersion_ = 0;
    // 索引持有一份引用，调用方可跨线程独立持有其他引用。
    mutable std::atomic<uint32_t> refs_{0};
    // 以字节记录值长，二十一位最多表示比 2 MiB 少一字节。
    uint32_t valueSize_ : 21 = 0;
    // 五位足以区分所有键形态，读取时据此跨过键区。
    uint32_t shape_ : 5 = 0;
    // 单独保存缺失标记，避免与存在但长度为零的值混淆。
    uint32_t negative_ : 1 = 0;
    // 标记尾部是否额外分配了一个策略状态字节。
    uint32_t stateBytes_ : 1 = 0;  // set before the entry is shared
  };
  // 只读句柄可跨协程等待持有，即使原条目被替换也能继续解码。
  using Handle = boost::intrusive_ptr<const Entry>;

  // One instance per prefix and process.
  // 同一前缀下的缓存共享用量统计，生命周期由外部管理。
  class Metrics {
   public:
    // 按前缀区分服务端缓存和客户端副本。
    explicit Metrics(std::string_view prefix);

   private:
    // 缓存增删条目时直接累计各类变化。
    friend class ValueCache;
    // 前三项用作计数下标，末项限定数组长度。
    enum Kind : uint8_t { kInode, kDentry, kNegative, kKinds };
    // 缺失记录优先归入负缓存，正值再按键形态区分。
    static Kind kindOf(const Entry &entry);

    // 统计仍在索引中的条目预算占用。
    monitor::CountRecorder bytes_;
    // 分别记录三类驻留条目数。
    monitor::CountRecorder entries_[kKinds];
    // 汇总共享此对象的所有分片实际预算。
    monitor::CountRecorder capacity_;  // summed over the caches sharing it
  };

  // The eviction algorithms, in fbs/meta/eviction/.
  // 构造时选定队列类型，其顺序与分片变体的下标一致。
  enum class Eviction {
    // 最近访问的条目移到队首，队尾优先淘汰。
    LRU,     // eviction::LruQueue
    // 用小队列过滤一次性访问，另存已淘汰键的散列历史。
    S3FIFO,  // eviction::S3FifoQueue; resists scans, at some memory beyond the budget
  };
  // 复用队列定义的参数类型供配置回调传递。
  using S3FifoOptions = eviction::S3FifoOptions;
  // The eviction settings of a ValueCache owner (Meta's value cache, the meta
  // client's stat copies). The owner reads `policy` when it creates the cache
  // and applies the S3FIFO tuning from its hot-update callback.
  // 缓存拥有者从配置读取初始策略并转发后续调参。
  struct EvictionConfig : ConfigBase<EvictionConfig> {
    // Takes effect only at restart. It is declared hot so that an update
    // changing it is not rejected with every other item: such an update is
    // accepted and shown by get-config, while the running cache keeps the
    // policy it was created with.
    // 热更新可接受新选择，已创建的缓存仍沿用原队列。
    CONFIG_HOT_UPDATED_ITEM(policy, Eviction::LRU);
    // See S3FifoOptions: the small FIFO's share of each shard's budget, the
    // hits that move an entry from it to the main FIFO, and the ghost hashes
    // kept per retained entry (0 disables the ghost). Ignored by LRU.
    // 小队列的预算占比必须大于零且小于一。
    CONFIG_HOT_UPDATED_ITEM(s3fifo_small_ratio, 0.1, [](double v) { return v > 0.0 && v < 1.0; });
    // 晋升所需命中次数不能超过状态位可累计的三次。
    CONFIG_HOT_UPDATED_ITEM(s3fifo_promote_hits, 2u, [](uint32_t v) { return v >= 1 && v <= 3; });
    // 历史窗口按驻留项数乘比例后向下取整，设零后在下次裁剪时清空。
    CONFIG_HOT_UPDATED_ITEM(s3fifo_ghost_ratio, 0.9, [](double v) { return v >= 0.0 && v <= 1.0; });

   public:
    // 将当前三个配置值汇集为队列可接收的选项。
    S3FifoOptions s3fifo() const {
      // 用分片预算乘此比例得到小队列目标字节数。
      return {.smallRatio = s3fifo_small_ratio(),
              // 小队列淘汰时按此阈值决定是否晋升。
              .promoteHits = s3fifo_promote_hits(),
              // 历史记录上限按条目数计算，不按值长度计算。
              .ghostRatio = s3fifo_ghost_ratio()};
    }
  };

  // 将总字节预算平分给向上取整到二次幂的分片，可省略统计对象。
  ValueCache(size_t capacityBytes, size_t shardCount, Metrics *metrics = nullptr, Eviction eviction = Eviction::LRU);
  // 清空索引并扣回容量，外部句柄持有的条目仍然有效。
  ~ValueCache();

  // Ignored unless the cache evicts with S3FIFO.
  // 只更新现有 S3FIFO 队列共享的参数，不迁移条目。
  void setS3Fifo(const S3FifoOptions &options);

  // An entry that is not cached. Empty for a value of 2 MiB or more, which FDB
  // never stores.
  // 复制指定版本的可选值并返回独立句柄，不加入索引。
  static Handle make(const Key &key, uint64_t version, std::optional<std::string_view> value);
  // 空句柄表示未命中，非空句柄仍可能代表键不存在。
  Handle get(const Key &key);
  // Returns the entry even when it is not cached. Never replaces a newer value.
  // 值长达到 2 MiB 时返回空句柄，否则即使分片拒收，也返回本次传入的快照。
  Handle put(const Key &key, uint64_t version, std::optional<std::string_view> value);
  // 服务端提交写入或客户端收到零版本时按键撤销当前副本，不比较版本。
  void erase(const Key &key);
  // Only while `key` still holds `entry`.
  // 验证失败时仅删除当初检查的对象，空句柄不触发删除。
  void erase(const Key &key, const Handle &entry);
  // 各分片合计最多移除指定数量，返回实际移除数。
  size_t evict(size_t maxEntries);
  // Walks every shard: not for request paths.
  // 逐片汇总驻留条目的计费字节，不含历史散列表及仅由外部句柄保活的条目，也不保证跨片快照一致。
  size_t bytes() const;

 private:
  // 支持拿查询键直接查找只存条目指针的索引。
  struct Hash {
    // 启用异构查找，省去构造临时条目。
    using is_transparent = void;
    // 查询键已经在构造时算好散列。
    size_t operator()(const Key &key) const { return key.hash_; }
    // 驻留对象按尾随键重新计算相同的散列。
    size_t operator()(const Entry *entry) const;
  };
  // 相等判断只涉及键形态和有效键字节，与版本和值无关。
  struct Equal {
    // 允许查询键和条目指针混合比较。
    using is_transparent = void;
    // 按查询键定位索引里的同名条目。
    bool operator()(const Key &key, const Entry *entry) const;
    // 调换参数顺序时仍沿用同一比较规则。
    bool operator()(const Entry *entry, const Key &key) const { return (*this)(key, entry); }
    // 两个对象即便地址不同也可能代表同一索引键。
    bool operator()(const Entry *a, const Entry *b) const;
  };
  // What an eviction algorithm may learn about an entry.
  // 队列通过这些操作读取计费大小、键散列和专用状态。
  struct Ops {
    // The allocation and an index share.
    // 将分配器取整后的空间和索引摊销一起计入分片。
    static size_t charge(const Entry &entry);
    // 为历史记录提供与查询时一致的键散列。
    static uint64_t hash(const Entry &entry) { return Hash{}(&entry); }
    // The algorithm's state byte: requires kStateBytes == 1.
    // 只有预留状态字节的队列才能修改尾部。
    static uint8_t &state(Entry &entry);
  };
  // 待回收链表借用已脱队条目的挂钩，无需再次分配节点。
  using List = boost::intrusive::list<Entry, boost::intrusive::constant_time_size<false>>;
  // Applied and freed after the shard lock is released.
  // 在锁内收集一次变更，解锁后统一释放引用并更新统计。
  struct Change {
    // 即使未传统计对象也保留延迟回收功能。
    explicit Change(Metrics *metrics)
        : metrics(metrics) {}
    // 作用域退出时处理所有已摘除条目，包括提前返回路径。
    ~Change();
    // 借用缓存拥有者提供的统计对象，允许为空。
    Metrics *const metrics;
    // 暂存索引移交的引用，等待在锁外释放。
    List retired;
    // 用有符号字节差合并插入和淘汰。
    int64_t bytes = 0;
    // 按类别合并条目数变化，替换时新旧类别可能不同。
    std::array<int64_t, Metrics::kKinds> entries{};
  };

  // The shards of a cache evicting with `Queue`. They own the index and the
  // byte accounting; each shard's Queue, called only under its lock, orders
  // the entries and picks the victims. A Queue (see fbs/meta/eviction/) has:
  //  - kStateBytes: the bytes of state it keeps per entry, 0 or 1, read and
  //    written through Ops::state();
  //  - Tuning: settings shared by the shards, possibly empty;
  //  - hit(entry, tuning): a lookup found the entry;
  //  - insert(entry, charge, keyHash, tuning): a key not cached before;
  //  - replace(old, fresh, oldCharge, freshCharge, tuning): `fresh` holds the
  //    key of `old`, which leaves the queue;
  //  - erase(entry, charge, tuning): the key is erased, or its new value is
  //    too large to cache;
  //  - evict(budget, tuning): unlinks and returns the next victim, or nullptr
  //    when the shard is empty.
  // 每种策略实例化一组分片，共用索引和预算管理逻辑。
  template <class Queue>
  class Shards {
   public:
    // Empty until the cache emplaces its algorithm's shards. User-provided:
    // a defaulted one is not usable before ValueCache is complete.
    // 默认空实例供变体初始化，实际请求使用构造时选定的分片组。
    Shards() {}
    // 按指定分片数均分总字节数，余数不再分配。
    Shards(size_t capacityBytes, size_t count);

    // The request paths are inlined into ValueCache's dispatch, which then
    // costs one predictable branch.
    // 查找与命中后的队列调整在同一把分片锁内完成。
    FOLLY_ALWAYS_INLINE Handle get(const Key &key);
    // 复制键值后在目标分片内比较版本并尝试接纳，统计由外层传入。
    FOLLY_ALWAYS_INLINE Handle put(const Key &key,
                                   uint64_t version,
                                   std::optional<std::string_view> value,
                                   Metrics *metrics);
    // Only while `key` holds `only`, unless null.
    // 限定指针为空时按键删除，否则要求仍指向同一对象。
    FOLLY_ALWAYS_INLINE void erase(const Key &key, const Entry *only, Metrics *metrics);
    // 按分片顺序消耗全局条目额度，逐片结算变化。
    size_t evict(size_t maxEntries, Metrics *metrics);
    // 分别加锁读取各片当前占用。
    size_t bytes() const;
    // 按统一分片预算还原建缓存时计入的有效容量。
    size_t capacity() const;

    // 各片共享调参状态，空的 LRU 参数无需单独占位。
    [[no_unique_address]] typename Queue::Tuning tuning;

   private:
    // 每片独立维护队列、索引和字节账目。
    struct Shard;
    // 读命中也会改队列，因此读写都独占同一片的互斥锁。
    using SynchronizedShard = folly::Synchronized<Shard, std::mutex>;
    // 用键散列的高半部定位固定分片。
    SynchronizedShard &shardFor(const Key &key);
    // Both require the shard lock. Evicts down to `limit` bytes.
    // 调用方持锁时反复淘汰，直到计费字节不超过目标。
    void shrink(Shard &shard, size_t limit, Change &change);
    // Drops an entry that the queue has already let go of.
    // 队列已摘链后同步删除索引并把引用交给变更对象。
    void remove(Shard &shard, Entry &entry, size_t charge, Change &change);

    // 每片单独分配，让包含互斥锁的对象保持地址稳定。
    std::vector<std::unique_ptr<SynchronizedShard>> shards_;
    // 分片数减一，用于截取二次幂范围内的下标。
    size_t mask_ = 0;
  };
  // Indexed like Eviction.
  // 只构造选中策略的分片组，下标须与策略枚举对应。
  using AnyShards = std::variant<Shards<eviction::LruQueue<Entry, Ops>>, Shards<eviction::S3FifoQueue<Entry, Ops>>>;

  // 内部入口按策略要求额外预留零或一个状态字节。
  static Handle make(const Key &key, uint64_t version, std::optional<std::string_view> value, size_t stateBytes);
  // Calls `f` with the shards of the algorithm `self` was created with.
  // 保留缓存的只读限定和回调返回类型，逐项匹配活动分片组。
  template <size_t I = 0, class Self, class F>
  static decltype(auto) visit(Self &self, F &&f);

  // 缓存整个生命周期只启用一种队列策略。
  AnyShards shards_;
  // 外部统计对象需存活至缓存析构完成。
  Metrics *const metrics_;
};

}  // namespace hf3fs::meta
