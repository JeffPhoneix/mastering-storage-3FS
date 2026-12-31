#pragma once

#include <algorithm>
#include <atomic>
#include <folly/FBString.h>
#include <folly/Synchronized.h>
#include <folly/container/EvictingCacheMap.h>
#include <folly/container/F14Set.h>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "chunk_engine/src/cxx.rs.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/ConstructLog.h"
#include "common/utils/Duration.h"
#include "common/utils/Size.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage {

// The Rust Weak keeps the original Arc allocation's identity unique. The cached
// bytes have their own lifetime and a reader holds its own physical chunk reference.
// 缓存条目把整块数据副本与产生它的物理块身份绑定，读任务另持强引用。
struct HotChunkCacheEntry {
  // 接管已复制的有效字节和块引擎降级得到的弱引用。
  HotChunkCacheEntry(std::string data, rust::Box<chunk_engine::WeakChunk> identity)
      : data(std::move(data)),
        identity(std::move(identity)) {}

  // 按实际块长保存数据，不包含整块读为对齐而多取的尾部。
  std::string data;
  // 弱引用保留原分配地址供比较，不会延长物理块本身的存活期。
  rust::Box<chunk_engine::WeakChunk> identity;
};

// A server-wide, sharded LRU cache holding full chunk contents to mitigate disk read hotspots.
// By default, the storage server's top-k read statistics (`Components::topChunks`) drive
// admission. A positive `admission_read_ratio` selects admission by read coverage.
// Population requires no background IO threads: the admitting read job is expanded to cover
// the whole chunk, the AioReadWorker reads it as usual (verified against the whole-chunk
// checksum), and the content is inserted at the end of batchRead.
// 服务端各目标共用分片缓存，批读负责准入和填充，检查线程负责分批清理。
class HotChunkCache {
 public:
  // 除分片数在构造时固定外，运行中的请求可读取更新后的策略。
  struct Config : ConfigBase<Config> {
    // 关闭开关会逐片清表，但不取消在途填充，重新开启后这些读任务仍可能写入。
    CONFIG_HOT_UPDATED_ITEM(enable, false);
    // total cache capacity in bytes, shared by all disks/targets on this server.
    // 各片均分字节预算，单独把容量调为零会停用缓存，已缓存的条目仍留在表中。
    CONFIG_HOT_UPDATED_ITEM(capacity, 4_GB);
    // chunks larger than this size are never cached.
    // 仅新填充受此值与 64 MiB 中较小者限制，调低上限不影响已有条目的查询。
    CONFIG_HOT_UPDATED_ITEM(max_chunk_size, 4_MB);
    // estimated read count (within one top_chunks interval) required to admit a chunk.
    // 覆盖率门槛为零时，批读用计入本次访问后的热点估算次数判定准入。
    CONFIG_HOT_UPDATED_ITEM(admission_read_count, 100u);
    // A positive value requires the read to cover at least this fraction of the chunk.
    // Zero uses the TopK read-count threshold.
    // 正值按本次有效读取长度占块长的比例准入，一表示要求覆盖整块。
    CONFIG_HOT_UPDATED_ITEM(admission_read_ratio, 0.0, [](double ratio) { return ratio >= 0.0 && ratio <= 1.0; });
    // max number of concurrent expanded (whole-chunk) populate reads.
    // 限制全服务同时持有填充资格的不同键数，设为零即拒绝新填充。
    CONFIG_HOT_UPDATED_ITEM(max_concurrent_populates, 64u);
    // Interval between batches of checks for expired chunk identities.
    // Zero disables periodic cleanup.
    // 检查线程按此间隔触发弱引用扫描，零值只关闭周期清理。
    CONFIG_HOT_UPDATED_ITEM(cleanup_interval, 1_s, [](auto interval) { return interval >= 0_s; });
    // number of LRU shards, each using an equal share of the cache capacity.
    // 固定分片数决定锁粒度与单片预算，至少一片才能按哈希取余。
    CONFIG_ITEM(shards, 64u, [](auto v) { return v >= 1 && v <= 1024; });
  };

  // 读任务持有不可变条目的共享引用，映射被淘汰后仍可读取副本。
  using EntryPtr = std::shared_ptr<const HotChunkCacheEntry>;

  // 借用组件配置，创建固定数量的分片并注册配置变化回调。
  explicit HotChunkCache(const Config &config);
  // 析构也执行停用流程，兼容组件已显式停止的情况。
  ~HotChunkCache();

  // 供批读读取准入策略，也供检查线程取得清理间隔。
  const Config &config() const { return config_; }

  // 停机标志优先于热开关，容量为零时即使开关打开也不可用。
  bool enabled() const { return !stopped_ && config_.enable() && config_.capacity() > 0; }

  // 读与更新使用相同的链编号和块编号构造进程内二进制键。
  static folly::fbstring makeKey(ChainId chainId, const ChunkId &chunkId) {
    // 取块编号的原始字节，保留其中可能出现的零字节。
    const auto &chunk = chunkId.data();
    // 返回值拥有拼接后的内容，批读可将它移入待填充列表。
    folly::fbstring key;
    // 按固定链编号宽度和实际块编号长度一次预留空间。
    key.reserve(sizeof(chainId) + chunk.size());
    // 链编号作为固定宽度前缀，区分不同链上的同名块。
    key.append(reinterpret_cast<const char *>(&chainId), sizeof(chainId));
    // 按显式长度追加完整块编号，物理版本另由弱引用判别。
    key.append(chunk.data(), chunk.size());
    return key;
  }

  // The caller holds its read reference throughout lookup. Erase a cached copy
  // whose identity differs from the chunk selected for this request.
  // 批读须持有当前块的强引用，只有返回副本的字节数也等于 chunkLen 时才复用数据。
  EntryPtr lookup(std::string_view key, const chunk_engine::Chunk &chunk);

  // Check whether the entry fits before expanding a read or copying its bytes.
  // 这里只检查启用状态和单片预算，热点与最大块长由批读另行判断。
  bool canStore(std::string_view key, uint32_t chunkSize) const;

  // try to acquire the (deduplicated, bounded) right to populate the given chunk: returns true
  // if the caller should expand its read job to the whole chunk and insert the content later.
  // every successful call must be paired with `finishPopulate` (whether or not the population
  // succeeded).
  // 同键已有填充者或并发名额用尽时返回 false，批读按原范围读取，不等填充结果。
  bool tryBeginPopulate(std::string_view key, uint32_t chunkSize);
  // 批读退出时按键归还资格，即使校验失败或提前返回也要执行。
  void finishPopulate(std::string_view key);

  // erase an entry (called on chunk update to release the stale copy promptly).
  // doUpdate 走到作业收尾时无论成败都会按键清除缓存，已持有副本的读任务仍能使用它。
  void invalidate(std::string_view key);

  // insert an entry, evicting LRU entries when over capacity.
  // 用新副本替换同键条目，单片空间不足时按最近使用顺序从尾部淘汰。
  void insert(std::string_view key, EntryPtr entry);

  // Scan a bounded batch for entries whose source Chunk has lost its last strong reference.
  // 每次仅检查各片的一段，返回本次因物理块失去强引用而删除的条目数。
  uint64_t evictUnreferenced();

  // 逐片移除缓存内容，进行中的填充资格仍由对应批读负责释放。
  void clear();

  // 永久停用并注销回调，函数本身不等待在途批读归还填充名额。
  Result<Void> stopAndJoin();

  // 返回所有分片当前记账的估算字节，不含已摘链但仍被读者持有的副本。
  uint64_t totalBytes() const { return totalBytes_.load(std::memory_order_relaxed); }
  // 返回映射中的条目总数，供检查线程采样和空缓存快判使用。
  uint64_t totalEntries() const { return totalEntries_.load(std::memory_order_relaxed); }
  // 累计身份匹配次数，调用者随后进行的长度检查不在统计内。
  uint64_t hitCount() const { return hits_.load(std::memory_order_relaxed); }
  // 只累计已启用时没有找到对应键的次数。
  uint64_t missCount() const { return misses_.load(std::memory_order_relaxed); }
  // 累计同键但物理身份不符的次数，与普通未命中分开记录。
  uint64_t staleCount() const { return stales_.load(std::memory_order_relaxed); }

 private:
  // 每片独立维护访问顺序、容量和清理进度，片间不能借用预算。
  struct Shard {
    // 映射持有二进制键的副本，并通过共享指针与读任务共享内容。
    using Map = folly::EvictingCacheMap<std::string, EntryPtr>;

    // 查询会改变访问顺序，因此也必须与插入、删除和扫描互斥。
    std::mutex mutex;
    // LRU map from folly; max size 0 disables its count-based eviction -- we evict manually
    // by accumulated bytes (see `insert`).
    // 关闭容器按条目数自动淘汰，确保删除统一经过字节记账。
    Map map{0};
    // Next entry to check in MRU-to-LRU order, or end() between sweeps.
    // 保存下次检查的位置，移动或删除该节点前须先推进游标。
    Map::iterator cleanupCursor = map.end();
    // 本片所有在表条目的估算字节和，仅在本片锁内增减。
    uint64_t bytes = 0;
  };

  // 插入、删除和准入预检用同一公式估算一个条目的预算消耗。
  static uint64_t itemBytes(std::string_view key, uint64_t chunkSize) {
    // 固定附加量用于估算条目管理开销，不能当作实测内存占用。
    constexpr uint64_t kPerEntryOverhead = 128;
    // 键与数据都按字节计入，再加上每项固定开销。
    return key.size() + chunkSize + kPerEntryOverhead;
  }

  // 同一键的查询、写入和失效始终落到同一片及其互斥锁。
  Shard &getShard(std::string_view key) { return shards_[std::hash<std::string_view>{}(key) % shards_.size()]; }

  // 按当前配置整除分片数并保底一个字节，总容量为零另由启用检查拦截。
  uint64_t perShardCapacity() const { return std::max<uint64_t>(uint64_t(config_.capacity()) / shards_.size(), 1); }

  // Detach an entry and update the accounting while holding the shard lock.
  // 调用方持片锁摘除并接管条目引用，可等解锁后再释放大块数据。
  EntryPtr removeLocked(Shard &shard, Shard::Map::iterator it);

  // 记录缓存实例的构造和销毁，便于对应服务组件的生命周期。
  ConstructLog<"storage::HotChunkCache"> constructLog_;
  // 借用外部配置，需覆盖缓存访问和回调注销的整个期间。
  const Config &config_;
  // 持有配置回调注册凭据，停机时销毁以移除捕获本对象的回调。
  std::unique_ptr<ConfigCallbackGuard> onConfigUpdated_;
  // 分片数组构造后不再扩缩，按键取出的分片地址保持稳定。
  std::vector<Shard> shards_;
  // 独立互斥锁保护全局在填充键集合，把并发限额检查和同键去重合在一起。
  folly::Synchronized<folly::F14FastSet<std::string>, std::mutex> populating_;
  // 跨片汇总在表字节数，宽松原子读不提供与条目数一致的联合快照。
  std::atomic<uint64_t> totalBytes_{};
  // 各片插入和移除共同维护的条目数，不能代替锁内查表。
  std::atomic<uint64_t> totalEntries_{};
  // 记录自实例创建以来的身份命中，清空映射时不归零。
  std::atomic<uint64_t> hits_{};
  // 记录查无此键的累计次数，停用时的直接返回不计入。
  std::atomic<uint64_t> misses_{};
  // 累计查询时的身份不匹配次数，周期扫描删除另有监控计数。
  std::atomic<uint64_t> stales_{};
  // 首次停止时原子置位，此后配置回调不能重新启用该实例。
  std::atomic<bool> stopped_{false};
};

}  // namespace hf3fs::storage
