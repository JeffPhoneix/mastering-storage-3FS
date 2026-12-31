#include "storage/service/HotChunkCache.h"

#include <folly/small_vector.h>
#include <iterator>

#include "common/monitor/Recorder.h"

namespace hf3fs::storage {
namespace {

// 单次扫描每片最多检查 256 项，限制一次持有片锁的工作量。
constexpr size_t kCleanupEntriesPerShard = 256;
// 所有分片共用固定检查预算，实际分片超过 64 时缩小每片的份额。
constexpr size_t kCleanupEntriesPerBatch = 64 * kCleanupEntriesPerShard;

// 统计查到同键且物理块身份匹配的次数。
monitor::CountRecorder hotChunkCacheHits{"storage.hot_chunk_cache.hits"};
// 统计启用期间查不到键的次数，不含身份过期。
monitor::CountRecorder hotChunkCacheMisses{"storage.hot_chunk_cache.misses"};
// 统计同键副本与本次读持有的块身份不符而被摘除的次数。
monitor::CountRecorder hotChunkCacheStales{"storage.hot_chunk_cache.stales"};
// 只累计为新条目腾出容量而淘汰的旧条目数。
monitor::CountRecorder hotChunkCacheEvicts{"storage.hot_chunk_cache.evicts"};
// 每次成功写入映射计一次，包括替换同键副本。
monitor::CountRecorder hotChunkCacheInserts{"storage.hot_chunk_cache.inserts"};
// 统计填充名额已满时被拒绝的申请，未满时的同键冲突不计入。
monitor::CountRecorder hotChunkCachePopulateDrops{"storage.hot_chunk_cache.populate_drops"};
// 单列周期扫描因原块失去全部强引用而删除的条目。
monitor::CountRecorder hotChunkCacheUnreferencedEvictions{"storage.hot_chunk_cache.unreferenced_evictions"};
// 记录本批实际检查数，包括仍然存活的条目。
monitor::CountRecorder hotChunkCacheCleanupScanned{"storage.hot_chunk_cache.cleanup_scanned"};
// 记录一轮跨分片清理的耗时，包含等待片锁的时间。
monitor::LatencyRecorder hotChunkCacheCleanupLatency{"storage.hot_chunk_cache.cleanup_latency"};

}  // namespace

// 按构造时的分片数建立缓存，并监听后续配置更新。
HotChunkCache::HotChunkCache(const Config &config)
    : config_(config),
      shards_(config.shards()) {
  // 保存注册凭据，确保停机时能注销捕获当前实例的回调。
  onConfigUpdated_ = config_.addCallbackGuard([this] {
    // 回调只在开关关闭时清表，单独调低容量不会在这里触发淘汰。
    if (!config_.enable()) {
      // 清除所有分片的驻留副本，已借给读任务的引用由读者自行释放。
      clear();
    }
  });
}

// 析构复用显式停止逻辑，使回调在分片成员销毁前解除注册。
HotChunkCache::~HotChunkCache() { stopAndJoin(); }

// 将实例永久置为停用并清表，外部读任务的结束由调用方协调。
Result<Void> HotChunkCache::stopAndJoin() {
  // 只有第一次把标志从假改为真的调用执行清理，后续调用直接返回。
  if (!stopped_.exchange(true)) {
    // 销毁守卫会从配置对象移除回调，避免后续配置变更再访问缓存。
    onConfigUpdated_.reset();
    // 先关闭入口再逐片清空，等待片锁的插入者会在锁内复查开关。
    clear();
  }
  return Void{};
}

// 按逻辑键找到候选副本，再用当前读任务持有的物理块验证身份。
HotChunkCache::EntryPtr HotChunkCache::lookup(std::string_view key, const chunk_engine::Chunk &chunk) {
  // 停用时直接让批读走其他路径，不增加未命中计数。
  if (!enabled()) {
    return nullptr;
  }
  // 在锁外保留副本引用，便于命中时交给读者或过期时延后释放。
  EntryPtr entry;
  // 摘下的旧条目仍有非空指针，需要另记身份不符这一结果。
  bool stale = false;
  {
    // 根据完整二进制键定位唯一需要访问的分片。
    auto &shard = getShard(key);
    // 查找会提升访问顺序，必须与扫描推进和更新失效共用片锁。
    std::lock_guard lock(shard.mutex);
    // A hit moves its entry to the front. Advance first if this lookup will
    // validate the cursor's entry, so the sweep keeps its position.
    // 若即将移动的正是待扫描节点，先沿原顺序保存它的后继位置。
    if (shard.cleanupCursor != shard.map.end() && shard.cleanupCursor->first == key) {
      // 跳过由本次查询直接核验的节点，避免提升后打乱扫描进度。
      ++shard.cleanupCursor;
    }
    // 命中键就移到最近使用端，随后才决定该副本能否交付。
    auto it = shard.map.find(key);  // promotes to most-recently-used on hit.
    // 只有存在同键副本时才需要访问块引擎的弱引用。
    if (it != shard.map.end()) {
      // Rust 的 Weak 保留原分配地址，matches 只比较地址，无需解引用可能已销毁的块。
      if (it->second->identity->matches(chunk)) {
        // 在锁内复制共享指针，使解锁后并发失效无法夺走读者的副本。
        entry = it->second;
      } else {
        // 地址不同只能说明两者不能共用数据，无法据此判定哪个版本更新。
        stale = true;
        // 同步扣减容量并移出旧引用，退出临界区后才可能销毁数据。
        entry = removeLocked(shard, it);
      }
    }
  }
  // 没找到键时让调用方继续评估热点准入或普通读盘。
  if (!entry) {
    // 向监控上报查无此键，和下方的旧身份分开统计。
    hotChunkCacheMisses.addSample(1);
    // 实例计数只用于观测，无需通过它发布映射内容。
    misses_.fetch_add(1, std::memory_order_relaxed);
    return nullptr;
  }
  // 摘下的条目仍由 entry 持有，单独判断 stale 才不会把它当作命中返回。
  if (stale) {
    // 身份不符只计入 stales，批读收到空指针后仍可尝试填充。
    hotChunkCacheStales.addSample(1);
    stales_.fetch_add(1, std::memory_order_relaxed);
    return nullptr;
  }
  // 这里按身份计命中，即使批读随后发现长度不符而改走读盘路径，也不会撤销计数。
  hotChunkCacheHits.addSample(1);
  hits_.fetch_add(1, std::memory_order_relaxed);
  // 将不可变副本交给读任务，后续可按请求偏移取出有效区间。
  return entry;
}

// 用预计的整块长度做低成本预检，避免为装不下的内容扩读或复制。
bool HotChunkCache::canStore(std::string_view key, uint32_t chunkSize) const {
  // 缓存启用时只比较单项大小和单片预算，已有条目可在插入时淘汰。
  return enabled() && itemBytes(key, chunkSize) <= perShardCapacity();
}

// 批读仅让 UID 至少为 10、有效长度非零且通过块长和准入检查的请求竞争填充名额。
bool HotChunkCache::tryBeginPopulate(std::string_view key, uint32_t chunkSize) {
  // 缓存停用或单项超过分片预算时不占用填充名额。
  if (!canStore(key, chunkSize)) {
    return false;
  }
  {
    // 全部分片共用一把集合锁，防止不同键同时占用最后一个名额。
    auto guard = populating_.lock();
    // 名额上限为零或已用尽时不再尝试插入键。
    if (guard->size() < config_.max_concurrent_populates()) {
      // 集合复制键并以首次插入为成功条件，重复请求无需等待已有填充者。
      return guard->emplace(key).second;
    }
  }
  // 只有并发名额不足才走到这里，拒绝填充不影响原范围读请求。
  hotChunkCachePopulateDrops.addSample(1);
  return false;
}

// 填充名额一直保留到批读退出，即使整块校验失败清除了 cachePopulate，也由退出守卫在此归还。
void HotChunkCache::finishPopulate(std::string_view key) { populating_.lock()->erase(key); }

// 批读在回传后复查 lengthInfo，普通 RDMA 回写失败时即使整块校验通过也不会调用此处。
void HotChunkCache::insert(std::string_view key, EntryPtr entry) {
  // 填充期间可能已经停用，空副本也不能进入后续长度计算。
  if (!enabled() || entry == nullptr) {
    return;
  }
  // 按副本实际长度重新记账，不把磁盘读取的对齐尾部算进来。
  const auto entryBytes = itemBytes(key, entry->data.size());
  // 在锁外作用域暂存被替换或淘汰的引用，避免持锁析构大块数据。
  folly::small_vector<EntryPtr, 2> removed;
  // 仅统计因容量不足而移除的条目，替换同键不算淘汰。
  size_t evicted = 0;
  {
    // 同键替换和容量回收都只影响哈希选中的分片。
    auto &shard = getShard(key);
    // 在一把片锁内完成复查、腾空间和发布，避免并发插入同时花掉同一份预算。
    std::lock_guard lock(shard.mutex);
    // 等锁期间若已停机或缓存仍处于关闭状态，就放弃本次插入。
    if (!enabled()) {
      return;
    }
    // 取本次插入使用的单片预算，后续淘汰按同一数值判断。
    const auto capacity = perShardCapacity();
    // 单项本身超限时保留旧映射，同时避免下方无符号减法下溢。
    if (entryBytes > capacity) {
      return;
    }

    // Replace the old value and evict the least recently used entries until the new value fits.
    // 先查旧副本且不改变访问顺序，替换时要先扣掉旧值占用。
    if (auto it = shard.map.findWithoutPromotion(key); it != shard.map.end()) {
      // 保存旧引用直到解锁，移除过程中也会修正清理游标。
      removed.push_back(removeLocked(shard, it));
    }
    // 仅当现有占用超过为新项留空后的上限时继续淘汰。
    while (shard.bytes > capacity - entryBytes) {
      // 每轮移除链尾最久未访问的一项，并在锁内扣减对应字节。
      removed.push_back(removeLocked(shard, std::prev(shard.map.end())));
      // 按实际移除项数累计本次容量淘汰量。
      ++evicted;
    }

    // 腾足空间后把新副本移交映射，作为最近使用的条目。
    shard.map.set(key, std::move(entry));
    // 片内精确账目用于下一次插入时的容量判断。
    shard.bytes += entryBytes;
    // 将本次增加的估算字节并入全服务统计。
    totalBytes_.fetch_add(entryBytes, std::memory_order_relaxed);
    // 新映射计一项，替换时旧项已在移除路径扣减。
    totalEntries_.fetch_add(1, std::memory_order_relaxed);
  }
  // 有实际容量淘汰时才向监控提交本批数量。
  if (evicted != 0) {
    hotChunkCacheEvicts.addSample(evicted);
  }
  // 所有提前拒绝路径都已返回，这里只统计成功插入。
  hotChunkCacheInserts.addSample(1);
}

// 按键删除当前映射，失效操作与在途填充之间没有版本顺序保证。
void HotChunkCache::invalidate(std::string_view key) {
  // 即使此刻为空，先前的读也可能稍后插入旧副本，因此 lookup 仍须逐次比对块身份。
  if (totalEntries_.load(std::memory_order_relaxed) == 0) {
    return;
  }
  // 保留移出的引用到锁守卫析构之后，缩短持锁时间。
  EntryPtr removed;
  // 使用与批读完全相同的键分片规则定位旧值。
  auto &shard = getShard(key);
  // 串行化本片的更新失效、读命中和填充插入。
  std::lock_guard lock(shard.mutex);
  // 失效操作无需把即将删除的条目提升到最近使用端。
  auto it = shard.map.findWithoutPromotion(key);
  // 键可能已被扫描或容量淘汰删除，只有仍存在时才减账。
  if (it != shard.map.end()) {
    // 摘除映射不会使读任务已取得的共享指针失效。
    removed = removeLocked(shard, it);
  }
}

// 检查线程每次按预算扫描各片，清理已经没有强引用的物理块副本。
uint64_t HotChunkCache::evictUnreferenced() {
  // 缓存停用或当前为空时直接返回零，不启动本轮计时。
  if (!enabled() || totalEntries_.load(std::memory_order_relaxed) == 0) {
    return 0;
  }

  // 从计算扫描预算前开始计时，便于观察整轮清理成本。
  const auto started = RelativeTime::now();
  // 把总检查数均分到各片并受单片上限约束，未用额度不跨片转移。
  const auto limit = std::min(kCleanupEntriesPerShard, kCleanupEntriesPerBatch / shards_.size());
  // 累计所有分片实际访问的节点数，包含未删除的条目。
  uint64_t scanned = 0;
  // 跨片累加过期移除数，最终作为本轮结果返回。
  uint64_t evicted = 0;
  // 复用临时数组暂存当前分片摘下的引用，解锁后逐片释放。
  std::vector<EntryPtr> removed;
  // 每轮只锁一片，其他分片可同时服务读写请求。
  for (auto &shard : shards_) {
    {
      // 在片锁内检查弱引用并推进游标，防止并发提升或删除使迭代位置失效。
      std::lock_guard lock(shard.mutex);
      // 扫描途中若已关闭缓存则停止访问后续分片，保留已完成的统计。
      if (!enabled()) {
        break;
      }
      // 上次已走到尾部或尚未开始时才从最近使用端重新扫描。
      if (shard.cleanupCursor == shard.map.end()) {
        // 空表的起点仍为尾哨兵，下面的循环自然跳过该片。
        shard.cleanupCursor = shard.map.begin();
      }
      // 达到单片检查预算或片尾就停，未扫完时由成员游标保留下次起点。
      for (size_t checked = 0; checked < limit && shard.cleanupCursor != shard.map.end(); ++checked) {
        // 先推进再检查当前项，即使随后删除它也能继续遍历。
        auto it = shard.cleanupCursor++;
        // 按检查次数消耗预算，存活条目同样计入扫描量。
        ++scanned;
        // Rust 弱引用仍观察到强持有者时保留副本，下一轮再看。
        if (!it->second->identity->expired()) {
          continue;
        }
        // 原物理块已失去最后的强引用，摘下副本并暂存到锁外。
        removed.push_back(removeLocked(shard, it));
      }
    }
    // 临时数组只含本片移除项，清空之前先汇总数量。
    evicted += removed.size();
    // 在片锁外放下本片引用，避免整轮结束前一直占用已淘汰的数据。
    removed.clear();
  }
  // 上报实际检查量，便于与同轮清理数量对照。
  hotChunkCacheCleanupScanned.addSample(scanned);
  // 计时覆盖所有已处理分片以及锁外释放引用的过程。
  hotChunkCacheCleanupLatency.addSample(RelativeTime::now() - started);
  // 仅在确实删除过期副本时记录弱引用清理数量。
  if (evicted != 0) {
    hotChunkCacheUnreferencedEvictions.addSample(evicted);
  }
  // 返回摘除数，CheckWorker 另采样在表条目数和字节数，读者仍持有的副本可能尚未释放。
  return evicted;
}

// 逐片清空驻留内容，保留累计访问统计和仍在进行的填充登记。
void HotChunkCache::clear() {
  // 每片单独加锁和释放，不提供跨片同时清空的快照。
  for (auto &shard : shards_) {
    // Detach all entries under the lock and release their buffers after unlocking.
    // 旧表容器先于锁守卫构造，作用域结束时先解锁再销毁旧表。
    Shard::Map removed{0};
    // 将本片减账、换表和游标重置合并到一个临界区。
    std::lock_guard lock(shard.mutex);
    // 空片没有需要扣减的条目或待转移的数据。
    if (shard.map.empty()) {
      continue;
    }
    // 仅扣除当前锁定分片的占用，保留其他片的并发变化。
    totalBytes_.fetch_sub(shard.bytes, std::memory_order_relaxed);
    // 按交换前的映射大小扣减全局条目数。
    totalEntries_.fetch_sub(shard.map.size(), std::memory_order_relaxed);
    // 新空表从零字节开始记账。
    shard.bytes = 0;
    // 把整张旧表移出临界区的管理范围，避免逐项持锁释放。
    std::swap(removed, shard.map);
    // 旧迭代器不能用于新表，下一次扫描从新表起点开始。
    shard.cleanupCursor = shard.map.end();
  }
}

// 在调用者持有片锁时统一维护扫描位置、容量统计和映射成员关系。
HotChunkCache::EntryPtr HotChunkCache::removeLocked(Shard &shard, Shard::Map::iterator it) {
  // 只有被删节点正是下次检查目标时才需要移动游标。
  if (it == shard.cleanupCursor) {
    // 趁迭代器仍有效时保存后继，删除后不能再递增原位置。
    ++shard.cleanupCursor;
  }
  // 先移出共享引用，确保擦除节点时不会同步销毁整块内容。
  auto entry = std::move(it->second);
  // 在键仍有效时按插入时的公式算出应退还的字节。
  const auto bytes = itemBytes(it->first, entry->data.size());
  // 立即释放本片账面容量，让同一次插入的淘汰循环能判断是否足够。
  shard.bytes -= bytes;
  // 全局占用随摘链扣减，无需等待最后一个读者归还引用。
  totalBytes_.fetch_sub(bytes, std::memory_order_relaxed);
  // 每次移除只扣一项，替换插入会单独增加新项。
  totalEntries_.fetch_sub(1, std::memory_order_relaxed);
  // 完成依赖键和迭代器的操作后再删除映射节点。
  shard.map.erase(it);
  // 由调用者保管旧引用，将可能昂贵的析构推迟到解锁后。
  return entry;
}

}  // namespace hf3fs::storage
