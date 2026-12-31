#pragma once

#include "GcChainLocator.h"
#include "GcWorkerConfig.h"
#include "GcWorkerTypes.h"
#include "client/kvcache/KvCacheClient.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"

namespace hf3fs::gc_worker::server {

/**
 * @brief Deletion throughput plan for Phase 3 of one chain round.
 *
 * Boost mode engages when the chain must delete more bytes than its per-round
 * eviction budget (gc_evict_size_limit_per_chain).  It then scales the delete
 * batch size with the backlog ratio (see maxBatchRatio) and keeps several
 * conditional-remove batches in flight.  Without boost the plan is inactive and
 * exactly reproduces the serial gc_delete_batch_size loop.
 */
// 积压比例决定单批对象数，配置另行指定每波并发批数和字节限额倍率。
struct DeleteBoostPlan {
  // 仅在启用加速且候选量严格超过非零限额时置位。
  bool active = false;
  // 每批最多收集的对象数，按时段调整后的批量起算。
  size_t batchSize = 1;
  // 同一波可并发执行的批次数，默认逐批等待。
  size_t concurrency = 1;
  /// Cap on how much the backlog ratio may enlarge the batch size; 1 when inactive.
  // 限制积压比例对单批对象数的放大幅度。
  double maxBatchRatio = 1.0;
  /// Multiplier applied to gc_evict_size_limit_per_chain while active; 1 when inactive.
  // 只放大派发阈值，每波首批和不足一批的尾批仍可能使实际删除量超限。
  double evictSizeLimitMultiplier = 1.0;

  /// Build the plan for one round.
  /// @param baseBatchSize       gc_delete_batch_size
  /// @param deleteCandidateSize Total size of the blobs marked for eviction
  /// @param evictSizeLimit      gc_evict_size_limit_per_chain (0 = unlimited)
  // 用筛选结束时的候选总量生成计划，后续各波沿用同一批量和并发度。
  static DeleteBoostPlan make(uint32_t baseBatchSize,
                              uint64_t deleteCandidateSize,
                              uint64_t evictSizeLimit,
                              const GcDeleteBoostConfig &config);

  /// Per-round eviction budget: baseLimit scaled by evictSizeLimitMultiplier,
  /// saturating at the uint64 maximum.  Returns baseLimit when boost is inactive.
  // 将当前配置的字节限额换算为调度阈值，零始终表示不限量。
  uint64_t effectiveEvictSizeLimit(uint64_t baseLimit) const;
};

/**
 * @brief Time-of-day plan that enlarges the per-batch delete size.
 *
 * Unlike DeleteBoostPlan this does not depend on the eviction backlog: it applies
 * to every chain round that deletes blobs while gc_delete_batch_window is active.
 * The window is evaluated in the host's local time zone with a minute-level
 * inclusive start and exclusive end, and may wrap over midnight.
 */
// 按本机时钟决定是否放大删除批量，残留清理也使用该计划。
struct DeleteBatchWindowPlan {
  // 表示取样时刻落在启用的时间窗内。
  bool active = false;
  // 窗口外以一倍计算，不影响后续按积压量加速。
  uint32_t multiplier = 1;

  /// Evaluate the configured window at @param now for one chain round.
  // 用给定时间判断左闭右开的分钟区间，支持跨午夜。
  static DeleteBatchWindowPlan make(UtcTime now, const GcDeleteBatchWindowConfig &config);

  /// @param baseBatchSize gc_delete_batch_size; multiplied when active,
  /// saturating at the uint32 maximum and never below 1.
  // 每批至少处理一项，乘积超过 uint32_t 范围时取其最大值。
  uint32_t effectiveBatchSize(uint32_t baseBatchSize) const;
};

/**
 * @brief Processes a single chain for GC using KvCacheClient.
 *
 * Three-phase algorithm:
 * 1. List configured and undefined tables from the head target.
 * 2. Merge access timestamps/counts from other serving targets for both groups.
 * 3. Compute access statistics, then sort by evictAge ascending (youngest first),
 *    apply gc_rules capacity/STATE idle limits and batch conditional delete via KvCacheClient::remove().
 *
 * Status (GcChainSummary) is written to ctx_.chainStatus at each phase boundary.
 */
// 扫描器为每个在处理中的链任务创建一个实例，独占本轮条目和状态草稿。
class GcChainProcessor {
 public:
  // 调用协程持有表列表和定位器，处理器借用这些依赖直到本链任务返回。
  GcChainProcessor(kvcache::KvCacheClient &kvCacheClient,
                   const std::vector<String> &tables,
                   const GcChainLocator &locator,
                   const GcWorkerConfig &config,
                   GcContext ctx)
      // 同一客户端负责列举、残留回收和带条件删除。
      : kvCacheClient_(kvCacheClient),
        // 借用扫描器按链表 ID 查到的物理表列表，列表为空仍扫描未配置表。
        tables_(tables),
        // 分页期间通过定位器查询当前路由中的回收归属。
        locator_(locator),
        // 保留配置引用，允许删除阶段重新读取开关和限额。
        config_(config),
        // 接管上下文中的共享状态句柄、停止标志和事件回调。
        ctx_(std::move(ctx)) {}

  /**
   * @brief Processes a single chain: lists blobs and evicts those that violate
   * the capacity budgets or STATE idle-time limits defined by gc_rules.
   * @param chainId The chain to process
   * @param capacityLimit Per-chain capacity limit in bytes
   */
  // 按分配给本链的字节容量评估规则，提前返回也计入正常处理链数，摘要中的淘汰计数可能沿用上轮值。
  CoTask<void> processChain(flat::ChainId chainId, uint64_t capacityLimit);

  /// Zero out per-chain metrics (e.g. oldest_access_time) for a chain that is
  /// no longer a local head target.  Lightweight — no RPC, no coroutine needed.
  // 扫描器传入迁出链及需清零的表名，无需重新访问存储。
  static void clearMetrics(flat::ChainId chainId, const std::vector<String> &tables);

 private:
  /** Phase 1: List all blobs from the head target across all tables. Returns false on abort.
   *  Stages counts, sizes, hotspot metadata and BlobEntry::hotspotIndex.
   *  Access statistics are computed in Phase 3 after merging replica metadata. */
  // 将条目、逻辑字节和分表统计累积到调用方容器，返回假时不能据此淘汰。
  CoTask<bool> listBlobsFromHead(flat::ChainId chainId,
                                 BlobEntries &allBlobs,
                                 uint64_t &totalSize,
                                 robin_hood::unordered_map<std::string, gc_worker::GcTableStats> &tableAccum);

  /** Phase 2: Merge access timestamps and counts from non-head serving targets.
   *  Returns false if any listBlobs call to a non-head target fails. */
  // 无服务目标、分页出错或检测到停机时返回假，关闭 abort_on_merge_failure 后调用方仍使用已合并的数据。
  CoTask<bool> mergeAccessTimesFromOtherTargets(flat::ChainId chainId, BlobEntries &allBlobs);

  /** Phase 3: Single-pass rule-based eviction.  Oversized-root rules are derived
   *  from per-table hotspot data in tableAccum.  Final tableStats include hotspots. */
  // 按保留优先级分配字节预算，等待已派发批次返回后汇总成功数、逻辑字节和失败数。
  CoTask<EvictResult> evictByRules(flat::ChainId chainId,
                                   BlobEntries &allBlobs,
                                   uint64_t capacityLimit,
                                   const robin_hood::unordered_map<std::string, gc_worker::GcTableStats> &tableAccum);

  /** Flush one batch of pending evictions via conditional remove, grouped by table.
   *  Takes ownership of the batch so boosted waves can run several batches concurrently.
   *  Returns the per-batch result; entries are updated in place (removed flag, metrics). */
  // 接管指针数组并回写成功标志，条目本身由外层协程持有。
  CoTask<EvictResult> flushEvictBatch(flat::ChainId chainId, std::vector<BlobEntry *> entries);

  /** Await a wave of concurrent delete batches and merge their results. */
  // 等待同一波所有批次返回，再汇总成功数、删除字节和跳过数。
  static CoTask<EvictResult> mergeEvictWaves(std::vector<CoTask<EvictResult>> tasks);

  /** Run scanAndGC on a chain for all tables, paginating until exhausted. */
  // 独立扫描两类表的 GcChunk，提前返回也会把控制权交回副本合并流程。
  CoTask<void> scanAndGcOnChain(flat::ChainId chainId);

  /** gc_delete_batch_size with gc_delete_batch_window applied at @param now. */
  // 按传入时刻换算残留清理批量，不叠加淘汰积压倍率。
  uint32_t effectiveDeleteBatchSize(UtcTime now) const;

  /// Records an error into current_ and immediately pushes a status update.
  // 将最近错误及发生时间写入本链快照，阶段切换由调用者负责。
  void recordError(String message);

  /// Report the oldest retained access time per table via ValueRecorder.
  // 按表上报最老访问距今的秒数，并按链上报扫描容量占比。
  void reportOldestAccessTime(flat::ChainId chainId);

  /// Pushes current_ to the status callback (if set).
  // 有共享状态时整份发布当前草稿，供状态查询和扫描汇总读取。
  void reportStatus();

  // 客户端由工作节点侧持有，各批次通过它发起独立的对象事务。
  kvcache::KvCacheClient &kvCacheClient_;
  // 配置表逐表分页，未配置表另走物理键范围的补集。
  const std::vector<String> &tables_;
  // 提供服务副本顺序、同步盘信息和本机回收归属判断。
  const GcChainLocator &locator_;
  // 规则和批量计划取值后可复用，开关和字节限额另有轮中检查点。
  const GcWorkerConfig &config_;
  // 连接本链任务与扫描器的共享对象，变更日志可缺省。
  GcContext ctx_;

  /// Accumulated status snapshot for the chain being processed.
  // 从共享摘要继承未重算的字段，只有调用 reportStatus 才向读者发布本地改动。
  GcChainSummary current_;

  /// Previously reported table names, retained so disappeared tables' metrics can be zeroed.
  // 保存旧摘要中的有效表名，以便清零本轮消失的虚拟表和未配置表的年龄指标。
  std::vector<String> previousTables_;

  /// Wall-clock time captured once at processChain() start, used for
  /// secondary timestamp validity checks throughout the scan cycle.
  // 扫描起点的墙钟时间，统一用于次时间戳有效性和空闲时间判断。
  UtcTime scanNow_;

  /// AccessTimestamp with both primary and secondary set to the scan start
  /// time (seconds).  Used as maxAccessTimestamp in conditional remove: if the
  /// blob was accessed after the scan started, the delete is rejected.
  // 条件删除的两个秒级上界均取扫描起点，同秒访问不会单凭该条件被拒绝。
  storage::AccessTimestamp scanAccessTimestamp_;

  /// RelativeTime stamps for computing phase durations.
  // 从开始列举到列举返回计时，排除后续残留清理。
  RelativeTime listStart_;
  // 记录遍历其他服务副本前的相对时间，结束时折算为毫秒。
  RelativeTime mergeStart_;
  // 从发布淘汰阶段前开始计时，包含规则评估和等待删除结果的时间。
  RelativeTime gcStart_;
};

}  // namespace hf3fs::gc_worker::server
