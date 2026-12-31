#include "GcChainProcessor.h"

#include <algorithm>
#include <array>
#include <cstdlib>
#include <folly/experimental/coro/Collect.h>
#include <folly/logging/xlog.h>
#include <limits>
#define OPENSSL_SUPPRESS_DEPRECATED
#include <openssl/md5.h>
#include <set>

#include "GcAccessStats.h"
#include "GcBlobIndex.h"
#include "GcRules.h"
#include "GcTopK.h"
#include "client/kvcache/KvCacheKey.h"
#include "common/monitor/Recorder.h"

namespace hf3fs::gc_worker::server {
namespace {

// 按链和有效表保留最老访问年龄，表消失后需主动清零。
monitor::ValueRecorder gcOldestBlobAge{"gc_worker.oldest_blob_age", std::nullopt, /*resetWhenCollect=*/false};
// 按链保存扫描字节占分配容量的千分比，采集后仍保留上次值。
monitor::ValueRecorder gcChainUsageRatio{"gc_worker.chain_usage_ratio", std::nullopt, /*resetWhenCollect=*/false};
// 物理表收尾时按映射后的表名累计扫描对象数。
monitor::CountRecorder gcScannedBlobCount{"gc_worker.scanned_blob_count"};
// 按有效表累计客户端确认删除的对象数。
monitor::CountRecorder gcDeletedBlobCount{"gc_worker.deleted_blob_count"};
// 使用扫描时的逻辑长度衡量成功删除的字节数。
monitor::CountRecorder gcDeletedBlobSize{"gc_worker.deleted_blob_size"};
// 对删除成功的对象采样排序所用的年龄，包含大对象调整。
monitor::DistributionRecorder gcEvictedBlobAge{"gc_worker.evicted_blob_age"};
// 记录成功删除对象合并副本后的访问次数。
monitor::DistributionRecorder gcEvictedBlobAccessCount{"gc_worker.evicted_blob_access_count"};

// 覆盖整次链任务，阶段中止与逐项删除失败另有各自的记录口径。
monitor::OperationRecorder gcProcessChainRecorder{"gc_worker.process_chain"};
// 计量基准清单的列举过程，不含残留记录扫描。
monitor::OperationRecorder gcListBlobsRecorder{"gc_worker.list_blobs"};
// 记录副本合并的阶段结果，主动避让同步盘不计为失败。
monitor::OperationRecorder gcMergeAccessTimesRecorder{"gc_worker.merge_access_times"};
// 一次淘汰计时包含规则筛选及各波删除等待。
monitor::OperationRecorder gcEvictRecorder{"gc_worker.evict"};
// 比较合并前的主时间戳与当前副本的主时间戳，单位为秒。
monitor::DistributionRecorder gcAccessTimeGapSec{"gc_worker.access_time_gap_sec"};
// 基准扫描和副本扫描共用逐页调用计时。
monitor::OperationRecorder gcListBlobsRpcRecorder{"gc_worker.list_blobs_rpc"};
// 按物理表的一次批量调用计时，逐项错误另外累计。
monitor::OperationRecorder gcRemoveRpcRecorder{"gc_worker.remove_rpc"};
// 包括版本冲突在内的删除错误都按对象计数。
monitor::CountRecorder gcRemoveFailedBlobCount{"gc_worker.remove_failed_blob_count"};
// 记录遍历全链残留记录的耗时，内部可跳过失败表。
monitor::OperationRecorder gcScanAndGcRecorder{"gc_worker.scan_and_gc"};
// 按页区分残留扫描接口返回错误和正常返回。
monitor::OperationRecorder gcScanAndGcRpcRecorder{"gc_worker.scan_and_gc_rpc"};
// 累计客户端报告已处理的清理记录数。
monitor::CountRecorder gcScanAndGcProcessed{"gc_worker.scan_and_gc_processed"};
// 单独计入客户端返回假值的清理项。
monitor::CountRecorder gcScanAndGcSkipped{"gc_worker.scan_and_gc_skipped"};
// 统计页内清理事务错误，整页调用失败没有逐项计数。
monitor::CountRecorder gcScanAndGcFailed{"gc_worker.scan_and_gc_failed"};
// 每条链每轮进入积压加速分支时计一次。
monitor::CountRecorder gcDeleteBoostTriggered{"gc_worker.delete_boost_triggered"};

/// Sort a GcTableStats vector by table name (for stable display ordering).
// 消除哈希表迭代顺序对状态查询结果的影响。
void sortTableStats(std::vector<gc_worker::GcTableStats> &stats) {
  std::sort(stats.begin(), stats.end(), [](const auto &a, const auto &b) { return a.table < b.table; });
}

/// Build a sorted GcTableStats vector from a per-table map of GcTableStats.
/// The map key is the table name (duplicated in GcTableStats::table).
// 将内部累计表转换为可发布的状态副本，保留原始热点键供内部使用。
std::vector<gc_worker::GcTableStats> collectTableStats(
    const robin_hood::unordered_map<std::string, gc_worker::GcTableStats> &accum) {
  std::vector<gc_worker::GcTableStats> stats;
  // 每个有效表最终只占一行，预先分配对应空间。
  stats.reserve(accum.size());
  // 遍历各表累计值，表名已包含在统计对象内。
  for (const auto &[table, ts] : accum) {
    // 只在副本上转换热点根键，规则仍按原始字节匹配。
    stats.push_back(ts);
    // 逐项处理当前表来自不同物理表的热点。
    for (auto &hotspot : stats.back().hotspots) {
      // 可打印 ASCII 键原样保留，含其他字节的键整体转为十六进制，长键不会截短。
      hotspot.root = kvcache::displayKey(hotspot.root);  // display-friendly root (e.g. "abc...xyz") for UI and logging
    }
  }
  // 发布前按表名统一顺序。
  sortTableStats(stats);
  return stats;
}

// 为隐式水位规则和指标清零构造相同的表名集合。
std::vector<String> effectiveTablesForStatsAndRules(const std::vector<String> &tables, const GcWorkerConfig &config) {
  // 先去重该链配置的物理表名。
  std::set<String> effectiveTables(tables.begin(), tables.end());
  // 遍历全部虚拟表映射，此处不按当前物理来源过滤。
  for (const auto &tableMapping : config.virtual_table_mappings()) {
    // 空目标名不加入统计和水位范围。
    if (!tableMapping.virtual_table_name().empty()) {
      // 多条映射指向同名虚拟表时只保留一份。
      effectiveTables.insert(tableMapping.virtual_table_name());
    }
  }
  // 按集合顺序生成规则配置和上报逻辑需要的列表。
  return std::vector<String>(effectiveTables.begin(), effectiveTables.end());
}

// 将 uid 原始字节映射到 0 至 8191 号桶，供虚拟表规则按区间筛选。
uint32_t rawUserIdBucket(const std::string &rawUserId) {
  // 为每次计算独立保存完整摘要。
  std::array<unsigned char, MD5_DIGEST_LENGTH> digest{};
  // 按实际字节长度读取标识，内嵌零字节也参与计算。
  MD5(reinterpret_cast<const unsigned char *>(rawUserId.data()), rawUserId.size(), digest.data());

  // Python int(hashlib.md5(uid).hexdigest(), 16) % 8192 is the low
  // 13 bits of the big-endian digest integer.
  // 依大端顺序拼接末两字节后取模，得到从零开始的桶号。
  return ((uint32_t{digest[MD5_DIGEST_LENGTH - 2]} << 8) | uint32_t{digest[MD5_DIGEST_LENGTH - 1]}) % 8192;
}

// 判断用户桶是否属于这条映射的有效区间。
bool bucketRangeContains(uint32_t begin, uint32_t end, uint32_t bucket) {
  // 包含起点且排除终点，界限相等或反向均不命中。
  return begin < end && begin <= bucket && bucket < end;
}

// 同一映射中的前缀是任选关系。
bool anyPrefixMatches(const std::vector<String> &prefixes, const std::string &user) {
  // 依次尝试当前映射列出的用户前缀。
  for (const auto &prefix : prefixes) {
    // 排除空前缀，避免它匹配所有用户。
    if (!prefix.empty() && user.starts_with(prefix)) {
      // 首个匹配已满足前缀条件，无需继续查找。
      return true;
    }
  }
  // 没有有效前缀命中，调用方不能据此前缀条件改表。
  return false;
}

}  // namespace

// ---------------------------------------------------------------------------
// DeleteBoostPlan — adaptive delete batch size and concurrency
// ---------------------------------------------------------------------------

// 用筛选出的候选总字节估算积压，本轮各波共用同一批量和并发度。
DeleteBoostPlan DeleteBoostPlan::make(uint32_t baseBatchSize,
                                      uint64_t deleteCandidateSize,
                                      uint64_t evictSizeLimit,
                                      const GcDeleteBoostConfig &config) {
  // 默认串行执行，未达门槛时沿用一倍字节预算。
  DeleteBoostPlan plan;
  // 基础批量已经过时段调整，至少收集一个对象才形成批次。
  plan.batchSize = std::max<size_t>(1, baseBatchSize);
  // The budget comparison also guards a zero (unlimited) limit: without a limit
  // there is no backlog threshold to compare against, so boost stays off.
  // 限额为零表示不限量，候选恰好等于限额也不触发加速。
  plan.active = config.enable() && evictSizeLimit > 0 && deleteCandidateSize > evictSizeLimit;
  // 只有积压超过限额才读取加速参数。
  if (plan.active) {
    // 并发度以批次为单位，至少允许一批执行。
    plan.concurrency = std::max<uint32_t>(1, config.max_concurrency());
    // 放大系数的上限不得使批量比基础值更小。
    plan.maxBatchRatio = std::max(1.0, config.max_batch_ratio());
    // 单轮字节预算按独立倍率放宽，与批量放大上限分开计算。
    plan.evictSizeLimitMultiplier = std::max(1.0, config.evict_size_limit_multiplier());
    // Scale deletion gradually with the backlog instead of ramping up wave by
    // wave: the ratio of delete candidates to the per-round budget (capped at
    // max_batch_ratio) enlarges the base batch size.  A chain that is far over
    // budget therefore deletes at most max_batch_ratio times the base batch size,
    // and the batch size stays stable across the waves of one round.
    // 分母已由启用条件保证为正，按候选总量计算需要多少轮基础预算。
    auto ratio = static_cast<double>(deleteCandidateSize) / static_cast<double>(evictSizeLimit);
    // 将积压比例截在配置上限，限制单批规模。
    ratio = std::min(ratio, plan.maxBatchRatio);
    // 扩大对象数时舍去小数，并保留原有批量下限。
    plan.batchSize = std::max(plan.batchSize, static_cast<size_t>(static_cast<double>(plan.batchSize) * ratio));
  }
  return plan;
}

// 对调用方刚读取的单轮字节限额应用本轮倍率。
uint64_t DeleteBoostPlan::effectiveEvictSizeLimit(uint64_t baseLimit) const {
  // 无上限或无需放大时跳过浮点换算。
  if (baseLimit == 0 || evictSizeLimitMultiplier <= 1.0) {
    // 原样保留零值约定和整数精度。
    return baseLimit;
  }
  // 先用浮点数计算放大值，避免直接在整数域乘法溢出。
  auto scaled = static_cast<long double>(baseLimit) * evictSizeLimitMultiplier;
  // 用目标字节计数类型的上界做截断。
  constexpr auto maxLimit = std::numeric_limits<uint64_t>::max();
  // 乘积达到或超过可表示范围时禁止直接窄化。
  if (scaled >= static_cast<long double>(maxLimit)) {
    // 以最大可表示字节数作为有限预算。
    return maxLimit;
  }
  // 范围内只保留整字节。
  return static_cast<uint64_t>(scaled);
}

// ---------------------------------------------------------------------------
// DeleteBatchWindowPlan — time-of-day delete batch size
// ---------------------------------------------------------------------------

namespace {

/// Minute of day (0..1439) in the host's local time zone.
// 将取样时刻换算成主机当地从午夜算起的分钟数。
uint32_t localMinuteOfDay(UtcTime now) {
  // 按本地时区解释传入的纪元秒。
  auto local = fmt::localtime(static_cast<std::time_t>(now.toSeconds()));
  // 忽略秒内和分钟内的偏移，使整个分钟使用同一判定。
  return static_cast<uint32_t>(local.tm_hour) * 60 + static_cast<uint32_t>(local.tm_min);
}

}  // namespace

// 在一次批量计划创建时判断时间窗，批次执行中不重新取时。
DeleteBatchWindowPlan DeleteBatchWindowPlan::make(UtcTime now, const GcDeleteBatchWindowConfig &config) {
  // 未命中窗口时沿用默认一倍批量。
  DeleteBatchWindowPlan plan;
  // 未启用时无需解析起止时间。
  if (!config.enable()) {
    return plan;
  }
  // Both fields are validated when the config is loaded or hot-updated; a
  // malformed value can only come from a future default, so stay inactive.
  // 起点必须是当天可到达的时刻。
  auto start = parseClockMinute(config.start_time());
  // 终点额外允许用次日零点表示当天结束。
  auto end = parseClockMinute(config.end_time(), /*allowEndOfDay=*/true);
  // 解析失败或两端重合均视作没有有效窗口。
  if (!start || !end || *start == *end) {
    return plan;
  }
  // 将当前时刻和配置端点统一到当地分钟刻度。
  auto minute = localMinuteOfDay(now);
  // Inclusive start, exclusive end; start > end wraps over midnight.
  // 普通区间需同时满足两端，跨午夜时满足深夜或凌晨任一段即可。
  plan.active = *start < *end ? (minute >= *start && minute < *end) : (minute >= *start || minute < *end);
  // 命中才采用配置中的放大倍数。
  if (plan.active) {
    // 保存本次取样的倍率，后续计算不再访问配置。
    plan.multiplier = config.multiplier();
  }
  return plan;
}

// 将时间窗倍率应用到每批对象数并约束返回范围。
uint32_t DeleteBatchWindowPlan::effectiveBatchSize(uint32_t baseBatchSize) const {
  // 窗口外固定一倍，窗口内也不允许把批量缩为零。
  auto factor = active ? static_cast<uint64_t>(std::max<uint32_t>(1, multiplier)) : 1ULL;
  // 两个三十二位数先扩宽再相乘。
  auto scaled = static_cast<uint64_t>(baseBatchSize) * factor;
  // 将过大的批量截到客户端参数可表示的最大值。
  scaled = std::min<uint64_t>(scaled, std::numeric_limits<uint32_t>::max());
  // 兜底为一，避免零批量在残留扫描中被解释为整页处理。
  return static_cast<uint32_t>(std::max<uint64_t>(scaled, 1));
}

// 残留清理以本阶段开始时刻确定批量，无需先筛选淘汰候选。
uint32_t GcChainProcessor::effectiveDeleteBatchSize(UtcTime now) const {
  // 从当前配置读取时间窗并判定是否生效。
  return DeleteBatchWindowPlan::make(now, config_.gc_delete_batch_window())
      // 用通用删除批量作为每页内部拆分事务的基础值。
      .effectiveBatchSize(static_cast<uint32_t>(config_.gc_delete_batch_size()));
}

// ---------------------------------------------------------------------------
// Helpers: reportStatus and recordError
// ---------------------------------------------------------------------------

// 将本地草稿一次性发布给查询方和扫描器。
void GcChainProcessor::reportStatus() {
  // 上下文没有共享快照时跳过发布，本地计算仍可继续。
  if (ctx_.chainStatus) {
    // 只在复制整份单链摘要时持写锁，与状态查询的读锁互斥，等待远程调用时不持锁。
    ctx_.chainStatus->withWLock([&](auto &s) { s = current_; });
  }
}

// 立即发布错误及调用点的状态，列举出错时仍为 LISTING，合并中止时已转为 IDLE。
void GcChainProcessor::recordError(String message) {
  XLOGF(ERR, "GcChainProcessor: chain {} error: {}", current_.chainId, message);
  // 将错误消息移入草稿，覆盖上一次失败原因。
  current_.lastError = std::move(message);
  // 以发现错误的墙钟时间标记本次失败。
  current_.lastErrorTime = UtcClock::now();
  reportStatus();
}

// ---------------------------------------------------------------------------
// processChain — orchestrates the three phases
// ---------------------------------------------------------------------------

// 扫描器按链去重后等待本协程，返回后由外层清除在途标记并递减待完成数。
CoTask<void> GcChainProcessor::processChain(flat::ChainId chainId, uint64_t capacityLimit) {
  // 整链计时跨越所有异步阶段，列举失败早退时守卫析构会报告失败。
  auto processChainGuard = gcProcessChainRecorder.record();
  // 固定本轮比较访问时间的基准，避免不同页随扫描耗时改变年龄起点。
  scanNow_ = UtcClock::now();
  // Build an AccessTimestamp with both primary and secondary set to the scan
  // start time (seconds).  Passed as maxAccessTimestamp to conditional remove:
  // any access (read or check) after this point causes the delete to be rejected.
  // 存储协议以整秒记录访问，扫描起点也截到秒。
  auto scanSec = static_cast<uint32_t>(scanNow_.toSeconds());
  // 非同步更新分别比较高位读时间和低位检查时间，任一超过扫描起始秒才触发时间冲突。
  scanAccessTimestamp_ = storage::AccessTimestamp((uint64_t{scanSec} << 32) | uint64_t{scanSec});

  // Inherit the previous round's summary so that fields like totalBlobs,
  // totalSize, and tableStats remain visible until the current round
  // overwrites them.  This means between rounds the status reflects a mix
  // of old and new data, but callers always see non-zero metrics.
  // 若有历史摘要，先沿用尚未重新计算的字段。
  if (ctx_.chainStatus) {
    // 只在复制该链快照时持读锁，释放后才修改本地草稿和发起扫描。
    ctx_.chainStatus->withRLock([&](const auto &s) { current_ = s; });
  }
  // 清除本地表名缓存，按刚读取的摘要重新建立。
  previousTables_.clear();
  // 保存旧表名，后面替换表统计后仍能找到已消失的表。
  for (const auto &stats : current_.tableStats) previousTables_.push_back(stats.table);

  // Update identity and phase fields for the new round.
  // Clear previous error so that a successful round does not carry stale errors.
  // 以调度任务指定的链号标识本轮状态。
  current_.chainId = chainId;
  // 保存定位器分配的容量字节数，供规则预算和使用率计算。
  current_.capacityLimit = capacityLimit;
  // 先对外标记正在列举，残留清理期间也沿用这个状态。
  current_.state = gc_worker::GcChainState::LISTING;
  // 进度查询用同一扫描起点计算本链已运行时间。
  current_.scanStartTime = scanNow_;
  // 清掉旧消息，防止正常轮次继续报告上轮错误。
  current_.lastError.clear();
  // 错误时间随消息一起复位。
  current_.lastErrorTime = UtcTime{};
  // Boost state describes only the round that just ran; clear it until Phase 3
  // re-evaluates the eviction backlog.
  // 新候选集合尚未形成，不能继承上轮加速判断。
  current_.deleteBoostActive = false;
  // 零表示本轮尚无加速批量可报告。
  current_.deleteBoostBatchSize = 0;
  // 清除上轮并发度，实际串行计划仍可执行一批。
  current_.deleteBoostConcurrency = 0;
  // 清除旧的放大限额，避免与当前基础配置混用。
  current_.deleteBoostEvictSizeLimit = 0;
  // 重置上轮批量倍率上限。
  current_.deleteBoostMaxBatchRatio = 0;
  // 先发布新阶段，清单和表统计暂时可能来自上一轮。
  reportStatus();

  // --- Phase 1: List all blobs from head target (across all tables). ---
  // 条目由本协程持有，直到副本索引销毁且所有删除批次返回。
  BlobEntries allBlobs;
  // 只累加基准清单中的逻辑字节，副本不会重复计入。
  uint64_t totalSize = 0;
  // 按有效表暂存数量、大小和热点，随后补齐合并访问统计。
  robin_hood::unordered_map<std::string, gc_worker::GcTableStats> tableAccum;

  // 用相对时钟单独测量列举，不包含残留清理。
  listStart_ = RelativeTime::now();
  // 这里判断分页流程是否正常结束，配置表中解码失败的对象可能已被客户端跳过。
  bool ok;
  {
    // 单独记录建立基准清单的操作结果。
    auto listGuard = gcListBlobsRecorder.record();
    // 先扫配置表，再扫未配置范围，逐页累计条目、逻辑字节和分表统计。
    ok = co_await listBlobsFromHead(chainId, allBlobs, totalSize, tableAccum);
    // 主动避让和页请求失败都会让列举计时器按失败收尾。
    if (ok) {
      listGuard.succ();
    }
  }
  // 即使提前中止也保留本轮已经花费的列举毫秒数。
  current_.lastListDurationMs = (RelativeTime::now() - listStart_).asMs().count();

  // 停机、归属变化、同步盘避让或列举失败都不能使用部分清单淘汰。
  if (!ok) {
    // 结束忙碌状态，保留此前可见的链总量和表统计。
    current_.state = gc_worker::GcChainState::IDLE;
    // 记录本次尝试结束时刻，不能据此推断发生过删除。
    current_.lastGcTime = UtcClock::now();
    // 发布空闲状态及列举期间可能记录的错误。
    reportStatus();
    // 本次正常返回仍计入扫描器的 processedChains，下次认领该链时从头列举。
    co_return;
  }

  // --- Phase 1b: Scan and clean up residual GcChunks on this chain. ---
  {
    // 为残留清理单独计时，此时还未检查淘汰开关。
    auto scanGcGuard = gcScanAndGcRecorder.record();
    // 即使仅扫描也尝试接续此前未完成的清理。
    co_await scanAndGcOnChain(chainId);
    // 接口正常返回即可结束计时，页内失败另行计数。
    scanGcGuard.succ();
  }

  // 以基准清单长度更新整链扫描对象数。
  current_.totalBlobs = allBlobs.size();
  // 记录淘汰前总字节，后续删除量通过独立字段表达。
  current_.totalSize = totalSize;

  // Keep the previous table statistics visible until replica metadata has been
  // merged. Phase 1 only stages counts, sizes and hotspot membership.
  // 先公布链总量，避免将尚未合并的表访问分布暴露给读者。
  reportStatus();

  // --- Phase 2: Merge access timestamps from other serving targets. ---
  // 进入合并阶段，基准清单不再新增对象。
  current_.state = gc_worker::GcChainState::MERGING;
  // 让状态查询能观察到等待副本列举的阶段。
  reportStatus();
  // 从发布之后开始计量合并耗时。
  mergeStart_ = RelativeTime::now();
  // 用合并结果决定是否允许基于部分副本信息继续。
  bool mergeSucceeded = true;
  {
    // 将副本列举失败与整个链任务的返回分开记录。
    auto mergeGuard = gcMergeAccessTimesRecorder.record();
    // 等待其他服务副本把访问时间和次数合入原条目。
    mergeSucceeded = co_await mergeAccessTimesFromOtherTargets(chainId, allBlobs);
    // 仅在合并流程报告成功时确认阶段成功。
    if (mergeSucceeded) {
      // 按配置主动避开的同步盘不会单独使合并失败。
      mergeGuard.succ();
    }
  }
  // 合并耗时包括页间让出执行权的时间。
  current_.lastMergeDurationMs = (RelativeTime::now() - mergeStart_).asMs().count();
  // 在判断是否终止前发布合并耗时。
  reportStatus();

  // 要求合并成功时放弃本轮淘汰，否则继续使用已取得的访问数据。
  if (config_.abort_on_merge_failure() && !mergeSucceeded) {
    XLOGF(WARN,
          "GcChainProcessor: chain {} aborting GC due to merge failure (abort_on_merge_failure enabled)",
          chainId);
    // 终止后不再进入规则评估阶段。
    current_.state = gc_worker::GcChainState::IDLE;
    // 用本次中止时刻更新最近结束时间。
    current_.lastGcTime = UtcClock::now();
    // 发布合并失败原因，此时表统计尚未按本轮数据重算。
    recordError("Merge phase failed: unable to retrieve access time from non-head targets");
    reportStatus();
    // 表年龄取自继承的摘要，链使用率已按本轮列举总量计算。
    reportOldestAccessTime(chainId);
    // 外层操作按正常收尾计，合并阶段的失败仍保留。
    processChainGuard.succ();
    // 返回扫描器，不提交任何本轮规则删除。
    co_return;
  }

  // --- Phase 3: Compute merged statistics, then evaluate eviction rules. ---
  // Scan-only rounds need the same replica-aware statistics as eviction rounds.
  // 非零检查时间加有效期仍不早于扫描起点时，取它与读时间的较晚者计算访问年龄。
  computeAccessStats(allBlobs, scanNow_, config_.secondary_ts_valid_duration(), tableAccum);
  // 将扫描统计写入本地摘要，未启用淘汰或没有候选时直接沿用这份结果。
  current_.tableStats = collectTableStats(tableAccum);
  // 禁用淘汰只跳过规则删除，前面的残留清理已运行。
  if (!config_.enable_evict()) {
    XLOGF(INFO,
          "GcChainProcessor: chain {} totalSize={}, limit={}, but eviction is disabled",
          chainId,
          totalSize,
          capacityLimit);
    // 仅扫描轮次直接回到空闲。
    current_.state = gc_worker::GcChainState::IDLE;
    // 记录扫描结束时间，不更新淘汰专用起点和耗时。
    current_.lastGcTime = UtcClock::now();
    // 发布本轮扫描统计，未重写的淘汰计数可能仍来自上轮。
    reportStatus();
    // 按本轮扫描到的对象上报访问年龄和使用率。
    reportOldestAccessTime(chainId);
    // 将正常的仅扫描轮次计为完成。
    processChainGuard.succ();
    // 不再分配规则预算或构造删除事务。
    co_return;
  }

  // 标记进入淘汰流程，此时尚未确定是否有候选。
  current_.state = gc_worker::GcChainState::EVICTING;
  // 保存开始评估规则的墙钟时间。
  current_.lastGcStartTime = UtcClock::now();
  // 用相对时钟测量筛选到删除收尾的持续时间。
  gcStart_ = RelativeTime::now();
  // 发布淘汰前表统计和当前阶段。
  reportStatus();

  // 暂存所有批次汇总，等待完成后再更新链级计数。
  EvictResult evict;
  {
    // 将规则评估和条件删除纳入同一次淘汰操作。
    auto evictGuard = gcEvictRecorder.record();
    // 传入链容量和扫描分布，等待所有已选批次回写删除结果。
    evict = co_await evictByRules(chainId, allBlobs, capacityLimit, tableAccum);
    // 正常汇总即可完成计时，逐项失败由跳过数体现。
    evictGuard.succ();
  }

  // 记录淘汰阶段总毫秒数，包含无候选时的筛选成本。
  current_.lastGcDurationMs = (RelativeTime::now() - gcStart_).asMs().count();

  // --- Populate final status fields and mark idle. ---
  // 删除任务收齐后才将本轮标记为空闲。
  current_.state = gc_worker::GcChainState::IDLE;
  // 覆盖成功数、成功字节和跳过数，不从扫描总字节中扣减。
  evict.applyTo(current_);
  // 以本轮收尾墙钟时间更新最近完成记录。
  current_.lastGcTime = UtcClock::now();
  // 一次发布最终表统计与淘汰计数，供扫描器按表汇总。
  reportStatus();
  // 用最终表行计算年龄，链使用率仍以扫描总量为准。
  reportOldestAccessTime(chainId);
  // 此处只结束整链计时，外层任务随后清除在途标记，待完成数从一减至零才发送通知。
  processChainGuard.succ();
}

// ---------------------------------------------------------------------------
// reportOldestAccessTime — push oldest retained access time per table
// ---------------------------------------------------------------------------

// 将当前可见的表访问边界和链扫描总量转换为持久指标。
void GcChainProcessor::reportOldestAccessTime(flat::ChainId chainId) {
  // 同次上报共用一个墙钟时刻，避免各表取样时间不同。
  auto now = UtcClock::now();
  // 用链号区分同名表分布在不同链上的年龄。
  auto chainStr = fmt::to_string(uint32_t(chainId));
  // 记住已有实际统计行的表，后面只补零缺失项。
  std::set<String> reportedTables;
  // 遍历本轮最终表行，合并中止时可能仍是上轮行。
  for (const auto &ts : current_.tableStats) {
    // 链和有效表名共同确定一条年龄指标。
    auto tagSet = monitor::TagSet{{monitor::TagKey::kInstance, chainStr}, {monitor::TagKey::kTag, ts.table}};
    // 无访问时间或时钟未超过该时间时记零，避免产生负年龄。
    auto ageSec = (ts.oldestAccessTime != UtcTime{} && now > ts.oldestAccessTime)
                      ? (now.toSeconds() - ts.oldestAccessTime.toSeconds())
                      : 0;
    // 用本次距最老访问的整秒数覆盖旧值。
    gcOldestBlobAge.set(ageSec, tagSet);
    // 已上报的表即使年龄为零也无需再次清理。
    reportedTables.insert(ts.table);
  }
  // 先覆盖配置表及虚拟表，包含本轮完全没有条目的表。
  auto knownTables = effectiveTablesForStatsAndRules(tables_, config_);
  // 旧摘要还可能包含已撤销的虚拟表名和本轮未再出现的未配置表名。
  knownTables.insert(knownTables.end(), previousTables_.begin(), previousTables_.end());
  // 逐个检查可能遗留旧指标的表名。
  for (const auto &table : knownTables) {
    // 本轮没有统计行时持久记录器不会自行回到零。
    if (reportedTables.count(table) == 0) {
      // 主动覆盖该链与该表的旧年龄。
      gcOldestBlobAge.set(0, monitor::TagSet{{monitor::TagKey::kInstance, chainStr}, {monitor::TagKey::kTag, table}});
    }
  }

  // Report per-chain usage ratio (totalSize / capacityLimit), scaled to
  // permille (0–1000) for 3 decimal places.  E.g. 857 means 85.7%.
  // 未分配正容量时采用零使用率。
  int64_t ratioPermille = 0;
  // 只有正分母才计算扫描占比。
  if (current_.capacityLimit > 0) {
    // 使用淘汰前总量并截为整数千分比，超容量时可超过一千。
    ratioPermille = static_cast<int64_t>(static_cast<double>(current_.totalSize) / current_.capacityLimit * 1000);
  }
  // 链级使用率无需附加表维度。
  gcChainUsageRatio.set(ratioPermille, monitor::TagSet{{monitor::TagKey::kInstance, chainStr}});
}

// ---------------------------------------------------------------------------
// clearMetrics — zero out per-chain metrics for non-head chains
// ---------------------------------------------------------------------------

// 扫描器发现回收归属迁出本机时调用此处清理旧指标。
void GcChainProcessor::clearMetrics(flat::ChainId chainId, const std::vector<String> &tables) {
  // 使用与正常上报相同的链号标签。
  auto chainStr = fmt::to_string(uint32_t(chainId));
  // 本机不再刷新该链，直接清零容量占比。
  gcChainUsageRatio.set(0, monitor::TagSet{{monitor::TagKey::kInstance, chainStr}});
  // 调用方合并了配置名、虚拟名及该链曾出现的表名。
  for (const auto &table : tables) {
    // 清除各表在该链上的最老访问年龄，不访问存储。
    gcOldestBlobAge.set(0, monitor::TagSet{{monitor::TagKey::kInstance, chainStr}, {monitor::TagKey::kTag, table}});
  }
}

// ---------------------------------------------------------------------------
// Phase 1: List all blobs from the head target (across all tables)
// ---------------------------------------------------------------------------

// 分页构建本链唯一的基准清单，同时保留物理归属和规则使用的有效表名。
CoTask<bool> GcChainProcessor::listBlobsFromHead(
    flat::ChainId chainId,
    BlobEntries &allBlobs,
    uint64_t &totalSize,
    robin_hood::unordered_map<std::string, gc_worker::GcTableStats> &tableAccum) {
  // 只有开启同步盘避让时才为首个服务目标做额外检查。
  if (config_.skip_list_on_syncing_disk()) {
    // 按路由中的链顺序取出当前可服务目标。
    auto servingTargets = locator_.getServingTargetIds(chainId);
    // 首个服务目标所在盘有链同步时整轮避让，空列表则继续走列举接口。
    if (!servingTargets.empty() && locator_.isTargetOnSyncingDisk(servingTargets[0])) {
      XLOGF(INFO,
            "GcChainProcessor: chain {} head target is on a disk with syncing chain, skipping listBlobs",
            chainId);
      // 返回不完整标志，让外层跳过残留清理和规则删除。
      co_return false;
    }
  }

  // 两类基准扫描共用本次读取的每页对象上限。
  uint32_t batchSize = config_.gc_list_batch_size();
  // 每个物理表内再按有效表分别选取这么多个根键。
  auto topk = config_.hotspot_topk();

  // Keep root and hotspot state for one physical table at a time. Unknown-table
  // pages are ordered by physical key, so a table can span pages but cannot recur
  // after the scan has moved to another table.
  // 在当前物理表内按有效表和根键聚合热点候选。
  struct RootInfo {
    // 记录同根对象个数，后续据此判断热点样本何时收齐。
    uint64_t blobCount = 0;
    // 按逻辑字节总和排名，数量多的根未必入选。
    uint64_t totalSize = 0;
    // 热点展示沿用本组首个对象携带的用户属性。
    std::string user;
  };
  // 缓存与当前物理表相关的映射条件，跨页复用。
  struct VirtualTableMapping {
    // 命中后用于统计和规则匹配的目标表名。
    std::string virtualTable;
    // 与用户属性比较，任一非空前缀命中即可。
    std::vector<String> userIdPrefixes;
    // 原始用户标识哈希桶的包含下界。
    uint32_t rawUserIdBucketBegin;
    // 桶区间的排除上界，不大于起点时不启用桶过滤。
    uint32_t rawUserIdBucketEnd;
    // 与原始类型属性逐字比较，空串表示不限。
    std::string userType;
  };
  // 当前处理的物理表名，跨未知表分页保留到下一次换表。
  std::string table;
  // 标记物理表是否缺少配置，决定映射和后续规则范围。
  bool isUndefinedTable = false;
  // 记录当前物理表在全链条目中的起始下标，限制热点回填范围。
  size_t physicalTableAllBlobsStart = 0;
  // 外层隔离映射目标，内层用完整根键统计该物理来源的占用。
  robin_hood::unordered_map<std::string, std::unordered_map<std::string, RootInfo>> rootCountsByMappedTable;
  // 即使不计算热点，也要按有效表保留本次扫描数量。
  robin_hood::unordered_map<std::string, size_t> mappedTableBlobCount;
  // 按配置顺序保存适用于该来源的映射，后命中的规则可覆盖前者。
  std::vector<VirtualTableMapping> virtualTableMappings;

  // 切换物理表时初始化局部统计，已完成表的条目和链级累计值继续保留。
  auto startPhysicalTable = [&](const std::string &physicalTable, bool undefined) {
    // 复制表名，避免依赖本页返回对象的生命周期。
    table = physicalTable;
    // 由列举接口类型决定是否属于未配置范围。
    isUndefinedTable = undefined;
    // 从下一个追加位置起才是新表的热点成员。
    physicalTableAllBlobsStart = allBlobs.size();
    // 释放上个来源的根键统计，防止同名根在选取热点前串表。
    rootCountsByMappedTable.clear();
    // 每个来源单独上报扫描数，不能重复累计上一表。
    mappedTableBlobCount.clear();
    // 避免上一张表的映射条件影响新来源。
    virtualTableMappings.clear();
    // Preserve unknown physical table names in statistics. Virtual mappings
    // continue to apply to the configured tables from which they are derived.
    // 未配置表直接沿用物理名，不参与虚拟表映射。
    if (!isUndefinedTable) {
      // 按配置次序筛选本物理表可用的映射。
      for (const auto &tableMapping : config_.virtual_table_mappings()) {
        // 一条映射可列出多个来源表。
        auto &source_tables = tableMapping.source_table_names();
        // 当前物理表必须在来源名单内才能使用其过滤条件。
        if (std::find(source_tables.begin(), source_tables.end(), table) != source_tables.end()) {
          // 复制目标名及三类条件，后续每个对象只遍历本表相关配置。
          virtualTableMappings.push_back(VirtualTableMapping{tableMapping.virtual_table_name(),
                                                             tableMapping.user_id_prefixes(),
                                                             tableMapping.raw_user_id_bucket_begin(),
                                                             tableMapping.raw_user_id_bucket_end(),
                                                             tableMapping.user_type()});
        }
      }
    }
  };

  // 从一条列举结果提取规则和条件删除所需字段，转移后不再复用该页中的键。
  auto collectBlob = [&](kvcache::KvBlobInfo &blobInfo) {
    // Resolve user and virtual table mapping first, so that all subsequent
    // statistics and hotspot computation use the effective (possibly virtual)
    // table name.
    // 缺少用户属性时保留空串，无法命中非空前缀。
    auto user = std::string{};
    // 未识别的规则用户类型保留为未知。
    auto userType = UserType::UNKNOWN;
    // 读取用于前缀匹配和热点展示的用户值。
    auto userIt = blobInfo.meta.userAttrs.find("user");
    // 仅在属性存在时读取内容，避免插入缺省属性。
    if (userIt != blobInfo.meta.userAttrs.end()) {
      // 用户名随后还可能成为根键的首个用户样本。
      user = userIt->second;
    }
    // 原始标识独立于展示用户名，缺省时不能通过桶过滤。
    auto rawUserId = std::string{};
    // 从原始标识属性取哈希输入。
    auto rawUserIdIt = blobInfo.meta.userAttrs.find("uid");
    // 缺失时保持空串，不回退到用户名。
    if (rawUserIdIt != blobInfo.meta.userAttrs.end()) {
      // 保留原始字节，按需计算桶号。
      rawUserId = rawUserIdIt->second;
    }
    // 以物理名作为没有映射命中时的有效表名。
    auto mappedTable = table;
    // 此类型用于淘汰规则，与下方虚拟映射的原始类型分开解析。
    auto userTypeIt = blobInfo.meta.userAttrs.find("usertype");
    // 属性缺失时继续沿用未知枚举。
    if (userTypeIt != blobInfo.meta.userAttrs.end()) {
      // 只识别精确的大写网页用户标记。
      if (userTypeIt->second == "WEB") {
        // 供表规则和复用优先级按网页用户筛选。
        userType = UserType::WEB;
      // 接口用户使用另一精确标记，其余字符串保持未知。
      } else if (userTypeIt->second == "API") {
        // 使接口用户可命中对应的容量规则。
        userType = UserType::API;
      }
    }
    // 原始类型为空时不满足指定类型的映射。
    auto rawUserType = std::string{};
    // 读取虚拟表规则专用的原始类型属性。
    auto rawUserTypeIt = blobInfo.meta.userAttrs.find("utype");
    // 只有提供该属性时才有可比较的原始值。
    if (rawUserTypeIt != blobInfo.meta.userAttrs.end()) {
      // 保留原始大小写，后续按配置精确匹配。
      rawUserType = rawUserTypeIt->second;
    }
    // 三种映射输入都为空时直接保留物理表名。
    if (!user.empty() || !rawUserId.empty() || !rawUserType.empty()) {
      // 不在首次命中后退出，后面的匹配可重新指定有效表。
      for (const auto &mapping : virtualTableMappings) {
        // 前缀列表非空即要求至少命中一个有效前缀。
        auto hasPrefixCondition = !mapping.userIdPrefixes.empty();
        // 仅严格递增的桶区间形成约束。
        auto hasBucketCondition = mapping.rawUserIdBucketBegin < mapping.rawUserIdBucketEnd;
        // 非空类型配置要求原始类型完全相同。
        auto hasUserTypeCondition = !mapping.userType.empty();
        // 没有任何筛选条件的映射不会充当全表默认映射。
        if (!hasPrefixCondition && !hasBucketCondition && !hasUserTypeCondition) {
          // 忽略这条空规则，继续检查后续映射。
          continue;
        }
        // 未配置前缀时放行，否则用展示用户名匹配。
        auto prefixMatched = !hasPrefixCondition || anyPrefixMatches(mapping.userIdPrefixes, user);
        // 启用桶条件时必须有原始标识，缺失值不参与散列。
        auto bucketMatched =
            !hasBucketCondition ||
            (!rawUserId.empty() &&
             // 按原始标识计算桶号，再检查本映射的半开区间。
             bucketRangeContains(mapping.rawUserIdBucketBegin, mapping.rawUserIdBucketEnd, rawUserIdBucket(rawUserId)));
        // 原始类型过滤不使用先前解析出的用户枚举。
        auto userTypeMatched = !hasUserTypeCondition || (mapping.userType == rawUserType);
        // 同一条映射中所有启用的条件都必须满足。
        if (prefixMatched && bucketMatched && userTypeMatched) {
          // 只替换统计和规则使用的名称，存储路径仍按原物理表定位。
          mappedTable = mapping.virtualTable;
        }
      }
    }

    // 将完整页元数据压缩为贯穿本轮的条目。
    BlobEntry entry;
    // 归入最终命中的有效表，供规则和统计共同使用。
    entry.table = mappedTable;
    // 保存原表名供副本查找和删除时重建物理键。
    entry.physicalTable = table;
    // 将未配置属性带到副本合并和规则筛选阶段。
    entry.isUndefinedTable = isUndefinedTable;
    // 转移逻辑键、根键和深度，页面释放后仍能定位对象。
    entry.blobKey = std::move(blobInfo.key);
    // 按元数据中的逻辑长度计算容量，不乘副本数。
    entry.size = blobInfo.meta.length;
    // 保留列举版本，防止条件删除覆盖扫描后改写的对象。
    entry.etag = std::move(blobInfo.meta.etag);
    // 由存储类型决定删除数据块还是建立纠删码清理记录。
    entry.storageType = blobInfo.meta.storageType;
    // 保留对象专属纠删码组，避免清理时误用隐式布局。
    entry.ecGroups = std::move(blobInfo.meta.ec_groups);
    // 沿用列举返回的链号，未配置表删除必须显式指定链。
    entry.chainId = blobInfo.chainId;
    // 以基准副本的双时间戳为合并初值。
    entry.accessTimestamp = blobInfo.meta.accessTimestamp;
    // 创建时间用于计算复用间隔和判断对象是否在两次扫描之间新增。
    entry.createTime = blobInfo.meta.createTime;
    // 以当前访问次数为初值，后续只取各副本最大值。
    entry.accessCount = blobInfo.meta.accessCount;
    // 元数据深度参与类型回退判断和复用规则。
    entry.depth = blobInfo.meta.depth;
    // 保存解析后的枚举，后续无需再次读取用户属性。
    entry.userType = userType;
    // 每个基准条目只为链扫描总量贡献一次长度。
    totalSize += entry.size;
    {
      // 优先采用对象显式提供的类型。
      auto it = blobInfo.meta.userAttrs.find("type");
      // 即使属性为空串，只要存在也不走大小推断。
      if (it != blobInfo.meta.userAttrs.end()) {
        // 只有小写块标记视作数据块，其余显式值均按状态对象处理。
        entry.blobType = it->second == "block" ? BlobType::BLOCK : BlobType::STATE;
      } else {
        // 缺少类型时仅把深度为零且长度严格超过阈值的对象判为状态对象。
        entry.blobType = (entry.depth == 0 && entry.size > 3_MB) ? BlobType::STATE : BlobType::BLOCK;
      }
    }

    // Stage counts and sizes by effective table. Access-dependent statistics
    // must wait until Phase 3 so they include metadata from all replicas.
    // 不同物理来源可汇入同一有效表的链级统计。
    auto &ts = tableAccum[mappedTable];
    // 首次建立统计行时补齐表名。
    if (ts.table.empty()) {
      // 保证拷贝出哈希表后统计行仍可独立标识所属表。
      ts.table = mappedTable;
    }
    // 累加该有效表淘汰前的逻辑字节。
    ts.totalSize += entry.size;
    // 统计该表基准对象总数。
    ts.blobCount++;
    // 按精确字节长度建立对象数量分布。
    ts.blobCountBySize[entry.size]++;
    // Track root-level stats for hotspot computation (keyed by mapped table).
    // 关闭热点时省去逐根聚合，也不会产生热点成员下标。
    if (topk > 0) {
      // 在本物理来源内按有效表和完整根键定位聚合项。
      auto &rc = rootCountsByMappedTable[mappedTable][entry.blobKey.root];
      // 只在首次遇到这个根时选取代表用户。
      if (rc.blobCount == 0) {
        // 即使首个用户为空也不会被后续对象覆盖。
        rc.user = user;
      }
      // 累计根下对象数，合并后据此判断该热点的访问样本是否收齐。
      rc.blobCount++;
      // 累计用于热点排名的逻辑字节。
      rc.totalSize += entry.size;
    }

    // 将条目移入跨页容器，后续索引和删除都引用这份数据。
    allBlobs.push_back(std::move(entry));
    // 独立累计本物理来源对各有效表贡献的扫描数。
    mappedTableBlobCount[mappedTable]++;
  };

  // 一个物理表全部页结束后再选热点，避免同一根被分页拆开排名。
  auto finishPhysicalTable = [&] {
    // 遍历本物理来源实际贡献过对象的有效表。
    for (const auto &[mt, count] : mappedTableBlobCount) {
      // 按映射名上报本表贡献量，多个来源可累加到同一标签。
      gcScannedBlobCount.addSample(count, monitor::TagSet{{monitor::TagKey::kTag, mt}});
    }

    // Compute per-mapped-table hotspot top-K, ranked by totalSize descending.
    // 每个映射目标在本物理来源内单独排名。
    for (const auto &[mappedTable, rootCounts] : rootCountsByMappedTable) {
      // 未启用或没有根样本时无需构造下标。
      if (topk == 0 || rootCounts.empty()) {
        // 跳过空组，不向链级热点数组追加占位项。
        continue;
      }

      // 用有界堆选出占用最大的根，结果指针只在当前根统计有效时使用。
      auto sorted = selectTopK(rootCounts, topk, [](const auto &a, const auto &b) {
        // 按累计字节降序排列，不以对象数量排序。
        return a.second.totalSize > b.second.totalSize;
      });
      // 根数不足配置上限时只处理实际入选数量。
      auto k = sorted.size();

      // Preserve each blob's hotspot index while the physical table is known.
      // Different physical tables may map the same root to one effective table;
      // their hotspot samples must remain separate when finalized in Phase 3.
      // 取出可能已追加过其他物理来源热点的有效表统计。
      auto &ts = tableAccum[mappedTable];
      // 临时将原始根键映射到最终热点数组下标。
      robin_hood::unordered_map<std::string, size_t> topkRoots;
      // 按排名预先计算即将追加的每项位置。
      for (size_t i = 0; i < k; i++) {
        // 加上已有热点数量，隔离不同来源的同名根。
        topkRoots[sorted[i]->first] = ts.hotspots.size() + i;
      }

      // 仅回看当前物理表刚刚追加的连续区间。
      for (size_t bi = physicalTableAllBlobsStart; bi < allBlobs.size(); bi++) {
        // 按引用回填，使合并之后仍能找到该对象所属热点。
        auto &entry = allBlobs[bi];
        // 同一物理表可能映射到多个目标，当前组只接收对应成员。
        if (entry.table != mappedTable) {
          // 留给其他映射组自行回填。
          continue;
        }
        // 以完整根键查找当前来源和有效表的入选名单。
        auto rit = topkRoots.find(entry.blobKey.root);
        // 未入选的对象保持无热点哨兵值。
        if (rit != topkRoots.end()) {
          // 保存数组下标，后续扩容不会使它像元素指针那样失效。
          entry.hotspotIndex = rit->second;
        }
      }

      // 按预分配下标的相同次序追加热点行。
      for (size_t i = 0; i < k; i++) {
        // 先建立静态统计，访问分布等副本合并后补齐。
        gc_worker::HotspotEntry e;
        // 保留原始根键，发布快照时才转换为可打印形式。
        e.root = sorted[i]->first;
        // 记录需要收集多少个访问样本。
        e.blobCount = sorted[i]->second.blobCount;
        // 写入选取热点时使用的总字节。
        e.totalSize = sorted[i]->second.totalSize;
        // 沿用根下首个对象的用户标记。
        e.user = sorted[i]->second.user;

        // 转移到链级表统计，切换物理表后仍然可用。
        ts.hotspots.push_back(std::move(e));
      }
    }
  };

  // 每次请求新页前复查是否仍应由本机继续扫描。
  auto canContinue = [&] {
    // 外层发出停止信号后不再请求下一页。
    if (ctx_.isStopping()) return false;
    // 按当前缓存路由核对回收归属，负责节点由已追平的目标选出，未必是链头。
    if (!locator_.isGcOwnerLocal(chainId)) {
      XLOGF(INFO, "GcChainProcessor: chain {} GC ownership moved away during listing, aborting", chainId);
      // 让列举调用方放弃部分清单，避免继续按旧归属淘汰。
      return false;
    }
    // 此次检查只允许继续取页，不锁定后续路由。
    return true;
  };

  // 逐张扫描此链关联的配置物理表，空列表直接进入补集扫描。
  for (const auto &configuredTable : tables_) {
    // 以已配置来源初始化映射和本表累计值。
    startPhysicalTable(configuredTable, false);
    // 每张表从自己的元数据范围末端开始。
    std::optional<kvcache::ListCursor> cursor;
    // 首次请求不带游标，后续是否继续由响应决定。
    do {
      // 停机或归属变化时中止整条链的基准列举。
      if (!canContinue()) co_return false;
      // 单独计量当前表的一页列举。
      auto listRpcGuard = gcListBlobsRpcRecorder.record();
      // 传入物理表和链号，未指定副本时存储客户端默认选择链头目标。
      auto page = co_await kvCacheClient_.listBlobs(table, chainId, cursor, batchSize);
      // 任何配置表的页请求失败都会使基准统计不完整。
      if (!page) {
        // 记录表、链和客户端错误，方便区分失败范围。
        recordError(fmt::format("listBlobs({}, {}) failed: {}", table, chainId, page.error()));
        // 不提交这份不完整清单给后续淘汰阶段。
        co_return false;
      }
      // 配置表允许跳过损坏项，整页都无法解码时即使后面还有块也可能没有续页游标。
      listRpcGuard.succ();
      // 在本页销毁前转移每个对象的必要元数据。
      for (auto &blob : page->blobs) collectBlob(blob);
      // 下一页按客户端返回的键边界继续向下扫描。
      cursor = std::move(page->nextCursor);
      // 仅在仍有下一页时异步让出一毫秒。
      if (cursor) co_await folly::coro::sleep(std::chrono::milliseconds(1));
    } while (cursor);
    // 完整遍历该表后统一回填热点下标。
    finishPhysicalTable();
  }

  // 未配置范围使用独立游标，不能复用任一配置表的键边界。
  std::optional<kvcache::ListCursor> cursor;
  // 区分尚未见到未知表和已有跨页累计值两种情况。
  bool haveUnknownTable = false;
  // 即使配置表列表为空也要尝试扫描补集。
  do {
    // 未配置表的每页同样检查停机和本机归属。
    if (!canContinue()) co_return false;
    // 将补集分页也计入列举调用耗时。
    auto listRpcGuard = gcListBlobsRpcRecorder.record();
    // 由客户端跳过已配置表的键区间，返回带物理表名的对象。
    auto page = co_await kvCacheClient_.listUnknownTableBlobs(chainId, cursor, batchSize);
    // 未配置表中任一元数据解码失败都会使整页报错，已收集的条目也不能用于淘汰。
    if (!page) {
      // 此请求跨表，错误用链号和补集接口标识。
      recordError(fmt::format("listUnknownTableBlobs({}) failed: {}", chainId, page.error()));
      // 终止本轮，保留错误供状态查询。
      co_return false;
    }
    // 确认页请求成功，即使它没有返回对象也可能有后续范围。
    listRpcGuard.succ();
    // 依据物理键顺序逐项识别表边界。
    for (auto &entry : page->blobs) {
      // 首个对象或表名变化时才切换，跨页同表继续累计。
      if (!haveUnknownTable || entry.tableName != table) {
        // 已有活动表时先结算旧表，再清空其临时根统计。
        if (haveUnknownTable) finishPhysicalTable();
        // 将新物理来源标为未配置，跳过虚拟映射。
        startPhysicalTable(entry.tableName, true);
        // 后续遇到边界时已有一张表需要收尾。
        haveUnknownTable = true;
      }
      // 复用条目提取逻辑，保留客户端解析出的物理表名。
      collectBlob(entry.blob);
    }
    // An empty complement range can still lead to another unknown table.
    // 补集空页也可能带游标，不能按对象数判断结束。
    cursor = std::move(page->nextCursor);
    // 仍有范围待扫时暂停一毫秒再复查归属。
    if (cursor) co_await folly::coro::sleep(std::chrono::milliseconds(1));
  } while (cursor);
  // 最后一张表没有下一次换表事件，需要在循环外结算。
  if (haveUnknownTable) finishPhysicalTable();

  // 两类范围均正常结束，外层才可使用本轮累计值。
  co_return true;
}

// ---------------------------------------------------------------------------
// Phase 3: Single-pass rule-based eviction
//
// Sort blobs by evictAge ascending (youngest first).  Walk through once:
// for each blob, check whether ALL matching rules permit its retention:
// STATE idle-time limits and remaining capacity must both be satisfied.
// If yes → retain (deduct from every covering rule's budget).
// If no → mark for deletion.
//
// This single pass simultaneously builds per-table stats (tableStats) and
// the deletion list.
// ---------------------------------------------------------------------------

// 先分配保留预算，再按批删除未获保留的对象，最后按实际结果重算表占用。
CoTask<EvictResult> GcChainProcessor::evictByRules(
    flat::ChainId chainId,
    BlobEntries &allBlobs,
    uint64_t capacityLimit,
    const robin_hood::unordered_map<std::string, gc_worker::GcTableStats> &tableAccum) {
  // Resolve effective rules.
  // The implicit watermark retains its configured/virtual-table scope.
  // Undefined tables are governed only by explicit gc_rules entries.
  // 复制显式规则，插入本轮水位规则时不修改共享配置。
  auto configuredRules = config_.gc_rules();
  {
    // 单独构造所有配置表共享的隐式容量规则。
    GcRuleConfig watermarkRule;
    // 将物理表名与虚拟表名并入同一个水位范围。
    watermarkRule.set_tables(effectiveTablesForStatsAndRules(tables_, config_));
    // 用水位比例确定可保留的链容量份额。
    watermarkRule.set_capacity_ratio(config_.gc_watermark_ratio());
    // 固定放在首位，后续未配置表可按下标跳过它。
    configuredRules.insert(configuredRules.begin(), std::move(watermarkRule));
  }

  // Build rule objects (TableRule + RootRule).
  // 每条规则独立持有剩余预算，按对象排序顺序逐步扣减。
  std::vector<std::unique_ptr<IGcRule>> rules;

  // 水位规则与显式表规则采用相同的预算计算方式。
  for (const auto &rule : configuredRules) {
    // 用分配给本链的容量乘规则比例，截取整字节。
    auto budget = static_cast<uint64_t>(capacityLimit * rule.capacity_ratio());
    // 每项生成独立规则，重叠范围内的对象需要同时满足多项约束。
    rules.push_back(
        // 表名转为集合，匹配时以对象的有效表名查找。
        std::make_unique<TableRule>(robin_hood::unordered_set<std::string>(rule.tables().begin(), rule.tables().end()),
                                    // 以刚计算的字节数初始化可保留余额。
                                    budget,
                                    // 用户类型过滤限制哪些对象消耗该额度。
                                    rule.user_type(),
                                    // 正的空闲时限只对状态对象增加过期判断。
                                    rule.state_max_idle_time(),
                                    // 用固定扫描起点计算过期分界。
                                    scanNow_,
                                    // 次时间戳仅在有效期内参与空闲判断。
                                    config_.secondary_ts_valid_duration(),
                                    // 可显式匹配所有未配置物理表，也可按有效表名匹配。
                                    rule.match_undefined_tables()));
  }
  // 记住追加根规则前的边界，供未配置表截取显式规则段。
  const auto tableRuleCount = rules.size();

  // 未配置优先级表时保留条目默认的最高优先级。
  std::unique_ptr<PriorityCalculator> priority_calculator;
  // 本轮用同一组复用规则给所有对象评分。
  auto configuredPriorityCalcRules = config_.priority_calc_rules();
  // 目标表集合为空时省去逐项优先级计算。
  if (!configuredPriorityCalcRules.tables().empty()) {
    // 提取受复用规则影响的有效表名单。
    auto &tables = configuredPriorityCalcRules.tables();
    // 构造一次计算器，后续按对象的访问特征和原始年龄匹配。
    priority_calculator =
        // 用集合排除未启用优先级规则的表。
        std::make_unique<PriorityCalculator>(robin_hood::unordered_set<std::string>(tables.begin(), tables.end()),
                                             // 复用条件同时考虑用户、对象类型、年龄、深度和访问次数。
                                             configuredPriorityCalcRules.reuse_rules());
  }

  // Aggregate configured-table root sizes from selected hotspot members.
  // This is an approximation (only top-k per table are included) but
  // sufficient for oversized-root eviction.
  // 以完整根键跨表合计入选热点的字节，用于发现过大根。
  std::unordered_map<std::string, uint64_t> chainRootSizes;
  // 逐项读取列举阶段回填的热点成员资格。
  for (const auto &entry : allBlobs) {
    // 排除未配置物理表和未入选所在组热点的条目。
    if (!entry.isUndefinedTable && entry.hotspotIndex != BlobEntry::kNoHotspot) {
      // 只对入选成员求和，所得大小可能小于该根实际总量。
      chainRootSizes[entry.blobKey.root] += entry.size;
    }
  }

  // 同一个字节阈值同时用于触发和限制单根保留量。
  auto evictThreshold = config_.hotspot_evict_threshold();
  // 单独计数附加根规则，便于区分表规则数量。
  size_t rootRuleCount = 0;
  // 阈值为零时禁用过大根限制。
  if (evictThreshold > 0) {
    // 对每个入选根键独立比较累计字节。
    for (const auto &[root, size] : chainRootSizes) {
      // 恰好达到阈值不新增约束。
      if (size > evictThreshold) {
        // 一旦建规则，所有同根的已配置表条目都会受限，即便自身未入选热点。
        rules.push_back(std::make_unique<RootRule>(root, evictThreshold));
        // 记录实际新增的根预算数。
        rootRuleCount += 1;
      }
    }
  }
  // 只有存在额外根约束时才报告其数量和额度。
  if (rootRuleCount > 0) {
    XLOGF(INFO,
          "GcChainProcessor: chain {} has {} oversized-root rules (budget={} bytes each)",
          chainId,
          rootRuleCount,
          evictThreshold);
  }

  // Compute evictAge (seconds) from the final merged accessTimestamp.
  // Large blobs (>= large_blob_threshold) get a negative age boost so they
  // appear younger and are less likely to be evicted.
  // 固定本轮大对象的字节分界，零表示不启用年龄调整。
  auto largeBlobThreshold = config_.large_blob_threshold();
  // 将年龄优惠换算为与排序字段一致的整秒数。
  auto largeBlobBoostSec = config_.large_blob_age_boost().asSec().count();
  // 所有对象以同一扫描秒为年龄起点。
  auto scanNowSec = scanNow_.toSeconds();
  // 在排序前为每个对象算好比较字段。
  for (auto &entry : allBlobs) {
    // 排序与空闲检查都使用有效访问时间，只有排序会再调整大对象年龄。
    auto accessTime = latestAccessTime(entry.accessTimestamp, scanNow_, config_.secondary_ts_valid_duration());
    // 将有效访问时间统一为纪元秒。
    auto accessSec = accessTime.toSeconds();
    // 先计算未加优惠的有符号年龄，供复用规则判断。
    entry.evictAge = scanNowSec - accessSec;
    // 仅在有优先级计算器时覆盖默认优先级。
    if (priority_calculator) {
      // 命中复用条件后以访问次数替代默认最大值，低次数对象靠后竞争保留预算。
      entry.priority = priority_calculator->calculate(entry);
    }
    // 阈值启用且对象达到指定大小时才享受年龄优惠。
    if (largeBlobThreshold > 0 && entry.size >= largeBlobThreshold) {
      // 减小排序年龄可让对象提前竞争预算，不改变实际访问时间和空闲判定。
      entry.evictAge -= largeBlobBoostSec;
    }
  }

  // Retain higher-priority, younger blobs first.
  // 按优先级降序、调整后年龄升序、键深度升序原地排列，此时副本索引已销毁。
  std::sort(allBlobs.begin(), allBlobs.end());

  // 独立记录候选是否存在，以免零长度候选被字节总和掩盖。
  bool haveDeleteCandidates = false;
  // 累计所有候选的逻辑字节，后面据此判断是否加速。
  uint64_t deleteCandidateSize = 0;
  // 暂存本链新增事件和淘汰决策，按需交给扫描器。
  std::vector<BlobChangeLog> blobChangeLog;

  // Single-pass: walk youngest-to-oldest, retain or mark for deletion.
  // 按保留顺序只走一遍，前面接受的对象会减少后续可用容量。
  for (auto &entry : allBlobs) {
    // 停机后不再为余下对象做保留决策。
    if (ctx_.isStopping()) {
      // 未检查的对象保持默认非候选状态。
      break;
    }

    // Undefined tables are scan-only unless an explicit gc_rules entry selects
    // them. The implicit watermark and oversized-root policies retain their
    // configured-table scope.
    // 未配置表只检查首条水位之后、根规则之前的显式表规则。
    auto applicableRules = entry.isUndefinedTable ? std::span(rules).subspan(1, tableRuleCount - 1) : std::span(rules);
    // 默认允许保留，没有匹配规则的对象也走保留路径。
    bool canRetain = true;
    // 先只读检查全部约束，避免扣减一条规则的预算后才发现另一条拒绝保留。
    for (const auto &rule : applicableRules) {
      // 表规则可因余额不足或 STATE 空闲超期而否决，根规则只检查同根对象的共享余额。
      if (!rule->canRetain(entry)) {
        // 任何一条适用规则拒绝就将本对象列为待删。
        canRetain = false;
        // 已有否决即可结束检查，不修改任何余额。
        break;
      }
    }

    // 新增日志按工作节点的两次扫描起点划分，包含前一次起点，排除本次起点。
    if (ctx_.blobChangeLog && entry.createTime >= ctx_.lastWorkerGcTime &&
        entry.createTime < ctx_.currentWorkerGcTime) {
      // newly added blob
      // 新增事件独立于保留结果，同一对象还可能产生淘汰事件。
      blobChangeLog.push_back(BlobChangeLog{
          // 记录逻辑键以标识这次新增的对象。
          .blobKey = entry.blobKey.key,
          // 按决策使用的有效表名归类。
          .table = entry.table,
          // 新增事件使用元数据中的实际创建时间。
          .eventTime = entry.createTime,
          // 记录新增对象的逻辑字节。
          .size = entry.size,
          // 保留本轮排序优先级以便分析筛选结果。
          .priority = entry.priority,
          // 记录合并后的访问次数而非单副本读数。
          .accessCount = entry.accessCount,
          // 区分状态对象和数据块。
          .blobType = entry.blobType,
          // 标明这是创建事件，不能作为删除量统计。
          .isEviction = false,
      });
    }

    // 只有启用日志、规则拒绝且此时仍允许淘汰才记录淘汰决策。
    if (ctx_.blobChangeLog && !canRetain && config_.enable_evict()) {
      // evicted blob
      // 此时尚未发出删除，后续限额或条件冲突都可能让该对象留存。
      blobChangeLog.push_back(BlobChangeLog{
          // 复制逻辑键，日志可在本轮条目销毁后继续使用。
          .blobKey = entry.blobKey.key,
          // 沿用参与规则匹配的表名。
          .table = entry.table,
          // 淘汰决策统一使用扫描起点，不表示删除事务完成时刻。
          .eventTime = scanNow_,
          // 记录候选长度，不计入已确认删除的字节。
          .size = entry.size,
          // 保存导致本次排列顺序的优先级。
          .priority = entry.priority,
          // 保留决策所见的跨副本最大访问次数。
          .accessCount = entry.accessCount,
          // 保存用于空闲和复用判断的对象类型。
          .blobType = entry.blobType,
          // 标为淘汰事件，与成功后另发的删除跟踪事件区分。
          .isEviction = true,
      });
    }

    // 所有约束都放行后才开始扣减保留预算。
    if (canRetain) {
      // 再走一遍同一规则范围，不能只扣其中一项。
      for (const auto &rule : applicableRules) {
        // 由规则自身过滤作用域，匹配项各扣一次对象长度。
        rule->applyRetain(entry);
      }
    } else {
      // 就地标记候选，调度阶段再取指针，避免另建全链指针列表。
      entry.deleteCandidate = true;
      // 即便对象长度为零也需要执行删除流程。
      haveDeleteCandidates = true;
      // 按对象累计一次候选字节，多条规则否决不会重复计算。
      deleteCandidateSize += entry.size;
    }
  }

  // Log rules that had evictions.
  // 查看每条规则保留对象后还剩多少预算。
  for (const auto &rule : rules) {
    // 余额减少只能说明已保留对象占用了预算，不能证明实际发生过删除。
    if (rule->remaining() < rule->budget()) {
      XLOGF(INFO,
            "GcChainProcessor: chain {} rule [{}] evicting: budget={}, used={}",
            chainId,
            rule->label(),
            rule->budget(),
            rule->budget() - rule->remaining());
    }
  }

  // 仅在扫描器提供本链日志容器时移交事件。
  if (ctx_.blobChangeLog) {
    // 将整份决策日志移给扫描器，删除结果不会回写这些记录。
    *ctx_.blobChangeLog = std::move(blobChangeLog);
  }

  // 没有候选时无需建立批次或重算表统计。
  if (!haveDeleteCandidates) {
    // 返回全零淘汰计数，沿用此前生成的扫描表快照。
    co_return EvictResult{};
  }

  // Off-peak rule: inside gc_delete_batch_window (host local time) each remove batch
  // carries multiplier times more blobs.  It scales the base batch size, so boost
  // mode scales the enlarged value as well.
  // 以即将组织删除时的本机时间重新判窗，可能与残留清理阶段不同。
  auto batchWindowPlan = DeleteBatchWindowPlan::make(UtcClock::now(), config_.gc_delete_batch_window());
  // 先按时间窗调整基础批量，再交给积压计划继续放大。
  auto baseDeleteBatchSize = batchWindowPlan.effectiveBatchSize(static_cast<uint32_t>(config_.gc_delete_batch_size()));
  // 窗口生效时记录调整后的基础值，尚未叠加积压倍率。
  if (batchWindowPlan.active) {
    XLOGF(INFO,
          "GcChainProcessor: chain {} delete batch window active: window=[{}, {}), multiplier={}, batch_size={}",
          chainId,
          config_.gc_delete_batch_window().start_time(),
          config_.gc_delete_batch_window().end_time(),
          batchWindowPlan.multiplier,
          baseDeleteBatchSize);
  }

  // A chain that must delete more than its per-round eviction budget is a
  // backlog signal: boost deletion throughput so it reaches the budget sooner.
  // 以候选总字节和原始单轮限额确定并发度、批量及预算倍率。
  auto boostPlan = DeleteBoostPlan::make(baseDeleteBatchSize,
                                         deleteCandidateSize,
                                         config_.gc_evict_size_limit_per_chain(),
                                         config_.gc_delete_boost());
  // 计划仅写入本地草稿，随淘汰结束时的快照发布。
  current_.deleteBoostActive = boostPlan.active;
  // 未加速时摘要填零，即使时间窗已扩大普通批量。
  current_.deleteBoostBatchSize = boostPlan.active ? static_cast<uint32_t>(boostPlan.batchSize) : 0;
  // 记录加速时每波批次数，普通串行模式用零表示未启用。
  current_.deleteBoostConcurrency = boostPlan.active ? static_cast<uint32_t>(boostPlan.concurrency) : 0;
  // 再读取当前基础字节限额，用于本次状态记录。
  auto baseEvictSizeLimit = config_.gc_evict_size_limit_per_chain();
  // 将本轮固定倍率作用于该次读取的限额。
  auto boostedEvictSizeLimit = boostPlan.effectiveEvictSizeLimit(baseEvictSizeLimit);
  // 快照保存计划形成时的放大值，波间配置仍可变化。
  current_.deleteBoostEvictSizeLimit = boostPlan.active ? boostedEvictSizeLimit : 0;
  // 保存配置的倍率上限，实际放大比例还受积压量限制。
  current_.deleteBoostMaxBatchRatio = boostPlan.active ? boostPlan.maxBatchRatio : 0;
  // 只为真正启用积压加速的链记录触发事件。
  if (boostPlan.active) {
    // 按链累计一次触发，不随删除波数重复计数。
    gcDeleteBoostTriggered.addSample(1,
                                     monitor::TagSet{{monitor::TagKey::kInstance, fmt::to_string(uint32_t(chainId))}});
    // 根据重新读取的基础限额计算日志中的积压比。
    auto batchRatio = static_cast<double>(deleteCandidateSize) / static_cast<double>(baseEvictSizeLimit);
    XLOGF(INFO,
          "GcChainProcessor: chain {} boost mode active: delete_candidates={} bytes > evict_size_limit={}, "
          "batch_ratio={:.2f} (cap {:.2f}), batch_size={}, concurrency={}, effective_evict_size_limit={}",
          chainId,
          deleteCandidateSize,
          baseEvictSizeLimit,
          std::min(batchRatio, boostPlan.maxBatchRatio),
          boostPlan.maxBatchRatio,
          boostPlan.batchSize,
          boostPlan.concurrency,
          boostedEvictSizeLimit);
  }

  // 只汇总已返回的批次，尚未执行的候选不计成功或跳过。
  EvictResult result;
  // 暂存尚未凑满一批的条目指针，条目仍属于外层清单。
  std::vector<BlobEntry *> pendingBatch;
  // 保存本波待共同执行的协程任务，加入数组本身不等待删除。
  std::vector<CoTask<EvictResult>> inflight;
  // 单独计算尚未加入本波的当前批次字节。
  uint64_t pendingBytes = 0;
  // 对已组入本波的批次先按候选长度预估最大删除量。
  uint64_t inFlightBytes = 0;
  // 本轮按固定对象数切批，不按累计字节切批。
  size_t batchSize = boostPlan.batchSize;
  // 每波最多组织计划指定的批次数，默认一批。
  const size_t concurrency = boostPlan.concurrency;
  // 标记不再接收新候选，已组织的任务仍需收尾。
  bool stopDispatching = false;
  // True when dispatching stopped because the eviction budget is exhausted: the
  // full pending batch is then intentionally left for the next round.
  // 单独区分预算中止，防止尾批逻辑重新提交被限额挡下的批次。
  bool budgetHalted = false;

  // 每波全部返回后由外层串行累加，批次之间无需共享结果锁。
  auto mergeWave = [&](EvictResult wave) {
    // 累加客户端确认删除的对象数。
    result.evictedBlobs += wave.evictedBlobs;
    // 用实际成功字节替代本波候选预估，供下一波判断。
    result.evictedSize += wave.evictedSize;
    // 汇总已请求但返回错误的对象，不含未派发项。
    result.skippedBlobs += wave.skippedBlobs;
  };

  // 仍按保留顺序收集候选，限额中止时排在后面的低优先级候选可能尚未派发。
  for (auto &entry : allBlobs) {
    // 停止收集后转入尾批和剩余波次的收尾。
    if (stopDispatching) break;
    // 每接收一个条目前检查工作节点是否要求停机。
    if (ctx_.isStopping()) {
      // 停机只阻止继续收集，不撤销已有任务。
      stopDispatching = true;
      // 退出遍历后仍会处理已收集的部分批次。
      break;
    }
    // 热更新关闭淘汰时不再接收后续候选。
    if (!config_.enable_evict()) {
      // 保留已收集的条目，沿用非预算中止的收尾方式。
      stopDispatching = true;
      // 直接进入循环外的批次收尾。
      break;
    }
    // 保留项和未评估项都不进入删除请求。
    if (!entry.deleteCandidate) continue;

    // 每个候选只进入一批，并发批次回写不同条目。
    pendingBatch.push_back(&entry);
    // 先累计逻辑字节，凑满一批再检查派发限额。
    pendingBytes += entry.size;
    // 未满批时继续收集，最后不足一批的部分另行处理。
    if (pendingBatch.size() < batchSize) continue;

    // Keep the per-round eviction budget meaningful: do not start another batch
    // when this wave's candidates already exceed the remaining budget.  The
    // first batch of a wave is always allowed so a chain can make progress even
    // when one batch exceeds the whole budget.  Candidate bytes are an upper
    // bound on actually evicted bytes, so this errs on the safe side.
    // 每次满批时重读基础限额，沿用本轮加速倍率。
    auto evictSizeLimit = boostPlan.effectiveEvictSizeLimit(config_.gc_evict_size_limit_per_chain());
    // 每波首批可越限，追加满批时若历波成功字节加上本波全部候选字节超限就停止派发。
    if (evictSizeLimit > 0 && !inflight.empty() && result.evictedSize + inFlightBytes + pendingBytes > evictSizeLimit) {
      XLOGF(INFO,
            "GcChainProcessor: chain {} pausing delete dispatch: evicted={} + in_flight={} + pending={} > limit={}",
            chainId,
            result.evictedSize,
            inFlightBytes,
            pendingBytes,
            evictSizeLimit);
      // 标记该满批因预算被拒，禁止收尾时重新加入。
      budgetHalted = true;
      // 后续候选也留待下轮重新扫描判断。
      stopDispatching = true;
      // 退出收集，已加入本波的任务仍会执行。
      break;
    }

    // 将指针数组移入批次协程，等整波收集后共同执行。
    inflight.push_back(flushEvictBatch(chainId, std::move(pendingBatch)));
    // 清空移出后的容器以开始收集下一批。
    pendingBatch.clear();
    // 将该批预估字节并入整波，下一批检查时一并考虑。
    inFlightBytes += pendingBytes;
    // 新批次从零字节开始估算。
    pendingBytes = 0;

    // 并发槽尚未占满时继续组织同一波。
    if (inflight.size() < concurrency) continue;

    // Complete wave: await every in-flight batch, then adapt to the outcome.
    // 等待整波所有任务完成，再合入各批实际结果。
    mergeWave(co_await mergeEvictWaves(std::move(inflight)));
    // 清空已移交的任务容器供下一波复用。
    inflight.clear();
    // 已由实际成功量记账，不能再保留本波预估。
    inFlightBytes = 0;

    // Read the limit again so hot-updated config takes effect between waves.
    // 波间重新读取可热更新限额，决定能否继续派发。
    auto limit = boostPlan.effectiveEvictSizeLimit(config_.gc_evict_size_limit_per_chain());
    // 限额非零且累计成功字节已达限时结束本轮调度。
    if (limit > 0 && result.evictedSize >= limit) {
      XLOGF(INFO,
            "GcChainProcessor: chain {} reached evict size limit ({} >= {}), yielding",
            chainId,
            result.evictedSize,
            limit);
      // 记录按实际成功量触发的预算中止。
      budgetHalted = true;
      // 不再组织下一波任务。
      stopDispatching = true;
      // 尚未派发的候选保持未删除状态。
      break;
    }
  }

  // A pending partial batch is still dispatched on shutdown or when eviction is
  // disabled mid-round, but not when it was left behind for the next round
  // because the eviction budget is exhausted.
  // 正常结束、停机或关闭淘汰都可提交尾批，只有预算中止会抑制它。
  if (!pendingBatch.empty() && !budgetHalted) {
    // 将不足一批的条目并入最后一波，此处不再做满批预算预检。
    inflight.push_back(flushEvictBatch(chainId, std::move(pendingBatch)));
    // 尾批所有权已转入协程，外层不再引用该数组内容。
    pendingBatch.clear();
  }
  // 并发槽未满或因预算中止时可能仍有待执行任务。
  if (!inflight.empty()) {
    // 等待剩余批次写完成功标记后才能遍历条目计算留存。
    mergeWave(co_await mergeEvictWaves(std::move(inflight)));
    // 所有批次已完成，不再持有待执行任务。
    inflight.clear();
  }

  // Only successful deletes change retained statistics. Failed CAS operations,
  // per-chain size limits and shutdown can all leave deletion candidates alive.
  // Keep a row for every scanned table, including tables emptied in this round;
  // hotspot and reuse distributions continue to describe the pre-eviction scan.
  // 以全新计数重建留存表，避免直接把候选字节当作腾出的容量。
  robin_hood::unordered_map<std::string, gc_worker::GcTableStats> retainedAccum;
  // 先为所有扫描到的表建行，即使该表对象全部删除也保留零值行。
  for (const auto &[table, scanned] : tableAccum) {
    // 按有效表名创建独立的留存累计项。
    auto &stats = retainedAccum[table];
    // 空表也需要表名供扫描器汇总。
    stats.table = table;
    // 热点成员和分布保留淘汰前口径，不重新排名。
    stats.hotspots = scanned.hotspots;
    // 沿用扫描时有访问记录的对象复用间隔分布。
    stats.reuseAgeDistribution = scanned.reuseAgeDistribution;
    // 状态对象的主访问时间复用分布也沿用扫描结果。
    stats.stateReuseAgeDistribution = scanned.stateReuseAgeDistribution;
    // 访问次数分布仍涵盖已删除对象。
    stats.accessCountDistribution = scanned.accessCountDistribution;
    // 零访问比例与原扫描样本保持一致。
    stats.zeroAccessCountRatio = scanned.zeroAccessCountRatio;
    // 样本数与复制的分布对应，可能超过剩余对象数。
    stats.accessCountSamples = scanned.accessCountSamples;
  }
  // 重走清单，以逐项返回结果确定当前统计中哪些对象仍应计入。
  for (const auto &entry : allBlobs) {
    // 只排除确认成功的条目，条件失败和未派发候选继续占用统计容量。
    if (entry.removed) continue;
    // 每个基准条目都应在初始化时拥有对应表行。
    auto &stats = retainedAccum.at(entry.table);
    // 累加未确认删除对象的逻辑字节。
    stats.totalSize += entry.size;
    // 重算留存对象数量。
    stats.blobCount++;
    // 按长度重建留存分布，避免保留已删对象的桶计数。
    stats.blobCountBySize[entry.size]++;
    // 用合并时间戳和扫描起点重新计算访问边界，不使用排序年龄优惠。
    auto accessTime = latestAccessTime(entry.accessTimestamp, scanNow_, config_.secondary_ts_valid_duration());
    // 第一个留存样本用于初始化最老访问时间。
    if (stats.blobCount == 1) {
      // 直接赋值，避免默认纪元值始终成为最小值。
      stats.oldestAccessTime = accessTime;
    } else {
      // 后续只保留更早的有效访问时刻。
      stats.oldestAccessTime = std::min(stats.oldestAccessTime, accessTime);
    }
    // 同步更新该表留存对象的最新访问时刻。
    stats.newestAccessTime = std::max(stats.newestAccessTime, accessTime);
  }
  // 将留存计数和扫描分布组合为最终表快照，链总量仍为扫描值。
  current_.tableStats = collectTableStats(retainedAccum);

  // 仅当有实际成功或失败结果时打印删除汇总。
  if (result.evictedBlobs > 0 || result.skippedBlobs > 0) {
    XLOGF(INFO,
          "GcChainProcessor: chain {} eviction done: evicted={}, evicted_size={}, skipped={}",
          chainId,
          result.evictedBlobs,
          result.evictedSize,
          result.skippedBlobs);
  }

  // 将所有已执行批次的结果交给外层更新单链摘要。
  co_return result;
}

// ---------------------------------------------------------------------------
// flushEvictBatch — sends conditional removes grouped by table
// ---------------------------------------------------------------------------

// 按物理表执行本批条件删除，协程持有指针数组，外层持有实际条目。
CoTask<EvictResult> GcChainProcessor::flushEvictBatch(flat::ChainId chainId, std::vector<BlobEntry *> entries) {
  // 每批独立计数，全部物理表处理完才交给波次汇总。
  EvictResult result;
  // Group entries by physical table for the remove RPC. Metrics below are
  // still reported by the effective mapped table stored in BlobEntry::table.
  // 删除接口每次只接收一个物理表名，先将混合批次拆组。
  robin_hood::unordered_map<std::string, std::vector<BlobEntry *>> byTable;
  // 遍历本批借用的条目，不移动原始对象。
  for (auto *e : entries) {
    // 保留组内插入顺序，稍后按结果下标回写同一条目。
    byTable[e->physicalTable].push_back(e);
  }

  // 同一批内逐个等待物理表，跨批并发由外层控制。
  for (auto &[physicalTable, tableEntries] : byTable) {
    // Build KvBlobInfo vector for conditional remove.
    // Set accessTimestamp to the scan start time so removeConditionalImpl passes
    // it as maxAccessTimestamp.  If the blob was accessed (read or check) after the
    // scan started, the storage engine rejects the delete (accessTimestamp > max),
    // and the blob will be reconsidered in the next GC cycle.
    // 为本物理表构造独立请求数组，覆盖异步调用的整个借用期。
    std::vector<kvcache::KvBlobInfo> targets;
    // 请求与条目一一对应，客户端即使在事务启动前拒绝整组也按原长度返回错误。
    targets.reserve(tableEntries.size());
    // 按分组顺序构造请求以保持逐项对应关系。
    for (auto *e : tableEntries) {
      // Rebuild a minimal KvCacheBlobMeta with only the fields consumed by
      // removeConditionalImpl: etag, storageType, ec_groups, and accessTimestamp.
      // ec_groups must be carried so the remove GcChunk records the correct
      // per-blob removingGroups; an empty ec_groups would make removeEC treat the
      // blob as implicit and clean the wrong (mapping-based) fragments, leaking the
      // per-blob EC fragments.
      // accessTimestamp is set to scanAccessTimestamp_ so the storage engine
      // rejects the delete if the blob was accessed after the scan started.
      // 只重建条件删除所需元数据，无需再次读取对象。
      kvcache::KvCacheBlobMeta meta;
      // 沿用基准列举的元数据标签，客户端将标签不匹配转为 kStaleVersion。
      meta.etag = e->etag;
      // 链式复制对象原子删除元数据和数据，纠删码对象原子删除元数据并新建清理记录。
      meta.storageType = e->storageType;
      // EC 清理记录从显式组生成 removingGroups，组列表为空时才按隐式映射找分片。
      meta.ec_groups = e->ecGroups;
      // 用扫描起点限制两类访问时间，避免用合并后的访问值放宽删除上界。
      meta.accessTimestamp = scanAccessTimestamp_;
      // 将逻辑键与显式链号交给客户端，未配置表不能依赖现有映射重新选链。
      targets.push_back(kvcache::KvBlobInfo{e->blobKey, std::move(meta), e->chainId});
    }

    // 单独计量一次物理表批量删除调用。
    auto removeRpcGuard = gcRemoveRpcRecorder.record();
    // 等待客户端按请求下标返回事务结果，挂起期间请求数组仍由本协程持有。
    auto removeResults = co_await kvCacheClient_.remove(physicalTable, std::span<kvcache::KvBlobInfo>{targets});
    // 返回结果数组只说明调用完成，不能代表整组删除成功。
    removeRpcGuard.succ();

    // 同一物理表可能分流到不同有效表，分别保存成功数和逻辑字节。
    robin_hood::unordered_map<std::string, std::pair<uint64_t, uint64_t>> deletedByMappedTable;

    // 按客户端写回的原始下标逐项判定，允许同一批部分成功。
    for (size_t i = 0; i < removeResults.size(); i++) {
      // 找回原条目，直接更新后续留存统计要读取的标志。
      auto *e = tableEntries[i];
      // 删除分布按有效表归类，与规则筛选保持一致。
      auto tableTag = monitor::TagSet{{monitor::TagKey::kTag, e->table}};
      // EC 元数据删除和 GcChunk 创建一同提交后，即使清理分片失败也按逻辑删除成功计数。
      if (removeResults[i]) {
        // Successfully removed.
        // 只有客户端确认成功才从本轮留存统计中排除。
        e->removed = true;
        // 为本批增加一个已确认删除的对象。
        result.evictedBlobs++;
        // 用列举长度计入已删字节，不代表此刻物理磁盘释放量。
        result.evictedSize += e->size;
        // 找到该有效表的成功计数和字节累计项。
        auto &[tableDeletedCount, tableDeletedSize] = deletedByMappedTable[e->table];
        // 累加本组中该表的成功对象数。
        tableDeletedCount++;
        // 累加对应的逻辑长度。
        tableDeletedSize += e->size;
        // 按规则排序时的调整后年龄采样，可能为负。
        gcEvictedBlobAge.addSample(e->evictAge, tableTag);
        // 采样副本合并后的最大访问次数。
        gcEvictedBlobAccessCount.addSample(e->accessCount, tableTag);
        // 通过扫描器提供的回调逐项追加成功删除事件，与预先记录的候选日志分开。
        ctx_.traceLogCb(GcWorkerEventTrace{
            // 标明执行回收的工作节点。
            .nodeId = ctx_.nodeId,
            // 标明这是客户端确认后的删除事件。
            .eventType = GcEventType::GC_DELETE,
            // 关联当前处理任务的链号。
            .chainId = chainId,
            // 用原物理表和逻辑键重建存储侧对象标识，避免虚拟名改变键。
            .blobId = kvcache::blobKeyToChunkId(kvcache::makePhysicalKey(physicalTable, e->blobKey.key)),
            // 每次回调只对应一个成功对象。
            .numDeleted = 1,
        });
      } else {
        // CAS mismatch (kStaleVersion) or other error — blob was modified since scan, skip.
        // 已有 GcChunk 导致的 kTxnPermanentError 和其他最终错误均计为跳过，本层不重发。
        result.skippedBlobs++;
        // 按有效表记录单项失败，后续对象仍继续处理。
        gcRemoveFailedBlobCount.addSample(1, tableTag);
        XLOGF(ERR,
              "GcChainProcessor: chain {} table {} physicalTable {} blob {} skipped: {}",
              chainId,
              e->table,
              physicalTable,
              e->blobKey.key,
              removeResults[i].error());
      }
    }

    // 遍历本物理组中至少有一次成功的有效表。
    for (const auto &[mappedTable, deleted] : deletedByMappedTable) {
      // 使用与扫描计数相同的映射表标签。
      auto tableTag = monitor::TagSet{{monitor::TagKey::kTag, mappedTable}};
      // 按组一次上报该有效表的成功数量。
      gcDeletedBlobCount.addSample(deleted.first, tableTag);
      // 同步上报成功对象的逻辑字节合计。
      gcDeletedBlobSize.addSample(deleted.second, tableTag);
    }
  }

  // 返回本批所有物理表的总结果，条目成功标记已经写回。
  co_return result;
}

// ---------------------------------------------------------------------------
// mergeEvictWaves — await all batches of a wave and merge their results
// ---------------------------------------------------------------------------

// 接管同一波协程任务并等待全部批次，给下一波提供实际预算消耗。
CoTask<EvictResult> GcChainProcessor::mergeEvictWaves(std::vector<CoTask<EvictResult>> tasks) {
  // 一起运行所收集的任务，正常恢复时各批已完成独立条目的回写。
  auto waveResults = co_await folly::coro::collectAllRange(std::move(tasks));
  // 使用局部汇总值，避免批次并发修改链总计。
  EvictResult merged;
  // 按批次结果累计，完成先后不影响总量。
  for (const auto &batch : waveResults) {
    // 合并各批确认成功的对象数。
    merged.evictedBlobs += batch.evictedBlobs;
    // 累加实际成功字节，供调度器替换候选估值。
    merged.evictedSize += batch.evictedSize;
    // 单独累加失败项，避免扣减删除预算。
    merged.skippedBlobs += batch.skippedBlobs;
  }
  // 外层收到整波结果后才决定是否继续收集。
  co_return merged;
}

// ---------------------------------------------------------------------------
// Phase 2: Merge access timestamps from non-head serving targets
// ---------------------------------------------------------------------------

// 在基准清单上原地合并其他服务目标的访问数据，保留基准版本和对象集合。
CoTask<bool> GcChainProcessor::mergeAccessTimesFromOtherTargets(flat::ChainId chainId, BlobEntries &allBlobs) {
  // 从缓存重新取一次服务目标列表，后续合并和规则删除不再复查本机回收归属。
  auto servingTargets = locator_.getServingTargetIds(chainId);
  // 不足两个目标时无需建立物理键索引。
  if (servingTargets.size() <= 1) {
    // 单目标视作无需合并，零目标则无法确认基准信息可用。
    co_return servingTargets.size() == 1;  // A single head target already has complete metadata.
  }

  // Index existing entries without copying their physical keys. Entries stay
  // in place throughout merging; the index is destroyed before eviction sorts.
  // 按清单大小预留非拥有索引，生命周期止于后续原地排序之前。
  GcBlobIndex blobIndex(allBlobs.size());
  // 遍历已固定位置的基准条目，合并期间不再追加。
  for (auto &entry : allBlobs) {
    // 索引只保存地址，重复物理键由最后插入的条目接收更新。
    blobIndex.insert(&entry);
  }

  // 两类列举结果共用同一套按物理表和逻辑键合并的逻辑。
  auto mergeBlob = [&](const std::string &table, const kvcache::KvBlobInfo &blobInfo) {
    // 只按物理表名和逻辑键配对，不校验副本的 etag 是否与基准版本一致。
    auto *found = blobIndex.find({table, blobInfo.key.key});
    // 其他副本独有的键没有本轮基准版本可供条件删除。
    if (!found) {
      // 忽略该键，不扩充清单或新增容量。
      return;
    }
    // 直接更新索引指向的原始条目。
    auto &entry = *found;
    // 用该条目在基准阶段确定的有效表归集时间差。
    auto tableTag = monitor::TagSet{{monitor::TagKey::kTag, entry.table}};
    // Aggregate timestamps and access counts across replicas. Access time
    // statistics and eviction priorities are computed after all merges.
    // 当前值可能已包含先前副本的较新时间戳。
    auto curTs = entry.accessTimestamp;
    // 读取本页副本的双时间戳，先比较再覆盖。
    auto otherTs = blobInfo.meta.accessTimestamp;

    // 差距指标只比较主访问秒数，不比较次时间戳。
    if (curTs.primaryTs() == otherTs.primaryTs()) {
      // The monitoring pipeline ignores zero-valued samples, so use a tiny epsilon to preserve the count of
      // in-sync blobs.
      // 相等时用极小非零样本保留同步对象计数。
      gcAccessTimeGapSec.addSample(1e-6, tableTag);
    } else {
      // 不区分哪个副本较新，以整秒差的绝对值计量。
      auto gapSec = std::abs(int32_t(curTs.primaryTs()) - int32_t(otherTs.primaryTs()));
      // 按基准条目的有效表记录本次差距。
      gcAccessTimeGapSec.addSample(gapSec, tableTag);
    }

    // 主时间、次时间和访问次数分别取最大值，不把副本次数相加。
    entry.mergeAccessStats(otherTs, blobInfo.meta.accessCount);
  };
  // 仅当基准清单存在未配置对象时才有必要扫描其他副本的补集。
  const bool haveUndefinedBlobs =
      // 找到首个未配置条目即可结束存在性检查。
      std::any_of(allBlobs.begin(), allBlobs.end(), [](const auto &entry) { return entry.isUndefinedTable; });

  // 本阶段各目标和两类表使用相同分页大小。
  uint32_t batchSize = config_.gc_list_batch_size();
  // 任一页失败后保持失败标志，其余成功页仍可补充访问数据。
  bool mergeSuccess = true;

  // Query each non-head serving target for access timestamps.
  // 从第二个服务目标开始，首个位置按已提供基准清单处理。
  for (size_t tIdx = 1; tIdx < servingTargets.size(); tIdx++) {
    // 本轮内层两类分页都明确指定这一目标。
    auto targetId = servingTargets[tIdx];

    // 开启避让时跳过所在磁盘正有链同步的目标。
    if (config_.skip_list_on_syncing_disk() && locator_.isTargetOnSyncingDisk(targetId)) {
      XLOGF(INFO,
            "GcChainProcessor: chain {} skipping merge from target {} (on disk with syncing chain)",
            chainId,
            targetId);
      // 主动避让不设置失败标志，直接尝试下一个服务副本。
      continue;
    }

    // 在当前副本逐张读取配置物理表。
    for (const auto &table : tables_) {
      // 开新表之前检查共享停止标志。
      if (ctx_.isStopping()) {
        // 停机以合并未完成返回，已合入的条目不回滚。
        co_return false;
      }

      // 每个副本的每张表都从独立起点开始扫描。
      std::optional<kvcache::ListCursor> cursor;
      // 连续读取当前表直到没有下一页或页请求失败。
      while (true) {
        // 页间可能发生停机，发起下一次请求前再检查。
        if (ctx_.isStopping()) {
          // 直接结束整个合并阶段，避免等待额外页。
          co_return false;
        }

        // 为当前目标的单页读取记录耗时。
        auto listRpcGuard = gcListBlobsRpcRecorder.record();
        // 传入单个目标编号，要求客户端从该副本读取而不自行合并多个结果。
        auto listResult = co_await kvCacheClient_.listBlobs(table, chainId, cursor, batchSize, {targetId});
        // 指定目标不可用或列举返回错误时不能认为合并完整。
        if (listResult.hasError()) {
          XLOGF(WARN,
                "GcChainProcessor: chain {} failed to list target {} table {}: {}",
                chainId,
                targetId,
                table,
                listResult.error());
          // 后续页即使成功也不清除此失败状态。
          mergeSuccess = false;
          // 仅放弃此目标的当前表，其他表和目标仍能提供更新。
          break;  // Skip this target for this table, continue with next.
        }
        // 确认当前页调用成功后才读取值。
        listRpcGuard.succ();

        // 在响应有效期内借用页内条目和游标。
        auto &blobList = listResult.value();
        // 本页所有对象都尝试与基准清单配对。
        for (const auto &blobInfo : blobList.blobs) {
          // 用当前物理表名定位原条目并更新访问数据。
          mergeBlob(table, blobInfo);
        }

        // 游标缺失表示这个目标的当前表已扫完。
        if (!blobList.nextCursor) {
          // 返回外层表循环，不影响同目标的其他表。
          break;
        }
        // 接管下一页边界，避免重复读取当前页。
        cursor = std::move(blobList.nextCursor);

        // 仅在有后续页时让出一毫秒，恢复后重新检查停机。
        co_await folly::coro::sleep(std::chrono::milliseconds(1));
      }
    }

    // 基准清单没有未配置对象时整个补集都无需查询。
    if (haveUndefinedBlobs) {
      // 每个目标单独从未配置范围起点开始。
      std::optional<kvcache::ListCursor> cursor;
      // 至少读取一页，后续按补集游标跨范围推进。
      do {
        // 停机时立即返回合并未完成。
        if (ctx_.isStopping()) co_return false;
        // 单独计量当前副本的一页补集读取。
        auto listRpcGuard = gcListBlobsRpcRecorder.record();
        // 指定与配置表扫描相同的目标，获取带物理表名的元数据。
        auto page = co_await kvCacheClient_.listUnknownTableBlobs(chainId, cursor, batchSize, targetId);
        // 补集读取或解码错误也会影响整轮合并结果。
        if (!page) {
          XLOGF(WARN,
                "GcChainProcessor: chain {} failed to list undefined tables on target {}: {}",
                chainId,
                targetId,
                page.error());
          // 保留已经合入的访问值，同时标记本轮不完整。
          mergeSuccess = false;
          // 当前目标的补集不再翻页，继续尝试其他目标。
          break;
        }
        // 成功取页后才按响应中的表名查找对象。
        listRpcGuard.succ();
        // 同页可能跨多个物理表，必须用每项自带的表名配对。
        for (const auto &entry : page->blobs) mergeBlob(entry.tableName, entry.blob);
        // 空页也按返回的补集边界决定是否继续。
        cursor = std::move(page->nextCursor);
        // 有后续范围才异步等待，避免在末页额外暂停。
        if (cursor) co_await folly::coro::sleep(std::chrono::milliseconds(1));
      } while (cursor);
    }
  }

  // 由调用方按配置决定能否使用部分合并结果进行淘汰。
  co_return mergeSuccess;
}

// ---------------------------------------------------------------------------
// scanAndGcOnChain — run scanAndGC on every table for a given chain
// ---------------------------------------------------------------------------

// 在规则淘汰前查找遗留的清理记录，接续之前未完成的纠删码分片回收。
CoTask<void> GcChainProcessor::scanAndGcOnChain(flat::ChainId chainId) {
  // 限制每次列举的清理记录数，与页内并行处理批量分开。
  uint32_t batchSize = config_.gc_scan_batch_size();
  // Residual-GC chunk processing uses the same delete batch knob as eviction, so
  // the time-of-day window applies here as well.
  // 按此刻时间窗确定页内每批处理量，不使用后续淘汰候选的积压倍率。
  uint32_t processBatchSize = effectiveDeleteBatchSize(UtcClock::now());

  // 配置表分页只检查停机，直到扫描未配置表的清理记录时才再次核对回收归属。
  for (const auto &table : tables_) {
    // 换表前检测停机请求。
    if (ctx_.isStopping()) {
      // 不再开始新的清理扫描，控制权交回链处理流程。
      co_return;
    }

    // 清理记录使用独立游标，不能沿用元数据列举位置。
    std::optional<kvcache::GcScanCursor> cursor;
    // 按表持续请求，直至没有游标或本表调用失败。
    while (true) {
      // 上一页和页间等待期间都可能收到停止信号。
      if (ctx_.isStopping()) {
        // 结束此阶段，不再发起下一页请求。
        co_return;
      }

      // 计时覆盖客户端列出本页及分批处理记录的过程。
      auto rpcGuard = gcScanAndGcRpcRecorder.record();
      // 等待本页各清理事务返回，分页上限和页内批量分别传递。
      auto result = co_await kvCacheClient_.scanAndGC(table, chainId, cursor, batchSize, processBatchSize);
      // 接口级错误无法提供可继续使用的本页结果。
      if (result.hasError()) {
        XLOGF(WARN, "GcChainProcessor: chain {} scanAndGC({}) failed: {}", chainId, table, result.error());
        // 放弃当前表余下范围，其他表仍可清理。
        break;  // Skip this table, continue with next.
      }
      // 配置表中无法解码的 GcChunk 已被客户端跳过，不计入本页的三类事务结果。
      rpcGuard.succ();

      // 借用响应中的三类计数和下一页位置。
      auto &scanResult = result.value();
      // 清理记录按物理表统计，不依赖已删除对象的用户映射。
      auto tagSet = monitor::TagSet{{monitor::TagKey::kTag, table}};
      // 只有确实处理过记录时才增加处理计数。
      if (scanResult.processed > 0) {
        // 分片清理完成后客户端忽略删除 GcChunk 的返回值，计入 processed 的记录仍可能再次出现。
        gcScanAndGcProcessed.addSample(scanResult.processed, tagSet);
      }
      // 疑似写入仍在宽限期或并发接管等情况会返回跳过。
      if (scanResult.skipped > 0) {
        // 跳过数不并入本轮规则删除的失败对象数。
        gcScanAndGcSkipped.addSample(scanResult.skipped, tagSet);
      }
      // 页内单项事务失败不等同于整页请求失败。
      if (scanResult.failed > 0) {
        // 客户端将单项清理错误转为永久事务错误，本页不重试，残留记录可由后续扫描重新发现。
        gcScanAndGcFailed.addSample(scanResult.failed, tagSet);
      }

      // 无下一页时当前物理表遍历结束。
      if (!scanResult.nextCursor) {
        // 转入下一张表，所有配置表结束后仍需查补集。
        break;  // No more GcChunks for this table.
      }
      // 保存当前表的续扫位置，不依据成功处理数量推算。
      cursor = std::move(scanResult.nextCursor);

      // 页间异步等待一毫秒，再检查是否应继续。
      co_await folly::coro::sleep(std::chrono::milliseconds(1));
    }
  }

  // Discover residual GcChunks independently of MetaChunks: an interrupted EC
  // removal may have already removed the last blob of an undefined table.
  // 未配置表可能只剩清理记录，独立从清理键范围起点查找。
  std::optional<kvcache::GcScanCursor> cursor;
  // 即使此前没有列出未配置对象也要请求首个补集页。
  do {
    // 每页复查停机标志和缓存路由，无法确认本机负责时只结束残留扫描。
    if (ctx_.isStopping() || !locator_.isGcOwnerLocal(chainId)) co_return;
    // 为跨表补集的一页请求单独计时。
    auto rpcGuard = gcScanAndGcRpcRecorder.record();
    // 客户端按物理表分批清理，显式组沿用记录中的布局，隐式组仍需查询当前链映射。
    auto result = co_await kvCacheClient_.scanAndGCUnknownTables(chainId, cursor, batchSize, processBatchSize);
    // 补集先校验整页再清理，任一记录解码失败或分组非法都会阻止本页所有清理事务。
    if (!result) {
      XLOGF(WARN, "GcChainProcessor: chain {} scanAndGCUnknownTables failed: {}", chainId, result.error());
      // 结束残留扫描，不把错误提升为基准列举失败。
      co_return;
    }
    // 页调用成功后再读取各项处理结果。
    rpcGuard.succ();
    // Longer than the 16-byte physical table-name limit, so it cannot collide with a table.
    // 用超出物理表名长度限制的专用标签汇总所有未配置表。
    const auto tagSet = monitor::TagSet{{monitor::TagKey::kTag, "<undefined_tables>"}};
    // 汇总本页已处理的清理项，避免按未知表名逐个建标签。
    if (result->processed > 0) gcScanAndGcProcessed.addSample(result->processed, tagSet);
    // 单列未取得清理权等导致的跳过数量。
    if (result->skipped > 0) gcScanAndGcSkipped.addSample(result->skipped, tagSet);
    // 记录页内失败，仍允许沿游标继续扫描。
    if (result->failed > 0) gcScanAndGcFailed.addSample(result->failed, tagSet);
    // 保留补集游标中的键边界及包含端点标志。
    cursor = std::move(result->nextCursor);
    // 若仍有后续范围则让出执行权，恢复后再次确认归属。
    if (cursor) co_await folly::coro::sleep(std::chrono::milliseconds(1));
  } while (cursor);
}

}  // namespace hf3fs::gc_worker::server
