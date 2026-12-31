#pragma once

#include <algorithm>

#include "client/blob_kv/TableScan.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Duration.h"
#include "common/utils/Size.h"

namespace hf3fs::blob_kv::maintenance {

// Pending collection, which is also how the service notices activity: without it nothing is watched, no table is
// skipped as idle and every table counts as changed for Stats.
// Pending 收集同时提供表活动信号，关闭后其他循环须考虑观测缺口。
struct PendingLoopConfig : ConfigBase<PendingLoopConfig> {
  // 非空轮结束后按此间隔再扫，零值关闭收集循环。
  CONFIG_HOT_UPDATED_ITEM(interval, 10_s, [](Duration t) { return t >= 0_s; });
  // A table whose last round listed nothing waits max(interval, idle_interval) for the next.
  // 空轮取此值与常规间隔中的较大者，降低空表轮询频率。
  CONFIG_HOT_UPDATED_ITEM(idle_interval, 1_min, [](Duration t) { return t >= 0_s; });
  // 限制一次收集步骤可选中的键链数，不能配成零。
  CONFIG_HOT_UPDATED_ITEM(concurrency, 64u, ConfigCheckers::checkPositive);
  // An unclosed Allocation waits this long, then entries of its chunks no KeyRecord references are retired. Without
  // a storage fence, the age is what keeps a late write from landing after the check.
  // 结算未关闭分配和压缩日志表时，退役无引用条目至少要等 pending_timeout_s 秒，设零也不例外。
  CONFIG_HOT_UPDATED_ITEM(settle_unclosed_after, 30_min, [](Duration t) { return t >= 0_s; });
};

// Candidate checks and due reclamation share concurrency (candidateCheckConcurrency, candidateReclaimConcurrency).
// Zero interval: no Candidate/Reclaim loops, and Compaction reclaims (reclaimInCompaction).
// Full-table Reclaim sweeps run at reclaim_sweep_interval as a safety net while FastReclaim drains ReclaimQueue.
// 检查、点查回收和全表回收从同一组候选参数分配工作。
struct CandidateLoopConfig : ConfigBase<CandidateLoopConfig> {
  // 设为零同时停掉候选检查、回收扫描和快速回收。
  CONFIG_HOT_UPDATED_ITEM(interval, 30_s, [](Duration t) { return t >= 0_s; });
  // 仅快速回收运行时用这个较长间隔补查遗漏提示。
  CONFIG_HOT_UPDATED_ITEM(reclaim_sweep_interval, 6_h, [](Duration t) { return t > 0_s; });
  // 总预算至少为一，单槽无法拆分独立的回收扫描。
  CONFIG_HOT_UPDATED_ITEM(concurrency, 64u, ConfigCheckers::checkPositive);
  // Short check/reclaim steps keep a large table from delaying smaller tables.
  // 单独限制候选检查和回收每链的页数，避免大表长时间占用循环。
  CONFIG_HOT_UPDATED_ITEM(pages_per_chain, 1u, ConfigCheckers::checkPositive);
};

// 压缩独立控制扫描频率、并行链数和打包窗口。
struct CompactionLoopConfig : ConfigBase<CompactionLoopConfig> {
  // 完成整轮后再等待，零值停用压缩。
  CONFIG_HOT_UPDATED_ITEM(interval, 30_s, [](Duration t) { return t >= 0_s; });
  // 限制本步参与压缩扫描的键链数。
  CONFIG_HOT_UPDATED_ITEM(concurrency, 32u, ConfigCheckers::checkPositive);
  // 按字节设置合并源块的目标窗口，未完成窗口可跨步保留源编号。
  CONFIG_HOT_UPDATED_ITEM(window_bytes, 64_MB, [](Size size) { return size > 0; });
};

// Stats scans a table that saw Pendings since its last scan once this long has passed since that scan completed:
// interval for a table without a journal (slow_scan_interval if its last scan took longer than slow_scan_threshold),
// calibrate_interval for a table counted by the journal, which only needs its drift corrected. Zero disables scans
// of that kind of table. A table without Pendings scans after max_interval, for changes that leave none (tombstones,
// empty values). A journaled table still at the zero counts of its creation first calibrates first_scan_after its
// creation; a table without statistics scans at once.
// 统计调度按是否已有日志分别决定重新计数和校准时机。
struct StatsLoopConfig : ConfigBase<StatsLoopConfig> {
  // 无日志表的常规重扫间隔，设零后停止派发后续分段，已派发的步骤继续使用原配置。
  CONFIG_HOT_UPDATED_ITEM(interval, 1_h, [](Duration t) { return t >= 0_s; });
  // 上次扫描耗时严格超过该值才归入慢扫描。
  CONFIG_HOT_UPDATED_ITEM(slow_scan_threshold, 5_min, [](Duration t) { return t > 0_s; });
  // 慢扫描取此值与常规间隔的较大值，避免反而加快扫描。
  CONFIG_HOT_UPDATED_ITEM(slow_scan_interval, 2_h, [](Duration t) { return t > 0_s; });
  // 有日志表靠增量维持计数，此项决定校准频率，零值关闭校准。
  CONFIG_HOT_UPDATED_ITEM(calibrate_interval, 2_d, [](Duration t) { return t >= 0_s; });
  // 即使未看到 Pending 也要定期重扫，覆盖空值等未触发活动的变更。
  CONFIG_HOT_UPDATED_ITEM(max_interval, 7_d, [](Duration t) { return t > 0_s; });
  // 仍为创建时初始记录的日志表从创建时起等到首次校准。
  CONFIG_HOT_UPDATED_ITEM(first_scan_after, 1_h, [](Duration t) { return t >= 0_s; });
  // Sampling: if a table's last scan counted more live keys than sample_above_keys or more SSD MetaChunk bytes than
  // sample_above_meta_bytes, its next scan reads only one SSD key chain in sample_every and scales the key counts up;
  // HDD is read in full (TableStatsScan::sampleEvery).
  // 上次存活键数超过此值时，下轮可抽样扫描 SSD。
  CONFIG_HOT_UPDATED_ITEM(sample_above_keys, uint64_t(5'000'000'000));
  // 即使键数较少，元数据字节数超过门槛也会启用抽样。
  CONFIG_HOT_UPDATED_ITEM(sample_above_meta_bytes, Size(64_GB));
  // 每隔指定条数选一条键链，取一时全扫，HDD 始终全扫。
  CONFIG_HOT_UPDATED_ITEM(sample_every, 64u, ConfigCheckers::checkPositive);
  // 统计步骤的并发预算由 SSD 和 HDD 范围共同使用。
  CONFIG_HOT_UPDATED_ITEM(concurrency, 16u, ConfigCheckers::checkPositive);
};

// Leak sweeps of tables counted by the stats journal, which run no Candidate checks: a sweep lists the table's HDD
// Blobs and retires the Footer entries no KeyRecord references. A table's first sweep starts at once; interval is the
// wait its result adapts (afterwards each table adapts the wait kept in its progress record, so a hot update only
// affects tables without one), 0 disables the loop. A clean sweep (no errors, retired at most clean_ratio of the
// entries it checked) doubles the wait; one that retired more halves it; one with errors, or that checked nothing,
// keeps it. The wait stays within [min_interval, max_interval].
// 泄漏扫描按上次检查和退役数量调整下次等待，进度记录可跨进程恢复。
struct LeakSweepLoopConfig : ConfigBase<LeakSweepLoopConfig> {
  // 首轮以此为调整基数，已有进度沿用记录中的间隔，零值停用循环。
  CONFIG_HOT_UPDATED_ITEM(interval, 7_d, [](Duration t) { return t >= 0_s; });
  // 限制频繁发现泄漏时能缩短到的最小等待。
  CONFIG_HOT_UPDATED_ITEM(min_interval, 1_d, [](Duration t) { return t > 0_s; });
  // 限制连续干净扫描后能延长到的最大等待。
  CONFIG_HOT_UPDATED_ITEM(max_interval, 30_d, [](Duration t) { return t > 0_s; });
  // 退役条目占比严格超过此值才缩短间隔，等于阈值仍可判为干净。
  CONFIG_HOT_UPDATED_ITEM(clean_ratio, 0.0001, [](double r) { return r >= 0 && r <= 1; });
  // Chunks younger than this (at least pending_timeout_s) wait for a later sweep: with no storage fence, the age is
  // what keeps a late write from landing after the check.
  // 检查物理块前还要取 Pending 超时与本值中的较大者，给迟到发布留时间。
  CONFIG_HOT_UPDATED_ITEM(min_age, 1_d, [](Duration t) { return t >= 0_s; });
  // 限制一步同时清查的 HDD 链数。
  CONFIG_HOT_UPDATED_ITEM(concurrency, 8u, ConfigCheckers::checkPositive);
};

// Purge advances expired deleted tables (`now >= expireAtUs`) to `kPurged`, removes their HDD Blobs and SSD records in
// bounded steps, verifies zero records remain, and removes their Catalog entries. `interval` is the wait before
// re-sweeping a table whose post-delete verification still found records; 0 disables automatic purge.
// 清理循环只处理删除目录中已到期或已进入不可恢复阶段的表。
struct PurgeLoopConfig : ConfigBase<PurgeLoopConfig> {
  // 验证仍有残留时等到下轮再删，零值关闭自动清理。
  CONFIG_HOT_UPDATED_ITEM(interval, 1_min, [](Duration t) { return t >= 0_s; });
  // 限制清理步骤并行处理的范围数。
  CONFIG_HOT_UPDATED_ITEM(concurrency, 8u, ConfigCheckers::checkPositive);
};

// The service takes a snapshot of these settings for every step; only threads is startup-only. Each loop reads its own
// section plus the shared settings at the top. SDK clients accept this section but never start maintenance.
// Intervals apply after a full round over a table, not between pages; a zero interval disables a loop.
// 服务逐步读取可热更新项，客户端接受这段配置但不会自行启动维护。
class ServiceConfig : public ConfigBase<ServiceConfig> {
 public:
  // 按表名限制目录发现，空列表改为分页枚举整个 Catalog。
  CONFIG_HOT_UPDATED_ITEM(tables, std::vector<std::string>{});  // Empty discovers all Catalog tables.
  // 服务启动时据此创建线程池，热更新不改变池大小。
  CONFIG_ITEM(threads, 32u, ConfigCheckers::checkPositive);
  // 每次列举最多返回的记录数必须在一至 4096 之间。
  CONFIG_HOT_UPDATED_ITEM(page_size, 256u, [](uint32_t n) { return n && n <= kMaxTableScanPageSize; });
  // 每个选中范围的单步页数上限，候选检查和回收扫描另用自己的配置。
  CONFIG_HOT_UPDATED_ITEM(pages_per_chain, 8u, ConfigCheckers::checkPositive);
  // 单次扫描预算最多五分钟且受客户端最大超时限制，保存统计等目录请求另计时。
  CONFIG_HOT_UPDATED_ITEM(batch_timeout, 5_min, [](Duration t) { return t > 0_s && t <= 5_min; });
  // 决定是否允许在线回收和收集时删除未发布块，已开始的步骤沿用原快照。
  CONFIG_HOT_UPDATED_ITEM(reclaim, true);  // A step under way finishes under its original setting.
  // Candidate, Reclaim and Compaction skip a table whose last round listed no Candidates, as long as nothing that can
  // create one was seen since that round started (Pendings, or Candidates written by Compaction or a leak sweep).
  // After idle_table_max_skip without a round the table runs one anyway, for changes the service does not see, such
  // as Candidates written by the CLI. Zero never skips.
  // 从上轮完成起限制跳过时长，零值使空闲和全延后判断都无法继续跳过。
  CONFIG_HOT_UPDATED_ITEM(idle_table_max_skip, 1_d, [](Duration t) { return t >= 0_s; });
  // Compaction's source threshold; Pending collection registers closed, fully published Chunks by the same rule.
  // 以百分数统一候选登记与压缩选源的利用率门槛，使用处转换成比例。
  CONFIG_HOT_UPDATED_ITEM(compact_utilization_percent, 50u, [](uint32_t n) { return n && n <= 100; });

  // 收集循环和空闲判定共同读取此组开关。
  CONFIG_OBJ(pending, PendingLoopConfig);
  // 检查与两种回收路径共享候选配置。
  CONFIG_OBJ(candidate, CandidateLoopConfig);
  // 压缩器按这组参数控制打包和轮次。
  CONFIG_OBJ(compaction, CompactionLoopConfig);
  // 扫描器据此选择校准时机和抽样步长。
  CONFIG_OBJ(stats, StatsLoopConfig);
  // 泄漏进度更新时读取自适应间隔的上下界。
  CONFIG_OBJ(leak_sweep, LeakSweepLoopConfig);
  // 清理器和调度器共同使用删除后重扫策略。
  CONFIG_OBJ(purge, PurgeLoopConfig);

 public:
  // A dedicated Candidate loop owns reclamation; otherwise compaction handles empty sources.
  // 允许回收且候选循环关闭时，才交给压缩器回收空源块。
  bool reclaimInCompaction() const { return reclaim() && candidate().interval() == 0_s; }

  // Separate cursors keep first observations from delaying due reclamation. FastReclaim and the low-frequency full
  // Reclaim sweep partition candidateReclaimConcurrency(), so check + fastReclaim + reclaimSweep == total.
  // 先从总并发里留出检查份额，再把余量交给回收路径。
  uint32_t candidateReclaimConcurrency() const {
    // 每次按候选总槽数重新计算，避免热更新后沿用旧份额。
    const uint32_t total = candidate().concurrency();
    // 禁止回收或仅有一个槽时不另开回收循环。
    if (!reclaim() || total == 1) return 0;
    // 检查至少保留一槽，总数较大时保留向下取整的四分之一。
    return total - std::max(1u, total / 4);
  }
  // 从回收份额中再划出可按提示点查的并发数。
  uint32_t candidateFastReclaimConcurrency() const {
    // 只对独立回收槽做二次分配，不能占用检查槽。
    const uint32_t reclaimBudget = candidateReclaimConcurrency();
    // 不足两槽时优先保留能覆盖整表的扫描。
    if (reclaimBudget < 2) {
      // 返回零使服务停止消费和收集快速回收提示。
      return 0;
    }
    // 给全表扫描至少留一槽，其余用于快速回收。
    return reclaimBudget - std::max(1u, reclaimBudget / 4);
  }
  // 计算周期性全表补查可使用的剩余并发。
  uint32_t candidateReclaimSweepConcurrency() const {
    // 扣除点查份额后才是回收扫描的链并发。
    return candidateReclaimConcurrency() - candidateFastReclaimConcurrency();
  }
  // 总预算扣除独立回收份额后全部用于检查，单槽时可合并检查与回收。
  uint32_t candidateCheckConcurrency() const { return candidate().concurrency() - candidateReclaimConcurrency(); }
};

}  // namespace hf3fs::blob_kv::maintenance
