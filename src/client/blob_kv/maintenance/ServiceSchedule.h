#pragma once

#include <algorithm>
#include <chrono>
#include <optional>
#include <string_view>

#include "client/blob_kv/Deadline.h"
#include "client/blob_kv/Metrics.h"
#include "client/blob_kv/TableCatalog.h"
#include "client/blob_kv/TableStats.h"
#include "client/blob_kv/maintenance/ServiceConfig.h"

namespace hf3fs::blob_kv::maintenance {

// 每次调用 catalogDeadline 都从当前时刻起算 30 秒，常量以微秒计。
inline constexpr uint64_t kCatalogTimeoutUs = 30'000'000;
// 目录读统计和批量合并统计都以此限制同时执行的表数。
inline constexpr uint32_t kCatalogConcurrency = 64;
// 正常发现完成五分钟后重新读取，表名列表变化可提前触发。
inline constexpr auto kCatalogRefreshInterval = std::chrono::minutes(5);
// Together with batch_timeout <= 5min, steps on a table deleted later finish well within kMinDeleteRetention (1h).
// 目录从发现开始计龄，三十分钟上限加单步预算仍短于最短删除保留期。
inline constexpr auto kMaxCatalogSnapshotAge = std::chrono::minutes(30);
// 整步失败推迟该循环对本表的重试，目录发现失败则推迟同一名单的重试。
inline constexpr auto kRetryInterval = std::chrono::seconds(10);
// 暂无工作时每秒复查停止标志、配置和可执行条件。
inline constexpr auto kScheduleInterval = std::chrono::seconds(1);
// 统计缓冲从上次批量合并结束起再等一分钟。
inline constexpr auto kJournalMergeInterval = std::chrono::seconds(60);

// Each Catalog request of the service gets its own deadline.
// 调用时才起算期限，避免排队的表共用一个已经消耗的预算。
inline Deadline catalogDeadline() { return Deadline::fromTimeout(kCatalogTimeoutUs); }

// The service's maintenance loops. Each one goes over every table with its own TableMaintainer per table.
// 七个逐表循环各自维护进度，按提示点查的快速回收另行调度。
enum class MaintenanceLoop { kPending, kCandidate, kReclaim, kCompaction, kStats, kLeakSweep, kPurge };

// How a loop runs under one configuration snapshot: its interval and the concurrency of each step.
// 把同一次配置读取所得的工作标识、间隔和并发传给调度器。
struct LoopSchedule {
  // 后台任务名和调度变更日志使用同一名称。
  std::string_view name;    // In logs.
  // 步骤耗时及失败计数按这个实例名区分循环。
  std::string_view metric;  // The loop's metric instance.
  // 正值允许进入调度，具体表的等待仍由维护器决定。
  Duration interval;
  // 本步可并行扫描的链或范围数量，零表示未分得预算。
  uint32_t concurrency;

  // 时间开关和并发份额必须同时允许，才检查目录中的表。
  bool enabled() const { return interval > 0_s && concurrency != 0; }
  // 任一调度字段变化都会触发循环重新记录配置。
  bool operator==(const LoopSchedule &) const = default;
};

// Concurrency budget for FastReclaim (zero when candidate.interval == 0, reclaim == false, or concurrency < 3).
// 快速回收的生产者和消费者都用这里的有效并发判断开关。
inline uint32_t fastReclaimConcurrency(const ServiceConfig &config) {
  // 候选循环停用时即使配置了多个槽也不接受提示。
  if (config.candidate().interval() == 0_s) {
    // 此时是否由压缩接管回收另看回收开关。
    return 0;
  }
  // 其余情况按总槽数和回收开关计算点查份额。
  return config.candidateFastReclaimConcurrency();
}

// Read from one snapshot, so interval, budget split and pass mode agree.
// 每步从同一份配置派生调度，防止新间隔与旧并发混用。
inline LoopSchedule loopSchedule(const ServiceConfig &config, MaintenanceLoop loop) {
  // 根据启动时绑定的工作类型选择对应配置段。
  switch (loop) {
    // 收集用常规间隔作开关，空轮延长等待由收集器决定。
    case MaintenanceLoop::kPending:
      return {"Pending", "pending", config.pending().interval(), config.pending().concurrency()};
    // 单槽且开启回收时，检查循环在同一次扫描中兼做回收。
    case MaintenanceLoop::kCandidate:
      return {"Candidate", "candidate", config.candidate().interval(), config.candidateCheckConcurrency()};
    // 回收扫描的频率取决于是否另有快速路径处理到期提示。
    case MaintenanceLoop::kReclaim:
      // Slow safety-net sweep applies only while FastReclaim runs; otherwise this loop is the sole reclaimer.
      return {"Reclaim",
              "reclaim",
              // 有点查消费者才降低全表扫描频率，否则沿用候选间隔。
              fastReclaimConcurrency(config) > 0 ? config.candidate().reclaim_sweep_interval()
                                                 : config.candidate().interval(),
              // 即便间隔为正，未分得扫描槽时也不会启动本步。
              config.candidateReclaimSweepConcurrency()};
    // 压缩的链并发独立于候选总预算。
    case MaintenanceLoop::kCompaction:
      return {"Compaction", "compaction", config.compaction().interval(), config.compaction().concurrency()};
    // 两类表只要有一类允许扫描，统计循环就要继续检查各表。
    case MaintenanceLoop::kStats:
      // The loop runs while either kind of table scans; each table waits for its own interval (shouldScanStats).
      return {"Stats",
              "stats",
              // 这里取最大值只用于循环开关，单表实际等待按存储记录计算。
              std::max(config.stats().interval(), config.stats().calibrate_interval()),
              config.stats().concurrency()};
    // 泄漏扫描的初始间隔用作开关，后续等待取自进度记录。
    case MaintenanceLoop::kLeakSweep:
      return {"LeakSweep", "leak_sweep", config.leak_sweep().interval(), config.leak_sweep().concurrency()};
    // 删除清理有独立的并发和验证后重扫间隔。
    case MaintenanceLoop::kPurge:
      return {"Purge", kPurgeWork, config.purge().interval(), config.purge().concurrency()};
  }
  // 未识别的枚举没有可用调度，按致命错误处理。
  XLOG(FATAL, "Unknown maintenance loop");
}

// Whether the Purge loop should purge a table now: already `kPurged`, or `kDeleted` whose `expireAtUs` has passed.
// 清理器用目录状态和当前 UTC 时间判断能否推进删除。
inline bool shouldPurgeTable(const TableRecord &record, UtcTime now) {
  // 已标为不可恢复的表可直接继续上次中断的清理。
  if (record.lifecycle.state == TableState::kPurged) return true;
  // 活动表和归档表均不能根据过期时间进入清理。
  if (record.lifecycle.state != TableState::kDeleted) return false;
  // 将负时间截为零，避免转成无符号微秒后误判保留期已过。
  const auto nowUs = static_cast<uint64_t>(std::max<int64_t>(0, now.toMicroseconds()));
  // 过期时间必须明确且非零，到达该时刻即可尝试推进状态。
  return record.lifecycle.expireAtUs > 0 && nowUs >= record.lifecycle.expireAtUs;
}

// The wait after a leak sweep for the next one. A sweep that retired more than leak_sweep.clean_ratio of the entries
// it checked halves it. Otherwise a sweep without errors doubles it; one with errors keeps it, since the chunks it
// failed to check may hold the leaks, and so does one that checked nothing (a new table's chunks are all too young),
// which is no evidence either way. Within the configured bounds.
// 用本轮检查数、退役数和错误数调整进度记录里的原等待时间。
inline Duration nextLeakSweepInterval(const LeakSweepLoopConfig &sweep,
                                      Duration interval,
                                      uint64_t checked,
                                      uint64_t retired,
                                      uint64_t errors) {
  // 按检查条目数计算容许量，严格超过才认为泄漏偏多。
  const bool leaky = static_cast<double>(retired) > sweep.clean_ratio() * static_cast<double>(checked);
  // 超标优先减半，否则有错误或没有样本时保持原值，干净时翻倍。
  const Duration next = leaky ? interval * 0.5 : errors || !checked ? interval : interval * 2;
  // 先限制最长等待再应用下限，使调整结果受当前配置约束。
  return std::max(sweep.min_interval(), std::min(sweep.max_interval(), next));
}

// How long after its last scan a table that saw Pendings scans again: a journaled table calibrates at
// stats.calibrate_interval; another at stats.interval, or stats.slow_scan_interval if that scan took longer than
// stats.slow_scan_threshold. Zero disables scans of that kind of table.
// 根据日志模式和上次扫描耗时计算有变更时的等待。
inline Duration statsScanInterval(const StatsLoopConfig &stats, bool journaled, const TableStatsRecord &stored) {
  // 有日志表只按校准周期重算，不使用慢扫描策略。
  if (journaled) return stats.calibrate_interval();
  // 取无日志表的常规间隔，保留零值的停用含义。
  const Duration base = stats.interval();
  // 按整轮起止时间差判慢，分段间等待也计入耗时。
  const bool slow = stored.completedAtUs - stored.startedAtUs > stats.slow_scan_threshold().asUs().count();
  // 慢扫描只延长已启用的间隔，不能借此开启被关闭的扫描。
  return base > 0_s && slow ? std::max(base, stats.slow_scan_interval()) : base;
}

// Whether Stats should scan a table now. `stored` is its statistics record (nullopt: none), `changed` whether Pendings
// were seen since that scan started (or it is not known), `createdAtUs` its TableRecord::createdAtUs. Times count
// from the stored scan completion, by any process, so a restart does not rescan early.
// 新轮是否到期以已有记录为准，进程重启也沿用已存的完成时间。
inline bool shouldScanStats(const StatsLoopConfig &stats,
                            bool journaled,
                            const std::optional<TableStatsRecord> &stored,
                            uint64_t createdAtUs,
                            bool changed,
                            UtcTime now) {
  // 先检查该类表的开关，缺记录也不能越过停用配置。
  if ((journaled ? stats.calibrate_interval() : stats.interval()) == 0_s) return false;
  // 没有统计基线的表立即建账，无须等待活动信号。
  if (!stored) return true;  // Count a new table, or one an older SDK created, at once.
  // 用 UTC 微秒计算距上次完成的时间，能与别的进程写入的记录比较。
  const Duration since{std::chrono::microseconds(now.toMicroseconds() - stored->completedAtUs)};
  // 起止时间都等于建表时间就按首次校准调度，期间合并过增量也不改变这两个时间。
  if (journaled && isCreationRecord(*stored, createdAtUs)) return since >= stats.first_scan_after();
  // 按表模式及上次耗时取得普通到期间隔。
  const Duration interval = statsScanInterval(stats, journaled, *stored);
  // 变化过的表满足常规间隔即可重扫，达到最长间隔则无论有无活动都重扫。
  return (changed && since >= interval) || since >= stats.max_interval();
}

// The wait after a table's Pending round: pending.interval, or max(pending.interval, pending.idle_interval) when that
// round listed no Pending. An Allocation waits pending_timeout_s anyway. Zero still disables the loop.
// 收集器在整轮结束后按该轮是否见过 Pending 选择等待时间。
inline Duration pendingRoundInterval(const PendingLoopConfig &pending, bool lastRoundEmpty) {
  // 先读普通间隔，避免空轮配置覆盖停用开关。
  const Duration interval = pending.interval();
  // 停用或非空轮直接沿用原值。
  if (interval == 0_s || !lastRoundEmpty) return interval;
  // 空轮只能延长等待，不能缩短正常周期。
  return std::max(interval, pending.idle_interval());
}

// A table's complete round, in one loop, that listed nothing.
// 空轮时间只在进程内比较，分别用于判定并发活动和等待上限。
struct EmptyRound {
  // 从首步开始算活动，防止漏掉扫描途中已扫过范围里的新增记录。
  SteadyClock::time_point startedAt;
  // 从整轮结束起计算最长可跳过时长。
  SteadyClock::time_point completedAt;
};

// Whether a Candidate, Reclaim or Compaction loop skips a table now. `lastEmpty` is the loop's last complete round of
// the table if it listed no Candidates (nullopt: it listed some, or this process has not completed one); `activity`
// is when this process last saw something that can create Candidates of the table: Pendings listed, or Candidates
// written by Compaction or a leak sweep. The table is skipped while nothing happened since that round started, until
// idle_table_max_skip has passed since it completed. Without a Pending loop nothing is watched, and every table runs.
// 判断上轮空扫描的证据能否继续用于当前表。
inline bool skipIdleTable(const ServiceConfig &config,
                          const std::optional<EmptyRound> &lastEmpty,
                          std::optional<SteadyClock::time_point> activity,
                          SteadyClock::time_point now) {
  // 未完成空轮或未开启 Pending 观察时，不能据此跳过。
  if (!lastEmpty || config.pending().interval() == 0_s) return false;
  // 从本轮开始起出现过活动就需要重查，即便活动早于完成时间。
  if (activity && *activity >= lastEmpty->startedAt) return false;
  // 等待达到上限时重新扫描，补查其他进程写入的候选。
  return now - lastEmpty->completedAt < config.idle_table_max_skip().asUs();
}

// A table's last complete Candidate or Reclaim round that listed Candidates and deferred every one without error.
// Round bounds use SteadyClock (compared only with in-process activity and idle_table_max_skip); `dueUs` is UTC
// microseconds from persisted ChunkCandidateRecord timestamps (nullopt if none becomes due without a write).
// 整轮见到候选但全部延后时，保存本地轮次边界和最早到期时刻。
struct DeferredRound {
  // 与本进程最近一次可能写入候选的时间比较。
  SteadyClock::time_point startedAt;
  // 为无法观察到的外部写入设置重新扫描的时间上限。
  SteadyClock::time_point completedAt;
  // 持久化记录推算出的 UTC 微秒时间，空值表示单靠时间不会到期。
  std::optional<uint64_t> dueUs;
};

// Whether a Candidate or Reclaim loop skips a non-empty table whose last round deferred every Candidate.
// Since `needsInspection` depends only on the record and current time, rescanning before `round->dueUs` would defer
// the same records unless a Candidate of the table was written since `round->startedAt` (`candidatesWritten` tracks
// writes by this process; idle_table_max_skip bounds the wait for external CLI writes).
// 只有规则仍适用且没有新写入或到期记录时才继续等待。
inline bool skipUntilDue(const ServiceConfig &config,
                         const std::optional<DeferredRound> &round,
                         std::optional<SteadyClock::time_point> candidatesWritten,
                         SteadyClock::time_point now,
                         uint64_t nowUs) {
  // 没有可复用的全延后轮次时允许扫描。
  if (!round) return false;
  // 轮内或轮后可能改写过候选，先前推算的到期时间已不足以判断。
  if (candidatesWritten && *candidatesWritten >= round->startedAt) return false;
  // 当前 UTC 时间达到最早检查点就放行。
  if (round->dueUs && nowUs >= *round->dueUs) return false;
  // 即使没有定时到期项，也要用单调时钟限制最长跳过时间。
  return now - round->completedAt < config.idle_table_max_skip().asUs();
}

// A loop's waits for one table: the wait after a failed step, and the end of the last finished round.
// 同一循环的每张表独立记录整步失败和整轮结束两种等待。
struct TableWaits {
  // 只有完成整轮才设置，空值允许下一步接着扫。
  std::optional<SteadyClock::time_point> roundFinishedAt;
  // 绝对重试时刻默认不阻塞，整步出错后由调度器推迟。
  SteadyClock::time_point retryAfter{};

  // Whether the retry wait has passed and, between rounds, `roundInterval` since the last one. Zero waits for nothing.
  // 以当前间隔重新评估轮间等待，热更新可改变尚未开始的下一轮。
  bool ready(SteadyClock::time_point now, Duration roundInterval) const {
    // 重试期限和轮间等待必须都已满足，零轮间隔仍受失败退避约束。
    return now >= retryAfter && (!roundFinishedAt || now - *roundFinishedAt >= roundInterval.asUs());
  }

  // 调度器实际派发步骤时才消费已满足的等待条件。
  void startStep() {
    // Once a round starts, changing its interval must not pause it between steps.
    // 清掉上轮时间，防止调大间隔后暂停本轮剩余页面。
    roundFinishedAt.reset();
    // 本步若再失败，由调度器按新的失败时刻重设期限。
    retryAfter = {};
  }
};

}  // namespace hf3fs::blob_kv::maintenance
