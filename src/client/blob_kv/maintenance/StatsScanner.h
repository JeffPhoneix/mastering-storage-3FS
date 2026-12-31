#pragma once

#include "client/blob_kv/Metrics.h"
#include "client/blob_kv/maintenance/MaintenanceLoop.h"

namespace hf3fs::blob_kv::maintenance {

// Statistics scans of a table, in steps, saved to its Catalog stats record once complete. When a table scans is
// shouldScanStats; a journaled table only calibrates. Every failure is a `stats` issue.
// 每张表独立保存跨步统计进度，所有范围完成后才尝试更新目录。
class StatsScanner final : public TableMaintainer {
 public:
  // 沿用基类注入的运行时、活动记录、增量缓冲和停止标志。
  using TableMaintainer::TableMaintainer;

  // 目录每次重新发现这张表时都可补充最近一次统计。
  void refresh(const MaintainedTable &table) override {
    // Like the Catalog, the scan that started later wins: a refresh read before this loop's own scan was saved must
    // not take it back. An equal start brings the journal's newer counts.
    // 按扫描开始时间防止旧快照回退本地进度，同一轮也接收日志合并后的计数。
    if (table.stats && (!stored_ || table.stats->startedAtUs >= stored_->startedAtUs)) stored_ = table.stats;
  }

  // When a table scans is shouldScanStats, from the stored record: no wait after a scan.
  // 不叠加调度器的轮间等待，重新扫描由持久化完成时间决定。
  Duration roundInterval(const ServiceConfig &) const override { return 0_s; }

  // 先检查模式和开关，再区分恢复已有范围与开启新一轮。
  bool shouldRunStep(const MaintainedTable &table, const ServiceConfig &config) const override {
    // 未能确定是否存在统计日志时暂缓，等目录刷新后再选策略。
    if (table.mode == TableMode::kUnknown) return false;
    // 有日志的表使用校准间隔，其他表依赖扫描计数。
    const bool journaled = table.mode == TableMode::kJournaled;
    // A zero interval for this kind of table stops scans, an unfinished one included: it resumes when re-enabled.
    // 本类间隔为零时保留已有范围，重新启用后可接着扫。
    if ((journaled ? config.stats().calibrate_interval() : config.stats().interval()) == 0_s) return false;
    // 已建范围就允许续扫，若剩余范围全在退避，客户端本步不读页，仍返回未完成。
    if (!scan_.ranges.empty()) return true;
    // Pendings seen since the last scan started: the scan is no snapshot, so changes consumed while it ran may be
    // missing from it. Without a Pending loop nothing is watched: every table counts as changed.
    // 借用当前目录记录中的 UUID、特性和创建时间判断活动。
    const auto &record = table.record;
    // Inline-enabled tables write SSD values without Pendings, so they calibrate on calibrate_interval regardless of
    // Pending activity rather than sleeping until max_interval.
    // 没有本地基线或未监视 Pending 时按有变化处理。
    const bool changed = !stored_ || config.pending().interval() == 0_s ||
                         // 内联写可绕过 Pending，不能靠未见 Pending 推断计数未变。
                         record.features.has(TableFeatures::kInlineValues) ||
                         // 从旧扫描开始时算起，覆盖扫描期间的并发写入及进程重启前的观测空白。
                         deps_.activity.pendingSince(record.id, UtcTime::fromMicroseconds(stored_->startedAtUs));
    // 综合首次校准、变更间隔和最长等待判断当前 UTC 时刻是否应开新轮。
    return shouldScanStats(config.stats(), journaled, stored_, record.createdAtUs, changed, UtcTime::now());
  }

  // 统一记录本步错误，并把原始进度或失败交回逐表调度器。
  CoTryTask<RoundProgress> runStep(const MaintainedTable &table,
                                   const ServiceConfig &config,
                                   const TableScanOptions &scan) override {
    // 把本步配置和页数预算交给扫描实现，等待扫描及可能的目录更新。
    auto result = co_await scanStep(table, config, scan);
    // 布局、扫描、停止或保存失败都记到该表的统计任务。
    if (!result) recordMaintenanceIssue(table.record.id, "stats", result.error());
    // 错误只让本表的统计循环退避，不阻塞同表的收集或压缩。
    co_return result;
  }

 private:
  // A round is one scan, finished once saved.
  // 复用本轮的范围游标和累计值，直到目录接受更新请求。
  CoTryTask<RoundProgress> scanStep(const MaintainedTable &table,
                                    const ServiceConfig &config,
                                    const TableScanOptions &scan) {
    // 从当前表记录解析链路由和解码限制。
    auto layout = tableLayout(table);
    // 布局不兼容时保留已有进度，避免用错误参数解析键记录。
    CO_RETURN_ON_ERROR(layout);
    // 后续读写均使用当前表的 UUID，避免同名重建时串用统计。
    const auto &record = table.record;
    // 仅在尚未建立范围时选择抽样步长，防止中途热更新改变样本。
    if (scan_.ranges.empty()) {
      // 上次存活键数或元数据字节数任一超限即可抽样，无记录时先全扫。
      const bool large = stored_ && (stored_->stats.liveKeys > config.stats().sample_above_keys() ||
                                     stored_->stats.metaBytes > config.stats().sample_above_meta_bytes());
      // 步长只作用于 SSD 键链，客户端仍枚举各版本的 HDD 链。
      scan_.sampleEvery = large ? config.stats().sample_every() : 1;
    }
    // 客户端逐页提交计数和游标，分段读失败只让该范围退避十秒，已完成的页无需重读。
    auto stats = co_await deps_.runtime.client().scanTableStats(record.id, *layout, scan, deps_.stop, scan_);
    // 整步失败不清空进度，也不提交部分统计。
    CO_RETURN_ON_ERROR(stats);
    // 成功但没有汇总值表示仍有范围未扫完，下一次继续使用相同游标。
    if (!stats->has_value()) co_return RoundProgress::kInProgress;
    // 使用实际开扫时间参与目录的新旧比较，保存重试时不会变成新一轮。
    TableStatsRecord snapshot{.startedAtUs = scan_.startedAtUs,
                              // 首次汇总成功时固定完成时间，目录写入重试不会推迟下轮计时起点。
                              .completedAtUs = scan_.completedAtUs,
                              // 取出完整汇总值，抽样时客户端已按选中链数放大 SSD 统计。
                              .stats = std::move(**stats),
                              // 保存本轮实际步长，便于读者判断计数是否为估算。
                              .sampleEvery = scan_.sampleEvery};
    // 写目录前再次检查停机，已停止时返回中断且不丢弃待合并增量。
    if (deps_.stop.load(std::memory_order_relaxed)) co_return makeError(StatusCode::kInterrupted);
    // 统计记录与表目录共用键存储访问路径。
    TableCatalog catalog(deps_.runtime.client().keyStore());
    // 按版本条件更新，已有同样或更晚开始的扫描时也返回成功，失败则保留范围重试。
    CO_RETURN_ON_ERROR(co_await catalog.updateStats(record.id, snapshot, Client::makeUserInfo(), catalogDeadline()));
    // 即使目录保留了另一轮结果也执行清理，只丢弃此刻仍在缓冲中的该表增量。
    deps_.journal.discard(record.id);                  // The scan's counts already include the held changes.
    // 本地沿用已知日志信息，目录写入时则以实际读到的已有日志为准。
    if (stored_) snapshot.journal = stored_->journal;  // Kept by updateStats.
    XLOGF(INFO,
          "Stats table={} live_keys={} logical_bytes={} inline_keys={} inline_bytes={} hdd_blobs={} "
          "sample_every={} journaled={} took={}s",
          record.name,
          snapshot.stats.liveKeys,
          snapshot.stats.logicalBytes,
          snapshot.stats.inlineKeys,
          snapshot.stats.inlineBytes,
          snapshot.stats.hddBlobs,
          scan_.sampleEvery,
          table.mode == TableMode::kJournaled,
          (snapshot.completedAtUs - snapshot.startedAtUs) / 1'000'000);
    // updateStats keeps a record whose scan started later; then this scan was not saved, and the next refresh brings
    // the saved one.
    // 本地只接受更晚启动的结果，远端若另有更新由下次目录刷新带回。
    if (!stored_ || snapshot.startedAtUs > stored_->startedAtUs) stored_ = std::move(snapshot);
    // 释放本轮范围和累计值，下轮可按最新规模重选样本。
    scan_ = {};
    // 通知调度器本轮已收尾，后续是否开扫重新依据统计记录。
    co_return RoundProgress::kFinished;
  }

  // The stored statistics, as last read by the directory or written by this loop: the newer scan wins.
  // 调度用的本地基线，更新返回成功后未回读，可能暂时落后于目录中的并发扫描。
  std::optional<TableStatsRecord> stored_;
  // 保存各范围游标和计数，目录写入失败时可直接重新汇总。
  TableStatsScan scan_;  // The scan in progress; empty between scans.
};

}  // namespace hf3fs::blob_kv::maintenance
