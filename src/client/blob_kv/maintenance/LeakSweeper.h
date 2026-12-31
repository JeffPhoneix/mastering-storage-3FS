#pragma once

#include "client/blob_kv/Metrics.h"
#include "client/blob_kv/maintenance/LeakSweep.h"
#include "client/blob_kv/maintenance/MaintenanceLoop.h"

namespace hf3fs::blob_kv::maintenance {

// Leak sweeps of the tables counted by the stats journal: HDD inventory with reconciliation, in steps, resuming from
// and saving to the table's Catalog progress record (LeakSweep.h). A round is one sweep.
// 每个受调度的表 UUID 持有一个排查器，分步核对 HDD 条目与当前键引用。
class LeakSweeper final : public TableMaintainer {
 public:
  // 复用基类传入的运行时、停止标志、活动记录、统计缓冲和回收队列。
  using TableMaintainer::TableMaintainer;

  // The wait between sweeps is in the progress record (shouldSweepLeaks).
  // 调度器无需额外等待一轮，具体间隔已随表进度保存在 Catalog。
  Duration roundInterval(const ServiceConfig &) const override { return 0_s; }

  // 在外层调度开关和失败退避都允许后，再检查表模式和排查时间。
  bool shouldRunStep(const MaintainedTable &table, const ServiceConfig &config) const override {
    // 外层可选值表示是否读过目录，内层表示是否有可解码的记录。
    const auto *record = progress_ && progress_->record ? &*progress_->record : nullptr;
    // 只对使用统计日志的表做泄漏排查，未读进度时允许先执行读取步骤。
    return table.mode == TableMode::kJournaled && shouldSweepLeaks(config.leak_sweep(), record, UtcTime::now());
  }

  // 一次调度只读进度或执行一段有页数限制的盘点，完成状态交回维护循环。
  CoTryTask<RoundProgress> runStep(const MaintainedTable &table,
                                   const ServiceConfig &config,
                                   const TableScanOptions &scan) override {
    // 名称用于日志，跨步关联进度使用下面的 UUID。
    const auto &name = table.record.name;
    // 从本步持有的目录快照复制表标识，避免同名重建沿用旧进度。
    const auto id = table.record.id;
    // 首次调度和写回失败后都要重新取得记录及其版本。
    if (!progress_) {
      // Whether a sweep is due depends on the record: read it, and let the loop decide again.
      // 通过当前客户端的 KeyStore 访问独立的排查进度键。
      TableCatalog catalog(deps_.runtime.client().keyStore());
      // 缺键返回空记录，解码失败仍带回旧 ETag，后者可用于条件覆盖。
      auto stored = co_await catalog.readLeakSweep(id, Client::makeUserInfo(), catalogDeadline());
      // 读取出错时保留未加载状态，外层退避后会再次尝试。
      CO_RETURN_ON_ERROR(stored);
      // 同时缓存记录与版本，避免后续使用不匹配的写入条件。
      progress_ = std::move(*stored);
      // 让出本次调度机会，下次先用刚读到的完成时间判断是否到期。
      co_return RoundProgress::kInProgress;
    }
    // 依据表记录校验集群和链表配置，再决定从哪些 HDD 链取数据。
    auto layout = tableLayout(table);
    // 布局无效时不推进进度，避免把错误的扫描范围算作已完成。
    CO_RETURN_ON_ERROR(layout);
    // 从缓存复制本轮状态，尚未开始时才写入新的 UTC 起点。
    auto record = startSweep(progress_->record, config.leak_sweep(), UtcTime::now());
    // 汇总当前路由保留的各版本 HDD 链号，排序去重后按链号恢复断点。
    auto chains = deps_.runtime.client().chunkStore().allVersionChains(layout->chunk_chain_table_id());
    // 路由缺失或链集合为空时返回错误，不能以空扫描结束本轮。
    CO_RETURN_ON_ERROR(chains);
    // 窗口保留两倍并发数的位置，实际单步选链数仍受扫描并发限制。
    const size_t window = 2 * size_t(scan.chainConcurrency);
    // 按链号恢复水位和分页位置，临时屏蔽窗口后的链。
    auto cursors = leakSweepCursors(record.current, *chains, window);
    // 用本步配置构造只对账、不搬迁活键的盘点选项。
    const auto options = inventoryOptions(config, scan);
    // 在进入扫描前记录单调时钟，供返回后识别本步设置的链退避。
    const auto stepStartedAt = SteadyClock::now();
    // runPass 先收取统计增量，成功且快速回收仍启用时才入队提示，此时尚未保存排查进度。
    auto result = co_await runPass(table, *layout, options, cursors);
    // 整步失败不保存这组游标，已写入的 Candidate 更新不会随之回滚。
    CO_RETURN_ON_ERROR(result);
    // The listing failure is already an issue of the inventory pass; this one counts skipped chains for leak sweeps.
    // 分步扫描把链错误计入结果并设置退避，保存进度时将这些链跳到下一轮再查。
    for (const auto chain : saveLeakSweepCursors(record.current, *chains, cursors, window, stepStartedAt)) {
      // 将跳链单独计入泄漏排查问题，盘点本身已记录底层错误。
      recordMaintenanceIssue(id, "leak_sweep", Status(StatusCode::kIOError, "Leak sweep skipped a chain"));
      XLOGF(WARN, "LeakSweep table={} skips chain {} for this sweep after a failed listing", name, chain);
    }
    // 把本步检查、退役及冲突计入同一轮，跨窗口累计到最后一条链。
    absorbStep(record.current, *result);
    // 跳过的链也已置为完成，因此整轮结束时仍可能有未核查的块。
    const bool swept = scanComplete(cursors);
    // 只有整轮结束才调整等待间隔，中途步骤只保存进度。
    if (swept) {
      // 在结束操作清空当前进度之前复制一份供指标和日志读取。
      const auto sweep = record.current;
      // 本轮耗时和下轮等待共享同一个 UTC 结束时刻。
      const auto now = UtcTime::now();
      // 归档本轮统计并重置游标，返回调整后的下一轮间隔。
      const auto next = finishSweep(record, config.leak_sweep(), now);
      // 将跨步耗时换成整秒，时钟回拨时按零上报。
      const auto tookSeconds = std::max<int64_t>(0, (now.toMicroseconds() - sweep.startedAtUs) / 1'000'000);
      // 此处先报告扫描完成，后续写回失败仍可能导致重复上报。
      recordLeakSweep(id, sweep, tookSeconds, next.asUs().count() / 1'000'000);
      XLOGF(INFO,
            "LeakSweep table={} swept checked={} retired={} errors={} took={}s next_in={}",
            name,
            sweep.entries,
            sweep.retired,
            sweep.errors,
            tookSeconds,
            next);
    }
    // 无论中途还是收尾都要按旧版本写回，失败时不向调度器确认本步成功。
    CO_RETURN_ON_ERROR(co_await save(id, std::move(record)));
    // 只有扫到块或写入新增退役位时才输出本步明细。
    XLOGF_IF(INFO,
             result->scanned || result->entriesRetired,
             "LeakSweep table={} scanned={} checked={} retired={} errors={}",
             name,
             result->scanned,
             result->entriesChecked,
             result->entriesRetired,
             result->errors);
    // Chunks a sweep failed to check wait for the next sweep, whose interval did not double.
    // 保存后才返回轮次状态，未完成的表可在下一次轮转继续。
    co_return swept ? RoundProgress::kFinished : RoundProgress::kInProgress;
  }

 private:
  // One inventory pass with reconciliation over the window's chains.
  // 将泄漏排查的年龄约束与通用盘点参数合并，供压缩执行器复用。
  CompactionOptions inventoryOptions(const ServiceConfig &config, const TableScanOptions &scan) const {
    // 最小块龄至少覆盖 Pending 超时，给未完成的写入留出处理时间。
    const auto minAge = std::max(config.leak_sweep().min_age(), 1_s * deps_.runtime.config().pending_timeout_s());
    // 沿用调度器给本步分配的页大小、并发、页数和超时。
    return CompactionOptions{.scan = scan,
                             // 从 HDD 枚举块并核查引用，将新发现的无引用条目写入退役位图。
                             .source = CompactionOptions::Source::kHddReconcile,
                             // 不含多段值的块若存活载荷和页脚占比都低于阈值，即使没有新增退役位也可更新观测值。
                             .sourceUtilizationThreshold = config.compact_utilization_percent() / 100.0,
                             // 以本步开始时间和 HDD 元数据时间戳计算块龄，时间戳非正、在未来或块龄不足都跳过。
                             .minChunkAge = minAge,
                             // 盘点不搬迁数据，仍须通过压缩选项校验，字节窗口至少要能容纳一个块。
                             .windowBytes = config.compaction().window_bytes(),
                             // 本步不直接回收 Blob，符合条件的提示可交给快速回收循环。
                             .reclaim = false};
  }

  // Writes the record by CAS on the ETag last read or written.
  // 按缓存版本提交指定表的进度副本，避免覆盖其他实例已推进的水位。
  CoTryTask<void> save(Uuid table, TableLeakSweepRecord record) {
    // 进度写入与首次读取使用同一客户端的目录存储。
    TableCatalog catalog(deps_.runtime.client().keyStore());
    // 空 ETag 要求键尚不存在，非空时要求旧版本仍匹配，成功返回新版本。
    auto etag =
        co_await catalog.writeLeakSweep(table, record, progress_->etag, Client::makeUserInfo(), catalogDeadline());
    // 写入未确认时不能继续使用本地水位和版本。
    if (!etag) {
      // Another process moved the record: reread it, and rebuild the cursors from it, before the next step. Any other
      // failure, such as a record too large for a KeyStore value, repeats every step: report it.
      // 版本竞争可通过重读解决，其他写错误另计维护问题以暴露持续故障。
      if (!KeyStore::isWriteConflict(etag.error())) recordMaintenanceIssue(table, "leak_sweep", etag.error());
      // 丢弃旧缓存，促使下一步重新读取可能已被其他实例更新的记录。
      progress_.reset();
      // 冲突也按整步失败退避十秒，重读进度前不会再次盘点。
      co_return makeError(std::move(etag.error()));
    }
    // 以刚写入的内容和返回的 ETag 作为下一步的共同起点。
    progress_ = TableCatalog::StoredLeakSweep{.record = std::move(record), .etag = std::move(*etag)};
    // 此时本地缓存已与成功的条件写结果一致。
    co_return Void{};
  }

  // The progress record as last read or written; reloaded after a failed write.
  // 该表跨步复用的进度和版本，外层为空时下一步只读 Catalog。
  std::optional<TableCatalog::StoredLeakSweep> progress_;
};

}  // namespace hf3fs::blob_kv::maintenance
