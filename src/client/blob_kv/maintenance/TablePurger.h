#pragma once

#include "client/blob_kv/Metrics.h"
#include "client/blob_kv/maintenance/MaintenanceLoop.h"

namespace hf3fs::blob_kv::maintenance {

// Automatic physical reclamation and Catalog removal of expired deleted tables (`kDeleted` with `now >= expireAtUs`)
// and already-purged tables (`kPurged`), in bounded steps: marks `kPurged` first (blocking undelete), removes HDD
// Blobs across all chain table versions, removes SSD Pending/Meta/Candidate records, verifies zero records remain, and
// removes the Catalog entry to release the table name.
// 每个待清理表独立推进不可恢复标记、分段删除、验空和目录移除。
class TablePurger final : public TableMaintainer {
 public:
  // 从维护循环取得共享客户端、停止标志及本地统计日志缓冲。
  using TableMaintainer::TableMaintainer;

  // 调度器接纳新目录快照时刷新判断依据，同一 UUID 的清理进度继续保留。
  void refresh(const MaintainedTable &table) override {
    // 新快照允许重新判断上次因目录条件变化而暂停的表。
    staleDiscovery_ = false;
    // 目录已标记清除时可直接续做物理清理，包括接手其他进程未完成的任务。
    markedPurged_ = table.record.lifecycle.state == TableState::kPurged;
  }

  // Wait before re-sweeping when post-delete verification still sees records.
  // 一轮验空仍有残留时，由调度器按当前清理间隔安排下一轮。
  Duration roundInterval(const ServiceConfig &config) const override { return config.purge().interval(); }

  // 外层等待结束后，检查本地终止标志、范围退避和目录保留期。
  bool shouldRunStep(const MaintainedTable &table, const ServiceConfig &config) const override {
    // 禁用、已移除、快照失效或现有范围全不可运行时都不发起本步。
    if (config.purge().interval() == 0_s || removed_ || staleDiscovery_ || !cleanup_.hasReadyRange()) {
      // 暂停该表并让调度器继续检查其他表。
      return false;
    }
    // kPurged 可直接续做，kDeleted 必须有非零的 UTC 微秒到期时间，恰好到期也可进入。
    return markedPurged_ || shouldPurgeTable(table.record, UtcTime::now());
  }

  // 消耗本步扫描预算，向调度器区分继续、结束一轮和需退避的失败。
  CoTryTask<RoundProgress> runStep(const MaintainedTable &table,
                                   const ServiceConfig &,
                                   const TableScanOptions &scan) override {
    // 以当前快照的名称定位目录键，以 UUID 限定实际删除对象。
    const auto &record = table.record;
    // Validate placement before marking purged or deleting: another cluster or chain table would look empty.
    // 先核对运行时集群与表布局，避免在错误位置验空后释放表名。
    auto layout = tableLayout(table);
    // 无法确认放置时，连不可恢复的目录标记也不能写。
    if (!layout) {
      // 使用本表 UUID 记录布局失败，便于区别数据删除错误。
      recordMaintenanceIssue(record.id, kPurgeWork, layout.error());
      // 保留现有清理进度并让外层按失败间隔重试。
      co_return makeError(std::move(layout.error()));
    }
    // 在可能改变表生命周期前检查服务停止请求。
    if (deps_.stop.load(std::memory_order_relaxed)) {
      // 返回中断，不把未执行的清理记作完成。
      co_return makeError(StatusCode::kInterrupted);
    }

    // 取得本次目录变更及事件记录使用的用户信息。
    const auto user = Client::makeUserInfo();
    // 标记与最终移除都通过当前运行时的目录存储执行。
    TableCatalog catalog(deps_.runtime.client().keyStore());
    // 尚未确认不可恢复状态时，必须先在目录端重新验证删除条件。
    if (!markedPurged_) {
      // 按名称重读并核对 UUID、状态和到期时间，以 ETag 条件写入清除标记。
      auto purged = co_await catalog.markPurged(record.name, record.id, user, catalogDeadline());
      // 标记失败时禁止进入物理删除，先区分目录变化与可重试错误。
      if (!purged) {
        // 保留原状态用于后续上报和错误返回。
        const auto code = purged.error().code();
        // 缺键或条件不符时旧快照已不足以授权清理，本轮直接收尾。
        if (code == StorageClientCode::kChunkNotFound || code == StatusCode::kInvalidArg) {
          // 目录键已不存在时，本维护器无需再尝试移除它。
          if (code == StorageClientCode::kChunkNotFound) {
            // 对这个 UUID 保留终止标志，普通快照刷新不会清除它。
            removed_ = true;
          }
          // 条件不符时既要等 refresh 解除暂停，也要等本轮结束后的清理间隔过去。
          staleDiscovery_ = true;
          // 丢弃旧范围和验空结果，防止条件改变后沿用旧进度。
          cleanup_ = {};
          XLOGF(INFO, "Purge table={} uuid={} skipped: {}", record.name, record.id, purged.error());
          // 返回轮次结束以停止本轮调度，此路径没有执行物理清理。
          co_return RoundProgress::kFinished;
        }
        // 其余标记错误记入本表的清理问题。
        recordMaintenanceIssue(record.id, kPurgeWork, purged.error());
        // 由维护循环安排重试，下一步仍须确认清除标记。
        co_return makeError(std::move(purged.error()));
      }
      // 标记已成功或原本就存在，本快照后续步骤可跳过重复写入。
      markedPurged_ = true;
    }

    // 每步只推进一个阶段，依次删除 HDD Blob、SSD 的 Pending、Meta 和 Candidate，再联合验空。
    auto done = co_await deps_.runtime.client().cleanupTable(record.id, *layout, scan, deps_.stop, cleanup_);
    // 范围任务失败前已完成的页仍计入进度，失败范围和外层表调度各自退避十秒。
    CO_RETURN_ON_ERROR(done);
    // 返回 false 表示尚有范围或阶段未完成，此时不能依据残留计数判空。
    if (!*done) {
      // 保留进度让下一次轮转续做，不启动轮次间隔。
      co_return RoundProgress::kInProgress;
    }

    // 返回 true 只说明验空阶段结束，各范围只查首页，计数能判有无残留，不能当作残留总量。
    if (cleanup_.remainingHddBlobs != 0 || cleanup_.remainingSsdChunks != 0) {
      // 清空本轮进度前把已确认的删除量转存到维护器，供最终移除事件使用。
      hddBlobsRemoved_ += cleanup_.hddBlobsRemoved;
      // 分开累计已删 SSD 记录，避免将验空发现的残留算作删除量。
      ssdChunksRemoved_ += cleanup_.ssdChunksRemoved;
      XLOGF(WARN,
            "Purge table={} uuid={} incomplete; remaining hdd_blobs={} ssd_records={}",
            record.name,
            record.id,
            cleanup_.remainingHddBlobs,
            cleanup_.remainingSsdChunks);
      // 将残留上报为清理问题，即使各个删除请求本身都成功。
      recordMaintenanceIssue(record.id,
                             kPurgeWork,
                             Status(StatusCode::kIOError, "Purged table still has remaining data"));
      // 从 HDD 删除阶段重新开始，覆盖验空时新发现的对象。
      cleanup_ = {};
      // 结束本轮并等待清理间隔，目录仍为不可恢复状态。
      co_return RoundProgress::kFinished;
    }

    // 两侧都验空后再次检查停止请求，避免停机时再发目录变更。
    if (deps_.stop.load(std::memory_order_relaxed)) {
      // 保留已验空进度，目录中的清除标记允许后续服务接手。
      co_return makeError(StatusCode::kInterrupted);
    }
    // 删除本进程缓冲中尚未取走的该表统计增量，不会撤销在途合并。
    deps_.journal.discard(record.id);
    // 合并先前残留轮次和最终一轮的 HDD 删除量。
    const uint64_t totalHddRemoved = hddBlobsRemoved_ + cleanup_.hddBlobsRemoved;
    // 同样计算本维护器存续期间累计的 SSD 删除量。
    const uint64_t totalSsdRemoved = ssdChunksRemoved_ + cleanup_.ssdChunksRemoved;
    // 目录重读并核对 UUID 和 kPurged，按 ETag 删表名键成功后才尝试追加事件、清理统计和排查进度。
    auto removed =
        co_await catalog.removePurged(record.name,
                                      record.id,
                                      {.hddBlobsRemoved = totalHddRemoved, .ssdRecordsRemoved = totalSsdRemoved},
                                      user,
                                      catalogDeadline());
    // 缺键视作移除目标已达成，其他错误仍需区分条件失效与暂时失败。
    if (!removed && removed.error().code() != StorageClientCode::kChunkNotFound) {
      // 记录目录移除失败，此时物理删除已执行且不会回滚。
      recordMaintenanceIssue(record.id, kPurgeWork, removed.error());
      // UUID 或状态不再符合要求时不能凭旧验空结果继续删目录。
      if (removed.error().code() == StatusCode::kInvalidArg) {
        // 等下一份快照重新确认这张表是否仍归清理循环负责。
        staleDiscovery_ = true;
        // 撤销本地对清除标记的信任，避免绕过新状态检查。
        markedPurged_ = false;
        // 旧验空结论随之失效，再执行时需要重新扫描。
        cleanup_ = {};
        XLOGF(WARN, "Purge table={} uuid={} did not remove Catalog entry: {}", record.name, record.id, removed.error());
        // 本轮到此结束，保留目录项供后续发现判断。
        co_return RoundProgress::kFinished;
      }
      // 其他失败保留 kDone，重试时 cleanupTable 直接返回 true，不重新列举两侧数据。
      co_return makeError(std::move(removed.error()));
    }
    XLOGF(INFO,
          "Purge table={} uuid={} hdd_blobs_removed={} ssd_records_removed={}",
          record.name,
          record.id,
          totalHddRemoved,
          totalSsdRemoved);
    // 表名键删除成功或已缺失就停止调度，辅助记录清理失败只告警，不在这里重试。
    removed_ = true;
    // 释放本轮清理状态，后续目录刷新会淘汰已消失的表。
    cleanup_ = {};
    // 通知调度器本轮结束，是否再运行还受本地终止标志限制。
    co_return RoundProgress::kFinished;
  }

 private:
  // 当前快照或本地条件写已确认表不可恢复，允许执行数据删除。
  bool markedPurged_ = false;
  // 目录项已移除或确认缺失，在该维护器存续期间不再调度。
  bool removed_ = false;
  // 目录条件失效时阻止重复使用旧快照，由 refresh 解除。
  bool staleDiscovery_ = false;
  // 仅累计验空有残留的轮次中已确认删除的 HDD 对象数，维护器销毁后不延续。
  uint64_t hddBlobsRemoved_ = 0;
  // 验空仍有残留的各轮已删除的 SSD 记录总数。
  uint64_t ssdChunksRemoved_ = 0;
  // 单轮跨步保存阶段、分链游标、重试时间、删除量与验空结果。
  TableCleanup cleanup_;
};

}  // namespace hf3fs::blob_kv::maintenance
