#pragma once

#include <atomic>
#include <folly/Synchronized.h>
#include <folly/container/F14Map.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/Sleep.h>
#include <functional>
#include <utility>
#include <vector>

#include "client/blob_kv/Metrics.h"
#include "client/blob_kv/TableStats.h"
#include "client/blob_kv/internal/Runtime.h"
#include "client/blob_kv/maintenance/ServiceSchedule.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Uuid.h"

namespace hf3fs::blob_kv::maintenance {

// The service's stats journal changes per table, held in memory between merges into the stored statistics. Passes
// add their changes; run() merges them all once every kJournalMergeInterval, and mergeAtExit() once more after the
// loops stopped. A table whose merge fails keeps its changes for the next merge, so a CAS conflict on a busy table
// delays changes instead of losing them.
// 服务按表暂存维护产生的统计增量，周期合并和退出合并共用这份缓冲。
class StatsJournalBuffer {
 public:
  // 回调按表 UUID 接收特性和增量引用，返回值决定本批是否需要回填。
  using Merge = std::function<CoTryTask<void>(Uuid, const TableFeatures &, const TableStatsDelta &)>;

  // 接管合并函数，调用方须让其引用的运行时活到最后一次合并结束。
  explicit StatsJournalBuffer(Merge merge)
      : merge_(std::move(merge)) {}

  // 即使扫描最终失败，已完成操作产生的增量仍可按表追加。
  void add(const TableRecord &table, const TableStatsDelta &delta) {
    // 没有计数变化时无需争用写锁。
    if (delta.empty()) {
      // 不为零增量建立待合并条目。
      return;
    }
    // 持写锁把定位表、合并特性和累加计数放在一起，避免与取批或丢弃交错。
    auto pending = pending_.wlock();
    // 用 UUID 隔离同名重建的表，首次追加时创建空条目。
    auto &entry = (*pending)[table.id];
    // 保留各步见过的特性，启用内联后合并时需排除键数和逻辑字节变化。
    entry.features |= table.features;
    // 同一张表的多次变化累积到下次取批，离开作用域释放写锁。
    entry.delta += delta;
  }

  // A scan of this process replaced the table's counts. They already include what the held changes add, which
  // happened before the scan completed: merging them as well would count them twice.
  // 扫描更新成功后在锁内删除仍待发的增量，已取走的在途批次不受影响。
  void discard(Uuid table) { pending_.wlock()->erase(table); }

  // Merges every table's changes, kCatalogConcurrency tables at a time, and returns how many tables failed. A failed
  // table keeps its changes, together with any added meanwhile, for the next call.
  // 一次取走当前所有表，等待合并结果后只把失败项加回。
  CoTask<size_t> mergeAll() {
    // 本地批次持有回调借用的特性和增量，直到全部协程返回。
    std::vector<std::pair<Uuid, PendingEntry>> taken;
    {
      // 与追加和丢弃共用写锁，复制与清空之间不能插入新变化。
      auto pending = pending_.wlock();
      // 按当前遍历次序保存 UUID，后面用任务下标对应回原表。
      taken.assign(pending->begin(), pending->end());
      // 清空后立即离开锁作用域，远端写入期间新变化可进入下一批。
      pending->clear();
    }
    // 空批次不创建协程，也不再获取回填锁。
    if (taken.empty()) {
      // 返回的是失败表数，空批次自然为零。
      co_return 0;
    }
    // 每张表独立提交，单表写冲突不要求重做其他表。
    std::vector<CoTryTask<void>> tasks;
    // 按取出的表数预留任务位置。
    tasks.reserve(taken.size());
    // 遍历稳定的本地批次，保持任务和结果下标一致。
    for (const auto &[table, entry] : taken) {
      // 先构造借用本批数据的协程，实际并发由下方窗口限制。
      tasks.push_back(merge_(table, entry.features, entry.delta));
    }
    // A merge that throws (cancelled at shutdown) keeps its changes like one that fails.
    // 锁外等待所有结果，单个任务取消也能按下标找回未合并数据。
    auto merged = co_await folly::coro::collectAllTryWindowed(std::move(tasks), kCatalogConcurrency);
    // 单独统计需要重试的表数，供退出流程判断是否有丢失。
    size_t failed = 0;
    // 重新加写锁后读取最新缓冲，期间其他循环可能已追加同表增量。
    auto pending = pending_.wlock();
    // 按输入顺序逐项检查协程和业务结果。
    for (size_t i = 0; i < taken.size(); ++i) {
      // 只有协程正常返回且内部合并成功才算完成。
      if (merged[i].hasValue() && merged[i].value()) {
        // 成功项不回填，避免下轮再次累加。
        continue;
      }
      // 按原表找到等待期间形成的新条目，没有则重建。
      auto &entry = (*pending)[taken[i].first];
      // 合并两批特性，不能用早先快照覆盖新启用的内联标记。
      entry.features |= taken[i].second.features;
      // 把失败批次加到新变化上，保留两次取批之间的写入。
      entry.delta += taken[i].second.delta;
      // 每个失败表只计一次，与增量涉及的键数无关。
      ++failed;
    }
    // 返回后释放写锁，周期任务下一轮会重新取出失败项。
    co_return failed;
  }

  // Merges once every kJournalMergeInterval until `stop`.
  // 后台合并器定期检查共享停止标志，退出补写由主线程另行发起。
  CoTask<void> run(const std::atomic<bool> &stop) {
    // 启动后先留一个周期给各维护循环积累变化。
    auto next = SteadyClock::now() + kJournalMergeInterval;
    // 停止标志只控制是否继续循环，不能代替等待在途合并。
    while (!stop.load(std::memory_order_relaxed)) {
      // 尚未到期时短睡，避免整分钟都不检查停止请求。
      if (SteadyClock::now() < next) {
        // 挂起当前协程，让执行器继续调度扫描任务。
        co_await folly::coro::sleep(kScheduleInterval);
        // 醒来后先检查停止标志再判断时间。
        continue;
      }
      // 等待本批回填完成，失败项留到下个周期。
      co_await mergeAll();
      // 从完成时刻重新计时，慢批次不会触发连续补跑。
      next = SteadyClock::now() + kJournalMergeInterval;
    }
  }

  // The last merge, once the loops stopped adding changes. What fails then is lost.
  // 等后台生产者停止后，主线程只再尝试合并一次。
  CoTask<void> mergeAtExit() {
    // 此次失败虽已回填，进程退出后内存增量仍会丢失，只能靠后续扫描校准。
    if (const auto failed = co_await mergeAll()) {
      XLOGF(WARN, "Stats journal changes of {} tables are lost at exit; the next scans correct their counts", failed);
    }
  }

 private:
  // 一个待发条目汇集同一 UUID 自上次取批以来的变化。
  struct PendingEntry {
    // 记录影响增量解释方式的表特性并集。
    TableFeatures features;
    // 保存键数、逻辑字节和 HDD 数量及容量的有符号变化。
    TableStatsDelta delta;
  };

  // 回调固定不变，周期任务和退出路径使用相同的写入规则。
  const Merge merge_;
  // 写锁保护整张待发映射，不覆盖已取出批次的异步 Catalog 操作。
  folly::Synchronized<folly::F14FastMap<Uuid, PendingEntry>> pending_;
};

// Merges a table's changes into its stored statistics through the Catalog. A failure is a `stats` issue.
// 为服务构造按表合并的回调，复用运行时中的键存储客户端。
inline StatsJournalBuffer::Merge catalogStatsMerge(internal::Runtime &runtime) {
  // 闭包借用运行时，特性和增量引用由调用方的批次保活。
  return [&runtime](Uuid table, const TableFeatures &features, const TableStatsDelta &delta) -> CoTryTask<void> {
    // 通过 KeyStore 访问按 UUID 寻址的统计记录。
    TableCatalog catalog(runtime.client().keyStore());
    // 用独立期限读改写统计，写冲突最多尝试三次，无日志或缺记录时直接成功。
    auto merged = co_await catalog.mergeStats(table, features, delta, Client::makeUserInfo(), catalogDeadline());
    // 最终失败先按表记录问题，再交给缓冲决定回填。
    if (!merged) {
      // 使用统计工作类别归集错误，不改变合并结果。
      recordMaintenanceIssue(table, "stats", merged.error());
      XLOGF(WARN,
            "Stats journal merge failed, keeping the changes for the next one: table={} error={}",
            table,
            merged.error());
    }
    // 透传成功或错误，不能因已告警就让缓冲丢弃失败项。
    co_return merged;
  };
}

}  // namespace hf3fs::blob_kv::maintenance
