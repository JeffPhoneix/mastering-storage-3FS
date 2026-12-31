#pragma once

#include <algorithm>
#include <atomic>
#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <folly/experimental/coro/Sleep.h>
#include <functional>
#include <memory>
#include <span>

#include "client/blob_kv/Metrics.h"
#include "client/blob_kv/internal/Runtime.h"
#include "client/blob_kv/maintenance/ReclaimQueue.h"
#include "client/blob_kv/maintenance/ServiceSchedule.h"
#include "client/blob_kv/maintenance/StatsJournal.h"
#include "client/blob_kv/maintenance/TableDirectory.h"

namespace hf3fs::blob_kv::maintenance {

// A maintenance loop goes over every table of the directory: one step of one table at a time, in turn, under a
// configuration snapshot taken for that step. The loop owns the waits: a failed step makes the table wait
// kRetryInterval, a finished round the maintainer's roundInterval. What the loops differ in is a TableMaintainer, one
// per table, holding what its loop remembers of the table between steps.

// What maintainers use besides the table and the step's configuration; all of it outlives the loops.
// 逐表维护器复制这组引用，实际对象由服务入口持有至后台任务全部结束。
struct MaintainerDeps {
  // 提供客户端、表布局校验和可热更新的维护配置。
  internal::Runtime &runtime;
  // 各循环通过按表记录的时间判断空闲、延后和统计重扫。
  TableActivity &activity;
  // 暂存已生效操作的统计变化，整步报错也可能产生增量。
  StatsJournalBuffer &journal;  // Takes the passes' stats journal changes, also from failed passes.
  // 由信号处理器置位，传给底层扫描以便在步骤内部响应停机。
  const std::atomic<bool> &stop;
  // 扫描写入到期提示，快速回收协程从同一队列按表取出。
  ReclaimQueue &reclaimQueue;  // Fast-reclaim hint queue owned by the service.
};

// Where a maintainer's round over a table stands after a step.
// 进行中允许下次轮转接续，完成则由调度器记下轮间等待起点。
enum class RoundProgress { kInProgress, kFinished };

// One loop's progress on one table. Created when the table enters the directory, dropped when it leaves.
// 一个实例只服务一个循环中的一张表，跨步骤保留派生类的进度。
class TableMaintainer {
 public:
  // 构造时绑定服务共享资源，不持有会被目录刷新替换的表记录。
  explicit TableMaintainer(const MaintainerDeps &deps)
      : deps_(deps) {}
  // 表退出目录时通过基类指针释放具体维护器及其游标。
  virtual ~TableMaintainer() = default;

  // The directory read the table again (and after creation): its mode or stored statistics may have changed.
  // 新目录发布后通知维护器，默认保留原有进度，不额外读取目录。
  virtual void refresh(const MaintainedTable &) {}
  // The wait after a finished round. Zero: none, and shouldRunStep alone decides from what the maintainer stores
  // (Stats, leak sweeps).
  // 返回整轮结束后的等待时间，零值把时机交给具体任务自行判断。
  virtual Duration roundInterval(const ServiceConfig &config) const = 0;
  // Asked only once the loop's own waits have passed (kRetryInterval after a failure, roundInterval after a round):
  // whether this table has anything to do now. Each loop decides from what only it knows, e.g. Candidate, Reclaim and
  // Compaction skip an idle table, Stats and leak sweeps check their stored records. A table whose statistics record
  // was never read (TableMode::kUnknown) is not known to have a stats journal yet: only Pending runs on it.
  // 调度器确认时间条件满足后，才询问表模式、活动和游标是否允许执行。
  virtual bool shouldRunStep(const MaintainedTable &table, const ServiceConfig &config) const = 0;
  // One bounded step under `config`, this step's snapshot; `scan` holds the pages, the loop's concurrency and the
  // deadline shared by the whole step. The maintainer closes a finished round itself (reports it, starts the next from
  // the beginning) before returning kFinished. A failure makes the table wait kRetryInterval; its progress is kept.
  // 在本步配置和扫描预算下推进表，错误与成功但未扫完分开返回。
  virtual CoTryTask<RoundProgress> runStep(const MaintainedTable &table,
                                           const ServiceConfig &config,
                                           const TableScanOptions &scan) = 0;

 protected:
  // 由当前目录记录生成客户端可用的链布局和记录大小限制。
  Result<TableConfig> tableLayout(const MaintainedTable &table) const {
    // 运行时检查表特性、集群归属和客户端能力，不匹配时拒绝访问。
    return deps_.runtime.tableConfig(table.record);
  }

  // Runs a Pending/Candidate/Reclaim pass on `cursors`. Stats journal deltas (including from failed passes) wait for
  // the next merge. Wakes loops sleeping on this table if Candidates were (or may have been) written.
  // 共用候选维护入口，调用者以模式决定列举 Pending 还是候选区间。
  CoTryTask<CandidatePassResult> runPass(const MaintainedTable &table,
                                         const TableConfig &layout,
                                         const CandidatePassOptions &options,
                                         std::span<ChainScanCursor> cursors) {
    // 复制调用方选项，只在本步调整是否收集快速回收提示。
    CandidatePassOptions passOptions = options;
    // 读取当前有效点查预算，没有消费者时省去构造提示。
    passOptions.collectReclaimHints = fastReclaimConcurrency(deps_.runtime.maintenanceConfig()) > 0;
    // 用独立输出参数接收部分成功的计数，即使结果为错误也能取得。
    TableStatsDelta journalDelta;
    // 等待客户端在指定布局下推进借来的链游标，期间维护器仍持有游标。
    auto result = co_await deps_.runtime.client()
                      .maintainCandidates(table.record.id, layout, passOptions, deps_.stop, cursors, journalDelta);
    // 先收下已经发生的变化，再检查整步结果，避免错误掩盖先前成功的写入。
    deps_.journal.add(table.record, journalDelta);
    // 即使整步报错或存在跳过项，先前写入也可能已生效，不能继续按旧记录跳过。
    if (mayHaveWrittenCandidates(result)) {
      // 在共享活动表记录可能写入的时间，其他循环下次调度时复查。
      deps_.activity.noteCandidates(table.record.id);
    }
    // 失败时交还错误让本表退避，无法从失败结果提取回收提示。
    CO_RETURN_ON_ERROR(result);
    // 成功后转交提示并清空结果中的列表，再让调用者累加整轮数据。
    enqueueReclaimHints(table.record.id, &result->reclaimHints);
    XLOGF_IF(INFO,
             result->scanned || result->skipped || result->blobsRemoved,
             "Candidate table={} work={} scanned={} updated={} pending_finished={} missing={} deferred={} skipped={} "
             "blobs_removed={}",
             table.record.name,
             options.workName(),
             result->scanned,
             result->updated,
             result->pendingFinished,
             result->missing,
             result->deferred,
             result->skipped,
             result->blobsRemoved);
    // 返回扫描和积压计数，具体维护器据此更新本轮状态。
    co_return result;
  }

  // Runs a Compaction or HDD inventory pass on `cursors`. Stats journal deltas wait for the next merge; wakes loops
  // sleeping on this table if Candidates were (or may have been) written.
  // 压缩和泄漏扫描共用此入口，源类型决定游标对应候选链还是 HDD 链。
  CoTryTask<CompactionResult> runPass(const MaintainedTable &table,
                                      const TableConfig &layout,
                                      const CompactionOptions &options,
                                      std::span<ChainScanCursor> cursors) {
    // 在局部副本设置提示收集策略，保留调用者的源选择和尾部窗口。
    CompactionOptions passOptions = options;
    // 仅在当前配置为快速回收分配了槽时请求生成提示。
    passOptions.collectReclaimHints = fastReclaimConcurrency(deps_.runtime.maintenanceConfig()) > 0;
    // 单独接收发布或退役已造成的变化，不依赖整步成功。
    TableStatsDelta journalDelta;
    // 等待客户端完成本步读源、打包或盘点，停止标志传到内部检查点。
    auto result = co_await deps_.runtime.client()
                      .compactTable(table.record.id, layout, passOptions, deps_.stop, cursors, journalDelta);
    // 即使部分发布后失败也把已产生的增量送入下次合并。
    deps_.journal.add(table.record, journalDelta);
    // 压缩可能改写候选位图，局部错误也不能证明没有写入。
    if (mayHaveWrittenCandidates(result)) {
      // 更新该表的活动时间和候选写入时间，供空轮与延后轮判断使用。
      deps_.activity.noteCandidates(table.record.id);
    }
    // 整步失败时不读取结果中的尾部或提示，错误交给调度器。
    CO_RETURN_ON_ERROR(result);
    // 将本步新产生的回收提示交给按到期时间消费的队列。
    enqueueReclaimHints(table.record.id, &result->reclaimHints);
    // 剩余结果包含未完成窗口的源编号，压缩器据此接续。
    co_return result;
  }

  // 固定依赖关系，引用指向的共享缓冲和活动记录仍会改变。
  const MaintainerDeps deps_;

 private:
  // Transfers per-step hints into the bounded service queue and clears them from the step result so round totals
  // (`CandidateMaintainer::totals_ += *result`) never retain unbounded hints in memory.
  // 在结果离开单步范围前转移提示，避免逐轮累计占用无界内存。
  void enqueueReclaimHints(Uuid table, std::vector<ReclaimCandidateHint> *hints) {
    // 异步扫描期间可能停用快速回收，入队前再次核对有效并发。
    if (!hints->empty() && fastReclaimConcurrency(deps_.runtime.maintenanceConfig()) > 0) {
      // 按零引用起点加读者宽限期计算到期时间，队列满时靠全表扫描补查。
      deps_.reclaimQueue.push(table, *hints, kCandidateReclaimGrace);
    }
    // 无论是否入队都清空本步列表，持久化候选仍可被重新发现。
    hints->clear();
  }

  // Whether a pass wrote Candidates (`updated > 0`), or failed mid-way after possibly writing some:
  // - `!result`: whole pass aborted (e.g. timeout/stop) after earlier chunks may have persisted Candidate updates;
  // - `skipped > 0`: in sliced multi-chain scans, a chain failing on a later page records `++skipped` and drops its
  //   earlier pages' `updated` count; a chunk failing after persisting an observation also records `skipped`.
  // 候选步骤只要无法排除已写入，就要撤销基于旧记录的等待。
  static bool mayHaveWrittenCandidates(const Result<CandidatePassResult> &result) {
    // 整步错误、明确更新和跳过部分工作都可能伴随持久化变化。
    return !result || result->updated > 0 || result->skipped > 0;
  }

  // 压缩结果用候选更新数和局部错误数判断是否需要唤起重查。
  static bool mayHaveWrittenCandidates(const Result<CompactionResult> &result) {
    // 整步失败也可能发生在部分源块已退役之后。
    return !result || result->candidatesUpdated > 0 || result->errors > 0;
  }
};

// 工厂每次为新表生成独占的维护器，不能跨表共用游标。
using MaintainerFactory = std::function<std::unique_ptr<TableMaintainer>()>;

// 将本步配置和该循环分得的并发转换为客户端扫描参数。
inline TableScanOptions stepScanOptions(const internal::Runtime &runtime,
                                        const ServiceConfig &config,
                                        uint32_t concurrency) {
  // A step is one bounded operation, including source reads, packing and all publications. Only tail source IDs, not
  // old KeyRecords or buffers, cross steps.
  // 本步只生成一份预算，具体扫描在开始时据此计算期限。
  return TableScanOptions{
      // 单页记录数限制单次列举返回的规模。
      .pageSize = config.page_size(),
      // 使用已拆分的并发份额，避免检查和回收各占满总预算。
      .chainConcurrency = concurrency,
      // 换算为微秒后取服务预算与客户端最大超时中的较小值。
      .timeoutUs = std::min(uint64_t(config.batch_timeout().asUs().count()), runtime.config().max_timeout_us()),
      // 限制每条链单步可读页数，候选维护器稍后可覆盖。
      .pagesPerChain = config.pages_per_chain(),
  };
}

// 检查较新目录是否仍包含本轮准备处理的表。
inline bool maintains(const DiscoveredTables &tables, Uuid table) {
  // 扫到首个匹配记录即可结束，目录为空时自然返回否。
  return std::any_of(tables.tables.begin(), tables.tables.end(), [&](const auto &maintained) {
    // 按 UUID 判断，不能把同名重建的表当成旧表继续处理。
    return maintained.record.id == table;
  });
}

// Discovers the tables from the directory, goes through them in turn with one step each, and sleeps when no table is
// ready. Each table's maintainer comes from `newMaintainer`.
// 每个工作类型独占一个轮转协程，串行等待各表的一步，步内可并行扫描。
inline CoTask<void> runMaintenanceLoop(const MaintainerDeps &deps,
                                       const TableDirectory &directory,
                                       MaintenanceLoop loop,
                                       MaintainerFactory newMaintainer) {
  // 从服务借用运行时，循环内按需取得最新配置。
  auto &runtime = deps.runtime;
  // 与主线程共用退出标志，不用它同步目录内容。
  const auto &stop = deps.stop;
  // 一个调度条目把可替换的目录视图和跨刷新保留的本地进度分开。
  struct ScheduledTable {
    // 指针借用当前共享快照的元素，每次换快照都重新绑定。
    const MaintainedTable *maintained = nullptr;  // In `discovered`.
    // 每个循环按表单独退避，一张表失败不延迟其他表。
    TableWaits waits;
    // 独占具体任务的进度，离开目录时随条目一起释放。
    std::unique_ptr<TableMaintainer> maintainer;
  };
  // 只有当前协程修改调度表，其他循环通过共享依赖交换活动信息。
  folly::F14FastMap<Uuid, ScheduledTable> scheduled;
  // 持有不可变目录的共享所有权，让表指针在异步等待期间保持有效。
  std::shared_ptr<const DiscoveredTables> discovered;
  // 保存上次调度值，只在配置改变时再次报告。
  std::optional<LoopSchedule> previousSchedule;
  // 每次短暂读取目录的共享指针，不把目录读锁带到扫描中。
  const auto readDirectory = [&] {
    // 清理只看删除及已标记清理的表，其他循环只看活动表。
    return loop == MaintenanceLoop::kPurge ? directory.purgableTables() : directory.tables();
  };
  // 轮转前和决定是否休眠时使用相同的就绪条件。
  const auto readyForStep = [&](const ScheduledTable &table, const ServiceConfig &config) {
    // 用最新轮间隔检查本表退避和上轮完成时间。
    return table.waits.ready(SteadyClock::now(), table.maintainer->roundInterval(config)) &&
           // 时间允许后才调用具体维护器检查模式、活动或剩余范围。
           table.maintainer->shouldRunStep(*table.maintained, config);
  };
  // 每次准备新一轮表遍历前检查停止请求。
  while (!stop.load(std::memory_order_relaxed)) {
    // 固定本次遍历开始时的表名列表，后面逐步检查它是否变化。
    const auto config = runtime.maintenanceConfig().clone();
    // 根据循环类型取得开关、间隔和本次并发份额。
    const LoopSchedule schedule = loopSchedule(config, loop);
    // 首次调度或配置变化时记录新值，避免空闲轮询反复打印。
    if (!previousSchedule || *previousSchedule != schedule) {
      XLOGF(INFO,
            "Maintenance schedule: work={} concurrency={} interval={} enabled={}",
            schedule.name,
            schedule.concurrency,
            schedule.interval,
            schedule.enabled());
      // 保存已报告的值，下一轮按字段比较。
      previousSchedule = schedule;
    }
    // 获取最新共享快照，首次发现未完成时可能为空。
    const auto latest = readDirectory();
    // Wait for a fresh discovery of the current allowlist.
    // 停用、未发现、名单不符或快照超龄时都不能按旧目录派发。
    if (!schedule.enabled() || !latest || latest->requested != config.tables() || !latest->fresh(SteadyClock::now())) {
      // 短暂挂起等待配置或目录更新，不占用执行器线程。
      co_await folly::coro::sleep(kScheduleInterval);
      // 重新从配置读取开始，不能沿用休眠前的判断。
      continue;
    }
    // 目录发布了新对象才重建指针关系，原表的进度按 UUID 复用。
    if (latest != discovered) {
      // 接管新快照，完成下方重新绑定和清理前不解引用旧指针。
      discovered = latest;
      // 收集当前 UUID，供下一遍移除消失的表。
      folly::F14FastSet<Uuid> present;
      // 每个目录条目都要刷新，即使表名和 UUID 没变。
      for (const auto &table : discovered->tables) {
        // 标记本次仍归该循环维护的表。
        present.insert(table.record.id);
        // 已存在时原地保留等待和未完成的扫描进度。
        auto [it, inserted] = scheduled.try_emplace(table.record.id);
        // 后续同时更新新建和复用的调度条目。
        auto &scheduledTable = it->second;
        // 只有首次见到该 UUID 时才分配维护器。
        if (inserted) scheduledTable.maintainer = newMaintainer();
        // 改指向新快照中的表记录，下一步采用刷新后的布局和模式。
        scheduledTable.maintained = &table;
        // 让统计扫描器等同步目录中的记录或生命周期状态。
        scheduledTable.maintainer->refresh(table);
      }
      // 遍历旧调度表，清除本次目录未再列出的表。
      for (auto it = scheduled.begin(); it != scheduled.end();) {
        // 不在新快照内的条目不能再使用原来的表指针。
        if (!present.contains(it->first))
          // 删除时释放该表进度，并接住下一个有效迭代位置。
          it = scheduled.erase(it);
        // 表仍存在时保留刚刚刷新过的维护器。
        else
          // 只有未删除的分支需要显式前进。
          ++it;
      }
    }
    // One cycle over the tables: its length is how long a ready table can wait for its turn.
    // 计时覆盖所有表的本次轮转，用于衡量就绪表等待下一次机会的耗时。
    const auto cycleStartedAt = SteadyClock::now();
    // 记录实际执行的步骤数，过滤空转周期。
    size_t steps = 0;
    // 中途因配置或目录失效退出时不报告完整轮转耗时。
    bool cycleComplete = true;
    // 每张表本轮最多执行一步，避免单个大表连续占用循环。
    for (auto &[id, table] : scheduled) {
      // 表与表之间响应停止请求，不再开启下一步。
      if (stop.load(std::memory_order_relaxed)) co_return;
      // 上一张表可能耗时较长，派发前重新冻结配置。
      const auto stepConfig = runtime.maintenanceConfig().clone();
      // 用同一快照决定是否仍启用以及本步可用并发。
      const LoopSchedule stepSchedule = loopSchedule(stepConfig, loop);
      // Rediscover before scheduling another table after an allowlist change.
      // 名单变化或循环停用时停止遍历，下一轮重新匹配目录。
      if (stepConfig.tables() != config.tables() || !stepSchedule.enabled()) {
        // 标明尚未遍历全部调度条目。
        cycleComplete = false;
        // 退出当前遍历，保留已有表的进度。
        break;
      }
      // 本表仍在等待或没有工作时直接给下一张表机会。
      if (!readyForStep(table, stepConfig)) continue;
      // A cycle over many tables can be long: stop if the Catalog snapshot expired, and skip a table that a newer
      // discovery no longer maintains (archived or deleted since).
      // 就绪检查后再次读取目录，避免长轮转继续使用已撤下的表。
      const auto current = readDirectory();
      // 没有有效快照时暂停余下所有表的派发。
      if (!current || !current->fresh(SteadyClock::now())) {
        // 目录超龄导致本次耗时不能代表完整轮转。
        cycleComplete = false;
        // 返回外层重新等待可用目录。
        break;
      }
      // 新目录仅用于复查成员资格，仍在列的表本步沿用已持有的记录。
      if (current != discovered && !maintains(*current, id)) continue;
      // 消费已到期的等待条件，进行中的轮次不再受旧轮间隔影响。
      table.waits.startStep();
      // 将本步页数、超时和循环并发绑定到同一组扫描参数。
      const auto scan = stepScanOptions(runtime, stepConfig, stepSchedule.concurrency);
      // 用具体工作类型区分同一调度器上报的步骤指标。
      const auto metricTags = monitor::instanceTagSet(std::string(stepSchedule.metric));
      // 单步计时从实际调用前开始，排除等待表就绪的时间。
      const auto stepStartedAt = SteadyClock::now();
      // 等本表维护器返回后才轮到下一张表，快照和扫描参数跨挂起保活。
      auto result = co_await table.maintainer->runStep(*table.maintained, stepConfig, scan);
      // 成功与失败步骤都计入耗时。
      maintenance_step_latency.addSample(SteadyClock::now() - stepStartedAt, metricTags);
      // 失败也实际占用了轮转时间，计入已执行步数。
      ++steps;
      // 整步错误只推迟本表，不销毁维护器已有的游标。
      if (!result) {
        // 将错误码附到当前循环的失败计数，区分中断和存储错误。
        maintenance_step_failures.addSample(
            1,
            metricTags.newTagSet(monitor::TagKey::kStatusCode, StatusCode::toString(result.error().code())));
        XLOGF(ERR,
              "Maintenance table={} work={} failed: {}",
              table.maintained->record.name,
              stepSchedule.name,
              result.error());
        // 从失败返回时刻起等待十秒，其他表仍可继续。
        table.waits.retryAfter = SteadyClock::now() + kRetryInterval;
      // 只有明确完成才进入轮间等待，进行中不设额外延迟。
      } else if (*result == RoundProgress::kFinished) {
        // 记录结束时刻而非固定下次时间，后续可按热更新间隔重算。
        table.waits.roundFinishedAt = SteadyClock::now();
      }
    }
    // 仅完整遍历且实际执行过步骤时才报告轮转耗时。
    if (cycleComplete && steps) {
      maintenance_cycle_latency.addSample(SteadyClock::now() - cycleStartedAt,
                                          monitor::instanceTagSet(std::string(schedule.metric)));
    }
    // A step is a fairness/checkpoint boundary, not a throttle between pages.
    // 遍历结束后重新读取配置，决定能否立即接续下一步。
    const auto nextConfig = runtime.maintenanceConfig().clone();
    // 循环已停用时无需再逐表探测。
    const bool ready = loopSchedule(nextConfig, loop).enabled() &&
                       // 任一表可继续就立即进入下一次轮转。
                       std::any_of(scheduled.begin(), scheduled.end(), [&](const auto &idAndTable) {
                         // 此处只试探就绪状态，不提前消费等待或推进游标。
                         return readyForStep(idAndTable.second, nextConfig);
                       });
    // 全部不可运行时才短睡，醒来后重新检查目录和配置。
    if (!ready) co_await folly::coro::sleep(kScheduleInterval);
  }
}

}  // namespace hf3fs::blob_kv::maintenance
