#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <folly/Synchronized.h>
#include <folly/container/F14Set.h>
#include <folly/experimental/coro/Sleep.h>
#include <map>
#include <optional>
#include <span>
#include <vector>

#include "client/blob_kv/CandidateMaintenance.h"
#include "client/blob_kv/Metrics.h"
#include "client/blob_kv/maintenance/ServiceSchedule.h"
#include "client/blob_kv/maintenance/StatsJournal.h"
#include "client/blob_kv/maintenance/TableDirectory.h"
#include "common/utils/Duration.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"

namespace hf3fs::blob_kv::maintenance {

// 服务默认允许所有表合计排队一百万条提示，实际节点随投递分配。
inline constexpr size_t kDefaultReclaimQueueCapacity = 1'000'000;
// 没有可用目录、并发预算或到期批次时，快速回收协程等待十秒再检查。
inline constexpr auto kFastReclaimPollInterval = std::chrono::seconds(10);

// 单条提示只保留重新点读所需的键和最早尝试时间。
struct ReclaimQueueEntry {
  // 指向 SSD 上的 Candidate 记录，不能直接当作 HDD Blob 的删除地址。
  ChunkId candidateId;
  // UTC 微秒到期时间由零引用起点加读者宽限期得到，入队时覆盖默认零值。
  uint64_t readyAtUs = 0;  // UTC microseconds: unreferencedSinceUs + reclaimGrace.
};

// 出队结果只含一张表的键，整批共用该表的布局和回收规则。
struct ReclaimTableBatch {
  // 按表 UUID 匹配目录，避免表名重用后处理旧表的提示。
  Uuid table;
  // 保存从队首移出的键，等待客户端逐个复核当前记录。
  std::vector<ChunkId> candidateIds;
};

// Bounded per-table in-memory FIFO hint queue of Candidates that transitioned to fullyRetired / zeroObserved inside
// this process. Candidate records in KeyStore remain the single source of truth:
// - FastReclaim pops one table's due batch at a time (round-robin across tables) and calls `Client::reclaimCandidates`
//   (point read + ETag CAS delete), so stale or concurrently reclaimed hints are harmless (multi-instance safe).
// - Process restarts, CLI transitions, and queue-full drops are caught by the periodic full Reclaim sweep.
// 多个维护循环向本进程的有界队列投递提示，快速回收循环按表轮转消费。
class ReclaimQueue {
 public:
  // 上限按提示条数跨表共享，设为零时每次投递都会被计为丢弃。
  explicit ReclaimQueue(size_t maxEntries)
      : maxEntries_(maxEntries) {}

  // 从调用方借用本步提示，按表复制入队，返回后调用方即可清空原列表。
  void push(Uuid table, std::span<const ReclaimCandidateHint> hints, Duration grace) {
    // 没有新提示时无需竞争队列写锁。
    if (hints.empty()) {
      // 直接返回也避免为该表创建空队列。
      return;
    }
    // 把宽限期转换到与零引用时间戳相同的微秒单位。
    const auto graceUs = static_cast<uint64_t>(grace.asUs().count());
    // 本次因容量不足而拒收的条数用于增量指标。
    uint64_t newlyDropped = 0;
    // 在锁内取得累计丢弃数，供解锁后的限频日志使用。
    uint64_t totalDropped = 0;
    {
      // 写锁覆盖容量检查和插入，防止并发生产者超额或清理路径移除目标队列。
      auto state = state_.wlock();
      // 已满时不创建表项，锁内只有本批追加能改变占用量。
      auto *entries = state->totalEntries < maxEntries_ ? &state->tables[table] : nullptr;
      // 按输入顺序处理每条提示，同一键的重复投递留给点读阶段复核。
      for (const auto &hint : hints) {
        // 每次追加前重新检查共享余量，允许只接纳本批前半部分。
        if (state->totalEntries >= maxEntries_) {
          // 累计所有表因满队列丢失的提示，持久化 Candidate 不受影响。
          ++state->dropped;
          // 本批单独计数，避免重复上报历史丢弃量。
          ++newlyDropped;
          // 容量不足时跳过当前提示，后续仍逐条统计。
          continue;
        }
        // 复制键并从原零引用时刻计算到期时间，排队延迟不会重启宽限期。
        entries->push_back(
            ReclaimQueueEntry{.candidateId = hint.candidateId, .readyAtUs = hint.unreferencedSinceUs + graceUs});
        // 每个成功入队的提示占用一个全局名额。
        ++state->totalEntries;
      }
      // 在释放写锁前取得与这次投递对应的累计值。
      totalDropped = state->dropped;
    }
    // 仅有溢出时才在锁外上报，避免日志拖延其他表出队。
    if (newlyDropped > 0) {
      // 将队列溢出归入快速回收实例，区别于整表扫描问题。
      static const auto kFastReclaimTag = monitor::instanceTagSet("fast_reclaim");
      // 指标只增加本批丢弃量，遗漏对象仍可由周期扫描发现。
      reclaim_queue_dropped.addSample(static_cast<int64_t>(newlyDropped), kFastReclaimTag);
      XLOGF_EVERY_MS(WARN,
                     60'000,
                     "ReclaimQueue full (capacity={}), dropped={} hints total; safety-net sweep will reclaim them",
                     maxEntries_,
                     totalDropped);
    }
  }

  // Pops up to `maxCount` due front entries (`readyAtUs <= nowUs`) from the next table in round-robin order.
  // Per-table queues prevent one table from head-of-line blocking or starving another.
  // 从上次命中表的后继开始寻找，最多取一张表的连续到期前缀。
  std::optional<ReclaimTableBatch> popDue(uint64_t nowUs, size_t maxCount) {
    // 零预算时不移动轮转位置，也不取走任何提示。
    if (maxCount == 0) {
      // 返回无批次，避免调用方提交空请求。
      return std::nullopt;
    }
    // 将选表、移出提示和归还容量放在同一写锁内，与投递和目录裁剪互斥。
    auto state = state_.wlock();
    // 当前没有表持有提示，无需启动轮转。
    if (state->tables.empty()) {
      // 离开作用域自动释放锁，调用方可在锁外休眠。
      return std::nullopt;
    }
    // 用严格后继定位下一张表，上次命中的表已删除也能继续。
    auto it = state->tables.upper_bound(state->lastPoppedTable);
    // 至多走访现存表各一次，全部未到期时不会在锁内空转。
    for (size_t checked = 0; checked < state->tables.size(); ++checked) {
      // 走过最大 UUID 后需要回绕，才能覆盖排序靠前的表。
      if (it == state->tables.end()) {
        // 从有序映射首项继续，本次已检查数量保持不变。
        it = state->tables.begin();
      }
      // 只查看当前表的 FIFO，其他表的到期顺序独立。
      auto &entries = it->second;
      // 队首到期才选择该表，同表后续提示不能越过尚未到期的队首。
      if (!entries.empty() && entries.front().readyAtUs <= nowUs) {
        // 固定本批所属 UUID，随后移除空表项也不会丢失归属。
        ReclaimTableBatch batch{.table = it->first};
        // 遇到未到期提示、达到批量上限或队列耗尽即停止本批。
        while (!entries.empty() && batch.candidateIds.size() < maxCount && entries.front().readyAtUs <= nowUs) {
          // 把键的所有权移入返回批次，异步点读不再依赖队列内存。
          batch.candidateIds.push_back(std::move(entries.front().candidateId));
          // 移除已取走键的队首节点，此处不会等待删除应答。
          entries.pop_front();
          // 同步释放一个名额，即使后续点读失败也不会自动回填。
          --state->totalEntries;
        }
        // 在可能删除表项前保存轮转位置，下一批优先考虑其他表。
        state->lastPoppedTable = it->first;
        // 已耗尽的队列无需留在后续轮转集合中。
        if (entries.empty()) {
          // 擦除后迭代器失效，本分支随即返回批次。
          state->tables.erase(it);
        }
        // 退出时释放写锁，客户端请求不会占着队列锁等待。
        return batch;
      }
      // 当前表没有到期前缀，转向下一张表检查。
      ++it;
    }
    // 遍历一圈仍未命中，保留原轮转位置和所有提示。
    return std::nullopt;
  }

  // Drops hints belonging to tables that are no longer maintained in O(num_tables).
  // 按新的活动表 UUID 集合清理过期归属，只影响本地加速提示。
  void retain(const folly::F14FastSet<Uuid> &maintained) {
    // 独占映射与总量，避免生产者在整表扣减期间向该队列追加。
    auto state = state_.wlock();
    // 遍历所有持有提示的表，删除时使用容器返回的后继。
    for (auto it = state->tables.begin(); it != state->tables.end();) {
      // 已离开维护范围的表无需继续占用共享名额。
      if (!maintained.contains(it->first)) {
        // 在销毁队列前一次扣除其全部提示数，目录裁剪不计为容量溢出。
        state->totalEntries -= it->second.size();
        // 连同本表尚未到期的提示一并释放。
        it = state->tables.erase(it);
      } else {
        // 仍受维护的表保留原有队列和顺序。
        ++it;
      }
    }
  }

  // 读锁下取跨表提示总数的瞬时值，供快速回收轮询采样。
  size_t size() const { return state_.rlock()->totalEntries; }
  // 读锁下取得队列生命周期内累计的溢出量，不含正常出队和裁剪。
  uint64_t droppedCount() const { return state_.rlock()->dropped; }

 private:
  // 将表队列、轮转位置及容量计数放在同一同步对象内更新。
  struct State {
    // UUID 有序映射支持后继查询，每张表的双端队列从尾部追加、头部取走。
    std::map<Uuid, std::deque<ReclaimQueueEntry>> tables;
    // 保存最近成功出队的表号，初始空 UUID 用作首次后继查询的起点。
    Uuid lastPoppedTable{};
    // 所有表当前排队条数之和，已交给客户端的在途批次不占此额度。
    size_t totalEntries = 0;
    // 仅在投递遇到容量上限时递增，消费不会将它减回。
    uint64_t dropped = 0;
  };

  // 构造时确定的总条数上限，读写队列时无需重新加载配置。
  const size_t maxEntries_;
  // 共享锁只读取计数，所有修改映射和轮转位置的操作都用独占锁。
  folly::Synchronized<State> state_;
};

// Shared kReclaim pass options for both the full-table Reclaim loop and FastReclaim, so selection and grace stay
// identical.
// 为整表回收和点读回收选择相同的资格检查与读者宽限期。
inline CandidatePassOptions reclaimPassOptions(TableMode mode, const TableScanOptions &scan) {
  // 把本步预算同表的统计模式一起传给 Candidate 执行器。
  return CandidatePassOptions{
      // 进入允许删除的回收模式，实际删除前仍要复核记录。
      .mode = CandidatePassOptions::Mode::kReclaim,
      // 日志表只接纳退役位图已满的记录，扫描表按完整零引用观察和到期时间筛选。
      .selection = mode == TableMode::kJournaled ? CandidatePassOptions::Selection::kFullyRetired
                                                 : CandidatePassOptions::Selection::kReadyToReclaim,
      // 传递并发和超时等限制，点读与扫描共用选项校验。
      .scan = scan,
      // 使用与入队计算一致的十分钟宽限期，保护仍可能读取旧 Blob 的读者。
      .reclaimGrace = kCandidateReclaimGrace,
  };
}

// Drains due hints from `queue` one table batch at a time (round-robin) and reclaims them directly by ChunkId.
// 服务单独启动快速回收协程，按最新目录逐批点读，统计增量交由日志缓冲合并。
inline CoTask<void> runFastReclaimLoop(internal::Runtime &runtime,
                                       const TableDirectory &directory,
                                       ReclaimQueue &queue,
                                       StatsJournalBuffer &journal,
                                       const std::atomic<bool> &stop) {
  // 持有最近裁剪所用快照，按对象身份识别下一次目录发布。
  std::shared_ptr<const DiscoveredTables> lastPruned;
  // 深度样本和投递溢出使用相同的实例维度。
  static const auto kFastReclaimTag = monitor::instanceTagSet("fast_reclaim");
  // 每批开始前检查停止请求，客户端在处理批次期间也会检查同一标志。
  while (!stop.load(std::memory_order_relaxed)) {
    // 采样出队前的排队量，已取走但尚未处理完的批次不在其中。
    reclaim_queue_size.addSample(static_cast<int64_t>(queue.size()), kFastReclaimTag);
    // 每轮复制配置，使本批的表范围、预算和超时取自同一版本。
    const auto config = runtime.maintenanceConfig().clone();
    // 从 Candidate 总并发中划分快速回收额度，禁用或预算不足时为零。
    const uint32_t concurrency = fastReclaimConcurrency(config);
    // 持有活动表快照直到本批结束，目录刷新不会使其中的迭代器悬空。
    const auto discovered = directory.tables();
    // 无额度、目录未就绪、名单已切换或快照过期时都保留队列等待。
    if (concurrency == 0 || !discovered || discovered->requested != config.tables() ||
        !discovered->fresh(SteadyClock::now())) {
      // 等待期间不持有目录锁和队列锁。
      co_await folly::coro::sleep(kFastReclaimPollInterval);
      // 醒来后重新获取配置与快照，避免沿用过期判断。
      continue;
    }
    // 只有首次接纳或目录对象变化时才遍历全部活动表。
    if (discovered != lastPruned) {
      // 构造允许保留提示的 UUID 集合，表名变化不参与判断。
      folly::F14FastSet<Uuid> present;
      // 收集当前快照中全部活动表，即使统计模式暂时未知也在其中。
      for (const auto &table : discovered->tables) {
        // 以 UUID 区分同名表的不同生命周期。
        present.insert(table.record.id);
      }
      // 批量释放不再维护的表所占的队列容量。
      queue.retain(present);
      // 记住本次快照，后续批次复用它时跳过重复裁剪。
      lastPruned = discovered;
    }
    // 将 UTC 当前时间截到非负再转无符号微秒，避免负数被误判为极晚时间。
    const auto nowUs = static_cast<uint64_t>(std::max<int64_t>(0, UtcTime::now().toMicroseconds()));
    // 最多取与本轮并发额度相同数量的到期键，调用返回时已释放队列锁。
    auto batch = queue.popDue(nowUs, concurrency);
    // 空队列或所有队首都在宽限期内时没有可提交的工作。
    if (!batch) {
      // 固定间隔轮询，新提示入队不会直接唤醒此协程。
      co_await folly::coro::sleep(kFastReclaimPollInterval);
      // 等待后重算时间和预算，不沿用上轮的到期判断。
      continue;
    }
    // 出队后再次按 UUID 查找本批所属表，覆盖裁剪后才到达的旧提示。
    const auto it = std::find_if(discovered->tables.begin(), discovered->tables.end(), [&](const MaintainedTable &t) {
      // 使用当前活动记录确定布局和模式，不从提示推断表状态。
      return t.record.id == batch->table;
    });
    // 表不在快照或尚不能确定统计模式时无法安全选择回收规则。
    if (it == discovered->tables.end() || it->mode == TableMode::kUnknown) {
      // 放弃已取出的提示，后续周期扫描仍可从存储重新发现记录。
      continue;
    }
    // 依据目录记录校验运行时的集群及表配置，取得点读和回收所需的布局。
    auto layout = runtime.tableConfig(it->record);
    // 布局不可用时不向错误的存储位置发起删除。
    if (!layout) {
      XLOGF(WARN, "FastReclaim table={} layout failed: {}", it->record.name, layout.error());
      // 本批不重新排队，继续轮转以免阻塞其他表。
      continue;
    }
    // 复用客户端要求的扫描参数结构，本批直接提供键列表。
    const TableScanOptions scan{
        // 携带配置页大小以满足通用选项校验。
        .pageSize = config.page_size(),
        // 以本批预算限制执行器同时检查的块数。
        .chainConcurrency = concurrency,
        // 微秒超时取批次配置与运行时上限的较小值，供整批共享。
        .timeoutUs = std::min(uint64_t(config.batch_timeout().asUs().count()), runtime.config().max_timeout_us()),
        // 点读不需要分链续页，因此不启用分步分页。
        .pagesPerChain = 0,
    };
    // 单独接收本批已生效的统计变化，即使部分任务失败也能合并。
    TableStatsDelta journalDelta;
    // 按键重读 Candidate，复核通过后先删 Blob，再按 ETag 删除 Candidate。
    auto result = co_await runtime.client().reclaimCandidates(it->record.id,
                                                              *layout,
                                                              batch->candidateIds,
                                                              reclaimPassOptions(it->mode, scan),
                                                              stop,
                                                              journalDelta);
    // 先交出已产生的增量再检查整批状态，避免遗漏部分成功的删除。
    journal.add(it->record, journalDelta);
    // 批次错误只记录日志，已弹出的键依靠持久化记录和后续扫描补查。
    if (!result) {
      XLOGF(WARN,
            "FastReclaim table={} count={} failed: {}",
            it->record.name,
            batch->candidateIds.size(),
            result.error());
    // 成功返回仍可含延期或跳过的项，不能按出队数量推算删除量。
    } else {
      // 只在发生删除或跳过时输出批次详情，单纯延期不触发这条日志。
      XLOGF_IF(INFO,
               result->blobsRemoved || result->candidatesRemoved || result->skipped,
               "FastReclaim table={} candidates={} removed={} candidates_removed={} deferred={} skipped={}",
               it->record.name,
               batch->candidateIds.size(),
               result->blobsRemoved,
               result->candidatesRemoved,
               result->deferred,
               result->skipped);
    }
  }
}

}  // namespace hf3fs::blob_kv::maintenance
