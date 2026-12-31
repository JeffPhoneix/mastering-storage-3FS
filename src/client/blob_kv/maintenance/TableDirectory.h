#pragma once

#include <atomic>
#include <folly/Synchronized.h>
#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/Sleep.h>
#include <optional>

#include "client/blob_kv/Metrics.h"
#include "client/blob_kv/internal/Runtime.h"
#include "client/blob_kv/maintenance/ServiceSchedule.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"

namespace hf3fs::blob_kv::maintenance {

// In-memory per-table activity observed by this process, used by loop scheduling:
// - `pendingSince`: Stats rescans tables where the Pending loop listed Pendings since the last stored scan started.
// - `lastActivity`: Candidate, Reclaim and Compaction skip empty tables (`skipIdleTable`) until Pendings are listed or
//   Candidates are written.
// - `lastCandidatesWritten`: Candidate and Reclaim skip non-empty deferred tables (`skipUntilDue`) until due or until
//   any pass in this process writes (or may have written) a Candidate.
// 汇集本进程各维护循环看到的表活动，供统计重扫、空表跳过和延期判断使用。
class TableActivity {
 public:
  // Marks that the Pending loop listed Pendings of the table (counts may change, and Candidates may follow).
  // Pending 收集步骤成功且列举到记录时，按表 UUID 更新两种时间基准。
  void notePending(Uuid table) {
    // 取 UTC 时间以便和任一进程写入的统计扫描起点比较。
    const auto utcNow = UtcTime::now();
    // 本地轮次只比较单调时钟，避免系统校时改变空闲判断。
    const auto now = SteadyClock::now();
    // 写锁保护整张活动表，避免与 Candidate 更新或目录裁剪交错修改同一项。
    auto tables = tables_.wlock();
    // 首次观察该 UUID 时建立空记录，保留已有的 Candidate 时间。
    auto &seen = (*tables)[table];
    // 标记最近看到 Pending 的时刻，扫描期间出现的变化可能未被统计。
    seen.pendingAt = utcNow;
    // Pending 后续可能产生 Candidate，下次调度须将这次活动与上次空轮次比较。
    seen.activityAt = now;
  }
  // Marks that any pass in this process wrote, or may have written (including failed steps/chunks), a Candidate.
  // 维护步骤可能已写入 Candidate 时也记录活动，覆盖部分成功后报错的情况。
  void noteCandidates(Uuid table) {
    // 两类本地调度判断共用同一个单调时刻。
    const auto now = SteadyClock::now();
    // 独占更新两个时间，避免调度读者看到只更新了一半的活动记录。
    auto tables = tables_.wlock();
    // 按 UUID 查找或创建本表状态，不覆盖之前看到 Pending 的 UTC 时间。
    auto &seen = (*tables)[table];
    // 若活动时间不早于上次空轮的开始时间，skipIdleTable 就不再跳过该表。
    seen.activityAt = now;
    // 若写入时间不早于上次全表延期扫描的起点，skipUntilDue 就不再沿用那轮的到期时间。
    seen.candidatesAt = now;
  }

  // Whether Pendings were seen since `since` (a stored scan's start, by any process). Before this process started
  // nobody watched, so after a restart every table counts as changed once.
  // 统计调度用上次持久化扫描的起点查询其后是否可能有变化。
  bool pendingSince(Uuid table, UtcTime since) const {
    // 起点早于本对象创建时存在观察空白，保守地按已变化处理。
    if (since < startedAt_) return true;
    // 取本表活动副本，判断期间无需阻塞生产者。
    const auto seen = lastSeen(table);
    // 只有严格晚于扫描起点的 Pending 观察才计入本次变化。
    return seen && seen->pendingAt && *seen->pendingAt > since;
  }
  // When something that can create Candidates of the table last happened; nullopt if never in this process.
  // 为跳过空表的判断提供最近一次可能产生 Candidate 的时刻。
  std::optional<SteadyClock::time_point> lastActivity(Uuid table) const {
    const auto seen = lastSeen(table);
    // 从未观察或已被目录裁剪时返回空值，由调度规则决定是否跳过。
    return seen ? seen->activityAt : std::nullopt;
  }
  // When this process last wrote (or may have written) a Candidate of the table; nullopt if never.
  // 延期判断只关心可能写入 Candidate 的步骤，单独看到 Pending 不更新此值。
  std::optional<SteadyClock::time_point> lastCandidatesWritten(Uuid table) const {
    const auto seen = lastSeen(table);
    // 未见写入时保留空值，避免凭空打断原有的到期等待。
    return seen ? seen->candidatesAt : std::nullopt;
  }

  // Forgets the tables no longer maintained.
  // 发布新快照前清除已退出活动集合的观察，仍持旧快照的步骤之后可能再次写入。
  void retain(const folly::F14FastSet<Uuid> &maintained) {
    // 在同一写锁内遍历并擦除，避免其他循环插入时使迭代器失效。
    auto tables = tables_.wlock();
    // 检查已积累活动的每张表，未曾活动的表无需创建条目。
    for (auto it = tables->begin(); it != tables->end();) {
      // 本次仍然维护该 UUID 时保留原时间，轮次判断可以跨刷新延续。
      if (maintained.contains(it->first))
        // 仅对保留项显式前移，删除分支直接取得后继。
        ++it;
      else
        // 删除已离开活动集合的时间记录，避免表持续增删造成缓存增长。
        it = tables->erase(it);
    }
  }

 private:
  // 同一表的三种观察分别服务跨进程统计和两类进程内等待。
  struct LastSeen {
    // 最近列举出 Pending 的 UTC 时间，空值表示尚无这类观察。
    std::optional<UtcTime> pendingAt;                     // Compared with stored scan starts, so UTC.
    // 最近的 Pending 或 Candidate 活动，用于比较本地空轮次。
    std::optional<SteadyClock::time_point> activityAt;    // Compared with this process's own rounds only.
    // 最近一次可能写入 Candidate 的单调时间，供延期规则判断是否失效。
    std::optional<SteadyClock::time_point> candidatesAt;  // Likewise.
  };

  // 以值返回观察记录，调用方不持有受锁保护的映射元素引用。
  std::optional<LastSeen> lastSeen(Uuid table) const {
    // 共享读锁允许多个调度循环查询，同时阻止写入和裁剪改变元素。
    auto tables = tables_.rlock();
    // 查询不创建空表项，未观察到的 UUID 不占用缓存。
    const auto it = tables->find(table);
    // 未命中时明确表示本地没有可供比较的历史。
    if (it == tables->end()) return std::nullopt;
    // 在锁释放前复制三项时间，供调用方在锁外使用。
    return it->second;
  }

  // 记录本地观察覆盖的最早 UTC 时刻，重启后重新划定边界。
  const UtcTime startedAt_ = UtcTime::now();
  // 所有维护循环共享按 UUID 索引的活动记录，目录刷新负责裁剪。
  folly::Synchronized<folly::F14FastMap<Uuid, LastSeen>> tables_;
};

// 从运行时目录按配置名单逐表打开，名单为空则分页收集所有表记录。
inline CoTryTask<std::vector<TableRecord>> discoverTables(internal::Runtime &runtime,
                                                          const ServiceConfig &config,
                                                          const std::atomic<bool> &stop) {
  // 通过客户端的键存储读取目录，暂不根据生命周期分流。
  TableCatalog catalog(runtime.client().keyStore());
  // 暂存本次成功读出的记录，发生整轮错误时不发布部分列表。
  std::vector<TableRecord> tables;
  // 非空名单限定发现范围，无需枚举整个目录键空间。
  if (!config.tables().empty()) {
    // 按配置顺序逐个查名，每个请求单独计算截止时间。
    for (const auto &name : config.tables()) {
      // 两次打开之间检查停止请求，中断时丢弃本次未完成的发现结果。
      if (stop.load(std::memory_order_relaxed)) co_return makeError(StatusCode::kInterrupted);
      // 读取名称对应的目录键并解码，后续以记录中的 UUID 区分表实例。
      auto table = co_await catalog.open(name, Client::makeUserInfo(), catalogDeadline());
      // 只有明确的缺表或坏记录允许局部跳过。
      if (!table) {
        // 配置中的表可能尚未创建或已经释放名称。
        if (table.error().code() == StorageClientCode::kChunkNotFound) {
          XLOGF(WARN, "Maintenance table does not exist: {}", name);
          // 保留其他表的发现机会，下次刷新仍会按名单查找该名称。
          continue;
        }
        // 单条目录记录损坏时隔离该表，避免影响名单内其他表。
        if (table.error().code() == StatusCode::kDataCorruption) {
          // 无法可靠取得表 UUID，按空标识上报目录问题。
          recordMaintenanceIssue(Uuid{}, "catalog", table.error());
          XLOGF(ERR, "Skipping unreadable maintenance table {}: {}", name, table.error());
          // 跳过不可解码的表，不把无效布局交给维护器。
          continue;
        }
      }
      // 其他错误可能影响整个发现结果，返回给目录循环安排重试。
      CO_RETURN_ON_ERROR(table);
      // 将已成功解码的记录移入本轮集合，稍后统一分流。
      tables.push_back(std::move(*table));
    }
  } else {
    // 全目录列举时由回调接收坏键或损坏记录，让同页其余记录继续返回。
    const auto onCorrupt = [](const ChunkId &key, const Status &error) {
      // 键本身也可能损坏，使用空 UUID 归集目录错误。
      recordMaintenanceIssue(Uuid{}, "catalog", error);
      XLOGF(ERR, "Skipping unreadable Catalog entry {}: {}", key, error);
    };
    // 空游标从第一条键链开始，后续由目录返回链下标和续页边界。
    std::string cursor;
    // 即使没有任何表也要发起首次列举才能确认目录为空。
    do {
      // 每页开始前响应停机，不发布只读到前几页的表集合。
      if (stop.load(std::memory_order_relaxed)) co_return makeError(StatusCode::kInterrupted);
      // 从上页位置继续，限制单页表数与预取链数，并传入坏记录回调。
      auto page = co_await catalog.list(cursor,
                                        kMaxCatalogPageSize,
                                        kCatalogConcurrency,
                                        Client::makeUserInfo(),
                                        catalogDeadline(),
                                        onCorrupt);
      // 未被回调隔离的列举错误使本轮整体失败，旧快照仍可保留。
      CO_RETURN_ON_ERROR(page);
      // 汇集本页有效表，生命周期判断等所有页读取成功后再做。
      for (auto &table : page->tables) tables.push_back(std::move(table));
      // 接管目录生成的续页令牌，不能用最后一个表名推断跨链位置。
      cursor = std::move(page->next);
    // 令牌为空表示目录链已遍历完，不能只按本页返回条数判断。
    } while (!cursor.empty());
  }
  // 返回可读取的表记录集合，空集也代表一次成功发现。
  co_return tables;
}

// How the service maintains a table, from its stored statistics.
// 统计记录决定活动表采用哪种维护路径，与表的删除生命周期分别判断。
enum class TableMode {
  // 统计访问出错且没有可沿用的模式时，只有 Pending 继续运行。
  kUnknown,    // The statistics record was never read: only Pending runs.
  // 无统计日志时依靠扫描计数，并由 Candidate 检查核实引用。
  kScanned,    // No stats journal: Stats scans count the table, and Candidates are checked.
  // 有统计日志时按增量计数，定期校准并允许 HDD 泄漏排查。
  kJournaled,  // The stats journal counts the table from creation or upgrade; Stats only calibrates.
};

// A table to maintain and what its stored statistics say about it, shared by every loop: one Catalog discovery and
// one statistics read per table per refresh, not one per loop.
// 各维护循环共享的单表视图，目录刷新时统一配对表记录和统计信息。
struct MaintainedTable {
  // 保存名称、UUID、放置布局及生命周期，供调度和执行阶段校验。
  TableRecord record{};
  // 缺失或损坏的统计记录默认走扫描路径，清理循环只使用表记录。
  TableMode mode = TableMode::kScanned;
  // 可用时携带统计快照，空值须结合模式区分缺失与未能读取。
  std::optional<TableStatsRecord> stats{};  // nullopt: the table has no statistics record, or it was not read.
};

// 检查快照最长寿命加五分钟单步预算仍短于最小删除保留期。
static_assert(kMaxCatalogSnapshotAge + std::chrono::minutes(5) < std::chrono::nanoseconds(kMinDeleteRetention));

// The result of one discovery.
// 一次发布的不可变表集合，调度器同时校验发现时间与名单版本。
struct DiscoveredTables {
  // 以发现开始时的单调时刻计龄，耗时的目录读取也占用有效期。
  SteadyClock::time_point discoveredAt = SteadyClock::now();
  // 保存本轮实际使用的配置名单，防止热更新失败后继续调度旧名单。
  std::vector<std::string> requested{};  // The allowlist these tables were discovered for.
  // 按发布目标装入活动表或待清理表，消费者持有快照以延长元素寿命。
  std::vector<MaintainedTable> tables{};

  // 允许恰好达到年龄上限的快照，超出后循环等待新发布。
  bool fresh(SteadyClock::time_point now) const { return now - discoveredAt <= kMaxCatalogSnapshotAge; }
};

// A table classified from one read of its statistics record, and what to report about it.
// 将本次调度决策与需要分别上报的问题一起返回，单表异常不阻止其他表发布。
struct TableClassification {
  // 包含最新目录记录以及按读取结果选定的统计模式和数据。
  MaintainedTable table;
  // 统计解码失败时保留错误供上报，允许后续扫描重建统计。
  std::optional<Status>
      undecodable;                   // A `stats` issue: the table runs scanned, and its Stats scan replaces the record.
  // 保存缺键和数据损坏以外的读错误，供目录上报沿用历史分类的原因。
  std::optional<Status> readFailed;  // A `catalog` issue: the previous classification stands.
  // 标记同一 UUID 从日志模式退出的变化，可与解码错误同时出现。
  bool journalLost = false;          // A `stats` issue: the table was journaled and is no longer.
};

// `previous` is the table's last classification in this process (null: none); `read` the statistics read.
// 以新目录记录为准，结合本次统计读取结果和可空的同表历史决定维护模式。
inline TableClassification classifyTable(TableRecord record,
                                         const MaintainedTable *previous,
                                         Result<TableStatsRecord> read) {
  // 先建立默认扫描模式，统计键不存在时无需额外改动。
  TableClassification result{.table = {.record = std::move(record)}};
  // 后续只调整分类及统计内容，保留刚发现的表布局和生命周期。
  auto &table = result.table;
  // 读取成功时以记录实际携带的日志为准。
  if (read) {
    // 有日志的表可执行泄漏排查，无日志的表通过扫描维护。
    table.mode = read->journal ? TableMode::kJournaled : TableMode::kScanned;
    // 将本次完整统计记录交给各循环，避免每个循环单独读取。
    table.stats = std::move(*read);
  // 损坏的统计无法继续作为日志依据，保留默认扫描模式。
  } else if (read.error().code() == StatusCode::kDataCorruption) {
    // 留下解码错误供统计问题上报，不沿用可能已失效的旧日志。
    result.undecodable = std::move(read.error());
  // 缺键按无统计处理，其余读错才需要借用历史判断。
  } else if (read.error().code() != StorageClientCode::kChunkNotFound) {
    // 保存本次读错状态，后续按目录访问问题报告。
    result.readFailed = std::move(read.error());
    // 只有上次成功发现中存在相同 UUID 才能复用旧分类。
    if (previous) {
      // 暂时保持既有维护路径，避免一次访问失败触发模式切换。
      table.mode = previous->mode;
      // 连同匹配的旧统计一起保留，不把本次读错解释为统计清空。
      table.stats = previous->stats;
    } else {
      // 从未取得可信模式时限制调度，等下一次发现补齐统计信息。
      table.mode = TableMode::kUnknown;
    }
  }
  // Usually an older maintenance program wrote the statistics back. Falling back to scans is safe.
  // 对比最终选定的模式，沿用旧日志的暂时读错不会触发日志丢失告警。
  result.journalLost = previous && previous->mode == TableMode::kJournaled && table.mode != TableMode::kJournaled;
  // 将分类与诊断一并交回发布循环，报告问题后仍可使用降级结果。
  return result;
}

// Discovers the tables every kCatalogRefreshInterval, and when the allowlist changes, and reads their statistics
// records. A stale result only delays work: retiring and deleting rest on evidence, not on the table's mode or record.
// 服务用一个目录协程刷新两组表快照，所有维护循环共享其发现结果。
class TableDirectory {
 public:
  // `activity` forgets the tables no longer maintained.
  // 借用服务持有的停止标志和活动表，二者在目录协程退出后才销毁。
  TableDirectory(const std::atomic<bool> &stop, TableActivity &activity)
      : stop_(stop),
        activity_(activity) {}

  // Null before the first discovery. A failed discovery keeps the last result; loops schedule only a result of the
  // current allowlist (DiscoveredTables::requested), so a failed allowlist change runs no table of the previous one.
  // 读锁内复制活动快照指针，解锁后调度器仍能安全引用其中的表。
  std::shared_ptr<const DiscoveredTables> tables() const { return *tables_.rlock(); }
  // Deleted and purged tables from the same discovery, for the Purge loop.
  // 清理循环独立读取删除和已标记清除的表，首次发布前可能为空。
  std::shared_ptr<const DiscoveredTables> purgableTables() const { return *purgable_.rlock(); }

  // 在服务停止前定时发现表，配置名单变化时提前打断原刷新等待。
  CoTask<void> run(internal::Runtime &runtime) {
    // 首次启动立即发现，无需等一个完整刷新周期。
    auto nextDiscovery = SteadyClock::time_point::min();
    // 记住上次尝试使用的名单，用于检测等待期间的配置变化。
    std::vector<std::string> requested;
    // 按 UUID 保存上次成功发现的分类，单表统计读错时可回退。
    folly::F14FastMap<Uuid, MaintainedTable> known;  // A failed statistics read keeps the last known mode and record.
    // 只在未收到停止请求时开启下一轮目录调度。
    while (!stop_.load(std::memory_order_relaxed)) {
      // 复制当前维护配置，确保本轮读取范围和发布的名单一致。
      const auto config = runtime.maintenanceConfig().clone();
      // 刷新时刻未到且名单没变时，无需重新访问 Catalog。
      if (SteadyClock::now() < nextDiscovery && requested == config.tables()) {
        // 短睡后复查停止标志和配置，避免整个刷新周期内忽略热更新。
        co_await folly::coro::sleep(kScheduleInterval);
        // 下次轮询重新比较名单，名单变化无需等满五分钟。
        continue;
      }
      // 记录这次尝试的名单，失败后同一名单也要遵守重试间隔。
      requested = config.tables();
      // 在发起目录请求前计时，两组快照共用这个新鲜度起点。
      const auto discoveredAt = SteadyClock::now();
      // 等待指定表或全目录发现完成，期间读者仍可取得之前的快照。
      auto discovered = co_await discoverTables(runtime, config, stop_);
      // 整体发现失败时不替换快照，也不裁剪历史分类和活动。
      if (!discovered) {
        // 以空 UUID 报告影响本轮发现的目录错误。
        recordMaintenanceIssue(Uuid{}, "catalog", discovered.error());
        XLOGF(ERR, "Maintenance Catalog discovery failed: {}", discovered.error());
        // 从失败返回时开始计算短重试间隔，避免持续请求异常目录。
        nextDiscovery = SteadyClock::now() + kRetryInterval;
        // 跳过本轮发布，消费者仍自行检查旧快照的名单和年龄。
        continue;
      }
      // 在过滤前记录 UUID 与表名的对应关系，便于定位被跳过的表。
      for (const auto &record : *discovered) recordTableInfo(record.id, record.name);
      // 单独构建清理循环的快照，避免已删除表进入日常维护路径。
      auto purgable = std::make_shared<DiscoveredTables>();
      // 清理快照的寿命从发现开始计算，不因稍后发布而延长。
      purgable->discoveredAt = discoveredAt;
      // 清理循环也必须遵守本轮发现所依据的表名单。
      purgable->requested = requested;
      // Archived and deleted tables are not maintained by active loops; deleted and purged tables feed Purge.
      // Tables with unsupported incompat features are skipped by both active maintenance and Purge.
      // 可读表按状态分流，kDeleted 即使还在保留期内也进入清理快照。
      std::erase_if(*discovered, [&](TableRecord &record) {
        // 先检查不兼容特性，无法理解的表即使已删除也不能清理。
        if (auto readable = record.features.checkReadable(record.name); readable.hasError()) {
          // 此时已知表身份，可把不兼容问题归到具体 UUID。
          recordMaintenanceIssue(record.id, "catalog", readable.error());
          XLOGF(ERR, "Skipping table {} ({}): {}", record.name, record.id, readable.error());
          // 从活动列表移除，也不把这条记录加入清理快照。
          return true;
        }
        // 已标记 kPurged 的表也要重新发现，才能接续中断的物理删除。
        if (record.lifecycle.state == TableState::kDeleted || record.lifecycle.state == TableState::kPurged) {
          // 转移表记录即可，清理资格与统计模式无关。
          purgable->tables.push_back({.record = std::move(record)});
          // 从活动列表去掉已移走的记录，后续不会为其读取统计。
          return true;
        }
        // 剩余记录只保留活动状态，归档表不进入任一维护集合。
        return !isActive(record);
      });
      // 为全部活动表并发读取统计，结果按输入位置与表记录配对。
      auto stats = co_await readStats(runtime, *discovered);
      // 在锁外组装完整活动快照，避免读者看到分类尚未完成的列表。
      auto next = std::make_shared<DiscoveredTables>();
      // 沿用原始发现时间，把读取统计的等待也计入快照年龄。
      next->discoveredAt = discoveredAt;
      // 发布实际发现范围，供消费者与最新配置逐项比较。
      next->requested = requested;
      // 重建按 UUID 查询的历史分类，只保留当前仍活动的表。
      folly::F14FastMap<Uuid, MaintainedTable> classified;
      // 同时收集活动表标识，供活动缓存清除本轮未出现的表。
      folly::F14FastSet<Uuid> maintained;
      // 按输入下标取同一张表的目录记录和统计读取结果。
      for (size_t i = 0; i < discovered->size(); ++i) {
        // 先比较新旧目录记录的限制，再把新记录交给 classifyTable。
        auto &record = (*discovered)[i];
        // 按 UUID 找历史，避免同名重建后继承旧统计。
        const auto previous = known.find(record.id);
        // 已知表的值大小限制变化只记录日志，实际使用新目录配置。
        if (previous != known.end() && previous->second.record.maxValueSize != record.maxValueSize) {
          XLOGF(INFO,
                "Table {} max_value_size {} -> {}",
                record.name,
                previous->second.record.maxValueSize,
                record.maxValueSize);
        }
        // 比较解析默认值后的有效键长，避免把等效配置当作限制变化。
        if (previous != known.end() && effectiveMaxKeyLen(previous->second.record) != effectiveMaxKeyLen(record)) {
          XLOGF(INFO,
                "Table {} max_key_len {} -> {}",
                record.name,
                effectiveMaxKeyLen(previous->second.record),
                effectiveMaxKeyLen(record));
        }
        // 将新记录、可选旧分类和同一位置的读取结果合成单表视图。
        auto classification = classifyTable(std::move(record),
                                            previous == known.end() ? nullptr : &previous->second,
                                            std::move(stats[i]));
        // 在移动分类结果前分别报告统计损坏、读取失败和日志消失。
        report(classification);
        // 先复制 UUID，后面转移表对象后仍需用它索引本地缓存。
        const auto id = classification.table.record.id;
        // 各循环共享这一份快照，下一次刷新替换历史映射时不会改动它。
        next->tables.push_back(classification.table);
        // 把另一份表状态移入本地历史，供下一轮读取失败时回退。
        classified.emplace(id, std::move(classification.table));
        // 即便统计模式未知，活动表的 Pending 观察也应保留。
        maintained.insert(id);
      }
      // 整批替换历史映射，消失或已归档的表不再作为回退依据。
      known = std::move(classified);
      // 在发布前裁剪本地观察，操作只持活动表自己的写锁。
      activity_.retain(maintained);
      // 短暂独占活动快照指针完成替换，旧对象由仍在运行的读者持有。
      *tables_.wlock() = std::move(next);
      // 清理快照用另一把锁发布，两组更新之间允许读者看到不同轮次。
      *purgable_.wlock() = std::move(purgable);
      // 成功发布后从当前时刻起等待正常刷新周期，名单变化可提前触发。
      nextDiscovery = SteadyClock::now() + kCatalogRefreshInterval;
    }
  }

 private:
  // Reads every table's statistics record, kCatalogConcurrency at a time; each read's deadline starts when the window
  // admits it.
  // 对活动表按并发窗口读取统计，保留每张表独立的成功或错误结果。
  static CoTask<std::vector<Result<TableStatsRecord>>> readStats(internal::Runtime &runtime,
                                                                 const std::vector<TableRecord> &tables) {
    // 同一轮的读取任务共享目录访问对象，等待全部任务结束后才销毁。
    TableCatalog catalog(runtime.client().keyStore());
    // 将 UUID 按值传给延迟执行的协程，避免捕获循环中的表引用。
    const auto readOne = [&](Uuid id) -> CoTryTask<TableStatsRecord> {
      // 进入执行窗口后再生成本次截止时间，排队不会耗尽请求预算。
      co_return co_await catalog.readStats(id, Client::makeUserInfo(), catalogDeadline());
    };
    // 保存尚未执行的单表读取任务，每个任务返回独立的 Result。
    std::vector<CoTryTask<TableStatsRecord>> reads;
    // 按活动表数量预留任务位置，输入顺序也用于结果配对。
    reads.reserve(tables.size());
    // 为每张表建立按 UUID 读取统计键的任务，不在循环中串行等待。
    for (const auto &table : tables) reads.push_back(readOne(table.id));
    // 限制同时执行的读取数量并按输入顺序收集，个别读错交给分类逻辑。
    co_return co_await folly::coro::collectAllWindowed(std::move(reads), kCatalogConcurrency);
  }

  // 按故障来源上报单表问题，不改变已选定的维护模式。
  static void report(const TableClassification &classification) {
    // 使用新发现的表身份归属问题，即使统计来自旧快照。
    const auto &table = classification.table.record;
    // 内容损坏归为统计问题，后续扫描可重新写入。
    if (classification.undecodable) recordMaintenanceIssue(table.id, "stats", *classification.undecodable);
    // 普通读取错误归为目录问题，沿用旧分类时仍需可见。
    if (classification.readFailed) recordMaintenanceIssue(table.id, "catalog", *classification.readFailed);
    // 曾有日志的表退回扫描模式时单独记录这一转换。
    if (classification.journalLost) {
      // 将日志消失作为统计损坏报告，提示维护路径已发生变化。
      recordMaintenanceIssue(table.id, "stats", Status(StatusCode::kDataCorruption, "Stats journal disappeared"));
      XLOGF(WARN, "Table {} lost its stats journal; maintaining it by scans and Candidate checks", table.name);
    }
  }

  // 服务持有的原子停止标志，目录主循环及分页发现共同检查。
  const std::atomic<bool> &stop_;
  // 借用共享活动缓存，成功发现后按活动表集合裁剪。
  TableActivity &activity_;
  // 独立读写锁保护活动快照指针，首次成功发布前为空。
  folly::Synchronized<std::shared_ptr<const DiscoveredTables>> tables_;
  // 清理快照独立发布，只有删除和已标记清除状态的可读表进入。
  folly::Synchronized<std::shared_ptr<const DiscoveredTables>> purgable_;
};

}  // namespace hf3fs::blob_kv::maintenance
