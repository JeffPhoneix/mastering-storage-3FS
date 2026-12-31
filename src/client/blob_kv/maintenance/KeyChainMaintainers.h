#pragma once

#include <algorithm>
#include <optional>
#include <span>
#include <vector>

#include "client/blob_kv/Metrics.h"
#include "client/blob_kv/TableScan.h"
#include "client/blob_kv/maintenance/MaintenanceLoop.h"

namespace hf3fs::blob_kv::maintenance {

// The loops whose round lists a range of every key chain: Pending collection, Candidate checks and reclamation, and
// Compaction.

// A round of Pending, Candidate, Reclaim or Compaction over a table: its Pending or Candidate range on every key chain,
// listed in steps with one cursor per key chain. Also remembers whether the last finished round listed nothing, for
// skipIdleTable and pendingRoundInterval.
// 每张表的每种键链任务独立记录一轮进度，跨多次调度延续。
class KeyChainRound {
 public:
  // 键链数由服务从 KeyStore 读取，分段扫描要求每条链恰有一个游标。
  explicit KeyChainRound(size_t keyChains)
      // 默认游标尚未完成且无重试等待，首次从范围上界开始。
      : cursors_(keyChains) {}

  // 借出可写视图让客户端直接推进各链的页边界和重试时刻。
  std::span<ChainScanCursor> cursors() { return cursors_; }
  // 只有每个游标都标记结束才算整轮完成。
  bool complete() const { return scanComplete(cursors_); }
  // 区分仍有链可扫和未完成链全部处于退避这两种状态。
  bool hasChainToList() const {
    // 找到一条未结束且重试已到期的链即可调度。
    return std::any_of(cursors_.begin(), cursors_.end(), [](const auto &cursor) { return cursor.ready(); });
  }

  // At every step: the first one starts the round.
  // 每步进入时尝试标记本轮起点，供跨步活动比较。
  void start() {
    // 只在首步取时间，重试时不能抹掉此前已发生的并发写入。
    if (!startedAt_) startedAt_ = SteadyClock::now();
  }
  // 逐步累加列举数，判空依据是见到的记录而非实际修改数。
  void addListed(uint64_t records) { listed_ += records; }
  // 压缩收尾用累计值区分没有候选和有候选但未推进。
  uint64_t listed() const { return listed_; }
  // The round is complete: the next one starts from the beginning.
  // 在具体任务读完本轮汇总后重置所有链，保留下一轮需要的空闲证据。
  void finish() {
    // 清空各链的结束标记、分页上界和重试时刻。
    std::fill(cursors_.begin(), cursors_.end(), ChainScanCursor{});
    // 只有真正启动过且累计列举为零的完整轮次才能证明上轮为空。
    if (startedAt_ && !listed_)
      // 保留首步和完成两个时刻，分别判断并发活动与最长等待。
      lastEmpty_ = EmptyRound{.startedAt = *startedAt_, .completedAt = SteadyClock::now()};
    // 非空轮会推翻更早的空闲判断。
    else
      // 删除旧证据，下一轮不能沿用先前的空表等待。
      lastEmpty_.reset();
    // 让下一步重新采集新一轮的开始时间。
    startedAt_.reset();
    // 计数从零开始，避免历史记录掩盖下一次空轮。
    listed_ = 0;
  }

  // 收集器据上轮是否为空选择 Pending 重扫间隔。
  bool lastRoundEmpty() const { return lastEmpty_.has_value(); }
  // When the round under way started; nullopt between rounds.
  // 两轮之间返回空值，调度器此时才可用旧证据跳过整表。
  std::optional<SteadyClock::time_point> startedAt() const { return startedAt_; }
  // Whether a Candidate, Reclaim or Compaction step should run: some cursor is ready, and the table is not skipped as
  // idle (skipIdleTable; only between rounds: a started round finishes).
  // 供候选和压缩任务在各自特有判断之后检查通用空闲条件。
  bool shouldRunStep(const ServiceConfig &config, const TableActivity &activity, Uuid table) const {
    // 一旦本轮开始，即使热更新延长了空表跳过时间，也不再用上轮结果拦截续扫。
    const bool idle =
        // 比较本表最近活动和空轮起点，最长跳过时间从完成时刻算起。
        !startedAt_ && skipIdleTable(config, lastEmpty_, activity.lastActivity(table), SteadyClock::now());
    // 即便表不空闲，也要等至少一条链结束退避。
    return !idle && hasChainToList();
  }

 private:
  // 下标与固定键链列表一一对应，每条链各自推进降序范围。
  std::vector<ChainScanCursor> cursors_;
  // 单调时钟记录本轮首步，失败返回后仍保留。
  std::optional<SteadyClock::time_point> startedAt_;
  // 只汇总成功返回步骤的列举数，完成时用于判空。
  uint64_t listed_ = 0;
  // 仅在最近完成的一轮为空时保存其时间边界。
  std::optional<EmptyRound> lastEmpty_;
};

// A maintainer whose step is one pass on its KeyChainRound's cursors. The round is finished once every key chain is
// listed.
// 将各类键链任务统一成开始、推进游标、汇总和结束四个阶段。
class KeyChainMaintainer : public TableMaintainer {
 public:
  // 每次工厂创建实例时绑定共享依赖和该表独立的游标组。
  KeyChainMaintainer(const MaintainerDeps &deps, size_t keyChains)
      // 基类提供客户端调用和统计增量收集。
      : TableMaintainer(deps),
        // 当前任务独占整轮状态，检查与回收即使同表也不会共用。
        round_(keyChains) {}

  // 固定步骤收尾顺序，派生任务只实现扫描和整轮汇报。
  CoTryTask<RoundProgress> runStep(const MaintainedTable &table,
                                   const ServiceConfig &config,
                                   const TableScanOptions &scan) final {
    // 在校验布局前记下起点，后续重试仍属于同一轮。
    round_.start();
    // 使用本次目录记录重新解析表布局，接收刷新后的限制。
    auto layout = tableLayout(table);
    // 当前布局无法使用时不推进游标，交给逐表循环退避。
    CO_RETURN_ON_ERROR(layout);
    // 等待派生任务按本步预算处理可用链并返回列举数。
    auto listed = co_await runRoundPass(table, config, *layout, scan);
    // 整步失败不结轮，已推进的链状态随维护器保留。
    CO_RETURN_ON_ERROR(listed);
    // 成功步骤的计数先入账，确保最后一步也参与收尾判断。
    round_.addListed(*listed);
    // 分片中单链失败可随成功结果返回，该链退避十秒，其他就绪链下次轮转仍可推进。
    if (!round_.complete()) co_return RoundProgress::kInProgress;
    // 在起点和累计数仍可读时让具体任务汇报或保存跳过依据。
    finishRound(table, config);
    // 再清除游标并更新空轮标记，准备从头列举。
    round_.finish();
    // 通知调度器按当前任务的轮间隔等待。
    co_return RoundProgress::kFinished;
  }

 protected:
  // One pass on the round's cursors. Returns how many records it listed.
  // 实现方用已验证的布局和本步扫描限制推进游标，返回实际列举数。
  virtual CoTryTask<uint64_t> runRoundPass(const MaintainedTable &table,
                                           const ServiceConfig &config,
                                           const TableConfig &layout,
                                           const TableScanOptions &scan) = 0;
  // The round is finished: report its totals.
  // 不需要整轮汇报的派生任务可沿用空实现。
  virtual void finishRound(const MaintainedTable &, const ServiceConfig &) {}

  // What a Pending, Candidate or Reclaim pass shares.
  // 将调用方指定的处理模式与服务、客户端两层配置组合成候选参数。
  CandidatePassOptions candidatePassOptions(CandidatePassOptions::Mode mode,
                                            const ServiceConfig &config,
                                            const TableScanOptions &scan) const {
    // 年龄与复查周期来自客户端配置，和服务轮转间隔分开。
    const auto &client = deps_.runtime.config();
    // 模式决定消费 Pending、仅观察还是允许回收。
    return CandidatePassOptions{.mode = mode,
                                // 保留本步的链并发、页数和共同超时。
                                .scan = scan,
                                // 分配记录至少等待客户端指定的秒数，带精确范围的 RemoveRef 可提前合并。
                                .pendingMinAge = 1_s * client.pending_timeout_s(),
                                // 已完成的正引用观察按此间隔判定是否需要复查。
                                .checkInterval = 1_s * client.gc_scan_interval_s(),
                                // 收集时按压缩同一比例检查载荷和页脚利用率。
                                .compactUtilizationThreshold = config.compact_utilization_percent() / 100.0,
                                // 关闭在线回收时保留全未发布块的 Pending，留待以后处理。
                                .removeUnpublished = config.reclaim(),
                                // 未关闭分配从创建和存储两个时刻分别算龄，两者都须满足最小年龄和结算等待时间。
                                .settleUnclosedAfter = config.pending().settle_unclosed_after()};
  }

  // 整轮游标与活动判断跨步骤共存，表离开目录时一并释放。
  KeyChainRound round_;
};

// Pending collection: consumes a table's Pendings into Candidates. Runs on every table, including one whose mode is
// not known yet, and is the service's activity detector: listing a Pending marks the table (notePending), which the
// other loops' idle skipping and Stats scheduling read. A table whose last round listed none waits longer
// (pendingRoundInterval).
// 收集器把写入留下的 Pending 转成候选变化，并向其他循环提供活动信号。
class PendingCollector final : public KeyChainMaintainer {
 public:
  // 从基类取得独立的键链游标，积压统计另按轮保存。
  using KeyChainMaintainer::KeyChainMaintainer;

  // 调度器查询上轮结果后决定本表还需等多久。
  Duration roundInterval(const ServiceConfig &config) const override {
    // 空轮可延长等待，非空轮沿用常规收集间隔。
    return pendingRoundInterval(config.pending(), round_.lastRoundEmpty());
  }

  // 不依赖统计模式或其他循环的活动记录，仍有就绪链就可探测写入。
  bool shouldRunStep(const MaintainedTable &, const ServiceConfig &) const override { return round_.hasChainToList(); }

 private:
  // 扫描 Pending 范围并把本步分类结果累加到本轮积压。
  CoTryTask<uint64_t> runRoundPass(const MaintainedTable &table,
                                   const ServiceConfig &config,
                                   const TableConfig &layout,
                                   const TableScanOptions &scan) override {
    // 收集模式让客户端处理分配与移除引用提示，不列举候选区间。
    const auto options = candidatePassOptions(CandidatePassOptions::Mode::kCollect, config, scan);
    // 使用本轮可写游标，基类先接收统计变化和回收提示。
    auto result = co_await runPass(table, layout, options, round_.cursors());
    // 失败时保留此前步骤的积压，不能用错误结果推断本表为空。
    CO_RETURN_ON_ERROR(result);
    // 只要列举到记录就标记活动，即使记录尚年轻而未被消费。
    if (result->scanned) deps_.activity.notePending(table.record.id);
    // 按可处理、未关闭和年龄不足分类累计积压，失败页重扫时可能重复计入。
    backlog_ += result->pendingBacklog;
    // 判空用列举数，只有按 ETag 实际删掉 Pending 的一方才从该记录产生统计增量。
    co_return result->scanned;
  }

  // 所有键链结束后才给出整表积压，避免把单页当作全表。
  void finishRound(const MaintainedTable &table, const ServiceConfig &) override {
    // 按 UUID 报告本轮汇总，便于区分同名的不同表。
    recordPendingBacklog(table.record.id, backlog_);
    // 报告后丢弃本轮累积，避免下一轮重复计数。
    backlog_ = {};
  }

  // 只保留本轮各步骤的积压分类和年龄信息。
  PendingBacklog backlog_;  // Of the current round, reported when it finishes.
};

// Candidate checks (MaintenanceLoop::kCandidate) or due reclamation (kReclaim) of a table's Candidates. With reclaim
// on and a single Candidate slot, the Candidate loop checks and reclaims in one pass and the Reclaim loop is disabled
// (ServiceConfig::candidateReclaimConcurrency). A table counted by the stats journal is only reclaimed, and only its
// full bitmaps.
// 同一实现分别承担候选观察和到期回收，由工厂传入的循环类型区分。
class CandidateMaintainer final : public KeyChainMaintainer {
 public:
  // 表的键链数量决定游标规模，循环类型在此实例存续期间固定。
  CandidateMaintainer(const MaintainerDeps &deps, size_t keyChains, MaintenanceLoop loop)
      : KeyChainMaintainer(deps, keyChains),
        // 保存调度身份，后续热更新只改变处理策略和预算。
        loop_(loop) {}

  // 检查用常规间隔，回收扫描有快速路径时改用低频补查间隔。
  Duration roundInterval(const ServiceConfig &config) const override { return loopSchedule(config, loop_).interval; }

  // 先排除模式不允许的任务，再检查延后证据、空闲状态和链进度。
  bool shouldRunStep(const MaintainedTable &table, const ServiceConfig &config) const override {
    // 统计读取尚未确定模式时，无法选择允许使用的回收证据。
    if (table.mode == TableMode::kUnknown) return false;
    // A single Candidate slot reclaims in this loop; a journaled table has nothing else to do here.
    // 允许回收但没有独立回收槽时，检查循环必须兼做回收。
    const bool reclaimsHere = config.reclaim() && !config.candidateReclaimConcurrency();
    // 日志表不做普通引用检查，若回收另有归属则本循环跳过。
    if (loop_ == MaintenanceLoop::kCandidate && table.mode == TableMode::kJournaled && !reclaimsHere) return false;
    // Between rounds, skip a table whose previous round deferred every Candidate under the same rule.
    // 全部延后的证据只用于阻止新轮，不能打断正在扫描的其他链。
    if (!round_.startedAt() && shouldSkipDeferredTable(table, config)) return false;
    // 再应用空轮跳过规则，并确认至少一条链可继续。
    return round_.shouldRunStep(config, deps_.activity, table.record.id);
  }

 private:
  // CandidatePassOptions fields that `inspectionDueUs` depends on. A deferred round's wait is invalidated if a config
  // reload or table mode switch changes any of them.
  // 保存计算检查时刻所依赖的字段，任何一个变化都可能让旧到期时间失效。
  struct DueRule {
    // 检查与回收对零引用观察的到期规则不同。
    CandidatePassOptions::Mode mode;
    // 筛选类型决定哪些记录即使等待也不会由本任务处理。
    CandidatePassOptions::Selection selection;
    // 正引用观察到下一次复查之间的时间。
    Duration checkInterval;
    // 从零引用观察到允许回收之间留给读者的时间。
    Duration reclaimGrace;

    // 逐字段比较，防止只看模式而遗漏间隔或筛选变化。
    bool operator==(const DueRule &) const = default;
  };
  // 从实际扫描选项提取规则，不让页大小等无关变化影响跳过判断。
  static DueRule dueRule(const CandidatePassOptions &options) {
    // 将本步生效的处理模式和其余到期条件一起保存。
    return DueRule{.mode = options.mode,
                   .selection = options.selection,
                   .checkInterval = options.checkInterval,
                   .reclaimGrace = options.reclaimGrace};
  }

  // 判断上次整轮的最早到期时间是否仍足以推迟本表。
  bool shouldSkipDeferredTable(const MaintainedTable &table, const ServiceConfig &config) const {
    // 没有完整的全延后证据时继续常规就绪检查。
    if (!lastDeferredRound_) return false;
    // 用最新表模式和配置重建规则，分页参数不参与到期计算。
    const DueRule currentRule = dueRule(passOptions(table, config, TableScanOptions{}));
    // 规则变化后必须重扫，不能等旧规则给出的时间。
    if (lastDeferredRound_->rule != currentRule) return false;
    // 候选持久化时间为 UTC 微秒，不能直接与进程单调时钟比较。
    const auto nowUs = static_cast<uint64_t>(UtcTime::now().toMicroseconds());
    // 同时检查候选写入、最长跳过期限和最早到期时刻。
    return skipUntilDue(config,
                        lastDeferredRound_->round,
                        // 这里只关心候选可能被改写，单纯看到 Pending 不改变已有候选的到期计算。
                        deps_.activity.lastCandidatesWritten(table.record.id),
                        SteadyClock::now(),
                        nowUs);
  }

  // 根据日志模式和回收分工决定这一步应检查的候选集合。
  CandidatePassOptions passOptions(const MaintainedTable &table,
                                   const ServiceConfig &config,
                                   const TableScanOptions &scan) const {
    using Options = CandidatePassOptions;
    // 复制通用预算，避免候选专用页数影响其他工作。
    TableScanOptions candidateScan = scan;
    // 检查和回收均用候选专属页数覆盖通用值，两者不取最小值。
    candidateScan.pagesPerChain = config.candidate().pages_per_chain();
    // 日志表仅按全退役位图回收，独立回收扫描只处理其职责内的记录。
    if (table.mode == TableMode::kJournaled || loop_ == MaintenanceLoop::kReclaim) {
      // Journaled tables only reclaim full bitmaps; kReclaim sweeps use the same options as FastReclaim.
      // 日志表可为满位图补记零引用起点，普通表的独立回收只接手已有起点的记录。
      return reclaimPassOptions(table.mode, candidateScan);
    }
    // 普通表先按只检查全部候选配置，关闭回收时保持此模式。
    auto options = candidatePassOptions(Options::Mode::kCheck, config, candidateScan);
    // 只有允许回收时才需要决定检查与删除是否分开。
    if (config.reclaim()) {
      // 有专属回收槽时把已完整观察为零的候选留给回收路径。
      if (config.candidateReclaimConcurrency()) {
        // 本循环专注于需要补做或刷新观察的记录。
        options.selection = Options::Selection::kNeedsObservation;
      // 单槽下没有另一个扫描器接手到期候选。
      } else {
        // 改用可回收模式，同一次遍历兼顾观察和到期删除。
        options.mode = Options::Mode::kReclaim;  // A single slot keeps the combined pass.
      }
    }
    // 返回本步最终规则，供实际扫描和延后判断共同使用。
    return options;
  }

  // 推进候选游标并验证跨步汇总的到期时间是否来自同一规则。
  CoTryTask<uint64_t> runRoundPass(const MaintainedTable &table,
                                   const ServiceConfig &config,
                                   const TableConfig &layout,
                                   const TableScanOptions &scan) override {
    // 按当前表和本步快照选出模式、筛选范围及分页限制。
    const CandidatePassOptions options = passOptions(table, config, scan);
    // 等待候选扫描，基类会先移交本步提示和统计变化。
    auto result = co_await runPass(table, layout, options, round_.cursors());
    // 整步失败不纳入本轮成功结果，游标保留供重试。
    CO_RETURN_ON_ERROR(result);
    // 记录本步实际工作名称，日志表的合并回收可归入回收类别。
    passName_ = options.workName();
    // If a hot reload changes `DueRule` mid-round, the round's `nextDueUs` was not computed under a single rule.
    // 提取这次确实用于检查的规则，避免按收尾时的配置倒推。
    const DueRule rule = dueRule(options);
    // 首个成功步骤确立比较基准。
    if (!roundRule_) roundRule_ = rule;
    // 一旦中途不同就一直标记到轮末，即使随后配置恢复也不复用到期时间。
    if (*roundRule_ != rule) ruleChangedMidRound_ = true;
    // 合并列举、跳过和延后数量，并保留各步最早到期时刻。
    totals_ += *result;
    // 返回本步列举数，基类另行汇总以识别空轮。
    co_return result->scanned;
  }

  // 整轮结束时报告积压并决定是否可等到首个候选到期再扫。
  void finishRound(const MaintainedTable &table, const ServiceConfig &) override {
    // 用本轮最后记录的工作名和全轮计数报告积压。
    recordReclaimBacklog(table.record.id, passName_, totals_);
    // 先使上一轮的延后证据失效，再判断本轮是否符合条件。
    lastDeferredRound_.reset();
    // Empty tables (scanned == 0) are governed by KeyChainRound::lastEmpty_ and skipIdleTable instead.
    // 需要看到至少一条记录、全部延后且没有跳过错误，空轮另行判断。
    const bool allDeferred = totals_.scanned > 0 && totals_.deferred == totals_.scanned && !totals_.skipped;
    // 只有规则始终一致并且首步时间可用时，才能保存等待依据。
    if (allDeferred && roundRule_ && !ruleChangedMidRound_ && round_.startedAt()) {
      // 连同规则保存时间边界，便于下一轮检查配置变化。
      lastDeferredRound_ = DeferredRoundState{
          // 单调时间用于检查并发活动，最早到期值则沿用记录的 UTC 微秒。
          .round = {.startedAt = *round_.startedAt(), .completedAt = SteadyClock::now(), .dueUs = totals_.nextDueUs},
          // 保存产生这个最早时间的规则，以便刷新后重新比较。
          .rule = *roundRule_};
      // 取当前 UTC 时间估计剩余等待，仅用于日志。
      const auto nowUs = static_cast<uint64_t>(UtcTime::now().toMicroseconds());
      // 存在定时检查点时显示剩余秒数，否则提示等待写入。
      const std::string nextDue = totals_.nextDueUs
                                      // 先把过去的到期时刻抬到当前时间，避免无符号减法下溢。
                                      ? fmt::format("{}s", (std::max(*totals_.nextDueUs, nowUs) - nowUs) / 1'000'000)
                                      : std::string("on_write");
      XLOGF(INFO,
            "Candidate table={} work={} deferred={} none due; next_due={}",
            table.record.name,
            passName_,
            totals_.deferred,
            nextDue);
    }
    // 下一轮重新累计各项计数和最早时间。
    totals_ = {};
    // 清空首步基准，允许下一轮使用全新规则。
    roundRule_.reset();
    // 规则不一致只影响刚结束的这一轮。
    ruleChangedMidRound_ = false;
  }

  // 可跨轮复用的延后判断必须把时间与对应规则绑定。
  struct DeferredRoundState {
    // 保存最近完整延后轮的起止与可能的定时唤醒点。
    DeferredRound round;
    // 保存候选选择与检查周期，热更新后据此判断证据是否过期。
    DueRule rule;
  };

  // 决定本实例使用检查间隔还是回收扫描间隔。
  const MaintenanceLoop loop_;        // kCandidate or kReclaim.
  // 跨步汇总扫描结果，基类已清空移交过的提示列表。
  CandidatePassResult totals_;        // Accumulated across steps of the current round.
  // 指向选项返回的固定工作名，用于整轮上报。
  std::string_view passName_;         // Metric/log work name of the current round.
  // 首个成功步骤的规则，尚无成功步骤时为空。
  std::optional<DueRule> roundRule_;  // Rule of the current round's first step.
  // 记录轮内是否曾出现混合规则，防止使用不一致的最早时间。
  bool ruleChangedMidRound_ = false;  // True if a later step in the same round ran under a different DueRule.
  // 只有非空且全数延后的完整轮次才留下下一次判断所需的证据。
  std::optional<DeferredRoundState> lastDeferredRound_;
};

// Compaction of a table's sparse Chunks, listed from its Candidates. Reclaims empty sources itself only when no
// Candidate loop does (ServiceConfig::reclaimInCompaction). The pass that lists the last key chain flushes the packing
// tail; a tail left then failed to flush (an issue already), and like any other error it waits compaction.interval
// and the next round starts with it.
// 压缩器列举稀疏候选，跨步仅保留未完成打包所需的源编号。
class Compactor final : public KeyChainMaintainer {
 public:
  // 复用键链任务的轮转和收尾，窗口尾部由本表压缩器独占。
  using KeyChainMaintainer::KeyChainMaintainer;

  // 即使轮末仍有未成功发布的尾部，也按压缩间隔等待下一轮。
  Duration roundInterval(const ServiceConfig &config) const override { return config.compaction().interval(); }

  // 先确定表模式和遗留窗口，再考虑跳过无进展或空闲的表。
  bool shouldRunStep(const MaintainedTable &table, const ServiceConfig &config) const override {
    // 模式未知时无法确定是否只能凭完整位图回收。
    if (table.mode == TableMode::kUnknown) {
      // 等目录提供可用模式后再处理，包括已有尾部。
      return false;
    }
    // 遗留源块可以独立重读，不要求当前还有可列举的链。
    if (!tail_.empty()) {
      // 优先让客户端重建未完成窗口，避免空闲判断搁置尾部。
      return true;
    }
    // 只有轮间且上轮无进展时的规则仍适用，才检查是否可以继续等待。
    if (!round_.startedAt() && lastNoProgress_ && lastNoProgress_->rule == compactionRule(table, config) &&
        // 借用空轮的活动时间和最长等待规则，防止长期漏掉外部变化。
        skipIdleTable(config,
                      lastNoProgress_->round,
                      deps_.activity.lastActivity(table.record.id),
                      SteadyClock::now())) {
      // 仍无新活动且等待未到上限，本次不重复扫描相同来源。
      return false;
    }
    // 其他情况仍需通过通用的空轮和链就绪判断。
    return round_.shouldRunStep(config, deps_.activity, table.record.id);
  }

 private:
  // 记录会影响无进展结论的选源阈值、回收职责和表模式。
  struct CompactionRule {
    // 保存整数百分比，便于精确比较热更新前后的门槛。
    uint32_t compactUtilizationPercent = 0;
    // 启用压缩回收时单靠宽限期届满就可能产生工作。
    bool reclaimInCompaction = false;
    // 日志模式改变时可接受的退役证据也会变化。
    TableMode mode = TableMode::kUnknown;

    // 所有字段一致才可复用旧的无进展判断。
    bool operator==(const CompactionRule &) const = default;
  };
  // 从本步实际表模式和配置提取可比较的规则。
  static CompactionRule compactionRule(const MaintainedTable &table, const ServiceConfig &config) {
    // 选源、空块回收和日志限制共同决定本轮能做哪些工作。
    return CompactionRule{.compactUtilizationPercent = config.compact_utilization_percent(),
                          .reclaimInCompaction = config.reclaimInCompaction(),
                          .mode = table.mode};
  }

  // 组装压缩选项，等待本步发布并接管未完成窗口的源编号。
  CoTryTask<uint64_t> runRoundPass(const MaintainedTable &table,
                                   const ServiceConfig &config,
                                   const TableConfig &layout,
                                   const TableScanOptions &scan) override {
    // 日志表需限制空块回收依据，并对足够老的源检查未引用条目。
    const bool journaled = table.mode == TableMode::kJournaled;
    // 每步重新取规则，识别同一轮中的配置或表模式变化。
    const CompactionRule rule = compactionRule(table, config);
    // 首步尚未设定规则时建立基准。
    if (!roundRule_) {
      // 后续所有步骤都与首步比较。
      roundRule_ = rule;
    // 中途改变规则时，先前扫描过的范围可能需要重新检查。
    } else if (*roundRule_ != rule) {
      // 借用进展标志阻止轮末跳过，不代表已经迁移了键。
      roundMadeProgress_ = true;  // Mid-round rule change: do not mark the round idle under a single rule.
    }
    // 继承通用扫描预算，默认从候选范围选择源块。
    CompactionOptions options{.scan = scan,
                              // 百分比转比例后同时约束载荷和页脚使用率。
                              .sourceUtilizationThreshold = config.compact_utilization_percent() / 100.0,
                              // 按字节限制打包窗口的目标规模。
                              .windowBytes = config.compaction().window_bytes(),
                              // 仅在候选循环关闭且允许回收时接手空源回收。
                              .reclaim = config.reclaimInCompaction(),
                              // A journaled table's chunks are deleted on evidence alone: full bitmaps only.
                              // 日志表只凭完整退役位图进入相应回收路径。
                              .reclaimFullyRetiredOnly = journaled,
                              // 传入上一步留下的源编号，客户端重新读取当前内容和版本。
                              .tailSources = tail_};
    // Entries of an old enough source that nobody references would keep its bitmap from filling: retire them too,
    // from the same age as settling an unclosed Allocation.
    // 日志表缺少普通候选检查，需要补退役老源中无人引用的条目。
    if (journaled) {
      // 给无引用判定设置年龄门槛，避免过早认定迟到发布已经结束。
      options.retireUnreferencedAfter =
          // 取分配最小年龄和未关闭分配结算时间的较大者。
          std::max(1_s * deps_.runtime.config().pending_timeout_s(), config.pending().settle_unclosed_after());
    }
    // 工作者先领取旧尾部再领取就绪链，若有工作者报错，本步跳过合并窗口的发布。
    auto result = co_await runPass(table, layout, options, round_.cursors());
    // 整步失败时不替换旧尾部，调度器按失败间隔重试。
    CO_RETURN_ON_ERROR(result);
    // 分片发布失败也可返回源候选键，若游标已全部结束，这些键等到下一轮才重读。
    tail_ = std::move(result->tailSources);
    // 迁键、删除或退役都算推进，有局部错误也不能认定表已无工作。
    if (result->keysMoved > 0 || result->blobsRemoved > 0 || result->entriesRetired > 0 || result->errors > 0) {
      // 本轮任一步满足条件便禁止保存无进展证据。
      roundMadeProgress_ = true;
    }
    XLOGF_IF(INFO,
             result->scanned || result->errors || result->keysMoved || result->blobsRemoved,
             "Compaction table={} scanned={} selected={} moved={} bytes={} chunks={} conflicts={} errors={} "
             "blobs_removed={} entries_retired={}",
             table.record.name,
             result->scanned,
             result->selected,
             result->keysMoved,
             result->bytesMoved,
             result->chunksWritten,
             result->conflicts,
             result->errors,
             result->blobsRemoved,
             result->entriesRetired);
    // 返回列举数供整轮判空，选中源块数不能代替列举数。
    co_return result->scanned;
  }

  // 决定下一轮能否等到表活动后再开始压缩。
  void finishRound(const MaintainedTable &table, const ServiceConfig &config) override {
    // 先撤销旧结论，防止本轮发生变化后继续沿用。
    lastNoProgress_.reset();
    // Empty tables (round_.listed() == 0) are governed by KeyChainRound::lastEmpty_ and skipIdleTable instead.
    // When reclaimInCompaction is true, grace-deferred Candidates become due by time alone, so do not skip.
    // 以收尾时的规则核对首步记录。
    const CompactionRule rule = compactionRule(table, config);
    // 只为非空、无推进且规则一致的轮次留证，负责回收时须定期检查宽限期。
    if (round_.listed() > 0 && !roundMadeProgress_ && !config.reclaimInCompaction() && roundRule_ == rule &&
        round_.startedAt()) {
      // 保存本轮时间和规则，让后续步骤能按活动或配置变化恢复扫描。
      lastNoProgress_ = NoProgressRound{
          // 从首步开始检查活动，从结束时刻计算最长跳过时间。
          .round = {.startedAt = *round_.startedAt(), .completedAt = SteadyClock::now()},
          // 规则变化后即使没有写入也要重新评估源块。
          .rule = rule,
      };
      XLOGF(INFO,
            "Compaction table={} scanned={} no progress; skipping until activity",
            table.record.name,
            round_.listed());
    }
    // 进展标志只在一轮内累积，下一轮重新判断。
    roundMadeProgress_ = false;
    // 清空比较基准，下一轮首步重新确定压缩规则。
    roundRule_.reset();
  }

  // 用时间边界和规则描述一次见到候选却未推进的完整扫描。
  struct NoProgressRound {
    // 虽然列举非空，仍可共用空轮的起止时间结构。
    EmptyRound round;
    // 记录这次无进展判断成立时的选源和回收条件。
    CompactionRule rule;
  };

  // 未完成窗口的候选编号跨步保留，轮末刷新失败时也可带入下一轮。
  std::vector<ChunkId> tail_;  // Sources of the unfinished packing window, re-read by the next step or round.
  // 迁键、删块、退役、局部错误或规则变化会置位，单有冲突或候选更新不会置位。
  bool roundMadeProgress_ = false;
  // 本轮首步设置，直到所有键链结束才清空。
  std::optional<CompactionRule> roundRule_;
  // 最近一轮可复用的无进展证据，缺失时按普通键链条件调度。
  std::optional<NoProgressRound> lastNoProgress_;
};

}  // namespace hf3fs::blob_kv::maintenance
