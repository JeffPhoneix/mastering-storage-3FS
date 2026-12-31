#pragma once

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstring>
#include <optional>
#include <string_view>

#include "client/blob_kv/PendingMaintenance.h"
#include "client/blob_kv/TableScan.h"
#include "client/blob_kv/TableStats.h"
#include "common/utils/Duration.h"

namespace hf3fs::blob_kv::maintenance {

// 候选记录在 SSD 上用独立的首字节与同表的键记录和 Pending 分开。
inline constexpr auto kCandidatePrefix = static_cast<uint8_t>(storage::ChunkIdPrefix::BlobKvCandidate);
// 给已取得旧位置的读者预留十分钟，这也是回收参数允许的最短等待时间。
inline constexpr Duration kCandidateReclaimGrace = 10_min;

// 回收入口用这个下限拦截过短的读者宽限期。
Result<Void> validateReclaimGrace(Duration grace);

/// Live references found on a full bitmap mean a bug in the evidence chain (or a late publication). Raises a
/// kDataCorruption issue and an ERR log; the bitmap still decides reclamation.
// 按表和任务报告满位图与存活字节数的矛盾，调用者仍按位图决策。
void reportFullBitmapLiveBytes(Uuid table, std::string_view work, const Uuid &chunk, uint64_t liveBytes);

// 同一表内每个物理块共用一个候选键，让不同来源的退役证据汇入同一条记录。
inline ChunkId makeCandidateChunkId(const Uuid &table, const Uuid &chunk) {
  // 先写类型字节，后续两个 UUID 都按原始字节拼接。
  std::string id(1, kCandidatePrefix);
  // 表标识放在块标识之前，使同表候选键在扫描范围内连续。
  id.append(table.asStringView());
  // 末尾的块标识可用于重新构造 HDD 上的 Blob 键。
  id.append(chunk.asStringView());
  return ChunkId(std::move(id));
}

/// The chunk UUID of a Candidate ID of `table`, as built by makeCandidateChunkId.
// 解析扫描或点查得到的候选键，只有属于指定表时才交出块标识。
inline Result<Uuid> parseCandidateChunkId(const Uuid &table, const ChunkId &id) {
  // 直接查看键的二进制内容，避免把 UUID 当作文本处理。
  const auto &data = id.data();
  // 先约束总长和类型，再比较表前缀，防止用其他表的键定位待删块。
  if (data.size() != 1 + 2 * sizeof(Uuid) || data[0] != kCandidatePrefix ||
      std::string_view(data).substr(1, sizeof(Uuid)) != table.asStringView()) {
    // 键格式或归属错误时拒绝继续构造 Blob 键。
    return makeError(StatusCode::kInvalidArg, fmt::format("invalid Candidate ID {} for table {}", id, table));
  }
  Uuid uuid;
  // 跳过类型字节和表 UUID，复制末尾固定长度的块 UUID。
  std::memcpy(uuid.data, data.data() + 1 + sizeof(Uuid), sizeof(uuid.data));
  return uuid;
}

// 为降序列举生成包含本表全部候选键的左闭右开区间。
inline std::pair<ChunkId, ChunkId> candidateChunkRangeForTable(const Uuid &table) {
  // 区间起点只包含候选类型和表标识。
  std::string prefix(1, kCandidatePrefix);
  prefix.append(table.asStringView());
  ChunkId begin(std::move(prefix));
  // 将整个前缀按大端数递增，得到所有块后缀都达不到的排他上界。
  return {begin, begin.incrementedAsBigEndian()};
}

// Maintenance hint, not an owner directory or permission to remove data.
// 候选记录保存不可变的块目录、逐条退役证据及最近一次引用检查状态。
DEFINE_SERDE_HELPER_STRUCT(ChunkCandidateRecord) {
  // 记录 Blob 所在的 HDD 链，回收前要与历史路由的推算结果核对。
  SERDE_STRUCT_FIELD(chainId, flat::ChainId{});
  // 保存数据链表编号，防止把其他布局的目录解释为当前表的目录。
  SERDE_STRUCT_FIELD(chunkChainTableId, Varint32{});
  // 保留分配时的链表版本，后续扩容也按该版本定位原块。
  SERDE_STRUCT_FIELD(chunkChainTableVersion, Varint32{});
  // 数据区容量以字节计，供检查偏移上限和观测值使用。
  SERDE_STRUCT_FIELD(capacityBytes, uint64_t{});
  // 从零开始的相邻两个边界确定一条完整载荷，末项是载荷总字节数。
  SERDE_STRUCT_FIELD(offsets, std::vector<Varint64>{});  // N+1 immutable payload boundaries, starting at zero.
  // 每个目录项对应一位，置位表示该位置已退役，合并时只置位不清位。
  SERDE_STRUCT_FIELD(retired, std::vector<uint64_t>{});  // One bit per entry; fixed word count.
  // 最近一次更新观测的 UTC 微秒时间，检查失败或凭满位图记零也会更新。
  SERDE_STRUCT_FIELD(checkedAtUs, uint64_t{});
  // 完整检查得到的存活载荷字节数，满位图按零记，检查未完成时零值无效。
  SERDE_STRUCT_FIELD(liveBytes, uint64_t{});  // Full-check result for reclamation/old readers, not bitmap accounting.
  // 检查不完整时不能凭零字节启动读者宽限期。
  SERDE_STRUCT_FIELD(observationComplete, bool{false});
  // 连续观测到零引用的起始 UTC 微秒时间，零表示尚未计时。
  SERDE_STRUCT_FIELD(unreferencedSinceUs, uint64_t{});
  // Saved at creation. Old records gain them from a full check whose Footer matches the directory.
  // 实际 Blob 字节数包含填充和尾部，旧记录可能没有这个长度。
  SERDE_STRUCT_FIELD(blobLength, uint32_t{});
  // 保存实际尾部字节数，区别于表为尾部预留的容量。
  SERDE_STRUCT_FIELD(footerLength, uint32_t{});

 public:
  // 为读取不可变块尾部提供长度提示，由读取路径核实实际长度。
  FooterReadLayout footerLayout(uint32_t legacyChunkSize) const {
    // 旧记录借用表的块大小并把尾部长度留作未知。
    if (!blobLength) return {legacyChunkSize, 0};
    // 已知布局可让读取方直接定位块尾。
    return {blobLength, footerLength};
  }
  // 目录末端给出载荷长度，尚未建立目录时按零返回。
  uint64_t payloadBytes() const { return offsets.empty() ? 0 : uint64_t(offsets.back()); }
  // Every entry retired. Each bit is evidence, so no KeyRecord references the Blob now or later.
  // 只有目录和位图规模相符且每个条目都已退役才走免检查路径。
  bool fullyRetired() const;
  // Entries the bitmap marks retired. Unused bits of the last word are always zero (the decoder checks it).
  // 统计不同的退役条目，重复上报同一位置不会重复计数。
  uint64_t retiredCount() const {
    uint64_t count = 0;
    // 解码已排除尾字多余的置位，因此可以逐字统计所有置位。
    for (const uint64_t word : retired) count += std::popcount(word);
    return count;
  }
  // A complete zero-reference observation that has started the reader grace.
  // 完整零值还需有非零起点，才能计算回收时间。
  bool zeroObserved() const { return observationComplete && liveBytes == 0 && unreferencedSinceUs != 0; }
  // Updates the reference-check state at `nowUs` (`observedLiveBytes` is nullopt when the check did not complete).
  // 按本次观测更新计时状态，缺失的字节数表示检查未完成。
  void recordObservation(uint64_t nowUs, std::optional<uint64_t> observedLiveBytes);
  // Sum of entries not marked retired; used for selection, never deletion.
  // 按未退役范围估算存活载荷，供压缩筛选来源块。
  uint64_t estimatedLiveBytes() const;
  // Footer bytes left by unretired entries: the fixed part, as the full check counts it, plus the saved entry
  // bytes scaled by the unretired count. Selection only. The average errs high when retired entries had larger
  // keys/tags than the rest, which can delay re-selection until more entries retire. nullopt for old records
  // and for lengths that cannot belong to the Blob, so callers fall back to the full check.
  // 压缩预筛将未知的尾部估值按零字节处理，载荷利用率达到阈值仍会排除该块。
  std::optional<uint64_t> estimatedLiveFooterBytes() const;
  // 仅接受与某个目录项完全重合的字节范围，重复退役同一项也成功。
  Result<Void> retire(uint64_t offset, uint64_t size);
  // 用当前表配置核对候选记录的固定布局，具体链由历史版本另行解析。
  Result<Void> validateLayout(const TableConfig &config) const {
    // 链表编号或数据容量不符时，不能继续按当前配置解释目录。
    if (chunkChainTableId != config.chunk_chain_table_id().toUnderType() ||
        capacityBytes != config.chunkDataCapacity()) {
      // 将布局冲突报告为损坏，阻止后续写回和回收。
      return makeError(StatusCode::kDataCorruption, "Candidate table layout mismatch");
    }
    return Void{};
  }
};

// 从内联值或点读值还原候选记录，并检查目录、观测状态和位图的一致性。
Result<ChunkCandidateRecord> deserializeCandidateRecord(std::string_view bytes);

/// Compaction's source rule: payload / data capacity and Footer bytes / Footer budget are both below `threshold`.
/// Pending collection registers closed, fully published Chunks by the same rule.
// 已发布块的登记与压缩选源共用两项利用率门槛。
inline bool isUnderutilized(const TableConfig &config, double threshold, uint64_t payloadBytes, uint64_t footerBytes) {
  // 载荷占用和尾部占用都必须严格低于阈值，任一达到阈值就不选。
  return static_cast<double>(payloadBytes) / config.chunkDataCapacity() < threshold &&
         static_cast<double>(footerBytes) / config.footer_reserved() < threshold;
}

// 一次维护调用固定使用同一组扫描、到期和删除策略。
struct CandidatePassOptions {
  // 模式决定扫描哪类记录以及是否允许删除对应的 Blob。
  enum class Mode {
    // 消费 Pending，仅当闭合结果将整块各项都标为未发布且允许删除时才直接移除 Blob。
    kCollect,  // Consume Pending hints. Removes Blobs only for never-published chunks (removeUnpublished).
    // 刷新观测，发现 Blob 已经缺失时仍可清理残留候选记录。
    kCheck,    // Refresh Candidate observations, never remove Blobs.
    // Fully retired Candidates: reader grace from the zero observation, then delete without inspection.
    // Others: complete zero-reference observation, reader grace, then a fresh reference check.
    // 满位图等待读者宽限期，其余记录需在宽限期后复查引用。
    kReclaim,
  };
  // 筛选条件将同一表上的观测和回收分给不同轮次。
  enum class Selection {
    // 不限定候选类别，仍要遵守检查间隔和读者宽限期。
    kAll,
    // 补做未完成或缺起点的观测，复查到期的正值，已计时的零引用留给回收轮。
    kNeedsObservation,  // Incomplete or expired positive observations; leave complete zeros to the reclaim pass.
    // 只接手已记录零引用且读者等待期已满的候选项。
    kReadyToReclaim,    // Complete zero observations whose reader grace has elapsed.
    // Full bitmaps only, from the inline value: no Footer or KeyRecord read. For tables counted by the journal,
    // which drop observation-based reclamation. Reclaim mode.
    // 仅处理满位图，允许为缺少零观测的旧记录补记起点。
    kFullyRetired,
  };
  // 默认从 Pending 收集证据，不主动扫描候选键。
  Mode mode = Mode::kCollect;
  // 默认按模式检查全部类别，服务可再按职责缩小范围。
  Selection selection = Selection::kAll;
  // 各链共用并发额度和超时预算，分页上限决定是否需要外部游标。
  TableScanOptions scan{};          // Bounds active chains and their shared Chunk-processing concurrency.
  // 分配记录和缺少精确范围的删除提示要等待最小年龄。
  Duration pendingMinAge = 10_min;  // Allocation and legacy RemoveRef only; explicit refs can be merged immediately.
  // 非满位图有存活字节时默认等三十分钟再查，kCheck 配合 kAll 时完整零观测也用此间隔。
  Duration checkInterval = 30_min;
  // 从零引用起点计时，回收模式会校验配置下限。
  Duration reclaimGrace = kCandidateReclaimGrace;
  // Collect only: a closed Allocation's fully published Chunk gets a Candidate when isUnderutilized, so Compaction
  // can merge it. The service and CLI pass compact_utilization_percent, Compaction's threshold. Range (0, 1].
  // 以比例表示压缩门槛，默认要求两项占用都低于一半。
  double compactUtilizationThreshold = 0.5;
  // Collect only: remove the Blob of a closed group's chunk whose entries were all unpublished. Off keeps such
  // Pendings for a later pass, so the service's reclaim switch also stops this physical deletion.
  // 关闭时保留含整块未发布数据的 Pending，待允许删除后再确认。
  bool removeUnpublished = false;
  // Collect only: an unclosed Allocation waits this long (at least pendingMinAge), then the entries of its chunks
  // that no KeyRecord references are retired. Every publication of the group has ended by then. Unset registers
  // its chunks at pendingMinAge without a reference check.
  // 未设置时按 pendingMinAge 登记块，设置后从创建和存储两个时刻算起都须等满两项时长的较大值。
  std::optional<Duration> settleUnclosedAfter{};
  // Service only: populate `CandidatePassResult::reclaimHints` for in-process FastReclaim. CLI leaves this false so
  // whole-table scans never accumulate unconsumed hints.
  // 服务启用快速回收时才收集内存提示，避免全表命令积累无人消费的键。
  bool collectReclaimHints = false;

  // 核对游标数与 SSD 链数、时间参数、表尾预算及模式组合。
  Result<Void> validate(const TableConfig &config, size_t cursorCount, size_t chainCount) const;
  // Earliest UTC timestamp (0 = immediately) at which `needsInspection` holds for `record` without a write;
  // nullopt if this pass never acts on `record` in its current state (assigned to another pass, or unset timestamp).
  // 返回当前状态仅靠时间推移可达到的最早处理时刻，零为立即，空值为不适用。
  std::optional<uint64_t> inspectionDueUs(const ChunkCandidateRecord &record) const;
  // 用本轮 UTC 微秒时间判断当前记录是否已到处理时刻。
  bool needsInspection(const ChunkCandidateRecord &record, uint64_t nowUs) const;
  // 为统计和故障报告区分收集、专门回收及一般候选扫描。
  std::string_view workName() const {
    // 收集扫描针对 Pending，因此独立汇报。
    if (mode == Mode::kCollect) return "pending";
    // 只有专门的两种回收筛选使用回收标签，全量模式仍归候选扫描。
    return selection == Selection::kReadyToReclaim || selection == Selection::kFullyRetired ? "reclaim" : "candidate";
  }
};

// The Pendings a collect pass listed, sorted by what the pass could do with each when it listed it: per kind, the
// record count and the age of the oldest record. A gauge over one sweep, not a counter.
// 按列举当时的状态汇总一轮 Pending 积压，重复列举的记录会再次计入。
struct PendingBacklog {
  // 每类记录同时保存数量与最长等待时间。
  struct CountAndOldest {
    // 该类别被列举的次数，包含本轮随后成功处理的项。
    uint64_t records = 0;
    // 本类最老记录的年龄，以微秒计，空类保持零。
    uint64_t oldestAgeUs = 0;

    // 将一条已解码记录归入当前类别。
    void add(uint64_t ageUs) {
      ++records;
      // 用最大年龄反映等待最久的记录。
      oldestAgeUs = std::max(oldestAgeUs, ageUs);
    }
    // 跨页或跨链合并同一类别的数量和最长等待时间。
    CountAndOldest &operator+=(const CountAndOldest &other) {
      records += other.records;
      // 两组的最长等待时间取大值，避免把不同记录的等待时间相加。
      oldestAgeUs = std::max(oldestAgeUs, other.oldestAgeUs);
      return *this;
    }
  };

  // Allocations without an outcome, younger than the settle age (pendingMinAge when the pass settles nothing).
  // 尚无发布结果且未到处理年龄的分配归入此类。
  CountAndOldest unclosed;
  // Other Allocations younger than pendingMinAge.
  // 其余未达到最小年龄的分配单独统计。
  CountAndOldest young;
  // Allocations at least that old, and every RemoveRef: the pass's work.
  // 到龄分配和所有删除提示都计入待处理量，旧式提示仍可能在逐块阶段等待。
  CountAndOldest ready;

  // 同类分别合并，保留未闭合与普通等待的区别。
  PendingBacklog &operator+=(const PendingBacklog &other) {
    unclosed += other.unclosed;
    young += other.young;
    ready += other.ready;
    return *this;
  }
};

// Hint that a Candidate transitioned to fullyRetired / zeroObserved and will become eligible for reclamation after
// `kCandidateReclaimGrace`. Pure in-memory hint: the Candidate record in KeyStore remains the single source of truth.
// 快速回收队列用这份内存提示安排点查，执行前仍要重读候选记录。
struct ReclaimCandidateHint {
  // 保存 SSD 候选键，出队后据此取最新版本。
  ChunkId candidateId;
  // 保存零引用起点的 UTC 微秒值，队列另加宽限期确定到期时间。
  uint64_t unreferencedSinceUs = 0;
};

// 向可选的输出队列追加已有计时起点的回收线索。
inline void maybeRecordReclaimHint(const ChunkId &candidateId,
                                   const ChunkCandidateRecord &record,
                                   std::vector<ReclaimCandidateHint> *outHints) {
  // 仅在调用者接收提示且记录具备回收证据时排队，避免用零起点计算到期时间。
  if (outHints != nullptr && (record.fullyRetired() || record.zeroObserved()) && record.unreferencedSinceUs != 0) {
    // 复制键和起点，使提示在本轮记录释放后仍可使用。
    outHints->push_back(
        ReclaimCandidateHint{.candidateId = candidateId, .unreferencedSinceUs = record.unreferencedSinceUs});
  }
}

// 链扫描与按键回收共用的结果，区分实际删除、检查延期及单项失败。
struct CandidatePassResult {
  // 统计列举发现的记录数，包含无效项，按键回收没有列举因而保持为零。
  uint64_t scanned = 0;
  // 统计成功创建或改写的候选记录，重复置位而未写回的不计。
  uint64_t updated = 0;
  // 按存储返回的实际删除数统计已确认的 Pending。
  uint64_t pendingFinished = 0;
  // 记录检查发现的缺块以及满位图删除时已不存在的 Blob。
  uint64_t missing = 0;
  // HDD 实际移除的 Blob 数量，重放空删除不增加此值。
  uint64_t blobsRemoved = 0;
  // SSD 实际移除的候选记录数，可与 Blob 删除数不同。
  uint64_t candidatesRemoved = 0;
  // 因未到期或分属其他轮次而暂缓的候选项数量。
  uint64_t deferred = 0;  // Left untouched: not due yet, or assigned to another pass; no HDD IO or mutation.
  // Earliest inspectionDueUs among `deferred` Candidates; nullopt if none becomes due by time alone.
  // 延期项中最早的 UTC 到期时间（微秒），服务仅在整轮非空、全部延期、无跳过且规则稳定时留作调度依据。
  std::optional<uint64_t> nextDueUs{};
  // 汇总条目失败或分片失败，调用成功时也可能有跳过项。
  uint64_t skipped = 0;
  // Fully retired Candidates left in place by this pass (still in reader grace, reclaim disabled, or blocked),
  // and the longest wait among them since their zero observation. A gauge over one sweep, not a counter.
  // 本轮统计到的仍待清理的满位图记录数。
  uint64_t reclaimBacklog = 0;
  // 这些记录从零引用起点算起的最长等待微秒数。
  uint64_t reclaimOldestAgeUs = 0;
  // Collect only: the decoded Pendings this pass listed. A failed page that is listed again counts again.
  // 按收集页累积已解码 Pending 的分类快照。
  PendingBacklog pendingBacklog;
  // From Pendings removed and Blobs reclaimed. Internal per-batch accumulator: runCandidatePass and
  // reclaimCandidates move these into their `statsDelta` output argument before returning.
  // 暂存已确认删除产生的表统计增量，返回前转入调用者的输出参数。
  TableStatsDelta statsDelta{};
  // Candidates that became fullyRetired or zeroObserved during this pass (waiting out reader grace in ReclaimQueue).
  // 维护循环仅在成功返回后转交提示，调用失败时已写回的候选仍可通过扫描发现。
  std::vector<ReclaimCandidateHint> reclaimHints;

  // 把各块、批次或链的局部结果合并到上层汇总。
  CandidatePassResult &operator+=(const CandidatePassResult &other) {
    // 扫描和实际更新分别计数，以保留未改写记录的扫描成本。
    scanned += other.scanned;
    updated += other.updated;
    // 独立累计 Pending 确认、缺块与两类删除，避免混淆清理阶段。
    pendingFinished += other.pendingFinished;
    missing += other.missing;
    blobsRemoved += other.blobsRemoved;
    candidatesRemoved += other.candidatesRemoved;
    // 延期记录也参与后续唤醒时间的计算。
    deferred += other.deferred;
    // 只有明确的到期时刻才参与取最小值，空值不触发立即重扫。
    if (other.nextDueUs) nextDueUs = std::min(nextDueUs.value_or(*other.nextDueUs), *other.nextDueUs);
    // 合并可恢复的单项失败和未完成回收的数量。
    skipped += other.skipped;
    reclaimBacklog += other.reclaimBacklog;
    // 跨分片只保留最长的等待时间。
    reclaimOldestAgeUs = std::max(reclaimOldestAgeUs, other.reclaimOldestAgeUs);
    // 分类合并各页列举时看到的 Pending。
    pendingBacklog += other.pendingBacklog;
    // 汇合已经发生的表统计变化，供外层单独取走。
    statsDelta += other.statsDelta;
    // 追加各子任务的提示，由服务统一入队。
    reclaimHints.insert(reclaimHints.end(), other.reclaimHints.begin(), other.reclaimHints.end());
    return *this;
  }
};

// 按表执行一次全量或分片维护，外部游标保留进度，失败时也交出已发生的统计变化。
CoTryTask<CandidatePassResult> runCandidatePass(KeyStore &keyStore,
                                                ChunkStore &chunkStore,
                                                ChunkBufAllocator &allocator,
                                                Uuid table,
                                                const TableConfig &config,
                                                const CandidatePassOptions &options,
                                                const flat::UserInfo &user,
                                                const std::atomic<bool> &stopRequested,
                                                std::span<ChainScanCursor> cursors,
                                                TableStatsDelta &statsDelta);

// One entry of a chunk, by its payload offset and length, as Pending refs and KeyRecord locations give it.
// 用块内字节范围描述一条已失效的旧位置。
struct RetiredRange {
  // 载荷起点相对块首的字节偏移，必须命中目录边界。
  uint64_t offset;
  // 载荷字节数必须刚好延伸到下一条边界。
  uint64_t size;
};

// Entries of one chunk that no KeyRecord references now or later: the same evidence as a RemoveRef with these refs.
// 压缩发布后按来源块聚合需要退役的旧位置。
struct ChunkRetirement {
  // 来源块的 UUID 与表标识共同定位候选记录。
  Uuid chunk;
  // 每个范围独立校验，任一不匹配就放弃该块本轮的改写。
  std::vector<RetiredRange> ranges;
};

// Marks each chunk's entries retired in its Candidate: one batch read and one batch of ETag CAS writes. A CAS
// conflict is ordinary (Pending collection, other outputs of the same Compaction and observations write the same
// Candidates; bits only get set, so re-reading and setting again is safe): conflicting chunks are re-read and written
// again, with a backoff doubling from 1ms to 32ms, up to kCandidateRetireAttempts rounds in all and within `deadline`.
// Any other failure ends a chunk at once. A write that fills a bitmap records the zero observation that starts the
// reader grace. Per chunk, in order: the bits newly set (0: all set already, nothing written), nullopt without writing
// when the chunk has no Candidate, or an error (conflicts persisted, the Candidate disagrees with a range, IO).
// 首次尝试也计入十轮上限，只有条件冲突才进入下一轮。
inline constexpr uint32_t kCandidateRetireAttempts = 10;
// 空值表示缺少候选，零表示本次列出的范围都已退役，块内其他条目仍可能存活。
using RetirementOutcome = Result<std::optional<uint64_t>>;
// 按输入顺序返回逐块结果，压缩方对缺失或失败的块尝试补写 RemoveRef，批级错误则整批回退。
CoTryTask<std::vector<RetirementOutcome>> retireInCandidates(KeyStore &keyStore,
                                                             Uuid table,
                                                             const TableConfig &config,
                                                             std::span<const ChunkRetirement> chunks,
                                                             const flat::UserInfo &user,
                                                             Deadline deadline,
                                                             const std::atomic<bool> &stopRequested,
                                                             std::vector<ReclaimCandidateHint> *reclaimHints);

// Batched point reclamation for Candidate ChunkIds already known to be due (e.g. from Compaction or ReclaimQueue).
// Stats changes (including from partial batches on error) are always moved into `statsDelta`.
// 按指定候选键并发复核并回收，调用方即使收到错误也要接收部分成功的统计增量。
CoTryTask<CandidatePassResult> reclaimCandidates(KeyStore &keyStore,
                                                 ChunkStore &chunkStore,
                                                 ChunkBufAllocator &allocator,
                                                 Uuid table,
                                                 std::span<const ChunkId> candidateIds,
                                                 const TableConfig &config,
                                                 const CandidatePassOptions &options,
                                                 const flat::UserInfo &user,
                                                 Deadline deadline,
                                                 const std::atomic<bool> &stopRequested,
                                                 TableStatsDelta &statsDelta);

}  // namespace hf3fs::blob_kv::maintenance
