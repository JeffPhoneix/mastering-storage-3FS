#include "client/blob_kv/CandidateMaintenance.h"

#include <bit>
#include <folly/container/F14Map.h>
#include <folly/experimental/Bits.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/small_vector.h>
#include <limits>
#include <numeric>

#include "client/blob_kv/BlobKVClient.h"
#include "client/blob_kv/TableCatalog.h"
#include "common/utils/LockManager.h"
#include "common/utils/SemaphoreGuard.h"

namespace hf3fs::blob_kv::maintenance {
namespace {

// 退役位图按六十四位字存放，目录序号直接对应位下标。
using Bits = folly::Bits<uint64_t>;

// 收集冲突固定等待一毫秒，压缩批量退役以此为指数退避的起点。
constexpr auto kCasBackoff = std::chrono::milliseconds(1);
// 对重复出现的维护异常和进度日志按毫秒限频。
constexpr uint32_t kErrorLogIntervalMs = 10'000;

// Zero means no observation; a backward wall clock must not satisfy the interval.
// 检验已有零引用起点是否经历完整宽限期。
bool hasElapsed(uint64_t nowUs, uint64_t sinceUs, Duration interval) {
  // 先排除未计时和时钟回拨，再做无符号减法，避免把负时间差判成已到期。
  return sinceUs != 0 && nowUs >= sinceUs && nowUs - sinceUs >= uint64_t(interval.asUs().count());
}

// UTC timestamp at which `interval` has elapsed since `sinceUs`; nullopt when `sinceUs == 0` (unset).
// 把观测时间和等待间隔换算成可供扫描调度比较的绝对微秒时间。
std::optional<uint64_t> elapsesAt(uint64_t sinceUs, Duration interval) {
  // 缺少起点时无法推算到期时间，交由调用方判断是否应先补观测。
  if (!sinceUs) return std::nullopt;
  // 转为无符号微秒前将负间隔截为零。
  const auto waitUs = static_cast<uint64_t>(std::max<int64_t>(0, interval.asUs().count()));
  // 相加可能溢出时饱和到最大时间戳，避免回绕成早已到期。
  return sinceUs > std::numeric_limits<uint64_t>::max() - waitUs ? std::numeric_limits<uint64_t>::max()
                                                                 : sinceUs + waitUs;
}

// Marks `ranges` retired in `record`; returns how many of them were not retired yet.
// 在当前记录副本上合并一组旧位置，返回本轮新增的退役位数。
Result<uint64_t> retireRanges(ChunkCandidateRecord &record, std::span<const RetiredRange> ranges) {
  // 保存原置位数作为基准，同一位置多次出现也只算一次。
  const uint64_t before = record.retiredCount();
  // 每个范围都得精确匹配目录项，出错后上层丢弃这份局部修改。
  for (const RetiredRange &range : ranges) RETURN_ON_ERROR(record.retire(range.offset, range.size));
  // 位图只增不减，因此前后差值就是新退役的条目数。
  return record.retiredCount() - before;
}

// Counts a fully retired Candidate left in place by this pass.
// 把本轮未清理的满位图记录计入回收积压。
void countReclaimBacklog(CandidatePassResult &result, const ChunkCandidateRecord &record, uint64_t nowUs) {
  ++result.reclaimBacklog;
  // 没有零引用起点或时钟回拨时，只计数量，不估算等待时间。
  if (record.unreferencedSinceUs && nowUs >= record.unreferencedSinceUs) {
    // 保留本轮从零引用到现在等待最久的一项。
    result.reclaimOldestAgeUs = std::max(result.reclaimOldestAgeUs, nowUs - record.unreferencedSinceUs);
  }
}

// 将引用检查结果合入候选副本，并尝试补齐老格式缺失的布局。
void observe(ChunkCandidateRecord &record, const ChunkInspection &inspection) {
  // 用处理检查结果时的 UTC 时间更新观测，未取得完整字节数时交给状态机判定。
  record.recordObservation(UtcTime::now().toMicroseconds(), inspection.references.liveBytes);
  // Blobs are immutable: a Footer matching the saved directory supplies an old record's missing lengths.
  // 只在旧记录缺长度且读取的目录逐项吻合时采纳实测布局。
  if (!record.blobLength && inspection.footerOffsets && *inspection.footerOffsets == record.offsets) {
    // 同时保存整块和尾部长度，供下次定位尾部和回收记账。
    record.blobLength = inspection.layout.blobLength;
    record.footerLength = inspection.layout.footerLength;
  }
}

// 将候选内容与读取它时的版本绑定，避免用旧副本覆盖并发更新。
struct CandidateItem {
  // 本次操作私有的目录、退役位图和观测状态副本。
  ChunkCandidateRecord record;
  // 空标签表示准备首次创建，已存在的记录必须带版本。
  ETag etag;
};

// Created only after reader grace and either a full bitmap or a fresh full check and its observation CAS.
// 检查阶段把可回收项交给批量删除阶段，两个存储层分别确认结果。
struct PreparedReclaim {
  // 指向历史 HDD 链上的单个 Blob，先执行此删除。
  ChunkStore::RemoveOp blob;
  // 仅当 Blob 删除成功后才按此版本清理 SSD 候选记录。
  KeyStore::RemoveOp candidate;
  // 物理删除实际发生时扣减的容量字节数，旧记录未知时为零。
  uint64_t blobLength;                               // From the Candidate; 0 when an old record never learned it.
  // 满位图路径保留记录用于删除失败时重算积压年龄。
  std::optional<ChunkCandidateRecord> fullyRetired;  // Set for bitmap evidence; a failed removal stays backlog.
};

// 将点读结果转换成可用于条件更新的候选记录。
Result<ChunkCandidateRecord> decodeCandidate(const KeyStore::ReadResult &read, const TableConfig &config) {
  // 按实际字节跨度解码二进制值，损坏的目录或位图在这里被拒绝。
  CHECK_RESULT(record,
               deserializeCandidateRecord({reinterpret_cast<const char *>(read.data.data()), read.data.size()}));
  // 缺少版本会让后续条件写失去依据，不能把它当作尚未创建。
  if (read.etag.empty()) return makeError(StatusCode::kDataCorruption, "Candidate has no ETag");
  // 再与本次维护的表布局核对，阻止跨布局使用有效的序列化值。
  RETURN_ON_ERROR(record.validateLayout(config));
  return record;
}

// One Chunk of a closed Allocation. Entries are numbered within the Chunk: Footer directory order = offset order =
// Allocation numbering, so they index the Candidate bitmap directly.
// 保存已闭合分配中单个块的处理依据，编号已换算为块内序号。
struct ClosedChunk {
  // 用分配结果给出的条目数核对已有目录的位图规模。
  uint64_t entries = 0;               // entryCounts of the Chunk; must match the Candidate directory.
  // 这些条目已确定不会再被引用，可能曾提交后又被覆盖，因此同一位置还可能收到 RemoveRef。
  std::vector<uint64_t> unpublished;  // Never published by the group: as good as retired.
  // 有逐项长度时保存累加边界，新建候选记录可省去一次读尾部。
  std::vector<Varint64> offsets;      // From entryLengths: a new Candidate's directory without a Footer read.

  // 按闭合结果判断本块是否每项都标为未发布，其他块的发布结果不影响此判断。
  bool allUnpublished() const { return unpublished.size() == entries; }
};

// What to do with chunk `range` of a closed, validated Allocation; nullopt when nothing: fully published and not
// what Compaction would select.
// 从已验证的分配结果选择需删除或登记的块，空结果表示该块无需动作。
std::optional<ClosedChunk> planClosedChunk(const PendingRecord &record,
                                           AllocationEntryRange range,
                                           FooterReadLayout layout,
                                           const TableConfig &config,
                                           double compactUtilizationThreshold) {
  // 用组内半开区间计算本块条目数，供后续判断整块是否未发布。
  ClosedChunk chunk{.entries = range.end - range.begin, .unpublished = {}, .offsets = {}};
  // 只遍历属于当前块的组内编号。
  for (auto entry = range.begin; entry < range.end; ++entry) {
    // 减去组内起点后才能把未发布标记写到本块位图。
    if (record.outcome->isUnpublished(entry)) chunk.unpublished.push_back(entry - range.begin);
  }
  // 整块都未发布时无需建立目录，由收集方再检查物理删除开关。
  if (chunk.allUnpublished()) return chunk;
  // 每块从偏移零重新累计载荷字节数。
  uint64_t lengths = 0;  // Sum of the Chunk's entryLengths.
  // 分配结果可能只带条目数，没有逐项长度。
  const auto &entryLengths = record.outcome->entryLengths;
  // 只有提供了逐项长度才可在内存中还原完整边界。
  if (!entryLengths.empty()) {
    // 补入第一项起点，保证有 N 个条目时产生 N 加一个边界。
    chunk.offsets.emplace_back(lengths);
    // 按分配编号顺序累加本块各条目的长度。
    for (auto entry = range.begin; entry < range.end; ++entry) {
      // 本项终点同时作为下一项的起点。
      chunk.offsets.emplace_back(lengths += entryLengths[entry]);
    }
  }
  // 部分未发布的块需要登记退役位，不受压缩利用率门槛限制。
  if (!chunk.unpublished.empty()) return chunk;
  // A group of several chunks is a multipart value, whose parts Compaction never relocates: nothing to register.
  // 剩余块已全部发布，多块值的分片不参与压缩搬迁。
  if (record.chunkUuids.size() > 1) return std::nullopt;
  // Without entryLengths, blobLength - footerLength bounds the payload from above (padding included), so borderline
  // Chunks are left out. Unknown lengths register nothing.
  // 没有可信的整块和尾部长度时，无法据利用率登记全发布块。
  if (!layout.valid(config.chunk_size(), config.footer_reserved()) || !layout.footerLength) return std::nullopt;
  // 缺少逐项长度时将填充也算入载荷上界，临界块可能因此暂不入选。
  const uint64_t payload = chunk.offsets.empty() ? layout.blobLength - layout.footerLength : lengths;
  // 数据区与尾部预算必须同时有足够余量才值得登记为压缩来源。
  if (!isUnderutilized(config, compactUtilizationThreshold, payload, layout.footerLength)) return std::nullopt;
  // 返回全发布的小块计划，后续创建时位图可全为零。
  return chunk;
}

// How the table's journaled counts change once this Pending is consumed. A closed Allocation adds its published
// keys and the chunks it keeps; a RemoveRef subtracts its keys and the bytes of its refs. An unclosed Allocation was
// never counted: maintenance cannot know what it published.
// 按实际消费的 Pending 推导表统计变化，不能仅凭列举或尝试删除记账。
TableStatsDelta pendingStatsDelta(const PendingRecord &record) {
  TableStatsDelta delta;
  // 删除提示反映旧位置退出使用，键数和逻辑字节都要扣减。
  if (record.kind == PendingKind::kRemoveRef) {
    // 按提示列出的键数扣减，避免把同一键的多个分片算成多个键。
    delta.liveKeys = -static_cast<int64_t>(record.keys.size());
    // 逐个精确范围扣除载荷字节，没有范围的旧提示不在此推算长度。
    for (const auto &ref : record.refs) delta.logicalBytes -= static_cast<int64_t>(uint64_t(ref.size));
    return delta;
  }
  // 未闭合分配缺少可信的发布总数，保持各项增量为零。
  if (!record.outcome) return delta;
  // 闭合记录以写入方确认的发布结果为计数依据。
  const auto &outcome = *record.outcome;
  // 键数与逻辑载荷按发布结果计入，不含未发布项。
  delta.liveKeys = uint32_t(outcome.publishedKeys);
  delta.logicalBytes = static_cast<int64_t>(uint64_t(outcome.publishedBytes));
  // 把组内条目划分到各块，分别判断物理空间是否保留。
  const auto ranges = allocationEntryRanges(outcome);
  // 仅在长度数组与块数组对齐时按下标计入容量。
  const bool withLengths = record.blobLengths.size() == record.chunkUuids.size();
  // 每个保留块只增加一次物理块数，与其中发布了几个键无关。
  for (size_t chunk = 0; chunk < ranges.size(); ++chunk) {
    bool kept = false;  // A wholly unpublished chunk is removed unread.
    // 找到第一项已发布条目即可确定该块需要保留。
    for (auto entry = ranges[chunk].begin; entry < ranges[chunk].end && !kept; ++entry) {
      // 未发布位为零表示该条目计入发布结果。
      kept = !outcome.isUnpublished(entry);
    }
    // 整块均未发布时此前已走直接清理，不计入新增物理空间。
    if (!kept) continue;
    // 保留块数量不依赖是否有可用的长度提示。
    ++delta.hddBlobs;
    // 有完整长度时按实际 Blob 字节数计入容量。
    if (withLengths) delta.hddCapacityBytes += uint32_t(record.blobLengths[chunk]);
  }
  return delta;
}

// Pending hints for one physical Chunk, merged within the current SSD page.
// 把同一 SSD 页中指向同一条 HDD 链和块的线索合并为一次处理。
struct CandidateHints {
  // 块标识同时用于生成候选键、数据键和选择本轮互斥锁。
  Uuid uuid;
  // 用历史路由得到的物理链约束检查与删除目标。
  flat::ChainId chain;  // HDD chain resolved from the historical chain-table version.
  // 保存解析该链时使用的链表版本，供新候选记录沿用。
  uint32_t version;
  // 旧式删除提示中的键限定可标记退役的范围，完整检查还会读取尾部列出的键。
  std::vector<std::string> keys;            // Owner hints, not a complete list of keys in the Chunk.
  // 显式删除提示给出的精确旧位置，合并时逐项匹配目录。
  std::vector<RetiredRange> retiredRanges;  // Entries to mark in Candidate's bitmap.
  // Page-local Pending indices; each Pending is acknowledged only after all its Chunks succeed.
  // 保存依赖该块的页内记录下标，失败时逐一撤销确认资格。
  std::vector<size_t> pendingIndices;
  // 至少一份提示缺少精确范围时需要用尾部和当前键记录核实。
  bool hasLegacyRemoveRef = false;  // RemoveRef without ranges needs the compatibility inspection path.
  // 未闭合分配超过等待期后，允许检查尾部中的所有条目并标记无引用项。
  bool settleUnclosed = false;      // From an old enough unclosed Allocation: retire all unreferenced entries.
  // 首个边界有效的长度提示可减少探测，读取时仍要核实。
  FooterReadLayout layout;
  // 闭合结果决定整块删除、补齐未发布位或仅登记压缩来源。
  std::optional<ClosedChunk> closed;  // From a closed Allocation: delete the Blob if all unpublished, else register.
};

// 一次维护调用共享截止时间、并发额度和收集锁，跨调用的版本竞争由存储层裁决。
class CandidatePass {
 public:
  // 借用调用方的存储接口和配置直到本轮所有子协程结束。
  CandidatePass(KeyStore &keys,
                ChunkStore &chunks,
                ChunkBufAllocator &allocator,
                Uuid table,
                const TableConfig &config,
                const CandidatePassOptions &options,
                const flat::UserInfo &user,
                Deadline deadline,
                const std::atomic<bool> &stop)
      : keys_(keys),
        chunks_(chunks),
        allocator_(allocator),
        table_(table),
        config_(config),
        options_(options),
        user_(user),
        stop_(stop),
        deadline_(deadline),
        // 信号量初值和上限都取链并发数，多条链同时处理块也不能各占一份预算。
        chunkSlots_(options.scan.chainConcurrency, options.scan.chainConcurrency),
        // 仅收集模式需要按块哈希到互斥锁，同一轮的不同页可能指向同一个块。
        pendingLocks_(options.mode == CandidatePassOptions::Mode::kCollect ? std::make_unique<CoUniqueLockManager>(4099)
                                                                           : nullptr) {}

  // 空游标触发整表扫描，外部游标按链保留分片进度。
  CoTryTask<CandidatePassResult> run(std::span<ChainScanCursor> cursors);
  // The stats changes run consumed, also when it fails: the Pendings and Blobs behind them are gone.
  // 即使扫描报错，调用方也能取走已完成删除对应的统计变化。
  const TableStatsDelta &statsDelta() const { return statsDelta_; }
  // Refresh the observation; only kReclaim may also delete the Blob.
  // 按可用并发额度分批检查指定键，只有回收模式能准备数据删除。
  CoTryTask<void> processCandidates(std::span<const ChunkId> ids, CandidatePassResult &result);

 private:
  // 扫描和单项失败使用同一工作标签，便于按任务汇总。
  std::string_view metricWork() const { return options_.workName(); }

  // 在发起下一阶段操作前检查外部停止请求与本轮公共截止时间。
  Result<Void> running() const {
    // 停止位只用于协作退出，不用于发布其他共享数据。
    if (stop_.load(std::memory_order_relaxed)) return makeError(StatusCode::kInterrupted);
    // 预算用尽时返回超时，避免再发起新的存储请求。
    if (deadline_.expired()) return makeError(deadlineExceeded("Candidate maintenance"));
    return Void{};
  }

  // 点查最新候选版本，仅明确不存在时返回空值。
  CoTryTask<std::optional<CandidateItem>> read(const ChunkId &id);
  // 按读取版本更新或有条件地创建，成功后交出新版本和可选回收提示。
  CoTryTask<ETag> write(const ChunkId &id, const CandidateItem &item, CandidatePassResult *outResult);
  // 仅清理匹配版本的候选记录，返回实际移除数。
  CoTryTask<uint64_t> remove(const ChunkId &id, const ETag &etag);
  // 读取尾部并检查所有相关键，同时核对历史路由。
  CoTryTask<ChunkInspection> inspect(const CandidateHints &hint, FooterReadLayout layout);
  // 将旧式提示或到龄未闭合分配转换为可合并的退役证据。
  CoTryTask<ChunkInspection> inspectUnreferenced(const CandidateHints &hint, CandidateItem &item);
  // 逐页收集一条 SSD 链上的 Pending，全部关联块成功后才确认对应记录。
  CoTryTask<void> collectPending(size_t chainIndex, ChainScanCursor &cursor, CandidatePassResult &result);
  // 从一条链的降序候选范围续扫，把可能到期的键送去点查。
  CoTryTask<void> scanCandidates(flat::ChainId chain, ChainScanCursor &cursor, CandidatePassResult &result);
  // 在同一块的临界区内合并本页线索或直接删除全未发布块。
  CoTryTask<CandidatePassResult> collectChunk(const CandidateHints &hint);
  // 重新核实单个候选项，满足删除条件才填充输出槽。
  CoTryTask<CandidatePassResult> checkCandidate(const ChunkId &id, std::optional<PreparedReclaim> &reclaim);
  // 满位图可直接补计时或准备删除，无需读取尾部和键记录。
  CoTryTask<CandidatePassResult> settleFullyRetired(const ChunkId &id,
                                                    CandidateItem &item,
                                                    uint64_t nowUs,
                                                    std::optional<PreparedReclaim> &reclaim);
  // 按分配时的链表版本重新定位 Blob，缺失历史路由时返回错误。
  Result<flat::ChainId> resolveChain(const Uuid &uuid, uint32_t version) const;
  // Records a Candidate left untouched by this pass (not due yet, or assigned to another pass).
  // 记录本次跳过的候选项，并为外层调度保留最早唤醒时间。
  void deferCandidate(CandidatePassResult &result, const ChunkCandidateRecord &record, uint64_t nowUs) const {
    // 延期不代表检查失败，单独计数。
    ++result.deferred;
    // 只有时间推移就能触发的项才参与本轮到期时间计算。
    if (const auto dueUs = options_.inspectionDueUs(record)) {
      // 取最早的期限，避免较晚到期的项推迟整轮唤醒。
      result.nextDueUs = std::min(result.nextDueUs.value_or(*dueUs), *dueUs);
    }
    // 满位图即使仍在等待宽限期也属于回收积压。
    if (record.fullyRetired()) countReclaimBacklog(result, record, nowUs);
  }
  // 批量移除 Blob，再对成功项按版本清理候选记录。
  CoTryTask<void> reclaimPrepared(std::span<const PreparedReclaim> prepared, CandidatePassResult &result);

  // SSD 接口负责列举、点读和条件修改候选及 Pending。
  KeyStore &keys_;
  // HDD 接口提供历史路由、尾部读取和按块移除。
  ChunkStore &chunks_;
  // 借用客户端缓冲池供检查阶段读取尾部。
  ChunkBufAllocator &allocator_;
  // 本轮唯一的表标识，限定扫描前缀及数据键。
  Uuid table_;
  // 表布局规定历史链表编号、载荷上限和尾部预算。
  const TableConfig &config_;
  // 本轮借用的策略快照决定挑选、并发和回收行为。
  const CandidatePassOptions &options_;
  // 所有读写沿用发起维护的客户端身份。
  const flat::UserInfo &user_;
  // 外层服务或命令设置的协作停止标记。
  const std::atomic<bool> &stop_;
  // 整轮共用绝对截止时间，重试和等待额度不会重置预算。
  Deadline deadline_;
  // 所有链共享块处理额度，检查和后续删除都占用额度。
  Semaphore chunkSlots_;  // Active Chunk budget shared by all chain scans, including CAS and IO.
  // 本轮收集专用的分桶协程锁，跨进程更新仍要比对版本。
  std::unique_ptr<CoUniqueLockManager> pendingLocks_;  // Collect only; same-Chunk waiters hold no IO slot.
  // 整表扫描任一链失败后通知其他链在下一页前收尾。
  std::atomic<bool> failed_{false};
  // 跨链累计完成页的列举量，供进度日志采样。
  std::atomic<uint64_t> scanned_{0};
  // 跨链累计实际删除的 Blob 数，独立于每链的结果对象。
  std::atomic<uint64_t> removed_{0};
  // 子任务全部返回后才合并各链增量，错误返回时仍由外层读取。
  TableStatsDelta statsDelta_;
};

// 并发推进可运行的链，区分整表失败与分片可重试失败。
CoTryTask<CandidatePassResult> CandidatePass::run(std::span<ChainScanCursor> cursors) {
  // 是否由调用者保管游标决定本轮能否保留进度后再试。
  const bool sliced = !cursors.empty();
  // 整表调用为每条 SSD 链创建从头开始的临时游标。
  std::vector<ChainScanCursor> local(sliced ? 0 : keys_.chains().size());
  // 临时游标存活到所有链任务汇合。
  if (!sliced) cursors = local;
  // 每条链独占一个结果槽，扫描期间无需互斥合并计数。
  std::vector<CandidatePassResult> results(keys_.chains().size());
  // 同一链下标对应一份游标和结果，单链内按页串行推进。
  const auto scanChain = [&](size_t chain) -> CoTryTask<void> {
    // 收集模式从 Pending 键空间寻找可合并的线索。
    if (options_.mode == CandidatePassOptions::Mode::kCollect) {
      // 传入链下标以便识别分页器何时越过当前链。
      return collectPending(chain, cursors[chain], results[chain]);
    }
    // 检查和回收直接扫描指定 SSD 链上的候选键。
    return scanCandidates(keys_.chains()[chain], cursors[chain], results[chain]);
  };
  // 在每条链任务结束时登记失败，供下一次选链判断。
  const auto scan = [&](size_t chain) -> CoTryTask<void> {
    // 等待该链的分页操作完成，保留已写入结果槽的部分成果。
    auto part = co_await scanChain(chain);
    // 只有链级失败才进入退避，单项跳过由页内逻辑统计。
    if (!part) {
      // 整表扫描无法交还续扫游标，通知其他链停止开启新页。
      if (!sliced) failed_.store(true, std::memory_order_relaxed);
      // 分片调用保留失败页的入口，十秒后可重选该链，整表调用的临时游标随本轮销毁。
      cursors[chain].retryLater();
    }
    co_return part;
  };
  // 过滤完成和退避中的链，有限页扫描优先安排尚未重试的链。
  const std::vector<size_t> active = selectScanChains(cursors, options_.scan, std::identity{});
  std::vector<CoTryTask<void>> tasks;
  // 只为本轮选中的链创建任务。
  for (auto chain : active) tasks.push_back(scan(chain));
  // 用并发窗口等待所有已安排的链结束后再读取共享结果。
  auto parts = co_await folly::coro::collectAllWindowed(std::move(tasks), options_.scan.chainConcurrency);
  // 在传播错误前提取各链已生效的增量，并清空原槽防止重复累加。
  for (auto &part : results) statsDelta_ += std::exchange(part.statsDelta, {});
  CandidatePassResult result;
  // 按任务结果判定是中止整轮还是保留可续扫的部分进度。
  for (const auto &part : parts) {
    // 链失败时已完成的其他链不会回滚。
    if (!part) {
      // 整表调用直接上报失败，统计增量仍保存在本轮对象内。
      if (!sliced) co_return makeError(part.error());
      // 分片调用记录问题并继续合并其他链的成果。
      recordMaintenanceIssue(table_, metricWork(), part.error());
      ++result.skipped;
      XLOGF(WARN, "Candidate scan slice failed: table={} error={}", table_, part.error());
    }
  }
  // 把成功页和失败前的局部计数汇入本次结果。
  for (const auto &part : results) result += part;
  // 整表返回成功前还需确认整轮未超时。
  if (!sliced) CO_RETURN_ON_ERROR(running());
  // 分片可延后重试超时链，但显式停止仍要向外报告中断。
  if (stop_.load(std::memory_order_relaxed)) co_return makeError(StatusCode::kInterrupted);
  co_return result;
}

// 从 SSD 读取单个候选项并区分确实缺失与读取失败。
CoTryTask<std::optional<CandidateItem>> CandidatePass::read(const ChunkId &id) {
  // 首读和冲突重读都受同一个截止时间约束。
  CO_RETURN_ON_ERROR(running());
  // 用单元素批读取得同一版本的内容和标签。
  auto reads = co_await keys_.batchRead(table_, {&id, 1}, user_, deadline_);
  // 整批读取失败时没有可解释的逐项结果。
  CO_RETURN_ON_ERROR(reads);
  auto &read = reads->front();
  // 未读到内容时必须检查存储状态，避免把暂时故障误作可创建。
  if (!read.found) {
    // 只有明确缺块才允许收集方走首次创建路径。
    if (read.status.code() == StorageClientCode::kChunkNotFound) co_return std::nullopt;
    // 其他读错误交给上层保留工作或标记跳过。
    co_return makeError(std::move(read.status));
  }
  // 在内容离开读缓冲前解码，并核对版本和表布局。
  auto record = decodeCandidate(read, config_);
  // 校验失败时阻断后续读改写，不能回退到空记录创建分支。
  CO_RETURN_ON_ERROR(record);
  // 把版本与记录一起移交给后续条件操作。
  co_return CandidateItem{.record = std::move(*record), .etag = std::move(read.etag)};
}

// 将候选副本按原版本写回，成功后才能向调用方发出回收提示。
CoTryTask<ETag> CandidatePass::write(const ChunkId &id, const CandidateItem &item, CandidatePassResult *outResult) {
  // 检查和退役合并都可能耗时，写回前重新检查预算。
  CO_RETURN_ON_ERROR(running());
  // 序列化缓冲由当前协程持有，直到批写完成。
  auto bytes = serde::serialize(item.record);
  KeyStore::WriteOp op{
      .chunkId = id,
      // 写请求只借用序列化字节，不另行持有记录对象。
      .data = {reinterpret_cast<const uint8_t *>(bytes.data()), bytes.size()},
      // 更新须匹配点读版本，防止覆盖其他维护者新置的退役位。
      .expectedTag = item.etag,
      // 空版本只允许首次创建，若被抢先创建则返回冲突。
      .failIfExists = item.etag.empty(),
  };
  // KeyStore 会把重发时命中自身目标版本的冲突认作成功，这里只处理它交回的最终状态。
  CO_RETURN_ON_ERROR(co_await keys_.batchWrite(table_, {&op, 1}, user_, deadline_));
  // 再检查单项状态，条件冲突由调用路径决定是否重读。
  if (!op.result.isOK()) co_return makeError(std::move(op.result));
  // 成功却没有新版本时不能安全地安排后续条件删除。
  if (op.resultEtag.empty()) co_return makeError(StatusCode::kDataCorruption, "Candidate write returned no ETag");
  // 回收轮自行处理到期项，只有启用提示的其他轮次才向队列提供线索。
  if (options_.collectReclaimHints && options_.mode != CandidatePassOptions::Mode::kReclaim) {
    // 收集方写回检查失败状态时不接收提示，即使位图已满也不在此入队。
    maybeRecordReclaimHint(id, item.record, outResult != nullptr ? &outResult->reclaimHints : nullptr);
  }
  // 把本次写入安装的版本交给回收准备阶段。
  co_return std::move(op.resultEtag);
}

// 按精确版本删除残留候选项，避免清理掉并发写入的新状态。
CoTryTask<uint64_t> CandidatePass::remove(const ChunkId &id, const ETag &etag) {
  // 物理块已缺失时清理元数据仍受停止和超时限制。
  CO_RETURN_ON_ERROR(running());
  // 将点读得到的标签附在 SSD 删除操作上。
  KeyStore::RemoveOp op{.chunkId = id, .expectedTag = etag, .result = Status::OK};
  // 等待条件删除返回，整批错误直接终止本次清理。
  CO_RETURN_ON_ERROR(co_await keys_.batchRemove(table_, {&op, 1}, user_, deadline_));
  // 单项冲突不能改用无条件删除，留待重新读取。
  if (!op.result.isOK()) co_return makeError(std::move(op.result));
  // 以实际移除数区分本次清理与并发方已完成的清理。
  co_return op.numRemoved;
}

// 对一个历史位置执行完整引用检查，并验证检查所用的物理链。
CoTryTask<ChunkInspection> CandidatePass::inspect(const CandidateHints &hint, FooterReadLayout layout) {
  // 在申请缓冲和读取 HDD 之前确认本轮仍可继续。
  CO_RETURN_ON_ERROR(running());
  // 用块标识、表的链表编号和原始版本构造检查目标。
  ChunkInspectionRequest request{.uuid = hint.uuid,
                                 .tableId = config_.chunk_chain_table_id(),
                                 .version = flat::ChainTableVersion(hint.version),
                                 // 即使提示键已命中也要读取尾部其余键，才能计算完整存活字节数。
                                 .checkMode = PendingCheckMode::kAllKeys,
                                 // 提供布局提示以缩小尾部读取范围。
                                 .layout = layout,
                                 // 只有结算未闭合分配时才将全部尾部键纳入可退役范围。
                                 .hintAllFooterKeys = hint.settleUnclosed};
  // 带上旧式删除提示中的键，限定普通检查可置位的条目。
  for (const auto &key : hint.keys) request.keys.push_back(key);
  // 借助共享缓冲读取尾部并在 SSD 核实当前键位置。
  auto inspection = co_await inspectChunk(keys_, chunks_, allocator_, table_, request, config_, user_, deadline_);
  // 调度或路由失败时没有可供消费的检查结果。
  CO_RETURN_ON_ERROR(inspection);
  // 检查解析出的链必须与线索一致，避免对错误位置作出回收判断。
  if (inspection->chunk.chainId != hint.chain) {
    co_return makeError(StorageClientCode::kRoutingError, "Candidate historical chain mismatch");
  }
  // 保留检查内部状态和缺块标记，由不同调用路径分别处理。
  co_return inspection;
}

// Old RemoveRef hints have no exact offsets. Inspect the Footer, but retire only hinted keys' unreferenced entries.
// Allocation and explicit refs never read KeyRecords here.
// A complete reference check of the chunk: entries of hint keys (all keys when settling) no KeyRecord references.
// 将完整引用检查转换为退役位图，并在检查失败时尝试撤销旧观测。
CoTryTask<ChunkInspection> CandidatePass::inspectUnreferenced(const CandidateHints &hint, CandidateItem &item) {
  // 首次登记时优先使用 Pending 已提供的长度信息。
  FooterReadLayout layout = hint.layout;
  // 已有候选项则采用它保存的布局或旧格式回退值。
  if (!item.etag.empty()) layout = item.record.footerLayout(config_.chunk_size());
  // 核实尾部列出的键以及提示中的键当前是否仍引用该块。
  auto inspection = co_await inspect(hint, layout);
  // 统一处理协程失败和返回对象内部的检查错误。
  Status status = inspection ? inspection->status : inspection.error();
  // 缺块交给外层清理，只有存在的块才需要验证目录证据。
  if (inspection && status.isOK() && !inspection->hddMissing) {
    // 必须有完整字节数、可合并的位图和一致的目录才能按序号置位。
    if (!inspection->references.liveBytes.has_value() || !inspection->footerOffsets ||
        inspection->references.unreferencedHintEntries.empty() ||
        (!item.etag.empty() && item.record.offsets != *inspection->footerOffsets)) {
      // 证据不全或目录错位会使退役标记指向错误条目，按损坏拒绝合并。
      status = Status(StatusCode::kDataCorruption, "Incomplete or mismatched Footer directory for a reference check");
    }
  }
  // 失败时不能把本次检查当作新的零引用依据。
  if (!status.isOK()) {
    // 只有已有候选项才需要写回检查失败后的状态。
    if (!item.etag.empty()) {
      // 空检查使非满位图的旧计时失效，满位图仍独立证明零引用。
      observe(item.record, {});
      // 按原版本写回且不收集提示，若写失败则先返回写错误。
      CO_RETURN_ON_ERROR(co_await write(makeCandidateChunkId(table_, hint.uuid), item, /*outResult=*/nullptr));
    }
    // 向收集方报告检查失败，相关 Pending 不会被确认。
    co_return makeError(std::move(status));
  }
  co_return inspection;
}

// 对页内合并后的一个物理块执行收集，成功才允许确认依赖它的 Pending。
CoTryTask<CandidatePassResult> CandidatePass::collectChunk(const CandidateHints &hint) {
  // Cross-process updates still use CAS. Waiters hold no Chunk slot; every holder shares this pass's deadline.
  // 先按 UUID 取得本轮分桶锁，同块及哈希碰撞的协程排队时不占块额度。
  auto lock = co_await pendingLocks_->co_scoped_lock(hint.uuid);
  // 在锁内申请共享额度，离开作用域时先归还额度再释放锁。
  SemaphoreGuard guard(chunkSlots_);
  // 分桶锁本身没有超时，拿锁后只用截止前剩余的时间等待额度。
  if (!co_await guard.coTryWaitFor(deadline_.timePoint() - SteadyClock::now()))
    // 未取得额度就退出，关联的 Pending 留待以后处理。
    co_return makeError(deadlineExceeded("Pending chunk slot"));
  // 获取额度后复查停止和超时状态，避免等待期间已过期仍发起删除。
  CO_RETURN_ON_ERROR(running());
  // No KeyRecord references the chunk now or later: delete the Blob without a Candidate. Removing an absent Blob
  // succeeds. A RemoveRef for it in the same page only adds that fact (see AllocationOutcome::unpublishedBitmap).
  // 同一候选键既用于清理历史登记，也用于正常合并退役证据。
  const auto id = makeCandidateChunkId(table_, hint.uuid);
  // 只有闭合结果证明整个块均未发布且上游允许删除时才会进入此分支。
  if (hint.closed && hint.closed->allUnpublished()) {
    // 按历史链和完整数据键限定单块删除范围。
    ChunkStore::RemoveOp blob{.chunkId = makeBlobId(table_, hint.uuid), .chainId = hint.chain};
    // 先等待 HDD 删除，失败时仍保留候选记录和 Pending。
    CO_RETURN_ON_ERROR(co_await chunks_.batchRemove(table_, {&blob, 1}, user_, deadline_));
    // 批请求返回后还需确认这个块的单项删除状态。
    if (!blob.result.isOK()) co_return makeError(std::move(blob.result));
    // 已缺失时移除数为零，仍可继续清理早先登记的候选项。
    CandidatePassResult result{.blobsRemoved = blob.numRemoved};
    // A RemoveRef consumed in an earlier pass may have registered the chunk with a partial bitmap. Nothing would
    // remove that Candidate once its Blob is gone: a bitmap-only Reclaim never selects it, and HDD inventory never
    // lists it. A conflict keeps the Pending for the next pass.
    // 重新查找此前删除提示可能创建的部分退役记录。
    auto found = co_await read(id);
    // 查询失败时保留 Pending，下次可安全重放空删除。
    CO_RETURN_ON_ERROR(found);
    // 已无候选记录时无需再次发起 SSD 删除。
    if (found->has_value()) {
      // 仅移除刚读到的版本，让并发更新引发冲突并保留重试机会。
      auto removed = co_await remove(id, (*found)->etag);
      // 版本变化时即使数据已经删除，也要留住分配记录供下轮清理。
      CO_RETURN_ON_ERROR(removed);
      // 分开记录 SSD 与 HDD 实际删除数。
      result.candidatesRemoved = *removed;
    }
    co_return result;
  }
  // 常规路径先取得当前候选副本，避免重新初始化已累积的退役位。
  auto found = co_await read(id);
  // 无法确定候选项是否存在时，不能从空位图开始合并。
  CO_RETURN_ON_ERROR(found);
  // 不存在时使用空标签标识待创建状态。
  CandidateItem item = found->has_value() ? std::move(**found) : CandidateItem{};
  // 已登记链与历史路由不符时，拒绝合并来自另一物理位置的证据。
  if (!item.etag.empty() && item.record.chainId != hint.chain) {
    co_return makeError(StatusCode::kDataCorruption, "Candidate chain conflicts with Pending");
  }

  // 保存本轮完整检查，写冲突时不能把这份快照套到新版本。
  std::optional<ChunkInspection> observation;
  // 旧式删除提示或已到结算年龄的未闭合分配才触发引用核查，单纯登记分配不查键。
  if (hint.hasLegacyRemoveRef || hint.settleUnclosed) {
    // 从尾部和键记录提取可以安全置位的无引用条目。
    auto inspected = co_await inspectUnreferenced(hint, item);
    // 证据无法核实就退出，不消费相关 Pending。
    CO_RETURN_ON_ERROR(inspected);
    // 存储确认 Blob 已缺失后不再尝试建立候选目录。
    if (inspected->hddMissing) {
      XLOGF_EVERY_MS(WARN, kErrorLogIntervalMs, "Pending Blob missing: table={} chunk={}", table_, hint.uuid);
      // A Candidate of a deleted Blob would stay forever where only full bitmaps are reclaimed.
      // 缺块作为已处理结果返回，避免同一提示无限重试。
      CandidatePassResult missing{.missing = 1};
      // 若先前存在候选记录，则清理失去数据块的元数据。
      if (!item.etag.empty()) {
        // 条件删除只针对检查前读到的版本。
        auto removed = co_await remove(id, item.etag);
        // 清理冲突让本块返回失败，下轮需重新确认候选版本。
        CO_RETURN_ON_ERROR(removed);
        // 按实际清理数更新缺块结果。
        missing.candidatesRemoved = *removed;
      }
      co_return missing;
    }
    // 保留检查所得目录、长度和退役位，供后续统一合并。
    observation = std::move(*inspected);
  }
  // A repeated or late Allocation only ensures registration; never reset bits or check timestamps.
  // 闭合分配即使没有显式删除提示，也可能提供未发布位置。
  const bool retiresUnpublished = hint.closed && !hint.closed->unpublished.empty();
  // 已登记且没有任何新证据时直接成功，保留原位图和检查时间。
  if (!item.etag.empty() && hint.retiredRanges.empty() && !retiresUnpublished && !observation)
    co_return CandidatePassResult{};
  // 首次登记优先复用刚检查过的尾部目录，避免重复读取 HDD。
  if (item.etag.empty() && observation && observation->footerOffsets) {
    // 接管有序载荷边界，检查结果中独立的引用位图仍供后续使用。
    item.record.offsets = std::move(*observation->footerOffsets);
    // 将实测整块和尾部长度一起保存。
    item.record.blobLength = observation->layout.blobLength;
    item.record.footerLength = observation->layout.footerLength;
  // 没有检查目录时，仅在闭合分配给出边界且布局有效时走免读路径。
  } else if (item.etag.empty() && hint.closed && !hint.closed->offsets.empty() &&
             hint.layout.valid(config_.chunk_size(), config_.footer_reserved())) {
    // The Allocation's entry lengths and Blob layout replace the Footer read; Compaction verifies them against the
    // Footer before merging.
    // 按分配时的条目长度还原目录，编号与未发布位一致。
    item.record.offsets = hint.closed->offsets;
    // 同步记下分配记录提供的物理长度提示。
    item.record.blobLength = hint.layout.blobLength;
    item.record.footerLength = hint.layout.footerLength;
  // 首次登记仍缺目录时才单独读取 Blob 尾部。
  } else if (item.etag.empty()) {
    // 读取前复查剩余时间，失败则不创建空记录。
    CO_RETURN_ON_ERROR(running());
    // 用表和块标识定位真实数据键，区别于 SSD 候选键。
    const auto blob = makeBlobId(table_, hint.uuid);
    // 将目标链、布局提示和表的读取上限一并交给批量尾部读取器。
    auto footers = co_await batchReadFooters(chunks_,
                                             allocator_,
                                             table_,
                                             {&blob, 1},
                                             {&hint.chain, 1},
                                             {&hint.layout, 1},
                                             config_.chunk_size(),
                                             config_.footer_reserved(),
                                             user_,
                                             deadline_);
    // 批读失败时不能继续访问单项结果。
    CO_RETURN_ON_ERROR(footers);
    const auto &footer = footers->front();
    // 缺块无需新建候选项，此时也没有旧候选记录待删。
    if (footer.isMissing()) {
      XLOGF_EVERY_MS(WARN, kErrorLogIntervalMs, "Pending Blob missing: table={} chunk={}", table_, hint.uuid);
      // 返回缺块计数让页内其他工作继续。
      co_return CandidatePassResult{.missing = 1};
    }
    // 核对表前缀、键及载荷范围，提取能按偏移编号的目录。
    auto directory = footerDirectory(footer, table_);
    // 拒绝把损坏的尾部写进候选记录。
    CO_RETURN_ON_ERROR(directory);
    // 以读取结果中的实际边界和长度替代原先的布局提示。
    item.record.offsets = std::move(directory->offsets);
    item.record.blobLength = footer.blobLength;
    // 保存尾部线上编码长度，避免将预留空间误作实际开销。
    item.record.footerLength = footer.footer.wireSize();
  }
  // 路由和位图只在首次创建时初始化，重放不能清空既有退役证据。
  if (item.etag.empty()) {
    // 空目录无法确定条目编号，载荷末端也不能越过表的数据区。
    if (item.record.offsets.empty() || item.record.payloadBytes() > config_.chunkDataCapacity()) {
      co_return makeError(StatusCode::kDataCorruption, "Candidate requires contiguous payload within capacity");
    }
    // 固定物理链及其链表编号和版本，供以后按历史路由复核。
    item.record.chainId = hint.chain;
    item.record.chunkChainTableId = config_.chunk_chain_table_id().toUnderType();
    item.record.chunkChainTableVersion = hint.version;
    // 保存数据容量作为后续解码和观测校验的上界。
    item.record.capacityBytes = config_.chunkDataCapacity();
    // 目录最后一个边界没有对应条目，按其余边界数量分配全零位图。
    item.record.retired.resize(Bits::blockCount(item.record.offsets.size() - 1), 0);
  }
  // The directory comes from a Footer (read now or when the Candidate was created) unless it was built from this
  // Allocation's lengths. A different entry count means the numbering does not match: retire nothing. This checks
  // only this chunk; its first group index comes from earlier chunks' entryCounts, trusted like the outcome itself.
  // 闭合结果给出的块内条目数必须与目录相符，才能把未发布编号当作位下标。
  if (hint.closed && hint.closed->entries != item.record.offsets.size() - 1) {
    // 编号不一致时整块拒绝写回，将实际数量带入错误供定位。
    co_return makeError(StatusCode::kDataCorruption,
                        fmt::format("Allocation entryCounts {} differs from the {} entries of the Footer directory",
                                    hint.closed->entries,
                                    item.record.offsets.size() - 1));
  }

  // 仅可重放的置位操作在冲突后重试，每轮都从最新副本重新合并。
  while (true) {
    // 留下本轮合并前的快照，识别重复提示造成的无变化写入。
    const auto previousBits = item.record.retired;
    // 逐个核对精确旧位置，任一范围错位都放弃整份副本。
    for (const auto &range : hint.retiredRanges) CO_RETURN_ON_ERROR(item.record.retire(range.offset, range.size));
    // In range: the entry count matches the directory, which sizes the bitmap.
    // 闭合结果与精确删除提示可能指向同一项，重复置位不改变其他条目。
    if (hint.closed) {
      // 将已转换为块内编号的未发布项并入已有退役位图。
      for (auto entry : hint.closed->unpublished) Bits::set(item.record.retired.data(), entry);
    }
    // 完整检查同时更新逐项证据和整块观测状态。
    if (observation) {
      // 两份位图使用相同目录，逐字合并对应条目。
      for (size_t i = 0; i < item.record.retired.size(); ++i) {
        // 按位或保留此前证据，检查没有覆盖的旧退役位不会丢失。
        item.record.retired[i] |= observation->references.unreferencedHintEntries[i];
      }
      // 位图已满却仍观测到存活数据时，两种证据相互矛盾。
      if (item.record.fullyRetired() && observation->references.liveBytes.value_or(0)) {
        // 上报损坏和存活字节数，后续状态更新仍以满位图为准。
        reportFullBitmapLiveBytes(table_, metricWork(), hint.uuid, *observation->references.liveBytes);
      }
      // 即使没有新增位，也要写回这次检查的观测时间和结果。
      observe(item.record, *observation);
    } else {
      // 没有新观测且旧记录位图未变时免写，新建的全零记录仍需登记。
      if (!item.etag.empty() && item.record.retired == previousBits) co_return CandidatePassResult{};
      // The write that fills the bitmap also records the zero observation that starts the reader grace.
      // 补齐最后一个退役位时同步记零，已有连续零观测的块沿用原起点。
      if (item.record.fullyRetired()) item.record.recordObservation(UtcTime::now().toMicroseconds(), 0);
    }
    // 预备成功结果，只有写入成功才把更新次数交给页级汇总。
    CandidatePassResult result{.updated = 1};
    // 用原版本提交合并结果，成功后按配置附带快速回收提示。
    auto written = co_await write(id, item, &result);
    // 成功即结束该块任务，作用域退出时归还额度并解锁。
    if (written) {
      co_return result;
    }
    // 非条件冲突直接报错，带检查快照的冲突也必须留到后续重新检查。
    if (!KeyStore::isWriteConflict(written.error()) || observation) co_return makeError(std::move(written.error()));
    // 收集冲突每次等一毫秒，期间保留锁和额度，重读受停止标记和截止时间限制，没有固定轮数。
    co_await folly::coro::sleep(kCasBackoff);
    // 再读最新版本以保留竞争者写入的位和观测状态。
    found = co_await read(id);
    // 重读出错时不能继续沿用冲突前的副本。
    CO_RETURN_ON_ERROR(found);
    // Do not recreate a concurrently removed Candidate from an old initialization.
    // 并发回收已移除记录时禁止拿旧目录重建候选项。
    if (!found->has_value()) co_return makeError(StorageClientCode::kChunkNotFound);
    // 只有物理链和偏移目录保持不变，才可重放相同的条目范围。
    if ((**found).record.chainId != hint.chain || (**found).record.offsets != item.record.offsets) {
      co_return makeError(StatusCode::kDataCorruption, "Candidate immutable metadata changed");
    }
    // 用新版本整体替换旧副本，下一轮重新计算本次置位差异。
    item = std::move(**found);
  }
}

// 按链逐页归并 Pending，并在全部所需操作成功后按原版本确认每条记录。
CoTryTask<void> CandidatePass::collectPending(size_t chainIndex,
                                              ChainScanCursor &progress,
                                              CandidatePassResult &result) {
  // 沿用该链上次完成页的排他上界，未设置时从表范围末端开始。
  PendingScanCursor cursor{.chainIndex = chainIndex, .end = progress.end};
  // 页数上限为零时持续扫描至链末，否则用外部游标留住下一页。
  for (uint32_t pages = 0; !options_.scan.pagesPerChain || pages < options_.scan.pagesPerChain; ++pages) {
    // 整表模式下其他链已失败就不再开新页，由汇合处报告原错误。
    if (failed_.load(std::memory_order_relaxed)) co_return Void{};
    // 每次列举前检查整轮停止和截止时间。
    CO_RETURN_ON_ERROR(running());
    // 读取一页已校验的 Pending，内联值不完整的项由分页器补读。
    auto page = co_await scanPendingPage(keys_, table_, cursor, options_.scan.pageSize, user_, deadline_);
    // 页级失败时不推进对外游标，便于分片重试。
    CO_RETURN_ON_ERROR(page);
    // 按发现量统计扫描规模，包括无法解码的记录。
    result.scanned += page->records.numDiscovered;
    // 无效记录和单项读失败未进入处理列表，仍计入跳过量。
    result.skipped += page->records.numInvalid + page->records.numReadFailed;
    // 本页使用同一份管理端路由快照解析各历史版本。
    auto routing = chunks_.mgmtdClient().getRoutingInfo();
    // 无路由快照无法定位任何块，整页交给上层重试。
    if (!routing) co_return makeError(StorageClientCode::kRoutingError);
    // 后续依赖下标只引用成功解码且有版本的记录。
    auto &items = page->records.items;
    // 对同页记录使用统一的 UTC 时间判龄。
    const uint64_t nowUs = UtcTime::now().toMicroseconds();
    // 将最小年龄换算为与 Pending 时间戳相同的微秒单位。
    const uint64_t minAgeUs = options_.pendingMinAge.asUs().count();
    // 只有设置结算等待时间才允许核实未闭合分配的全部条目。
    const bool settle = options_.settleUnclosedAfter.has_value();
    // 结算等待期不能短于普通分配的最小年龄。
    const uint64_t settleAgeUs =
        settle ? std::max(minAgeUs, uint64_t(options_.settleUnclosedAfter->asUs().count())) : 0;
    // An unclosed Allocation is handled at the settle age, or at minAgeUs when this pass settles nothing.
    // 未开启结算时，到最小年龄只需登记该分配的块。
    const uint64_t unclosedAgeUs = settle ? settleAgeUs : minAgeUs;
    // 每条记录先视为可以确认，任何等待或失败都只会撤销资格。
    std::vector<bool> pendingComplete(items.size(), true);
    // 页内块任务共用合并后的线索，直到所有协程结束。
    std::vector<CandidateHints> hints;
    // 用物理链和块标识映射到线索下标，避免不同链的相同 UUID 混用。
    folly::F14FastMap<std::pair<flat::ChainId, Uuid>, size_t> indices;
    // 逐条建立 Pending 到块任务的依赖，一条记录可能跨多个块。
    for (size_t i = 0; i < items.size(); ++i) {
      const auto &record = items[i].record;
      // A time base in the future is too young at any age limit.
      // 写入方时间在未来时不能以无符号差值推断年龄。
      const bool future = nowUs < record.createTimestampUs;
      // 未来时间的积压年龄按零展示，实际放行另看未来标记。
      const auto age = future ? 0 : nowUs - record.createTimestampUs;
      // 即使最小年龄为零，也不把未来时间认作已到龄。
      const bool tooYoung = future || age < minAgeUs;
      // 仅缺少发布结果的分配需要等待结算，普通删除提示不走此规则。
      const bool settleUnclosed = settle && record.kind == PendingKind::kAllocation && !record.outcome;
      // The settle age must hold by the storage clock too, so a writer whose clock runs behind cannot make a group
      // whose publications may still land look old enough.
      // 取列举元数据中的存储时间作为第二个判龄依据，负值按缺失处理。
      const auto storedUs = static_cast<uint64_t>(std::max<int64_t>(0, items[i].storedAt.toMicroseconds()));
      // No storage time is no evidence of age: keep waiting.
      // 存储时间未知、在未来或等待不足时都不允许结算。
      const bool storedYoung = !storedUs || nowUs < storedUs || nowUs - storedUs < settleAgeUs;
      // 所有删除提示按记录归入待处理量，缺少范围的块稍后仍需单独判龄。
      if (record.kind != PendingKind::kAllocation) {
        result.pendingBacklog.ready.add(age);
      // 未闭合分配等待适用年龄，开启结算后还需存储时间达标。
      } else if (!record.outcome && (future || age < unclosedAgeUs || (settleUnclosed && storedYoung))) {
        result.pendingBacklog.unclosed.add(age);
      // 其余未到最小年龄的分配归为普通等待。
      } else if (tooYoung) {
        result.pendingBacklog.young.add(age);
      } else {
        // 通过当前记录级年龄检查的分配计入待处理量。
        result.pendingBacklog.ready.add(age);
      }
      // 分配必须满足最小年龄，未闭合结算还要同时满足两个时间来源。
      if (record.kind == PendingKind::kAllocation &&
          (tooYoung || (settleUnclosed && (age < settleAgeUs || storedYoung)))) {
        // 撤销本页确认资格，留给后续扫描重新判龄。
        pendingComplete[i] = false;
        continue;
      }
      // 使用 Pending 中保存的分配版本，避免当前链表变化导致重新映射。
      const auto version = flat::ChainTableVersion(static_cast<uint32_t>(record.chunkChainTableVersion));
      // 在本页快照中查找表配置指定的历史链表。
      const auto *route =
          ChunkStore::findHistoricalChainTable(routing->raw().get(), config_.chunk_chain_table_id(), version);
      // 链表编号不一致或历史版本不可用时不能定位正确的数据链。
      if (record.chunkChainTableId != config_.chunk_chain_table_id().toUnderType() || !route) {
        // 保留整条 Pending，防止丢掉尚未处理的旧位置。
        pendingComplete[i] = false;
        ++result.skipped;
        // 把单条路由异常归入收集任务，其余记录仍可继续。
        recordMaintenanceIssue(table_, "pending", Status(StorageClientCode::kRoutingError));
        XLOGF_EVERY_MS(WARN,
                       kErrorLogIntervalMs,
                       "Pending route unavailable or mismatched: table={} pending={} chain_table={} version={} "
                       "expected_chain_table={}",
                       table_,
                       items[i].pendingChunkId,
                       static_cast<uint32_t>(record.chunkChainTableId),
                       version,
                       config_.chunk_chain_table_id());
        // 跳过本记录的全部块，避免解引用不可用的路由。
        continue;
      }
      // Allocation length arrays use the same indices as chunkUuids.
      // Old or incomplete records have no usable arrays; do not index them.
      // 仅当两个长度数组都与分配块列表等长时才按块读取布局。
      const bool hasAllocationLengths = record.kind == PendingKind::kAllocation &&
                                        record.blobLengths.size() == record.chunkUuids.size() &&
                                        record.footerLengths.size() == record.chunkUuids.size();
      // Index refs once instead of scanning all refs for every Chunk.
      // Allocation and legacy hints have no refs and need no index.
      // 标记每块是否有明确范围，决定是否需要兼容检查。
      folly::small_vector<bool, 4> chunksWithRefs;
      // 将记录内块下标转换为页内合并后的任务下标。
      folly::small_vector<size_t, 4> hintIndices;
      // 没有精确范围时无需分配这两组索引。
      if (!record.refs.empty()) {
        // 先把所有块视作没有范围，再用已校验的引用下标标出命中项。
        chunksWithRefs.resize(record.chunkUuids.size(), false);
        hintIndices.resize(record.chunkUuids.size());
        // 一次遍历建立存在性标记，避免每个块重新扫描引用列表。
        for (const auto &ref : record.refs) chunksWithRefs[ref.chunkIndex] = true;
      }
      // Validated by scanPendingPage: a closed record has one entry range per Chunk.
      // 有闭合结果才需要把组内发布位切成各块的半开区间。
      const auto entryRanges =
          record.outcome ? allocationEntryRanges(*record.outcome) : std::vector<AllocationEntryRange>{};
      // 逐块判定是否需要登记、删除或留待下一轮。
      for (size_t c = 0; c < record.chunkUuids.size(); ++c) {
        // 判断当前块是否可以直接按精确位置退役。
        const bool hasRef = !chunksWithRefs.empty() && chunksWithRefs[c];
        // 缺少范围的旧式删除提示要等最小年龄，精确范围可立即处理。
        if (record.kind == PendingKind::kRemoveRef && !hasRef && tooYoung) {
          // 一个块尚需等待就不能确认整条提示，但仍可推进其他块。
          pendingComplete[i] = false;
          continue;
        }
        // 暂存当前块的闭合计划，未闭合分配和删除提示没有此计划。
        std::optional<ClosedChunk> closed;
        // 已知发布结果时可在访问存储前筛掉无需操作的块。
        if (record.outcome) {
          // 长度数组不全时传未知布局，避免越界或误用其他块的长度。
          const auto layout = hasAllocationLengths ? FooterReadLayout{record.blobLengths[c], record.footerLengths[c]}
                                                   : FooterReadLayout{};
          // 结合组内范围与压缩门槛判断本块是否需要维护。
          closed = planClosedChunk(record, entryRanges[c], layout, config_, options_.compactUtilizationThreshold);
          // 全发布且无需压缩登记的块不阻碍整条记录确认。
          if (!closed) continue;  // Fully published and not small: nothing to register.
          // 整块均未发布但删除被禁用时，不能先丢掉唯一清理线索。
          if (closed->allUnpublished() && !options_.removeUnpublished) {
            // 保留该 Pending，待删除开关开启再处理。
            pendingComplete[i] = false;  // Deletion is off: keep the Pending until it is on.
            continue;
          }
        }
        Uuid uuid;
        // 将已校验的原始 UUID 字节恢复为映射器使用的块标识。
        std::memcpy(uuid.data, record.chunkUuids[c].data(), sizeof(uuid.data));
        // 映射使用完整 Blob 键，不能拿候选键计算数据链。
        auto blob = makeBlobId(table_, uuid);
        // 在历史链表的链数范围内选择实际 HDD 链。
        auto chain = route->chains[chunks_.chainMapper()->mapToIndex(table_, blob, route->chains.size())];
        // 同一物理块只分配一个任务下标，后续线索复用它。
        auto [index, inserted] = indices.try_emplace(std::make_pair(chain, uuid), hints.size());
        // 首次遇到该块时保存其定位所需的链和历史版本。
        if (inserted) hints.push_back({.uuid = uuid, .chain = chain, .version = version.toUnderType()});
        // 取得合并目标，把本记录的证据追加到页内任务。
        auto &hint = hints[index->second];
        // Several Pending records may refer to this same immutable Blob.
        // Keep the first layout with valid bounds; reads still verify it against storage.
        // Missing/invalid layouts fall back to storage discovery when reading the Footer.
        // 只有现有提示不可用时才尝试用分配长度补齐布局。
        if (hasAllocationLengths && !hint.layout.valid(config_.chunk_size(), config_.footer_reserved())) {
          hint.layout = {record.blobLengths[c], record.footerLengths[c]};
        }
        // 反向记录所有依赖该块的 Pending，便于任务失败时逐条撤销确认。
        hint.pendingIndices.push_back(i);
        // 保留闭合分配的条目计划，后续可与删除提示一起处理。
        if (closed) hint.closed = std::move(closed);
        // 任一来源要求结算时，检查范围扩大到尾部的全部键。
        if (settleUnclosed) hint.settleUnclosed = true;
        // 记下含精确范围的块对应的任务，供下一个循环分发。
        if (hasRef) hintIndices[c] = index->second;
        // 只有本块缺精确范围的删除提示才需要按键核实。
        if (record.kind == PendingKind::kRemoveRef && !hasRef) {
          // 即使同页其他提示带有范围，也保留此次兼容检查要求。
          hint.hasLegacyRemoveRef = true;
          // 合并旧提示键，稍后统一去重。
          hint.keys.insert(hint.keys.end(), record.keys.begin(), record.keys.end());
        }
      }
      // Ref indices were validated by scanPendingPage; chunks with refs are never age-skipped.
      // 按引用中的块下标把每个旧位置分发到正确任务。
      for (const auto &ref : record.refs) {
        // 保留原始字节偏移和长度，交由候选目录验证是否匹配整项。
        hints[hintIndices[ref.chunkIndex]].retiredRanges.push_back({.offset = ref.offset, .size = ref.size});
      }
    }
    std::vector<CoTryTask<CandidatePassResult>> tasks;
    // 所有线索合并完成后再创建借用它们的协程，避免容器扩容使引用失效。
    for (auto &hint : hints) {
      // 将相同键排到一起，消除同页重复提示带来的重复检查。
      std::sort(hint.keys.begin(), hint.keys.end());
      // 每个提示键只保留一份，缩小后续检查请求。
      hint.keys.erase(std::unique(hint.keys.begin(), hint.keys.end()), hint.keys.end());
      // 每个物理块只启动一次收集，任务顺序对应线索下标。
      tasks.push_back(collectChunk(hint));
    }
    // 等待本页全部块任务返回，各链还受共享信号量限制。
    auto handled = co_await folly::coro::collectAllWindowed(std::move(tasks), options_.scan.chainConcurrency);
    // 用任务原序号关联块结果和依赖它的 Pending。
    for (size_t i = 0; i < handled.size(); ++i) {
      // 成功块的实际变更和回收提示可直接并入链结果。
      if (handled[i]) {
        result += *handled[i];
      } else {
        // 单块失败按任务计一次跳过，其他块的成功修改仍然保留。
        ++result.skipped;
        // 本页不确认依赖失败块的 Pending，游标仍可越过它们，后续整轮再扫时可重放成功块。
        for (size_t pendingIndex : hints[i].pendingIndices) pendingComplete[pendingIndex] = false;
        // 上报单块故障，继续确认不受影响的记录。
        recordMaintenanceIssue(table_, "pending", handled[i].error());
        XLOGF_EVERY_MS(WARN,
                       kErrorLogIntervalMs,
                       "Candidate collect failed: table={} chunk={} error={}",
                       table_,
                       hints[i].uuid,
                       handled[i].error());
      }
    }
    // 确认前再次检查停止和超时，已写候选项可在后续扫描时复用。
    CO_RETURN_ON_ERROR(running());
    // 只为全部依赖都已满足的 Pending 组装条件删除。
    std::vector<KeyStore::RemoveOp> removes;
    // 删除批次跳过了尚不能确认的记录，需保留原页下标才能找到对应的统计依据。
    std::vector<size_t> removedItems;
    // 逐条复查最终确认资格，包含无需登记任何块的已完成分配。
    for (size_t i = 0; i < items.size(); ++i) {
      // 未到龄、路由异常或关联块失败的记录都不会进入删除批次。
      if (pendingComplete[i]) {
        // 删除目标使用本页读取的 Pending 键。
        removes.push_back({.chunkId = std::move(items[i].pendingChunkId),
                           // 绑定读取版本，防止误删写入方后来补齐发布结果的新版本。
                           .expectedTag = std::move(items[i].etag),
                           .result = Status::OK});
        // 保存原记录索引以便取回发布结果或删除范围。
        removedItems.push_back(i);
      }
    }
    // 等待 SSD 批量确认，批级失败时本页不推进游标。
    CO_RETURN_ON_ERROR(co_await keys_.batchRemove(table_, removes, user_, deadline_));
    // 每条条件删除独立返回结果，不能把整批成功当作全部已删。
    for (size_t r = 0; r < removes.size(); ++r) {
      const auto &op = removes[r];
      // 仅在单项成功时采纳存储返回的实际移除数。
      if (op.result.isOK()) {
        // 已被其他维护者移除的记录不会重复增加确认数。
        result.pendingFinished += op.numRemoved;
        // Count each Pending once: only the pass that removed it.
        // 仅真正删除该版本的一方按原记录产生表统计增量。
        if (op.numRemoved) result.statsDelta += pendingStatsDelta(items[removedItems[r]].record);
      } else {
        // 冲突时不追删替换版本，下轮必须按新内容重新判定。
        ++result.skipped;  // Never retry against a replacement Pending revision.
        // 记下确认失败，仍可完成本页其他记录。
        recordMaintenanceIssue(table_, "pending", op.result);
      }
    }
    // 本页已完成处理，单项失败不阻塞后续页。
    recordMaintenanceProgress(table_, "pending");
    // 分页器切到下一条链表示当前链已经扫完。
    if (page->next.chainIndex != chainIndex) {
      // 标记完成，让下一次分片选链跳过它。
      progress.done = true;
      break;
    }
    // 未到链末时接续分页器返回的降序上界。
    cursor = std::move(page->next);
    // 将已处理页的进度同步给外部游标，页预算耗尽后可继续。
    progress.end = cursor.end;
  }
  co_return Void{};
}

// 重新点读候选项，只有证据和等待时间都满足时才向对应槽位交付删除计划。
CoTryTask<CandidatePassResult> CandidatePass::checkCandidate(const ChunkId &id,
                                                             std::optional<PreparedReclaim> &reclaimItem) {
  // 每个并发任务启动时检查本轮是否仍允许运行。
  CO_RETURN_ON_ERROR(running());
  // 列举值或队列提示可能已过时，按键取得当前内容和版本。
  auto found = co_await read(id);
  // 点读失败时不允许依据旧提示继续删除。
  CO_RETURN_ON_ERROR(found);
  // 并发维护已移除候选项时没有工作可做。
  if (!found->has_value()) co_return CandidatePassResult{};
  // 后续修改只作用于本任务独占的候选副本。
  auto item = std::move(**found);
  // 在读到当前状态之后取时间，按该版本的观测起点判定。
  const auto now = static_cast<uint64_t>(UtcTime::now().toMicroseconds());
  // 最新记录可能已被其他任务刷新，需重新核对筛选条件和到期时间。
  if (!options_.needsInspection(item.record, now)) {
    CandidatePassResult deferred;
    // 记录延期原因对应的最早到期时间及满位图积压。
    deferCandidate(deferred, item.record, now);
    // 未到期直接返回，避免读取 HDD 或改写观测。
    co_return deferred;
  }
  // 满位图已经覆盖所有目录项，走独立的读者等待与回收路径。
  if (item.record.fullyRetired()) co_return co_await settleFullyRetired(id, item, now, reclaimItem);
  // 普通检查可以更新观测，只有回收模式能准备物理删除。
  const bool reclaim = options_.mode == CandidatePassOptions::Mode::kReclaim;
  // Capture the previous observation's age: this pass cannot start and finish the grace period.
  // 解码已确认非零起点属于完整零观测，先核对旧起点，防止本次刚发现零引用就删除数据。
  const bool waited = hasElapsed(now, item.record.unreferencedSinceUs, options_.reclaimGrace);
  // 从候选键核对表归属并提取对应的物理块标识。
  auto parsed = parseCandidateChunkId(table_, id);
  CO_RETURN_ON_ERROR(parsed);
  const Uuid uuid = *parsed;
  // 以记录保存的链和版本构造全量检查目标，不额外限定提示键。
  CandidateHints hint{.uuid = uuid,
                      .chain = item.record.chainId,
                      .version = static_cast<uint32_t>(item.record.chunkChainTableVersion)};
  // 按候选布局读取尾部并核实各键的当前位置，不能仅凭旧零观测删除。
  auto inspected = co_await inspect(hint, item.record.footerLayout(config_.chunk_size()));
  // 确认数据块缺失时只需清理遗留的 SSD 记录。
  if (inspected && inspected->hddMissing) {
    XLOGF_EVERY_MS(WARN, kErrorLogIntervalMs, "Candidate Blob missing: table={} chunk={}", table_, uuid);
    // 用检查前的版本清理，避免并发写入的新记录被误删。
    auto removed = co_await remove(id, item.etag);
    // 若检查期间候选版本改变，清理失败会转为本项跳过。
    CO_RETURN_ON_ERROR(removed);
    // 分别报告发现缺块和实际清理的候选数。
    co_return CandidatePassResult{.missing = 1, .candidatesRemoved = *removed};
  }
  // 有检查对象时由其中的可选字节数表达检查是否完整。
  if (inspected) {
    // 写入最新引用状态，目录吻合时顺带补齐旧记录的长度。
    observe(item.record, *inspected);
  } else {
    // 检查调用本身失败也要使非满位图之前的零观测失效。
    observe(item.record, {});
  }
  // Commit the observation against the pre-check revision before taking action.
  // 本轮观测更新只有在条件写成功后才计入结果。
  CandidatePassResult result{.updated = 1};
  // 将检查结果绑定到检查前读取的版本，阻止陈旧结果覆盖并发修改。
  auto written = co_await write(id, item, &result);
  // 版本冲突或其他写失败都不能继续安排删除。
  CO_RETURN_ON_ERROR(written);
  // 调用失败或缺少完整存活字节数时，本轮只记录检查问题。
  if (!inspected || !inspected->references.liveBytes.has_value()) {
    // 按错误来源选择内部检查状态或协程返回的错误。
    recordMaintenanceIssue(table_, metricWork(), inspected ? inspected->status : inspected.error());
    // 已写回不完整观测，同时记为一次跳过。
    result.skipped = 1;
    co_return result;
  }
  // 必须是回收轮、旧宽限期已满且新检查确认无引用，三者缺一就只保留观测。
  if (!reclaim || !waited || inspected->references.state != ReferenceState::kUnreferenced) co_return result;
  // 先准备历史链上的 Blob 删除，由批处理阶段统一发送。
  reclaimItem = PreparedReclaim{.blob = {.chunkId = makeBlobId(table_, uuid), .chainId = hint.chain},
                                // 候选清理要匹配刚写回的版本，不能再用检查前的标签。
                                .candidate = {.chunkId = id, .expectedTag = std::move(*written), .result = Status::OK},
                                // 保存物理长度，只有实际移除 Blob 才扣减容量。
                                .blobLength = item.record.blobLength,
                                // 此路径凭重新检查回收，不参与满位图积压统计。
                                .fullyRetired = std::nullopt};
  co_return result;
}

// 用历史链表重算目标链，供免读尾部的满位图路径验证删除位置。
Result<flat::ChainId> CandidatePass::resolveChain(const Uuid &uuid, uint32_t version) const {
  // 获取当前可见的路由快照，其中需包含记录指定的历史版本。
  auto routing = chunks_.mgmtdClient().getRoutingInfo();
  // 快照不可用时不能只凭候选记录中的链号发起删除。
  if (!routing) return makeError(StorageClientCode::kRoutingError, "Routing info unavailable");
  // 按当前表的链表编号和候选保存的版本查找原始映射。
  const auto *route = ChunkStore::findHistoricalChainTable(routing->raw().get(),
                                                           config_.chunk_chain_table_id(),
                                                           flat::ChainTableVersion(version));
  // 原版本缺失时上报路由错误，不改用最新版本猜测位置。
  if (!route) return makeError(StorageClientCode::kRoutingError, "Candidate historical route unavailable");
  // 构造与数据写入时相同格式的 Blob 键作为映射输入。
  const auto blob = makeBlobId(table_, uuid);
  // 以历史链数量计算索引，返回对应的物理链。
  return route->chains[chunks_.chainMapper()->mapToIndex(table_, blob, route->chains.size())];
}

// A full bitmap needs no inspection: no Footer or KeyRecord read. Start the grace if an older record lacks the
// zero observation; once it has elapsed, delete the Blob and then the Candidate at this revision. Only deletion
// needs the route.
// 对满位图补记零引用起点或在等待期结束后准备免检查删除。
CoTryTask<CandidatePassResult> CandidatePass::settleFullyRetired(const ChunkId &id,
                                                                 CandidateItem &item,
                                                                 uint64_t nowUs,
                                                                 std::optional<PreparedReclaim> &reclaimItem) {
  CandidatePassResult result;
  // 老记录可能已全部退役却没有可计算宽限期的零观测。
  if (!item.record.zeroObserved()) {
    // 从本次判定开始计时，不能把缺失的起点当作已经等足宽限期。
    item.record.recordObservation(nowUs, 0);
    // 按点读版本保存起点，写入失败时禁止继续回收。
    CO_RETURN_ON_ERROR(co_await write(id, item, &result));
    // 成功补记只算一次更新，尚未删除数据。
    result.updated = 1;
    // 将新开始等待的满位图纳入本轮积压。
    countReclaimBacklog(result, item.record, nowUs);
    // 启动计时的这次调用到此结束。
    co_return result;
  }
  // 检查模式不执行物理回收，回收模式也必须等足读者宽限期。
  if (options_.mode != CandidatePassOptions::Mode::kReclaim ||
      !hasElapsed(nowUs, item.record.unreferencedSinceUs, options_.reclaimGrace)) {
    // 尚不能删除时保留候选并更新延期统计。
    deferCandidate(result, item.record, nowUs);
    co_return result;
  }
  // 真正需要删除时才从表内候选键取出块标识。
  auto parsed = parseCandidateChunkId(table_, id);
  CO_RETURN_ON_ERROR(parsed);
  const Uuid uuid = *parsed;
  // Deletion must target the chain that holds the Blob.
  // 免检查路径没有尾部读取可供核对，需独立复算历史链。
  auto chain = resolveChain(uuid, item.record.chunkChainTableVersion);
  // 解析失败时终止本项，保留原候选记录。
  CO_RETURN_ON_ERROR(chain);
  // 候选保存的链必须等于历史映射结果。
  if (*chain != item.record.chainId) {
    // 拒绝向不一致的链发送删除，避免把错误链上的缺失当作清理成功。
    co_return makeError(StorageClientCode::kRoutingError, "Candidate historical chain mismatch");
  }
  // 把核验过的物理链和数据键交给批量删除阶段。
  reclaimItem = PreparedReclaim{.blob = {.chunkId = makeBlobId(table_, uuid), .chainId = *chain},
                                // 本路径没有刷新观测，清理时仍需匹配本次点读的标签。
                                .candidate = {.chunkId = id, .expectedTag = std::move(item.etag), .result = Status::OK},
                                // 将已知物理长度留给删除成功后的统计扣减。
                                .blobLength = item.record.blobLength,
                                // 把满位图记录移入计划，任一删除阶段失败都可据此计算积压。
                                .fullyRetired = std::move(item.record)};
  co_return result;
}

// 分两批依次删除 HDD 数据和 SSD 候选，逐项保留可恢复的失败状态。
CoTryTask<void> CandidatePass::reclaimPrepared(std::span<const PreparedReclaim> prepared, CandidatePassResult &result) {
  // 没有通过检查的删除计划时无需触发存储操作。
  if (prepared.empty()) co_return Void{};
  // 检查任务已汇合，发起第一批删除前复查运行状态。
  CO_RETURN_ON_ERROR(running());
  // 单独保存可由存储接口回填结果的 Blob 操作。
  std::vector<ChunkStore::RemoveOp> blobs;
  // 按计划顺序复制，使每个删除结果能映射回原记录。
  for (const auto &item : prepared) blobs.push_back(item.blob);
  // HDD 按链和 Blob 键删除，候选的 ETag 只约束下一批 SSD 清理，两批之间没有原子提交。
  CO_RETURN_ON_ERROR(co_await chunks_.batchRemove(table_, blobs, user_, deadline_));
  // 使用统一时间计算这批失败记录的等待年龄。
  const uint64_t nowUs = UtcTime::now().toMicroseconds();
  // 第二批仅收纳确认 Blob 删除成功的候选项。
  std::vector<KeyStore::RemoveOp> candidates;
  // 保存筛选后的候选下标到原计划下标的映射。
  std::vector<size_t> candidateIndices;
  // 逐项检查 HDD 返回值，单块失败不妨碍其他成功块清理。
  for (size_t i = 0; i < blobs.size(); ++i) {
    // 成功也可能表示块已不存在，此时仍可删除候选。
    if (blobs[i].result.isOK()) {
      // Removing an absent Blob succeeds (an empty range): a replay after a lost Candidate removal.
      // 以实际移除数量统计本次释放的 Blob。
      result.blobsRemoved += blobs[i].numRemoved;
      // 只有本次确实删除了数据，才调整表的物理统计。
      if (blobs[i].numRemoved) {
        // 已移除的物理块即使随后元数据清理失败也要扣减。
        result.statsDelta.hddBlobs -= blobs[i].numRemoved;
        // 按保存的实际长度扣减容量，未知长度按零处理。
        result.statsDelta.hddCapacityBytes -= static_cast<int64_t>(prepared[i].blobLength);
      }
      // 满位图免读路径在删除时才发现缺块，单独补计一次。
      if (prepared[i].fullyRetired && !blobs[i].numRemoved) ++result.missing;
      // 把对应版本的候选删除排入第二批。
      candidates.push_back(prepared[i].candidate);
      // 记住原计划位置，供第二阶段失败时取回满位图信息。
      candidateIndices.push_back(i);
    } else {
      // 数据删除未确认就保留候选，后续扫描可再次尝试。
      ++result.skipped;
      // 将单块删除错误归到当前维护任务。
      recordMaintenanceIssue(table_, metricWork(), blobs[i].result);
      XLOGF_EVERY_MS(WARN,
                     kErrorLogIntervalMs,
                     "Candidate Blob removal failed: table={} blob={} error={}",
                     table_,
                     blobs[i].chunkId,
                     blobs[i].result);
      // 失败的满位图仍在等待清理，需要计入积压。
      if (prepared[i].fullyRetired) countReclaimBacklog(result, *prepared[i].fullyRetired, nowUs);
    }
  }
  // Failed/uncertain Blob removals keep their Candidate. Successful ones use the
  // post-observation ETag, so a concurrent Candidate update survives this cleanup.
  // 两批之间若被停止，已释放的数据计数保留，候选可在下轮清理。
  CO_RETURN_ON_ERROR(running());
  // 仅按计划中的标签删除 SSD 记录，让并发更新的新版本留存。
  CO_RETURN_ON_ERROR(co_await keys_.batchRemove(table_, candidates, user_, deadline_));
  // 逐项处理条件删除结果，不能用 Blob 的成功数代替。
  for (size_t i = 0; i < candidates.size(); ++i) {
    const auto &op = candidates[i];
    // 只有存储确认成功才累计实际删除的候选数。
    if (op.result.isOK())
      result.candidatesRemoved += op.numRemoved;
    else {
      // A conflicting Candidate stays for the next pass, which removes the absent Blob again.
      // 版本冲突或其他错误均留待下一轮，不覆盖新版本。
      ++result.skipped;
      // 报告第二阶段失败，之前的物理扣减不会撤销。
      recordMaintenanceIssue(table_, metricWork(), op.result);
      XLOGF_EVERY_MS(WARN,
                     kErrorLogIntervalMs,
                     "Candidate removal failed: table={} candidate={} error={}",
                     table_,
                     op.chunkId,
                     op.result);
      // 经筛选后的下标需映射回原计划才能找到对应的满位图。
      const auto &fullyRetired = prepared[candidateIndices[i]].fullyRetired;
      // 数据已删但满位图记录仍在时，同样计作清理积压。
      if (fullyRetired) countReclaimBacklog(result, *fullyRetired, nowUs);
    }
  }
  // 单项删除错误已计入跳过量，批次仍可正常结束。
  co_return Void{};
}

// 每批最多处理三十二个候选项，实际并发还受共享额度限制。
constexpr size_t kReclaimBatchSize = 32;

// 把扫描页或点查列表分批检查并删除，全程占用同一批块额度。
CoTryTask<void> CandidatePass::processCandidates(std::span<const ChunkId> ids, CandidatePassResult &result) {
  // 每次消耗输入前缀，直到剩余键全部处理完毕。
  while (!ids.empty()) {
    // 首个额度由作用域守卫持有，任何返回路径都会归还已取得的额度。
    SemaphoreGuard firstSlot(chunkSlots_);
    // 只对首个额度异步等待，等待时间不超过本轮剩余预算。
    if (!co_await firstSlot.coTryWaitFor(deadline_.timePoint() - SteadyClock::now()))
      // 等待超时使当前批次失败，后续键不再启动。
      co_return makeError(deadlineExceeded("Candidate chunk slot"));
    // 获取首个额度后再检查停止请求和截止时间。
    CO_RETURN_ON_ERROR(running());
    // 首个额度已到手，至少可以处理一个候选项。
    size_t count = 1;
    // 将额外取得的额度绑定到本次循环的作用域。
    SCOPE_EXIT {
      // 从第二个额度开始逐一归还，首个由守卫负责。
      for (size_t i = 1; i < count; ++i) chunkSlots_.signal();
    };
    // Never wait while holding a partial batch: concurrent pages could otherwise
    // consume all slots and deadlock. Keep acquired slots through checks and deletion.
    // 只尝试立即可得的额外额度，防止并发页各持部分额度互相等待。
    while (count < std::min(ids.size(), kReclaimBatchSize) && chunkSlots_.try_wait()) ++count;
    // 为每个检查协程预留独立输出槽，任务执行期间不改变数组大小。
    std::vector<std::optional<PreparedReclaim>> prepared(count);
    std::vector<CoTryTask<CandidatePassResult>> tasks;
    // 将输入键和同下标的删除计划槽绑定，检查成功也可能没有删除计划。
    for (size_t i = 0; i < count; ++i) tasks.push_back(checkCandidate(ids[i], prepared[i]));
    // 等全部检查完成后再读取计划槽，避免与协程写入交错。
    auto checked = co_await folly::coro::collectAllWindowed(std::move(tasks), count);
    // 仅把实际具备回收资格的项组成删除批次。
    std::vector<PreparedReclaim> ready;
    // 依照输入顺序关联检查结果、原始键和输出槽。
    for (size_t i = 0; i < count; ++i) {
      // 成功项可能只是更新观测或延期，其计数也要保留。
      if (checked[i]) {
        result += *checked[i];
        // 已填入计划才参与删除，其他成功项到此完成。
        if (prepared[i]) ready.push_back(std::move(*prepared[i]));
      } else {
        // 单项检查错误不阻断同批中通过检查的记录。
        ++result.skipped;
        // 报告错误并保留失败项，后续可以重新检查。
        recordMaintenanceIssue(table_, metricWork(), checked[i].error());
        XLOGF_EVERY_MS(WARN,
                       kErrorLogIntervalMs,
                       "Candidate check failed: table={} candidate={} error={}",
                       table_,
                       ids[i],
                       checked[i].error());
      }
    }
    // 等两阶段回收完成才释放本批额度，批级错误直接结束处理。
    CO_RETURN_ON_ERROR(co_await reclaimPrepared(ready, result));
    // 从输入视图移除已处理的前缀，下一批重新争取额度。
    ids = ids.subspan(count);
  }
  co_return Void{};
}

// 在单条 SSD 链上降序列举候选键，内联值只用于安全地推迟检查。
CoTryTask<void> CandidatePass::scanCandidates(flat::ChainId chain,
                                              ChainScanCursor &progress,
                                              CandidatePassResult &result) {
  // 以表前缀限定候选范围，避免扫描相邻表或其他类型的记录。
  const auto [begin, tableEnd] = candidateChunkRangeForTable(table_);
  // 外部续扫上界必须落在该表范围内。
  CO_RETURN_ON_ERROR(progress.validateRange(begin, tableEnd));
  // 首次列举从表尾开始，续扫时排除上一页的最后一个键。
  auto end = progress.end.value_or(tableEnd);
  // 每链页预算为零时扫到末页，否则处理有限页后保存进度。
  for (uint32_t pages = 0; !options_.scan.pagesPerChain || pages < options_.scan.pagesPerChain; ++pages) {
    // 整表扫描有其他链失败时不再提交下一页请求。
    if (failed_.load(std::memory_order_relaxed)) co_return Void{};
    // 每页使用本轮剩余时间，停止后不再列举。
    CO_RETURN_ON_ERROR(running());
    // 将链号、固定下界、移动上界和页容量传给 SSD 列举接口。
    KeyStore::ListOp op{.chainId = chain,
                        .chunkIdBegin = begin,
                        .chunkIdEnd = end,
                        .maxResults = options_.scan.pageSize};
    // 等待列举并由 KeyStore 校验结果范围和降序顺序。
    CO_RETURN_ON_ERROR(co_await keys_.listChunks({&op, 1}, user_, deadline_));
    // 批调用成功仍可能有链级错误，此时不推进游标。
    if (!op.status.isOK()) co_return makeError(std::move(op.status));
    // 记下页前累计删除数，稍后只把本页新增量汇入跨链进度。
    const auto removedBefore = result.blobsRemoved;
    // 同一页内联筛选使用相同的 UTC 时间。
    const uint64_t now = UtcTime::now().toMicroseconds();
    // 收集需要重新点读的键，避免对明显未到期项发起额外请求。
    std::vector<ChunkId> ids;
    // 按存储返回的降序逐条前移局部上界。
    for (const auto &meta : op.results) {
      // 无效或延期的键也要越过，避免续页时重复列举。
      end = meta.chunkId;
      // 发现量在筛选前计数，包含不进入点查的记录。
      ++result.scanned;
      // 验证候选类型、表前缀和 UUID 长度，拒绝格式错误的键。
      if (auto parsed = parseCandidateChunkId(table_, meta.chunkId); !parsed) {
        ++result.skipped;
        // 报告无效键并继续处理本页其他记录。
        recordMaintenanceIssue(table_, metricWork(), parsed.error());
        XLOGF_EVERY_MS(WARN, kErrorLogIntervalMs, "Candidate scan skipped: {}", parsed.error());
        continue;
      }
      // Listing may be stale: it can defer work, never authorize a mutation. Selected records are re-read below.
      // Keep the full-scan CLI path unchanged; split service passes use this to cross irrelevant pages cheaply.
      // 仅专门筛选可用完整内联值排除记录，选择 kAll 时即使分片扫描也要点读。
      if (options_.selection != CandidatePassOptions::Selection::kAll && !meta.inlineData.empty() &&
          meta.inlineData.size() == meta.length) {
        // 先校验内联记录的目录、位图和观测状态。
        auto record = deserializeCandidateRecord(meta.inlineData);
        // 只有布局也匹配且当前无需检查时才能延期，解码异常仍交给点读。
        if (record && record->validateLayout(config_) && !options_.needsInspection(*record, now)) {
          // 将内联判断产生的延期计入下次到期时间和回收积压。
          deferCandidate(result, *record, now);
          continue;
        }
      }
      // 其余候选键必须重新读到带标签的当前版本才能改写。
      ids.push_back(meta.chunkId);
    }
    // 等本页检查和可能的删除完成，批级失败时外部游标保持原位。
    CO_RETURN_ON_ERROR(co_await processCandidates(ids, result));
    // 用原子累加合并各链已处理页的发现量，仅用于进度展示。
    const auto scanned = scanned_.fetch_add(op.results.size(), std::memory_order_relaxed) + op.results.size();
    // 以页前后差值更新全局删除量，避免把之前的页重复计入。
    const auto removed = removed_.fetch_add(result.blobsRemoved - removedBefore, std::memory_order_relaxed) +
                         result.blobsRemoved - removedBefore;
    XLOGF_EVERY_MS(INFO,
                   kErrorLogIntervalMs,
                   "Candidate progress: table={} scanned={} blobs_removed={}",
                   table_,
                   scanned,
                   removed);
    // 发布进度前再次检查是否中断，超时重扫时按版本和实际删除数处理重放。
    CO_RETURN_ON_ERROR(running());
    // 只有本页处理顺利结束才把局部上界交给续扫方。
    progress.end = end;
    // 通知维护统计该链又完成一页，即使所有项都延期也算推进。
    recordMaintenanceProgress(table_, metricWork());
    // 存储确认范围内没有更多块时结束本链。
    if (!op.moreChunksInRange) {
      // 将完成标记留给选链器和整轮完成判断。
      progress.done = true;
      break;
    }
  }
  co_return Void{};
}

}  // namespace

// 判断每个有效目录项是否都已获得退役证据。
bool ChunkCandidateRecord::fullyRetired() const {
  // 空目录或位图字数不符时不能靠置位总数推断整块已退役。
  if (offsets.size() < 2 || retired.size() != Bits::blockCount(offsets.size() - 1)) return false;
  // 解码已保证末字多余位为零，置位总数等于条目数即为全满。
  return retiredCount() == offsets.size() - 1;
}

// 按不可变目录估算仍需搬迁的载荷，供压缩筛选使用。
uint64_t ChunkCandidateRecord::estimatedLiveBytes() const {
  // 从全部载荷字节出发，尚未证明退役的条目保守地计为存活。
  uint64_t living = payloadBytes();
  // 每次取相邻两个边界，跳过没有后继的末端哨兵。
  for (size_t i = 0; i + 1 < offsets.size(); ++i) {
    // 仅减去已退役项的准确字节跨度，避免按平均载荷长度估计。
    if (Bits::test(retired.data(), i)) living -= uint64_t(offsets[i + 1]) - uint64_t(offsets[i]);
  }
  return living;
}

// 保留尾部固定开销，只按未退役条目的比例折算可变部分。
std::optional<uint64_t> ChunkCandidateRecord::estimatedLiveFooterBytes() const {
  // 表标识所在的固定部分和尾部定位信息不随条目数缩减。
  const uint64_t fixedBytes = ChunkFooter::bodyFixedWireSize(kTableIdSize) + ChunkFooter::TRAILER_SIZE;
  // A damaged length must not silently rule the source out; unknown means a full check.
  // 排除旧格式缺失的长度、容不下固定部分的尾部和没有条目的目录。
  if (!footerLength || !blobLength || footerLength < fixedBytes || footerLength >= blobLength || offsets.size() < 2)
    // 返回未知，压缩方不会仅凭异常的尾部长度排除来源块。
    return std::nullopt;
  // 从总长度中剥离固定部分，剩余的条目编码才按比例缩减。
  const uint64_t entryBytes = footerLength - fixedBytes;
  // 最后一个偏移只表示有效载荷的结束位置。
  const uint64_t entries = offsets.size() - 1;
  // 按未置位条目数估算仍需保留的尾部项数。
  const uint64_t living = entries - retiredCount();
  // 仅按存活比例折算可变部分，键和标签长度差异会带来估算误差。
  return fixedBytes + entryBytes * living / entries;
}

// 验证旧位置精确对应目录中的一项后，幂等地设置其退役位。
Result<Void> ChunkCandidateRecord::retire(uint64_t offset, uint64_t size) {
  // 先验证目录非空且位图足以表示恰好这些条目。
  if (offsets.size() < 2 || retired.size() != Bits::blockCount(offsets.size() - 1)) {
    // 目录未就绪时拒绝访问位图，避免错写其他条目的证据。
    return makeError(StatusCode::kDataCorruption, "Candidate directory is not initialized");
  }
  // Exclude the final payload boundary: it is not an entry.
  // 将载荷终点排除在可匹配的条目起点之外。
  const auto end = offsets.end() - 1;
  // 利用严格递增的偏移二分定位第一个不小于目标的位置。
  const auto entry = std::lower_bound(offsets.begin(), end, offset);
  // 起点必须命中且长度必须恰好延伸到下一边界，不能退役局部或跨项范围。
  if (entry == end || uint64_t(*entry) != offset || uint64_t(*(entry + 1)) - offset != size) {
    // 位置不吻合时报告损坏，调用者不会写回此次副本。
    return makeError(StatusCode::kDataCorruption, "Pending reference is not a Candidate entry");
  }
  // 用目录下标置位，多次提交同一范围不会清除其他证据。
  Bits::set(retired.data(), entry - offsets.begin());
  return Void{};
}

// 将本次引用证据归入未完成、有引用或零引用状态，并维护连续等待的起点。
void ChunkCandidateRecord::recordObservation(uint64_t nowUs, std::optional<uint64_t> observedLiveBytes) {
  // 无论检查是否完整都记下本次处理时间，未完成状态另有立即重查规则。
  checkedAtUs = nowUs;

  // A full bitmap already proves no key references this Blob, regardless of inspection results.
  // 满位图覆盖所有条目，即使检查失败或报告正值也以位图为准。
  if (fullyRetired()) {
    // 将满位图统一交给零引用分支计算宽限期。
    observedLiveBytes = 0;
  }

  // Case 1: Check failed/incomplete, or produced values that deserializeCandidateRecord() rejects.
  // 无有效时间、未完成检查或存活字节越界都不能形成可用观测。
  if (nowUs == 0 || !observedLiveBytes.has_value() || *observedLiveBytes > capacityBytes) {
    // 撤销完成标记，防止下面的零字节被解释为无引用。
    observationComplete = false;
    liveBytes = 0;
    // 清除旧起点，下一次得到有效零观测后需要重新等待。
    unreferencedSinceUs = 0;
    return;
  }

  // Case 2: Complete check found live references; record live bytes and reset the reader-grace timer.
  // 有存活引用意味着此前的连续零引用阶段已经结束。
  if (*observedLiveBytes > 0) {
    // 完整正值供后续按正常检查间隔重新调度。
    observationComplete = true;
    liveBytes = *observedLiveBytes;
    // 清空计时起点，禁止沿用上一次零观测的等待时长。
    unreferencedSinceUs = 0;
    return;
  }

  // Case 3: Complete check found zero live references; start or keep the reader-grace timer.
  // If the clock stepped backward (unreferencedSinceUs > nowUs), restart from nowUs so we never
  // write unreferencedSinceUs > checkedAtUs.
  // 有效零值与检查未完成都可能存零字节，靠完成标记区分。
  observationComplete = true;
  liveBytes = 0;
  // 重复零观测沿用旧起点，首次确认或时钟退到旧起点之前才重新计时。
  if (unreferencedSinceUs == 0 || unreferencedSinceUs > nowUs) {
    unreferencedSinceUs = nowUs;
  }
}

// 解码并校验候选记录自身的不变量，表配置匹配由调用者另行核对。
Result<ChunkCandidateRecord> deserializeCandidateRecord(std::string_view bytes) {
  // 先按维护记录格式解码，失败时不访问目录或位图。
  CHECK_RESULT(record, deserializeMaintenanceRecord<ChunkCandidateRecord>(bytes));
  // 目录至少包含一项且从零开始，容量与物理定位信息必须可用。
  if (record.offsets.size() < 2 || record.offsets.front() != 0 || !record.capacityBytes ||
      // 载荷末端不能超出容量，历史版本号为零也无法用于回收定位。
      record.payloadBytes() > record.capacityBytes || record.chunkChainTableVersion == 0 ||
      record.chainId == flat::ChainId(0) ||
      // 完整观测要有检查时间，报告的存活字节不能超过数据区。
      (record.observationComplete && (!record.checkedAtUs || record.liveBytes > record.capacityBytes)) ||
      // 已启动的计时必须对应完整零观测，且起点不能晚于最近检查。
      (record.unreferencedSinceUs &&
       (!record.observationComplete || record.liveBytes || record.unreferencedSinceUs > record.checkedAtUs))) {
    // 任一元数据约束不满足就拒绝将该值用于检查或回收。
    return makeError(StatusCode::kDataCorruption, "invalid Candidate metadata");
  }
  // 逐对验证目录边界，以便后续二分定位和无符号长度计算。
  for (size_t i = 1; i < record.offsets.size(); ++i) {
    // 重复边界意味着零长度项，逆序边界也无法表示合法载荷。
    if (record.offsets[i] <= record.offsets[i - 1]) {
      return makeError(StatusCode::kDataCorruption, "Candidate offsets must strictly increase");
    }
  }
  // 位图中的有效位数由目录条目数决定。
  const auto entries = record.offsets.size() - 1;
  // 余数为零表示末字全部有效，无需检查填充位。
  const auto tailBits = entries % Bits::bitsPerBlock;
  // 字数必须精确匹配，末字未使用的高位也必须为零，避免虚增退役计数。
  if (record.retired.size() != Bits::blockCount(entries) || (tailBits && (record.retired.back() >> tailBits))) {
    // 位图异常时拒绝整条记录，不能据此跳过引用检查。
    return makeError(StatusCode::kDataCorruption, "invalid Candidate bitmap");
  }
  return record;
}

// 报告满位图与当前存活引用冲突的异常，保留表、任务及块信息供排查。
void reportFullBitmapLiveBytes(Uuid table, std::string_view work, const Uuid &chunk, uint64_t liveBytes) {
  // 按数据损坏统计每次矛盾，具体块和字节数另由限频日志输出。
  recordMaintenanceIssue(table, work, Status(StatusCode::kDataCorruption));
  XLOGF_EVERY_MS(ERR,
                 kErrorLogIntervalMs,
                 "Full Candidate bitmap has live references: table={} chunk={} liveBytes={}",
                 table,
                 chunk,
                 liveBytes);
}

// 为扫描、点查及压缩回收统一校验读者最短等待时间。
Result<Void> validateReclaimGrace(Duration grace) {
  // 缩短到十分钟以下会违反所有回收入口共用的宽限期下限。
  if (grace < kCandidateReclaimGrace) {
    return makeError(StatusCode::kInvalidArg, "Candidate reclaim grace must be at least 10 minutes");
  }
  return Void{};
}

// 在启动扫描前核对资源限制、时间参数、表布局和任务分工。
Result<Void> CandidatePassOptions::validate(const TableConfig &config, size_t cursorCount, size_t chainCount) const {
  // 限定每页数量并要求并发数与总超时非零。
  RETURN_ON_ERROR(scan.validate());
  // 限页时必须提供游标，提供时每条 SSD 链恰好对应一份进度。
  RETURN_ON_ERROR(scan.validateCursors(cursorCount, chainCount));
  // 最小年龄会转成无符号微秒使用，负值必须提前拒绝。
  if (pendingMinAge < 0_s) return makeError(StatusCode::kInvalidArg, "Pending minimum age must not be negative");
  // 允许零间隔立即复查，负间隔视为无效参数。
  if (checkInterval < 0_s) return makeError(StatusCode::kInvalidArg, "Candidate check interval must not be negative");
  // 未配置结算时不检查该时长，显式设置则不能为负。
  if (settleUnclosedAfter && *settleUnclosedAfter < 0_s) {
    return makeError(StatusCode::kInvalidArg, "Unclosed Allocation settle age must not be negative");
  }
  // 只有收集需要筛选已发布小块，阈值须大于零且不超过一。
  if (mode == Mode::kCollect && !(compactUtilizationThreshold > 0 && compactUtilizationThreshold <= 1)) {
    return makeError(StatusCode::kInvalidArg, "Compaction utilization threshold must be in (0, 1]");
  }
  // 核实块大小和尾部预留量，保证能按表布局读取尾部。
  RETURN_ON_ERROR(ChunkFooter::validateBudget(config.chunk_size(), config.footer_reserved()));
  // 按模式决定是否需要校验候选回收的等待下限。
  switch (mode) {
    // 收集和检查不会按候选观测删除 Blob，因此不使用该宽限期门槛。
    case Mode::kCollect:
    case Mode::kCheck:
      break;
    case Mode::kReclaim:
      // 回收模式即使只看满位图也必须保护已持有旧位置的读者。
      RETURN_ON_ERROR(validateReclaimGrace(reclaimGrace));
      break;
    default:
      // 未知模式不能落入默认扫描路径。
      return makeError(StatusCode::kInvalidArg, "unknown Candidate maintenance mode");
  }
  // 再限制筛选与模式的组合，避免观测轮接管回收工作。
  switch (selection) {
    // 全量筛选可与任一已验证模式一起使用。
    case Selection::kAll:
      break;
    case Selection::kNeedsObservation:
      // 只补充观测的筛选必须由检查模式执行。
      if (mode == Mode::kCheck) break;
      return makeError(StatusCode::kInvalidArg, "Observation selection requires Candidate check mode");
    // 已到期零观测和满位图筛选都归回收模式。
    case Selection::kReadyToReclaim:
    case Selection::kFullyRetired:
      // 其他模式不得以这两种条件执行专门回收轮。
      if (mode == Mode::kReclaim) break;
      return makeError(StatusCode::kInvalidArg, "Reclaim selection requires Candidate reclaim mode");
    default:
      // 未知筛选没有可解释的到期规则，拒绝启动。
      return makeError(StatusCode::kInvalidArg, "unknown Candidate selection");
  }
  return Void{};
}

// 按筛选职责和现有证据推算最早处理时刻，区分立即处理与当前轮次不接手。
std::optional<uint64_t> CandidatePassOptions::inspectionDueUs(const ChunkCandidateRecord &record) const {
  // 只接受满位图时，部分退役的块必须获得新证据才有资格回收。
  if (selection == Selection::kFullyRetired && !record.fullyRetired()) return std::nullopt;
  // 专门的到期回收轮只消费已有起点的完整零观测。
  if (selection == Selection::kReadyToReclaim) {
    // 从零引用起点加上宽限期，缺起点则交由其他轮次补观测。
    return record.zeroObserved() ? elapsesAt(record.unreferencedSinceUs, reclaimGrace) : std::nullopt;
  }
  // 其余筛选下，满位图无需等待常规引用检查间隔。
  if (record.fullyRetired()) {
    // A full bitmap needs no reference check: write its initial zero observation if absent, then wait reader grace.
    // 位图已满却没有可用起点时立即补记零观测。
    if (!record.zeroObserved()) return 0;
    // 已经计时的满位图只由回收模式在到期后处理。
    return mode == Mode::kReclaim ? elapsesAt(record.unreferencedSinceUs, reclaimGrace) : std::nullopt;
  }
  // 观测轮需要区分真正的零引用与未完成检查留下的零值。
  if (selection == Selection::kNeedsObservation && record.liveBytes == 0) {
    // Complete zero observations belong to the reclaim pass; incomplete or unstarted ones need an observation now.
    // 已有零观测交给回收轮，其余零值立即检查。
    return record.zeroObserved() ? std::nullopt : std::optional<uint64_t>(0);
  }
  // 未完成的检查不受正常复查间隔限制。
  if (!record.observationComplete) return 0;
  // 全量回收遇到零字节时依据连续零观测计时。
  if (mode == Mode::kReclaim && record.liveBytes == 0) {
    // 缺起点时先立即检查以建立起点，不能直接进入删除。
    return record.zeroObserved() ? elapsesAt(record.unreferencedSinceUs, reclaimGrace) : std::optional<uint64_t>(0);
  }
  // 其余完整观测从最近检查时间起等待常规间隔。
  return elapsesAt(record.checkedAtUs, checkInterval);
}

// 内联预筛和最新版本复核共用同一套到期判断。
bool CandidatePassOptions::needsInspection(const ChunkCandidateRecord &record, uint64_t nowUs) const {
  // 先根据记录状态确定该轮是否会接手及最早时刻。
  const std::optional<uint64_t> dueUs = inspectionDueUs(record);
  // 空值始终跳过，达到到期时刻的当次扫描即可处理。
  return dueUs.has_value() && nowUs >= *dueUs;
}

// 建立一次表级维护任务，在返回成功或失败之前交出已发生的统计增量。
CoTryTask<CandidatePassResult> runCandidatePass(KeyStore &keyStore,
                                                ChunkStore &chunkStore,
                                                ChunkBufAllocator &allocator,
                                                Uuid table,
                                                const TableConfig &config,
                                                const CandidatePassOptions &options,
                                                const flat::UserInfo &user,
                                                const std::atomic<bool> &stopRequested,
                                                std::span<ChainScanCursor> cursors,
                                                TableStatsDelta &statsDelta) {
  // 排除全零表标识，避免以无效前缀开始列举。
  CO_RETURN_ON_ERROR(validateTableId(table));
  // 用实际 SSD 链数检查外部游标和扫描策略。
  CO_RETURN_ON_ERROR(options.validate(config, cursors.size(), keyStore.chains().size()));
  // 将两类存储、尾部缓冲池和用户身份借给本轮扫描对象。
  CandidatePass pass(keyStore,
                     chunkStore,
                     allocator,
                     table,
                     config,
                     options,
                     user,
                     // 从扫描超时生成所有链和重试共享的截止时间。
                     Deadline::fromTimeout(options.scan.timeoutUs),
                     stopRequested);
  // 等待所有链汇合，外部游标在此期间由各自的链任务更新。
  auto result = co_await pass.run(cursors);
  // 即使整轮失败也要累加已消费 Pending 和已删除 Blob 的统计变化。
  statsDelta += pass.statsDelta();
  // 用与页级进度相同的工作名汇报整轮结果。
  const std::string_view work = options.workName();
  // 成功结果包含正常推进和可恢复的跳过项。
  if (result) {
    // 记录本次调用汇总，分片调用只涵盖所选链和页。
    recordMaintenanceResult(table, work, *result);
    // An unsliced pass covers the whole range; sliced callers report per completed sweep.
    // 只有完整收集才直接报告整表 Pending 积压，分片由维护循环汇总。
    if (cursors.empty() && options.mode == CandidatePassOptions::Mode::kCollect) {
      recordPendingBacklog(table, result->pendingBacklog);
    // 其他全量扫描报告仍待清理的满位图积压。
    } else if (cursors.empty()) {
      recordReclaimBacklog(table, work, *result);
    }
  } else {
    // 失败时报告本次任务错误，已交出的统计增量不回滚。
    recordMaintenanceIssue(table, work, result.error());
  }
  co_return result;
}

// 压缩发布新位置后按来源块批量退役旧范围，只让条件写冲突的块进入下一轮。
CoTryTask<std::vector<RetirementOutcome>> retireInCandidates(KeyStore &keyStore,
                                                             Uuid table,
                                                             const TableConfig &config,
                                                             std::span<const ChunkRetirement> chunks,
                                                             const flat::UserInfo &user,
                                                             Deadline deadline,
                                                             const std::atomic<bool> &stopRequested,
                                                             std::vector<ReclaimCandidateHint> *reclaimHints) {
  // 为重试耗尽的块构造统一版本冲突错误。
  const auto conflicting = []() -> RetirementOutcome {
    return makeError(StorageClientCode::kChunkETagMismatch, "Candidate retirement kept conflicting");
  };
  // 保留输入顺序的结果槽，未决块先以冲突状态占位。
  std::vector<RetirementOutcome> results(chunks.size(), conflicting());
  // 未决列表存原始块下标，重试缩小批次时保持结果对应关系。
  std::vector<size_t> unsettled(chunks.size());  // Indices into `chunks` still to read and write.
  // 首轮覆盖全部输入块，空输入直接返回空结果。
  std::iota(unsettled.begin(), unsettled.end(), 0);
  // 后续轮次若整批失败，先前成功的置位不会撤销，压缩方可为全部来源重放提示。
  for (uint32_t attempt = 0; attempt < kCandidateRetireAttempts && !unsettled.empty(); ++attempt) {
    // 首轮立即执行，之后等待时间从一毫秒翻倍到三十二毫秒封顶。
    if (attempt) co_await folly::coro::sleep(kCasBackoff * (1u << std::min(attempt - 1, 5u)));
    // 退避期间若收到停止信号，整个批次向压缩方返回中断。
    if (stopRequested.load(std::memory_order_relaxed)) co_return makeError(StatusCode::kInterrupted);
    // 每轮沿用发布流程传入的截止时间，超时不会重置预算。
    if (deadline.expired()) co_return makeError(deadlineExceeded("Candidate retirement"));
    std::vector<ChunkId> candidateIds;
    candidateIds.reserve(unsettled.size());
    // 只为仍待处理的来源块生成 SSD 候选键。
    for (const size_t chunk : unsettled) candidateIds.push_back(makeCandidateChunkId(table, chunks[chunk].chunk));
    // 一次批读取得这一轮各块的当前位图和版本。
    Result<std::vector<KeyStore::ReadResult>> reads = co_await keyStore.batchRead(table, candidateIds, user, deadline);
    // 批级错误交由压缩方为整批走删除提示回退路径。
    CO_RETURN_ON_ERROR(reads);
    // 每个实际写操作都保存它在原始块列表中的位置。
    std::vector<size_t> writtenChunks;          // The chunk of each write op.
    // 同步保存可能用于排队的零引用起点，未满块用零占位。
    std::vector<uint64_t> writtenReadySinceUs;  // Non-zero when this write fills the bitmap.
    // 持有所有编码字符串直至异步写入结束，扩容结束后再绑定字节视图。
    std::vector<std::string> encoded;           // The record each write op carries; spans are set once all are encoded.
    std::vector<KeyStore::WriteOp> writes;
    // 按本轮批读下标逐项准备条件写，部分块可能无需写入。
    for (size_t slot = 0; slot < unsettled.size(); ++slot) {
      // 由批内位置取回原始下标，避免重试时把结果交给另一块。
      const size_t chunk = unsettled[slot];
      KeyStore::ReadResult &read = (*reads)[slot];
      // 将成功、缺失或错误都写入该来源块固定的结果槽。
      RetirementOutcome &result = results[chunk];
      // 单项未找到内容时区分明确缺失与读故障。
      if (!read.found) {
        // 只有明确缺块才返回空值，其他读错误保留原状态。
        if (read.status.code() == StorageClientCode::kChunkNotFound) {
          // 缺少候选时不在压缩路径重建目录，交由 Pending 收集方处理。
          result = std::nullopt;
        } else {
          // 单项读取故障只结束本块，不重试未确认的读错误。
          result = makeError(std::move(read.status));
        }
        continue;
      }
      // 核对候选目录、版本及表布局后才允许修改退役位。
      Result<ChunkCandidateRecord> record = decodeCandidate(read, config);
      // 损坏的候选项单独返回错误，不影响其他块。
      if (!record) {
        result = makeError(std::move(record.error()));
        continue;
      }
      // 对本块全部旧范围做精确匹配，并计算本轮新置位的数量。
      Result<uint64_t> newlyRetired = retireRanges(*record, chunks[chunk].ranges);
      // 某个范围不匹配就放弃整个副本，不能提交前面已修改的部分。
      if (!newlyRetired) {
        result = makeError(std::move(newlyRetired.error()));
        continue;
      }
      // 暂存新增数量，若条件写失败会改为冲突或单项错误。
      result = *newlyRetired;
      // 本次范围都已置位则免写，压缩方仍按迁走的旧范围扣减键数和逻辑字节。
      if (!*newlyRetired) continue;
      // The write that fills the bitmap also records the zero observation that starts the reader grace.
      // 默认本次写入不产生快速回收提示。
      uint64_t readySinceUs = 0;
      // 新增位补齐全部目录项时，同一版本还要记录零引用。
      if (record->fullyRetired()) {
        // 用当前 UTC 微秒时间启动或沿用读者宽限期。
        record->recordObservation(UtcTime::now().toMicroseconds(), 0);
        // 保存实际起点，只有对应写成功后才能交给队列。
        readySinceUs = record->unreferencedSinceUs;
      }
      // 序列化合并后的记录，保持与即将追加的写操作同序。
      encoded.push_back(serde::serialize(*record));
      // FIXME: if conflicts turn out frequent, retire without a read-modify-write, e.g. a storage-side "set these
      // bits" update. A plain unconditional write is not that: it would drop bits other writers set meanwhile and
      // could recreate a Candidate that reclamation just removed.
      // 绑定本轮读取的版本，若并发更新或删除则不能无条件覆盖。
      writes.push_back({.chunkId = std::move(candidateIds[slot]), .expectedTag = std::move(read.etag)});
      // 保存写操作对应的原始块下标，供失败重试定位。
      writtenChunks.push_back(chunk);
      // 将本次零引用起点与同一写操作配对。
      writtenReadySinceUs.push_back(readySinceUs);
    }
    // 所有字符串已就位后再逐项设置借用视图，避免扩容使地址失效。
    for (size_t op = 0; op < writes.size(); ++op) {
      // 写入范围仅覆盖对应序列化记录的有效字节。
      writes[op].data = {reinterpret_cast<const uint8_t *>(encoded[op].data()), encoded[op].size()};
    }
    // 清空本轮输入，下一轮只重新加入明确冲突的块。
    unsettled.clear();
    // 所有块都已完成或在读阶段失败时无需发起空批写。
    if (writes.empty()) break;
    // 等待条件批写结束，整批失败时压缩方可用删除提示重放退役证据。
    CO_RETURN_ON_ERROR(co_await keyStore.batchWrite(table, writes, user, deadline));
    // 单项写入独立判定是否保留成功结果、重试或结束。
    for (size_t op = 0; op < writes.size(); ++op) {
      Status &written = writes[op].result;
      // 只有确认写成功才能保留先前计算的新增位数。
      if (written.isOK()) {
        // 调用方接收提示且该写入补满位图时才通知快速回收队列。
        if (reclaimHints != nullptr && writtenReadySinceUs[op] != 0) {
          // 复制已提交版本对应的候选键和计时起点，实际回收还会重读。
          reclaimHints->push_back(
              ReclaimCandidateHint{.candidateId = writes[op].chunkId, .unreferencedSinceUs = writtenReadySinceUs[op]});
        }
        continue;
      }
      // 用原始块下标覆盖此前暂存的成功数。
      const size_t chunk = writtenChunks[op];
      // 并发创建、版本变化或更新时记录消失均可通过重读重新判定。
      if (KeyStore::isWriteConflict(written)) {
        // 先恢复冲突结果，若本轮已达上限就将它返回给调用方。
        results[chunk] = conflicting();
        // 将冲突块单独放回下一轮，已成功的块无需重写。
        unsettled.push_back(chunk);
      } else {
        // 其他写错误不在这里重试，由压缩方按该块结果回退。
        results[chunk] = makeError(std::move(written));
      }
    }
  }
  // 最后一轮仍冲突的块保留版本不匹配错误，与缺少候选的块一起交给压缩方尝试补写 RemoveRef。
  co_return results;
}

// 快速回收和压缩共用按键回收入口，绕过列举但仍逐项重读验证。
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
                                                 TableStatsDelta &statsDelta) {
  // 没有候选键时直接返回空汇总，不创建并发任务。
  if (candidateIds.empty()) {
    co_return CandidatePassResult{};
  }
  // 非空点查只能用于回收，避免将错误模式静默当作普通检查。
  if (options.mode != CandidatePassOptions::Mode::kReclaim) {
    co_return makeError(StatusCode::kInvalidArg, "reclaimCandidates requires kReclaim mode");
  }
  // 压缩也可直接调用此入口，必须在这里复核读者等待下限。
  CO_RETURN_ON_ERROR(validateReclaimGrace(options.reclaimGrace));
  // 批量启动之前先检查每个键的类型、长度和表归属。
  for (const auto &id : candidateIds) {
    // 任一输入键不合法就整批拒绝，避免先删除前面合法的项。
    CO_RETURN_ON_ERROR(parseCandidateChunkId(table, id));
  }
  // 各批共用同一个维护对象、外部截止时间和块处理额度。
  CandidatePass pass(keyStore, chunkStore, allocator, table, config, options, user, deadline, stopRequested);
  // Fan out batches concurrently like CandidatePass::run(); shared `chunkSlots_` caps total in-flight concurrency.
  // 按批大小向上取整，最后一批可以不足三十二项。
  const size_t batchCount = (candidateIds.size() + kReclaimBatchSize - 1) / kReclaimBatchSize;
  // 每批独占结果对象，失败前已完成的物理变化仍可汇合。
  std::vector<CandidatePassResult> parts(batchCount);
  std::vector<CoTryTask<void>> tasks;
  tasks.reserve(batchCount);
  // 依次为输入的各个不重叠区间建立处理任务。
  for (size_t i = 0; i < batchCount; ++i) {
    // 起点由批序号决定，保证输出槽与输入区间一一对应。
    const size_t begin = i * kReclaimBatchSize;
    // 末批按剩余长度截取，批内还会按当前可用额度细分。
    tasks.push_back(
        // 每个任务只借用本批键区间，并把检查和删除结果写入对应槽。
        pass.processCandidates(candidateIds.subspan(begin, std::min(kReclaimBatchSize, candidateIds.size() - begin)),
                               parts[i]));
  }
  // 等全部批次结束后再读取结果，避免有任务仍在修改统计。
  auto statuses = co_await folly::coro::collectAllRange(std::move(tasks));
  CandidatePassResult result;
  // 无论批次状态如何都先汇合已完成的局部工作。
  for (const auto &part : parts) {
    result += part;
  }
  // 先把物理删除增量移交调用者并清空结果中的副本，避免失败时漏记或成功时重复记账。
  statsDelta += std::exchange(result.statsDelta, {});
  // 统计已交出后再检验各批次的整体状态。
  for (auto &status : statuses) {
    // 任一批级失败即向调用方返回错误，单项跳过仍包含在成功汇总中。
    CO_RETURN_ON_ERROR(status);
  }
  co_return result;
}

}  // namespace hf3fs::blob_kv::maintenance

namespace hf3fs::blob_kv {

// 为维护服务和命令行提供按表扫描入口，调用方可传入跨轮保留的链游标。
CoTryTask<maintenance::CandidatePassResult> Client::maintainCandidates(Uuid table,
                                                                       const TableConfig &config,
                                                                       const maintenance::CandidatePassOptions &options,
                                                                       const std::atomic<bool> &stopRequested,
                                                                       std::span<ChainScanCursor> cursors,
                                                                       TableStatsDelta &statsDelta) {
  // 先确认表配置适用于当前客户端，再借用其底层存储资源。
  CO_RETURN_ON_ERROR(validateTableConfig(config));
  // 将客户端持有的存储接口和缓冲池交给表级维护流程并等待完成。
  co_return co_await maintenance::runCandidatePass(*keyStore_,
                                                   *chunkStore_,
                                                   *allocator_,
                                                   table,
                                                   config,
                                                   options,
                                                   // 使用客户端身份执行本轮所有读写。
                                                   makeUserInfo(),
                                                   stopRequested,
                                                   // 空游标供整表命令使用，服务传入每链进度以便分片续扫。
                                                   cursors,
                                                   // 统计增量独立于返回状态交给外层日志合并流程。
                                                   statsDelta);
}

// 为快速回收循环提供按指定候选键处理的客户端入口。
CoTryTask<maintenance::CandidatePassResult> Client::reclaimCandidates(Uuid table,
                                                                      const TableConfig &config,
                                                                      std::span<const ChunkId> candidateIds,
                                                                      const maintenance::CandidatePassOptions &options,
                                                                      const std::atomic<bool> &stopRequested,
                                                                      TableStatsDelta &statsDelta) {
  // 先验证表布局，避免按不匹配的客户端配置解释候选项。
  CO_RETURN_ON_ERROR(validateTableConfig(config));
  // 点查没有续扫游标，按零游标校验并发、超时及回收选项。
  CO_RETURN_ON_ERROR(options.validate(config, /*cursorCount=*/0, keyStore_->chains().size()));
  // 传入队列取出的候选键，由下层重读后判断是否仍可回收。
  auto result = co_await maintenance::reclaimCandidates(*keyStore_,
                                                        *chunkStore_,
                                                        *allocator_,
                                                        table,
                                                        candidateIds,
                                                        config,
                                                        options,
                                                        makeUserInfo(),
                                                        // 从本次调用的超时预算建立所有点查批次共用的期限。
                                                        Deadline::fromTimeout(options.scan.timeoutUs),
                                                        stopRequested,
                                                        // 即使部分批次失败，调用方仍可接收已生效的删除增量。
                                                        statsDelta);
  // 按筛选策略选择与常规维护一致的统计标签。
  const std::string_view work = options.workName();
  // 成功返回仍可能包含延期或跳过的候选项。
  if (result) {
    // 汇报点查的实际结果，不把它当成完整的全表积压快照。
    recordMaintenanceResult(table, work, *result);
    // 点查没有列举页，只有真正移除数据或候选记录才报告进展。
    if (result->blobsRemoved || result->candidatesRemoved) {
      recordMaintenanceProgress(table, work);
    }
  } else {
    // 点查批级错误独立上报，留存的候选记录仍能被后续扫描发现。
    recordMaintenanceIssue(table, work, result.error());
  }
  co_return result;
}

}  // namespace hf3fs::blob_kv
