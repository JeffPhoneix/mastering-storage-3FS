#include "client/blob_kv/Compaction.h"

#include <bit>
#include <folly/ScopeGuard.h>
#include <folly/String.h>
#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <folly/experimental/Bits.h>
#include <folly/experimental/coro/Collect.h>
#include <iterator>
#include <mutex>

#include "client/blob_kv/BlobKVClient.h"
#include "client/blob_kv/TableCatalog.h"
#include "common/monitor/ScopedMetricsWriter.h"
#include "common/utils/Result.h"
#include "common/utils/SemaphoreGuard.h"

namespace hf3fs::blob_kv::maintenance {
namespace {

// 按六十四位字存放退役位，位序与源块物理偏移顺序一致。
using Bits = folly::Bits<uint64_t>;

// 同一限频日志点至少间隔一万毫秒再输出。
constexpr uint32_t kLogIntervalMs = 10'000;
// 单链每批最多预备八个来源，实际同时读取量还受全局信号量约束。
constexpr size_t kMaxSourceReadBatch = 8;
monitor::LatencyRecorder publicationLatency{"blobkv.compaction.publication_latency"};
monitor::LatencyRecorder passLatency{"blobkv.compaction.pass_latency"};
monitor::LatencyRecorder sourceLatency{"blobkv.compaction.source_latency"};

// One observed key revision. Its original ETag guards publication after the value has been copied.
// 把一次引用核对得到的旧版本和值绑在一起，供稍后的条件发布使用。
struct CompactionEntry {
  // 迁移成功后按此 UUID 将旧位置归回对应的源候选。
  Uuid sourceChunkUuid;
  // 保存键名副本，页脚读取结果释放后仍能生成新键记录。
  std::string key;
  // 保留旧位置、业务时间、校验值和标签，发布时只替换物理寻址信息。
  KeyRecord originalRecord;
  // 与旧记录一同读出的版本标记，防止迟到的迁移覆盖前台更新。
  ETag expectedTag;
  // 从读缓冲区复制出的值，由窗口持有直到发布结束或放弃。
  std::vector<uint8_t> data;
  // 计入窗口的字节开销，去重和保留尾批时按此数调整。
  uint64_t bufferedBytes = 0;  // Value + key + serialized KeyRecord; used for the packing window budget.
};

// Starts with one source Chunk, then also holds merged entries in a packing window.
// 从单个来源到跨链装包窗口共用同一批结构，跟踪尚可节省的块数。
struct CompactionBatch {
  // 条目下标也用作本轮装包请求下标，重排后据此找回原快照。
  std::vector<CompactionEntry> entries;
  // 已接纳条目的估算字节总量，用于决定何时尝试发布。
  uint64_t bufferedBytes = 0;
  // 来源贡献的块数减去已写输出，限制尾批再次装包时可使用的额度。
  size_t chunkBudget = 0;  // Sources admitted minus outputs already written in this window.

  // 合入另一批并接管值缓冲区，调用者不再使用原批内容。
  void append(CompactionBatch other) {
    // 合并后按两批总开销判断是否达到窗口目标。
    bufferedBytes += other.bufferedBytes;
    // 连同未消耗的块额度一起移交，避免尾批重新获得完整额度。
    chunkBudget += other.chunkBudget;
    // 逐项移动，保留已有条目在前的顺序供后续按键去重。
    entries.insert(entries.end(),
                   std::make_move_iterator(other.entries.begin()),
                   std::make_move_iterator(other.entries.end()));
  }
};

// Readers fill one shared window; workers take full windows to flush() outside the lock.
// Relocation leaves old Blobs intact. Physical deletion goes through Candidate maintenance.
// 一次调用内协调源发现、引用检查、跨链装包和条件发布。
class CompactionPass {
 public:
  // 借用客户端资源和调用参数，固定本轮时限、输出路由版本与并发配额。
  CompactionPass(KeyStore &keys,
                 ChunkStore &chunks,
                 ChunkBufAllocator &allocator,
                 Uuid table,
                 const TableConfig &config,
                 const ClientConfig &clientConfig,
                 const CompactionOptions &options,
                 flat::ChainTableVersion writeVersion,
                 const flat::UserInfo &user,
                 const std::atomic<bool> &stop)
      // 键层负责读取当前引用、写入恢复记录和执行版本条件写。
      : keys_(keys),
        // 数据层负责按历史链读取和按当前写布局发布新块。
        chunks_(chunks),
        // 源读取与输出共用客户端的注册内存分配器。
        allocator_(allocator),
        // 固定表标识，隔离不同表中同名的键和块。
        table_(table),
        // 保留调用者传入的表布局用于校验既有数据。
        config_(config),
        // 运行时配置提供单次超时和装包策略。
        clientConfig_(clientConfig),
        // 整轮按同一组选项解释扫描来源与回收权限。
        options_(options),
        // 各存储请求沿用调用方身份。
        user_(user),
        // 引用外部停止位，等待结束后可再次检查。
        stop_(stop),
        // 各链和尾批共享一次扫描总期限。
        deadline_(Deadline::fromTimeout(options.scan.timeoutUs)),
        // 同一次调用按同一时刻判龄，维护服务续扫下一片时会重新取时。
        startedAt_(UtcTime::now()),
        // 采用前台批写键数作为触发值，允许整块条目一起进入窗口。
        windowKeyLimit_(clientConfig.max_batch_put_count()),
        // 复制布局后再调整装包规则，不修改调用者配置。
        packConfig_(config),
        // 装包器持有副本的引用，因此能看到下方对副本的更改。
        packer_(packConfig_),
        // 输出记录使用客户端写入版本，读取源块另按历史版本定位。
        writeVersion_(writeVersion),
        // 复制并去重尾批标识，普通扫描即使先读到同一候选也交给尾批任务处理。
        tailSources_(options.tailSources.begin(), options.tailSources.end()),
        // 所有链的源读取共用同一组许可。
        sourceReadSlots_(options.scan.chainConcurrency, options.scan.chainConcurrency),
        // 发布另设等量许可，多个窗口同时刷新也受此上限约束。
        publicationSlots_(options.scan.chainConcurrency, options.scan.chainConcurrency) {
    // Compaction repacks HDD chunks only and must never route entries into SSD inline storage.
    // 关闭内联分流，确保迁移后的值仍写入 HDD。
    packConfig_.set_max_inline_meta_chunk_size(0);
    // Repack persisted keys up to the configurable ceiling even if TableDirectory has not refreshed
    // after an increase-max-key-len Catalog update.
    // 用系统允许的最大键长接纳已经持久化但超过本地旧配置的键。
    packConfig_.set_max_key_len(kMaxConfigurableKeyLen);
  }

  // 有外部游标时原地推进分片，无游标时由本轮维护临时进度。
  CoTryTask<CompactionResult> run(std::span<ChainScanCursor> cursors);
  // The stats changes run made, also when it fails: the Blobs behind them are gone.
  // 即使主结果失败也能单独取走已生效的表统计变化。
  const TableStatsDelta &statsDelta() const { return statsDelta_; }

 private:
  // 两种纯盘点模式共用盘点指标，其余模式归入整理。
  std::string_view metricWork() const { return options_.inventoryOnly() ? "inventory" : "compaction"; }

  // 在新一段工作开始前区分主动停止和总预算耗尽。
  Result<Void> running() const {
    // 停止位只通知停止派发，不用于同步其他任务结果。
    if (stop_.load(std::memory_order_relaxed)) return makeError(StatusCode::kInterrupted);
    // 扫描超时向上层返回带整理上下文的超时状态。
    if (deadline_.expired()) return makeError(deadlineExceeded("compaction"));
    return Void{};
  }

  // Long scans still obey the client limit for each source read and output publication.
  // 为一次源检查或单个输出建立不超过总期限的局部截止点。
  Deadline operationDeadline() const {
    // 从当前时刻计算客户端允许的最长单次耗时。
    Deadline deadline = Deadline::fromTimeout(clientConfig_.max_timeout_us());
    // 剩余扫描时间更短时直接复用整轮截止点。
    if (deadline_.timePoint() < deadline.timePoint()) return deadline_;
    // 长扫描仍受客户端单次超时限制。
    return deadline;
  }

  // 用同一双阈值规则比较候选估算值和页脚核对后的实际占用。
  bool isUnderutilized(uint64_t payloadBytes, uint64_t footerBytes) const {
    // 数据区和页脚分别除以各自容量，任一达到阈值就不算稀疏。
    return maintenance::isUnderutilized(config_, options_.sourceUtilizationThreshold, payloadBytes, footerBytes);
  }

  // 按记录保存的链表版本重算源块的物理链号。
  Result<flat::ChainId> route(const Uuid &chunkUuid, uint32_t chainTableVersion) const {
    // 在本轮路由快照中找指定历史版本，不能替换为最新版本。
    const auto it = chainsByTableVersion_.find(chainTableVersion);
    // 版本缺失或链数组为空时无法复现原写入映射。
    if (it == chainsByTableVersion_.end() || it->second.empty()) {
      return MAKE_ERROR_F(StorageClientCode::kRoutingError,
                          "Compaction source route missing: chunk={} chainTableVersion={}",
                          chunkUuid,
                          chainTableVersion);
    }
    // 映射输入包含表 UUID 与块 UUID，需与数据层写入时一致。
    const auto blobId = makeBlobId(table_, chunkUuid);
    // 在对应版本的有序链数组中按映射下标取链。
    return it->second[chunks_.chainMapper()->mapToIndex(table_, blobId, it->second.size())];
  }

  // 多条链竞争同一迁移上限，只有成功预留后才能把来源送进窗口。
  bool tryReserveSourceChunk() {
    // 此计数仅用于分配名额，不承载值缓冲区的可见性。
    uint64_t count = selected_.load(std::memory_order_relaxed);
    do {
      // 零表示不限量，否则每次竞争失败后都要重新检查上限。
      if (options_.maxSourceChunks && count >= options_.maxSourceChunks) return false;
    // 比较失败会回填新计数，循环重试以免两个来源占用同一名额。
    } while (!selected_.compare_exchange_weak(count, count + 1, std::memory_order_relaxed));
    // 成功后即占用本轮额度，即使稍后未能节省块数也不归还。
    return true;
  }

  // 从一个列表项或尾批标识读取可迁移值，空批表示正常跳过。
  CoTryTask<CompactionBatch> load(const storage::ChunkMeta &meta, flat::ChainId scanChainId, CompactionResult &result);

  // A source chunk's identity, Candidate and historical HDD route, resolved before its Footer is read.
  // 在读取页脚之前集中保存源身份、候选版本和已验证的历史路由。
  struct SourceChunk {
    // 数据标识和候选标识共享此 UUID，前缀由各自存储层决定。
    Uuid chunkUuid;  // Single identity; dataChunkId and candidateChunkId are both derived from (table_, chunkUuid).
    // 物理扫描可能发现从未登记的块，此时稍后按页脚新建候选。
    std::optional<ChunkCandidateRecord> candidate;
    // 保护本次观测写回或孤立候选删除，防止覆盖并发修改。
    ETag candidateEtag;
    // 最终读取数据的 HDD 链，候选列表所在的 SSD 链不能替代它。
    flat::ChainId chainId;
    // 零表示尚未匹配到历史版本，发现孤立块时需从链表反推。
    uint32_t chainTableVersion = 0;  // Historical HDD chain-table version where this chunk resides.
  };
  // nullopt when the scan skips this chunk: too young, no Candidate, reclaimed, or estimated well-utilized.
  // 解析扫描项并筛掉不适合读取的来源，错误与正常跳过分开返回。
  CoTryTask<std::optional<SourceChunk>> resolveSourceChunk(const storage::ChunkMeta &meta,
                                                           flat::ChainId scanChainId,
                                                           CompactionResult &result,
                                                           Deadline readDeadline);
  // Checks SSD KeyRecords for a source chunk's Footer keys to find which keys still reference this chunk ("live").
  // liveBytes counts every referenced key (multipart parts included); relocatableBatch holds only the non-multipart
  // live keys eligible for compaction.
  // 一次当前引用检查同时为装包和补记退役位提供依据。
  struct LiveKeyCheck {
    // 只收集仍引用源块的单段键，此时尚未读取值内容。
    CompactionBatch relocatableBatch;
    // One bit per Footer entry in physical offset order (packed in uint64_t words); empty unless retiring
    // unreferenced keys.
    // 开启补位时每个有效位先置一，确认仍被引用的条目再清零。
    std::vector<uint64_t> unreferencedBitmap;
    // 仍指向源块的值字节总量，包含多段值在此块中的部分。
    uint64_t liveBytes = 0;
    // 固定页脚开销加可移动条目的编码长度，供二次稀疏判断。
    uint64_t liveFooterBytes = 0;
  };
  // 对照页脚和当前键记录，校验每个仍存活的位置及所在链。
  CoTryTask<LiveKeyCheck> checkLiveKeys(const Uuid &chunkUuid,
                                        flat::ChainId chainId,
                                        std::span<const FooterEntry> footerEntries,
                                        bool retireUnreferenced,
                                        CompactionResult &result,
                                        Deadline readDeadline);
  // Caller has checked running() and that batch fits the window; one allocator buffer carries every payload.
  // 从指定物理链批读同一数据块的多个区间，返回自持有值的批次。
  CoTryTask<CompactionBatch> readChunkPayloads(CompactionBatch batch,
                                               const ChunkId &dataChunkId,
                                               flat::ChainId chainId,
                                               Deadline readDeadline);
  // 对看似已空的候选委托独立回收流程，避免用一次观察直接删块。
  CoTryTask<void> drop(const ChunkId &id, CompactionResult &result, Deadline deadline) {
    // 关闭回收时保留候选，交给后续维护任务。
    if (!options_.reclaim) {
      co_return Void{};
    }
    // 构造只针对当前标识的回收检查选项。
    CandidatePassOptions passOptions{
        // 选择允许物理移除的回收模式。
        .mode = CandidatePassOptions::Mode::kReclaim,
        // 只信满位图时排除仅观测为空的候选，否则允许宽限期后重新核对引用。
        .selection = options_.reclaimFullyRetiredOnly ? CandidatePassOptions::Selection::kFullyRetired
                                                      : CandidatePassOptions::Selection::kAll,
        // 将本轮读者宽限期传给真正判断删除资格的一方。
        .reclaimGrace = options_.reclaimGrace,
    };
    // 重读候选后，满位图等足宽限期即可免查页脚，单凭零观测还须复查当前引用。
    auto reclaimed = co_await reclaimCandidates(keys_,
                                                chunks_,
                                                allocator_,
                                                table_,
                                                // 仅检查本次解析出的一个候选，避免另起全表扫描。
                                                {&id, 1},
                                                config_,
                                                passOptions,
                                                user_,
                                                deadline,
                                                stop_,
                                                // 已发生的物理回收直接计入局部增量，即使随后报错也可汇出。
                                                result.statsDelta);
    // 调用失败向当前源检查传播，不能把它当成已经回收。
    CO_RETURN_ON_ERROR(reclaimed);
    // 补记零引用时间等更新也计入候选写入。
    result.candidatesUpdated += reclaimed->updated;
    // 以实际回收结果计数，仍在宽限期内时可能为零。
    result.blobsRemoved += reclaimed->blobsRemoved;
    // 索引清理与数据删除分开记账，数据也可能早已缺失。
    result.candidatesRemoved += reclaimed->candidatesRemoved;
    // 回收端无法完成检查的跳过项在整理侧记作错误。
    result.errors += reclaimed->skipped;
    co_return Void{};
  }
  // 先复用写入校验，再按双容量约束重排当前窗口。
  Result<PackPlan> plan(std::span<const PutReq> reqs) const;
  // 将整批来源送入共享窗口，触发时由当前工作者接管发布。
  CoTryTask<void> appendToPackingWindow(CompactionBatch source, CompactionBatch &publishing, CompactionResult &result);
  // 按是否结束整轮扫描决定能否保留尾组等待更多输入。
  CoTryTask<void> flush(CompactionBatch &window, bool flushTail, CompactionResult &result);
  // 将一个输出组写成新块并按原始版本逐键切换位置。
  CoTryTask<void> publishChunk(const WriteGroupPlan &group,
                               std::span<const PutReq> reqs,
                               std::span<const CompactionEntry> entries,
                               CompactionResult &result);
  // The entries one publication moved out of one source: their old locations, and the KeyRecord writes that moved
  // them, from which RemoveRef hints are built only if the source cannot be updated directly.
  // 汇集同一源块上已成功迁移的旧范围及其发布操作下标。
  struct SourceMoves {
    // 旧值的字节偏移和长度，必须精确对应候选目录的一项。
    std::vector<RetiredRange> oldLocations;
    // 保留输出组内写操作下标，直接退役失败后据此重建提示。
    std::vector<size_t> keyWrites;
  };
  // Retires the moved entries in their sources' Candidates in one batch, and counts them in the stats journal as
  // consuming their RemoveRefs would. Returns the sources left for RemoveRef hints: Candidate gone, update failed or
  // interrupted.
  // 批量更新来源位图，返回仍需按键发送解除引用提示的源 UUID。
  CoTask<std::vector<Uuid>> retireSources(folly::F14FastMap<Uuid, SourceMoves> &moves,
                                          CompactionResult &result,
                                          Deadline deadline);
  // 从一条链的当前上界开始分页，完整处理一页后才推进外部游标。
  CoTryTask<void> scan(flat::ChainId chain, ChainScanCursor &cursor, CompactionBatch &window, CompactionResult &result);

  // 借用键层执行候选和键记录的条件读写。
  KeyStore &keys_;
  // 借用数据层访问历史路由和当前输出位置。
  ChunkStore &chunks_;
  // 读写任务共享的 RDMA 缓冲池，窗口不会长期占用其中的读缓冲。
  ChunkBufAllocator &allocator_;
  // 本轮唯一目标表，也是构造各类记录前缀的依据。
  Uuid table_;
  // 原始表布局用于校验引用、目录容量和物理链表标识。
  const TableConfig &config_;
  // 客户端提供单操作时限、批量目标和自适应块长开关。
  const ClientConfig &clientConfig_;
  // 调用者的扫描、补位、迁移及回收选项，存活至本轮结束。
  const CompactionOptions &options_;
  // 传递给各层存储客户端的请求身份。
  const flat::UserInfo &user_;
  // 外部维护循环持有的停止标志，不会撤销已提交的写入。
  const std::atomic<bool> &stop_;
  // 本轮共用的单调时钟截止点，等待许可也消耗该预算。
  Deadline deadline_;
  // 用于物理元数据与页脚年龄比较的墙钟时间。
  UtcTime startedAt_;
  // 共享窗口触发刷新所需的键数，按整批追加后检查。
  uint32_t windowKeyLimit_;  // Flush target, not a limit on existing Chunk membership.
  // 只供重新装包的布局副本，禁用内联并放宽已存键长限制。
  TableConfig packConfig_;   // Copy of `config_` with `max_inline_meta_chunk_size = 0` for HDD-only repacking.
  // 引用前一字段，按修改后的布局计算计划和填充块。
  PackEngine packer_;
  // 输出分配记录与新键记录共同使用的链表版本。
  flat::ChainTableVersion writeVersion_;
  // 从路由快照复制的版本到链数组映射，启动并发任务前填完。
  std::map<uint32_t, std::vector<flat::ChainId>> chainsByTableVersion_;
  // 上一步遗留的候选集合，普通扫描遇到同一标识时避免重复读取。
  folly::F14FastSet<ChunkId> tailSources_;
  // Only in-memory moves happen under this lock. Full windows publish independently.
  // 串行化来源追加、窗口取走和尾批归还，锁内不等待存储操作。
  std::mutex packingMutex_;
  // 各链合并输入的唯一共享批次，取走后可由其他工作者重新填充。
  CompactionBatch packingWindow_;
  // Multiple sources on one chain can read concurrently within the shared source budget.
  // 单链一批同时创建的源任务数，在启动工作者前按配置确定。
  size_t sourceReadBatchSize_ = 1;
  // 限制全轮同时进行来源解析、页脚核对和值读取的协程数。
  Semaphore sourceReadSlots_;
  // Shared by every worker flush and the merged tail; acquire before taking any RDMA buffer.
  // 所有窗口共用的输出许可，持有到单块发布流程退出。
  Semaphore publicationSlots_;
  // 跨链及尾批重读共享的已接纳来源数，由原子比较交换递增。
  std::atomic<uint64_t> selected_{0};
  // 工作协程收齐后单独归并的统计变化，主调用失败也交给维护日志。
  TableStatsDelta statsDelta_;
  // 完整扫描的工作者失败时通知其他工作者停止领取新任务。
  std::atomic<bool> failed_{false};
};

// 把物理列表项或候选列表项还原成可按历史路由读取的源块。
CoTryTask<std::optional<CompactionPass::SourceChunk>> CompactionPass::resolveSourceChunk(const storage::ChunkMeta &meta,
                                                                                         flat::ChainId scanChainId,
                                                                                         CompactionResult &result,
                                                                                         Deadline readDeadline) {
  // 先保留空候选和零版本，后续根据扫描来源补齐。
  SourceChunk sourceChunk;
  // 两种入口都要得到同一 SSD 候选标识才能核对已有记录。
  ChunkId candidateChunkId;
  // 物理列表直接提供数据块标识和存储时间。
  if (options_.scansHdd()) {
    // 这里使用存储元数据时间，候选补位另看页脚中的写入时间。
    const UtcTime createdAt = meta.timestamp;
    // 时间缺失、晚于调用起点或不足最小年龄时，都不能据此检查旧块。
    if (createdAt <= UtcTime{} || createdAt > startedAt_ || startedAt_ - createdAt < options_.minChunkAge) {
      // 正常略过过新的数据，给尚在发布中的键留出时间。
      co_return std::nullopt;
    }
    // 拆出表与块的 UUID，以便反查候选。
    auto parsed = parseBlobKvBlobId(meta.chunkId);
    // 标识无法解析时终止该源检查。
    CO_RETURN_ON_ERROR(parsed);
    // 即使来自表范围扫描也要拒绝属于其他表的块。
    if (parsed->table != table_) {
      co_return MAKE_ERROR_F(StatusCode::kDataCorruption,
                             "Wrong compaction table: dataChunkId={} parsedTable={} expectedTable={}",
                             meta.chunkId,
                             parsed->table,
                             table_);
    }
    // 保留物理块身份供后续路由和键位置核对。
    sourceChunk.chunkUuid = parsed->uuid;
    // 由同一表和块 UUID 构造键层候选地址。
    candidateChunkId = makeCandidateChunkId(table_, sourceChunk.chunkUuid);
  } else {
    // 候选扫描和尾批重读都从候选前缀解析源 UUID。
    auto parsed = parseCandidateChunkId(table_, meta.chunkId);
    // 返回的标识不属于本表候选范围时按数据损坏上报。
    if (!parsed) {
      co_return makeError(StatusCode::kDataCorruption, parsed.error().message());
    }
    // 将索引标识中的 UUID 用于构造 HDD 地址。
    sourceChunk.chunkUuid = *parsed;
    // 复用扫描得到的完整候选标识读取键层记录。
    candidateChunkId = meta.chunkId;
  }

  // 仅当候选列表携带完整非空内容时才能省去一次键层读取。
  if (!options_.scansHdd() && !meta.inlineData.empty() && meta.inlineData.size() == meta.length) {
    // 按候选记录格式解码列表附带的字节。
    auto record = deserializeCandidateRecord(meta.inlineData);
    // 无法解码时不能把损坏记录当作尚未登记。
    CO_RETURN_ON_ERROR(record);
    // 将记录移入当前源快照，供后续布局和位图检查。
    sourceChunk.candidate = std::move(*record);
    // 版本必须来自同一次列举，才能保护随后基于此内容的条件更新。
    sourceChunk.candidateEtag = meta.etag;
  } else {
    monitor::ScopedLatencyWriter latency(sourceLatency, tableMetricTag(table_, "candidate_read"));
    // 物理扫描、尾批及缺少完整内联数据的列表项都按标识单独读取。
    auto reads = co_await keys_.batchRead(table_, {&candidateChunkId, 1}, user_, readDeadline);
    // 批读整体失败时没有可用的逐项结果。
    CO_RETURN_ON_ERROR(reads);
    // 单个候选请求对应结果数组首项。
    auto &read = reads->front();
    // 找到记录才可解释其内容和版本。
    if (read.found) {
      // 按确切长度解码二进制记录，避免把内容当作以零结尾的文本。
      auto record = deserializeCandidateRecord({reinterpret_cast<const char *>(read.data.data()), read.data.size()});
      // 记录损坏时放弃该源，防止覆盖既有退役证据。
      CO_RETURN_ON_ERROR(record);
      // 保存已解码的候选目录和引用观测。
      sourceChunk.candidate = std::move(*record);
      // 同时接管该版记录的条件写凭据。
      sourceChunk.candidateEtag = std::move(read.etag);
    // 仅明确返回不存在才可走缺失分支，其他读取错误需要上报。
    } else if (read.status.code() != StorageClientCode::kChunkNotFound) {
      co_return makeError(std::move(read.status));
    // 从索引发现的候选可能已被并发回收，不能据旧列表项重建。
    } else if (!options_.scansHdd()) {
      // 返回空来源，物理扫描缺少候选则继续尝试登记。
      co_return std::nullopt;
    }
  }

  // 物理扫描已知真实链，候选扫描稍后必须用重算的 HDD 链替换它。
  sourceChunk.chainId = scanChainId;
  // 无候选时缺少记录中的版本，只能由物理链反推一个匹配版本。
  if (!sourceChunk.candidate) {
    // 按版本映射的遍历顺序尝试各个历史布局。
    for (const auto &[tableVersion, chains] : chainsByTableVersion_) {
      // 用同一块标识重算该版本下应落到的链。
      auto routedChain = route(sourceChunk.chunkUuid, tableVersion);
      // 只有能映射回实际扫描链的版本才可用于登记。
      if (routedChain && *routedChain == sourceChunk.chainId) {
        // 取第一个匹配版本，不能由链号唯一确定原写入版本。
        sourceChunk.chainTableVersion = tableVersion;
        break;
      }
    }
    // 仍为零说明没有可用的历史定位信息。
    if (!sourceChunk.chainTableVersion) {
      co_return MAKE_ERROR_F(StorageClientCode::kRoutingError,
                             "No historical route for inventory chunk: chunk={} scanChain={}",
                             sourceChunk.chunkUuid,
                             scanChainId);
    }
    // 未登记块跳过位图预筛，继续读取页脚核对引用。
    co_return sourceChunk;
  }

  // 已有候选必须先与本表布局兼容才能解释目录和退役位。
  CO_RETURN_ON_ERROR(sourceChunk.candidate->validateLayout(config_));
  // 源数据沿用候选记载的历史版本，避免按当前扩容后布局寻址。
  sourceChunk.chainTableVersion = sourceChunk.candidate->chunkChainTableVersion;
  // 重算实际数据链，不能仅信任候选保存的链号。
  auto routedChain = route(sourceChunk.chunkUuid, sourceChunk.chainTableVersion);
  // 找不到相应版本时无法安全读取或回收。
  CO_RETURN_ON_ERROR(routedChain);
  // 候选链必须与映射一致，物理扫描还要与发现该块的链一致。
  if (*routedChain != sourceChunk.candidate->chainId || (options_.scansHdd() && *routedChain != scanChainId)) {
    co_return MAKE_ERROR_F(
        StorageClientCode::kRoutingError,
        "Candidate chain mismatch: chunk={} chainTableVersion={} routedChain={} candidateChain={} scanChain={}",
        sourceChunk.chunkUuid,
        sourceChunk.chainTableVersion,
        *routedChain,
        sourceChunk.candidate->chainId,
        scanChainId);
  }
  // 后续页脚和值读取都使用通过核对的数据链。
  sourceChunk.chainId = *routedChain;
  // Inventory also repairs missed hints, so it must not trust the bitmap's estimate.
  // 候选路径先用已有退役信息预筛，物理巡检需要重新发现遗漏的引用变化。
  if (!options_.scansHdd()) {
    // 从总载荷中扣掉已退役区间，估算仍可能有效的字节数。
    const uint64_t estimatedLiveBytes = sourceChunk.candidate->estimatedLiveBytes();
    // 只有一次完整观察的零值才表示此前确实未发现引用。
    const bool zeroObserved = sourceChunk.candidate->observationComplete && sourceChunk.candidate->liveBytes == 0;
    // A source chunk last observed (empty) longer than retireUnreferencedAfter ago is at least that old: check it
    // again so its unreferenced keys get the bits a bitmap-only reclaim needs. Each check renews the observation, so
    // a chunk still too young by its Footer time is read at most once per that age, not every round.
    // 取最近检查时间控制重复核对频率，最终补位资格另看页脚。
    const auto observedAt = UtcTime::fromMicroseconds(sourceChunk.candidate->checkedAtUs);
    // 曾观测为空但位图仍有缺口时，达到复查间隔后允许重新读取。
    const bool retireEmpty = zeroObserved && estimatedLiveBytes && options_.retireUnreferencedAfter &&
                             // 缺失或未来的检查时间不能用来证明已等够间隔。
                             sourceChunk.candidate->checkedAtUs && observedAt <= startedAt_ &&
                             // 用固定轮次起点计算年龄，避免同轮内门槛漂移。
                             startedAt_ - observedAt >= *options_.retireUnreferencedAfter;
    // 位图已无剩余字节，或此前观测为空且不需再补位时走回收分支。
    if (!estimatedLiveBytes || (zeroObserved && !retireEmpty)) {
      monitor::ScopedLatencyWriter latency(sourceLatency, tableMetricTag(table_, "reclaim"));
      // 是否真正删除仍取决于开关、位图条件和读者宽限期。
      CO_RETURN_ON_ERROR(co_await drop(candidateChunkId, result, readDeadline));
      // 无论本次回收还是推迟，都无需再为迁移读取值。
      co_return std::nullopt;
    }
    // Packs of tiny values fill the Footer before the payload. With a saved Footer length, skip them here instead of
    // re-reading the Footer and every KeyRecord each sweep; a retirement lowers the estimate. Old records, and
    // lengths no Footer within this table's budget can have, use the full check below.
    // 页脚固定开销全额保留，只有条目编码按未退役项数占比折算。
    auto estimatedFooterBytes = sourceChunk.candidate->estimatedLiveFooterBytes();
    // 超出本表页脚预算的长度不能作为排除依据。
    if (sourceChunk.candidate->footerLength > config_.footer_reserved()) {
      // 丢弃异常估算，让后续实际页脚检查有机会纠正判断。
      estimatedFooterBytes.reset();
    }
    // 即使已到空块复查时间也须通过预筛，缺少页脚估算时只看载荷。
    if (!isUnderutilized(estimatedLiveBytes, estimatedFooterBytes.value_or(0))) {
      // 任一空间维度不够稀疏时不花费后续读取成本。
      co_return std::nullopt;
    }
  }
  // 返回已解析的来源，真正的有效字节数仍待当前键记录确认。
  co_return sourceChunk;
}

// 用当前键记录核对历史页脚，为存活键保留条件写快照并标出失效区间。
CoTryTask<CompactionPass::LiveKeyCheck> CompactionPass::checkLiveKeys(const Uuid &chunkUuid,
                                                                      flat::ChainId chainId,
                                                                      std::span<const FooterEntry> footerEntries,
                                                                      bool retireUnreferenced,
                                                                      CompactionResult &result,
                                                                      Deadline readDeadline) {
  // footerDirectory() has already verified unique keys and contiguous non-empty ranges starting at 0,
  // so sorting Footer entries by offset aligns index `i` 1-to-1 with Candidate bitmap bit `i`.
  // 用指针排序，保留原页脚内容和字符串的所有权。
  std::vector<const FooterEntry *> entriesByOffsetOrder;
  // 每个目录条目对应一个待核对的位置。
  entriesByOffsetOrder.reserve(footerEntries.size());
  // 遍历已验证键唯一且区间连续的页脚。
  for (const FooterEntry &entry : footerEntries) {
    // 指针只在本次检查期间借用，调用者持有页脚直到等待结束。
    entriesByOffsetOrder.push_back(&entry);
  }
  // 将目录顺序转换为候选位图采用的物理顺序。
  std::sort(entriesByOffsetOrder.begin(), entriesByOffsetOrder.end(), [](const FooterEntry *a, const FooterEntry *b) {
    // 较小的源偏移对应较低的位号。
    return a->offset < b->offset;
  });

  // Footer keys are historical; read current SSD KeyRecords (saving ETags for later CAS) to see which keys are live.
  // 批读请求顺序决定返回结果与位图下标的对应关系。
  std::vector<ChunkId> keyChunkIds;
  keyChunkIds.reserve(entriesByOffsetOrder.size());
  // 按刚排好的物理顺序构造键记录地址。
  for (const FooterEntry *entry : entriesByOffsetOrder) {
    // 使用当前表的键前缀，避免误读同名的其他表记录。
    keyChunkIds.push_back(makeMetaChunkId(table_, entry->key));
  }
  // 在计时作用域外持有批读结果，供后续逐项解析。
  Result<std::vector<KeyStore::ReadResult>> reads = makeError(StatusCode::kUnknown);
  {
    monitor::ScopedLatencyWriter latency(sourceLatency, tableMetricTag(table_, "key_read"));
    // 一次读取所有键的当前版本，旧页脚本身无法证明值仍可见。
    reads = co_await keys_.batchRead(table_, keyChunkIds, user_, readDeadline);
  }
  // 批读失败时不能推断任何键已经解除引用。
  CO_RETURN_ON_ERROR(reads);

  // 分别累计有效载荷、装包需求和可补记的位。
  LiveKeyCheck check;
  // 条目数决定有效位数，目录最后一个结束偏移不占位。
  const size_t entryCount = entriesByOffsetOrder.size();
  // 仅到达补位条件时才建立临时位图。
  if (retireUnreferenced) {
    // 此处按待核对的目录规模计数，之后解析仍有可能失败。
    result.entriesChecked += entryCount;
    // 先假设所有条目都无引用，确认存活后逐项清位。
    check.unreferencedBitmap.assign(Bits::blockCount(entryCount), ~uint64_t{0});
    // 最后一个字未填满时需要去掉无对应条目的高位。
    if (const auto tailBits = entryCount % Bits::bitsPerBlock) {
      // 只保留最低的有效位，避免补位计数包含填充位。
      check.unreferencedBitmap.back() = (uint64_t{1} << tailBits) - 1;
    }
  }
  // 即使没有存活条目也要预留页脚固定字段和尾部开销。
  check.liveFooterBytes = ChunkFooter::bodyFixedWireSize(kTableIdSize) + ChunkFooter::TRAILER_SIZE;

  // 同一下标同时定位页脚条目、批读结果和候选退役位。
  for (size_t i = 0; i < entryCount; ++i) {
    // 以源块中的偏移顺序解释旧值范围。
    const FooterEntry &footerEntry = *entriesByOffsetOrder[i];
    // 取出同一键的当前记录及其版本标记。
    auto &read = (*reads)[i];
    // 未找到时先区分确实缺失和读取失败。
    if (!read.found) {
      // 键记录已不存在，保留临时位图中的无引用标记。
      if (read.status.code() == StorageClientCode::kChunkNotFound) {
        continue;
      }
      // 其他错误不能当作无引用，整次检查失败且不提交临时位图。
      co_return makeError(std::move(read.status));
    }
    // 依据表布局解码当前键记录，取得位置列表和业务属性。
    auto decoded = decodeKeyRecord({reinterpret_cast<const char *>(read.data.data()), read.data.size()}, config_);
    // 无法解释的记录会使本块观测不完整，立即退出。
    CO_RETURN_ON_ERROR(decoded);
    auto &keyRecord = decoded->record;
    // 墓碑代表该键已删，不再引用页脚中的旧值。
    if (keyRecord.tombstone) {
      continue;
    }
    // 在所有分段中查找仍指向当前源 UUID 的位置。
    const auto matchingLoc = std::find_if(keyRecord.locations.begin(),
                                          keyRecord.locations.end(),
                                          [&](const auto &part) { return part.chunkUuid == chunkUuid.asStringView(); });
    // 键已转向别处或变为内联时，旧条目保留无引用标记。
    if (matchingLoc == keyRecord.locations.end()) {
      continue;
    }

    // Keys in a Footer are unique, so if this key still references `chunkUuid`, its location must match `footerEntry`.
    // A multipart value has one location per part and a whole-value CRC, so only its part range is checked here.
    // 页脚决定当前条目是否只是大值中的一个分段。
    const bool isMultiPart = footerEntry.isMultiPart();
    // 有引用却缺少版本或字节范围不一致时，不允许凭该快照迁移。
    if (read.etag.empty() || matchingLoc->offset != footerEntry.offset || matchingLoc->size != footerEntry.size ||
        // 单段值还必须只有一个位置并且整值校验码相符。
        (!isMultiPart && (keyRecord.locations.size() != 1 || keyRecord.crc32 != footerEntry.crc32))) {
      co_return MAKE_ERROR_F(
          StatusCode::kDataCorruption,
          "Compaction KeyRecord does not match Footer: chunk={} key_hex={} hasEtag={} locOffset={} entryOffset={} "
          "locSize={} entrySize={} locations={} multiPart={} recordCrc={:08x} entryCrc={:08x}",
          chunkUuid,
          folly::hexlify(footerEntry.key),
          !read.etag.empty(),
          uint64_t(matchingLoc->offset),
          footerEntry.offset,
          uint64_t(matchingLoc->size),
          footerEntry.size,
          keyRecord.locations.size(),
          isMultiPart,
          uint32_t(keyRecord.crc32),
          footerEntry.crc32);
    }
    // 按键记录自身保存的链表版本重算这一分段的链号。
    auto keyChainId = route(chunkUuid, keyRecord.chunkChainTableVersion);
    // 历史链表不可用时不能确认引用指向当前物理块。
    CO_RETURN_ON_ERROR(keyChainId);
    // 链号及链表标识都要一致，仅匹配 UUID 不足以通过路由检查。
    if (*keyChainId != chainId || keyRecord.chunkChainTableId != config_.chunk_chain_table_id().toUnderType()) {
      co_return MAKE_ERROR_F(StorageClientCode::kRoutingError,
                             "Compaction KeyRecord chain mismatch: chunk={} key_hex={} keyChain={} expectedChain={} "
                             "keyTableId={} expectedTableId={}",
                             chunkUuid,
                             folly::hexlify(footerEntry.key),
                             *keyChainId,
                             chainId,
                             uint32_t(keyRecord.chunkChainTableId),
                             config_.chunk_chain_table_id());
    }

    // 仅启用补位时才有临时位图可更新。
    if (!check.unreferencedBitmap.empty()) {
      // 清除仍有引用的项，防止后续把它并入退役位图。
      Bits::clear(check.unreferencedBitmap.data(), i);
    }
    // 存活字节包含多段值在本块占用的那一段。
    check.liveBytes += footerEntry.size;
    // 多段引用只参与存活核算，不进入单块重新装包路径。
    if (isMultiPart) {
      continue;
    }
    // 单段键的页脚预算包括键名和当前标签的编码长度。
    check.liveFooterBytes +=
        ChunkFooter::entryWireSize(footerEntry.key.size(), ChunkFooter::tagsWireSize(keyRecord.tags), false);
    // 窗口另计值、键名以及已读取的序列化记录，不能只看值长。
    const uint64_t bufferedBytes = footerEntry.size + footerEntry.key.size() + read.data.size();
    // 先算出整个来源的内存预算，再决定能否读取载荷。
    check.relocatableBatch.bufferedBytes += bufferedBytes;
    // 保存源身份和键副本，使后续任务不依赖页脚的生命周期。
    check.relocatableBatch.entries.push_back({.sourceChunkUuid = chunkUuid,
                                              .key = footerEntry.key,
                                              // 接管原记录，发布时据此保留业务属性并定位旧区间。
                                              .originalRecord = std::move(keyRecord),
                                              // 将同次读取的版本和快照绑定，禁止覆盖更新后的键。
                                              .expectedTag = std::move(read.etag),
                                              .bufferedBytes = bufferedBytes});
  }
  // 所有条目核对完成后才交回本块观测。
  co_return check;
}

// 把单个源块中仍需迁移的区间读到一块共享缓冲区，再复制给窗口。
CoTryTask<CompactionBatch> CompactionPass::readChunkPayloads(CompactionBatch batch,
                                                             const ChunkId &dataChunkId,
                                                             flat::ChainId chainId,
                                                             Deadline readDeadline) {
  // 在整个异步读取和复制期间保持注册内存有效。
  std::optional<net::RDMABuf> buffer;
  {
    monitor::ScopedLatencyWriter latency(sourceLatency, tableMetricTag(table_, "buffer_wait"));
    // 申请一块读缓冲，等待时间计入当前来源的局部预算。
    buffer = co_await allocator_.alloc(readDeadline.timePoint());
  }
  // 截止前未获得缓冲时不能构造有效的读目标。
  if (!buffer) {
    co_return makeError(deadlineExceeded("compaction read buffer"));
  }
  // 将注册内存包装成数据客户端可核验的缓冲区。
  IOBuffer io(*buffer);
  // 每个单段键对应一个读区间，多个操作共用同一个缓冲区。
  std::vector<ChunkStore::ReadOpBuf> ops;
  ops.reserve(batch.entries.size());
  // 目标缓冲区从头紧密排列，跳过源中的无效空洞。
  size_t bufferOffset = 0;
  // 按批内条目顺序构造请求，使返回数据能按下标配对。
  for (auto &entry : batch.entries) {
    // 前面的核对已保证可迁移键恰有一个位置。
    const auto &loc = entry.originalRecord.locations.front();
    // 全部请求读取同一物理 Blob，仅偏移和长度不同。
    ops.push_back({.chunkId = dataChunkId,
                   // 读取起点沿用键记录中的源字节偏移。
                   .offset = static_cast<uint32_t>(loc.offset),
                   // 请求长度限定为该值在源块中的字节数。
                   .length = static_cast<uint32_t>(loc.size),
                   // 目标地址按有效值紧排，与原始偏移相互独立。
                   .data = io.data() + bufferOffset,
                   // 批读只传一块注册内存，因此所有区间都引用下标零。
                   .ioBufIndex = 0,
                   // 使用历史路由核验过的源链，避免读取新布局中的同名地址。
                   .chainId = chainId,
                   .result = Status::OK});
    // 下一段从已安排的有效数据末尾开始。
    bufferOffset += loc.size;
  }
  {
    monitor::ScopedLatencyWriter latency(sourceLatency, tableMetricTag(table_, "payload_read"));
    // 等待数据客户端完成批读和逐项长度检查，缓冲区在此期间不可复用。
    auto dispatched = co_await chunks_.batchReadBuf(table_, ops, {&io, 1}, user_, readDeadline);
    // 参数校验或预算失败可导致整批未派发，此时不能读取默认操作状态。
    if (dispatched.isNotDispatched()) {
      co_return makeError(dispatched.error());
    }
  }
  // 成功派发只说明结果可查，仍须排除单项失败或短读。
  for (auto &op : ops) {
    // 任一区间不完整就放弃整个来源，避免发布残缺值。
    if (!op.result.isOK()) {
      co_return makeError(std::move(op.result));
    }
  }
  // 所有区间成功后按请求下标交回对应条目。
  for (size_t i = 0; i < ops.size(); ++i) {
    // 复制出独立字节，离开函数即可归还 RDMA 缓冲区。
    batch.entries[i].data.assign(ops[i].data, ops[i].data + ops[i].length);
  }
  // 一整个来源只贡献一个块额度，与其中键数无关。
  batch.chunkBudget = 1;
  // 返回自持有数据的批次，后续装包不再占用读缓冲。
  co_return batch;
}

// 在一个源读取许可内完成定位、引用核对、候选更新和可选的值读取。
CoTryTask<CompactionBatch> CompactionPass::load(const storage::ChunkMeta &meta,
                                                flat::ChainId scanChainId,
                                                CompactionResult &result) {
  // 守卫在本次加载退出时归还已获得的许可，包括错误早退。
  SemaphoreGuard slot(sourceReadSlots_);
  {
    monitor::ScopedLatencyWriter latency(sourceLatency, tableMetricTag(table_, "slot_wait"));
    // 各链共用读取槽，等待不能耗尽整轮期限后继续排队。
    if (!co_await slot.coTryWaitFor(deadline_.timePoint() - SteadyClock::now())) {
      // 未取得许可就以源读取等待超时结束。
      co_return makeError(deadlineExceeded("compaction source slot"));
    }
  }
  // 获得许可后再开始本次源操作预算，且不能晚于扫描期限。
  const Deadline readDeadline = operationDeadline();
  monitor::ScopedLatencyWriter totalLatency(sourceLatency, tableMetricTag(table_, "total"));
  if (options_.TEST_beforeSourceRead) {
    CO_RETURN_ON_ERROR(co_await options_.TEST_beforeSourceRead());
  }
  // 排队期间可能收到停止请求，发起实际读取前再次检查。
  CO_RETURN_ON_ERROR(running());
  // 从列表元数据解析来源，必要时会先尝试回收已空候选。
  auto resolved = co_await resolveSourceChunk(meta, scanChainId, result, readDeadline);
  // 解析或路由错误交给扫描方计为源失败。
  CO_RETURN_ON_ERROR(resolved);
  // 正常过滤掉的来源用成功的空批表示。
  if (!*resolved) {
    co_return CompactionBatch{};
  }
  // 借用解析结果直到本次加载完成。
  SourceChunk &sourceChunk = **resolved;

  // 用物理标识读取页脚和值。
  const ChunkId dataChunkId = makeBlobId(table_, sourceChunk.chunkUuid);
  // 同一源的候选标识用于更新观察或清理悬空索引。
  const ChunkId candidateChunkId = makeCandidateChunkId(table_, sourceChunk.chunkUuid);
  // 物理列表给出 Blob 长度，SSD 列表长度属于候选记录，不能代用。
  FooterReadLayout footerLayout{options_.scansHdd() ? meta.length : 0, 0};
  // 候选扫描使用记录布局，物理扫描仅在候选保存了块长时才覆盖列表长度。
  if (sourceChunk.candidate && (!options_.scansHdd() || sourceChunk.candidate->blobLength)) {
    // 由记录恢复页脚读范围，兼容没有精确长度的旧布局。
    footerLayout = sourceChunk.candidate->footerLayout(config_.chunk_size());
  }
  // 跨越计时作用域保留页脚和实际 Blob 长度。
  Result<std::vector<ReadFooterResult>> footers = makeError(StatusCode::kUnknown);
  {
    monitor::ScopedLatencyWriter latency(sourceLatency, tableMetricTag(table_, "footer_read"));
    // 按已验证的源链及布局读取一个页脚，限定块长和预留区大小。
    footers = co_await batchReadFooters(chunks_,
                                        allocator_,
                                        table_,
                                        {&dataChunkId, 1},
                                        {&sourceChunk.chainId, 1},
                                        {&footerLayout, 1},
                                        config_.chunk_size(),
                                        config_.footer_reserved(),
                                        user_,
                                        readDeadline);
  }
  // 批量读取失败时没有单块结果可供判定。
  CO_RETURN_ON_ERROR(footers);
  // 本批只有一个来源，后续单独判断数据缺失和格式错误。
  const auto &footerResult = footers->front();
  // 候选扫描读到缺块且持有原 ETag 时可清理悬空候选，此处不受 reclaim 开关限制。
  if (footerResult.isMissing() && !options_.scansHdd() && !sourceChunk.candidateEtag.empty()) {
    // The data chunk is gone: drop its Candidate, which nothing else would where only full bitmaps are reclaimed.
    // 带上旧版本，防止并发维护刚写入的候选被无条件移除。
    KeyStore::RemoveOp op{.chunkId = candidateChunkId, .expectedTag = sourceChunk.candidateEtag, .result = Status::OK};
    // 只删除键层记录，不再发送数据删除。
    CO_RETURN_ON_ERROR(co_await keys_.batchRemove(table_, {&op, 1}, user_, readDeadline));
    // 条件冲突意味着旧快照已失效，可以跳过，其他错误仍需上报。
    if (!op.result.isOK() && !KeyStore::isWriteConflict(op.result)) {
      co_return makeError(std::move(op.result));
    }
    // 按实际删除量记账，条件冲突不会增加计数。
    result.candidatesRemoved += op.numRemoved;
    // 物理值不存在，无法进入装包窗口。
    co_return CompactionBatch{};
  }
  // 校验表前缀、键唯一性和区间合法性，并生成物理偏移目录。
  auto directory = footerDirectory(footerResult, table_);
  // 损坏或缺失的页脚不能用于推断键已失效。
  CO_RETURN_ON_ERROR(directory);
  // 有空洞时目录函数会清空偏移数组，无法建立逐条位图。
  if (directory->offsets.empty()) {
    co_return MAKE_ERROR_F(StatusCode::kDataCorruption,
                           "Compaction requires contiguous entries: chunk={}",
                           sourceChunk.chunkUuid);
  }
  // A multipart chunk holds one part of a large value: never relocated, only reconciled.
  // 任一多段条目都使整块退出普通迁移路径。
  const bool isMultiPart = std::any_of(footerResult.footer.entries.begin(),
                                       footerResult.footer.entries.end(),
                                       [](const FooterEntry &entry) { return entry.isMultiPart(); });
  // 物理对账已在解析时按元数据时间筛过年龄，默认启用补位。
  bool retireUnreferenced = options_.source == CompactionOptions::Source::kHddReconcile;
  // 候选模式可为旧块单独开启无引用检查。
  if (options_.retireUnreferencedAfter) {
    // A time base in the future is too young.
    // 候选没有物理列表时间，改用写入批次记录在页脚中的微秒时间。
    const auto writtenAt = UtcTime::fromMicroseconds(footerResult.footer.createTimestampUs);
    // 时间有效、没有超前且已达到安全年龄时才允许据当前引用补位。
    retireUnreferenced =
        writtenAt > UtcTime{} && writtenAt <= startedAt_ && startedAt_ - writtenAt >= *options_.retireUnreferencedAfter;
  }
  // 不需要对账的多段块既不迁移也无需再读键记录。
  if (isMultiPart && !retireUnreferenced) {
    co_return CompactionBatch{};
  }
  // 候选目录必须和页脚逐个偏移一致，否则同一位可能指向不同的值。
  if (sourceChunk.candidate && sourceChunk.candidate->offsets != directory->offsets) {
    co_return MAKE_ERROR_F(StatusCode::kDataCorruption,
                           "Candidate directory mismatch: chunk={} candidateEntries={} footerEntries={}",
                           sourceChunk.chunkUuid,
                           sourceChunk.candidate->offsets.size() - 1,
                           directory->offsets.size() - 1);
  }

  // 批读当前键记录，验证历史位置，按年龄决定是否构造无引用位图。
  auto liveCheck = co_await checkLiveKeys(sourceChunk.chunkUuid,
                                          sourceChunk.chainId,
                                          footerResult.footer.entries,
                                          retireUnreferenced,
                                          result,
                                          readDeadline);
  // 引用检查不完整时不写观测，也不尝试读取值。
  CO_RETURN_ON_ERROR(liveCheck);
  // 将单段存活键的快照移出，供窗口预算检查和批读使用。
  auto relocatableBatch = std::move(liveCheck->relocatableBatch);
  // 借用临时位图，稍后就地扣除候选中已有的退役位。
  auto &unreferencedBitmap = liveCheck->unreferencedBitmap;
  // 以当前引用字节数判断空块和实际载荷占比。
  const uint64_t liveBytes = liveCheck->liveBytes;
  // 页脚占用另算，避免大量小值使数据区看似空闲。
  const uint64_t liveFooterBytes = liveCheck->liveFooterBytes;

  // 满位图与仍有引用的实际观测相矛盾，需要单独告警。
  if (liveBytes && sourceChunk.candidate && sourceChunk.candidate->fullyRetired()) {
    // 上报矛盾的来源及字节数，此处不清除已记录的退役位。
    reportFullBitmapLiveBytes(table_, metricWork(), sourceChunk.chunkUuid, liveBytes);
  }
  // Keep only bits the Candidate lacks, so a repeated reconciliation writes and counts nothing new.
  // 仅统计此次观测可以新增的位，重复巡检不重复计入。
  uint64_t newlyRetired = 0;
  // 每轮处理一个六十四位字，未启用补位时循环为空。
  for (size_t i = 0; i < unreferencedBitmap.size(); ++i) {
    // 已有候选保存了其他任务确认的退役证据。
    if (sourceChunk.candidate) {
      // 取无引用位与旧位图的差集，新候选则保留全部无引用位。
      unreferencedBitmap[i] &= ~sourceChunk.candidate->retired[i];
    }
    // 累加差集中置一的位数，判断是否值得写回。
    newlyRetired += std::popcount(unreferencedBitmap[i]);
  }
  // Tiny values can fill the Footer long before the payload. Moving those live keys
  // again cannot improve packing; only retired keys free their Footer space.
  // Reconciliation still records new retirement bits on such chunks; a multipart chunk is written only for them.
  // 普通块为空时可登记零观测，有值时必须同时满足两项稀疏条件。
  const bool shouldRelocate = !isMultiPart && (!liveBytes || isUnderutilized(liveBytes, liveFooterBytes));
  // 既不适合迁移也没有新增退役信息时，无需改写候选。
  if (!shouldRelocate && !newlyRetired) {
    co_return CompactionBatch{};
  }

  // Register inventory chunks, and remember complete zero observations from normal scans too.
  // Otherwise a slow Pending/reclaim sweep makes compaction repeatedly read the same empty chunk.
  // An observation does not retire bitmap entries or authorize deletion; only reconciliation adds
  // its unreferenced keys to the bitmap in the same write.
  // CAS against the pre-inspection revision; a conflict discards this observation.
  // A chunk with live keys left records only its new retirements: its observation is about to change.
  // 物理扫描登记观测，候选扫描有待迁移键时避免写入即将变化的存活量。
  const bool shouldObserve = options_.scansHdd() || relocatableBatch.entries.empty();
  // 需要保存观测或新增退役位时才执行候选条件写。
  if (shouldObserve || newlyRetired) {
    // 未登记的物理块需要从实际目录重建候选。
    if (!sourceChunk.candidate) {
      // 原地创建记录，随后补齐路由、容量和目录。
      sourceChunk.candidate.emplace();
      // 保存已核验的物理链，后续回收还会复核历史映射。
      sourceChunk.candidate->chainId = sourceChunk.chainId;
      // 标明候选所属的数据链表。
      sourceChunk.candidate->chunkChainTableId = config_.chunk_chain_table_id().toUnderType();
      // 记录可将源 UUID 映射回实际链的历史版本。
      sourceChunk.candidate->chunkChainTableVersion = sourceChunk.chainTableVersion;
      // 使用表的数据容量作为利用率分母，不把页脚空间算作载荷。
      sourceChunk.candidate->capacityBytes = config_.chunkDataCapacity();
      // 接管有序偏移和最后的结束边界，确定每一位对应的字节范围。
      sourceChunk.candidate->offsets = std::move(directory->offsets);
      // 相邻偏移构成一项，新位图从全部未退役开始。
      sourceChunk.candidate->retired.resize(Bits::blockCount(sourceChunk.candidate->offsets.size() - 1), 0);
      // 保存读取到的物理长度，适配按需缩小的块。
      sourceChunk.candidate->blobLength = footerResult.blobLength;
      // 保存实际页脚编码长度，以便后续预筛估算占用。
      sourceChunk.candidate->footerLength = footerResult.footer.wireSize();
    // 已有候选没有版本时不能安全地条件覆盖。
    } else if (sourceChunk.candidateEtag.empty()) {
      co_return MAKE_ERROR_F(StatusCode::kDataCorruption, "Candidate has no ETag: chunk={}", sourceChunk.chunkUuid);
    }
    // 在本地快照中合并观测和退役证据，随后一次提交。
    auto &record = *sourceChunk.candidate;
    // 只遍历本次生成的补位字，未启用时不触碰原位图。
    for (size_t i = 0; i < unreferencedBitmap.size(); ++i) {
      // 按位并入差集，保留此前已经确认的退役项。
      record.retired[i] |= unreferencedBitmap[i];
    }
    // 仅在需要完整观测时更新时间和存活量。
    if (shouldObserve) {
      // 满位图按零引用处理，否则有效的非零观测会清除宽限期起点。
      record.recordObservation(UtcTime::now().toMicroseconds(), liveBytes);
    }
    // 序列化后的字节必须存活到异步写返回。
    auto bytes = serde::serialize(record);
    // 同一候选的一次写同时携带目录、位图和观测。
    KeyStore::WriteOp op{.chunkId = candidateChunkId,
                         .data = {reinterpret_cast<const uint8_t *>(bytes.data()), bytes.size()},
                         // 已有候选只允许替换检查前读到的版本。
                         .expectedTag = sourceChunk.candidateEtag,
                         // 新候选使用仅创建语义，避免覆盖并发登记。
                         .failIfExists = sourceChunk.candidateEtag.empty()};
    // 使用本次源读取期限完成键层条件写，再判别单项状态。
    CO_RETURN_ON_ERROR(co_await keys_.batchWrite(table_, {&op, 1}, user_, readDeadline));
    // The Candidate changed since it was read: skip this chunk until the next run. Live keys still move; their
    // source chunk's retirements wait for the next check. Counted, so a leak sweep knows this chunk went unchecked.
    // 其他任务已修改候选，本地补位不能算作成功。
    if (KeyStore::isWriteConflict(op.result)) {
      // 单独统计冲突，供巡检识别未完成的核对。
      ++result.conflicts;
      // 只有候选扫描中可迁移且仅补位的写冲突能继续搬值，键发布另由各自的 ETag 保护。
      if (shouldObserve || !shouldRelocate) {
        co_return CompactionBatch{};
      }
    // 非条件冲突的写错误使此次源处理失败。
    } else if (!op.result.isOK()) {
      co_return makeError(std::move(op.result));
    } else {
      // 仅确认写入后才计入候选更新。
      ++result.candidatesUpdated;
      // 新增退役位随候选写成功一起生效。
      result.entriesRetired += newlyRetired;
      // 仅启用快速回收的调用方需要收集内存提示。
      if (options_.collectReclaimHints) {
        // 满位图或有零观测起点的候选可进入后续宽限期队列。
        maybeRecordReclaimHint(candidateChunkId, *sourceChunk.candidate, &result.reclaimHints);
      }
    }
    // 纯盘点和只需补位的块在此结束，避免无用的值读取。
    if (options_.inventoryOnly() || !shouldRelocate) {
      co_return CompactionBatch{};
    }
  }
  // 没有可迁移键时无需占用读缓冲和装包额度。
  if (relocatableBatch.entries.empty()) {
    // 物理扫描只登记候选，实际删除限于候选路径。
    if (!options_.scansHdd()) {
      // 由独立回收流程重新检查资格，不能凭刚写的观测绕过宽限期。
      CO_RETURN_ON_ERROR(co_await drop(candidateChunkId, result, readDeadline));
    }
    // 把空批作为正常跳过交回扫描方。
    co_return relocatableBatch;
  }
  // 单个来源必须整体进入窗口，值加元数据超过目标时拒绝该来源。
  if (relocatableBatch.bufferedBytes > options_.windowBytes) {
    co_return MAKE_ERROR_F(StatusCode::kInvalidArg,
                           "Source chunk exceeds compaction window: chunk={} bufferedBytes={} windowBytes={}",
                           sourceChunk.chunkUuid,
                           relocatableBatch.bufferedBytes,
                           options_.windowBytes);
  }

  // 再次核对停止位和总期限，避免在长时间检查后继续派发。
  CO_RETURN_ON_ERROR(running());
  // 将快照交给读取协程，仍沿用本次加载的截止点。
  co_return co_await readChunkPayloads(std::move(relocatableBatch), dataChunkId, sourceChunk.chainId, readDeadline);
}

// 对窗口内的值执行按大小递减的首次适配装包，分别检查数据和页脚预算。
Result<PackPlan> CompactionPass::plan(std::span<const PutReq> reqs) const {
  // Reuse foreground validation and entry sizing, then replace only its grouping with denser packing.
  // Compaction repacks HDD chunks only and must never route entries into SSD inline storage.
  // 暂不自适应缩小块长，先借用前台规划器验证请求并计算条目尺寸。
  auto result = packer_.planPack(table_, reqs, /*adaptiveChunkSize=*/false);
  // 任一请求被拒绝就返回首个原因，禁止无声遗漏窗口里的键。
  if (!result.rejected.empty()) return makeError(std::move(result.rejected.front().status));
  // 已禁用内联，仍得到内联条目说明规划前提被破坏。
  if (!result.inlineIndices.empty()) {
    return makeError(StatusCode::kFoundBug, "Compaction received a non-HDD entry during repacking");
  }
  // 保留带原请求下标的条目，便于重排后定位原值。
  std::vector<PlannedEntry> order;
  order.reserve(reqs.size());
  // 拆开前台规划的各输出组，只保留单段条目。
  for (const auto &group : result.writeGroups) {
    // 重新分组只支持每组一个普通数据块。
    if (group.shape != WriteGroupShape::kPacked || group.chunks.size() != 1)
      return makeError(StatusCode::kFoundBug, "Compaction produced a multipart group");
    // 顺序收集组内所有条目，随后跨组重新分配。
    for (const auto &entry : group.chunks.front().entries) order.push_back(entry);
  }
  // 优先安放较大值，使小值有机会填入前面留下的空间。
  std::sort(order.begin(), order.end(), [](const auto &a, const auto &b) {
    // 大小相同时按原请求下标排序，使同一输入有稳定顺序。
    return a.size != b.size ? a.size > b.size : a.reqIndex < b.reqIndex;
  });

  // First-fit decreasing within this window; foreground packing and validation stay unchanged.
  // 数据容量已经扣除预留的页脚空间。
  const auto capacity = config_.chunkDataCapacity();
  // 页脚独立受限，不能借用空闲的数据预算。
  const auto footerBudget = config_.footer_reserved();
  // 每个新组从固定字段和尾部长度开始计费。
  const auto footerBase = ChunkFooter::bodyFixedWireSize(kTableIdSize) + ChunkFooter::TRAILER_SIZE;
  // 清除原有分组，条目副本仍在排序数组中。
  result.writeGroups.clear();
  // 依次为每个条目寻找第一个可容纳它的输出。
  for (const auto &entry : order) {
    // 回查原始请求取得键名和标签。
    const auto &req = reqs[entry.reqIndex];
    // 按普通单段编码计算本条目新增的页脚字节。
    const auto footerBytes =
        ChunkFooter::entryWireSize(req.key.size(), ChunkFooter::tagsWireSize(req.tags), /*multiPart=*/false);
    // 从最早建立的组开始寻找可用空间。
    auto group = std::find_if(result.writeGroups.begin(), result.writeGroups.end(), [&](const auto &group) {
      // 整理输出每组只包含一个物理块。
      const auto &chunk = group.chunks.front();
      // 两种容量都足够才能放入，刚好填满也允许。
      return chunk.dataBytes + entry.size <= capacity && chunk.footerBytes + footerBytes <= footerBudget;
    });
    // 现有组都容纳不下时再开一个输出。
    if (group == result.writeGroups.end()) {
      // 新组按普通合包格式发布，初始数据区为空。
      result.writeGroups.push_back({.shape = WriteGroupShape::kPacked,
                                    // 先生成分配记录标识，供写入前登记 Pending 使用。
                                    .pendingGroupId = Uuid::random(),
                                    // 物理 UUID 暂留空，确定实际发布组数后统一分配。
                                    .chunks = {{.chunkUuid = Uuid::zero(),
                                                .entries = {},
                                                .dataBytes = 0,
                                                // 新块尚无条目也要保留固定页脚开销。
                                                .footerBytes = footerBase,
                                                // 初始采用表的最大块长，分组完成后再按实际占用封装。
                                                .chunkSize = config_.chunk_size()}}});
      // 取得刚刚追加的组，避免使用扩容前的迭代器。
      group = std::prev(result.writeGroups.end());
    }
    // 选定目标块后同步维护条目和两类已用空间。
    auto &chunk = group->chunks.front();
    // 保存原请求下标，使发布结果能够对应原版本。
    chunk.entries.push_back(entry);
    // 后续组选择需要看到已占用的数据长度。
    chunk.dataBytes += entry.size;
    // 同步扣减可用页脚空间，防止小值条目过多。
    chunk.footerBytes += footerBytes;
  }
  // Seal like foreground writes: a small tail must not occupy a full chunk_size Blob.
  // Output chunk UUIDs are assigned in flush() only for groups actually published.
  // 自适应缩小开关沿用客户端运行配置。
  const bool adaptive = clientConfig_.adaptive_chunk_size();
  // 分组稳定后逐块计算最终物理长度。
  for (auto &group : result.writeGroups) {
    auto &chunk = group.chunks.front();
    // 启用自适应时按数据和页脚合计选择受配置上限约束的块长。
    chunk.chunkSize = packer_.sealedChunkSize(chunk.dataBytes, chunk.footerBytes, adaptive);
  }
  // 交回重排后的计划，是否值得发布仍由窗口判断。
  return result;
}

// 将来源合入共享窗口，达到任一目标时由当前工作者在锁外发布。
CoTryTask<void> CompactionPass::appendToPackingWindow(CompactionBatch source,
                                                      CompactionBatch &publishing,
                                                      CompactionResult &result) {
  {
    // 串行执行追加、检查和取走，防止两个工作者同时发布同一批条目。
    std::lock_guard lock(packingMutex_);
    // 整个来源连同剩余额度一起移入，实际字节数可能越过目标。
    packingWindow_.append(std::move(source));
    // 字节和键数均未达标时继续积累，返回时守卫自动释放锁。
    if (packingWindow_.bufferedBytes < options_.windowBytes && packingWindow_.entries.size() < windowKeyLimit_)
      co_return Void{};
    // 取走整窗并留下空窗，其他链可在本批发布期间继续填充。
    publishing = std::exchange(packingWindow_, {});
  }
  // Keep failed/partially published entries in this worker's window for source-ID based recovery.
  // 中途刷新允许留尾，出错时工作者保留本批供最终提取来源标识。
  CO_RETURN_ON_ERROR(co_await flush(publishing, /*flushTail=*/false, result));
  {
    // 重新加锁，因为发布期间其他工作者可能已填入新来源。
    std::lock_guard lock(packingMutex_);
    // Successful tails join fresh input immediately, rather than waiting for every scan worker.
    // 把未发布的尾组追加到当前窗口，不覆盖其他工作者的新增内容。
    packingWindow_.append(std::move(publishing));
    // 清空移走后仍可能留有计数的局部批次，避免结束时重复合并。
    publishing = {};
  }
  co_return Void{};
}

// 重新规划独占窗口，仅在预期减少块数时发布，并按需留下可继续合并的尾组。
CoTryTask<void> CompactionPass::flush(CompactionBatch &window, bool flushTail, CompactionResult &result) {
  // 以下操作都针对已从共享窗口取出的条目。
  auto &entries = window.entries;
  // 空批无需规划，也不能访问最后一个输出组。
  if (entries.empty()) co_return Void{};
  // 排序和分组前先检查整轮是否仍可继续。
  CO_RETURN_ON_ERROR(running());
  // Concurrent overwrites can put two revisions of a key in the same window.
  // Keep one original snapshot; a stale one still loses its ETag CAS.
  // 集合仅用于本窗口内去重，不跨窗口判定哪个键版本最新。
  folly::F14FastSet<std::string> keys;
  // 原地过滤，确保同一轮计划中一个键只发起一次条件发布。
  std::erase_if(entries, [&](const auto &entry) {
    // 第一次出现的快照保留，真正是否仍有效由键层条件写决定。
    if (keys.insert(entry.key).second) return false;
    // 去掉重复快照时同步扣除其占用的窗口字节。
    window.bufferedBytes -= entry.bufferedBytes;
    // 删除本条重复记录，不再次读取版本。
    return true;
  });
  // 将保留的快照转换为装包器使用的请求视图。
  std::vector<PutReq> reqs;
  reqs.reserve(entries.size());
  // 统计仍有条目参与本次计划的不同源块。
  folly::F14FastSet<Uuid> sources;
  // 请求顺序与去重后的条目下标保持一致。
  for (const auto &entry : entries) {
    // 借用值缓冲并沿用旧标签，所有输出结束之前不能移动条目。
    reqs.push_back(
        {.key = entry.key, .data = entry.data.data(), .size = entry.data.size(), .tags = entry.originalRecord.tags});
    // 同一块的多个键只算一个可能节省的来源。
    sources.insert(entry.sourceChunkUuid);
  }
  // A single source cannot save a Chunk; keep it for later input until the sweep ends.
  // 非最终刷新先保留单一来源，最终刷新时它会因无法减少块数而被跳过。
  if (!flushTail && sources.size() == 1) co_return Void{};
  // 依据本窗口内的值大小和页脚开销重新组合。
  auto planned = plan(reqs);
  // 计划失败时不清空窗口，外层仍可提取来源。
  CO_RETURN_ON_ERROR(planned);
  PackPlan &plan = *planned;
  // 先假设全部发布，再按尾组是否还能接纳新值调整。
  size_t publishCount = plan.writeGroups.size();
  // 保存尾组的窗口开销，稍后用于重建剩余批次。
  uint64_t retainedBytes = 0;
  // 只有中途刷新才考虑留尾，整轮结束时直接评估全部输出。
  if (!flushTail) {
    // 检查最后建立的组，前面的组仍可并发发布。
    const auto &tail = plan.writeGroups.back().chunks.front();
    // 按原请求下标累加尾组值、键和记录的内存开销。
    for (const auto &entry : tail.entries) retainedBytes += entries[entry.reqIndex].bufferedBytes;
    // A full or metadata-heavy tail cannot accept more entries within the window budget.
    // 留尾只检查载荷、窗口字节和键数，能否再塞入新键还要等下次规划核算页脚。
    if (tail.dataBytes < config_.chunkDataCapacity() && retainedBytes < options_.windowBytes &&
        tail.entries.size() < windowKeyLimit_) {
      // 将最后一组排除在本轮发布任务之外。
      --publishCount;
    } else {
      // 尾组也要发布时，窗口无需保留这部分字节。
      retainedBytes = 0;
    }
  }
  // 唯一一组被留下时维持现有窗口，等待下次刷新。
  if (!publishCount) co_return Void{};
  // Require a net reduction, including the retained tail. chunkBudget accounts for output already
  // written from these sources, so carrying entries forward cannot count the same saving twice.
  // 连尾组一起算，计划块数须同时小于去重后的源块数和剩余额度，旧块能否回收另行判断。
  if (plan.writeGroups.size() >= sources.size() || plan.writeGroups.size() >= window.chunkBudget) {
    // 无法净减少块数时按不同来源统计跳过量。
    result.skipped += sources.size();
    // 丢弃内存快照，本次放弃装包不会修改任何键的当前位置。
    window = {};
    // 主动放弃不算存储错误，调用者可以继续扫描。
    co_return Void{};
  }
  // Assign final placement UUIDs in one batch only for groups actually published.
  // 只为本次确实要写出的组分配放置用 UUID，尾组下次可能重排。
  chunks_.assignChunkUuids(table_, std::span<WriteGroupPlan>(plan.writeGroups).first(publishCount));
  // 每个并发输出写自己的结果槽，收齐后再合并。
  std::vector<CompactionResult> results(publishCount);
  // 失败信号只在当前窗口内阻止新输出，不撤销已经发出的操作。
  std::atomic<bool> publicationFailed{false};
  // 每个任务借用同一份只读计划和请求，独占对应组的结果。
  const auto publish = [&](size_t index) -> CoTryTask<void> {
    // 先前输出已失败时直接跳过，原始错误由失败任务返回。
    if (publicationFailed.load(std::memory_order_relaxed)) co_return Void{};
    // 所有工作者共用发布许可，退出时守卫只归还已经取得的槽。
    SemaphoreGuard slot(publicationSlots_);
    // 未正常完成前默认视为失败，覆盖提前返回路径。
    bool completed = false;
    // Stop admitting this flush's remaining outputs on a hard error, including exceptions.
    // 离开任务作用域时检查本次发布是否正常收尾。
    SCOPE_EXIT {
      // 错误或异常退出都提醒其他排队任务停止派发。
      if (!completed) publicationFailed.store(true, std::memory_order_relaxed);
    };
    // 申请发布许可前响应整轮停止或超时。
    CO_RETURN_ON_ERROR(running());
    {
      monitor::ScopedLatencyWriter latency(publicationLatency, "slot_wait");
      // 等待使用整轮剩余时间，取得槽位后才开始单块发布期限。
      if (!co_await slot.coTryWaitFor(deadline_.timePoint() - SteadyClock::now()))
        // 排队超时会触发退出守卫，阻止本批继续增加输出。
        co_return makeError(deadlineExceeded("compaction publication slot"));
    }
    // 等待期间其他输出也可能失败，取得许可后再查一次。
    if (publicationFailed.load(std::memory_order_relaxed)) {
      // 这是响应别的任务失败的正常跳过，无需再次标记失败。
      completed = true;
      co_return Void{};
    }
    // 真正分配写缓冲之前再检查停机和总超时。
    CO_RETURN_ON_ERROR(running());
    if (options_.TEST_publicationActive) options_.TEST_publicationActive(true);
    SCOPE_EXIT {
      if (options_.TEST_publicationActive) options_.TEST_publicationActive(false);
    };
    // 持有发布许可直到该组数据写、键切换和后续维护处理结束。
    auto outcome = co_await publishChunk(plan.writeGroups[index], reqs, entries, results[index]);
    // 以整组返回状态决定是否拦截后续任务，逐键冲突不等同于整组失败。
    completed = outcome.hasValue();
    // 将该任务状态交给窗口统一收集。
    co_return outcome;
  };
  // 任务只覆盖计划中要实际发布的前缀。
  std::vector<CoTryTask<void>> tasks;
  tasks.reserve(publishCount);
  // 按组下标创建任务，保证与独立结果槽一一对应。
  for (size_t i = 0; i < publishCount; ++i) tasks.push_back(publish(i));
  // Drain even on exceptions: tasks borrow this window and plan. Merge successful work before
  // returning an error, and leave the original window intact for source-ID based recovery.
  // 即使某个任务抛出异常也要等其他借用窗口的任务结束。
  auto outcomes = co_await folly::coro::collectAllTryWindowed(std::move(tasks), options_.scan.chainConcurrency);
  // 先保留已生效的写入与统计变化，再检查是否有失败。
  for (const auto &part : results) result += part;
  // 按任务顺序提取异步异常或业务错误。
  for (auto &outcome : outcomes) {
    // 任一硬错误都会在裁剪窗口前退出，重试时按源标识重新核对。
    CO_RETURN_ON_ERROR(outcome.value());
  }
  // Backfilled packs are not contiguous in the input; retain entries by their original request indices.
  // 所有发布任务都正常结束后才可移动原条目。
  std::vector<CompactionEntry> retained;
  // 发布组数小于计划组数时只有末组需要保留。
  if (publishCount < plan.writeGroups.size()) {
    // 从最终分组读取原请求下标，尾条目在输入中可能并不连续。
    const auto &tail = plan.writeGroups.back().chunks.front();
    retained.reserve(tail.entries.size());
    // 逐项移交尚未发布的值和原版本，供同轮继续装包。
    for (const auto &entry : tail.entries) retained.push_back(std::move(entries[entry.reqIndex]));
  }
  // 用尾组替换旧窗口，释放已处理条目持有的值。
  entries = std::move(retained);
  // 后续追加按尾组实际保留开销重新计费。
  window.bufferedBytes = retainedBytes;
  // 没有尾组就清零额度，否则扣掉本次已经消耗的输出数。
  window.chunkBudget = entries.empty() ? 0 : window.chunkBudget - publishCount;
  co_return Void{};
}

// 发布单个数据块，先登记恢复信息并写数据，再逐键切换引用和结算来源。
CoTryTask<void> CompactionPass::publishChunk(const WriteGroupPlan &group,
                                             std::span<const PutReq> reqs,
                                             std::span<const CompactionEntry> entries,
                                             CompactionResult &result) {
  // Buffer wait, Allocation, HDD write, CAS and closure share this one deadline.
  // 从取得发布槽之后计算局部期限，后续多个存储阶段不重置。
  const Deadline publicationDeadline = operationDeadline();
  // 注册缓冲所有权将依次移交给装包结果和写操作。
  std::optional<net::RDMABuf> buffer;
  {
    monitor::ScopedLatencyWriter latency(publicationLatency, "buffer_wait");
    // 等待分配器交出可直接用于 HDD 写入的注册内存。
    buffer = co_await allocator_.alloc(publicationDeadline.timePoint());
  }
  // 缓冲等待超时发生在登记分配记录之前。
  if (!buffer) co_return makeError(deadlineExceeded("compaction write buffer"));
  // 等待期间可能收到停止信号，不再启动新装包。
  CO_RETURN_ON_ERROR(running());
  // 为物理页脚、分配记录和回退提示取同一批次微秒时间。
  const uint64_t now = UtcTime::now().toMicroseconds();
  // 在独立计时作用域中构造实际输出。
  auto packed = [&] {
    monitor::ScopedLatencyWriter latency(publicationLatency, "pack");
    // 直接把值和页脚写入刚取得的缓冲，使用计划选定的块长和 UUID。
    return packer_.fillChunk(table_, reqs, group.chunks.front(), now, std::move(*buffer));
  }();
  // 填充失败时尚未创建持久化分配记录。
  CO_RETURN_ON_ERROR(packed);
  // 逐项核对装包过程中按实际值重新计算的校验码。
  for (const auto &entry : packed->entries) {
    // 按原请求下标取出读取前保存的整值校验码，不能按重排后的顺序比较。
    if (entry.crc32c != entries[entry.reqIndex].originalRecord.crc32) {
      // 任一值不一致就放弃整个输出，避免发布损坏副本。
      co_return makeError(StatusCode::kDataCorruption, "Compaction value CRC mismatch");
    }
  }
  // Persist the cleanup hint before HDD dispatch; failed or partial publication can leave orphan data.
  // 用输出位置、链表及写入版本生成未闭合的分配记录，供失败后追查。
  const auto pending = group.buildPendingRecord(now, config_.chunk_chain_table_id(), writeVersion_);
  // 在异步键层写完成前持有序列化字节。
  const auto pendingBytes = serde::serialize(pending);
  // 以本组独立 UUID 定位 Pending 记录，区别于物理块 UUID。
  KeyStore::WriteOp allocation{.chunkId = makePendingChunkId(table_, group.pendingGroupId),
                               .data = {reinterpret_cast<const uint8_t *>(pendingBytes.data()), pendingBytes.size()},
                               // 只允许创建，防止覆盖其他写入留下的恢复线索。
                               .failIfExists = true};
  {
    monitor::ScopedLatencyWriter latency(publicationLatency, "allocation");
    // 落下第一笔持久化记录前再次检查是否允许继续。
    CO_RETURN_ON_ERROR(running());
    // 等待键层登记成功后才允许发送 HDD 数据。
    CO_RETURN_ON_ERROR(co_await keys_.batchWrite(table_, {&allocation, 1}, user_, publicationDeadline));
    // 批请求成功仍要确认这一条分配记录确已写入。
    if (!allocation.result.isOK()) co_return makeError(std::move(allocation.result));
    // 缺少新版本就无法安全闭合该记录，停止后续写入。
    if (allocation.resultEtag.empty()) co_return makeError(StatusCode::kDataCorruption, "Allocation has no ETag");
  }
  // 把装包结果转成整个物理 Blob 的写操作。
  ChunkStore::WriteOp write{.chunkUuid = packed->chunkUuid,
                            // 移交注册内存，保持缓冲有效直到数据客户端返回。
                            .buf = std::move(packed->buf),
                            // 写入长度包含页脚及封装后的填充空间。
                            .dataLen = static_cast<uint32_t>(packed->chunkSize),
                            // 存储层使用同一封装长度作为物理块大小。
                            .chunkSize = static_cast<uint32_t>(packed->chunkSize),
                            .result = Status::OK};
  {
    monitor::ScopedLatencyWriter latency(publicationLatency, "hdd_write");
    // 此处中止会留下未闭合分配记录，供维护任务核查。
    CO_RETURN_ON_ERROR(running());
    // 数据客户端按当前写链集合选择目标链，等待该块写入返回。
    CO_RETURN_ON_ERROR(co_await chunks_.batchWrite(table_, {&write, 1}, user_, publicationDeadline));
    // 单块写失败时不切换任何键位置，原分配记录继续保留。
    if (!write.result.isOK()) co_return makeError(std::move(write.result));
  }
  // 数据操作已结束，尽早归还注册内存，后续条件写只需位置和记录。
  write.buf = {};
  // 物理写成功立即计数，此时还没有键确认指向该块。
  ++result.chunksWritten;
  if (options_.TEST_beforeKeyPublish) CO_RETURN_ON_ERROR(co_await options_.TEST_beforeKeyPublish());

  // 保存每个新键记录的序列化内容，供写操作借用。
  std::vector<std::string> serialized;
  // 本组每个条目独立执行一次版本条件写。
  std::vector<KeyStore::WriteOp> publications;
  // 提前留足空间，防止追加字符串时搬迁已借出的字节。
  serialized.reserve(packed->entries.size());
  publications.reserve(packed->entries.size());
  // 按物理装包顺序组织写操作，后续逐项结果沿用这个顺序。
  for (const auto &entry : packed->entries) {
    // 通过请求下标找回该键的原始版本快照。
    const auto &source = entries[entry.reqIndex];
    // Preserve business time, CRC and tags; the input remains immutable until all outputs finish.
    // 沿用原键的业务时间、标签和校验码，不能用本次装包时间替换业务时间。
    KeyRecord next = source.originalRecord;
    // 位置替换为新块中的单个字节范围。
    next.locations = {entry.buildLocation(packed->chunkUuid)};
    // 用目标表的数据链表标识描述新位置。
    next.chunkChainTableId = config_.chunk_chain_table_id().toUnderType();
    // 写入版本与分配记录一致，供读者按正确布局定位新块。
    next.chunkChainTableVersion = writeVersion_.toUnderType();
    // 每个键单独编码，后续任务不再修改这些字节。
    serialized.push_back(serde::serialize(next));
    // 取稳定的字符串引用供本项数据视图使用。
    const auto &bytes = serialized.back();
    // 写回原表原键的元数据地址，数据块地址仅在记录内部改变。
    publications.push_back({.chunkId = makeMetaChunkId(table_, source.key),
                            .data = {reinterpret_cast<const uint8_t *>(bytes.data()), bytes.size()},
                            // 必须仍是检查引用时的版本，不能用新版本重试旧数据。
                            .expectedTag = source.expectedTag});
  }
  {
    monitor::ScopedLatencyWriter latency(publicationLatency, "key_publish");
    // 若写完物理块后已停止，则不再尝试发布键，交由未闭合记录追踪。
    CO_RETURN_ON_ERROR(running());
    // Never retry old data with a fresh ETag. Each key's CAS succeeds or loses independently.
    // 批量发送独立条件写，成功项可见时其他键仍可能因并发更新冲突。
    CO_RETURN_ON_ERROR(co_await keys_.batchWrite(table_, publications, user_, publicationDeadline));
  }
  // A moved entry's old location is an entry of its source that no KeyRecord references now or later: this CAS is the
  // evidence a RemoveRef would carry. Retire them in each source's Candidate directly (retireSources); RemoveRef
  // hints are the fallback.
  // 只将明确迁移成功的旧区间按来源聚合，供直接更新候选位图。
  folly::F14FastMap<Uuid, SourceMoves> moves;
  // 存放需要通过 Pending 补交的旧引用信息。
  std::vector<PendingRecord> hints;
  // 参数是本组写操作下标，需要先映射回窗口请求才能恢复旧记录。
  const auto removeRefHint = [&](size_t keyWrite) -> std::optional<PendingRecord> {
    // 从装包结果找回正确键的来源和原始位置。
    const CompactionEntry &source = entries[packed->entries[keyWrite].reqIndex];
    // 用旧记录副本构造解除引用提示，保留原历史链信息。
    std::optional<PendingRecord> hint =
        captureRemoveRef(publications[keyWrite].chunkId, KeyRecord(source.originalRecord), config_);
    // 生成成功时沿用本次发布的时间，供维护端判龄。
    if (hint) hint->createTimestampUs = now;
    return hint;
  };
  // Compaction never retries with a fresh ETag, so a conflict leaves the output entry unreferenced now and later
  // (an unrecognized replay included, README §Write flow).
  // 按整个请求窗口下标初始化为未确定，本组只更新自己的条目。
  std::vector<Publication> publication(reqs.size(), Publication::kUncertain);
  // 逐项分类，部分键失败不撤销其他键已成功的切换。
  for (size_t i = 0; i < publications.size(); ++i) {
    // 这里的操作下标对应本组物理条目顺序。
    const auto &op = publications[i];
    // 转回原请求下标，供分配结果编码和来源查找使用。
    const auto reqIndex = packed->entries[i].reqIndex;
    // 条件写成功才可解除旧引用，键层也会把当前版本等于目标版本的重放视为成功。
    if (op.result.isOK()) {
      // 标明新条目已发布，后续据此累计分配结果。
      publication[reqIndex] = Publication::kPublished;
      // 仅对确定成功的键计迁移数。
      ++result.keysMoved;
      // 取成功键的旧快照以计算迁移量并找到来源。
      const auto &source = entries[reqIndex];
      // 只计算值字节，排除键名、页脚及元数据。
      result.bytesMoved += source.data.size();
      // Multipart values are never relocated: a moved value has one location, in its source.
      // 正常单段键可通过精确区间直接更新源候选。
      if (const std::vector<Location> &locations = source.originalRecord.locations; locations.size() == 1) {
        // 同一旧块的多个已迁移值合并为一次位图更新。
        SourceMoves &sourceMoves = moves[source.sourceChunkUuid];
        // 保存旧偏移与长度，稍后按候选目录核对位号。
        sourceMoves.oldLocations.push_back({.offset = locations.front().offset, .size = locations.front().size});
        // 同步留下组内下标，退役失败时可重建对应提示。
        sourceMoves.keyWrites.push_back(i);
      // 若旧位置形态不符合单段前提，则尝试直接构造提示。
      } else if (std::optional<PendingRecord> hint = removeRefHint(i)) {
        // 将能构造的提示留到本组统一写入。
        hints.push_back(std::move(*hint));
      }
    // 条件冲突表示不能继续用旧版本切换键，也不要退役该键的旧位置。
    } else if (KeyStore::isWriteConflict(op.result)) {
      // 本次不换新版本重试，按未发布条目交给分配结算。
      publication[reqIndex] = Publication::kUnpublished;
      // 条件竞争与结果不确定的写错误分开统计。
      ++result.conflicts;
    } else {
      // 其他错误保留 kUncertain，buildOutcome 会放弃整组闭合，已成功的键仍可结算旧位置。
      ++result.errors;
      // 记录该键失败但继续处理其他已经返回的写结果。
      recordMaintenanceIssue(table_, metricWork(), op.result);
      XLOGF_EVERY_MS(WARN, kLogIntervalMs, "Compaction publication failed: table={} error={}", table_, op.result);
    }
  }
  // 保存直接更新未落实的来源，后续按源展开为逐键提示。
  std::vector<Uuid> unretiredSources;
  {
    monitor::ScopedLatencyWriter latency(publicationLatency, "source_retire");
    // 尝试批量合并旧区间，避免每次迁移都额外创建 Pending 提示。
    unretiredSources = co_await retireSources(moves, result, publicationDeadline);
  }
  // 仅为未能直接确认退役的源块补交解除引用线索。
  for (const Uuid &source : unretiredSources) {
    // 按需回退的键数计量，即使提示最终未能写入也会计入。
    result.movedFallback += moves[source].keyWrites.size();
    // 用先前保存的写下标逐个恢复这些键的旧位置。
    for (const size_t keyWrite : moves[source].keyWrites) {
      // 仅收集可构造的有效提示，缺失时不撤销已经发布的键。
      if (std::optional<PendingRecord> hint = removeRefHint(keyWrite)) hints.push_back(std::move(*hint));
    }
  }
  {
    monitor::ScopedLatencyWriter latency(publicationLatency, "remove_ref");
    // 回退仍共用发布期限，若已超时则直接丢弃提示，不回滚键迁移。
    co_await writeRemoveRefHints(keys_, table_, std::move(hints), user_, publicationDeadline);
  }
  // Close the output's Allocation like a writer does; maintenance registers it if it is small or partly published.
  // Maintenance has no writer config: lengths go up to their cap.
  // 本组所有键都有确定结论时才编码结果，超出上限则省略逐项长度。
  if (auto outcome = group.buildOutcome(publication, kMaxAllocationEntryLengths)) {
    monitor::ScopedLatencyWriter latency(publicationLatency, "allocation_close");
    // 保留原分配身份和布局，只补上发布结果。
    auto closed = pending;
    // 结果包括发布数量、字节及未发布条目的位图。
    closed.outcome = std::move(outcome);
    // 序列化闭合后的完整记录，写请求借用其字节。
    const auto closedBytes = serde::serialize(closed);
    // 用最初的 Pending 地址更新同一条记录。
    KeyStore::WriteOp close{.chunkId = std::move(allocation.chunkId),
                            .data = {reinterpret_cast<const uint8_t *>(closedBytes.data()), closedBytes.size()},
                            // 只允许替换创建时返回的版本，避免覆盖维护端的并发处置。
                            .expectedTag = std::move(allocation.resultEtag)};
    // 沿用本块发布剩余时间尝试闭合分配记录。
    auto written = co_await keys_.batchWrite(table_, {&close, 1}, user_, publicationDeadline);
    // 批调用或单项失败都无法确认已闭合，后续维护仍需核查。
    if (!written || !close.result.isOK()) {
      // 将闭合失败记为局部错误，先前发布的键依然有效。
      ++result.errors;
      // 根据失败层级选取对应状态上报。
      recordMaintenanceIssue(table_, metricWork(), written ? close.result : written.error());
    }
  }
  // 记录该输出流程已走完，不能据此推断每个键都迁移成功。
  recordMaintenanceProgress(table_, metricWork());
  // 逐键错误和闭合失败留在结果计数中，不再作为整组硬错误返回。
  co_return Void{};
}

// 将已成功迁移的旧位置批量记入源候选，未确认的来源交回提示路径。
CoTask<std::vector<Uuid>> CompactionPass::retireSources(folly::F14FastMap<Uuid, SourceMoves> &moves,
                                                        CompactionResult &result,
                                                        Deadline deadline) {
  // 每个来源生成一项退役请求，结果按同一顺序返回。
  std::vector<ChunkRetirement> retirements;
  retirements.reserve(moves.size());
  // 遍历本输出中至少有一个键成功切换的源块。
  for (auto &[source, sourceMoves] : moves) {
    // 只移走字节范围，保留映射中的写下标供失败回退。
    retirements.push_back({.chunk = source, .ranges = std::move(sourceMoves.oldLocations)});
  }
  // 返回列表只保存需要补交提示的源 UUID。
  std::vector<Uuid> unretired;
  // 没有可直接退役的来源时省去键层读写。
  if (retirements.empty()) co_return unretired;
  // 同时捕获协程异常和业务失败，键已发布后仍需有机会生成回退提示。
  folly::Try<Result<std::vector<RetirementOutcome>>> retired = co_await folly::coro::co_awaitTry(
      // 仅候选条件写冲突才退避重读，含首次最多尝试十轮，始终沿用本块发布期限。
      retireInCandidates(keys_,
                         table_,
                         config_,
                         retirements,
                         user_,
                         deadline,
                         stop_,
                         // 开启快速回收时才收集位图刚填满的候选提示。
                         options_.collectReclaimHints ? &result.reclaimHints : nullptr));
  // 按原请求下标逐源判断是已退役、候选缺失还是更新失败。
  for (size_t i = 0; i < retirements.size(); ++i) {
    // 保留本源旧区间，成功后按每个迁移值扣减统计。
    const ChunkRetirement &retirement = retirements[i];
    // A failed or cancelled batch falls back as a whole: the KeyRecords are published already.
    // 协程异常按中断回退，批级错误应用于全部来源，否则读取各自结果。
    const RetirementOutcome outcome = !retired.hasValue() ? RetirementOutcome(makeError(StatusCode::kInterrupted))
                                      : !*retired         ? RetirementOutcome(makeError(retired->error()))
                                                          : std::move((**retired)[i]);
    // 有确定计数即算直接处理成功，零表示这些区间先前已置位。
    if (outcome && outcome->has_value()) {
      // 只把本次新增的位计入直接退役量。
      result.movedRetired += **outcome;
      // 位图无需改变时不增加候选更新次数。
      if (**outcome) ++result.candidatesUpdated;
      // As consuming a RemoveRef counts: each moved value is a key and its bytes gone from the source.
      // 表统计按本次迁移的旧值结算，和新置位数量分开计算。
      for (const RetiredRange &oldLocation : retirement.ranges) {
        // 每个成功切走的单段值从旧块贡献中减去一个键。
        --result.statsDelta.liveKeys;
        // 按原区间长度扣减逻辑字节，与新分配记录后续入账相配合。
        result.statsDelta.logicalBytes -= static_cast<int64_t>(oldLocation.size);
      }
      // 已直接结算的来源不再写解除引用提示。
      continue;
    }
    // 非中断错误额外记录维护问题，候选缺失和中断也会走回退。
    if (!outcome && outcome.error().code() != StatusCode::kInterrupted) {
      // 标明哪次维护操作未能更新来源，已成功的键不会因此回滚。
      recordMaintenanceIssue(table_, metricWork(), outcome.error());
      XLOGF_EVERY_MS(WARN,
                     kLogIntervalMs,
                     "Compaction source retirement failed, writing RemoveRefs: table={} chunk={} error={}",
                     table_,
                     retirement.chunk,
                     outcome.error());
    }
    // 保存无法直接确认退役的来源供调用者重建提示。
    unretired.push_back(retirement.chunk);
  }
  // 交回源标识，原映射仍保存各自的发布操作下标。
  co_return unretired;
}

// 按单链游标降序列举来源，分批并发读取后按页内顺序送入共享窗口。
CoTryTask<void> CompactionPass::scan(flat::ChainId chain,
                                     ChainScanCursor &cursor,
                                     CompactionBatch &window,
                                     CompactionResult &result) {
  // 根据扫描模式选择表的物理 Blob 范围或 SSD 候选范围。
  const auto [begin, tableEnd] =
      options_.scansHdd() ? blobIdRangeForTable(table_) : candidateChunkRangeForTable(table_);
  // 先验证外部游标仍落在所选范围，防止错误续扫。
  CO_RETURN_ON_ERROR(cursor.validateRange(begin, tableEnd));
  // 从最近成功处理的页尾恢复，空值表示尚未读取首页。
  auto end = cursor.end;
  // 标记页内竞争名额失败，避免把半页记录为已完成。
  bool limited = false;
  // 一直读取到链尾、页数用尽、来源限额触发或完整扫描的其他任务失败。
  for (uint32_t pages = 0; !limited && !failed_.load(std::memory_order_relaxed) &&
                           // 每链页数为零表示本轮不按页数切片。
                           (!options_.scan.pagesPerChain || pages < options_.scan.pagesPerChain);
       ++pages) {
    // 每次发起列表请求前检查停止和扫描超时。
    CO_RETURN_ON_ERROR(running());
    // 当前名额已用完就停在原游标，不再列出下一页。
    if (options_.maxSourceChunks && selected_.load(std::memory_order_relaxed) >= options_.maxSourceChunks) break;
    // 将两种存储的列表结果统一为相同的页结构。
    storage::ListChunksResult page;
    // 物理扫描在指定历史数据链上列举本表的 Blob。
    if (options_.scansHdd()) {
      // ChunkStore 负责恢复默认上界并检查返回页的范围和降序。
      auto listed = co_await chunks_.listTableBlobs(table_, chain, end, options_.scan.pageSize, user_, deadline_);
      // 列举失败使整条链暂停，调用者会设置退避。
      CO_RETURN_ON_ERROR(listed);
      // 接管页内元数据，供这一页的读取任务借用。
      page = std::move(*listed);
    } else {
      // 候选扫描只访问当前键链上的本表候选前缀。
      KeyStore::ListOp op{.chainId = chain,
                          .chunkIdBegin = begin,
                          // 首次使用前缀末端，续扫排除上次处理的最小标识。
                          .chunkIdEnd = end.value_or(tableEnd),
                          .maxResults = options_.scan.pageSize};
      // 等待键层单链列举完成，沿用总扫描期限。
      CO_RETURN_ON_ERROR(co_await keys_.listChunks({&op, 1}, user_, deadline_));
      // 检查逐链状态，包括返回页无序或越界等错误。
      if (!op.status.isOK()) co_return makeError(std::move(op.status));
      // 移交候选元数据，完整内联内容可省一次单独读取。
      page.chunkMetaVec = std::move(op.results);
      // 保留是否还有后续页，用于最终提交游标。
      page.moreChunksInRange = op.moreChunksInRange;
    }
    // 在当前页内按批推进，竞争名额失败后停止创建下一批。
    for (size_t offset = 0; offset < page.chunkMetaVec.size() && !limited; offset += sourceReadBatchSize_) {
      // 只借用当前批次范围，最后一批可短于并发目标。
      const auto batch = std::span(page.chunkMetaVec)
                             .subspan(offset, std::min(sourceReadBatchSize_, page.chunkMetaVec.size() - offset));
      // 各来源独占一份计数和统计增量，避免并发修改链结果。
      std::vector<CompactionResult> readResults(batch.size());
      // 读取任务只处理给定批内下标，不直接修改装包窗口。
      const auto readSource = [&](size_t index) -> CoTryTask<CompactionBatch> {
        // 已列入上轮尾批的候选另有独立任务，普通扫描不再加载。
        if (tailSources_.contains(batch[index].chunkId)) co_return CompactionBatch{};
        // 在全局源许可约束下核对引用，并按需读取值。
        co_return co_await load(batch[index], chain, readResults[index]);
      };
      // 本批协程共享尚未释放的页和批次视图。
      std::vector<CoTryTask<CompactionBatch>> tasks;
      tasks.reserve(batch.size());
      // 每个列表项安排一个任务，结果顺序保持与下标对应。
      for (size_t i = 0; i < batch.size(); ++i) tasks.push_back(readSource(i));
      // Drain before touching the packing window or releasing this page, including on exceptions.
      // 收齐本批所有任务及异常后才允许移动值或释放列表页。
      auto sources = co_await folly::coro::collectAllTryWindowed(std::move(tasks), batch.size());
      // 先并入读取阶段已经发生的候选变更，即使后续名额不足也不丢失。
      for (const auto &part : readResults) result += part;
      // 按列表次序消费结果，只有非空来源才竞争迁移名额。
      for (size_t i = 0; i < batch.size(); ++i) {
        // 取回原列表标识，供尾批去重和失败定位。
        const auto &meta = batch[i];
        // 扫描量包含列出的尾批重复项和后续被过滤的来源。
        ++result.scanned;
        XLOGF_EVERY_MS(
            INFO,
            kLogIntervalMs,
            "Compaction progress: table={} selected={} worker_scanned={} worker_keys_moved={} worker_bytes_moved={} "
            "worker_candidates_updated={}",
            table_,
            selected_.load(std::memory_order_relaxed),
            result.scanned,
            result.keysMoved,
            result.bytesMoved,
            result.candidatesUpdated);
        // 已由尾批任务负责的标识不重复计入跳过量。
        if (tailSources_.contains(meta.chunkId)) continue;
        // 取出协程结果，任务抛出的异常会在此重新传递。
        auto &source = sources[i].value();
        // 正常返回的业务错误先判断是否影响整次扫描。
        if (!source) {
          // 若已停止或超时则退出整条链，否则仅略过损坏或不可读的来源。
          CO_RETURN_ON_ERROR(running());
          // 记录本项失败，即使整页仍可能推进。
          ++result.errors;
          // 将源错误绑定到当前表和维护类型。
          recordMaintenanceIssue(table_, metricWork(), source.error());
          XLOGF_EVERY_MS(WARN,
                         kLogIntervalMs,
                         "Compaction source failed: table={} id={} error={}",
                         table_,
                         meta.chunkId,
                         source.error());
          // 本页仍可推进，失败来源不会单独进入尾批，需等以后重新扫到。
          continue;
        }
        // 已盘点、无需迁移或已回收的来源可能只返回空批。
        if (source->entries.empty()) {
          // 正常跳过单独计数，不消耗迁移名额。
          ++result.skipped;
          continue;
        }
        // 读取期间其他链也可能抢占剩余名额，入窗前必须原子预留。
        if (!tryReserveSourceChunk()) {
          // 标记本页未全部接纳，外层不能提交它的页尾。
          limited = true;
          break;
        }
        // 仅对成功预留并准备送入窗口的来源计数。
        ++result.selected;
        // 整批移入共享窗口，触发发布失败时向工作者传播错误。
        CO_RETURN_ON_ERROR(co_await appendToPackingWindow(std::move(*source), window, result));
      }
    }
    // 半页停止时保留上一页边界，下一次可能再次读取本页。
    if (limited) break;
    // Checkpoint only after the page is processed; an interrupted page may be read again.
    // 完成整页消费后报告进度，局部源错误已另行计数。
    recordMaintenanceProgress(table_, metricWork());
    // 服务端报告链尾时无须生成新的上界。
    if (!page.moreChunksInRange) {
      // 完成位置写回调用者游标，后续选链会排除此链。
      cursor.done = true;
      break;
    }
    // 非末页已验证非空，最小标识成为下一页排他上界。
    end = page.chunkMetaVec.back().chunkId;
    // 同步到外部进度，允许分片结束后从此处续扫。
    cursor.end = end;
  }
  // 达到页数或来源限额也是正常返回，链是否结束另看游标。
  co_return Void{};
}

// 以一份历史路由快照运行扫描，归并并发结果并交回未装完的来源。
CoTryTask<CompactionResult> CompactionPass::run(std::span<ChainScanCursor> cursors) {
  monitor::ScopedLatencyWriter totalLatency(passLatency, "total");
  // 读取管理客户端当前缓存的路由，作为本轮历史映射依据。
  const auto routing = chunks_.mgmtdClient().getRoutingInfo();
  // 缺少路由或原始内容时无法定位任何旧块。
  if (!routing || !routing->raw()) co_return makeError(StorageClientCode::kRoutingError);
  // 在所有链表中找到目标表布局指定的数据链表。
  const auto it = routing->raw()->chainTables.find(config_.chunk_chain_table_id());
  // 未保留该链表时不能把它当作空表处理。
  if (it == routing->raw()->chainTables.end()) co_return makeError(StorageClientCode::kRoutingError);
  // 遍历路由快照中仍保留的每一个版本。
  for (const auto &[tableVersion, route] : it->second) {
    // 保留各版本原有链顺序，重放哈希映射时下标不能改变。
    chainsByTableVersion_.emplace(tableVersion.toUnderType(), route.chains);
  }
  // 默认按键层链顺序解释候选扫描游标。
  std::vector<flat::ChainId> chains = keys_.chains();
  // 物理扫描需要覆盖旧版本独有的数据链。
  if (options_.scansHdd()) {
    // 从同一快照取所有历史链的排序去重并集。
    auto retained = ChunkStore::allVersionChains(routing->raw().get(), config_.chunk_chain_table_id());
    // 历史集合不可用时中止本轮。
    CO_RETURN_ON_ERROR(retained);
    // 用数据链并集替换默认键链列表。
    chains = std::move(*retained);
  }
  // 没有可扫的链时返回路由错误，避免报告已完成。
  if (chains.empty()) co_return makeError(StorageClientCode::kRoutingError, "No compaction chains");
  // 是否借用外部游标同时决定错误如何返回以及是否允许跨片续扫。
  const bool sliced = !cursors.empty();
  // HDD cursors follow ChunkStore::allVersionChains; a chain table version added since then changes the count.
  // 再按实际快照核对游标数量，防止入口校验之后链集合变化。
  if (sliced && cursors.size() != chains.size())
    co_return makeError(StatusCode::kInvalidArg, "Scan cursors do not match the compaction chains");
  // 全量调用为每条链创建初始游标，分片则沿用外部进度。
  std::vector<ChainScanCursor> local(sliced ? 0 : chains.size());
  // 临时数组在整个异步调用期间保持有效。
  if (!sliced) cursors = local;
  // 排除已完成和仍在退避的链，分片只取并发预算允许的部分。
  const auto active = selectScanChains(cursors, options_.scan, std::identity{});
  // Keep bounded work ready on each chain; the shared semaphore, not the initial chain count,
  // limits IO. This lets slower chains use slots released by chains that finish or skip sources.
  // 单链每批最多八个来源，总在途量再由共享读许可约束。
  sourceReadBatchSize_ = std::min(kMaxSourceReadBatch, size_t(options_.scan.chainConcurrency));
  // 将去重后的旧尾批固定为可按工作编号访问的数组。
  const std::vector<ChunkId> carried(tailSources_.begin(), tailSources_.end());
  // 每项独占一个字节记录是否已处理，避免并发写入同一个位图字。
  std::vector<uint8_t> handled(carried.size(), false);
  // 旧尾批只能包含本表候选地址，不能直接接收物理块地址。
  const auto [begin, end] = candidateChunkRangeForTable(table_);
  // 在任何工作者启动之前统一检查上一步交回的来源。
  for (const auto &id : carried) {
    // 排除前缀边界本身及其他表的标识，防止跨表重读。
    if (id <= begin || id >= end) co_return makeError(StatusCode::kInvalidArg, "Invalid compaction tail source");
  }
  // Workers claim previous tail sources first, then chains, feeding the same packing window.
  // Tail reloads share these workers and this call's deadline; no value buffers survive across calls.
  // 原子序号先分配尾批再分配链，最后一个尾批被领取后，其他工作者无需等它读完。
  std::atomic<size_t> nextWork{0};
  // 为每个工作者保留一个独占发布窗口，数量不超过可用工作和并发上限。
  std::vector<CompactionBatch> windows(
      std::min<size_t>(active.size() + carried.size(), options_.scan.chainConcurrency));
  // 工作者各自累计结果，退出后由主协程一次合并。
  std::vector<CompactionResult> results(windows.size());
  // 一个工作者可连续领取多个尾批来源或链，复用自己的窗口与计数。
  const auto worker = [&](size_t index) -> CoTryTask<void> {
    // 发布出错时该槽保留未裁剪的窗口，供最终恢复。
    auto &window = windows[index];
    // 只有当前工作者向该结果槽累积，避免全局计数锁。
    auto &result = results[index];
    // 完整扫描中其他工作者的硬错误会阻止继续领取任务。
    while (!failed_.load(std::memory_order_relaxed)) {
      // 已无来源名额时保留尚未领取的尾批和链进度。
      if (options_.maxSourceChunks && selected_.load(std::memory_order_relaxed) >= options_.maxSourceChunks) break;
      // 领取唯一编号，确保同一游标或尾批标识不会被两人同时推进。
      const auto slot = nextWork.fetch_add(1, std::memory_order_relaxed);
      // 所有工作都已分配后退出，不等待额外输入。
      if (slot >= carried.size() + active.size()) break;
      // 优先领取旧尾批任务，使它们能和本轮新来源一起装包。
      if (slot < carried.size()) {
        // 不带旧的内联数据、版本或值缓冲，强制从键层重新读取。
        storage::ChunkMeta meta;
        // 仅带回候选标识，实际数据链由其历史版本确定。
        meta.chunkId = carried[slot];
        // 尾批与普通扫描共享源许可和读取期限，空链号由解析流程替换。
        auto source = co_await load(meta, {}, result);
        // 完成重读尝试后先标为已处理，名额不足时再撤回标记。
        handled[slot] = true;
        // 读取失败计为局部错误，仍可由以后完整扫描重新发现。
        if (!source) {
          // 将尾批失败纳入此次维护的错误总数。
          ++result.errors;
          // 按表和工作种类上报无法重读的原因。
          recordMaintenanceIssue(table_, metricWork(), source.error());
          XLOGF_EVERY_MS(WARN,
                         kLogIntervalMs,
                         "Compaction tail source failed: table={} id={} error={}",
                         table_,
                         meta.chunkId,
                         source.error());
          // 整轮超时或停止不能继续当作单个候选失效处理。
          CO_RETURN_ON_ERROR(running());
          // 不在本片反复读取同一失败候选，等待后续扫描。
          continue;  // The durable Candidate is rediscovered on a later sweep.
        }
        // 重新核对后可能已无存活值，无需保留尾批名额。
        if (source->entries.empty()) continue;
        // 旧尾批同样计入本轮来源上限，必须与新扫描竞争。
        if (!tryReserveSourceChunk()) {
          // 未取得名额的标识要再次交给下一步。
          handled[slot] = false;
          break;
        }
        // 重读后获准入窗只增加选中数，尚未迁移任何键，也不增加列举数。
        ++result.selected;
        // 重读成功后送入与新扫描相同的窗口，允许跨片来源合并。
        CO_RETURN_ON_ERROR(co_await appendToPackingWindow(std::move(*source), window, result));
        // 结束尾批分支，下一轮再领取新的工作编号。
        continue;
      }
      // 扣除尾批编号后得到活动列表中的位置，再取真实链下标。
      const auto chain = active[slot - carried.size()];
      // 链和游标使用相同下标，工作者借用自己的窗口完成页处理。
      auto scanned = co_await scan(chains[chain], cursors[chain], window, result);
      // 列表或窗口发布失败时保留已提交的页边界。
      if (!scanned) {
        // 退避十秒只随外部游标延续，无游标调用结束时临时进度即丢弃。
        cursors[chain].retryLater();
        // 当前工作者退出，其他工作者是否停下取决于调用模式。
        co_return makeError(std::move(scanned.error()));
      }
    }
    co_return Void{};
  };
  // 在工作者返回后决定是否通知同轮其他任务停止取新工作。
  const auto runWorker = [&](size_t index) -> CoTryTask<void> {
    // 等当前工作者的尾批重读或链扫描结束。
    auto result = co_await worker(index);
    // 只有完整扫描需要通过共享失败位阻止其他工作者继续领任务。
    if (!result && !sliced) failed_.store(true, std::memory_order_relaxed);
    co_return result;
  };
  // 并发数量已由工作者窗口数组长度限定。
  std::vector<CoTryTask<void>> tasks;
  // 为每对独占窗口和结果槽启动一个工作协程。
  for (size_t i = 0; i < windows.size(); ++i) tasks.push_back(runWorker(i));
  const auto workersStarted = SteadyClock::now();
  // 等待所有工作者返回，之后共享窗口和局部槽都可独占访问。
  auto parts = co_await folly::coro::collectAllRange(std::move(tasks));
  // 在检查硬错误前取出已生效的增量并清空原字段，避免后续重复汇总。
  for (auto &part : results) statsDelta_ += std::exchange(part.statsDelta, {});
  const auto workersElapsed = SteadyClock::now() - workersStarted;
  passLatency.addSample(workersElapsed, monitor::instanceTagSet("workers"));
  // 总结果与单独交给统计日志的增量分开保存。
  CompactionResult total;
  // 仅工作者级失败阻止本次合并尾批继续发布。
  bool incomplete = false;
  // 逐项查看工作者状态，成功工作者的统计已单独保存。
  for (const auto &part : parts) {
    // 成功任务无需设置全局不完整标志。
    if (part) continue;
    // 完整扫描直接返回硬错误，客户端仍可读取独立统计增量。
    if (!sliced) co_return makeError(part.error());
    // 分片保留其他链的成果和剩余来源，暂缓尾批刷新。
    incomplete = true;
    // 将工作者失败折入本片错误数。
    ++total.errors;
    // 向维护服务记录未完成分片的具体原因。
    recordMaintenanceIssue(table_, metricWork(), part.error());
    XLOGF(WARN, "Compaction slice failed: table={} error={}", table_, part.error());
  }
  // 汇总每个工作者已完成的部分，包括后来失败的工作者。
  for (const auto &part : results) total += part;
  // Readers and publishers are drained. Only a completed sweep finalizes the last pack; page/slice
  // boundaries carry source IDs forward so the next call can re-read and combine them with new input.
  const auto tailStarted = SteadyClock::now();
  // 工作者均已结束，可直接取走共享窗口，不再需要持锁。
  CompactionBatch tail = std::move(packingWindow_);
  // 合入各工作者尚未归还的窗口，包括部分发布后失败的批次。
  for (auto &window : windows) tail.append(std::move(window));
  // 无外部游标时即使因源块限额提前停止也按最终刷新处理，有游标则要等全部链到末页。
  const bool sweepComplete = !sliced || scanComplete(cursors);
  // 工作者出现硬错误时保留来源标识供下次重读，避免继续使用旧快照。
  if (!incomplete) {
    // 未扫完时允许保留可继续填充的尾组，扫完后按净节省条件处理最后一组。
    auto flushed = co_await flush(tail, sweepComplete, total);
    // Sources retired by the tail's publications, also when another of them failed.
    // 即使某个输出失败也先提取同批已成功退役的统计变化。
    statsDelta_ += std::exchange(total.statsDelta, {});
    // 尾批失败后的处理同样区分全量和分片。
    if (!flushed) {
      // 全量调用直接向上层报告尾批错误。
      if (!sliced) co_return makeError(std::move(flushed.error()));
      // 分片将错误保留在结果中，仍能返回尾批标识。
      ++total.errors;
      // 记录尾批发布失败，便于后续维护区分正常留尾。
      recordMaintenanceIssue(table_, metricWork(), flushed.error());
      XLOGF(WARN, "Compaction tail flush failed: table={} error={}", table_, flushed.error());
    }
  }
  // Even a partially published window can be retried by source ID. Its old
  // ETags may have been moved; never reuse those snapshots after an error.
  // 合并未领取和未发布的来源，按候选标识去重。
  folly::F14FastSet<ChunkId> retained;
  // 检查所有上一步传入的标识，不能只看工作者已领取的部分。
  for (size_t i = 0; i < carried.size(); ++i) {
    // 未处理或未能取得名额的来源留给后续调用。
    if (!handled[i]) retained.insert(carried[i]);
  }
  // 逐条提取剩余窗口的来源，部分成功的窗口也可能仍含旧快照。
  for (const auto &entry : tail.entries) {
    // 只交回候选标识，不保留过期的键版本和数据副本。
    retained.insert(makeCandidateChunkId(table_, entry.sourceChunkUuid));
  }
  // 输出下一步可借用的来源数组，顺序由去重集合决定。
  total.tailSources.assign(retained.begin(), retained.end());
  const auto tailElapsed = SteadyClock::now() - tailStarted;
  passLatency.addSample(tailElapsed, monitor::instanceTagSet("merged_tail"));
  XLOGF(INFO,
        "Compaction timing: table={} workers_ms={} merged_tail_ms={} total_ms={} source_read_batch={}",
        table_,
        std::chrono::duration_cast<std::chrono::milliseconds>(workersElapsed).count(),
        std::chrono::duration_cast<std::chrono::milliseconds>(tailElapsed).count(),
        std::chrono::duration_cast<std::chrono::milliseconds>(totalLatency.getElapsedTime()).count(),
        sourceReadBatchSize_);
  // 即使工作已收齐，外部停止请求也会使主调用返回中断。
  if (stop_.load(std::memory_order_relaxed)) co_return makeError(StatusCode::kInterrupted);
  // 完整扫描最后再次检查超时，分片允许交回已取得的进度。
  if (!sliced) CO_RETURN_ON_ERROR(running());
  // 返回局部错误计数、回收提示和尾批来源，统计增量另行汇出。
  co_return total;
}

}  // namespace

// 校验整理选项与实际布局、扫描方式及调用者游标能否配合使用。
Result<Void> CompactionOptions::validate(const TableConfig &config, size_t cursorCount, size_t chainCount) const {
  // 确认页大小、并发数和扫描超时有效。
  RETURN_ON_ERROR(scan.validate());
  // 限页扫描必须提供游标，传入游标时每条链都要有对应项。
  RETURN_ON_ERROR(scan.validateCursors(cursorCount, chainCount));
  // 即使当前不执行删除也统一检查读者宽限期下限。
  RETURN_ON_ERROR(validateReclaimGrace(reclaimGrace));
  // 纯盘点不领取迁移名额，拒绝设置不会生效的来源上限。
  if (inventoryOnly() && maxSourceChunks) {
    return makeError(StatusCode::kInvalidArg, "Inventory takes no relocation source limit");
  }
  // 按页脚判龄只适用于候选模式，等待时长允许为零但不能为负。
  if (retireUnreferencedAfter && (scansHdd() || *retireUnreferencedAfter < 0_s)) {
    return makeError(StatusCode::kInvalidArg,
                     "Retiring old sources' entries requires a Candidate scan and an age >= 0");
  }
  // 利用率必须为正且不超过一，否定整个区间判断也会拒绝非数值。
  if (!(sourceUtilizationThreshold > 0 && sourceUtilizationThreshold <= 1)) {
    return makeError(StatusCode::kInvalidArg, "Compaction source utilization threshold must be in (0, 1]");
  }
  // 物理扫描允许零年龄纳入新块，但不接受负年龄。
  if (minChunkAge < 0_s) {
    return makeError(StatusCode::kInvalidArg, "Compaction minimum chunk age must not be negative");
  }
  // 窗口至少容纳一个配置块，实际来源加元数据还会在加载时复核。
  if (windowBytes < config.chunk_size()) {
    return makeError(StatusCode::kInvalidArg, "Compaction window must hold at least one chunk");
  }
  // 尾批仅保存候选标识，不能作为物理链扫描输入。
  if (scansHdd() && !tailSources.empty()) {
    return makeError(StatusCode::kInvalidArg, "HDD inventory does not support tail sources");
  }
  // 选项组合有效，实际路由仍需在启动扫描时核对。
  return Void{};
}

}  // namespace hf3fs::blob_kv::maintenance

namespace hf3fs::blob_kv {

// 为维护服务和命令行运行一次整理或盘点，单独交回已经生效的表统计变化。
CoTryTask<maintenance::CompactionResult> Client::compactTable(Uuid table,
                                                              const TableConfig &config,
                                                              const maintenance::CompactionOptions &options,
                                                              const std::atomic<bool> &stopRequested,
                                                              std::span<ChainScanCursor> cursors,
                                                              TableStatsDelta &statsDelta) {
  // 在构造各类记录地址之前核验表标识。
  CO_RETURN_ON_ERROR(validateTableId(table));
  // 核对键链版本、两层链表和映射方式及块长，数据链版本允许与运行时不同。
  CO_RETURN_ON_ERROR(validateTableConfig(config));
  // 候选游标默认与键层链数组一一对应。
  size_t chainCount = keyStore_->chains().size();
  // 只有物理扫描且传入外部游标时才需提前计算数据链数。
  if (options.scansHdd() && !cursors.empty()) {
    // 按目标链表所有保留版本的链并集确定游标维度。
    auto chains = chunkStore_->allVersionChains(config.chunk_chain_table_id());
    // 无法得到历史链时提前返回，不开始修改候选。
    CO_RETURN_ON_ERROR(chains);
    // 用去重后的数据链数校验外部进度。
    chainCount = chains->size();
  }
  // 进入异步扫描前拒绝非法预算、游标数量和模式组合。
  CO_RETURN_ON_ERROR(options.validate(config, cursors.size(), chainCount));
  // 使用同一身份执行本次所有键层和数据层操作。
  const auto user = makeUserInfo();
  // 将两层存储、内存池和调用参数借给本轮对象，存活到统计提取完成。
  maintenance::CompactionPass pass(*keyStore_,
                                   *chunkStore_,
                                   *allocator_,
                                   table,
                                   config,
                                   config_,
                                   options,
                                   // 新输出采用客户端运行时写入版本，源记录使用各自保存的历史版本。
                                   tableConfig_.chunk_chain_table_version(),
                                   user,
                                   // 由外部停止位控制新操作派发，已完成的写入不会自动撤销。
                                   stopRequested);
  // 等待全部工作和尾批处理结束，暂不因错误提前返回。
  auto result = co_await pass.run(cursors);
  // 按是否只盘点选择维护指标类别。
  const std::string_view work = options.inventoryOnly() ? "inventory" : "compaction";
  // 成功结果仍可能包含局部失败，按结果字段分别记账。
  if (result)
    // 报告本轮扫描、迁移和回收等工作量。
    recordMaintenanceResult(table, work, *result);
  else
    // 主调用失败时记录错误，随后仍然汇出已经发生的统计变化。
    recordMaintenanceIssue(table, work, result.error());
  // TableMaintainer::runPass 在检查本步结果前先收下增量，保留失败前已完成的退役和删除。
  statsDelta += pass.statsDelta();
  // 将整理结果或错误原样交回调用者，分片游标已就地更新。
  co_return result;
}

}  // namespace hf3fs::blob_kv
