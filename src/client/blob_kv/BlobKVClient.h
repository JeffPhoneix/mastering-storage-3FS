#pragma once

#include <atomic>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "client/blob_kv/BlobKVConfig.h"
#include "client/blob_kv/BlobKVTypes.h"
#include "client/blob_kv/BlobReader.h"
#include "client/blob_kv/BlobWriter.h"
#include "client/blob_kv/BufferRounds.h"
#include "client/blob_kv/CandidateMaintenance.h"
#include "client/blob_kv/ChunkBufAllocator.h"
#include "client/blob_kv/ChunkStore.h"
#include "client/blob_kv/Compaction.h"
#include "client/blob_kv/Deadline.h"
#include "client/blob_kv/KeyStore.h"
#include "client/blob_kv/LWW.h"
#include "client/blob_kv/Metrics.h"
#include "client/blob_kv/PackEngine.h"
#include "client/blob_kv/ReadBinPacker.h"
#include "client/blob_kv/ReadPlanner.h"
#include "client/blob_kv/TableStats.h"
#include "client/mgmtd/ICommonMgmtdClient.h"
#include "client/storage/StorageClient.h"
#include "common/app/ClientId.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "fbs/core/user/User.h"
#include "fbs/mgmtd/RoutingInfo.h"

namespace hf3fs::blob_kv {

// 两个存储层各用一份底层客户端配置，构造参数共用这个类型。
using hf3fs::storage::client::StorageClient;

// In-memory progress for bounded-step physical table cleanup: HDD blobs -> SSD records -> empty verification.
// TablePurger 跨轮保存单表清理进度，进程内的游标只适用于这张表。
struct TableCleanup {
  // 先删数据再删索引，最终验证完成后还需调用方检查残留计数。
  enum class Phase { kRemoveHdd, kRemoveSsd, kVerifyEmpty, kDone };
  // HDD 按表扫描 Blob，SSD 则按任务、键记录和候选三类前缀分开扫描。
  enum class Kind { kHdd, kPending, kMeta, kCandidate };

  // 各范围独占游标并发推进，收齐任务后先累计成功页再返回错误，失败范围退避十秒。
  struct Range {
    // 记录扫描目标的物理链编号，所属集群由记录种类确定。
    flat::ChainId chain{};
    // 决定使用 HDD 表扫描还是 SSD 上的哪一段键前缀。
    Kind kind = Kind::kHdd;
    // 记录本范围是否完成和失败后何时可重试。
    ChainScanCursor cursor{};
  };

  // 首次调用绑定非零表 UUID，后续换表继续会被拒绝。
  Uuid table{};
  // 初始先处理所有历史版本覆盖的 HDD 链，当前阶段全部完成才切换。
  Phase phase = Phase::kRemoveHdd;
  // 阶段切换时清空，下一次调用按新阶段重新枚举范围。
  std::vector<Range> ranges{};
  // 累加各轮已删除的物理 Blob 数，一个 Blob 可含多个键。
  uint64_t hddBlobsRemoved = 0;
  // 汇总三种 SSD 范围已删除的记录数，包括此前轮次的进展。
  uint64_t ssdChunksRemoved = 0;
  // 验证时累计各 HDD 链首页残留数，非零即须再次清理。
  uint64_t remainingHddBlobs = 0;
  // 各 SSD 范围只验证首页，计数为零才表明未发现残留。
  uint64_t remainingSsdChunks = 0;

  // 供清理调度器跳过所有未完成范围都在退避的轮次。
  bool hasReadyRange() const {
    // 空列表允许初始化下一阶段，已有列表则至少要有一个未完成且到达重试时间的范围。
    return ranges.empty() ||
           std::any_of(ranges.begin(), ranges.end(), [](const auto &range) { return range.cursor.ready(); });
  }
};

// ============================================================================
// PreparedBatchGet — state between Client::prepareBatchGet (SSD KeyRecord
// lookup) and Client::finishBatchGet (HDD read).
//
// Between the two calls the caller may attach a destination buffer to each
// value with setOutputBuffer(); values left unattached are read into
// GetRsp::data.
// ============================================================================

// 在 SSD 查询与取值之间保留按输入下标对齐的状态，让调用者有机会提供目标内存。
class PreparedBatchGet {
 public:
  // 返回原始请求数，未命中和失败项同样占据一个位置。
  [[nodiscard]] size_t size() const noexcept { return results_.size(); }
  // 判断准备阶段是否生成了 HDD 读计划，后续绑定失败不会删掉计划中的分片。
  [[nodiscard]] bool hasHddReads() const noexcept {
    // 只有整值模式会执行物理分片读取，内联值可直接从已读的 SSD 字节恢复。
    return mode_ == ReadPayloadMode::kFullValues && !readBatch_.parts.empty();
  }

  /// Logical size of the value `finishBatchGet` will read for `index`; 0 when nothing will be read (missing, empty,
  /// failed or meta-only).
  // 给外部分配器提供本项尚需接收的逻辑字节数。
  [[nodiscard]] uint64_t valueSize(size_t index) const noexcept {
    // 元数据查询或没有对应计划时不访问后面的请求槽。
    if (mode_ == ReadPayloadMode::kMetadataOnly || index >= readBatch_.requests.size() ||
        !readBatch_.requests[index].hasPendingValue() || results_[index].hasError()) {
      // 未命中、空值和已有错误的项都无需申请载荷空间。
      return 0;
    }
    // 多片值按重组后的总长度一次分配，内联值只需载荷长度。
    return readBatch_.requests[index].logicalSize;
  }

  /// Read the value for `index` into `output`, which must hold exactly `valueSize(index)` bytes and stay valid until
  /// `finishBatchGet` returns; a size mismatch fails the item with `kInvalidArg`. The value then reports
  /// `GetRsp::readIntoOutputBuffer`, unless a missing-Blob re-read replaces it. No-op when `valueSize(index) == 0`.
  // 借用等长可写区直到完成，只有命中且 readIntoOutputBuffer 为真时才能使用其中的字节。
  void setOutputBuffer(size_t index, std::span<uint8_t> output);

  /// Fail the item for `index` with `kMemoryError` because the caller could not allocate its buffer.
  // 只将仍待取值的该项标记为分配失败，其余键继续读取。
  void failOutputAllocation(size_t index);

 private:
  // 允许客户端准备和消费内部计划，外部只按下标绑定目标。
  friend class Client;

  // 完成阶段使用原表身份解析物理位置并归集统计。
  Uuid tableId_{};
  // 重查时借用表配置，库层的 PreparedBatchGet::Impl 持有来源表，Table::finishBatchGet 核对表实例。
  const TableConfig *tableConfig_ = nullptr;  // Set with `reqs_` only when HDD reads may need a re-read.
  // 复制原键字符串，避免重读依赖准备调用传入的临时数组。
  std::vector<GetReq> reqs_;
  // 保存跨轮的逻辑输出、内联源字节以及待路由的物理分片。
  ReadBatchRuntime readBatch_;
  // 每项区分错误、成功未命中和成功命中，零字节值也可命中。
  std::vector<Result<std::optional<GetRsp>>> results_;
  // 准备时设置统一截止点，外部分配和重读不会重新获得完整预算。
  Deadline deadline_{Deadline::infinite()};
  // 从准备开始计时，完成时会计入两次调用之间的间隔。
  SteadyClock::time_point startTime_{};
  // 区分整值、仅元数据和打开读取器时仅取内联载荷三种用途。
  ReadPayloadMode mode_ = ReadPayloadMode::kFullValues;
};

// ============================================================================
// Client — orchestration layer over KeyStore (SSD cluster) + ChunkStore (HDD cluster).
//
// KeyStore and ChunkStore operate on SEPARATE storage clusters, each with its
// own mgmtd client and storage client configuration.
//
// Concurrency: batchPut/batchGet/batchDelete are coroutines that run on the
// Executor passed to start(). Internal I/O is dispatched by the underlying
// StorageClientTxn (SSD) and StorageClientBlobImpl (HDD) thread pools.
// ============================================================================

// 库层由 Runtime::run 在请求线程池调度批次，start 的执行器交给两端存储客户端。
class Client {
 public:
  /// Each store has its own storage-request identity. The owner must keep the
  /// matching mgmtd client session active in that store's backing cluster.
  /// SSD and HDD are separate stores — each needs its own config + mgmtdClient.
  /// All configs must outlive the client; hot updates use the same config objects.
  // 按存储层分别传入请求身份、存储配置和管理会话，表布局与运行配置由外部持有。
  Client(const ClientId &keyClientId,
         const ClientId &chunkClientId,
         const TableConfig &tableConfig,
         const ClientConfig &config,
         const StorageClient::Config &keyStoreConfig,
         hf3fs::client::ICommonMgmtdClient &keyMgmtdClient,
         const StorageClient::Config &chunkStoreConfig,
         hf3fs::client::ICommonMgmtdClient &chunkMgmtdClient);
  // 析构时调用停止流程，外部会话须覆盖存储客户端使用期。
  ~Client();

  // 用同一执行器依次启动两端，只有两端路由都可用才返回成功。
  Result<Void> start(folly::Executor::KeepAlive<> executor);
  // 调用方须先排空借用客户端的操作，Runtime 在两端存储停止后再关闭管理会话。
  void stop();

  /// Identity attached to every storage request: the process uid/gid. Storage
  /// client metrics tag `uid` from it, so it must not be left as 0.
  // 取首次调用时进程的真实用户和组编号，供两端请求及指标使用。
  static flat::UserInfo makeUserInfo();

  // Catalog shares the started SSD client and its route; no separate session.
  // 表目录复用已启动的 SSD 事务客户端及其固定链列表。
  KeyStore &keyStore() { return *keyStore_; }
  // HDD inventory cursors follow ChunkStore::allVersionChains.
  // 维护任务借此枚举所有历史版本的 HDD 链，覆盖扩容前写入的块。
  ChunkStore &chunkStore() { return *chunkStore_; }

  /// Publish each complete value through timestamp LWW. overwrite=true replaces
  /// older records; false rejects live values but can replace an older tombstone.
  /// Equal timestamps preserve the existing record. No cross-key atomicity or
  /// ordering is promised. Repeated keys within one PUT batch use only the last occurrence.
  /// Returns per-request results. A positive timeout_us
  /// bounds external IO and resource waits; 0/nullopt use default_timeout_us.
  /// The effective timeout is capped by max_timeout_us.
  // 用默认布局批量写入，调用者要保持请求和载荷有效直到协程读完它们。
  CoTask<std::vector<Result<PutRsp>>> batchPut(Uuid table,
                                               std::span<const PutReq> reqs,
                                               bool overwrite,
                                               std::optional<uint64_t> timeout_us);

  /// Read a batch of blobs. Returns per-request results (nullopt = NOT_FOUND).
  /// timeout_us has the same semantics as batchPut.
  // 用默认布局读取，metaOnly 为真时仅返回记录和逻辑长度。
  CoTask<std::vector<Result<std::optional<GetRsp>>>> batchGet(Uuid table,
                                                              std::span<const GetReq> reqs,
                                                              bool metaOnly,
                                                              std::optional<uint64_t> timeout_us);

  // Named tables retain Footer, value, key-length, and inline limits and may predate the runtime's HDD
  // version. Validate once before use; keep config immutable and alive through calls.
  // 打开命名表时验证固定路由和块长，允许历史 HDD 版本与当前写版本不同。
  Result<Void> validateTableConfig(const TableConfig &config) const;
  // 禁止覆盖时遇到活值就失败，允许覆盖时遇到时间戳不小于本批的活值则成功跳过。
  CoTask<std::vector<Result<PutRsp>>> batchPut(Uuid table,
                                               std::span<const PutReq> reqs,
                                               bool overwrite,
                                               std::optional<uint64_t> timeout_us,
                                               const TableConfig &tableConfig);
  // 按命名表解析记录，结果顺序与输入一致，未命中用成功的空可选值表示。
  CoTask<std::vector<Result<std::optional<GetRsp>>>> batchGet(Uuid table,
                                                              std::span<const GetReq> reqs,
                                                              bool metaOnly,
                                                              std::optional<uint64_t> timeout_us,
                                                              const TableConfig &tableConfig);
  /// `batchGet` in two steps, so the caller can allocate value buffers between them on its own thread.
  /// `prepareBatchGet` looks up the KeyRecords on SSD; `tableConfig` must outlive `finishBatchGet`.
  // 完成 SSD 查询后交还计划，后续可能重读时仍须保留表配置。
  CoTask<PreparedBatchGet> prepareBatchGet(Uuid table,
                                           std::span<const GetReq> reqs,
                                           bool metaOnly,
                                           std::optional<uint64_t> timeout_us,
                                           const TableConfig &tableConfig);
  /// Read the values from HDD into the attached buffers (`GetRsp::readIntoOutputBuffer`), or into `GetRsp::data` for
  /// unattached and re-read values.
  // 物理读和至多一次缺块重查共用原截止点，替代值放入响应的 data，不复用首次绑定的缓冲。
  CoTask<std::vector<Result<std::optional<GetRsp>>>> finishBatchGet(PreparedBatchGet prepared);
  /// Complete a prepared batch locally on the caller's thread when no HDD I/O is required (materializes any
  /// SSD-inline values and records completion metrics). Returns `std::nullopt` without modifying `*prepared` when
  /// HDD reads remain, so the caller should fall back to `finishBatchGet`.
  // 返回外层空值表示还要调度 HDD，返回结果数组时本批已完成。
  std::optional<std::vector<Result<std::optional<GetRsp>>>> tryCompleteBatchGetLocally(PreparedBatchGet *prepared);

  /// [Experimental] Open a key for sequential or positional range reading without allocating a full-value buffer.
  /// Returns `std::nullopt` when the key does not exist (or holds a tombstone).
  // 打开时只取键快照和可能的内联数据，HDD 范围留到读取器实际请求时读取。
  CoTryTask<std::optional<BlobReader>> openBlob(Uuid table,
                                                std::string_view key,
                                                std::optional<uint64_t> timeout_us,
                                                const TableConfig &tableConfig);

  /// [Experimental] Open a key of known `totalSize` for forward-only sequential writing without buffering the full
  /// value in memory. Streams HDD chunks during `BlobWriter::write` and publishes SSD metadata on `BlobWriter::commit`.
  // 禁止覆盖时先查活键，只有多片值保留上传计划，单块、内联和空值在提交时走 batchPut。
  CoTryTask<BlobWriter> openWrite(Uuid table,
                                  std::string_view key,
                                  uint64_t totalSize,
                                  const BlobWriteOptions &options,
                                  std::optional<uint64_t> timeout_us,
                                  const TableConfig &tableConfig);

  /// Publish timestamped tombstones through LWW. HDD data is left for reclamation.
  /// found reports whether a live value was replaced; a newer value rejects deletion.
  /// timeout_us has the same semantics as batchPut.
  // 使用默认表配置发布墓碑，只有替换活值才返回 found 为真。
  CoTask<std::vector<Result<DeleteRsp>>> batchDelete(Uuid table,
                                                     std::span<const DeleteReq> reqs,
                                                     std::optional<uint64_t> timeout_us);
  // 按命名表的键长限制逐项检查，删除结果不代表底层 Blob 已回收。
  CoTask<std::vector<Result<DeleteRsp>>> batchDelete(Uuid table,
                                                     std::span<const DeleteReq> reqs,
                                                     std::optional<uint64_t> timeout_us,
                                                     const TableConfig &tableConfig);

  // 控制一次性清理的范围和执行方式，调用方须在全程停止该表上的并发业务。
  struct CleanupOptions {
    // 全量模式先完成 HDD 阶段，单层模式跳过另一端。
    enum class Scope { kAll, kHdd, kSsd };

    // 默认只计数，显式开启才会发送删除请求。
    bool execute = false;
    // 默认覆盖数据和索引两层，避免遗漏其中一种记录。
    Scope scope = Scope::kAll;
    // 限定一次链上扫描或删除的条数，必须为正。
    uint32_t pageSize = 4096;
    // 限制同时运行的链任务数，避免一次发往所有链。
    uint32_t chainConcurrency = 1;
    // 单独执行 SSD 删除时须明确确认 HDD 已清理，防止先丢失索引。
    bool confirmHddComplete = false;
    // 整次清理共用微秒预算，省略表示不限总时长，显式传零则截止点立即到达。
    std::optional<uint64_t> timeoutUs{};
    // 非空时进度报告覆盖写入该文件，不用于恢复扫描游标。
    std::string progressFile{};

    // 拒绝零分页、零并发和未经确认的单独 SSD 删除。
    Result<Void> validate() const;
  };

  // 汇总所选范围的扫描和删除数量，预演时删除数保持为零。
  struct CleanupResult {
    // 预演累计枚举数，执行时按各页实际移除数累计。
    uint64_t hddBlobsScanned = 0;
    // 只统计执行模式下 HDD 返回的删除数量。
    uint64_t hddBlobsRemoved = 0;
    // 统计键记录前缀范围内的块，包括墓碑。
    uint64_t ssdMetaChunks = 0;
    // 统计分配和移除引用等维护任务占用的记录。
    uint64_t ssdPendingChunks = 0;
    // 统计待检查或回收的候选记录。
    uint64_t ssdCandidateChunks = 0;
    // 汇总所有已处理 SSD 前缀范围的删除数。
    uint64_t ssdChunksRemoved = 0;
  };

  /// Scan one table's complete HDD and SSD footprint, on every version of the runtime's HDD chain table. Dry-run is the
  /// default.
  /// Execute mode removes HDD blobs first and only then removes SSD records.
  /// The table must be quiesced for the full operation.
  // 一次完成所选范围，任一阶段失败返回错误，先前已删除的块不会回滚。
  CoTryTask<CleanupResult> cleanupTable(Uuid table, const CleanupOptions &options);

  // Runs one bounded slice (`options.pagesPerChain > 0`) of physical cleanup for a purged table across all versions of
  // `config.chunk_chain_table_id()` and all SSD key chains: removes HDD blobs first, then SSD Pending/Meta/Candidate
  // records, then verifies zero records remain (`progress.remainingHddBlobs` / `progress.remainingSsdChunks`). Returns
  // true once verification completes.
  // 返回真只表示验空结束，若任一残留数非零，TablePurger 会重置进度并从 HDD 重新清理。
  CoTryTask<bool> cleanupTable(Uuid table,
                               const TableConfig &config,
                               TableScanOptions options,
                               const std::atomic<bool> &stopRequested,
                               TableCleanup &progress);

  // Read-only, bounded page/chain scan. Stop admitting IO when requested and
  // drain dispatched IO before returning. Any error discards the partial totals.
  // 无进度对象时须关闭分页分轮限制，停止或失败不交付部分统计。
  CoTryTask<TableStats> scanTableStats(Uuid table,
                                       const TableConfig &config,
                                       TableScanOptions options,
                                       const std::atomic<bool> &stopRequested);

  // A slice returns no snapshot until every range has completed successfully.
  // 成功但未扫完时返回空快照，续扫沿用首轮确定的 HDD 链集合和按步长抽取的 SSD 链。
  CoTryTask<std::optional<TableStats>> scanTableStats(Uuid table,
                                                      const TableConfig &config,
                                                      TableScanOptions options,
                                                      const std::atomic<bool> &stopRequested,
                                                      TableStatsScan &progress);

  // Both maintenance entry points add the stats journal changes of their pass (Pendings removed, Blobs reclaimed) to
  // `statsDelta`, also when the pass fails: the records behind them are gone. They merge nothing; merging into the
  // table's statistics (TableCatalog::mergeStats) is the caller's.
  // 按链游标扫描候选，已产生的统计增量即使本轮报错也需交由调用方合并。
  CoTryTask<maintenance::CandidatePassResult> maintainCandidates(Uuid table,
                                                                 const TableConfig &config,
                                                                 const maintenance::CandidatePassOptions &options,
                                                                 const std::atomic<bool> &stopRequested,
                                                                 std::span<ChainScanCursor> cursors,
                                                                 TableStatsDelta &statsDelta);

  // Reclaims a batch of specific Candidate IDs directly (without scanning KeyStore chains).
  // 按标识点读候选，退役位图已满时可跳过查键，仍须等足读者宽限期并核对历史链。
  CoTryTask<maintenance::CandidatePassResult> reclaimCandidates(Uuid table,
                                                                const TableConfig &config,
                                                                std::span<const ChunkId> candidateIds,
                                                                const maintenance::CandidatePassOptions &options,
                                                                const std::atomic<bool> &stopRequested,
                                                                TableStatsDelta &statsDelta);

  // Relocate single-part values with their original ETags and LWW timestamps.
  // Physical deletion is opt-in and requires a fresh reference check after the reader grace period.
  // 压实可迁移单片值，旧块删除仅在扫描候选且开启回收时尝试，仍须满足读者宽限期。
  CoTryTask<maintenance::CompactionResult> compactTable(Uuid table,
                                                        const TableConfig &config,
                                                        const maintenance::CompactionOptions &options,
                                                        const std::atomic<bool> &stopRequested,
                                                        std::span<ChainScanCursor> cursors,
                                                        TableStatsDelta &statsDelta);

  /// TEST ONLY: simulate a client crash inside batchPut by returning early
  /// right before the given pipeline step, leaving authentic on-disk residue
  /// for tests/blob_kv_e2e/TestBlobKvPendingMaintenance.cc:
  ///   kHddWrite → PENDING only, kPublish → PENDING + HDD chunk,
  ///   kClose → fully published, unclosed PENDING.
  /// Aborted requests keep their kNotImplemented placeholder (never acked), except
  /// kClose which returns success — matching production semantics where
  /// closure is best-effort after the user-visible result is final.
  /// Not thread-safe: set/clear only while no batchPut is in flight.
  void TEST_setAbortBeforeStep(std::optional<BlobKvStepType> step) { testAbortBeforeStep_ = step; }

  /// TEST ONLY: runs inside batchGet after its KeyRecords are read and before its first HDD read, never before
  /// the re-read pass. Lets tests replace a value and delete its old Blob in between.
  /// Not thread-safe: set/clear only while no batchGet is in flight.
  void TEST_setBeforeGetHddRead(std::function<void()> hook) { testBeforeGetHddRead_ = std::move(hook); }

 private:
  // 范围读取器复用键查询、历史路由和分轮读取能力。
  friend class BlobReader;
  // 流式写入器直接使用同一缓冲池和两端存储，提交时复用发布协议。
  friend class BlobWriter;

  /// Execute packed and multipart groups plus SSD-only (empty/inline) values through one publication pipeline:
  /// PENDING → physical chunk rounds → unified KeyRecord publication → closure.
  // 借用写计划直到关闭尝试结束，逐键结果和被替换记录的引用提示分别回填。
  CoTask<void> executeWriteGroups(Uuid table,
                                  std::span<const PutReq> reqs,
                                  std::span<const WriteGroupPlan> groups,
                                  std::span<const size_t> inlineIndices,
                                  bool overwrite,
                                  std::vector<Result<PutRsp>> &results,
                                  UtcTime batchTimestamp,
                                  Deadline deadline,
                                  RemoveRefHints &hints,
                                  const TableConfig &tableConfig);

  /// Materialize one set of bins into registered scratch, dispatch it, and
  /// commit successful ranges into the cross-round request outputs. All
  /// covered bins reach terminal results, so the caller advances its cursor.
  // 接管本轮注册缓冲，将成功片段复制到跨轮输出后才能归还缓冲。
  CoTask<void> executeReadRound(Uuid table,
                                std::span<const ReadPartPlan> readParts,
                                std::span<const ReadBinPlan> binPlans,
                                std::vector<net::RDMABuf> bufs,
                                std::vector<ReadRequestRuntime> &requests,
                                std::vector<Result<std::optional<GetRsp>>> &results,
                                Deadline deadline);

  /// Internal preparation entry shared by `prepareBatchGet` and `openBlob`.
  // 按载荷模式共享准备流程，打开读取器时只保留内联数据和物理位置。
  CoTask<PreparedBatchGet> prepareBatchGetImpl(Uuid table,
                                               std::span<const GetReq> reqs,
                                               ReadPayloadMode mode,
                                               std::optional<uint64_t> timeout_us,
                                               const TableConfig &tableConfig);

  /// GET step 1: look up the KeyRecords of reqs on SSD and plan their physical reads, within maxLogicalBytes.
  /// Per-request errors go to results; a batch-wide failure is also written to every affected result and returned.
  // 用给定逻辑字节余额规划有效键，整批错误同时写入结果并经协程返回。
  CoTryTask<ReadBatchRuntime> lookupKeyRecords(Uuid table,
                                               std::span<const GetReq> reqs,
                                               ReadPayloadMode mode,
                                               const TableConfig &tableConfig,
                                               uint64_t maxLogicalBytes,
                                               std::vector<Result<std::optional<GetRsp>>> &results,
                                               Deadline deadline);

  /// Route, bin, and read every physical part of `batch` from HDD into each request's `output` span.
  // 过滤失败请求后按链和块排序，按共享缓冲大小分轮取回物理片段。
  CoTask<void> readPhysicalParts(Uuid table,
                                 ReadBatchRuntime &batch,
                                 std::vector<Result<std::optional<GetRsp>>> &results,
                                 Deadline deadline);

  /// GET step 2: read physical parts from HDD, then verify whole-value CRC32C and assemble `GetRsp` into `results`.
  /// Requests that already hold an error are skipped; failed values free their buffers.
  // 按配置决定是否比对整值 CRC，任一片段失败都会使该键的整个输出失效。
  CoTask<void> fetchValues(Uuid table,
                           ReadBatchRuntime &batch,
                           std::vector<Result<std::optional<GetRsp>>> &results,
                           Deadline deadline);

  /// GET step 3, for requestsToReread: look up their KeyRecords again and compare with `first`. Unchanged
  /// revision: kDataCorruption, the current record points at missing data. Tombstone or removed record: not found.
  /// Otherwise the new value is fetched once, within the GET's byte limit less the values already returned.
  /// Whatever the re-read cannot decide keeps its missing-Blob error.
  // 按原请求下标重查缺块项，以首次 ETag 判断是值被替换还是当前记录指向缺失数据。
  CoTask<void> rereadRequests(Uuid table,
                              std::span<const GetReq> reqs,
                              std::span<const size_t> indices,
                              const ReadBatchRuntime &first,
                              const TableConfig &tableConfig,
                              std::vector<Result<std::optional<GetRsp>>> &results,
                              Deadline deadline);

  /// Step 4: Write sealed chunks to HDD at their planned lengths.
  // 每个封块返回一个写状态，供调度器决定所属组是否可以发布。
  CoTask<std::vector<Status>> writeHddChunks(Uuid table,
                                             std::span<const PackedChunk> chunks,
                                             const flat::UserInfo &userInfo,
                                             Deadline deadline);

  /// Batch-resolve HDD chain IDs from per-key chain table metadata, using the
  /// latest routing snapshot so versions added after start() stay readable.
  ///
  /// Returns one Result<flat::ChainId> per read:
  ///   - Ok:    Resolved chain ID. Caller passes it as ReadOpBuf.chainId to ChunkStore.
  ///   - Error: Chain table not found in routing info. Caller should fail the read.
  // 每个物理分片按记录内的链表编号和历史版本独立返回链号或错误。
  std::vector<Result<flat::ChainId>> batchResolveChainIds(Uuid table, std::span<const ReadPartPlan> reads) const;

  // Both configs are borrowed and must outlive this Client.
  // 默认表布局还提供当前 HDD 写版本，与命名表创建版本可能不同。
  const TableConfig &tableConfig_;
  // 借用运行参数，批次入口和各阶段可按需读取热更新项。
  const ClientConfig &config_;
  // 构造时保存两个身份的比较结果，启动前据此拒绝复用同一身份。
  const bool storeClientIdsDistinct_;
  // 读、写和流式操作共享注册缓冲池，逻辑值的输出内存另行管理。
  std::shared_ptr<ChunkBufAllocator> allocator_;

  // SSD cluster: key-level ops (metadata, pending records).
  // 独占 SSD 客户端，负责键记录、分配任务和候选的条件更新。
  std::unique_ptr<KeyStore> keyStore_;
  // HDD cluster: chunk-level ops on packed data blobs.
  // 独占 HDD 客户端，负责新块选址、物理读写和历史链枚举。
  std::unique_ptr<ChunkStore> chunkStore_;

  // TEST ONLY — see TEST_setAbortBeforeStep.
  std::optional<BlobKvStepType> testAbortBeforeStep_;
  // TEST ONLY — see TEST_setBeforeGetHddRead.
  std::function<void()> testBeforeGetHddRead_;
};

}  // namespace hf3fs::blob_kv
