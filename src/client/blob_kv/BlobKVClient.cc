#include "client/blob_kv/BlobKVClient.h"

#include <algorithm>
#include <folly/container/F14Map.h>
#include <folly/hash/Hash.h>
#include <folly/logging/xlog.h>
#include <unistd.h>
#include <utility>

#include "client/blob_kv/LWW.h"
#include "client/blob_kv/Metrics.h"
#include "client/blob_kv/PackEngine.h"
#include "client/blob_kv/ReadPlanner.h"
#include "client/blob_kv/ReadRound.h"
#include "client/mgmtd/RoutingInfo.h"
#include "common/serde/Serde.h"
#include "common/utils/Crc32c.h"
#include "common/utils/Uuid.h"

namespace hf3fs::blob_kv {

// 分别构造 SSD 事务访问和 HDD 数据访问对象，实际启动留给 Runtime 传入执行器后进行。
Client::Client(const ClientId &keyClientId,
               const ClientId &chunkClientId,
               const TableConfig &tableConfig,
               const ClientConfig &config,
               const StorageClient::Config &keyStoreConfig,
               hf3fs::client::ICommonMgmtdClient &keyMgmtdClient,
               const StorageClient::Config &chunkStoreConfig,
               hf3fs::client::ICommonMgmtdClient &chunkMgmtdClient)
    // 借用默认布局，后续写入使用它指定的 HDD 路由。
    : tableConfig_(tableConfig),
      // 保留运行配置引用，使后续批次能读取更新后的限制。
      config_(config),
      // 只保存身份是否不同，启动时再通过 Result 报告冲突。
      storeClientIdsDistinct_(keyClientId != chunkClientId) {
  // 以最大块长划分共享 RDMA 预算，读写各轮从同一池中取缓冲。
  allocator_ = std::make_shared<ChunkBufAllocator>(tableConfig_.chunk_size(), config_.chunk_buf_total());
  // SSD 身份与对应的存储配置和管理会话配对，供键和任务操作共用。
  keyStore_ = std::make_unique<KeyStore>(keyClientId, tableConfig_, keyStoreConfig, keyMgmtdClient);
  // 将另一套身份和会话交给 Blob 客户端，避免混用两端路由。
  chunkStore_ = std::make_unique<ChunkStore>(chunkClientId,
                                             // 从默认布局提取写入所用的链表版本、映射器和 Blob 子类型。
                                             tableConfig_.chunkStoreRoute(),
                                             // 新块 UUID 的选择受运行时放置策略控制。
                                             config_.placement(),
                                             chunkStoreConfig,
                                             chunkMgmtdClient);
}

// 在成员析构前停止存储访问及 HDD 放置采样。
Client::~Client() { stop(); }

// 完成配置检查和两端路由初始化后才向运行时报告就绪。
Result<Void> Client::start(folly::Executor::KeepAlive<> executor) {
  // 两个存储会话的请求身份必须能相互区分。
  if (!storeClientIdsDistinct_) {
    // 身份冲突时在任一底层客户端启动之前返回参数错误。
    return makeError(StatusCode::kInvalidArg, "key and chunk stores must use distinct ClientIds");
  }
  // 先核对表布局、超时和缓冲预算，失败则不启动存储线程。
  RETURN_ON_ERROR(validateConfig(tableConfig_, config_));

  // Both stores start on the same caller executor; their underlying
  // storage clients manage dedicated I/O threads internally.
  // SSD 事务客户端启动后仍可能查不到固定版本的链表，失败时由 Runtime::close 收尾。
  RETURN_ON_ERROR(keyStore_->start(executor));
  // 再固定 HDD 写链并创建放置器，失败时已启动的 SSD 端留给停止流程清理。
  RETURN_ON_ERROR(chunkStore_->start(executor));

  // 两端都完成启动，调用方可以开始提交表操作。
  return Void{};
}

// 分别停止已构造的组件，覆盖只启动了一端的情形。
void Client::stop() {
  // Runtime::close 会先显式停止再析构，成员指针非空不表示客户端仍在运行。
  if (keyStore_) {
    // 停止处理键记录和维护记录的事务客户端。
    keyStore_->stop();
  }
  // HDD 侧独立判断，不依赖 SSD 的启动结果。
  if (chunkStore_) {
    // ChunkStore 先停止放置采样，再停止 Blob 客户端。
    chunkStore_->stop();
  }
}

// 向两端提供同一份进程身份，避免上层统计早于底层身份填充。
flat::UserInfo Client::makeUserInfo() {
  // Same identity StorageClientImpl falls back to for uid=gid=0, but the blob
  // layer tags its metrics before that fallback, so pass it explicitly.
  // 首次调用读取真实 UID 和 GID，后续复用这份不可变快照。
  static const flat::UserInfo userInfo{flat::Uid(::getuid()), flat::Gid(::getgid())};
  // 按值返回，便于调用协程在等待存储期间持有身份。
  return userInfo;
}

// 对照已经启动的客户端检查命名表能否复用其路由和缓冲池。
Result<Void> Client::validateTableConfig(const TableConfig &config) const {
  // 先检查表自身的容量、键长及内联限制，保留具体配置错误。
  RETURN_ON_ERROR(config.validate());
  // SSD 查键依赖已缓存的链表编号、固定版本和映射算法，三者必须一致。
  if (config.key_chain_table_id() != tableConfig_.key_chain_table_id() ||
      config.key_chain_table_version() != tableConfig_.key_chain_table_version() ||
      config.key_chain_mapper() != tableConfig_.key_chain_mapper() ||
      // HDD 允许按记录读取历史版本，但链表编号和映射算法必须相同。
      config.chunk_chain_table_id() != tableConfig_.chunk_chain_table_id() ||
      config.chunk_chain_mapper() != tableConfig_.chunk_chain_mapper() ||
      // 最大块长决定池中单块大小和位置边界，也必须匹配。
      config.chunk_size() != tableConfig_.chunk_size()) {
    // 拒绝用当前客户端解释物理布局不兼容的表。
    return makeError(StatusCode::kInvalidConfig, "Table placement or chunk size differs from the runtime");
  }
  // 此处不再对照批次字节上限，命名表允许的单值仍可能在批量读写时超限。
  return Void{};
}

// ═══════════════════════════════════════════════════════════════════════════
// Shared batch-API helpers
//
// batchPut / batchGet / batchDelete share table-prefix validation and the same
// failed-blob tail counter; put/get additionally share count/byte-limit
// machinery. The helpers below factor that boilerplate out; each API keeps its
// own metrics prologue and body.
// ═══════════════════════════════════════════════════════════════════════════

namespace {

/// Fill every result slot with the same terminal status (whole-batch failure).
// 将批次级错误展开为与输入等长的失败结果。
template <typename ResultT>
void failBatch(std::vector<Result<ResultT>> &results, Status status) {
  // 遍历全部槽位，包括此前已经写入单项结果的位置。
  for (auto &r : results) {
    // 每项保留同一错误，调用方按任意原下标都能看到整批失败。
    r = makeError(status);
  }
}

/// Batch-wide precondition shared by every API: valid table prefix and request
/// count within `maxReqCount` (nullopt = unlimited). On failure fills `results`
/// with the terminal error and returns it; returns nullopt when the batch may
/// proceed.
// 先验证物理标识共用的表前缀，再按接口选择是否限制条数。
template <typename ResultT>
std::optional<Status> rejectInvalidBatch(std::vector<Result<ResultT>> &results,
                                         Uuid table,
                                         size_t reqCount,
                                         std::optional<uint64_t> maxReqCount) {
  // 全零 UUID 不能参与构造表内的块标识。
  if (auto v = validateTableId(table); v.hasError()) {
    // 表身份对全部请求无效，统一填入校验错误。
    failBatch(results, v.error());
    // 将同一原因返回给入口，阻止继续规划或发送。
    return v.error();
  }
  // 仅提供上限时才比较，恰好等于上限仍可执行。
  if (maxReqCount && reqCount > *maxReqCount) {
    // 保存实际请求数和允许值，便于区分条数与字节数超限。
    auto status =
        Status(StatusCode::kInvalidArg, fmt::format("request count {} exceeds limit {}", reqCount, *maxReqCount));
    // 条数超限时拒绝整个批次，不截取前几项执行。
    failBatch(results, status);
    // 让调用方直接返回已填好的逐项结果。
    return status;
  }
  // 空状态表示通过前置检查，可以进入具体读写路径。
  return std::nullopt;
}

/// Accumulate `count` sizes from `sizeOf(i)` (checked for overflow) and return
/// the batch total. If it would exceed `maxBytes`, fills `results` with the
/// terminal error and returns std::nullopt so the caller can co_return — the
/// whole batch fails, so only the total matters, not which request overflows.
// 通过调用方提供的取长函数汇总逻辑字节，超限时在分配块之前结束。
template <typename ResultT, typename SizeFn>
std::optional<uint64_t> batchBytesWithinLimit(std::vector<Result<ResultT>> &results,
                                              std::string_view apiName,
                                              uint64_t maxBytes,
                                              uint64_t count,
                                              SizeFn sizeOf) {
  // 累计量从零开始，按字节计算，不含封块填充和尾部。
  uint64_t total = 0;
  // 顺序计入原请求数组的每一项，尚未按键去重。
  for (uint64_t i = 0; i < count; ++i) {
    uint64_t next;
    // 用带溢出检测的加法，防止超大输入回绕为小批次。
    if (__builtin_add_overflow(total, sizeOf(i), &next)) {
      // 发生溢出后以无符号最大值代替总量，再走统一上限比较。
      total = ~uint64_t{0};  // overflow ⇒ certainly over the limit
      // 后续大小不再参与求和。
      break;
    }
    // 只在加法可表示时推进累计值。
    total = next;
  }
  // 比较允许等于上限，若上限本身是 uint64_t 最大值，溢出后的饱和值也会通过。
  if (total <= maxBytes) {
    // 返回有值的可选量，调用方能区分总长为零与失败。
    return total;
  }
  // 将接口名和字节上限带入每项参数错误。
  failBatch(results,
            Status(StatusCode::kInvalidArg, fmt::format("{} logical bytes exceed limit {}", apiName, maxBytes)));
  // 空可选量通知入口无需再执行打包。
  return std::nullopt;
}

/// Sample num_failed_blobs for every errored request slot.
// 按最终结果计数，避免把中途重试或正常未命中算作请求失败。
template <typename ResultT>
void countFailedBlobs(const std::vector<Result<ResultT>> &results, const monitor::TagSet &apiTag) {
  // 每个输入槽独立计数，包括复用最后一次写结果的重复键。
  for (const auto &r : results) {
    // 只统计 Result 错误，成功的空可选值仍是正常查询。
    if (r.hasError()) {
      num_failed_blobs.addSample(
          1,
          apiTag.newTagSet(monitor::TagKey::kStatusCode, StatusCode::toString(r.error().code())));
    }
  }
}

// 固定本批生成键记录和分配记录需要共用的输入、路由和时间。
struct KeyRecordBuildContext {
  // 借用原始请求，用计划中的下标取标签和载荷。
  std::span<const PutReq> reqs;
  // 这里保存 HDD 链表编号，业务表 UUID 另行传递。
  flat::ChainTableId tableId;
  // 记录写块实际使用的版本，以便扩容后按原链集合定位。
  flat::ChainTableVersion tableVersion;
  // 同批记录和尾部共用的 UTC 微秒时间，也是发布仲裁的时间戳。
  uint64_t batchUs;
};

/// One request's KeyRecord, built once its value is on HDD: all chunks of its write group, or none for an empty
/// value. LWW arbitration then decides whether it is published.
// 保存单个待发布键的序列化结果，让后续条件写可以借用稳定字节。
struct KeyRecordToPublish {
  // 将发布顺序映射回原请求，打包和分片后两种顺序可能不同。
  size_t reqIndex;
  // 字符串拥有记录及可能的内联载荷，发布协程返回前不能修改。
  std::string bytes;  // The serialized KeyRecord; LWWWriteEntry::data points here, so it must not change.
};

/// Where one write group is in batchPut. Groups advance independently; a failure at any step abandons the group.
// 写组按物理数据是否齐备推进，只有全部块成功才允许生成外部引用。
enum class WriteGroupStage : uint8_t {
  // 只有计划，尚未确认 SSD 分配记录。
  kPlanned,    // Nothing written yet.
  // 已拿到分配记录版本，可以开始跨轮写块。
  kAllocated,  // The Allocation is on SSD; chunks are being written to HDD.
  // 全部块已获成功结果，逐键发布仍可能失败。
  kWritten,    // Every chunk is on HDD: its KeyRecords can be published.
  // 停止为此组生成键记录，保留已有分配供后续关闭。
  kAbandoned,  // A step failed: nothing is published, and a stored Allocation closes as wholly unpublished.
};

/// The Allocation as stored on SSD: the record its creation wrote and the revision it got. The closure CASes on it.
// 把创建时的记录与返回版本保存在一起，用于有条件地补写发布结果。
struct StoredAllocation {
  // 原分配记录列出计划块及长度，关闭时在其上追加 outcome。
  PendingRecord record;
  // 只有 SSD 上仍为这个版本才允许关闭，避免覆盖并发变更。
  ETag etag;
};

/// A chunk on HDD, for building KeyRecords: where each entry landed and its CRC.
// 跨轮仅保留构造键记录需要的位置和校验信息，注册缓冲可随轮次释放。
struct WrittenChunk {
  // 与分配记录对应的物理块标识，用于生成 Location。
  Uuid chunkUuid;
  // 各条目保留请求下标、块内范围和填充时计算的 CRC。
  std::vector<PackEntry> entries;
};

/// One write group's progress through batchPut: its Allocation goes to SSD, its chunks to HDD in plan order, its
/// KeyRecords are published, and its Allocation is closed.
// 每组单独跟踪分配和写入进展，某一组失败不阻止其他组发布。
struct WriteGroupRuntime {
  // 借用外层 PackPlan 中的组，执行期间计划数组保持不变。
  const WriteGroupPlan *plan;
  // 初始尚无写入，后续由分配结果和逐块状态推进。
  WriteGroupStage stage = WriteGroupStage::kPlanned;
  // 创建成功后即使写块失败也保留记录，便于标记整组未发布。
  std::optional<StoredAllocation> allocation;  // Set once it is on SSD; kept when the group is abandoned later.
  // 按计划顺序保存成功块，向量长度也是下一块的组内序号。
  std::vector<WrittenChunk> written;           // Chunks on HDD, in plan order.

  // 构造时关联原计划，避免复制分片和条目描述。
  explicit WriteGroupRuntime(const WriteGroupPlan &group)
      : plan(&group) {
    // 按计划块数预留跨轮状态，分片多时无需逐块扩容。
    written.reserve(group.chunks.size());
  }

  // Records the next chunk on HDD; the last one makes the group written.
  // 接收成功块的元数据，最后一块到齐时才开放发布。
  void addWritten(PackedChunk &&chunk) {
    // 仅接受分配已确认且仍有未完成块的组。
    assert(stage == WriteGroupStage::kAllocated && written.size() < plan->chunks.size());
    // 转移条目和块标识，避免让历史轮次占用数据缓冲。
    written.push_back({.chunkUuid = chunk.chunkUuid, .entries = std::move(chunk.entries)});
    // 全组齐备才切换状态，部分成功的多片值不能对外可见。
    if (written.size() == plan->chunks.size()) stage = WriteGroupStage::kWritten;
  }

  /// Appends the KeyRecords this written group publishes: one per packed entry, or one for a multipart value.
  // 将已写组转换成按逻辑键发布的记录，合包与分片的对应关系不同。
  void appendKeyRecordsToPublish(const KeyRecordBuildContext &ctx, std::vector<KeyRecordToPublish> &out) const {
    // TODO(blob_kv): Validate invariants before access with [[unlikely]] error
    // branches returning kFoundBug; reject the group and retain its Pending.
    // 调用者必须先确认整组物理写入成功。
    assert(stage == WriteGroupStage::kWritten);
    // 合包时多个键共享一个物理块，各自独立参与仲裁。
    if (plan->shape == WriteGroupShape::kPacked) {
      // 合包计划只允许一个已写块。
      assert(written.size() == 1);
      // 取共用块标识，各键的位置由条目内的偏移和长度区分。
      const auto &chunk = written[0];
      // 每个条目生成一个独立键记录，即使同块其他键随后被拒绝也可发布。
      for (const auto &entry : chunk.entries) {
        // 将条目位置、校验值、原标签和实际写路由绑定到同一版本。
        auto record = entry.buildSingleLocationKeyRecord(chunk.chunkUuid,
                                                         ctx.reqs[entry.reqIndex].tags,
                                                         ctx.tableId,
                                                         ctx.tableVersion,
                                                         ctx.batchUs);
        // 序列化后连同输入下标保存，避免后续依赖临时记录对象。
        out.push_back({.reqIndex = entry.reqIndex, .bytes = serde::serialize(record)});
      }
      // 合包已逐键展开，不再进入单键多片逻辑。
      return;
    }

    // 多片组的成功块数就是整值需要的分片数。
    const size_t partCount = written.size();
    // 按逻辑片号存放 CRC，供整值校验码合并使用。
    std::vector<uint32_t> partCrcs(partCount);
    // planPack emits nonempty multipart groups with one entry per chunk, all for
    // the same request; a written group has every planned chunk.
    // 至少要有第一片才能确定该组所属的请求。
    assert(!written.empty());
    // 多片值在每个物理块中独占一个条目。
    assert(written.front().entries.size() == 1);
    // 从第一片取得原请求下标，后续各片必须与它一致。
    const auto reqIndex = written.front().entries.front().reqIndex;
    // 逐块核对计划与实际写入的对应关系并提取分片校验码。
    for (const auto &chunk : written) {
      // 不允许把其他键混入多片组的块。
      assert(chunk.entries.size() == 1);
      // 取该块唯一条目以核对片号和数据边界。
      const auto &entry = chunk.entries[0];
      // 校验总片数和片号范围后才能按片号访问计划。
      assert(entry.partCount == partCount && entry.partIndex < partCount);
      // 所有分片共用同一个键和标签集合。
      assert(entry.reqIndex == reqIndex);
      // 每片从块首开始且长度须与对应计划一致。
      assert(entry.offset == 0 && entry.size == plan->chunks[entry.partIndex].dataBytes);
      // 防止将某块的校验码与另一块的位置组合。
      assert(chunk.chunkUuid == plan->chunks[entry.partIndex].chunkUuid);
      // 按片号归位，后续按逻辑字节顺序合并 CRC。
      partCrcs[entry.partIndex] = entry.crc32c;
    }
    // 用所有位置和分片 CRC 生成一个完整键记录。
    KeyRecord record =
        plan->buildMultipartKeyRecord(partCrcs, ctx.reqs[reqIndex].tags, ctx.tableId, ctx.tableVersion, ctx.batchUs);
    // 整个多片值只提交一次仲裁，避免读到部分分片。
    out.push_back({.reqIndex = reqIndex, .bytes = serde::serialize(record)});
  }
};

// 将多组物理块展平成缓冲调度任务，保留回查计划的两级下标。
struct WriteChunkJob {
  // 指向共享同一分配记录和失败状态的写组。
  size_t groupIndex;
  // 指向组内待填充的物理块，跨轮仍沿用计划顺序。
  size_t chunkIndexInGroup;
};

// Abandons the group at its first failure, which all its requests report.
// 以首次失败原因终止整组，已经写到 HDD 的数据留待维护回收。
void abandonWriteGroup(WriteGroupRuntime &state, const Status &status, std::vector<Result<PutRsp>> &results) {
  // 同组后续错误不能覆盖最先报告的原因。
  if (state.stage == WriteGroupStage::kAbandoned) return;
  // 先标记放弃，后续轮次据此跳过该组未填充的块。
  state.stage = WriteGroupStage::kAbandoned;
  // 遍历完整计划，连尚未获得缓冲的块也归入本次失败。
  for (const auto &chunk : state.plan->chunks) {
    // 按条目回填原请求，多片重复指向同一槽位时写入相同错误。
    for (const auto &entry : chunk.entries) results[entry.reqIndex] = makeError(status);
  }
}

// 将已登记分配的组按原顺序排成可跨轮推进的任务序列。
std::vector<WriteChunkJob> flattenWriteChunkJobs(const std::vector<WriteGroupRuntime> &states) {
  // 先计算实际可调度的物理块总数。
  size_t total = 0;
  // 逐组检查 SSD 创建阶段留下的状态。
  for (const auto &state : states) {
    // 未拿到分配版本的组不占本次任务容量。
    if (state.stage == WriteGroupStage::kAllocated) total += state.plan->chunks.size();
  }
  std::vector<WriteChunkJob> jobs;
  // 一次预留所有可执行块的位置。
  jobs.reserve(total);
  // 保留规划器给出的组顺序，调度器只需维护一个全局游标。
  for (size_t g = 0; g < states.size(); ++g) {
    // 分配失败的组已回填错误，不能再写可能失去追踪的数据块。
    if (states[g].stage != WriteGroupStage::kAllocated) continue;
    // 组内按片序展开，成功时可依次追加到 written。
    for (size_t c = 0; c < states[g].plan->chunks.size(); ++c) {
      // 记录索引而非复制整块计划，回调可直接修改对应组状态。
      jobs.push_back({.groupIndex = g, .chunkIndexInGroup = c});
    }
  }
  // 返回固定任务序列，后续放弃的任务仍占原来的游标位置。
  return jobs;
}

// Publishes KeyRecords by LWW at the batch time. Results follow `toPublish`: an outcome is certain, an error leaves
// the write uncertain.
// 把待发布记录转换为 SSD 条件写输入，按发布数组顺序返回仲裁结果。
CoTask<std::vector<Result<LWWOutcome>>> publishKeyRecords(KeyStore &keyStore,
                                                          Uuid table,
                                                          const TableConfig &tableConfig,
                                                          std::span<const PutReq> reqs,
                                                          std::span<const KeyRecordToPublish> toPublish,
                                                          bool overwrite,
                                                          uint64_t batchUs,
                                                          const flat::UserInfo &userInfo,
                                                          Deadline deadline,
                                                          RemoveRefHints &hints) {
  std::vector<LWWWriteEntry> entries;
  // 每个逻辑键只需一个写条目，与物理块数无关。
  entries.reserve(toPublish.size());
  // 保留待发布数组顺序，便于调用方逐项关联仲裁结果。
  for (const auto &record : toPublish) {
    // 用表 UUID 和原键构造与查询、删除相同的 MetaChunk 标识。
    entries.push_back({.chunkId = makeMetaChunkId(table, reqs[record.reqIndex].key),
                       // 只借用已序列化字节，外层数组在整个仲裁过程中保持有效。
                       .data = {reinterpret_cast<const uint8_t *>(record.bytes.data()), record.bytes.size()},
                       // 仲裁时间与记录中的创建时间保持一致，冲突重试也不能换时间。
                       .timestampUs = batchUs});
  }
  monitor::ScopedLatencyWriter lat(step_latency, tagCache().stepTag(BlobKvStepType::kPublish));
  // 首次创建遇到键已存在才转入读旧值仲裁，之后仅对 ETag 不符或键已存在的项退避重查。
  co_return co_await executeLWWProtocol(keyStore,
                                        table,
                                        tableConfig,
                                        entries,
                                        // 允许覆盖时按时间竞争，否则遇到活值直接拒绝。
                                        putLWWPolicy(overwrite),
                                        userInfo,
                                        deadline,
                                        // 收集确认替换后产生的旧引用提示，留给外层批量写入。
                                        hints);
}

// Sets the PUT results of published KeyRecords: rejections and errors fail the request, writes and skips succeed.
// 将发布协议的确定结果或执行错误转换为原始 PUT 的逐项应答。
void settlePutResults(std::span<const KeyRecordToPublish> toPublish,
                      std::vector<Result<LWWOutcome>> &published,
                      std::vector<Result<PutRsp>> &results) {
  // 按错误码汇总发布阶段失败，和物理写失败分开统计。
  StatusCodeCounts failures;
  // 逐个消费发布结果，未进入发布队列的输入保留原错误。
  for (size_t i = 0; i < toPublish.size(); ++i) {
    // 有仲裁结论时区分跳过和拒绝，执行失败时直接传递底层错误。
    auto status = published[i] ? lwwStatus(*published[i]) : std::move(published[i].error());
    // 按保存的输入下标回填，不能用发布数组下标代替。
    auto &result = results[toPublish[i].reqIndex];
    // 允许覆盖且现有记录时间戳不小于本批时，遇到活值返回成功，遇到墓碑返回 kStaleVersion。
    if (status.isOK()) {
      // 成功响应不携带新旧值是否发生替换的信息。
      result = PutRsp{};
      // 跳过失败计数，继续处理下一键。
      continue;
    }
    // 保留拒绝或执行错误的具体状态码。
    failures.add(status.code());
    // 将失败原因交给对应请求的消费者。
    result = makeError(std::move(status));
  }
  // 汇总本阶段失败，不重复计入先前被放弃的组。
  failures.record(publication_failed);
}

// Best-effort closure of the groups' stored Allocations, by CAS on their ETags. A group with an uncertain request stays
// unclosed. Maintenance deletes the Allocations.
// 尝试补全 SSD 分配记录，失败只影响维护端后续判断，不改写前台结果。
CoTask<void> closeAllocations(KeyStore &keyStore,
                              Uuid table,
                              std::span<WriteGroupRuntime> states,
                              std::span<const Publication> publication,
                              uint32_t maxEntryLengths,
                              const flat::UserInfo &userInfo,
                              Deadline deadline) {
  // 保存可关闭的组下标，跳过不确定组后仍能反查原计划。
  std::vector<size_t> closed;
  // 持有关闭记录的序列化字节，直到条件写结束。
  std::vector<std::string> bytes;
  // 每组至多关闭一次，按总组数预留索引空间。
  closed.reserve(states.size());
  // 先备好字符串容器，再让写操作借用其中的数据。
  bytes.reserve(states.size());
  // 单独统计因发布结果不确定而未尝试关闭的组。
  uint64_t uncertain = 0;
  // 按组汇总所有关联键的发布结论。
  for (size_t g = 0; g < states.size(); ++g) {
    // 后续要在原分配记录上补写结果，因此取可变引用。
    auto &state = states[g];
    // 没有确认创建时的 ETag 就无法安全更新该条记录。
    if (!state.allocation) continue;
    // 按计划把逐键结论展开为组内条目位图，多片键的每一片都沿用同一结论。
    auto outcome = state.plan->buildOutcome(publication, maxEntryLengths);
    // 任一条目仍不确定就跳过整组关闭，其他键已经收到的确定结果仍然有效。
    if (!outcome) {
      // 按分配组计数，同组多个未知键只记一次。
      ++uncertain;
      // 留下开放记录，交由维护端稍后核实引用。
      continue;
    }
    // 将确定的结果写入本地记录副本，此时 SSD 尚未更新。
    state.allocation->record.outcome = std::move(outcome);
    // 保存组下标以便构造条件和定位逐项错误。
    closed.push_back(g);
    // 固化带结果的完整记录，写操作按同样顺序引用。
    bytes.push_back(serde::serialize(state.allocation->record));
  }
  // 未发起关闭的组也要计入未关闭数量。
  if (uncertain) allocation_unclosed.addSample(uncertain);
  // 全部跳过时无需发送空批次。
  if (closed.empty()) co_return;
  std::vector<KeyStore::WriteOp> ops;
  // 只为具备确定结论的组预留写操作。
  ops.reserve(closed.size());
  // 将筛选后的每条记录转换为一次条件更新。
  for (size_t i = 0; i < closed.size(); ++i) {
    // 从原组取创建时的版本，避免混用压缩后的下标。
    const auto &state = states[closed[i]];
    // 使用首次创建的任务 UUID 定位同一条 Pending。
    ops.push_back({.chunkId = makePendingChunkId(table, state.plan->pendingGroupId),
                   // 借用对应序列化字符串，协程等待时仍由本帧持有。
                   .data = {reinterpret_cast<const uint8_t *>(bytes[i].data()), bytes[i].size()},
                   // 仅原 ETag 匹配才可补写，防止重新创建已被维护端删除的记录。
                   .expectedTag = state.allocation->etag});
  }

  monitor::ScopedLatencyWriter lat(step_latency, tagCache().stepTag(BlobKvStepType::kClose));
  // 关闭沿用前台截止点，剩余不足一毫秒时 KeyStore 会在派发前返回超时。
  auto written = co_await keyStore.batchWrite(table, ops, userInfo, deadline);
  // 顶层失败表示本批未能派发，不能依据各项初始状态认定成功。
  if (written.hasError()) {
    // 所有准备关闭的记录都计入未关闭数。
    allocation_unclosed.addSample(ops.size());
    XLOGF(WARN,
          "Allocation closure was not dispatched: table={} groups={} error={}",
          table,
          ops.size(),
          written.error());
    // 已确定的 PUT 结果保持不变，结束本次关闭尝试。
    co_return;
  }
  // 单独统计已派发但逐项失败的更新。
  uint64_t failed = 0;
  // 批次派发成功仍要检查每个条件写的状态。
  for (size_t i = 0; i < ops.size(); ++i) {
    // 已成功补写的记录由维护端继续消费。
    if (ops[i].result.isOK()) continue;
    // 冲突或其他逐项错误只累计一次，这里不重试覆盖。
    ++failed;
    XLOGF(WARN,
          "Allocation closure failed: table={} group={} error={}",
          table,
          states[closed[i]].plan->pendingGroupId,
          ops[i].result);
  }
  // 记录本轮逐项失败数量，和未能构造结果的组分开累计。
  if (failed) allocation_unclosed.addSample(failed);
}

// Persist one Allocation PendingRecord (PendingChunk) per write group to SSD KeyStore
// before any HDD chunk IO, so background maintenance can reclaim orphan HDD chunks if
// the client crashes mid-put.
// 在任何数据写入前为每组登记计划块，使中途退出后仍可追查潜在孤块。
CoTask<void> allocatePendingGroups(KeyStore &keyStore,
                                   Uuid table,
                                   const KeyRecordBuildContext &ctx,
                                   std::span<const WriteGroupPlan> groups,
                                   const flat::UserInfo &userInfo,
                                   Deadline deadline,
                                   std::vector<WriteGroupRuntime> *states,
                                   std::vector<Result<PutRsp>> *results) {
  auto &tc = tagCache();
  // 保留结构化记录，成功后可直接移入组状态供关闭时使用。
  std::vector<PendingRecord> records;
  // 单独持有发送字节，避免跨协程等待时引用临时字符串。
  std::vector<std::string> bytes;
  // 每个写组对应一条分配记录。
  records.reserve(groups.size());
  // 序列化数组与计划保持相同下标。
  bytes.reserve(groups.size());
  // 按计划顺序登记所有待写物理组，内联值不参与。
  for (const auto &group : groups) {
    // 记录批次时间、实际写路由及计划块标识、块长和尾部长度。
    records.push_back(group.buildPendingRecord(ctx.batchUs, ctx.tableId, ctx.tableVersion));
    // 在发起批量写之前完成所有记录的编码。
    bytes.push_back(serde::serialize(records.back()));
  }
  std::vector<KeyStore::WriteOp> ops;
  // 写操作与运行状态逐组对应，便于区分部分成功。
  ops.reserve(states->size());
  // 用同一组下标关联任务标识、字节和稍后的写结果。
  for (size_t g = 0; g < states->size(); ++g) {
    // 表前缀隔离不同表，组 UUID 唯一标识本次分配。
    ops.push_back({.chunkId = makePendingChunkId(table, groups[g].pendingGroupId),
                   // 写请求借用本帧的编码结果，直到 KeyStore 返回。
                   .data = {reinterpret_cast<const uint8_t *>(bytes[g].data()), bytes[g].size()},
                   // 只允许新建，遇到已有任务不能覆盖其回收依据。
                   .failIfExists = true});
  }
  monitor::ScopedLatencyWriter lat(step_latency, tc.stepTag(BlobKvStepType::kPending));
  // 等待 SSD 逐项结果和实际 ETag，随后才决定哪些组允许写 HDD。
  auto created = co_await keyStore.batchWrite(table, ops, userInfo, deadline);
  StatusCodeCounts failures;
  // 即使整个派发失败也遍历所有组，逐项填完调用方结果。
  for (size_t g = 0; g < states->size(); ++g) {
    // 批次错误适用于所有组，否则逐项检查，KeyStore 已将冲突但返回目标 ETag 的重放识别为成功。
    Status status = created ? std::move(ops[g].result) : created.error();
    // 即使状态成功，缺少版本也无法对本次创建执行关闭条件写。
    if (status.isOK() && ops[g].resultEtag.empty()) {
      // 将缺失 ETag 视为数据异常，阻止该组继续写块。
      status = Status(StatusCode::kDataCorruption, "Allocation write returned no ETag");
    }
    // 只有确认创建且拿到版本的组才进入物理调度。
    if (status.isOK()) {
      // 同时保存记录与版本，关闭时无需再次读 SSD。
      (*states)[g].allocation = StoredAllocation{.record = std::move(records[g]), .etag = std::move(ops[g].resultEtag)};
      // 任务展平只选择这个阶段的组。
      (*states)[g].stage = WriteGroupStage::kAllocated;
    } else {
      // 统计实际失败码，包括本地发现的缺失版本。
      failures.add(status.code());
      // 将分配失败扩散到组内所有键，其他组仍可继续。
      abandonWriteGroup((*states)[g], status, *results);
    }
  }
  // 汇总分配失败，便于与后续写块和发布错误区分。
  failures.record(pending_write_failed);
}

// 按共享池可用量分轮填充物理块，用调用方提供的写函数获取每块终态。
template <typename WriteChunksFn>
CoTask<void> writeHddGroupChunks(ChunkBufAllocator &allocator,
                                 Uuid table,
                                 const KeyRecordBuildContext &ctx,
                                 std::span<const WriteGroupPlan> groups,
                                 const TableConfig &tableConfig,
                                 Deadline deadline,
                                 WriteChunksFn &&writeChunks,
                                 std::vector<WriteGroupRuntime> *states,
                                 std::vector<Result<PutRsp>> *results) {
  auto &tc = tagCache();
  // 按当前命名表的布局填充已经定好长度的块。
  const PackEngine packEngine(tableConfig);
  // 将调度任务的组号转换为可更新的整组状态。
  auto failGroup = [&](size_t groupIndex, const Status &status) {
    // 统一保留首次失败并回填受影响的所有逻辑键。
    abandonWriteGroup((*states)[groupIndex], status, *results);
  };

  // BufferRounds is the only physical-chunk scheduler. It greedily consumes
  // whatever buffers are available and advances over the single flattened job
  // sequence; packed jobs come first because planPack orders their groups first.
  // 固定可执行任务顺序，后续轮次按已处理前缀继续。
  auto jobs = flattenWriteChunkJobs(*states);
  // 只累计实际构造并交给写函数的块，写失败也计入。
  size_t chunksProduced = 0;
  // 每轮空手等待首个缓冲，再非阻塞领取额外缓冲，避免持有部分资源继续等待。
  auto rounds = co_await runBufferedRounds(
      allocator,
      deadline,
      jobs.size(),
      // 回调接管本轮缓冲，cursor 是尚未处理的首个任务下标。
      [&](size_t cursor, uint32_t round, std::vector<net::RDMABuf> bufs) -> CoTask<DispatchResult> {
        // 持有已封块的数据直到批量写返回。
        std::vector<PackedChunk> chunks;
        // 只记录真正参与本轮写入的任务，跳过项不会挤乱结果映射。
        std::vector<WriteChunkJob> chunkJobs;
        // 每个缓冲至多承载一个封块。
        chunks.reserve(bufs.size());
        // 给与封块一一对应的任务索引预留相同容量。
        chunkJobs.reserve(bufs.size());

        // 按实际领到的缓冲数消费连续任务，不越过本轮范围。
        for (size_t i = 0; i < bufs.size(); ++i) {
          // 将轮内位置换算成固定序列中的全局任务。
          const auto job = jobs[cursor + i];
          // 回到原写组以定位具体块计划。
          const auto &group = groups[job.groupIndex];
          // 取已确定 UUID、数据切片和尾部大小的物理计划。
          const auto &chunkPlan = group.chunks[job.chunkIndexInGroup];
          batch_buf_rounds.addSample(round);
          // 同组此前的填充或物理写可能已经失败。
          if ((*states)[job.groupIndex].stage == WriteGroupStage::kAbandoned) {
            // 保留该任务的游标位置，但不再构造无从发布的块。
            continue;
          }

          // 将原值片段复制进注册内存，计算校验码、补零并在计划末尾写入尾部。
          auto filled = packEngine.fillChunk(table, ctx.reqs, chunkPlan, ctx.batchUs, std::move(bufs[i]));
          // 缓冲不足或切片越界等错误会使整组无法完整发布。
          if (filled.hasError()) {
            // 记录组内所有请求的失败，已填入本轮队列的块仍可能发出。
            failGroup(job.groupIndex, filled.error());
            // 不把填充失败的块加入写队列。
            continue;
          }
          // 按有效数据统计，排除补零区与尾部。
          chunk_data_bytes.addSample(filled->usedDataBytes);
          chunk_num_blobs.addSample(filled->entries.size());
          // 转移封块及其缓冲所有权，保证异步写期间数据有效。
          chunks.push_back(std::move(*filled));
          // 同步追加任务位置，用于将写状态还原到所属组。
          chunkJobs.push_back(job);
        }

        // 全部任务被跳过或填充失败时无需调用存储层。
        if (!chunks.empty()) {
          // 按实际发给写函数的块数累计，不能直接采用领到的缓冲数。
          chunksProduced += chunks.size();
          std::vector<Status> statuses;
          {
            monitor::ScopedLatencyWriter lat(step_latency, tc.stepTag(BlobKvStepType::kHddWrite));
            // 等待整轮逐块状态返回后再释放封块占用的注册内存。
            statuses = co_await writeChunks(chunks);
          }
          StatusCodeCounts failures;
          // 按发送顺序消费结果，保证同一多片组依次登记成功块。
          for (size_t i = 0; i < chunks.size(); ++i) {
            // 使用过滤后的任务数组查找原组，不能直接使用 cursor 加下标。
            const auto job = chunkJobs[i];
            // 任意一片写失败都使整组失去发布条件。
            if (!statuses[i].isOK()) {
              // 物理错误按块统计，即便同组已有其他失败。
              failures.add(statuses[i].code());
              // 把这次写错误传给所属组，已放弃时保留首次原因。
              failGroup(job.groupIndex, statuses[i]);
              // 失败块不能写入成功列表。
              continue;
            }
            // 查出该块完成时所属组的最新状态。
            auto &state = (*states)[job.groupIndex];
            // 同轮其他块可能已使组失败，即使本块写入成功也不能恢复该组。
            if (state.stage == WriteGroupStage::kAbandoned) {
              // 跳过成功登记，已写数据仍由分配记录追踪。
              continue;
            }
            // 跨轮成功前缀应恰好到达当前块，不能跳过中间分片。
            assert(state.written.size() == job.chunkIndexInGroup);
            // 保存位置与校验信息，最后一片成功才转入可发布阶段。
            state.addWritten(std::move(chunks[i]));
          }
          // 汇总本轮存储写失败，填充错误已在本地处理。
          failures.record(hdd_write_failed);
        }
        // 各任务已成功或已由组状态接管错误，允许调度器推进整个前缀。
        co_return DispatchResult::resolved();
      });
  // 回调始终消化逐项错误，调度层不应再收到整轮未派发信号。
  XLOGF_IF(FATAL, rounds.notDispatchedError.has_value(), "write-group round cannot be not-dispatched");
  // 记录包括部分失败在内的实际封块数量。
  num_chunks_per_batch.addSample(chunksProduced);

  // 已处理前缀后的任务因未取得下一轮缓冲而没有发出。
  for (size_t j = rounds.resolvedPrefix; j < jobs.size(); ++j) {
    // 将未执行任务所属组标为超时，不能发布此前已写的部分分片。
    failGroup(jobs[j].groupIndex, deadlineExceeded("batchPut buffer allocation"));
  }
  // 按未调度块数计量资源不足，同一多片组可能贡献多个块。
  const size_t numTimedOut = jobs.size() - rounds.resolvedPrefix;
  // 全部任务处理完时不记录缓冲耗尽。
  if (numTimedOut > 0) {
    batch_buf_exhausted.addSample(numTimedOut);
  }
}

// 把空值或小值编码为单条 SSD 记录，省去分配和物理块写入。
std::string encodeInlineMetaChunk(const PutReq &req, uint64_t batchUs) {
  // 从无物理位置的记录开始，空值也沿用这条路径。
  KeyRecord record;
  // 保留用户标签，便于只读元数据的请求返回。
  record.tags = req.tags;
  // 记录时间与稍后的 LWW 比较值一致。
  record.createTimestampUs = batchUs;
  // 写入内联载荷字节数，读取时可从记录尾部分离数据。
  record.inlineSize = Varint32(static_cast<uint32_t>(req.size));
  // 编码时计算载荷校验码并将数据与记录一起发布。
  return encodeMetaChunk(std::move(record), std::span<const uint8_t>(req.data, req.size), /*computeCrc32c=*/true);
}

// 把整值读取和只需 SSD 的请求分开统计。
std::string_view readPayloadModeMetricName(ReadPayloadMode mode) {
  // 打开读取器使用的仅内联模式也归入元数据查询。
  return mode == ReadPayloadMode::kFullValues ? std::string_view("get") : std::string_view("get_meta");
}

// 在本地完成和异步完成的共同出口按最终结果结算 GET。
std::vector<Result<std::optional<GetRsp>>> finalizeBatchGet(Uuid tableId,
                                                            ReadPayloadMode mode,
                                                            SteadyClock::time_point startTime,
                                                            bool recordDataBytes,
                                                            std::vector<Result<std::optional<GetRsp>>> &&results) {
  // 沿用准备时的表和读取模式归集同一次操作。
  const auto getTag = tableMetricTag(tableId, readPayloadModeMetricName(mode));
  // 元数据响应虽然带逻辑大小，却没有返回对应载荷。
  if (recordDataBytes) {
    // 累加实际命中的逻辑字节，包括读入调用方缓冲的值。
    data_bytes.addSample(returnedValueBytes(results), getTag);
  }
  // Recorded here, so a prepared batch dropped without finishing reports no latency or failures.
  // 按重读后的最终状态记录失败，已恢复的缺块不再计错。
  countFailedBlobs(results, getTag);
  // 从准备开始计算总耗时，覆盖外部申请输出空间的时间。
  overall_latency.addSample(SteadyClock::now() - startTime, getTag);
  // 移交按输入排列的结果数组，准备对象不再持有它。
  return std::move(results);
}

}  // namespace

// ═══════════════════════════════════════════════════════════════════════════════
// batchPut — outer: plan once, then execute the plan incrementally with a
// cursor. Each round waits for one buffer, greedily takes more available
// buffers, and fills/writes that prefix before continuing with the suffix.
// ═══════════════════════════════════════════════════════════════════════════════

// 为未单独提供表布局的调用方复用默认写路径。
CoTask<std::vector<Result<PutRsp>>> Client::batchPut(Uuid table,
                                                     std::span<const PutReq> reqs,
                                                     bool overwrite,
                                                     std::optional<uint64_t> timeout_us) {
  // 保留覆盖策略和微秒超时，直接转交带配置的重载。
  return batchPut(table, reqs, overwrite, timeout_us, tableConfig_);
}

// 将一次批量 PUT 拆成规划、物理写入、逐键发布和旧引用提示。
CoTask<std::vector<Result<PutRsp>>> Client::batchPut(Uuid table,
                                                     std::span<const PutReq> reqs,
                                                     bool overwrite,
                                                     std::optional<uint64_t> timeout_us,
                                                     const TableConfig &tableConfig) {
  auto &tc = tagCache();
  // 按业务表标记本次 PUT，失败早退也归入同一接口。
  const auto putTag = tableMetricTag(table, "put");
  // 作用域计时覆盖所有返回路径以及最后的维护提示写入。
  monitor::ScopedLatencyWriter latTotal(overall_latency, putTag);
  num_ops.addSample(1, putTag);
  // 输入规模在去重和逐键校验前统计。
  batch_size.addSample(reqs.size(), putTag);
  num_blobs.addSample(reqs.size(), putTag);

  // 把默认值和上限折算成同一个截止点，资源等待和存储重试共用。
  auto deadline = Deadline::fromTimeout(config_.resolveTimeout(timeout_us));
  // 按原始下标预留结果，未完成的项不能被误认为写入成功。
  std::vector<Result<PutRsp>> results(reqs.size(), makeError(StatusCode::kNotImplemented));

  // 先验证表 UUID 和原始条数，避免对无效批次执行打包。
  if (rejectInvalidBatch(results, table, reqs.size(), config_.max_batch_put_count())) {
    // 前置校验已填好所有错误，按输入项数结算失败。
    countFailedBlobs(results, putTag);
    // 此时没有任何分配或数据写入。
    co_return results;
  }
  // 合法空批次无需生成时间戳或计划。
  if (reqs.empty()) {
    // 原样返回空结果数组。
    co_return results;
  }

  // 本次汇总使用同一份批次字节上限。
  const auto maxBatchPutBytes = config_.max_batch_put_bytes();
  // 先按全部输入计算工作量，后续被同键覆盖的值也计入。
  auto totalDataBytes = batchBytesWithinLimit(results, "batchPut", maxBatchPutBytes, reqs.size(), [&](uint64_t i) {
    // 取用户声明的逻辑长度，无需访问实际数据。
    return reqs[i].size;
  });
  // 空可选值代表超限，累计值为零仍可写入空值。
  if (!totalDataBytes) {
    // 统计已由字节检查填入的整批错误。
    countFailedBlobs(results, putTag);
    // 超限时连 SSD 内联记录也不发布。
    co_return results;
  }

  // 在规划前固定本批 UTC 时间，后续即使比并发写更晚发出也沿用原时间戳仲裁。
  const auto batchTimestamp = UtcTime(UtcClock::now());

  // Record per-blob data sizes
  // 在分类前观察每个用户值的原始大小。
  for (const auto &req : reqs) {
    blob_data_size.addSample(req.size);
  }
  // Plan once (pure CPU, no buffers). planPack is the single authority for
  // validation and the zero/large/normal split: rejected requests get their
  // terminal error immediately, while zero-size and large values are routed to
  // their dedicated buckets rather than treated as errors.
  // 用局部作用域隔离规划阶段的耗时，计划保留到异步执行结束。
  PackPlan plan = [&] {
    monitor::ScopedLatencyWriter lat(step_latency, tc.stepTag(BlobKvStepType::kPack));
    // 按表限制校验最后一次同键请求，分出拒绝项、内联项、合包组和多片组。
    PackPlan packed = PackEngine(tableConfig).planPack(table, reqs, config_.adaptive_chunk_size());
    // 依据当前放置策略选定最终块 UUID，确保分配、实际写入和键记录指向同一块。
    chunkStore_->assignChunkUuids(table, packed.writeGroups);
    // 把含最终标识的计划交给后续执行阶段。
    return packed;
  }();
  // 只回填被规划器拒绝的项，其余键可以独立执行。
  for (auto &rej : plan.rejected) {
    // 按原请求下标保留键长、值大小或编码预算等具体错误。
    results[rej.reqIndex] = makeError(std::move(rej.status));
  }
  // 状态已移入结果，后续只需有效计划和重复键映射。
  plan.rejected.clear();

  // 收集条件替换成功后旧值可能失去引用的位置。
  RemoveRefHints hints;
  // 等所有写组完成发布和关闭尝试，内联值也参加同一批仲裁。
  co_await executeWriteGroups(table,
                              reqs,
                              plan.writeGroups,
                              plan.inlineIndices,
                              overwrite,
                              results,
                              batchTimestamp,
                              deadline,
                              hints,
                              tableConfig);

  // 等待旧引用提示写入尝试结束，已过期时直接丢弃提示，写提示失败也不改变逐键结果。
  co_await writeRemoveRefHints(*keyStore_, table, std::move(hints.records), makeUserInfo(), deadline);

  // Earlier occurrences share the last occurrence's success or failure; only the latter was written.
  // 按规划器记录的映射回填同键的所有早期位置。
  for (const auto &[earlier, last] : plan.superseded) {
    // 复制末次结果而不移走它，多个早期请求可能共用同一结果。
    results[earlier] = results[last];
  }

  // 待重复键回填后再计数，保持统计与调用方看到的逐项结果一致。
  countFailedBlobs(results, putTag);

  // 把完整结果交给库层转换为逐项 PutResult。
  co_return results;
}

// ═══════════════════════════════════════════════════════════════════════════════
// executeWriteGroups — one pipeline for packed and multipart write groups
// ═══════════════════════════════════════════════════════════════════════════════

// 协调共享块和多片值的写入，分别跟踪用户应答与物理引用是否成立。
CoTask<void> Client::executeWriteGroups(Uuid table,
                                        std::span<const PutReq> reqs,
                                        std::span<const WriteGroupPlan> groups,
                                        std::span<const size_t> inlineIndices,
                                        bool overwrite,
                                        std::vector<Result<PutRsp>> &results,
                                        UtcTime batchTimestamp,
                                        Deadline deadline,
                                        RemoveRefHints &hints,
                                        const TableConfig &tableConfig) {
  // 没有物理组也没有内联项时，所有待处理结果都已在规划阶段确定。
  if (groups.empty() && inlineIndices.empty()) {
    num_chunks_per_batch.addSample(0);
    // 无需创建分配记录或调用发布协议。
    co_return;
  }

  // 各阶段共用同一份进程用户身份。
  const auto userInfo = makeUserInfo();
  // Match ChunkStore's actual write route, not the table's creation version.
  // 固定构造分配记录、块尾部和键记录所需的上下文。
  const KeyRecordBuildContext keyRecordContext{
      // 计划中只保留下标，实际数据和标签仍从原请求取出。
      .reqs = reqs,
      // 持久化当前 ChunkStore 对应的 HDD 链表编号。
      .tableId = tableConfig_.chunk_chain_table_id(),
      // 使用运行时写版本，避免扩容后仍记录命名表创建时的旧版本。
      .tableVersion = tableConfig_.chunk_chain_table_version(),
      // 将批次 UTC 时间统一换为记录和仲裁使用的微秒数。
      .batchUs = static_cast<uint64_t>(batchTimestamp.toMicroseconds()),
  };

  // 每个物理组维护独立进度，内联项不需要分配状态。
  std::vector<WriteGroupRuntime> states;
  // 一次预留组数，后续任务通过固定下标访问状态。
  states.reserve(groups.size());
  // 按原计划顺序建立运行状态，保持组号一致。
  for (const auto &group : groups) {
    // 运行状态借用计划，同时预留成功块列表。
    states.emplace_back(group);
  }

  // 纯内联批次跳过 SSD 分配和 HDD 写入，仍要继续发布。
  if (states.empty()) {
    num_chunks_per_batch.addSample(0);
  } else {
    // 先确认每组的 SSD 分配版本，失败组不会进入物理任务序列。
    co_await allocatePendingGroups(*keyStore_, table, keyRecordContext, groups, userInfo, deadline, &states, &results);
    if (testAbortBeforeStep_ == BlobKvStepType::kHddWrite) [[unlikely]] {
      XLOGF(WARN, "executeWriteGroups: TEST abort before HDD write (simulated crash)");
      num_chunks_per_batch.addSample(0);
      co_return;
    }
    // 使用共享池分轮写完已登记的块，等待结束后才能判断哪些组完整。
    co_await writeHddGroupChunks(
        *allocator_,
        table,
        keyRecordContext,
        groups,
        tableConfig,
        deadline,
        // 把批次身份、表和原截止点带入每轮实际写操作。
        [&](const std::vector<PackedChunk> &chunks) { return writeHddChunks(table, chunks, userInfo, deadline); },
        &states,
        &results);
  }

  if (testAbortBeforeStep_ == BlobKvStepType::kPublish) [[unlikely]] {
    XLOGF(WARN, "executeWriteGroups: TEST abort before publication (simulated crash)");
    co_return;
  }

  // An abandoned group publishes nothing. A written group's requests stay uncertain until LWW arbitration settles
  // their KeyRecords.
  // 默认为未知，防止把未收到确定答复的键误标成可回收。
  std::vector<Publication> publication(reqs.size(), Publication::kUncertain);
  // 暂存所有可参与仲裁的序列化记录，包含两种存储形式。
  std::vector<KeyRecordToPublish> toPublish;
  // 逻辑键数不超过输入数，多片不会产生多次发布。
  toPublish.reserve(reqs.size());
  // 检查每个组的物理终态，决定是否生成键记录。
  for (const auto &state : states) {
    // 只有全部分片确认写入才允许对外建立引用。
    if (state.stage == WriteGroupStage::kWritten) {
      // 合包按键展开，多片则合成一条带完整位置列表的记录。
      state.appendKeyRecordsToPublish(keyRecordContext, toPublish);
      // 留待仲裁后判断发布状态，不能在此标记为未发布。
      continue;
    }
    // 未写完整的组不会进入发布队列，逐块标明其引用结果。
    for (const auto &chunk : state.plan->chunks) {
      // 同一多片请求可能出现多次，各片都确定没有通过本次发布建立引用。
      for (const auto &entry : chunk.entries) publication[entry.reqIndex] = Publication::kUnpublished;
    }
  }
  // 将空值和内联值加入同一仲裁队列，保持相同时间规则。
  for (const size_t index : inlineIndices) {
    // 把载荷随记录编码，保留原始下标供发布后回填。
    toPublish.push_back({.reqIndex = index, .bytes = encodeInlineMetaChunk(reqs[index], keyRecordContext.batchUs)});
  }
  // 若全部物理组均失败且无内联值，仍需继续尝试关闭已登记的分配。
  if (!toPublish.empty()) {
    // 等待 SSD 逐键仲裁，竞争失败、跳过和结果未知需要分别处理。
    auto published = co_await publishKeyRecords(*keyStore_,
                                                table,
                                                tableConfig,
                                                reqs,
                                                toPublish,
                                                overwrite,
                                                keyRecordContext.batchUs,
                                                userInfo,
                                                deadline,
                                                hints);
    // 只计算本批实际建立新记录的逻辑字节。
    uint64_t publishedBytes = 0;
    // 逐项读取仲裁结论，先保存维护所需的发布状态再移动错误。
    for (size_t i = 0; i < toPublish.size(); ++i) {
      // Every outcome is certain: a skip or rejection leaves the value unpublished. An error leaves it uncertain.
      // 协议报错时统一保留未知状态，即使错误发生在派发前也不据此关闭整组。
      if (!published[i]) continue;
      // 将发布队列位置还原为逻辑请求下标。
      const auto reqIndex = toPublish[i].reqIndex;
      // 只有新建或覆盖才记为已发布，成功跳过和明确拒绝都在关闭记录中标为未发布。
      const bool wrote = lwwWroteRecord(*published[i]);
      // 将确定结论写入按原请求索引的数组，供各组构造关闭记录。
      publication[reqIndex] = wrote ? Publication::kPublished : Publication::kUnpublished;
      // 仅实际发布的值计入写入量，多片按整值算一次。
      if (wrote) publishedBytes += reqs[reqIndex].size;
    }
    // 有物理组时保留零字节样本，纯内联批次仅在发布非空载荷时采样。
    if (!states.empty() || publishedBytes > 0) {
      data_bytes.addSample(publishedBytes, tableMetricTag(table, "put"));
    }
    // 将协议结论转换为用户结果，后续关闭失败不改动这些结果。
    settlePutResults(toPublish, published, results);
  }

  // 内联值没有关联的物理分配记录。
  if (states.empty()) {
    // 纯 SSD 路径至此完成，外层仍会发送旧引用提示。
    co_return;
  }

  if (testAbortBeforeStep_ == BlobKvStepType::kClose) [[unlikely]] {
    XLOGF(WARN, "executeWriteGroups: TEST abort before closure (unclosed PENDING)");
    co_return;
  }

  // 以创建时的 ETag 尝试关闭结论确定的组，未确定的交由维护端复查。
  co_await closeAllocations(*keyStore_,
                            table,
                            states,
                            publication,
                            // 限制关闭记录携带的条目长度数，超出时维护端可另读尾部。
                            config_.allocation_entry_lengths_max_entries(),
                            userInfo,
                            deadline);
}

// ═══════════════════════════════════════════════════════════════════════════════
// Step 4: Write sealed chunks to HDD at their planned lengths (per-chunk granularity)
// ═══════════════════════════════════════════════════════════════════════════════

// 把本轮封块转换为等序的 Blob 写操作，返回每块独立的完成状态。
CoTask<std::vector<Status>> Client::writeHddChunks(Uuid table,
                                                   std::span<const PackedChunk> chunks,
                                                   const flat::UserInfo &userInfo,
                                                   Deadline deadline) {
  std::vector<ChunkStore::WriteOp> ops;
  // 每个封块恰好对应一个底层写操作。
  ops.reserve(chunks.size());
  // 按本轮填充顺序构造操作，保证返回状态与任务数组一一对应。
  for (auto &chunk : chunks) {
    // Physical length was decided at plan time and carried through the packed
    // artifact (PhysicalChunkPlan -> PackedChunk.chunkSize). Never re-read config here:
    // each Blob contains data + zero gap + TailRecord footer at its planned tail.
    // 取规划阶段已确定的物理长度，包含数据、零填充和尾部。
    uint32_t chunkSize = static_cast<uint32_t>(chunk.chunkSize);
    // 用分配记录中相同的 UUID 构造物理写目标。
    ops.push_back(ChunkStore::WriteOp{.chunkUuid = chunk.chunkUuid,
                                      // 保持注册缓冲有效直到异步写完成。
                                      .buf = chunk.buf,
                                      // 从块首发出整个封块，尾部不能按有效数据长度截断。
                                      .dataLen = chunkSize,
                                      // 底层声明的块长与本次发送长度一致。
                                      .chunkSize = chunkSize,
                                      .result = Status::OK});
  }

  // ChunkStore 按缓存链表映射各块，等待 Blob 客户端回填逐项状态。
  auto batchResult = co_await chunkStore_->batchWrite(table, ops, userInfo, deadline);
  // 顶层错误无法提供可用的逐块完成结果。
  if (batchResult.hasError()) {
    // 将批次错误扩展到每个封块，调度器仍可按原下标收尾。
    co_return std::vector<Status>(ops.size(), batchResult.error());
  }

  // Return per-op Status directly from the underlying layer
  std::vector<Status> statuses;
  // 为全部操作保留状态位置，包括单独失败的写。
  statuses.reserve(ops.size());
  // 派发成功仍需逐块检查底层返回值。
  for (auto &op : ops) {
    // 转移具体状态，保留不同块之间的成败差异。
    statuses.push_back(std::move(op.result));
  }

  // 交回等长数组，由写组决定能否继续发布。
  co_return statuses;
}

// ═══════════════════════════════════════════════════════════════════════════════
// Per-key chain resolution for reads (online expansion support)
// ═══════════════════════════════════════════════════════════════════════════════

// 按每个分片持久化的历史链表版本还原 HDD 目标链。
std::vector<Result<flat::ChainId>> Client::batchResolveChainIds(Uuid table, std::span<const ReadPartPlan> reads) const {
  // 输出规模取物理片数，同一个键可能占多个位置。
  size_t n = reads.size();
  // 为每片预留结果，分组处理后仍能恢复输入顺序。
  std::vector<Result<flat::ChainId>> out(n, makeError(StatusCode::kNotImplemented));

  // Use the latest auto-refreshed snapshot: mgmtd chain table versions are
  // append-only and immutable, so it covers every version a writer could have
  // persisted, including ones added after this Client started. Held for the
  // whole call because groups borrow its chain vectors.
  // 持有当前快照供各组借用链数组，缺少历史版本时本次调用不会主动刷新路由重试。
  const auto routing = chunkStore_->mgmtdClient().getRoutingInfo();
  // 管理客户端尚无路由或缺少原始快照时无法解释任何版本。
  if (!routing || !routing->raw()) {
    // 为所有分片标记路由不可用，避免误用启动时的写链。
    std::fill(out.begin(), out.end(), makeError(StorageClientCode::kRoutingError, "HDD routing info not available"));
    // 无路由时直接交回逐片错误。
    return out;
  }

  // 复用写入时同一映射算法，历史版本只改变参与映射的链集合。
  auto &mapper = chunkStore_->chainMapper();

  // Group reads by (tableId, tableVersion) so we look up each chain table once
  // and batch-hash all chunkIds that belong to it in a single mapToIndices call.
  // In steady state (no expansion in progress), all reads share one group.
  // 同一编号的不同版本可能包含不同链，必须联合分组。
  struct ChainTableKey {
    // 来源为键记录中的 HDD 链表编号。
    flat::ChainTableId tableId;
    // 记录创建时选用的固定版本，不能自动跟随最新版本。
    flat::ChainTableVersion tableVer;
    // 两个字段都相同才可共享链数组。
    bool operator==(const ChainTableKey &o) const = default;
  };
  // 为按编号和版本查找的临时分组提供散列。
  struct ChainTableKeyHash {
    // 混合两个字段，实际相等性仍由联合键判断。
    size_t operator()(const ChainTableKey &k) const { return folly::hash::hash_combine(k.tableId, k.tableVer); }
  };
  // 保存同一历史版本的链集合以及需要映射的分片位置。
  struct Group {
    // 借用路由快照中的非空链列表，不复制整个链表。
    const std::vector<flat::ChainId> *chains;
    // 保留分片在原数组中的位置，用于散列后回填。
    std::vector<size_t> indices;
  };
  // 映射表只在本次解析期间存活，下一批会重新获取快照。
  folly::F14FastMap<ChainTableKey, Group, ChainTableKeyHash> groups;

  // 遍历物理分片，将读同一版本的块合并处理。
  for (size_t i = 0; i < n; i++) {
    // 直接从分片计划取版本，避免用当前写版本替代旧路由。
    ChainTableKey ctKey{reads[i].tableId, reads[i].tableVersion};

    // 检查本批是否已经解析过该链表。
    auto it = groups.find(ctKey);
    // 首次遇到这个组合时再查原始路由。
    if (it == groups.end()) {
      // Rejects version 0, which getChainTable would treat as "latest".
      // 查找明确的历史版本，零版本、缺表和空链列表都会被拒绝。
      const auto *chainTable =
          ChunkStore::findHistoricalChainTable(routing->raw().get(), ctKey.tableId, ctKey.tableVer);
      // 无法确定原写链时不能猜测新位置。
      if (!chainTable) {
        // 在此分片的错误中保留缺失的编号和版本。
        out[i] = makeError(StorageClientCode::kRoutingError,
                           fmt::format("HDD chain table not found: id={} ver={}", ctKey.tableId, ctKey.tableVer));
        // 跳过无效分片，其他版本仍可解析。
        continue;
      }
      // 只缓存已验证的链数组地址，组内下标随后追加。
      it = groups.emplace(ctKey, Group{&chainTable->chains, {}}).first;
    }
    // 保留输入位置，即使多个分片访问相同块也分别返回链号。
    it->second.indices.push_back(i);
  }

  // Batch mapToIndices per group.
  // 每个历史版本独立调用一次映射器，使用各自的链数。
  for (auto &[_, grp] : groups) {
    std::vector<ChunkId> groupChunkIds;
    // 为该版本下的块标识预留连续空间。
    groupChunkIds.reserve(grp.indices.size());
    // 按组内保存的原始顺序收集物理标识。
    for (auto idx : grp.indices) {
      // 使用包含表和块 UUID 的完整数据块标识，与写路径保持一致。
      groupChunkIds.push_back(reads[idx].dataChunkId);
    }
    // 每个物理标识对应一个组内链下标。
    std::vector<size_t> hashIndices(grp.indices.size());
    // 按历史链数计算下标，扩容不会改变旧块的映射范围。
    mapper->mapToIndices(table, groupChunkIds, grp.chains->size(), hashIndices);
    // 将组内计算结果散回原分片数组。
    for (size_t j = 0; j < grp.indices.size(); j++) {
      // 先由散列下标取真实链号，再用原位置回填结果。
      out[grp.indices[j]] = (*grp.chains)[hashIndices[j]];
    }
  }

  // 返回顺序与读取计划相同，调用方据此淘汰路由失败的整值。
  return out;
}

// ═══════════════════════════════════════════════════════════════════════════════
// executeReadRound — materialize, dispatch, and commit one HDD scratch round
// ═══════════════════════════════════════════════════════════════════════════════

// 接管本轮读缓冲，在释放之前将成功片段转移到各请求的逻辑输出。
CoTask<void> Client::executeReadRound(Uuid table,
                                      std::span<const ReadPartPlan> readParts,
                                      std::span<const ReadBinPlan> binPlans,
                                      std::vector<net::RDMABuf> bufs,
                                      std::vector<ReadRequestRuntime> &requests,
                                      std::vector<Result<std::optional<GetRsp>>> &results,
                                      Deadline deadline) {
  // 核对分箱边界和下标，跳过已失败项，并为仍需读取的请求准备目标空间。
  auto roundResult = ReadRound::create(readParts, binPlans, std::move(bufs), requests, results);
  // 计划与缓冲不匹配等内部错误使本轮无法构造合法操作。
  if (roundResult.hasError()) [[unlikely]] {
    XLOGF(CRITICAL, "failed to materialize BlobKV read round: {}", roundResult.error());
    // 这里覆盖整个结果数组，不能继续信任原计划的对应关系。
    failBatch(results, roundResult.error());
    // 不向 HDD 提交无法验证边界的操作。
    co_return;
  }
  // 让本地轮次对象持有注册缓冲，直至读完并复制结果。
  auto round = std::move(roundResult.value());
  // 当前箱内请求可能都已在先前轮次失败。
  if (round.empty()) {
    // 没有有效操作时直接释放本轮资源。
    co_return;
  }

  // Execute batch read with RDMA buffers
  // 为本轮物理读取提供进程用户身份。
  auto userInfo = makeUserInfo();
  // 等待 ChunkStore 检查逐项读取长度并返回片段校验码，期间保持临时区有效。
  auto batchResult = co_await chunkStore_->batchReadBuf(table, round.ops(), round.scratchBuffers(), userInfo, deadline);
  // 未派发时缓冲中没有可提交的读结果。
  if (batchResult.isNotDispatched()) {
    // 将派发错误写入本轮涉及且尚未失败的请求，保留已有错误。
    const auto failed = round.failAll(readParts, batchResult.error(), results);
    // 按物理操作数统计这次失败，多个操作可能属于同一键。
    hdd_read_failed.addSample(failed, statusCodeTag(batchResult.error().code()));
    // 跳过复制，避免读取尚未填充的注册内存。
    co_return;
  }

  // 提交成功片段时按逻辑偏移复制并保存 CRC，同时逐项返回失败码。
  for (auto code : round.commit(readParts, requests, results)) {
    // 只统计本轮实际失败的操作，不把同键其他片段重复计错。
    hdd_read_failed.addSample(1, statusCodeTag(code));
  }

  // 已提交的字节归跨轮输出持有，本轮临时缓冲可以归还。
  co_return;
}

// ═══════════════════════════════════════════════════════════════════════════════
// batchGet — read flow
// ═══════════════════════════════════════════════════════════════════════════════

// 按输入下标绑定调用方提供的整值目标，内联值和 HDD 值共用此入口。
void PreparedBatchGet::setOutputBuffer(size_t index, std::span<uint8_t> output) {
  // 根据 SSD 解码结果确定实际需要接收的逻辑字节数。
  const uint64_t expectedSize = valueSize(index);
  // 无待取值、下标越界或已有错误时都无需绑定。
  if (expectedSize == 0) {
    // 保持原响应或错误不变，空值也不会被改判为失败。
    return;
  }
  // 要求目标长度精确匹配，不能只读前缀或留下未填充尾部。
  if (output.size() != expectedSize) {
    // 解除旧目标并释放暂存的内联源数据，防止后续继续填入。
    readBatch_.requests[index].releaseOutput();
    // 将长度不符限定在当前请求，并报告实际和所需字节数。
    results_[index] =
        makeError(StatusCode::kInvalidArg,
                  fmt::format("batchGet output buffer holds {} bytes, value has {}", output.size(), expectedSize));
    // 失败项不再接收本次传入的缓冲。
    return;
  }
  // 只借用目标内存，调用方须保持可写直到完成阶段返回。
  readBatch_.requests[index].attachOutput(output);
}

// 将调用方分配失败转换成单键错误，其他键仍能正常完成。
void PreparedBatchGet::failOutputAllocation(size_t index) {
  // 只接受仍有非空载荷待接收的请求。
  if (valueSize(index) == 0) {
    // 无需分配时不覆盖先前的未命中或错误。
    return;
  }
  // 放弃目标及可能持有的内联字节，避免再尝试取值。
  readBatch_.requests[index].releaseOutput();
  // 记录内存错误，后续物理规划会过滤该键的所有分片。
  results_[index] = makeError(StorageClientCode::kMemoryError, "batchGet value buffer allocation failed");
}

// 未提供命名表配置时按客户端默认布局读取。
CoTask<std::vector<Result<std::optional<GetRsp>>>> Client::batchGet(Uuid table,
                                                                    std::span<const GetReq> reqs,
                                                                    bool metaOnly,
                                                                    std::optional<uint64_t> timeout_us) {
  // 将表、键列表、载荷选择和超时原样转发。
  return batchGet(table, reqs, metaOnly, timeout_us, tableConfig_);
}

// 为无需自行分配目标的调用方串联查询与取值。
CoTask<std::vector<Result<std::optional<GetRsp>>>> Client::batchGet(Uuid table,
                                                                    std::span<const GetReq> reqs,
                                                                    bool metaOnly,
                                                                    std::optional<uint64_t> timeout_us,
                                                                    const TableConfig &tableConfig) {
  // 先等 SSD 计划就绪再消费准备对象，默认由客户端持有结果字节。
  co_return co_await finishBatchGet(co_await prepareBatchGet(table, reqs, metaOnly, timeout_us, tableConfig));
}

// 把外部的布尔选项转换为内部载荷模式，给调用方留出绑定内存的间隔。
CoTask<PreparedBatchGet> Client::prepareBatchGet(Uuid table,
                                                 std::span<const GetReq> reqs,
                                                 bool metaOnly,
                                                 std::optional<uint64_t> timeout_us,
                                                 const TableConfig &tableConfig) {
  // 复用与打开读取器相同的准备流程。
  return prepareBatchGetImpl(table,
                             reqs,
                             // 真值只查元数据，假值需要内联或 HDD 上的完整载荷。
                             metaOnly ? ReadPayloadMode::kMetadataOnly : ReadPayloadMode::kFullValues,
                             timeout_us,
                             tableConfig);
}

// 查询键记录并封装完成阶段需要的状态，此处不提交 HDD 数据读。
CoTask<PreparedBatchGet> Client::prepareBatchGetImpl(Uuid table,
                                                     std::span<const GetReq> reqs,
                                                     ReadPayloadMode mode,
                                                     std::optional<uint64_t> timeout_us,
                                                     const TableConfig &tableConfig) {
  // 用一个对象跨越准备和完成两次调用，错误也通过其中的结果数组交付。
  PreparedBatchGet prepared;
  // 保存表身份，后续取值无需再次由调用方提供。
  prepared.tableId_ = table;
  // 保留载荷模式，供本地完成判断和统计分类使用。
  prepared.mode_ = mode;
  // 在读取 SSD 前启动总耗时计时。
  prepared.startTime_ = SteadyClock::now();
  // 只创建一次截止点，等待外部分配后不会重置。
  prepared.deadline_ = Deadline::fromTimeout(config_.resolveTimeout(timeout_us));

  // 按表和读取模式标记此次查询，打开读取器归入元数据类。
  const auto getTag = tableMetricTag(table, readPayloadModeMetricName(mode));
  num_ops.addSample(1, getTag);
  // 在过滤非法键之前记录原始请求规模。
  batch_size.addSample(reqs.size(), getTag);
  num_blobs.addSample(reqs.size(), getTag);

  // 空批次不需要查询 SSD，也没有待分配的结果槽。
  if (reqs.empty()) {
    // 返回可由本地路径完成的空准备对象。
    co_return prepared;
  }

  // Initialized as not exists, however, all elements should be filled
  // by logics below.
  // 每项先表示成功未命中，后续由解码或实际取值写入命中和错误。
  prepared.results_.resize(reqs.size(), std::optional<GetRsp>(std::nullopt));

  // 根据是否要完整读取值选择不同的请求数量预算。
  const uint64_t maxCount =
      mode == ReadPayloadMode::kFullValues ? config_.max_batch_get_count() : config_.max_batch_get_meta_count();
  // 无效表或条数超限时，公共检查已经为全部槽写入错误。
  if (rejectInvalidBatch(prepared.results_, table, reqs.size(), maxCount)) {
    // 保留错误数组交给统一完成路径，避免重复查询。
    co_return prepared;
  }

  // 在本次时限内读取有效键，按模式规划待复制的内联值和物理分片。
  auto readBatch = co_await lookupKeyRecords(table,
                                             reqs,
                                             mode,
                                             tableConfig,
                                             // 整值模式以此限制所有命中值合计的输出空间。
                                             config_.max_batch_get_bytes(),
                                             prepared.results_,
                                             prepared.deadline_);
  // 批次错误已在查询阶段回填，只有成功时才接管读取计划。
  if (readBatch) {
    // 首次查询发现缺键或墓碑时单独统计正常未命中。
    if (readBatch->numNotFound > 0) {
      num_not_found.addSample(readBatch->numNotFound, getTag);
    }
    // 移入跨轮状态及暂存字节，后续即使原 SSD 结果销毁仍可取值。
    prepared.readBatch_ = std::move(*readBatch);
    // 只有可能因 HDD 缺块而重查键的批次需要保存原查询条件。
    if (prepared.hasHddReads()) {
      // 借用命名表配置，重读时按相同规则验证新记录。
      prepared.tableConfig_ = &tableConfig;
      // 复制包含键字符串的请求，避免外部数组在两次调用之间失效。
      prepared.reqs_.assign(reqs.begin(), reqs.end());
    }
  }
  // 交给库层查询各项长度、绑定目标或直接完成。
  co_return prepared;
}

// 尝试在当前线程完成全部 SSD 可满足的请求，避免额外调度。
std::optional<std::vector<Result<std::optional<GetRsp>>>> Client::tryCompleteBatchGetLocally(
    PreparedBatchGet *prepared) {
  // 接口要求传入仍可消费的准备对象。
  assert(prepared != nullptr);
  // 此处只看原计划，即使所有外置值后来都分配失败，也要进入异步路径过滤失败项。
  if (prepared->hasHddReads()) {
    // 不移动任何字段，调用者可以继续把同一对象交给 finishBatchGet。
    return std::nullopt;
  }
  // 若计划包含内联值，按配置校验并复制到已绑定或自有目标，错误逐键写回。
  const bool materialized =
      prepared->readBatch_.materializeInlineValues(config_.verify_read_crc(), &prepared->results_);
  // 只有整值查询且本批含内联读取时才在本地结算载荷字节。
  const bool recordDataBytes = prepared->mode_ == ReadPayloadMode::kFullValues && materialized;
  // 消费结果并记录从准备开始的耗时，返回外层有值表示整批已完成。
  return finalizeBatchGet(prepared->tableId_,
                          prepared->mode_,
                          prepared->startTime_,
                          recordDataBytes,
                          std::move(prepared->results_));
}

// 按值接管准备状态，完成物理读取和可能的一次缺块复查。
CoTask<std::vector<Result<std::optional<GetRsp>>>> Client::finishBatchGet(PreparedBatchGet prepared) {
  // 先尝试同线程收尾，纯元数据、空值及纯内联批次无需访问 HDD。
  if (auto local = tryCompleteBatchGetLocally(&prepared); local.has_value()) {
    // 本地路径已经结算统计，直接移交结果以免重复计数。
    co_return std::move(*local);
  }
  if (testBeforeGetHddRead_) [[unlikely]] {
    testBeforeGetHddRead_();
  }
  // 内联复制不检查时限，HDD 缓冲等待和读派发仍沿用准备时的截止点。
  co_await fetchValues(prepared.tableId_, prepared.readBatch_, prepared.results_, prepared.deadline_);
  // A Blob reclaimed after its KeyRecord was read.
  // 仅重查有物理位置且结果为 kChunkNotFound 的键，多片读先记下的其他错误会阻止重查。
  if (auto missing = requestsToReread(prepared.readBatch_, prepared.results_); !missing.empty()) {
    // 准备阶段已为含物理分片的批次保存表配置。
    assert(prepared.tableConfig_ != nullptr);
    // 对缺块子集重查 SSD，按版本决定改读新值、返回未命中或报告损坏。
    co_await rereadRequests(prepared.tableId_,
                            prepared.reqs_,
                            missing,
                            prepared.readBatch_,
                            *prepared.tableConfig_,
                            prepared.results_,
                            prepared.deadline_);
  }
  // 以重读后的最终数组结算字节、错误和延迟，再交还调用方。
  co_return finalizeBatchGet(prepared.tableId_,
                             prepared.mode_,
                             prepared.startTime_,
                             /*recordDataBytes=*/true,
                             std::move(prepared.results_));
}

// ═══════════════════════════════════════════════════════════════════════════════
// lookupKeyRecords / fetchValues / rereadRequests — the steps of batchGet
// ═══════════════════════════════════════════════════════════════════════════════

// 将有效键压缩成 SSD 查询批次，再按原下标生成逻辑请求和物理计划。
CoTryTask<ReadBatchRuntime> Client::lookupKeyRecords(Uuid table,
                                                     std::span<const GetReq> reqs,
                                                     ReadPayloadMode mode,
                                                     const TableConfig &tableConfig,
                                                     uint64_t maxLogicalBytes,
                                                     std::vector<Result<std::optional<GetRsp>>> &results,
                                                     Deadline deadline) {
  // Only valid keys reach the SSD; invalid ones already hold their errors.
  // 按表的字节上限检查键长，非法键就地报错，合法键保留下标映射。
  auto metaBatch = MetaReadBatch::build(table, reqs, tableConfig.max_key_len(), results);
  // 暂存 SSD 返回的数据和 ETag，规划时可转移其中的内联字节。
  std::vector<KeyStore::ReadResult> metaResults;
  // 全部键都无效时跳过 SSD，仍由规划器建立对齐的请求状态。
  if (!metaBatch.empty()) {
    monitor::ScopedLatencyWriter lat(step_latency, tagCache().stepTag(BlobKvStepType::kSsdRead));
    // 在剩余预算内按 MetaChunk 标识批量读取键记录。
    auto read = co_await keyStore_->batchRead(table, metaBatch.chunkIds(), makeUserInfo(), deadline);
    // 顶层失败没有逐键结果，只能向本次提交的有效键传播。
    if (read.hasError()) {
      // 失败数量按实际参加查询的键数计算。
      ssd_read_failed.addSample(metaBatch.size(), statusCodeTag(read.error().code()));
      // 遍历压缩批次，避开已经因键长失败的输入位置。
      for (size_t j = 0; j < metaBatch.size(); j++) {
        // 用原下标填回公共读错误，避免覆盖未提交项。
        results[metaBatch.requestIndex(j)] = makeError(read.error());
      }
      // 同时向准备或重读流程报告整批查询失败。
      co_return makeError(std::move(read.error()));
    }
    // 接管逐项结果，包含未命中、存储错误和命中记录。
    metaResults = std::move(*read);
  }
  // 校验位置和逻辑大小，按读取模式区分立即应答、内联暂存和物理分片。
  auto prepared = prepareReadBatch(metaBatch, metaResults, table, mode, tableConfig, maxLogicalBytes, results);
  // 总逻辑长度超限或内部数组不匹配时无法使用部分计划。
  if (prepared.hasError()) {
    // 整批规划错误覆盖全部结果，禁止继续消费部分成功项。
    failBatch(results, prepared.error());
    // 让调用方区分无有效计划和成功但无需读取数据的计划。
    co_return makeError(std::move(prepared.error()));
  }
  // 移交请求状态与物理片段，后续无需继续持有 SSD 返回数组。
  co_return std::move(*prepared);
}

// 把整值或范围读的物理片段按目标位置排序并在有限注册内存中分轮执行。
CoTask<void> Client::readPhysicalParts(Uuid table,
                                       ReadBatchRuntime &batch,
                                       std::vector<Result<std::optional<GetRsp>>> &results,
                                       Deadline deadline) {
  // 原地过滤和重排物理列表，逻辑请求数组保持输入顺序。
  auto &readParts = batch.parts;
  // 跨轮输出按请求下标共享，物理排序不会改变逻辑归属。
  auto &requests = batch.requests;
  // A request that already holds an error keeps it: drop its parts before routing can overwrite the error.
  // 先去掉目标分配等阶段已失败的请求，避免路由错误覆盖原始原因。
  eraseFailedParts(readParts, results);

  // Resolve routing in place, then remove every physical part belonging to a
  // request that failed routing. This prevents dead slots from reaching bins.
  {
    // 对剩余片段按历史版本批量解析目标链。
    auto chainIdResults = batchResolveChainIds(table, readParts);
    // 路由结果与排序前的物理列表一一对应。
    for (size_t i = 0; i < readParts.size(); ++i) {
      // 任一分片无法定位，所属请求就不能交付完整数据。
      if (chainIdResults[i].hasError()) {
        // 将该片的路由错误回填到逻辑请求，而非物理下标。
        results[readParts[i].requestIndex] = makeError(std::move(chainIdResults[i].error()));
      } else {
        // 为可定位片段写入链号，供排序和构造读操作使用。
        readParts[i].chainId = *chainIdResults[i];
      }
    }
  }
  // 再次按请求过滤，丢弃路由失败键中其余已经定位成功的片段。
  eraseFailedParts(readParts, results);
  // 外置片段全部被过滤后无需申请读缓冲，内联值和空值仍可成功。
  if (readParts.empty()) {
    // 保留逐项错误直接返回给上层收尾。
    co_return;
  }

  // 按链号、块标识和块内偏移聚集读取，重组仍使用各片逻辑偏移。
  sortReadPartsByLocality(readParts);

  // 分箱器只需要排序后的长度序列，位置仍保存在原片段中。
  std::vector<uint32_t> sortedLengths;
  // 每个剩余分片提供一个长度，索引必须与重排后的列表一致。
  sortedLengths.reserve(readParts.size());
  // 按新物理顺序提取长度，不能再按原始请求顺序分箱。
  for (const auto &part : readParts) {
    // 使用分片实际读取字节数，范围读取可能只覆盖块的一部分。
    sortedLengths.push_back(part.length);
  }
  // 按池中单个注册缓冲容量布置各片的临时偏移，一个箱对应一个缓冲。
  auto bins = planReadBins(std::span<const uint32_t>(sortedLengths), allocator_->bufSize());

  // Covers the buffered HDD read rounds; a re-read records its own sample.
  monitor::ScopedLatencyWriter lat(step_latency, tagCache().stepTag(BlobKvStepType::kHddRead));
  // 调度单位为箱，每轮只在未持有缓冲时等待第一个可用缓冲。
  auto roundResult = co_await runBufferedRounds(
      *allocator_,
      deadline,
      bins.size(),
      // 回调按未完成的首箱下标和本轮实际领取数量确定范围。
      [&](size_t cursor, uint32_t round, std::vector<net::RDMABuf> bufs) -> CoTask<DispatchResult> {
        // 借用连续的分箱计划，外层数组在整个异步循环期间有效。
        std::span<const ReadBinPlan> roundBins(bins.data() + cursor, bufs.size());
        // 每个获分配的箱记录一次所在轮次，和箱内片数无关。
        for (size_t i = 0; i < roundBins.size(); ++i) {
          batch_buf_rounds.addSample(round);
        }
        // 等待临时数据提交到逻辑目标后再进入下一轮。
        co_await executeReadRound(table, readParts, roundBins, std::move(bufs), requests, results, deadline);
        // 读错误已转成逐项终态，仍然推进本轮覆盖的所有箱。
        co_return DispatchResult::resolved();
      });
  // 回调总会结算已领取的箱，调度器不应收到整轮未派发结果。
  XLOGF_IF(FATAL, roundResult.notDispatchedError.has_value(), "batchGet round cannot be not-dispatched");

  // Preserve the first physical error for multipart requests. A later part that
  // never obtained a buffer must not overwrite an earlier HDD/routing error.
  // 只遍历截止前未拿到缓冲的后缀，已完成箱不再处理。
  for (size_t b = roundResult.resolvedPrefix; b < bins.size(); ++b) {
    // 同一箱可能容纳多个请求的片段，每个都需要确定终态。
    for (const auto &slot : bins[b].slots) {
      // 经排序后的物理下标找到原逻辑键的结果槽。
      const size_t requestIndex = readParts[slot.readIndex].requestIndex;
      // 之前的片段可能已经报告缺块等更具体的原因。
      if (results[requestIndex].hasError()) {
        // 保留首次物理错误，避免掩盖需要重查键记录的缺块信号。
        continue;
      }
      // 尚无错误但缺少任一片段时，整值以缓冲等待超时结束。
      results[requestIndex] = makeError(deadlineExceeded("batchGet buffer allocation"));
    }
  }
  // 按未执行箱数统计资源缺口，与涉及的逻辑键数可能不同。
  const size_t numTimedOut = bins.size() - roundResult.resolvedPrefix;
  // 全部箱已处理时不产生缓冲耗尽样本。
  if (numTimedOut > 0) {
    batch_buf_exhausted.addSample(numTimedOut);
  }
}

// 逐键组装内联和外置值，只有成功响应才能确认目标缓冲中的整值可用。
CoTask<void> Client::fetchValues(Uuid table,
                                 ReadBatchRuntime &batch,
                                 std::vector<Result<std::optional<GetRsp>>> &results,
                                 Deadline deadline) {
  // 先校验并复制 SSD 内联字节，释放暂存源数据后再申请 HDD 缓冲。
  batch.materializeInlineValues(config_.verify_read_crc(), &results);
  // 重查后可能只剩内联或空值，此时无需物理访问。
  if (!batch.parts.empty()) {
    // 等待所有可调度片段完成，未执行的片段也已得到超时结果。
    co_await readPhysicalParts(table, batch, results, deadline);
  }

  // 取回按输入排列的请求状态，物理分片可能已经重新排序。
  auto &requests = batch.requests;
  // 逐键完成整值校验和输出移交，不按物理完成先后返回。
  for (size_t i = 0; i < requests.size(); ++i) {
    // 同一请求的所有片段共享目标和按逻辑片号排列的 CRC。
    auto &request = requests[i];
    // 无外部位置的项已由查询或内联阶段决定结果。
    if (request.meta.locations.empty()) {
      // 跳过这些项，避免覆盖已生成的响应或未命中。
      continue;
    }
    // 仅在所有片段成功且启用校验时比较整值 CRC。
    if (!results[i].hasError() && config_.verify_read_crc()) {
      // 按逻辑片序结合各片长度合并 CRC，物理读顺序不参与计算。
      const auto actual = request.computeCombinedCrc32c();
      // 与 SSD 保存的整值校验码不一致说明不能交付当前输出。
      if (actual != request.meta.crc32) {
        // 记录数据损坏及两份校验值，交给下方统一释放失败目标。
        results[i] = makeError(StatusCode::kDataCorruption,
                               fmt::format("BlobKV logical value CRC32C mismatch: actual={:08x}, expected={:08x}",
                                           actual,
                                           request.meta.crc32));
      }
    }
    // 物理错误和整值校验错误都使整份输出失效。
    if (results[i].hasError()) {
      // 释放自有内存并保留 ETag 供复查，外部缓冲只解除绑定，已复制的片段不会回滚。
      request.releaseOutput();  // A failed value holds no memory, e.g. while a re-read reads its replacement.
      // 失败项不能再构造成功响应。
      continue;
    }
    // 移出元数据及自有字节，外部目标则由响应标志说明数据去向。
    results[i] = std::optional<GetRsp>(std::move(request).intoResponse());
  }
}

// Re-read the KeyRecords of `indices` once and compare revisions with the first read.
// 对首次读到缺块的键复查一次，避免把并发替换后的正常回收误判为损坏。
CoTask<void> Client::rereadRequests(Uuid table,
                                    std::span<const GetReq> reqs,
                                    std::span<const size_t> indices,
                                    const ReadBatchRuntime &first,
                                    const TableConfig &tableConfig,
                                    std::vector<Result<std::optional<GetRsp>>> &results,
                                    Deadline deadline) {
  // 为缺块子集构造紧凑请求数组，不重读已成功的键。
  std::vector<GetReq> rereadReqs;
  // 只为选中的原始下标预留空间。
  rereadReqs.reserve(indices.size());
  // 按给定下标次序复制，之后用同一映射还原结果。
  for (const auto i : indices) {
    // 取准备阶段保存的键，避免依赖原调用方数组的生命周期。
    rereadReqs.push_back(reqs[i]);
  }

  // New values share the GET's byte limit with the values already read. A re-read that fails or does not fit as a
  // whole decides nothing: each request keeps its missing-Blob error.
  // 重新读取当前字节上限，扣除首轮成功项的逻辑长度，包括写入外部缓冲的值。
  const uint64_t maxBytes = config_.max_batch_get_bytes(), returnedBytes = returnedValueBytes(results);
  // 在独立数组中暂存重查结果，整批规划失败时不污染首次错误。
  std::vector<Result<std::optional<GetRsp>>> reread(indices.size(), std::optional<GetRsp>(std::nullopt));
  // 用原表规则和原截止点再次查键，按完整值模式构建新的读取计划。
  auto plan = co_await lookupKeyRecords(table,
                                        rereadReqs,
                                        ReadPayloadMode::kFullValues,
                                        tableConfig,
                                        // 已用额度达到或超过上限时只允许零新增字节，避免无符号减法下溢。
                                        maxBytes > returnedBytes ? maxBytes - returnedBytes : 0,
                                        reread,
                                        deadline);
  // 先检查重查子批次的总长度再比较 ETag，仍指向缺块的旧值也会占用这次预算。
  if (!plan) {
    // 查询整批失败或总量超限时，连已查到墓碑的项也保留首次缺块错误。
    co_return;
  }
  const auto getTag = tableMetricTag(table, "get");
  // 重查发现墓碑或键消失时按正常未命中计数。
  if (plan->numNotFound > 0) {
    num_not_found.addSample(plan->numNotFound, getTag);
  }

  // 分别统计可读的新值、已删除的键和仍引用缺块的旧版本。
  size_t changed = 0, tombstones = 0, unchanged = 0;
  // 对齐子批次下标与首次请求下标，逐键判断是否需要再读数据。
  for (size_t k = 0; k < indices.size(); ++k) {
    // 用原下标取首次版本，失败释放输出时仍保留了 ETag。
    const auto &before = first.requests[indices[k]];
    // 新计划按缺块子集排列，不能再用原批次下标访问。
    const auto &after = plan->requests[k];
    // 单键解码或查询失败时无法判定该键是否已经变化。
    if (reread[k].hasError()) {
      // 用首次缺块错误替换复查错误，保留原始故障信号。
      reread[k] = results[indices[k]];  // This key's re-read failed: keep its missing-Blob error.
    // 仍有物理位置且版本未变，说明当前记录仍指向缺失数据。
    } else if (!after.meta.locations.empty() && after.etag == before.etag) {
      // 单独统计确认未被替换的悬空引用。
      ++unchanged;  // The current KeyRecord still points at the missing data.
      // 将缺块升级为数据损坏，后续取值阶段会过滤该键。
      reread[k] = makeError(StatusCode::kDataCorruption, "BlobKV KeyRecord references a missing Blob");
    // 已得到空值响应或仍有内联、外置载荷待取，均表示存在替代值。
    } else if (reread[k]->has_value() || after.hasPendingValue()) {
      // 新计划未绑定原输出缓冲，替代值按新长度使用自有空间。
      ++changed;  // A new value: answered already (zero length) or materialized/read below.
    } else {
      // 没有新响应也无待取载荷，保留空可选值表示键已不存在。
      ++tombstones;  // A tombstone or removed record: the key no longer exists.
    }
  }
  // 将三种已判明的版本变化分别归类，复查错误不计入其中。
  const std::pair<std::string_view, size_t> outcomes[] = {{"changed", changed},
                                                          {"tombstone", tombstones},
                                                          {"unchanged", unchanged}};
  // 按复查结论分别汇总本批键数。
  for (const auto &[outcome, n] : outcomes) {
    // 跳过本批没有出现的分类。
    if (n) {
      get_reread.addSample(n, getTag.newTagSet(monitor::TagKey::kIo, std::string(outcome)));
    }
  }
  // Read the new values once (fetchValues skips requests holding an error). A Blob missing again keeps its error.
  // 替代值只取一次，取值超时、校验失败或再次缺块都直接返回这次错误。
  co_await fetchValues(table, *plan, reread, deadline);
  // 逐项恢复原下标，未参与复查的请求保持原结果。
  for (size_t k = 0; k < indices.size(); ++k) {
    // 将最终响应或错误移回原批次，调用方仍按原键顺序消费。
    results[indices[k]] = std::move(reread[k]);
  }
}

// ═══════════════════════════════════════════════════════════════════════════════
// batchDelete — timestamp LWW tombstone publication.
// HDD data remains for reference-based reclamation; the tombstone prevents
// older foreground PUTs from resurrecting the key.
// ═══════════════════════════════════════════════════════════════════════════════

// 使用默认布局发布删除墓碑，物理数据留给引用回收流程。
CoTask<std::vector<Result<DeleteRsp>>> Client::batchDelete(Uuid table,
                                                           std::span<const DeleteReq> reqs,
                                                           std::optional<uint64_t> timeout_us) {
  // 将原始请求和超时传给带表配置的删除接口。
  return batchDelete(table, reqs, timeout_us, tableConfig_);
}

// 为每个合法键执行带时间戳的条件删除，分别报告是否替换了活值。
CoTask<std::vector<Result<DeleteRsp>>> Client::batchDelete(Uuid table,
                                                           std::span<const DeleteReq> reqs,
                                                           std::optional<uint64_t> timeout_us,
                                                           const TableConfig &tableConfig) {
  auto &tc = tagCache();
  // 按表区分删除操作，和写入、读取使用独立统计。
  const auto delTag = tableMetricTag(table, "delete");
  // 计时覆盖仲裁及尾部的旧引用提示写入。
  monitor::ScopedLatencyWriter latTotal(overall_latency, delTag);
  num_ops.addSample(1, delTag);
  // 记录原始条数，之后才剔除超长键。
  batch_size.addSample(reqs.size(), delTag);
  num_blobs.addSample(reqs.size(), delTag);

  // 删除仲裁和提示写入共用一次解析出的截止时间。
  auto deadline = Deadline::fromTimeout(config_.resolveTimeout(timeout_us));

  // 无请求时不必校验表前缀或构造墓碑。
  if (reqs.empty()) {
    // 空结果与空输入保持相同长度。
    co_return std::vector<Result<DeleteRsp>>{};
  }

  // 预留逐键应答，后续用原始下标填入错误或 found 标志。
  std::vector<Result<DeleteRsp>> results(reqs.size(), DeleteRsp{});
  // 读旧版本和条件写墓碑使用同一用户身份。
  auto userInfo = makeUserInfo();

  // 删除只做公共表身份检查，此处没有传入请求条数上限。
  if (rejectInvalidBatch(results, table, reqs.size(), std::nullopt)) {
    // 统计表身份无效导致的全部错误。
    countFailedBlobs(results, delTag);
    // 无效表不能构造键标识，直接返回。
    co_return results;
  }

  // 固定本批删除时间，冲突重试仍以这个时间和现有记录竞争。
  const uint64_t deleteTimestampUs = UtcTime(UtcClock::now()).toMicroseconds();
  // 所有合法键复用同一份不含数据位置的记录。
  KeyRecord tombstone;
  // 显式标记删除，查询才能区分墓碑与合法的零字节值。
  tombstone.tombstone = true;
  // 持久化仲裁时间，防止更早的写请求重新建立旧值。
  tombstone.createTimestampUs = deleteTimestampUs;
  // 墓碑内容与键无关，只编码一次并持有到所有条件写结束。
  auto serialized = serde::serialize(tombstone);

  // 仅收集通过键长检查的仲裁输入。
  std::vector<LWWWriteEntry> entries;
  // 保存压缩后条目与原请求之间的映射，避免结果错位。
  std::vector<size_t> entryToReq;
  // 按全部键都有效的上界预留写条目。
  entries.reserve(reqs.size());
  // 为每个可能的写条目预留一个原始下标。
  entryToReq.reserve(reqs.size());
  // 命名表可能放宽过键长，按该表字节上限校验。
  const uint32_t maxKeyLen = tableConfig.max_key_len();
  // 逐个检查输入键，单项非法不阻止其他键删除。
  for (size_t i = 0; i < reqs.size(); i++) {
    // 长度超过表限制时不能构造该键的删除操作。
    if (auto v = validateKey(reqs[i].key, maxKeyLen); v.hasError()) [[unlikely]] {
      // 将具体校验错误留在原槽位。
      results[i] = makeError(std::move(v.error()));
      // 不向仲裁数组和索引数组追加非法键。
      continue;
    }
    // DELETE 不合并重复键，每个合法输入都参与仲裁并单独报告是否替换了活值。
    entries.push_back(LWWWriteEntry{
        // 定位与 PUT 和 GET 共用的 SSD 键记录。
        .chunkId = makeMetaChunkId(table, reqs[i].key),
        // 各条目借用同一份序列化墓碑，异步执行期间字符串保持有效。
        .data = std::span<const uint8_t>(reinterpret_cast<const uint8_t *>(serialized.data()), serialized.size()),
        // 比较使用的时间戳必须和墓碑中持久化的时间相同。
        .timestampUs = deleteTimestampUs,
    });
    // 与仲裁条目同步保存原请求下标。
    entryToReq.push_back(i);
  }

  // 只收集确认替换后产生的旧引用，供维护端复查。
  RemoveRefHints hints;
  {
    monitor::ScopedLatencyWriter lat(step_latency, tc.stepTag(BlobKvStepType::kDelete));
    // 删除先读现有记录，缺键时条件新建墓碑，已有旧版本时按 ETag 替换。
    auto deleted = co_await executeLWWProtocol(*keyStore_,
                                               table,
                                               tableConfig,
                                               entries,
                                               // 删除遇到时间不早于自己的活值会被拒绝，遇到这样的墓碑则跳过。
                                               LWWWritePolicy::kDelete,
                                               userInfo,
                                               deadline,
                                               hints);
    // 按有效条目遍历仲裁结果，非法键保留先前的错误。
    for (size_t j = 0; j < entries.size(); ++j) {
      // 确定的拒绝由协议映射为状态码，执行错误直接透传。
      auto status = deleted[j] ? lwwStatus(*deleted[j]) : std::move(deleted[j].error());
      // 竞争失败或存储错误不能当作普通未命中。
      if (!status.isOK()) {
        // 将错误还原到原请求位置，避免误报删除成功。
        results[entryToReq[j]] = makeError(std::move(status));
      } else {
        // 只有确实用墓碑覆盖了活值才算找到，首次建墓碑或跳过均为假。
        const bool found = *deleted[j] == LWWOutcome::kOverwrittenValue;
        // 分开记录删除活值和成功但无活值被替换的次数。
        (found ? num_deleted : num_delete_not_found).addSample(1, delTag);
        // 库层将该标志直接交给删除调用方。
        results[entryToReq[j]] = DeleteRsp{.found = found};
      }
    }
  }

  // 尽力批量登记旧块引用变化，失败不回滚墓碑，也不直接删除 HDD 数据。
  co_await writeRemoveRefHints(*keyStore_, table, std::move(hints.records), userInfo, deadline);

  // Count failed blobs
  // 逐项统计输入错误、仲裁拒绝和底层执行失败。
  countFailedBlobs(results, delTag);

  // 返回按原输入排列的删除结果，物理回收可能尚未发生。
  co_return results;
}

}  // namespace hf3fs::blob_kv
