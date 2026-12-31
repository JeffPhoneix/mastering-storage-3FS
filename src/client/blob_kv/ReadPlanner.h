#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "client/blob_kv/BlobKVConfig.h"
#include "client/blob_kv/BlobKVTypes.h"
#include "client/blob_kv/KeyStore.h"
#include "common/utils/Result.h"

namespace hf3fs::blob_kv {

// 按原请求顺序保存错误、成功未命中或命中响应，准备阶段也用空可选值占位。
using GetResults = std::vector<Result<std::optional<GetRsp>>>;

// 读取模式决定元数据返回后保留哪些字节，以及是否安排数据块读取。
/// Controls which value payloads are retained or planned after reading SSD MetaChunks.
///
/// Mode          | SSD Inline Payload | HDD Data Parts   | maxLogicalBytes | Metric Tag & Count Limit
/// --------------+--------------------+------------------+-----------------+-------------------------------------
/// kMetadataOnly | discard            | skip             | skip            | "get_meta", max_batch_get_meta_count
/// kInlineOnly   | retain & verify    | skip (meta only) | skip            | "get_meta", max_batch_get_meta_count
/// kFullValues   | retain & verify    | plan & fetch     | enforce         | "get",      max_batch_get_count
///
/// Typical callers:
///   - `batchGet(metaOnly=true)`  -> `kMetadataOnly`
///   - `Client::openBlob`         -> `kInlineOnly` (reads HDD slices on demand in `BlobReader::readNext` /
///                                   `readRanges`; must not be capped by `max_batch_get_bytes` or double-count
///                                   `data_bytes`)
///   - `batchGet(metaOnly=false)` -> `kFullValues`
enum class ReadPayloadMode : uint8_t {
  // 只交付记录、版本和逻辑长度，供版本探测等无需载荷的调用使用。
  kMetadataOnly,
  // 打开读器时保留内联值，外置数据等实际请求范围确定后再读。
  kInlineOnly,
  // 普通取值需累计整批逻辑字节，并为外置值规划物理片段。
  kFullValues,
};

// 将已验证的持久化记录与据此计算的长度一起交给规划器。
struct ValidatedKeyRecord {
  // 保留对象属性和位置顺序，内联载荷仍在原元数据块中。
  KeyRecord record;
  // 对象逻辑字节数，空值和墓碑都可为零，需另看删除标记。
  uint64_t logicalSize;
};

// 前台读、表统计和压缩整理共用记录解码及表级容量校验。
// Shared by foreground reads and inline metadata scans.
Result<ValidatedKeyRecord> decodeKeyRecord(std::string_view bytes, const TableConfig &config);

// 过滤非法键后，紧凑的元数据读批次仍能映射回原请求。
/// Validated requests ready for the SSD metadata read. The parallel arrays
/// preserve the mapping to the caller's request order while exposing a
/// contiguous ChunkId span to KeyStore.
class MetaReadBatch {
 public:
  // 根据表标识和合法键生成块号，超长键的错误直接写回原槽位。
  static MetaReadBatch build(Uuid table, std::span<const GetReq> reqs, uint32_t maxKeyLen, GetResults &results);

  // 提供给键存储批量读的连续块号视图，生命周期依附本批次。
  std::span<const ChunkId> chunkIds() const { return metaChunkIds_; }
  // 把紧凑返回数组的下标换回调用方请求号。
  size_t requestIndex(size_t index) const { return requestIndices_[index]; }
  // 用有效键数核对存储返回的结果条数。
  size_t size() const { return requestIndices_.size(); }
  // 全部键都被过滤时可省去整次元数据读。
  bool empty() const { return requestIndices_.empty(); }

 private:
  // 仅为通过校验的键保存元数据块号，顺序与送读顺序相同。
  std::vector<ChunkId> metaChunkIds_;
  // 与块号逐项配对，值为过滤前在原请求数组中的下标。
  std::vector<size_t> requestIndices_;
};

// 一个物理片段同时描述从哪个块取字节以及在逻辑输出中放到哪里。
/// One validated physical slice in a logical read request. Routing is
/// filled after metadata preparation and before locality sorting/bin planning.
struct ReadPartPlan {
  // 指向本批次共享同一输出和错误状态的请求槽位。
  size_t requestIndex;  // index into the original requests/results
  // 请求内从零开始的逻辑序号，物理排序后仍据此合并校验值。
  size_t partIndex;     // 0-based logical slice index into ReadRequestRuntime::partCrc32cs
  // 请求切片与该位置相交的字节数，也是期望的物理返回长度。
  uint32_t length;
  // 相对本次请求输出首字节的偏移，切片读时已扣除对象内起点。
  uint64_t logicalOffset;
  // 由对象表标识和位置中的块标识构成，参与目标链映射。
  ChunkId dataChunkId;
  // 记录写入时使用的链表编号，区别于对象所属表的标识。
  flat::ChainTableId tableId;
  // 指定历史链表版本，路由时不能直接改用扩容后的最新版本。
  flat::ChainTableVersion tableVersion;
  // 规划时留空，由批量路由在排序和派发前填入。
  flat::ChainId chainId{};
  // 相对物理块起点的字节偏移，已计入切片跳过的前缀。
  uint32_t chunkOffset;
};

// 统一管理外借和自有两种输出，使各轮提交都写入同一逻辑地址空间。
/// Destination buffer for one logical value read: either caller-provided (via `attach`, e.g. slice reads
/// or Python pre-allocated `PyBytes`) or lazily heap-allocated on demand (via `ensureAllocated`).
/// Move-only so `span_` never dangles into a copied `owned_`.
class ReadOutputBuffer {
 public:
  // 初始没有挂接目标，首次需要写入时才申请内存。
  ReadOutputBuffer() = default;
  // 禁止复制，防止复制出的视图仍指向原对象的存储。
  ReadOutputBuffer(const ReadOutputBuffer &) = delete;
  // 禁止赋值复制，以免自有内存与写入地址分属不同实例。
  ReadOutputBuffer &operator=(const ReadOutputBuffer &) = delete;
  // 随请求移动时一并转移向量存储和指向它的视图。
  ReadOutputBuffer(ReadOutputBuffer &&) noexcept = default;
  // 接管另一输出的存储、视图及外借标记。
  ReadOutputBuffer &operator=(ReadOutputBuffer &&) noexcept = default;

  // 只借用调用方提供的可写区域，调用方须保持它有效直到读完。
  void attach(std::span<uint8_t> callerOutput) noexcept {
    // 后续提交统一从这个视图确定写入基址。
    span_ = callerOutput;
    // 即使视图为空也能区分已挂接和等待分配两种状态。
    attached_ = true;
  }

  // 返回现有目标，未挂接且尚无存储时才按逻辑字节数分配。
  /// Lazily allocate `owned_` (uninitialized, `size` bytes) when no caller buffer is attached.
  std::span<uint8_t> ensureAllocated(uint64_t size);

  // 放弃失败请求的输出，只回收自己持有的内存。
  void release() noexcept {
    // 先撤销写入视图，避免继续引用即将释放的存储。
    span_ = {};
    // 清除外借状态，使后续分配判断与空视图一致。
    attached_ = false;
    // 交换空向量以立即归还容量，无需等整个批次析构。
    std::vector<uint8_t>{}.swap(owned_);
  }

  // 提交物理片段时通过此视图访问完整逻辑输出。
  [[nodiscard]] std::span<uint8_t> span() const noexcept { return span_; }
  // 响应据此说明数据是否已经写入调用方缓冲区。
  [[nodiscard]] bool isAttached() const noexcept { return attached_; }
  // 只把自有字节移给响应，保留外借标记供后续查询。
  [[nodiscard]] std::vector<uint8_t> takeOwned() noexcept {
    // 存储转交后本对象不能再通过旧视图写入。
    span_ = {};
    // 外借路径下自有向量通常为空，实际载荷已在调用方手中。
    return std::move(owned_);
  }

 private:
  // 当前可写区域可指向外部内存或下方自有向量。
  std::span<uint8_t> span_;
  // 未提供外部目标时持有跨轮拼装的逻辑字节。
  std::vector<uint8_t> owned_;
  // 标记写入目标是否由调用方提供，初始允许按需分配。
  bool attached_ = false;
};

// 单个逻辑请求跨越元数据准备、目标挂接及多轮数据提交保存的状态。
/// Per-request read state bridging the two-phase `prepareBatchGet` -> `finishBatchGet` boundary:
///
///   Phase 1 (prepare)                  Between phases (optional)        Phase 2 (finish)
///   ─────────────────                  ─────────────────────────        ────────────────
///   HDD:    plan parts + partCrc32cs ─┐                               ┌─ commitPart() into destination
///                                     ├─ caller may attachOutput() ──▶│
///   Inline: move MetaChunk bytes ─────┘  (e.g. Python PyBytes)        └─ materializeInlineValue() into destination
///           into inlineMetaChunk                                         (verify CRC, 1 memcpy, free inlineMetaChunk)
///
/// Keeping `destination` (write sink) separate from `inlineMetaChunk` (SSD read source) lets callers
/// attach a target buffer between phases so both HDD and inline reads copy payload bytes at most once.
struct ReadRequestRuntime {
  // 每个物理片段预留一项，按逻辑次序组合时需要长度和校验值。
  struct PartCrc32c {
    // 规划时写入片段字节数，合并时用于推进已有前缀的校验值。
    uint32_t length = 0;
    // 成功提交后才填入实读校验值，零本身不能证明读已完成。
    uint32_t crc32c = 0;
  };

  // 整值读保留记录供完成或复查使用，读器切片直接从快照规划，不在此复制记录。
  KeyRecord meta;
  // 元数据读取时的修订标识，复查时据此判断引用是否已变更。
  ETag etag;  // Revision of the KeyRecord read, so a missing Blob can be told apart from a replaced value.
  // 整值请求记录对象大小，读器拆分的子请求只记录本段输出长度。
  uint64_t logicalSize = 0;

  // 内联复制和分片拼装共用的目标，可跨多轮临时缓冲区存活。
  // Destination for the assembled value (caller-attached buffer or lazily allocated vector).
  ReadOutputBuffer destination;

  // 外置值按逻辑顺序预留校验槽，物理完成顺序不影响合并。
  // Source-tier state (mutually exclusive: HDD reads use `partCrc32cs`, inline reads use `inlineMetaChunk`).
  std::vector<PartCrc32c> partCrc32cs;
  // 暂存完整元数据块，等调用方选定目标后再复制尾部内联载荷。
  // Raw SSD MetaChunk bytes moved zero-copy from KeyStore::ReadResult when `meta.isInlineValue()`.
  // `decodeMetaChunkRecord` guarantees the inline payload occupies the trailing `logicalSize` bytes.
  std::vector<uint8_t> inlineMetaChunk;

  // 根据记录标记识别内联来源，无需依赖源向量当前是否已释放。
  bool hasInlineValue() const noexcept { return meta.isInlineValue(); }
  // 供 valueSize 和缺块复查识别待取值的记录，是否已读完须另看结果槽。
  bool hasPendingValue() const noexcept { return !meta.locations.empty() || hasInlineValue(); }

  // 绑定长度与本请求完全一致的目标，避免另行保存一份载荷。
  /// Read into the caller's `callerOutput` (exactly `logicalSize` bytes) instead of allocating an owned vector.
  void attachOutput(std::span<uint8_t> callerOutput);

  // 创建读轮次时确保输出可写，重复调用不会清空前轮成果。
  /// Lazily allocate the cross-round logical output if no caller buffer is attached.
  void ensureOutputBuffer();

  // 失败后解除输出绑定并释放保留的内联源，便于随后复查版本。
  /// Free the destination buffer and any retained inline MetaChunk buffer of a request that failed.
  void releaseOutput();

  // 从临时内存复制成功片段并填入它对应的逻辑校验槽。
  /// Commit one successful physical read and its CRC32C from round scratch into its logical
  /// range in `destination`.
  void commitPart(const ReadPartPlan &part, const uint8_t *scratchData, uint32_t scratchCrc32c);

  // 按开关校验完整内联载荷，再把字节交给目标并释放源块。
  /// Verify CRC32C when requested, copy an inline value once from `inlineMetaChunk` into `destination`,
  /// and release `inlineMetaChunk`.
  Result<Void> materializeInlineValue(bool verifyCrc);

  // 消费请求状态生成响应，外部目标通过标志告知结果接收方。
  /// Move this request's assembled metadata and payload into a `GetRsp`.
  GetRsp intoResponse() &&;

  // 全部片段成功后按逻辑顺序计算本次请求的拼接校验值。
  /// Combine `partCrc32cs` in logical `partIndex` order (`0 .. K - 1`).
  uint32_t computeCombinedCrc32c() const;
};

// 一批逻辑请求共享一张可按物理局部性重排的片段表。
/// Cross-round state for one batchGet after metadata preparation.
struct ReadBatchRuntime {
  // 每个原请求保留固定位置，即使键非法或未命中也不压缩。
  // Dense array aligned with the original batch: requests[i] belongs to
  // reqs[i]/results[i] and owns that request's logical output assembly.
  std::vector<ReadRequestRuntime> requests;

  // 汇集各请求的物理工作，排序时请求状态本身保持原位。
  // Flat physical-read worklist. Each part references its logical owner above
  // through part.requestIndex; one request may therefore own multiple parts.
  std::vector<ReadPartPlan> parts;

  // 统计准备阶段发现的元数据块缺失及墓碑，供客户端记录未命中数。
  size_t numNotFound = 0;       // SSD metadata misses observed during preparation.
  // 标记本批是否保留了内联源，纯外置批次可跳过逐项检查。
  bool hasInlineReads = false;  // True when at least one request holds an inline value to materialize.

  // 返回是否进入内联处理路径，各键成功与否须查看结果数组。
  /// Materialize any pending SSD-inline values into their destinations and populate `*results`.
  /// No-op returning false when `!hasInlineReads`.
  bool materializeInlineValues(bool verifyCrc, GetResults *results);
};

// 将紧凑的元数据结果展开为原序请求及物理计划，整批错误由调用方分发。
/// Convert SSD metadata results into the flat physical-part plan consumed by
/// routing and HDD dispatch. A returned error is batch-wide (the values exceed
/// maxLogicalBytes, or an internal result-count mismatch); per-request decode
/// and validation errors are written to results.
Result<ReadBatchRuntime> prepareReadBatch(const MetaReadBatch &metaBatch,
                                          std::span<KeyStore::ReadResult> metaResults,
                                          Uuid table,
                                          ReadPayloadMode mode,
                                          const TableConfig &tableConfig,
                                          uint64_t maxLogicalBytes,
                                          GetResults &results);

// 在路由前后剔除失败请求的全部片段，避免继续占用读槽位。
/// Drop the parts of requests that already hold an error, so later steps neither read them nor overwrite the error.
void eraseFailedParts(std::vector<ReadPartPlan> &parts, const GetResults &results);

// 按命中响应的逻辑长度统计成功字节，供完成阶段计量和缺块复查计算剩余额度。
/// Total logical bytes of found values in `results`.
uint64_t returnedValueBytes(const GetResults &results);

// 普通批量读只对结果为缺块的外置请求复查一次，替代值再缺块也不递归重查。
/// Requests whose planned value failed with a missing Blob (kChunkNotFound): reclamation may have removed it after
/// the KeyRecord was read, so a re-read of the KeyRecord decides the result.
std::vector<size_t> requestsToReread(const ReadBatchRuntime &batch, const GetResults &results);

// 装箱前按链、块号和块内偏移排序，同链片段仍可能因缓冲区不足分轮派发。
/// Reorder physical parts by HDD locality so reads hitting the same node/chunk
/// are adjacent. Sort key is (chainId, dataChunkId, chunkOffset):
///   - same chainId  → one batched RPC to that HDD node;
///   - same dataChunkId → reads within the same 16MiB extent;
///   - ascending chunkOffset → sequential disk access (prefetch-friendly).
/// This is physical order, NOT logical order — multipart reassembly uses each
/// part's logicalOffset/partIndex, so reordering here never affects output.
void sortReadPartsByLocality(std::span<ReadPartPlan> parts);

// 按已校验的位置顺序裁出指定对象区间，并建立请求内校验槽与物理片段的对应关系。
/// Append physical read parts of a validated `KeyRecord` overlapping `[sliceOffset, sliceOffset + sliceLength)` into
/// `batch->parts`, initializing matching logical `PartCrc32c` slots in `batch->requests[requestIndex].partCrc32cs`.
/// Emitted `ReadPartPlan::logicalOffset` values are relative to `sliceOffset`.
void appendReadParts(Uuid table,
                     size_t requestIndex,
                     const KeyRecord &meta,
                     uint64_t sliceOffset,
                     uint64_t sliceLength,
                     ReadBatchRuntime *batch);

}  // namespace hf3fs::blob_kv
