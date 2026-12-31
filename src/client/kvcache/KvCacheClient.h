#pragma once

#include <cstdint>
#include <folly/Random.h>
#include <folly/concurrency/AtomicSharedPtr.h>
#include <folly/container/Enumerate.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/logging/xlog.h>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "client/kvcache/KvCacheBlobMeta.h"
#include "client/kvcache/KvCacheChainMapping.h"
#include "client/kvcache/KvCacheKey.h"
#include "client/kvcache/Metrics.h"
#include "client/storage/StorageClient.h"
#include "client/storage/StorageClientTxn.h"
#include "client/storage/blob/ErasureCode.h"
#include "common/app/ClientId.h"
#include "common/net/ib/RDMABuf.h"
#include "common/serde/Serde.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/FaultInjection.h"
#include "common/utils/RandomUtils.h"
#include "common/utils/Result.h"
#include "common/utils/Shards.h"
#include "common/utils/Size.h"
#include "common/utils/StatusCode.h"
#include "common/utils/TokenBucketRateLimiter.h"
#include "common/utils/UtcTime.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/mgmtd/RoutingInfo.h"
#include "fbs/storage/Common.h"

// 本层以表和树键组织缓存对象，借助链复制保存控制记录，较大的正文可跨链纠删编码。
namespace hf3fs::kvcache {

// Use the client-layer types (which extend the storage-layer types).
// 缓存层把每个键的多步操作交给存储客户端事务框架调度和重试。
namespace txn = hf3fs::storage::client::txn;
// 同链读写以链号定位副本集合，块号再区分同一键的各类内容。
using hf3fs::storage::ChainId;
// 正文和分片各自带校验信息，读端可用成功分片的校验值核对恢复结果。
using hf3fs::storage::ChecksumInfo;
// 内联记录和原始正文都选用 CRC32C，但各自覆盖不同的字节范围。
using hf3fs::storage::ChecksumType;
// 块号的首字节区分内容类型，剩余部分保留带表前缀的物理键。
using hf3fs::storage::ChunkId;
// 列举按块号区间限制扫描范围，以便跳过其他表和块类型。
using hf3fs::storage::ChunkIdRange;
// 列举返回的单块元信息可直接还原缓存元数据或回收状态。
using hf3fs::storage::ChunkMeta;
// 条件更新用标签比较旧版本，写入重试也靠新标签识别自己的提交。
using hf3fs::storage::ETag;
// 单块应答将长度或错误与版本、校验信息放在一起，供完成后逐项判断。
using hf3fs::storage::IOResult;
// 列举应答携带本页块记录以及区间内是否还有更多记录的标志。
using hf3fs::storage::ListChunksResult;
// 逐块读标志区分更新主访问时间、次访问时间和不更新时间。
using hf3fs::storage::ReadFlags;
// 指定目标时可以分别从同链不同副本取得列举结果。
using hf3fs::storage::TargetId;
// 更新标志组合载荷形式、整块替换及目标存在时的处理要求。
using hf3fs::storage::UpdateFlags;
// 结果检查按更新种类区分需要新标签的写入和可不带标签的删除。
using hf3fs::storage::UpdateType;
// IOBuffer 持有 RDMA 注册区视图，同组分片可共用它并分别指定读写地址。
using hf3fs::storage::client::IOBuffer;
// 快速检查据此排除无需继续重试的错误，避免重复查询已确定的失败项。
using hf3fs::storage::client::isPermanentError;
// 每个列举操作绑定一条链、扫描区间和本次处理的块数上限。
using hf3fs::storage::client::ListChunksOp;
// 事务框架把同链的多个读描述组合成一次多块读取。
using hf3fs::storage::client::MultiReadIO;
// 每个读描述绑定目标块和输出地址，存储完成后原位填写结果。
using hf3fs::storage::client::ReadIO;
// 快速检查和直接列举通过读选项下发校验、退避或副本选择要求。
using hf3fs::storage::client::ReadOptions;
// EC 读取凑齐指定版本的 k 片后，底层可以停止重试剩余分片。
using hf3fs::storage::client::ReadQuorum;
// 缓存事务客户端沿用存储客户端的配置和底层读写接口。
using hf3fs::storage::client::StorageClient;
// 每个更新描述携带比较条件及自己的应答，同链操作可编成一个原子批次。
using hf3fs::storage::client::UpdateOp;

// ============================================================================
// Constants
// ============================================================================

/// Maximum GcChunk inline size. Previously ~60-80 bytes (implicitEtag + implicitStarted + timestamp).
/// With pendingGroups/removingGroups (each ~30-40 bytes per entry) the GcChunk can grow.
/// 4KB comfortably holds dozens of explicit groups.
// GC 记录随待写和待删组增多而增长，读写都按固定的 4096 字节上限处理。
static constexpr uint32_t kMaxGcChunkSize = 4096;
/// Default MetaChunk inline read size — the fallback for context.maxMetaChunkSize before a front-end
/// path overrides it with config.max_meta_chunk_size. GcChunk read sizing uses kMaxGcChunkSize, not this.
// 事务入口会用表配置替换此元数据上限，GC 记录仍沿用独立上限。
static constexpr uint32_t kMaxMetaChunkSize = 4096;

// ============================================================================
// Public data structures
// ============================================================================

/// Data to write for a blob — user provides the buffer.
/// buffer.ptr() points to the start of user data; buffer must be large enough
/// to hold data (dataLength bytes) plus any EC parity space.
// 一项写请求绑定树中的一个键和一段原始数据，批内各项可独立成功或失败。
struct KvBlobUpdate {
  // 逻辑键与表名拼成物理键，根和深度还参与树布局或元数据构造。
  KvBlobKey key;
  // 编码会使用原始数据之后的空间，调用方须保留缓冲区直至异步写及其重试结束。
  net::RDMABuf buffer;                 // RDMA buffer (user-provided, must hold data + parity)
  // 只对开头这段字节计算整份数据的校验值，零长度仍会写入元数据。
  uint64_t dataLength = 0;             // Actual data length in bytes (starts at buffer.ptr())
  // 有父节点时只把父键字符串写入元数据，校验阶段还需要它的根和深度。
  std::optional<KvBlobKey> parentKey;  // Optional parent key for tree structure (per-blob)
  // 两种布局都将用户属性序列化到 MetaChunk，属性过大可能触发内联大小限制。
  TagsMap userAttrs;                   // User-defined attributes

  // 允许先分配请求槽位，提交前仍须填入合法键。
  KvBlobUpdate() = default;
  // 构造时接收缓冲区句柄和可选树关系，实际容量检查留给写路径。
  KvBlobUpdate(KvBlobKey key,
               net::RDMABuf buffer,
               uint64_t dataLength,
               std::optional<KvBlobKey> parentKey = std::nullopt,
               TagsMap userAttrs = {})
      : key(std::move(key)),
        buffer(std::move(buffer)),
        dataLength(dataLength),
        parentKey(std::move(parentKey)),
        userAttrs(std::move(userAttrs)) {}

  /// Validate input consistency.
  // 写入前先排除键、数据范围和父子层级矛盾，此处不访问存储确认父节点存在。
  Result<Void> validate() const {
    // 键中若带标签只检查非空，写入的新标签由 write 为每个请求另行生成。
    RETURN_ON_ERROR(key.validate());
    // A zero-length blob is stored as MetaChunk only (no DataChunk), so it needs no buffer at all.
    // For non-empty data the buffer must be present and large enough.
    // 空对象只需元数据，允许调用方省去整块 RDMA 内存。
    if (dataLength > 0) {
      // 非空写必须能从缓冲区起点取到原始字节。
      if (!buffer) {
        return makeError(StorageClientCode::kInvalidArg, "buffer is null");
      }
      // 这里只核对原文长度，编码所需的填充和校验分片空间由 EC 路径另查。
      if (dataLength > buffer.size()) {
        return makeError(StorageClientCode::kInvalidArg, "data length exceeds buffer size");
      }
    }
    // 父键可省略，只有显式提供时才检查两节点之间的关系。
    if (parentKey) {
      // 父节点本身也要满足根键与深度约束。
      RETURN_ON_ERROR(parentKey->validate());
      // 根标识不同说明这条父子边会跨树。
      if (parentKey->root != key.root) {
        return makeError(StorageClientCode::kInvalidArg, "parentKey root mismatch");
      }
      // 深度为零已是根，必须在计算上一层深度之前拒绝父键。
      if (key.depth == 0) {
        return makeError(StorageClientCode::kInvalidArg, "root node (depth=0) must not have parentKey");
      }
      // 父节点必须紧邻当前层，不能跨层挂到更早的祖先上。
      if (parentKey->depth != key.depth - 1) {
        return makeError(StorageClientCode::kInvalidArg, "parentKey depth must be depth-1");
      }
    }
    // 通过本地检查后才可按表布局选链并读取已有版本。
    return Void{};
  }
};

/// Successful result of reading a single blob.
/// Data is written to the beginning of the buffer provided in KvBlobReadReq.
// 命中时返回元数据和实际输出长度，调用者从请求缓冲区取得正文。
struct KvBlobReadRsp {
  // 检查操作也返回元数据，可从中得到对象的逻辑长度及版本。
  KvCacheBlobMeta meta;     // Blob metadata
  // 完整读返回有效字节数，只查元数据和读空对象时均为零。
  uint64_t dataLength = 0;  // Actual data length (data starts at buffer.ptr())
};

/// Read request for a single blob — user provides the buffer for data output.
/// Data will be written starting at buffer.ptr().
// 同一种请求供完整读取和只查元数据使用，是否取正文由批次参数决定。
struct KvBlobReadReq {
  // 按该键解析 CR 链，即使正文分散在 EC 链上也先从这里取元数据。
  KvBlobKey key;
  // 完整读从首地址输出，EC 解码还需容纳选中组的分片工作区。
  net::RDMABuf buffer;  // RDMA buffer (user-provided, data will be read into buffer.ptr())

  // 预留空请求时不分配数据区，之后可按读模式补齐。
  KvBlobReadReq() = default;
  // 移入键和输出句柄，避免在提交前复制用户数据。
  KvBlobReadReq(KvBlobKey key, net::RDMABuf buffer)
      : key(std::move(key)),
        buffer(std::move(buffer)) {}

  /// Validate input consistency.
  ///
  /// NOTE: The buffer is deliberately NOT validated here. A zero-length blob has no DataChunk and is
  /// read with no buffer at all, and for non-empty blobs the required size depends on meta.length,
  /// which is only known after the MetaChunk is read. readImpl enforces the size against meta.length.
  // 先验证可用于寻址的键，待元数据明确存储布局后再检查输出空间。
  Result<Void> validate() const {
    // 快速检查和普通读复用同一套键校验，非法键无需发起读请求。
    RETURN_ON_ERROR(key.validate());
    // 通过此处仍可能在完整读时因缓冲区过小而失败。
    return Void{};
  }
};

/// Internal data structures — not part of the public API.
// 以下状态仅供客户端跨读写阶段传递，库接口另行转换对外响应。
namespace detail {

/// Classification of a single EC fragment read result.
// 全量补读根据首轮结论区分可复用的分片、确定损坏和仍需探测的分片。
enum class ECFragmentReadStatus : uint8_t {
  // 未选中或未能发起读取的链还没有版本证据。
  kNotRead,            // Not read (chain unavailable, not selected)
  // 只有读取成功且标签符合目标组的分片才计入解码所需的 k 片。
  kSuccess,            // Read ok, etag matches expected
  // 确认缺失或版本不符会计入坏片数，超过冗余能力时才考虑清理对象。
  kDefinitiveFailure,  // Etag mismatch or kChunkNotFound — definitive, triggers reconstruct
  // 超时等错误仍可补读，单凭这些错误不能认定数据永久丢失。
  kTransientError,     // Timeout / server error — unknown state, don't trigger reconstruct
};

/// Per-fragment state collected during EC read, used by reconstructOnRead and cleanupUnrecoverableBlob.
// 按分片编号保留首轮观测，补读和修复共用同一组状态。
struct ECFragmentState {
  // 修复旧片时用实际读出的版本做条件写，缺片没有旧标签。
  ETag currentEtag;  // Actual etag read (empty if missing/not-read)
  // 初始状态不计入好片或坏片，读完成后再按状态码和版本归类。
  ECFragmentReadStatus status = ECFragmentReadStatus::kNotRead;
  // 成功读取的校验信息可用于组合校验，未取得时不能当作零校验值。
  std::optional<ChecksumInfo> ioChecksum;  // IO-returned checksum (set when kSuccess)
};

/// Zero-copy view over an EC group's k+m chains. The chains form a contiguous slice
/// [ecChainStart, ecChainStart+k+m) of the EC chain table; `rotateBy` (= ecOffset) applies
/// the per-blob ring rotation on indexing so callers can index directly (fragment i → [i]).
/// Holds the RoutingInfo shared_ptr that backs `slice` to keep it alive across co_awaits.
// 用路由快照和连续切片表示一组链，按分片编号访问时再应用轮转。
struct ECChainsView {
  // 共享持有路由底层对象，防止协程挂起期间路由更新使切片失效。
  std::shared_ptr<const flat::RoutingInfo> routing;
  // 仅借用链表中从组号乘以组宽开始的 k+m 个元素。
  std::span<const flat::ChainId> slice;
  // 从组描述取轮转量，使各对象的数据片起始位置可以不同。
  uint8_t rotateBy = 0;

  // 有效组宽非零，分片下标加偏移后按组宽取模得到物理链。
  flat::ChainId operator[](size_t idx) const { return slice[(idx + rotateBy) % slice.size()]; }
  // 返回数据片和校验片合计占用的链数。
  size_t size() const { return slice.size(); }
  // 空视图没有可供取模的链，不能按分片编号访问。
  bool empty() const { return slice.empty(); }
  // Membership is order-independent, so the un-rotated slice is searched directly.
  // 判断新写能否覆盖旧链时只看成员集合，轮转不影响结果。
  bool contains(flat::ChainId id) const { return std::find(slice.begin(), slice.end(), id) != slice.end(); }
};

/// A fully-resolved EC group selected for reading a single blob. Chains are exposed
/// pre-rotated by ecOffset (via ECChainsView) so direct indexing is safe without knowing the offset.
/// Produced by KvCacheClient::resolveEcGroup from a KvCacheEcGroup (implicit or per-blob).
/// Resolved EC group: k+m chains + the KvCacheEcGroup that produced them.
// 把组的编码参数和实际链列表绑定，避免读取时混用不同布局。
struct ResolvedEcGroup {
  // 该视图在整个分片读写期间维持所借路由的生命周期。
  ECChainsView chains;   // k+m chains, pre-rotated (zero-copy view into the chain table)
  // 隐式组也会合成完整描述，使解码器可以统一读取布局。
  KvCacheEcGroup group;  // always populated (synthesized for implicit, allocated for per-blob)

  // 调用方直接用编码后的分片序号取链，无需再加一次偏移。
  flat::ChainId operator[](size_t idx) const { return chains[idx]; }
  // 遍历全部分片时以实际解析出的链数为界。
  size_t size() const { return chains.size(); }
  // 按本组的数据片数、校验片数和算法选择编解码器。
  EncodingArgs encodingArgs() const { return group.encodingArgs(); }
};

/// Bitmask indicating which chunks were requested in readCR().
/// Distinguishes "not requested" (bit unset) from "requested but not found" (bit set, field is nullopt).
// 记录本次同链读取具体请求了哪些块，防止把未请求误判成缺失。
enum KvCRReadMask : uint8_t {
  // 读取可见版本和正文布局，检查操作只需要这一位。
  kReadMeta = 1 << 0,
  // 请求 CR 正文时还需传入可写的数据区。
  kReadData = 1 << 1,
  // 写入和回收依据该记录判断在途写入及待删分片。
  kReadGc = 1 << 2,
};

/// Internal result of a CR read (MetaChunk + DataChunk + optional GcChunk).
/// std::nullopt means the chunk was requested but not found on storage.
/// If the corresponding bit in readMask is not set, the field was not requested.
// 同链读成功后逐类保存可选结果，调用者结合掩码判断是否需要补读。
struct KvCRReadResult {
  // 零表示尚未选择块，实际读路径写入所请求类型的按位组合。
  uint8_t readMask = 0;
  // 直读时正文已在用户缓冲区，内联传输时还要从结果的 allocatedBuf 复制正文。
  std::optional<IOResult> dataResult;
  // 请求后仍为空表示没有已发布的元数据，普通读据此返回未命中。
  std::optional<KvCacheBlobMeta> meta;
  // GC 记录可独立于元数据存在，删除和重试都要检查它。
  std::optional<KvCacheGcInfo> gcInfo;
};

/// The EC write decision for a single blob, fixed on the first attempt and reused on
/// every retry. usePerBlob and the chosen group are random on first compute, so they MUST
/// persist across retries (same reason as ecOffsetSeed) — otherwise a retry would write to
/// a different group/chains and orphan the previous attempt's fragments. Chains are NOT
/// cached (recomputed from `group` each attempt, since routing may refresh).
// 首次确定写入布局后保留组描述，重试只重新解析路由中的链。
struct EcWriteDecision {
  // 决定在元数据中记录显式组还是只保存隐式编码参数。
  bool usePerBlob;
  // 固定链表版本、组号和偏移，避免重试把同一版本的分片写到别处。
  KvCacheEcGroup group;
};

/// Per-blob write context, persisted across transaction retries.
/// Groups etag, ecOffsetSeed, data checksum, and the EC write decision so that all remain
/// stable when the transaction framework retries writeImpl.
// 每个写入或迁移项各持一份上下文，生命周期跨越事务回调的多次执行。
struct BlobWriteCtx {
  // 每个输入位置独立生成标签，即使同批键名相同也只认本项重试前的提交。
  ETag etag;
  // 在事务外生成轮转种子，组宽确定后再取模。
  uint32_t ecOffsetSeed;
  // 缓存原文校验值，避免重试或验证已提交版本时重复扫描大缓冲区。
  std::optional<ChecksumInfo> dataChecksum;
  // 首次选组成功前为空，之后恢复在途写时复用该决定。
  std::optional<EcWriteDecision> ecDecision;

  // 按原文起点和字节数惰性计算校验，返回的引用依赖写上下文存活。
  const ChecksumInfo &ensureChecksum(const uint8_t *data, uint64_t length) {
    // 同一写请求重试期间原始字节须保持不变，缓存才可复用。
    if (!dataChecksum) {
      // CRC32C 只覆盖逻辑数据，不包含编码填充和冗余片。
      dataChecksum = ChecksumInfo::create(ChecksumType::CRC32C, data, length);
    }
    // 首次计算和重试都取同一个校验对象进行版本验证或提交。
    return *dataChecksum;
  }
};

}  // namespace detail

/// Response for a single blob write.
// 写成功时内部保留新旧版本信息，库封装只提取逐项成功状态。
struct KvWriteRsp {
  /// The blob metadata after writing.
  /// NOTE: createTime, accessTimestamp, accessCount are NOT populated —
  /// storage only returns these fields on read, not on write.
  // 新建的响应来自写入内容，若需存储端生成的时间和访问统计应再读。
  KvCacheBlobMeta meta;

  /// If an existing blob was overwritten, this contains the old blob's metadata.
  /// Populated from readCR before overwrite, so all fields (including createTime etc.) are available.
  /// std::nullopt if this was a fresh write (no prior blob existed).
  // 普通覆盖可带回写前快照，重试确认已提交时不会还原更早版本。
  std::optional<KvCacheBlobMeta> overwrittenMeta;
};

/// Response for a single blob remove.
// 删除响应区分撤下的可见版本与接手清理的分片记录。
struct KvRemoveRsp {
  /// If a blob was actually removed, this contains its metadata.
  /// std::nullopt if the blob didn't exist (force remove is idempotent).
  // 强删成功却没有旧元数据时，库层 remove 向调用者返回 kChunkNotFound。
  std::optional<KvCacheBlobMeta> removedMeta;

  /// If GC was performed (EC fragment cleanup), this contains the GC info.
  /// Includes cases: EC blob removal, EC→CR overwrite cleanup, stale GcChunk cleanup.
  // 携带清理依据并不保证所有分片已删除，遗留记录仍可由扫描接手。
  std::optional<KvCacheGcInfo> gcInfo;
};

/// Response for a single blob migrate (converges a blob to its configured EC layout — implicit or
/// per-blob — as decided by the same deterministic gate the write path uses).
// 迁移将正常跳过原因放在成功响应里，调用者需先看结果分类。
struct KvMigrateRsp {
  // 用当前版本、在途记录和新旧链集合判定本次是否能迁移。
  enum class Outcome {
    // 新布局已提交，重试读回本次新标签也归入此项。
    kMigrated,             // fragments relocated, meta committed to the target group/layout
    // 没有元数据或当前为 CR 布局时无需搬迁分片。
    kSkippedNotEc,         // blob missing or not EC — nothing to migrate
    // 其他写入或残余清理占用 GC 记录，只有本次可恢复的在途写能继续。
    kSkippedActiveWriter,  // a GcChunk is present (writer active or cleanup pending) — retry later
    // 新旧链集合一致时保留原布局，不再重编码。
    kSkippedIdentical,     // current chains == expected target chains — already on the right group
    // 部分重叠时写新片可能破坏仍可见的旧片，因此跳过。
    kSkippedOverlap,       // expected target chains overlap current chains — can't relocate, skipped
  };
  // 默认表示没有可迁移的 EC 对象，执行路径会按实际判定覆盖。
  Outcome outcome = Outcome::kSkippedNotEc;
  // 迁移成功返回新元数据，链相同或部分重叠而跳过时也会返回当前元数据。
  std::optional<KvCacheBlobMeta> meta;  // new meta when outcome == kMigrated
};

/// Migrate request for a single blob — caller provides the scratch buffer.
/// migrate does NOT allocate internally: this one buffer is used for BOTH the EC read of the current
/// fragments AND the in-place re-encode into the target layout (readEC decodes the data contiguously
/// at buffer.ptr(), then ecEncode re-encodes from those same front bytes — no copy). It must therefore
/// be large enough for the larger of the two layouts: max(oldFragmentLen*(oldK+oldM),
/// newFragmentLen*(newK+newM)). Since those sizes depend on the blob's length and both EC groups
/// (known only after reading meta), size the buffer for the worst case you intend to migrate; migrate
/// returns kInvalidArg for any key whose buffer is too small.
// 迁移由调用方提供一块可复用的读写工作区，客户端按两套布局检查容量。
struct KvBlobMigrateReq {
  // 同一逻辑键同时决定旧元数据所在链和目标组选择。
  KvBlobKey key;
  // 先在此恢复旧正文，再从起始位置原地编码，容量须覆盖两种布局中较大者。
  net::RDMABuf buffer;  // RDMA buffer (user-provided, used for read + in-place re-encode)

  // 预建槽位时不分配迁移所需的工作区。
  KvBlobMigrateReq() = default;
  // 移入目标键及工作区句柄，实际组宽需等读取元数据后才能确定。
  KvBlobMigrateReq(KvBlobKey key, net::RDMABuf buffer)
      : key(std::move(key)),
        buffer(std::move(buffer)) {}
};

/// Blob information — key + metadata. Returned by listBlobs, accepted by conditional remove.
// 列举结果保存删除所需的快照，让回收方无需按当前版本重新选取目标。
struct KvBlobInfo {
  // 去掉物理表前缀后恢复逻辑键，并从元数据补齐根和深度。
  KvBlobKey key;
  // 条件删除比较快照标签，访问时间打包值非零时还要分别比较主、次访问秒数。
  KvCacheBlobMeta meta;
  // 有来源链时直接定位，未配置表的维护删除必须提供非零链号。
  std::optional<flat::ChainId> chainId =
      std::nullopt;  // If set, removeCond uses this chain directly (e.g. from listBlobs).

  // 此处只检查键，未知表所需的链号、标签和布局由删除入口另验。
  Result<Void> validate() const { return key.validate(); }
};

/// Opaque pagination cursor for listBlobs.
/// Pass std::nullopt on first call to scan from the end; pass the returned cursor to continue.
// 降序列举使用块号作为续扫位置，首轮调用不传游标。
struct ListCursor {
  // 已知表通常把上一页最后返回的元数据块号作为下一页排他上界。
  ChunkId chunkIdEnd;      // Internal: exclusive upper bound, or next unread ID when inclusive is true.
  // 未知表预读的首条未返回记录需要在下一页包含该位置。
  bool inclusive = false;  // Used by unknown-table scans to resume in storage's native key order.
};

/// Opaque pagination cursor for scanAndGC.
/// Pass std::nullopt on first call to scan from the end; pass the returned cursor to continue.
// 回收扫描单独传递 GC 块游标，避免误用元数据块的区间边界。
struct GcScanCursor {
  // 指向下一页 GC 扫描的上界，具体前缀取决于扫描范围。
  ChunkId chunkIdEnd;      // Internal: exclusive upper bound, or next unread ID when inclusive is true.
  // 跨未知表分页时保留预读记录的包含语义。
  bool inclusive = false;  // Used by unknown-table scans to resume in storage's native key order.
};

/// Result of a single scanAndGC call.
// 每页独立汇总逐条处理结果，续扫位置由列举阶段确定。
struct GcScanResult {
  // 清理返回真即计入，最后删除 GC 记录的错误在清理函数中被忽略。
  uint32_t processed = 0;  // GcChunks fully cleaned (fragments removed + GcChunk deleted).
  // 尚在保护期或并发接管导致清理返回假时计入跳过。
  uint32_t skipped = 0;    // GcChunks skipped (started=false, writer still within gc_mark_started_after).
  // 两种扫描都把单项清理错误转成事务永久错误并计入失败，本批不重跑该项。
  uint32_t failed = 0;     // GcChunks where cleanup failed (IO error or preempted by concurrent writer).

  // 扫描方据此继续同一链，处理失败的条目不会自动回退游标。
  std::optional<GcScanCursor> nextCursor;  // Non-null if more GcChunks may exist on this chain.
};

/// Result of listing blobs on a chain.
/// blobs can be passed directly to remove(span<KvBlobRemove>) for conditional delete.
// 已知表的一页对象可直接交给回收方筛选并按快照删除。
struct KvBlobList {
  // 多目标列举只保留主结果的键，按同名键分别取创建时间和两项访问时间的最大值。
  std::vector<KvBlobInfo> blobs;
  // 单目标仅在存储提示还有块且本页解出对象时生成游标，整页解码失败也会返回空游标。
  std::optional<ListCursor> nextCursor;  // Set if more blobs exist; pass to next listBlobs call.
};

/// A blob discovered outside the configured table names.
// 未配置表没有可查的表布局，需在每条记录上保留物理表名。
struct KvUnknownTableBlobInfo {
  // 从块号的类型字节之后取到第一个冒号之前的表名。
  std::string tableName;
  // 配合表名和实际扫描链即可对该快照执行条件删除。
  KvBlobInfo blob;
};

// 一页可跨多个未配置表，调用方不能为整页假定同一张表。
struct KvUnknownTableBlobList {
  // 每项独立带表名，便于回收方分表处理。
  std::vector<KvUnknownTableBlobInfo> blobs;
  // 即使当前间隙没有记录，也可能有下一段未配置区间可扫。
  std::optional<ListCursor> nextCursor;
};

/// Result of inspecting a single blob — shows all chunk-level detail.
// 检查接口同时展示同链状态和可选的 EC 分片探测结果。
struct KvBlobInspectResult {
  // 空元数据表示当前没有可见对象，仍可观察遗留的其他块。
  std::optional<KvCacheBlobMeta> meta;  // MetaChunk (nullopt = blob not found)
  // 保存 CR 数据探测的 I/O 信息，不将探测缓冲区交给调用者。
  std::optional<IOResult> dataResult;   // DataChunk (CR only)
  // 用于识别对象不可见时仍在进行的写入或待清理组。
  std::optional<KvCacheGcInfo> gcInfo;  // GcChunk
  // 标明本次元数据、正文和 GC 探测所用的 CR 链。
  flat::ChainId crChainId;              // CR chain

  // 单片探测把能否读到和是否属于目标版本分开报告。
  struct ECFragmentStatus {
    // 记录应用轮转后实际探测的链号。
    flat::ChainId chainId;
    // 缺片和探测出错都会置假，不能仅据此认定永久丢失。
    bool exists = false;
    // 只在探测成功时带回存储端的实际标签。
    ETag etag;
    // 与所选组的有效标签比较，组未指定标签时才回退到元数据标签。
    bool etagMatches = false;  // etag == meta.etag
  };
  // 仅在请求分片详情且元数据为 EC 时按分片顺序填充。
  std::vector<ECFragmentStatus> ecFragments;  // Populated when includeECFragments=true
};

// ============================================================================
// ExecutionContextWrapper — adapted for KvChunkType
// Ref: blob::ExecutionContextWrapper in blob/StorageClientBlobImpl.h
// ============================================================================

// 事务包装器先借用表快照，具体布局和重试相关字段在下方定义。
struct ResolvedTableConfig;

/// Wrapper around txn::ExecutionContext providing KvCache-specific helpers.
/// Key difference from blob::ExecutionContextWrapper: createWriteUpdate() allows
/// CAS on EC fragments (removes the assertion that forbids expectedTag on ECFragmentChunk).
// 每个操作保留独立包装器，跨重试复用稳定信息并在每轮重新绑定执行上下文。
struct KvExecutionContextWrapper {
  // 借用已启动的事务客户端构造块操作，提交由当前执行上下文调度。
  txn::StorageClientTxn &client;
  // 仅在本轮事务回调期间指向框架提供的上下文，重试前必须重新赋值。
  txn::ExecutionContext *ctx;
  // 同批列举和事务执行共用由表配置确定的存储访问身份。
  const flat::UserInfo &userInfo;
  // 列举直接取这里的读选项，普通读写由事务框架应用同一组选项。
  const txn::TransactionOptions &options;
  /// Resolved table config for this operation's batch. Bound at construction by
  /// startTransactions — avoids threading `config` through every impl method.
  // 引用入口选定的表配置，热更新发布新快照不会改写本批看到的字段。
  const ResolvedTableConfig &config;

  // 首轮构造时生成，随机挑选可用 EC 分片时重试沿用同一洗牌种子。
  uint64_t randomSeed = folly::Random::rand64();
  // 限制元数据内联读写的字节数，构造后由入口按表覆盖。
  uint32_t maxMetaChunkSize = kMaxMetaChunkSize;
  /// Pre-built IO tag cache — avoids dynamic TagSet construction per IO step.
  /// Also holds opTagSet {instance=<api>, uid=<table>} for Layer 2/3 metrics.
  // 借用当前表和接口预建的标签，分步 I/O 直接引用对应的调用信息。
  const IOTagCache &ioTagCache;
  /// CR chains resolved at operation entry from routing info — avoids repeated
  /// getCurrentRoutingInfo() + getChainTable() calls. Set by the entry point.
  // 按键定位时借用批次路由中的链数组，显式指定链的维护操作可留空。
  const std::vector<flat::ChainId> *crChains{nullptr};
  /// Accumulated chunk-level IO metrics — flushed once at end of transaction.
  // 每轮回调开始时清零，结束时按块类型汇总本轮成功读写。
  ChunkIOAccumulator chunkIO;

  /// Absolute deadline for the current read operation (steady clock).
  /// Set by read() before calling readImpl(). std::nullopt = no deadline.
  // 正数 timeout_us 才设置此截止点，各轮沿用批次读起点，仅用于决定是否追加修复或清片。
  std::optional<RelativeTime> readDeadline;

  /// Check whether enough time remains to attempt a side-effect write.
  /// Returns true (always attempt) when no deadline is set or skipThreshold is zero.
  // 重建或清理前按剩余时间决定是否还要追加写请求。
  bool shouldAttemptSideEffect(Duration skipThreshold) const {
    // 未设置截止点或阈值为零时不因时间不足跳过写入。
    if (!readDeadline || skipThreshold == Duration::zero()) return true;
    // 恰好还剩指定时长也允许尝试，该判断不会取消已经提交的操作。
    return RelativeTime::now() + skipThreshold <= *readDeadline;
  }

  // 只绑定批次提供的依赖，创建包装器时事务尚未开始执行。
  KvExecutionContextWrapper(txn::StorageClientTxn &client,
                            const flat::UserInfo &userInfo,
                            const txn::TransactionOptions &options,
                            const ResolvedTableConfig &config,
                            const IOTagCache &ioTagCache)
      // 客户端由外层持有，必须存活到所有回调收尾。
      : client(client),
        // 等框架开始本轮尝试后再取得可用于提交 I/O 的指针。
        ctx(nullptr),
        // 用户身份和重试选项均借自等待整批结束的协程。
        userInfo(userInfo),
        options(options),
        // 保留表配置与本接口标签的引用，避免逐键复制整张配置。
        config(config),
        ioTagCache(ioTagCache) {}

  /// Create a whole-chunk read for the given KvChunkType.
  // 按对象标识和块类型创建读描述符，实际读取等到同链或跨链提交时发生。
  ReadIO createGet(const ChainId &chainId,
                   const ChunkId &blobId,
                   KvChunkType chunkType,
                   uint32_t length,
                   uint8_t *data,
                   IOBuffer *buffer,
                   ReadFlags readFlags = ReadFlags{}) {
    // 替换对象标识的类型前缀，保留表名和逻辑键对应的字节。
    return createGet(chainId, getKvChunkId(blobId, chunkType), length, data, buffer, readFlags);
  }

  /// Create a whole-chunk read with a pre-computed ChunkId (avoids redundant getKvChunkId calls in loops).
  // 已算好块号时可在多条分片链上复用它，只改变链号和目标地址。
  ReadIO createGet(const ChainId &chainId,
                   const ChunkId &chunkId,
                   uint32_t length,
                   uint8_t *data,
                   IOBuffer *buffer,
                   ReadFlags readFlags = ReadFlags{}) {
    // 从块首最多读取指定字节，数据指针和缓冲区描述符由调用方维持到完成。
    auto io = client.createReadIO(chainId, chunkId, 0, length, data, buffer);
    // 将访问时间更新要求限定在当前块，防止正文读取也触碰元数据的访问标记。
    io.readFlags = readFlags;
    // 返回尚未提交的操作，完成后调用者从同一对象取结果。
    return io;
  }

  /// Create a whole-chunk put for KvDataChunk or KvECFragmentChunk.
  /// Unlike blob's version, this ALLOWS CAS (non-empty expectedTag) on KvECFragmentChunk.
  /// NOTE: KvCache semantics require whole-chunk put (not partial update). The storage
  /// layer currently does not expose a put-only API, so we use createWriteUpdate with offset=0.
  // 构造带新版本的整块写，允许覆盖 EC 分片时传入旧标签作比较条件。
  UpdateOp createPut(const ChainId &chainId,
                     const ChunkId &blobId,
                     KvChunkType chunkType,
                     uint32_t length,
                     uint32_t chunkSize,
                     uint8_t *data,
                     IOBuffer *buffer,
                     UpdateFlags flags,
                     const ETag &expectedTag,
                     const ETag &desiredTag,
                     std::optional<ChecksumInfo> checksum) {
    // NOTE: No assertion forbidding expectedTag on KvECFragmentChunk — this is
    // intentional for KvCache's EC overwrite support (CAS on fragments).
    // 先确认输入仍是对象基础标识，避免用其他块的前缀派生写目标。
    bool validBlobId = isKvBlobId(blobId);
    // 这里只允许 CR 正文或 EC 分片，元数据和回收记录必须走序列化路径。
    bool validChunkType = (chunkType == KvDataChunk || chunkType == KvECFragmentChunk);
    // 对象标识、块类型或新版本不满足内部约定时立即暴露构造错误。
    XLOGF_IF(FATAL,
             !validBlobId || !validChunkType || desiredTag.empty(),
             "BUG, chunkType={} flags={} expectedTag={} desiredTag={}",
             (int)chunkType,
             (int)flags,
             expectedTag,
             desiredTag);
    // EC fragments must have concurrency control: either CAS (non-empty expectedTag) or FailIfExists.
    // Only DataChunk allows unconditional write (concurrency is guarded by MetaChunk in the same batch).
    // 分片跨链写入必须比较旧标签或仅在不存在时创建，正文则可依赖同批元数据条件。
    XLOGF_IF(FATAL,
             chunkType != KvDataChunk && expectedTag.empty() && !(flags & UpdateFlags::FailIfExists),
             "BUG: EC fragment write without expectedTag or FailIfExists, chunkType={} flags={}",
             (int)chunkType,
             (int)flags);
    // 非零长度必须有真实数据地址，只有空写可使用下方占位地址。
    XLOGF_IF(FATAL, data == nullptr && length != 0, "BUG: data is nullptr but length={}", length);

    // 派生目标块号后转交整块写重载，保留容量、版本条件和已有校验值。
    return createPut(chainId,
                     getKvChunkId(blobId, chunkType),
                     length,
                     chunkSize,
                     data,
                     buffer,
                     flags,
                     expectedTag,
                     desiredTag,
                     checksum);
  }

  /// Create a whole-chunk put with a pre-computed ChunkId (avoids redundant getKvChunkId calls in loops).
  // 分片循环可复用预先计算的块号，调用点负责提供正确的并发写条件。
  UpdateOp createPut(const ChainId &chainId,
                     const ChunkId &chunkId,
                     uint32_t length,
                     uint32_t chunkSize,
                     uint8_t *data,
                     IOBuffer *buffer,
                     UpdateFlags flags,
                     const ETag &expectedTag,
                     const ETag &desiredTag,
                     std::optional<ChecksumInfo> checksum) {
    // 从首字节识别目标类型，空标识按非法前缀处理。
    auto prefix = chunkId.data().empty() ? 0 : static_cast<uint8_t>(chunkId.data()[0]);
    // 拦截直接传入元数据或 GC 块号的调用，避免绕过内联格式约束。
    XLOGF_IF(FATAL,
             prefix != KvDataChunk && prefix != KvECFragmentChunk,
             "BUG: createPut with invalid kvcache chunkId prefix: 0x{:02x}",
             prefix);
    // 空写需要一个在工厂函数返回后仍有效的非空地址。
    static uint8_t dummy = 0;
    // 仅在没有数据且长度为零时替换地址，不改变实际传输长度。
    auto actualData = (length == 0 && !data) ? &dummy : data;
    // 占位字节不属于调用方的注册内存，因此不关联其 RDMA 描述符。
    auto actualBuf = (length == 0 && !data) ? nullptr : buffer;

    // 将写偏移固定为零，传入有效长度和目标块大小，交给存储客户端组装更新。
    return client.createWriteUpdate(
        chainId,
        chunkId,
        0,
        length,
        chunkSize,
        actualData,
        actualBuf,
        // 保留调用者的条件标志，并声明由对象客户端按精确块大小整块替换。
        flags | UpdateFlags::FromBlobClient | UpdateFlags::PutChunk | UpdateFlags::ExactChunkSize,
        // 旧标签限制允许覆盖的版本，新标签用于后续读取和重复提交识别。
        expectedTag,
        desiredTag,
        // 已有分片或正文校验值可随写请求传给下层。
        checksum);
  }

  /// Create an inline write for KvMetaChunk or KvGcChunk (serialized struct data).
  /// Returns error if the serialized data exceeds maxChunkSize.
  // 将元数据或回收状态序列化为由更新操作自身持有的内联写载荷。
  template <typename T>
  Result<UpdateOp> createInlineWrite(flat::ChainId chainId,
                                     const ChunkId &blobId,
                                     KvChunkType chunkType,
                                     const T &obj,
                                     UpdateFlags flags,
                                     ETag expectedTag,
                                     ETag desiredTag) {
    // 只有两类控制记录使用这条内联写路径。
    bool validChunkType = (chunkType == KvChunkType::KvMetaChunk || chunkType == KvChunkType::KvGcChunk);
    // 设置存在即失败标志意味着本次只允许创建新记录。
    bool isCreate = !!(flags & UpdateFlags::FailIfExists);
    // 非空旧标签表示调用者要求记录仍处于先前观察的版本。
    bool hasExpectedTag = !expectedTag.empty();
    // Either creating (FailIfExists, no expectedTag) or updating (CAS with expectedTag).
    // 创建不能同时指定旧版本，更新已有记录则必须比较旧版本。
    bool validEtags = (isCreate && !hasExpectedTag) || (!isCreate && hasExpectedTag);
    // 错误类型、无条件覆盖、复用旧标签或空新标签均违反内部版本约定。
    XLOGF_IF(FATAL,
             !validChunkType || !validEtags || expectedTag == desiredTag || desiredTag.empty(),
             "BUG, chunkType={} flags={} expectedTag={} desiredTag={}",
             (int)chunkType,
             (int)flags,
             expectedTag,
             desiredTag);

    // 先按记录类型序列化，容量判断以最终编码字节数为准。
    auto buf = serde::serializeBytes(obj);
    // 将序列化结果复制到可移交给异步更新操作的连续内存。
    auto bytes = std::vector<uint8_t>(buf.data(), buf.data() + buf.size());
    // 对实际发送的内联字节计算 CRC32C，与元数据中保存的正文校验分开。
    auto checksum = ChecksumInfo::create(ChecksumType::CRC32C, bytes.data(), bytes.size());
    // GC 记录上限固定，只有元数据使用当前表的大小设置。
    auto chunkSize = (chunkType == KvChunkType::KvGcChunk) ? kMaxGcChunkSize : maxMetaChunkSize;
    // 仅采集元数据大小，超限样本也在拒绝写入前记录。
    if (chunkType == KvChunkType::KvMetaChunk) {
      meta_size.addSample(bytes.size(), ioTagCache.opTagSet);
    }
    // 不截断超限记录，避免存储端收到无法完整反序列化的状态。
    if (bytes.size() > chunkSize) {
      // 返回参数错误及实际大小，调用者可在提交该更新前停止。
      return MAKE_ERROR_F(StorageClientCode::kInvalidArg,
                          "serialized chunkType={} ({} bytes) exceeds maxChunkSize ({})",
                          (int)chunkType,
                          bytes.size(),
                          chunkSize);
    }
    // 为目标链和类型构造从零偏移开始的写操作，内联字节无需注册缓冲区。
    auto update = client.createWriteUpdate(chainId,
                                           getKvChunkId(blobId, chunkType),
                                           0,
                                           bytes.size(),
                                           chunkSize,
                                           bytes.data(),
                                           nullptr,
                                           // 内联标志与创建或比较条件一起传递，存储端据此识别载荷形式。
                                           flags | UpdateFlags::FromBlobClient | UpdateFlags::InlineChunk,
                                           expectedTag,
                                           desiredTag,
                                           checksum);
    // 将底层字节的所有权移交给更新对象，使先前传入的地址在异步期间有效。
    update.tempbuf = std::move(bytes);
    // 调用者取得完整描述符后才可与其他同链操作一起提交。
    return update;
  }

  /// Create a remove update for any KvChunkType.
  /// @param maxAccessTimestamp  When non-zero, the server rejects the remove if the chunk's
  ///   access_timestamp exceeds this bound (returns kChunkETagMismatch). Used by conditional
  ///   delete to skip blobs that have been accessed since the caller's snapshot.
  // 时间上限的高、低 32 位分别存主、次访问时间的纪元秒数，整个参数为零才关闭时间检查。
  UpdateOp createRemoveUpdate(const ChainId &chainId,
                              const ChunkId &blobId,
                              KvChunkType chunkType,
                              const ETag &expectedTag,
                              uint64_t maxAccessTimestamp = 0) {
    // KvDataChunk removal does not require expectedTag (unconditional delete);
    // all other chunk types require CAS via expectedTag.
    // 正文可随同链元数据无条件删除，其余块需用旧标签保护并发版本。
    bool needExpectedTag = (chunkType != KvDataChunk);
    // 缺少必要版本或传错基础标识属于调用错误，不能退化为无条件删除。
    XLOGF_IF(FATAL,
             !isKvBlobId(blobId) || (needExpectedTag && expectedTag.empty()),
             "BUG, blobId={} chunkType={} expectedTag={}",
             blobId,
             (int)chunkType,
             expectedTag);
    // 将实际块号和打包的时间上限一并交给底层重载。
    return createRemoveUpdate(chainId, getKvChunkId(blobId, chunkType), expectedTag, maxAccessTimestamp);
  }

  /// Create a remove update with a pre-computed ChunkId (avoids redundant getKvChunkId calls in loops).
  // 已有块号的分片清理可直接指定链和待删版本，省去重复转换。
  UpdateOp createRemoveUpdate(const ChainId &chainId,
                              const ChunkId &chunkId,
                              const ETag &expectedTag,
                              uint64_t maxAccessTimestamp = 0) {
    // 空块号映射到范围外的前缀，交由下方统一检查。
    auto prefix = chunkId.data().empty() ? 0 : static_cast<uint8_t>(chunkId.data()[0]);
    // 限定为缓存使用的块类型范围，防止错误删除其他命名空间的数据。
    XLOGF_IF(FATAL,
             prefix < KvDataChunk || prefix > KvECFragmentChunk,
             "BUG: createRemoveUpdate with invalid kvcache chunkId prefix: 0x{:02x}",
             prefix);
    // 非同步请求启用时间检查后，任一分量超过对应上限就返回 kChunkAccessTimestampMismatch。
    return client.createRemoveUpdate(chainId, chunkId, UpdateFlags::FromBlobClient, expectedTag, maxAccessTimestamp);
  }

  /// Assert that a chunk does not exist (for transaction conflict detection).
  /// If the chunk exists, the batch returns kChunkAlreadyExists.
  /// Mirrors blob client's createCheckNotExists().
  // 把不存在条件放进同链更新批次，避免先查询再提交之间插入并发创建。
  UpdateOp createCheckNotExists(const ChainId &chainId, const ChunkId &blobId, KvChunkType chunkType) {
    // 正文的并发条件由元数据保护，这里禁止单独断言正文不存在。
    XLOGF_IF(FATAL, chunkType == KvDataChunk, "BUG: checkNotExists on DataChunk");
    // 删除操作配合存在即失败标志和空旧标签，目标存在时令批次发生冲突。
    return client.createRemoveUpdate(chainId,
                                     getKvChunkId(blobId, chunkType),
                                     UpdateFlags::FromBlobClient | UpdateFlags::FailIfExists,
                                     "");
  }

  /// Batch read — with fault injection support (mirrors blob client).
  // 为同链读确定一次故障注入结果，并将目标选择策略传给执行协程。
  CoTask<void> multiRead(std::span<ReadIO> readIOs,
                         bool failFastIfChainUnavailable,
                         const IOStepTag &step,
                         storage::client::TargetSelectionMode tsMode = storage::client::TargetSelectionMode::Default) {
    // 在返回任务前取当前注入状态，便于头尾两路读取分别携带各自的参数。
    return multiReadWithInject(readIOs, failFastIfChainUnavailable, step, FAULT_INJECTION(), tsMode);
  }

  // 同批读取共享链不可用时的失败策略，逐块结果写回原数组。
  CoTask<void> multiReadWithInject(
      std::span<ReadIO> readIOs,
      bool failFastIfChainUnavailable,
      const IOStepTag &step,
      bool inject,
      storage::client::TargetSelectionMode tsMode = storage::client::TargetSelectionMode::Default) {
    // 空请求无需向事务队列投递工作，也不记录读延迟。
    if (!readIOs.empty()) {
      // 按调用步骤统计整批耗时和请求块数，计时覆盖异步等待。
      monitor::ScopedLatencyWriter lat(io_latency, step.tagSet);
      io_num_ops.addSample(readIOs.size(), step.tagSet);
      // 命中注入时跳过实际读，调用方仍逐项取得错误。
      if (inject) {
        // 每个描述符都要改写，避免某一项保留上轮成功状态。
        for (auto &read : readIOs) {
          // 保留故障所属步骤，便于与真实读的调用信息对应。
          read.callerInfo = step.callerInfo;
          // 逐项模拟超时或服务端失败，均不能作为对象不存在的证据。
          read.result =
              makeError(hf3fs::RandomUtils::randomSelect(
                            std::vector<status_code_t>{StorageClientCode::kTimeout, StorageClientCode::kServerError}),
                        "fault injection");
        }
      } else {
        // 按目标偏好发起同链读，队列模式由 IOWork 完成时唤醒等待协程，直连模式直接等待底层批读。
        co_await ctx->multiRead(readIOs, failFastIfChainUnavailable, step.callerInfo, nullptr, tsMode);
      }
      // 真实和模拟结果都要检查标签并按块分类，业务层随后判断命中与否。
      checkReadResult(readIOs);
    }
  }

  /// Execute each read independently in parallel (not atomically batched).
  /// Used for EC fragment reads where each fragment is on a different chain.
  /// Factor = batch size so that per-IO injection probability is reduced proportionally.
  // 把不同链的分片作为独立读提交，部分失败后仍可利用其他成功分片。
  CoTask<void> batchRead(std::span<ReadIO> readIOs,
                         bool failFastIfChainUnavailable,
                         const IOStepTag &step,
                         bool failFastIfBandwidthThrottled = false) {
    // 没有待补读的分片时直接结束，避免以零作为注入概率因子。
    if (readIOs.empty()) co_return;
    // 以本轮选中的分片数量统计请求规模和整轮等待时间。
    monitor::ScopedLatencyWriter lat(io_latency, step.tagSet);
    io_num_ops.addSample(readIOs.size(), step.tagSet);
    // EC 首轮和全量补读都要求遇到带宽限流就快速失败，链不可用另有开关。
    for (auto &read : readIOs) {
      // 该开关独立于链不可用时是否快速失败的参数。
      read.failFastIfBandwidthThrottled = failFastIfBandwidthThrottled;
    }
    // 在当前作用域按批大小调低注入概率，离开作用域后恢复。
    FAULT_INJECTION_SET_FACTOR(readIOs.size());
    // 每批判定一次，命中后整个数组均走模拟失败路径。
    if (FAULT_INJECTION()) {
      // 给每条分片链留下可供后续分类的独立结果。
      for (auto &read : readIOs) {
        // 将错误关联到普通读或全量补读的具体步骤。
        read.callerInfo = step.callerInfo;
        // 随机写回超时或服务端错误，让上层按暂时无法判断的分片处理。
        read.result =
            makeError(hf3fs::RandomUtils::randomSelect(
                          std::vector<status_code_t>{StorageClientCode::kTimeout, StorageClientCode::kServerError}),
                      "fault injection");
      }
    } else {
      // 框架分别派发各读并等待完成，跨链结果无需全部成功。
      co_await ctx->batchRead(readIOs, failFastIfChainUnavailable, step.callerInfo);
    }
    // 统一检查每个成功分片是否带版本，再由读路径匹配目标组标签。
    checkReadResult(readIOs);
  }

  /// Batch update — with fault injection support (mirrors blob client).
  // 同链更新把多个块的条件放在一起提交，调用者在等待后检查逐项状态。
  CoTask<void> multiUpdate(std::span<UpdateOp> updateOps, bool failFastIfChainUnavailable, const IOStepTag &step) {
    // 提交前固定本次注入决定，以便模拟未发送、应答丢失或重复执行。
    return multiUpdateWithInject(updateOps, failFastIfChainUnavailable, step, FAULT_INJECTION());
  }

  // 执行一组同链更新，注入路径可以改变调用方看到的结果而保留真实写入。
  CoTask<void> multiUpdateWithInject(std::span<UpdateOp> updateOps,
                                     bool failFastIfChainUnavailable,
                                     const IOStepTag &step,
                                     bool inject) {
    // 空批次没有版本条件需要提交，直接结束。
    if (!updateOps.empty()) {
      // 同一步骤的计时覆盖可能发生的两次真实提交。
      monitor::ScopedLatencyWriter lat(io_latency, step.tagSet);
      io_num_ops.addSample(updateOps.size(), step.tagSet);
      // 将伪造错误封装起来，供跳过提交和提交后丢失应答两条路径复用。
      auto doInject = [&]() {
        // 整批覆盖返回状态，模拟调用方无法从任一项确认提交。
        for (auto &update : updateOps) {
          // 保留原步骤的调用标识以定位发生故障的阶段。
          update.callerInfo = step.callerInfo;
          // 每项模拟超时或被同批其他操作中止，不能由该错误反推存储端是否已修改。
          update.result = makeError(
              hf3fs::RandomUtils::randomSelect(
                  std::vector<status_code_t>{StorageClientCode::kTimeout, StorageClientCode::kAbortedByBatch}),
              "fault injection");
        }
      };
      // 重复投递前只清除上轮结果，保留原请求参数和版本条件。
      auto doResetResults = [&]() {
        // 逐项重置以免第二轮误用第一轮的成功状态。
        for (auto &update : updateOps) {
          // 恢复初始结果后才可复用该更新描述符。
          update.resetResult();
        }
      };
      // 正常路径只提交一次，等待同链批次完成后再观察状态。
      if (!inject) {
        // 提交同链原子批次并等待完成，队列模式由 IOWork::complete 通知，直连模式直接等待批量更新。
        co_await ctx->multiUpdate(updateOps, failFastIfChainUnavailable, step.callerInfo);
      } else {
        // Three equally-likely fault injection modes:
        //   0 — error only (skip actual call)
        //   1 — real call, then overwrite results with error
        //   2 — real call executed twice (duplicate delivery)
        // 三种模式分别覆盖没有执行、执行结果未知和同一请求重复到达。
        switch (folly::Random::rand32(3)) {
          // 未发送时存储状态保持原样。
          case 0:
            // 仅填入模拟错误，让事务框架决定是否重新尝试。
            doInject();
            break;
          // 模拟存储可能已经生效但客户端未收到可靠答复。
          case 1:
            // 必须先等真实更新完成，随后才能替换返回值。
            co_await ctx->multiUpdate(updateOps, failFastIfChainUnavailable, step.callerInfo);
            // 覆盖本地应答不会撤销已经生效的更新。
            doInject();
            break;
          // 重复投递时第二轮可能因第一轮已改变版本而发生条件冲突。
          default:  // case 2
            // 等第一轮结束再复用同一批描述符，避免两轮同时写结果。
            co_await ctx->multiUpdate(updateOps, failFastIfChainUnavailable, step.callerInfo);
            // 清除第一次应答，原来的新旧标签保持不变。
            doResetResults();
            // 用相同条件再发一次，向上层暴露第二次的实际结果。
            co_await ctx->multiUpdate(updateOps, failFastIfChainUnavailable, step.callerInfo);
            break;
        }
      }
      // 仅检查最终可见的逐项应答，统一转换更新时的缺块错误。
      checkUpdateResult(updateOps);
    }
  }

  /// Execute each update independently in parallel (not atomically batched).
  /// Used for EC fragment writes where each fragment goes to a different chain.
  /// Factor = batch size so that per-IO injection probability is reduced proportionally.
  // 并行提交独立分片更新，跨链部分成功由写入或回收逻辑判断。
  CoTask<void> batchUpdate(std::span<UpdateOp> updateOps, bool failFastIfChainUnavailable, const IOStepTag &step) {
    // 没有目标链时无需安排更新或设置注入因子。
    if (updateOps.empty()) co_return;
    // 统计整个分片步骤的耗时和操作数，重放仍属于同一步骤。
    monitor::ScopedLatencyWriter lat(io_latency, step.tagSet);
    io_num_ops.addSample(updateOps.size(), step.tagSet);
    // 按独立更新数缩小当前作用域内的注入概率。
    FAULT_INJECTION_SET_FACTOR(updateOps.size());
    // 命中一次注入后在整批失败和重复执行之间选择。
    if (FAULT_INJECTION()) {
      // 此分支不触及存储，只在本地模拟各项失败。
      if (folly::Random::oneIn(2)) {
        // Error only (skip actual call).
        // 逐个覆盖分片操作的返回值，不能让未提交项看似成功。
        for (auto &update : updateOps) {
          // 为模拟失败保留对应写片、重建或回收步骤。
          update.callerInfo = step.callerInfo;
          // 填入超时或批次中止状态，交由上层计算失败数。
          update.result = makeError(
              hf3fs::RandomUtils::randomSelect(
                  std::vector<status_code_t>{StorageClientCode::kTimeout, StorageClientCode::kAbortedByBatch}),
              "fault injection");
        }
      } else {
        // Execute twice (duplicate delivery).
        // 第一轮可能只写成部分分片，必须等其结束才能重用操作数组。
        co_await ctx->batchUpdate(updateOps, failFastIfChainUnavailable, step.callerInfo);
        // 依次清空所有链的结果，包括首轮失败的项。
        for (auto &update : updateOps) {
          // 仅重置返回状态，保留分片地址及比较标签。
          update.resetResult();
        }
        // 再次提交整批，已写成的分片可由返回的版本标签识别。
        co_await ctx->batchUpdate(updateOps, failFastIfChainUnavailable, step.callerInfo);
      }
    } else {
      // 正常路径按各链独立派发，等待结束不代表每片都已写成。
      co_await ctx->batchUpdate(updateOps, failFastIfChainUnavailable, step.callerInfo);
    }
    // 逐片检查最终版本和错误码，保留部分成功供调用方判定。
    checkUpdateResult(updateOps);
  }

  /// Sanity-check update results and record chunk-level IO metrics (Layer 4b).
  /// Success-path metrics are accumulated in chunkIO and flushed at transaction end.
  // 在业务判断前核实存储返回的版本约定，并区分读取缺失与更新缺失。
  void checkUpdateResult(std::span<UpdateOp> updateOps) {
    // 各分片结果可能不同，逐项检查以保留具体失败原因。
    for (auto &update : updateOps) {
      // 长度字段持有值表示操作成功，零字节删除也进入此分支。
      if (update.result.lengthInfo) {
        // 除删除外成功写入必须有标签，否则无法确认提交版本。
        XLOGF_IF(FATAL,
                 update.updateType != UpdateType::REMOVE && update.result.etag.empty(),
                 "ETag is empty after successful update, updateType={}",
                 (int)update.updateType);
        // 从块号前缀区分正文、元数据、回收记录和分片。
        auto type = kvChunkMetricType(update.chunkId);
        // 删除只增加操作次数，不把被删除的长度算成写入流量。
        int64_t bytes = (update.updateType != UpdateType::REMOVE) ? *update.result.lengthInfo : 0;
        // 成功量先累积在当前操作中，回调结束时统一上报。
        chunkIO.addWrite(type, 1, bytes);
      } else {
        // 失败时根据存储错误核对该条件操作应返回的标签。
        switch (update.result.lengthInfo.error().code()) {
          // 更新目标缺失时没有可用于比较的当前版本。
          case StorageClientCode::kChunkNotFound:
            // 缺块却带有标签会使后续重试误以为目标已存在。
            XLOGF_IF(FATAL, !update.result.etag.empty(), "kUpdateChunkNotFound but ETag is not empty");
            // 允许匹配或创建时缺块应转为创建，返回缺失违反此约定。
            XLOGF_IF(FATAL,
                     update.flags & UpdateFlags::TagMatchOrCreate,
                     "BUG: TagMatchOrCreate was set but storage returned ChunkNotFound");
            // 使用更新专属错误码，避免上层把条件更新失败解释为普通读未命中。
            update.result.lengthInfo = makeError(StorageClientCode::kUpdateChunkNotFound);
            break;
          // 创建冲突时需区分前次成功和其他写入占用。
          case StorageClientCode::kChunkAlreadyExists:
            // 必须带回现有版本，分片写才能判断是否已写入自己的标签。
            XLOGF_IF(FATAL, update.result.etag.empty(), "kChunkAlreadyExists but ETag is empty");
            break;
          // 比较失败表示目标存在但当前标签与预期不同。
          case StorageClientCode::kChunkETagMismatch:
            // 仅创建请求碰到已有块应报告已存在，不能报告旧标签不符。
            XLOGF_IF(FATAL,
                     update.flags & UpdateFlags::FailIfExists,
                     "FailIfExists but get ChunkETagMismatch instead of ChunkAlreadyExists");
            // 缺少实际标签就无法以最新观察值构造下一轮条件写。
            XLOGF_IF(FATAL, update.result.etag.empty(), "ChunkETagMismatch but ETag is empty");
            break;
        }
        // 按块类型取得标签，使用转换后的错误码即时记录失败。
        const auto &chunkTag = ioTagCache.chunkTag(kvChunkMetricType(update.chunkId));
        io_write_failed.addSample(1, errorTagSet(chunkTag, update.statusCode()));
      }
    }
  }

  /// Sanity-check read results and record chunk-level IO metrics (Layer 4b).
  /// Success-path metrics are accumulated in chunkIO and flushed at transaction end.
  // 检查读成功的版本约束，缺失和其他错误仍由各业务路径分别解释。
  void checkReadResult(std::span<ReadIO> readIOs) {
    // 同链多块和跨链多片都要逐项判断，不能用首项代表整批。
    for (auto &read : readIOs) {
      // 有返回长度即为读成功，内容是否属于目标版本仍需上层确认。
      if (read.result.lengthInfo) {
        // 成功却缺少版本会使后续校验和条件修复失去比较依据。
        XLOGF_IF(FATAL, read.result.etag.empty(), "ETag is empty after successful read, {}", read.result);
        // 以实际读取字节数累计流量，避免按申请容量多计。
        chunkIO.addRead(kvChunkMetricType(read.chunkId), 1, *read.result.lengthInfo);
      } else {
        // 读取失败按块类型和原始状态码计数，普通未命中也保留原始缺块状态。
        const auto &chunkTag = ioTagCache.chunkTag(kvChunkMetricType(read.chunkId));
        io_read_failed.addSample(1, errorTagSet(chunkTag, read.statusCode()));
      }
    }
  }

  /// List chunks on a chain.
  // 按指定链的起止块号和本页处理上限构造降序扫描请求。
  ListChunksOp createListChunksOp(ChainId chainId,
                                  const ChunkId &chunkIdBegin,
                                  const ChunkId &chunkIdEnd,
                                  uint32_t maxNumChunkIdsToProcess) {
    // 将区间和数量交给存储客户端，调用者仍可在提交前指定首选目标。
    return client.createListChunksOp(chainId, chunkIdBegin, chunkIdEnd, maxNumChunkIdsToProcess);
  }

  /// List chunks. Uses wait() internally — must not overlap with other IO operations.
  /// With fault injection support (mirrors blob client).
  // 在事务内等待列举完成，实际分页数据与错误保存在各操作的结果字段。
  CoTask<void> listChunks(std::span<ListChunksOp> ops) {
    // 空页请求数组无需让事务进入等待状态。
    if (!ops.empty()) {
      // 故障分支不发往存储，直接模拟本页列举失败。
      if (FAULT_INJECTION()) {
        // 每个区间都必须带回独立错误，避免被当作空区间。
        for (auto &op : ops) {
          // 超时和服务端错误沿正常的分页错误路径返回。
          op.result =
              makeError(hf3fs::RandomUtils::randomSelect(
                            std::vector<status_code_t>{StorageClientCode::kTimeout, StorageClientCode::kServerError}),
                        "fault injection");
        }
      } else {
        // 用本批身份和读选项发起列举，通过上下文等待使调度器知道事务暂时阻塞。
        auto result = co_await ctx->wait(client.listChunks(ops, userInfo, options.read()));
        // 外层调用应正常结束，各链列举失败由调用方另查各自的状态码。
        XLOGF_IF(FATAL, !result, "BUG");
      }
    }
  }

  /// Wait for an externally-created coroutine to complete within the current
  /// transaction context.
  ///
  /// IMPORTANT constraints:
  /// - wait() submits the pending IO batch and then suspends until `task` completes.
  ///   Therefore it MUST NOT be called concurrently with another wait() or any
  ///   other IO operation (multiRead/multiUpdate/batchRead/...) — doing so
  ///   would corrupt the IO batch.
  /// - Callers must ensure that all prior IO operations have completed before
  ///   calling wait(), and must not issue new IOs until wait() returns.
  // 等待独立任务时不能在同一上下文并发提交其他等待或 I/O。
  template <typename T>
  CoTask<T> wait(CoTask<T> task) {
    // 转移任务给框架，队列模式在挂起和恢复时通知调度器，直连模式直接等待。
    return ctx->wait(std::move(task));
  }
};

// ============================================================================
// Per-table config — data layout fields are mandatory; hot-updatable fields
// are optional and fall back to KvCacheClientConfig defaults.
// Keep configuration changes in sync with kvcache_client_config.toml.example.
// ============================================================================

// ----------------------------------------------------------------------------
// Optional per-table EC group allocator. For selected keys, writeEC allocates a group from the
// configured EC chain table and records it in meta.ec_groups. Other keys use implicit CrEcMapping
// with empty meta.ec_groups. Disabling the allocator or setting key_ratio to zero preserves legacy placement.
// Keep configuration changes in sync with kvcache_client_config.toml.example.
// ----------------------------------------------------------------------------
// 表可选择为部分对象单独记录 EC 组，其余对象继续按 CR 链推导布局。
class PerBlobEcGroupConfig : public ConfigBase<PerBlobEcGroupConfig> {
 public:
  // When disabled, all writes to this table use implicit placement.
  // 关闭后新写不分配显式组，已有对象仍可按持久化的组描述读取。
  CONFIG_HOT_UPDATED_ITEM(enabled, false);
  // First filter: fraction of eligible roots in [0.0, 1.0]. The default 1.0 accepts all roots.
  // Below 1.0, hash(root) < root_ratio selects an entire tree for the second filter.
  // 确定性选择先按根键散列筛整棵树，默认所有根都进入下一轮。
  CONFIG_HOT_UPDATED_ITEM(root_ratio, 1.0, [](auto v) { return v >= 0.0 && v <= 1.0; });
  // Second filter: select per-blob placement when hash(physicalKey) falls in [0, key_ratio).
  // The ratio ranges from 0.0 to 1.0. Other keys use implicit placement.
  // 再按传给选择函数的逻辑键散列筛选，默认零比例不选显式组。
  CONFIG_HOT_UPDATED_ITEM(key_ratio, 0.0, [](auto v) { return v >= 0.0 && v <= 1.0; });
  // Hot updates to the EC chain table affect only new writes. Reads resolve encoding parameters
  // from meta.ec_groups recorded at write time, independently of the current configuration.
  // 指定新分片组所在的 EC 链表，编号为零不能生成有效的显式分配配置。
  CONFIG_HOT_UPDATED_ITEM(chain_table_id, flat::ChainTableId(0));
  // 显式组记录固定表版本，后续读按记录中的版本查链。
  CONFIG_HOT_UPDATED_ITEM(chain_table_version, flat::ChainTableVersion(0));
  // 数据片数 k 决定切分正文的片长和解码所需的匹配片数。
  CONFIG_HOT_UPDATED_ITEM(data_fragments, uint8_t(10));   // k
  // 冗余片数 m 与 k 共同决定链表中每组占用的连续链数。
  CONFIG_HOT_UPDATED_ITEM(parity_fragments, uint8_t(2));  // m
  // 算法随组描述写入元数据，使读端按写入时的编码方式还原数据。
  CONFIG_HOT_UPDATED_ITEM(encoding_type, EncodingType::ISA_L_RS_CAUCHY);
  // By default, map each CR group to the EC group with the same index for F=1. For F>1, use
  // key-based selection within a pool of adjacent partitions. Random groups are for tests only.
  // 随机选组会使迁移目标不确定，因此迁移入口拒绝启用此模式的分配器。
  CONFIG_HOT_UPDATED_ITEM(random_group_id, false);
  // Number of CR chains per EC group, as in CrEcMapping.crGroupSize. For F=1, groupIdx =
  // crChainIdx / cr_group_size. Must be positive in deterministic mode and is unused in random mode.
  // 确定性选组以此数量划分 CR 链，未扩散时用链下标整除它得到组号。
  CONFIG_HOT_UPDATED_ITEM(cr_group_size, 0u);
  // Adjacent CR partitions sharing EC groups. One preserves the original mapping. Larger values require
  // hash_v3, chains_per_tree divisible by cr_group_size, a CR table divisible by chains_per_tree,
  // and a partition count divisible by F.
  // 指定共享候选组的相邻分区数，超过一时还需核对路由中的分区和映射。
  CONFIG_HOT_UPDATED_ITEM(ec_spread_factor, 1u, [](auto v) { return v > 0; });
  // Tests only. Bypass both shouldUsePerBlobEc filters and choose implicit or per-blob placement
  // with equal probability on every write to exercise overwrites across modes. Keep false in production
  // to ensure repeated writes to the same key use stable placement.
  // 开启后按等概率选择显式或隐式布局，跳过根键和逻辑键的比例筛选。
  CONFIG_HOT_UPDATED_ITEM(random_mode_select, false);
};

// 每表声明寻址布局及可选覆盖值，未指定的热更新项由全局配置补齐。
class KvTableConfig : public ConfigBase<KvTableConfig> {
 public:
  // Required table name.
  // 表名既是配置索引也是物理键前缀，业务入口还会校验长度和分隔符。
  CONFIG_ITEM(name, std::string(""));

  // Set these layout fields separately for each table.
  // 指定每棵树的 CR 链数，零值无法形成有效的分区。
  CONFIG_ITEM(chains_per_tree, 0u, [](auto v) { return v > 0; });   // Required, must be positive
  // 指定元数据所在的 CR 链表，批次按此编号向路由快照查表。
  CONFIG_ITEM(cr_chain_table_id, flat::ChainTableId(0));            // Required
  // 固定版本可保持链下标含义稳定，路由查询遇到零版本会选最新表。
  CONFIG_ITEM(cr_chain_table_version, flat::ChainTableVersion(0));  // Required

  // Chain mapping policy (default hash_v1).
  // 名称决定键到 CR 链的映射算法，客户端重建快照时才构造对应实现。
  CONFIG_ITEM(chain_mapper, std::string("hash_v1"));

  // Optional per-blob EC group allocator.
  // writeEC selects groups deterministically by key when enabled. Otherwise it uses implicit CrEcMapping.
  // 非空新写达到 EC 阈值后才选择分组方式，迁移已有 EC 对象时也用此配置计算目标组。
  CONFIG_OBJ(per_blob_ec_group, PerBlobEcGroupConfig);

  // Hot-reloadable table settings inherit global defaults unless overridden.
  // 非空正文达到该表阈值就走 EC，未设置时继承全局字节数。
  CONFIG_HOT_UPDATED_ITEM(direct_write_ec_threshold, std::optional<Size>(std::nullopt));
  // 覆盖写前允许的不可用链数及提交前可容忍的分片失败数。
  CONFIG_HOT_UPDATED_ITEM(max_tolerated_failures, std::optional<uint32_t>(std::nullopt));
  // 限制覆盖已提交版本的最小存续时间，按元数据创建时间判断。
  CONFIG_HOT_UPDATED_ITEM(overwrite_existing_after, std::optional<Duration>(std::nullopt));
  // 新 EC 组覆盖全部在途旧链时按此时长保护旧写者，未配置时继承全局值。
  CONFIG_HOT_UPDATED_ITEM(overwrite_in_progress_after, std::optional<Duration>(std::nullopt));
  // 无法完全覆盖在途分片时延迟接管，减少旧写稍后留下孤片的风险。
  CONFIG_HOT_UPDATED_ITEM(preempt_inprogress_write_after, std::optional<Duration>(std::nullopt));
  // 扫描发现疑似在写的 GC 记录时，按此等待期决定是否尝试接管。
  CONFIG_HOT_UPDATED_ITEM(gc_mark_started_after, std::optional<Duration>(std::nullopt));
  // 覆盖本表成功解码后尝试修复确定坏片的概率。
  CONFIG_HOT_UPDATED_ITEM(enable_reconstruct_on_read, std::optional<double>(std::nullopt));
  // 决定首轮从可用链中优先取数据片的概率，降低需要解码的机会。
  CONFIG_HOT_UPDATED_ITEM(ec_read_prefer_data_fragments, std::optional<double>(std::nullopt));
  // 在恢复所需的 k 片之外多取若干片，以减少首轮不足时的补读。
  CONFIG_HOT_UPDATED_ITEM(ec_read_extra_fragments, std::optional<uint32_t>(std::nullopt));
  // 普通单目标读可在查元数据时预读的 CR 正文字节数，零表示不预读。
  CONFIG_HOT_UPDATED_ITEM(read_cr_buffer_size, std::optional<Size>(std::nullopt));
  // 覆盖本表元数据读取长度和序列化写入上限，不改变 GC 块容量。
  CONFIG_HOT_UPDATED_ITEM(max_meta_chunk_size, std::optional<Size>(std::nullopt));
  // Per-table uid override — overrides the uid from the UserInfo passed to KvCacheClient constructor.
  // Use this to isolate storage quota/permission accounting per table.
  // 表级身份优先于全局 uid，未指定时继承快照中的全局值。
  CONFIG_HOT_UPDATED_ITEM(uid, std::optional<flat::Uid>(std::nullopt));
  // 指定本表读和检查使用的校验策略，写事务的底层读仍强制校验。
  CONFIG_HOT_UPDATED_ITEM(enable_checksum_on_read, std::optional<bool>(std::nullopt));
  // 仅影响只取元数据的请求，开启后直接批读并自行组织外层重试。
  CONFIG_HOT_UPDATED_ITEM(enable_check_fast_path, std::optional<bool>(std::nullopt));
  // 检查需更新次访问时间时，可并发发起两路读，分别优先选择链头和链尾。
  CONFIG_HOT_UPDATED_ITEM(check_update_all_replicas_access_ts, std::optional<bool>(std::nullopt));
  // 完整读需更新主访问时间时，可让头尾两路都读取元数据。
  CONFIG_HOT_UPDATED_ITEM(read_update_all_replicas_access_ts, std::optional<bool>(std::nullopt));

  // Read side effects
  // 剩余时间不足时跳过读后重建或延后清片，零值允许继续尝试。
  CONFIG_HOT_UPDATED_ITEM(read_side_effect_skip_threshold, std::optional<Duration>(std::nullopt));

  // Access time protection during removal
  // 强删保护期为正时，从当前秒数扣除保护期的整秒数，下限为零，主、次访问时间都不能晚于该值。
  CONFIG_HOT_UPDATED_ITEM(force_remove_min_access_age, std::optional<Duration>(std::nullopt));

  // Removed migration scheme: accept and ignore historical configuration nodes.
  // 兼容旧迁移配置的解析，这些字段不参与当前的 EC 布局迁移。
  CONFIG_DEPRECATED(migration_source_table,
                    parallel_read_migration_source,
                    background_migration,
                    enable_migration_on_read,
                    remove_migration_source_on_delete);

 public:
  // Runs at the end of every update, including the per-element rebuild inside the
  // table_configs vector. Unlike per-item checkers (which only fire when the key is
  // present in the TOML), this catches required keys that are MISSING entirely.
  // 整表校验还能捕获配置文件完全省略的必需字段及跨字段冲突。
  Result<Void> overallValidate() const override {
    // 缺省表名为空，不能作为有效表快照的索引。
    if (name().empty()) {
      // 拒绝本次配置，避免将空名称用于物理键命名空间。
      return makeError(StatusCode::kConfigValidateFailed, "table config: 'name' is required and must not be empty");
    }
    // 即使未显式给出该项，也要拦截未被单项检查器验证的零值。
    if (chains_per_tree() == 0) {
      // 错误中带表名，便于定位缺少树宽的配置项。
      return makeError(StatusCode::kConfigValidateFailed,
                       fmt::format("table '{}': 'chains_per_tree' is required and must be > 0", name()));
    }
    // 一次取出本表的分组设置，联合检查映射算法和布局约束。
    const auto &pb = per_blob_ec_group();
    // 分区池必须至少包含一个分区，后续选组需要用该值取模。
    if (pb.ec_spread_factor() == 0) {
      // 零扩散因子即使在分配器未开启时也不能通过整表校验。
      return makeError(StatusCode::kConfigValidateFailed, "ec_spread_factor must be > 0");
    }
    // 只有启用显式组且跨分区分散时才要求以下固定布局。
    if (pb.enabled() && pb.ec_spread_factor() > 1) {
      // 扩散依赖 hash_v3 的分区下标和可重复的选组结果。
      if (chain_mapper() != "hash_v3" || pb.random_group_id() || pb.random_mode_select()) {
        // 其他映射算法或随机选择会使同一键无法稳定重算目标组。
        return makeError(StatusCode::kConfigValidateFailed,
                         "EC spread requires hash_v3 and deterministic per-blob selection");
      }
      // CR 链表编号和版本都要固定，避免最新版本变化后重新解释分区。
      if (cr_chain_table_id() == flat::ChainTableId(0) || cr_chain_table_version() == flat::ChainTableVersion(0)) {
        // 在查实际链表之前先拒绝没有固定 CR 布局的扩散配置。
        return makeError(StatusCode::kConfigValidateFailed,
                         "EC spread requires a non-zero CR table id and pinned version");
      }
      // EC 表也需固定，数据片和校验片各至少两片且分组除数为正。
      if (pb.chain_table_id() == flat::ChainTableId(0) || pb.chain_table_version() == flat::ChainTableVersion(0) ||
          pb.data_fragments() <= 1 || pb.parity_fragments() <= 1 || pb.cr_group_size() == 0) {
        // 布局不完整时拒绝扩散配置，不能静默改用另一套选组规则。
        return makeError(StatusCode::kConfigValidateFailed, "EC spread requires a valid per-blob EC layout");
      }
      // 每个树分区必须恰好分成整数个 CR 组，才能保留分区内组号。
      if (chains_per_tree() % pb.cr_group_size() != 0) {
        // 报出树宽和组宽，指出哪一组配置无法整除。
        return MAKE_ERROR_F(StatusCode::kConfigValidateFailed,
                            "chains_per_tree ({}) must be a multiple of cr_group_size ({})",
                            chains_per_tree(),
                            pb.cr_group_size());
      }
    }
    // 本地字段约束通过后，扩散所需的实际链数和映射仍由快照重建核实。
    return Void{};
  }
};

/// Resolved config — all fields populated after merging per-table overrides with defaults.
/// Resolved per-blob EC group allocator — present only when the per-table
/// allocator is enabled. Groups all attributes needed to allocate a per-blob
/// EC group and to decide (by key) whether a write uses one.
// 写入和迁移共享显式组配置，未启用、回滚或非扩散布局的基础参数无效时回退到隐式映射。
struct ResolvedPerBlobEcGroup {
  // 分配时查找的 EC 链表编号也会记入新组。
  flat::ChainTableId chain_table_id;
  // 按此版本取得连续链数组，避免分配时随最新表漂移。
  flat::ChainTableVersion chain_table_version;
  // 编码器用 k 计算每片需要容纳的原始数据量。
  uint8_t data_fragments;    // k
  // 分配器把 m 个冗余位置也计入每组占用的链宽。
  uint8_t parity_fragments;  // m
  // 与片数共同构造可持久化的编解码参数。
  EncodingType encoding_type;
  // First-level (root) gate fraction [0.0, 1.0]. >= 1.0 → no root gating.
  // 小于一时先按根键筛选，同根对象共享第一层判定。
  double root_ratio;
  // Second-level (key) fraction [0.0, 1.0] that use a per-blob EC group (deterministic on key).
  // 通过根筛选的键再按此比例决定是否单独保存 EC 组。
  double key_ratio;
  // EC group selection: false → deterministic by CR group; true → random (testing only).
  // 只控制在候选表中如何选组号，与是否采用显式布局是两个决定。
  bool random_group_id;
  // CR chains per group; F=1 selects crChainIdx / cr_group_size.
  // 用 CR 链在表内的下标计算组号，不能直接拿链编号相除。
  uint32_t cr_group_size;
  // Testing only: true → pick implicit/per-blob at random per write (50%) instead of the
  // deterministic gate, so overwrites of the same blob flip-flop between modes.
  // 随机选择布局时忽略两级比例，写入上下文仍会保存首次决定。
  bool random_mode_select;
  // 值为一时保持原组号，较大时按键在相邻分区中选择相同局部组号。
  uint32_t ec_spread_factor = 1;
};

// 每个已配置表有一份合并后的快照，批次持有它直到所有重试结束。
struct ResolvedTableConfig {
  // 参与分区扩散时的散列，也用于标识这份快照所属的表。
  std::string table_name;
  // 保留配置中的算法名，外部查询可以展示实际选用的映射策略。
  std::string chain_mapper_name;
  // 以逻辑字节数区分 CR 和 EC，空对象始终使用 CR 元数据。
  Size direct_write_ec_threshold;
  // 同时约束写前链可用性检查和写片结束后的失败计数。
  uint32_t max_tolerated_failures;
  // 旧版本年龄小于正的保护时长时拒绝覆盖，回滚期间已提交的显式组对象例外。
  Duration overwrite_existing_after;
  // 能原地替换全部在途片时，用 GC 记录年龄判断是否已过保护期。
  Duration overwrite_in_progress_after;
  // 强删、CR 写和覆盖不全的 EC 写按此较保守的年龄判断是否接管。
  Duration preempt_inprogress_write_after;
  // 扫描方在保护期结束后才能用旧 GC 标签将疑似写入转为清理状态。
  Duration gc_mark_started_after;
  // 键映射器取得的每树链数也用于计算扩散时的分区边界。
  uint32_t chains_per_tree;
  // 事务和快速检查在选链之前均按此编号读取 CR 表。
  flat::ChainTableId cr_chain_table_id;
  // 查找指定版本失败会令该批无法寻址，零版本按路由规则取最新。
  flat::ChainTableVersion cr_chain_table_version;
  // Per-blob EC group allocator — nullopt when the per-table allocator is disabled.
  // 有值才会评估显式组选择条件，缺省时按全局 CR 到 EC 映射写入。
  std::optional<ResolvedPerBlobEcGroup> per_blob_ec_group;
  // 修复采样通过后仍要检查全客户端带宽和当前读的剩余时间。
  double enable_reconstruct_on_read;
  // 首轮优先数据片的概率，未选中时使用上下文种子打乱候选片。
  double ec_read_prefer_data_fragments;
  // 首轮额外读取数受可用链数限制，匹配片够 k 个即可解码。
  uint32_t ec_read_extra_fragments;
  // 全量补读单独控制链不可用时是否快速失败，首轮固定快速失败。
  bool ec_read_full_scan_fail_fast_if_chain_unavailable;
  // 预读长度还受用户缓冲区限制，双目标元数据读不附带预读。
  Size read_cr_buffer_size;
  // 批次入口将其写入各执行包装器，快速检查直接使用它构造读取。
  Size max_meta_chunk_size;
  // 按配置名创建的映射实例将表、键和链数组转换为链号与表内下标。
  std::shared_ptr<KvChainMapper> chain_mapper;
  /// Resolved uid: per-table > global config > nullopt (use userInfo_.uid at call time).
  // 合并后的可选存储身份，未设置时保留默认用户信息。
  std::optional<flat::Uid> uid;
  // 读路径据此决定是否核对正文校验值，版本匹配仍独立执行。
  bool enable_checksum_on_read;
  // 仅在只查元数据时选择绕过事务调度的实现。
  bool enable_check_fast_path;
  // 检查时若未禁用时间更新，则据此决定是否双路更新次访问时间。
  bool check_update_all_replicas_access_ts;
  // 完整读允许更新主访问时间且此项开启时，首轮只发两路元数据读，不预读正文。
  bool read_update_all_replicas_access_ts;
  // Read side effects
  // 与单调时钟截止点配合，给返回读结果预留时间。
  Duration read_side_effect_skip_threshold;
  // Access time protection during removal
  // 强删将其换算成截止秒，先本地检查，再把两项时间上限交给存储。
  Duration force_remove_min_access_age;
  // Global rollback flag from KvCacheClientConfig::per_blob_ec_rollback.
  // 回滚时隐藏显式组对象，允许跳过这类已提交对象的普通覆盖等待期。
  bool per_blob_ec_rollback;
  // Pre-built IO tag caches — one per API type, built in rebuildResolvedTableConfigs().
  // 以接口枚举值直接索引步骤标签，批内每个事务只借用对应的一项。
  std::array<IOTagCache, static_cast<size_t>(KvApiType::kCount)> ioTagCaches;
};

/// Entry for fast-path check: resolved routing for one blob.
// 快速检查只为校验和选链成功的请求建立条目，重试时直接复用。
struct CheckEntry {
  // 保存原请求下标，使压缩后的待查集合仍能回填各自独占的结果槽。
  size_t reqIdx;          // Index into the original reqs[]
  // 指向存放该键元数据的链，重试只需重新构造读操作。
  flat::ChainId chainId;  // Primary chain
  // 已包含表前缀的基础块号，构造检查请求时转换为元数据块号。
  ChunkId blobId;         // Primary blob id
};

/// Immutable context shared across all batch read rounds in a single checkFastPath call.
// 将快速检查各轮共用的只读输入绑在一起，外层协程持有被引用的对象。
struct CheckBatchContext {
  // 提供元数据读取上限以及回滚时隐藏显式组的规则。
  const ResolvedTableConfig &config;
  // 待重试下标先索引此数组，再由条目找回原请求位置。
  const std::vector<CheckEntry> &entries;
  // 默认、链头和链尾读取都使用本批解析出的用户身份。
  const flat::UserInfo &userInfo;
  // 包含校验和单次读重试策略，两路读取分别复制后修改目标偏好。
  const ReadOptions &readOptions;
  // 跳过访问时间更新时不设标志，否则只请求更新元数据的次访问时间。
  ReadFlags metaReadFlags;
  // 两路并行读完后先处理首选链头的一路，命中、未命中和永久错误均不再用另一路替换。
  bool updateAllReplicasAccessTs;
  // 每批分配一个编号，把各轮各目标的调用信息关联到最终错误汇总。
  uint64_t checkId;
};

// ============================================================================
// KvCacheClientConfig — client configuration
// Keep configuration changes in sync with kvcache_client_config.toml.example.
// ============================================================================

// 客户端全局配置提供表级缺省值及跨表共享的限流、重试和日志策略。
class KvCacheClientConfig : public ConfigBase<KvCacheClientConfig> {
 public:
  // Global defaults with optional per-table overrides.

  /// Global emergency rollback for per-blob EC groups. Hot-reloadable and off by default.
  /// All new writes use implicit placement. Reads and checks report per-blob data as missing.
  /// Writes can replace existing per-blob data immediately, regardless of overwrite_existing_after.
  // 启用后新 EC 写改走隐式映射，读与检查将显式组视为未命中。
  CONFIG_HOT_UPDATED_ITEM(per_blob_ec_rollback, false);

  /// Blobs smaller than this threshold are stored as CR (DataChunk).
  /// Blobs >= this threshold are stored as EC fragments.
  // 默认非空对象达到 64 KB 才直接编码，零长度即使阈值为零也只写元数据。
  CONFIG_HOT_UPDATED_ITEM(direct_write_ec_threshold, 64_KB);

  /// Maximum number of EC fragment write failures tolerated.
  /// Must be < parityFragments (m).
  // 默认不允许写片失败，超过容忍数时不能进入发布新元数据的阶段。
  CONFIG_HOT_UPDATED_ITEM(max_tolerated_failures, 0u);

  /// Overwrite decision: existing blob's timestamp must be older than this age to allow overwrite.
  /// Set to 0 to always overwrite (last-writer-wins).
  // 默认保护创建后 30 秒内的版本，设为零只取消年龄限制，仍有版本比较。
  CONFIG_HOT_UPDATED_ITEM(overwrite_existing_after, 30_s);

  /// Overwrite decision: GcChunk's timestamp must be older than this age to allow overwrite
  /// of an in-progress write. Protects active writers from being preempted.
  /// This is the IN-PLACE case: an implicit write overwrites the old fragments on the same mapping
  /// chains, so preempting it leaves no orphans — a small value is safe.
  // 新组覆盖其他写者的全部在途链时，默认保护旧写者 30 秒，按 GC 记录的时间戳计算。
  CONFIG_HOT_UPDATED_ITEM(overwrite_in_progress_after, 30_s);

  /// Conservative takeover threshold for an in-progress write whose preemption would leave orphans.
  /// The leak: an out-of-place writer (per-blob writeEC / migration, fragments on disjoint chains) does
  /// not learn it was preempted until it tries to commit, so taking it over too early lets our cleanup
  /// delete its not-yet-written fragments and drop the GcChunk reference; the writer then finishes
  /// writing fragments that no GcChunk references — a permanent orphan leak (GC only scans GcChunks).
  /// So this must be large enough that the original writer has almost certainly committed or died; keep
  /// it on the same scale as gc_mark_started_after. Applied to:
  ///   - writeImpl: only when taking over a GcChunk with foreign pendingGroups (out-of-place write).
  ///     An in-place implicit overwrite (no pendingGroups) CAS-overwrites old fragments and leaves no
  ///     orphans, so it uses the smaller overwrite_in_progress_after instead.
  ///   - removeForceImpl: ALWAYS — force remove writes no new data, so it never gets the in-place
  ///     "no orphans" benefit; preempting any in-progress writer early is purely destructive and racy.
  // 无法全覆盖时延迟接管，以免清理结束后旧写又在其他链上留下无引用分片。
  CONFIG_HOT_UPDATED_ITEM(preempt_inprogress_write_after, 300_s);

  /// GC scan: a GcChunk with started=false is considered stale (writer abandoned) after this age.
  /// GC scanner will CAS it to started=true and proceed to clean up the EC fragments.
  /// Should be significantly larger than overwrite_in_progress_after to avoid racing with active writers.
  // GC 按记录时间等待疑似写者，到期后仍须通过版本比较才能接管。
  CONFIG_HOT_UPDATED_ITEM(gc_mark_started_after, 300_s);

  /// Probability [0.0, 1.0] to attempt reconstruct-on-read for inconsistent EC fragments.
  /// 1.0 = always attempt (old true), 0.0 = never attempt (old false).
  // 只对已能恢复正文且发现确定坏片的读采样，零概率关闭读后修复。
  CONFIG_HOT_UPDATED_ITEM(enable_reconstruct_on_read, 1.0, [](auto v) { return v >= 0.0 && v <= 1.0; });

  /// Reconstruct write bandwidth limit (bytes/sec). 0 = unlimited.
  // 按待修片数乘片长扣减跨表共享的每秒字节预算，零表示不限速。
  CONFIG_HOT_UPDATED_ITEM(reconstruct_write_bandwidth_limit, 500_MB);

  /// Burst window for reconstruction writes, in seconds. The budget is bandwidth_limit * burst_seconds
  /// bytes. At 100 MB/s, a 0.5 s window allows 50 MB immediately, then 100 MB/s. Shorter windows
  /// smooth traffic but may defer large reconstructions. Longer windows allow larger bursts.
  /// A single reconstruction larger than the budget can still proceed to prevent starvation.
  // 正数秒数与带宽相乘决定令牌桶可积攒的突发字节量。
  CONFIG_HOT_UPDATED_ITEM(reconstruct_write_bandwidth_burst_seconds, 0.2, [](auto v) { return v > 0.0; });

  /// Probability [0.0, 1.0] to prefer data fragments (indices 0..k-1) on EC read.
  /// 1.0 (default): always prefer data fragments, avoid decode overhead.
  /// 0.0: always randomly shuffle available fragments and pick k (better load distribution).
  /// In between: probabilistically choose the strategy per request.
  // 默认优先读数据片以减少解码，降低比例可分散读取负载。
  CONFIG_HOT_UPDATED_ITEM(ec_read_prefer_data_fragments, 1.0, [](auto v) { return v >= 0.0 && v <= 1.0; });

  /// Number of extra EC fragments to read speculatively beyond the minimum k.
  /// When > 0, the normal read path reads k + extra fragments, tolerating up to
  /// 'extra' individual fragment failures (timeout, mismatch, chain down) without
  /// falling back to a full-scan of all k+m fragments.
  /// Must be <= m (parity count). Clamped to available chain count at runtime.
  /// Default 0 preserves existing behavior (read exactly k).
  // 额外分片让首轮能容忍部分失败，默认只请求解码所需的数量。
  CONFIG_HOT_UPDATED_ITEM(ec_read_extra_fragments, 0u);

  /// EC read full-scan: when a read fails with kChainUnavailable, treat it as a permanent
  /// error (abandon immediately, no retry) instead of retrying. Default false.
  /// The normal readEC path always fail-fasts on chain unavailable; this switch only
  /// tunes the full-scan path.
  /// Normally leave this fallback switch unchanged.
  // 只控制补读遇到链不可用时的策略，关闭时允许下层按配置重试。
  CONFIG_HOT_UPDATED_ITEM(ec_read_full_scan_fail_fast_if_chain_unavailable, false);

  /// Maximum buffer size for the speculative CR DataChunk read in readImpl.
  /// 0 (default) = do NOT speculatively read the DataChunk; readAndValidateCRData then re-reads it.
  /// When set to a positive value, the initial readCR reads at most this many bytes for the
  /// DataChunk (clamped to the caller's buffer size). If the MetaChunk indicates the actual CR data
  /// is larger, readImpl re-reads the DataChunk with the full size. This avoids wasting bandwidth
  /// when most CR blobs are small. Zero-length blobs never trigger the speculative read.
  // 默认先确定对象布局再取正文，开启预读也只在单目标完整读时生效。
  CONFIG_HOT_UPDATED_ITEM(read_cr_buffer_size, 0_KB);

  /// Maximum size of inline chunks (MetaChunk, GcChunk).
  /// Serialized metadata must fit within this limit.
  // 实现中该值只限制 MetaChunk，GcChunk 始终使用独立的固定上限。
  CONFIG_HOT_UPDATED_ITEM(max_meta_chunk_size, 4_KB);

  /// Global default uid override for storage requests. When set, overrides the uid from
  /// the UserInfo passed to KvCacheClient constructor for all tables that don't set a per-table uid.
  /// Leave unset (nullopt) to use the uid from the constructor UserInfo.
  // 表级 uid 缺省时使用此值，两级都未设置时构造默认 UserInfo。
  CONFIG_HOT_UPDATED_ITEM(uid, std::optional<flat::Uid>(std::nullopt));

  /// Enable fast-path check: bypass transaction framework for metaOnly reads.
  /// true (default): use checkFastPath (direct batchMultiRead, lower coroutine overhead).
  /// false: use the original transaction-based read path for check operations.
  // 默认让只查元数据的调用直接批读，关闭后逐键进入普通事务路径。
  CONFIG_HOT_UPDATED_ITEM(enable_check_fast_path, true);

  /// Send check batchRead to both head and tail targets to update access timestamps on all replicas.
  // 检查默认只读一路，启用且允许更新时间时才分别以链头和链尾为首选目标。
  CONFIG_HOT_UPDATED_ITEM(check_update_all_replicas_access_ts, false);

  /// Send read batchRead to both head and tail targets to update access timestamps on all replicas.
  // 完整读默认并发发起两路元数据读，跳过访问时间更新时改走单路并允许预读 CR 正文。
  CONFIG_HOT_UPDATED_ITEM(read_update_all_replicas_access_ts, true);

  /// Enable INFO logging when a blob is not found during read.
  /// false (default): silent skip. true: log each not-found blob at INFO level.
  // 此处默认开启，只在普通完整读未命中或回滚隐藏对象时记录提示。
  CONFIG_HOT_UPDATED_ITEM(enable_log_blob_not_found, true);

  /// Enable ERR logging for final transaction failures in startTransactions.
  /// true (default): log each failure with operation description.
  // 控制事务批次结束后的逐项失败日志，不改变返回状态。
  CONFIG_HOT_UPDATED_ITEM(enable_log_txn_failure, true);

  /// Also log kBlobAlreadyExists failures (skipped by default because they are too frequent).
  /// Only effective when enable_log_txn_failure is true.
  // 默认省略已提交版本尚在覆盖保护期的高频错误。
  CONFIG_HOT_UPDATED_ITEM(enable_log_txn_failure_blob_already_exists, false);

  /// Also log kChunkAccessTimestampMismatch failures (skipped by default — expected during force remove).
  /// Only effective when enable_log_txn_failure is true.
  // 默认省略访问时间超限导致的删除失败，调用者仍会收到对应错误。
  CONFIG_HOT_UPDATED_ITEM(enable_log_txn_failure_access_time_mismatch, false);

  /// Removal metrics
  /// When secondaryTs age < this threshold, the blob was recently checked before deletion.
  /// Duration::zero() = disabled. Logged at INFO with probability remove_log_recent_secondary_prob.
  // 用次访问时间距今的时长筛选近期删除日志，零值不参与采样。
  CONFIG_HOT_UPDATED_ITEM(remove_log_recent_secondary_age, Duration::zero());
  /// Probability [0.0, 1.0] of logging a deletion whose secondaryTs age is below the threshold.
  // 通过近期条件后才按该概率记录，采样结果不影响是否允许删除。
  CONFIG_HOT_UPDATED_ITEM(remove_log_recent_secondary_prob, 0.0, [](auto v) { return v >= 0.0 && v <= 1.0; });
  /// Probability [0.0, 1.0] for tree-root deletions. Effective probability is
  /// max(remove_log_recent_secondary_prob, remove_log_recent_secondary_prob_root),
  /// ensuring root removals are sampled at a higher rate.
  // 根节点使用两种概率的较大值，便于单独提高根删除的可见性。
  CONFIG_HOT_UPDATED_ITEM(remove_log_recent_secondary_prob_root, 0.0, [](auto v) { return v >= 0.0 && v <= 1.0; });

  /// Force remove: reject deletion if the blob was accessed within this duration.
  /// Enforced server-side via maxAccessTimestamp on the remove operation.
  /// Duration::zero() (default) = no check (original behavior).
  // 正值同时保护最近完整读和检查过的对象，强删时以秒为单位比较。
  CONFIG_HOT_UPDATED_ITEM(force_remove_min_access_age, Duration::zero());

  /// Requests per parallel batch when building check fast-path entries. Zero runs serially in the
  /// current coroutine. Positive values schedule batches concurrently via collectAllRange.
  // 每个并行任务负责的键解析数量，零表示在当前协程串行完成。
  CONFIG_HOT_UPDATED_ITEM(check_fast_path_resolve_batch_size, 32u);

  /// Results per parallel batch for metadata deserialization and classification on the check fast path.
  /// Zero runs serially in the current coroutine. Positive values schedule batches concurrently.
  // 按此粒度拆分反序列化与错误分类，零值避免创建并行任务。
  CONFIG_HOT_UPDATED_ITEM(check_fast_path_deser_batch_size, 32u);

  /// Enable CRC checksum verification on read path.
  /// true (default): verify checksums at all layers (storage, meta deserialization, data).
  /// false: skip all checksum verification for lower latency.
  // 读和检查可据此关闭底层校验，其他事务的存储读选项仍强制启用校验。
  CONFIG_HOT_UPDATED_ITEM(enable_checksum_on_read, true);

  // Removed migration scheme: accept and ignore historical configuration nodes.
  // 旧迁移线程和缓冲池等配置仅保留解析兼容性。
  CONFIG_DEPRECATED(parallel_read_migration_source,
                    background_migration,
                    enable_migration_on_read,
                    remove_migration_source_on_delete,
                    migration_thread_pool_size,
                    migration_buffer_count,
                    migration_buffer_size);

  /// Skip inline reconstruction and cleanup when the remaining read time falls below this threshold.
  /// Duration::zero() always allows these side effects.
  // 时间不足可省去修复写或推迟清片，不可恢复对象仍先撤下元数据并登记 GC。
  CONFIG_HOT_UPDATED_ITEM(read_side_effect_skip_threshold, 500_ms);

  /// Timeouts and retries
  /// The API timeout_us is a hard deadline that caps max_retry_time at every layer.
  // 整个事务重跑的默认退避从 200 毫秒开始，单次等待上限 500 毫秒，总预算 5 秒。
  CONFIG_OBJ(txn_retry, storage::client::RetryOptions, [](auto &c) {  // Transaction retries
    c.set_init_wait_time(200_ms);
    c.set_max_wait_time(500_ms);
    c.set_max_retry_time(5_s);
  });
  // 底层读默认重试预算为两秒，永久错误可提前返回，外层再按业务结果决定是否重跑。
  CONFIG_OBJ(read_retry, storage::client::RetryOptions, [](auto &c) {  // Read I/O retries
    c.set_init_wait_time(500_ms);
    c.set_max_wait_time(1_s);
    c.set_max_retry_time(2_s);
  });
  // 快速和事务检查都按字段覆盖普通读重试参数，零时长继承普通读设置。
  CONFIG_OBJ(check_read_retry, storage::client::RetryOptions, [](auto &) {
  });  // Check I/O retries inherit read_retry for zero values
  // 检查的外层重试单独覆盖事务退避，避免改变普通读写的总预算。
  CONFIG_OBJ(check_txn_retry, storage::client::RetryOptions, [](auto &) {
  });  // Check transaction retries inherit txn_retry for zero values
  // 底层写默认从 500 毫秒开始退避，单次等待至多一秒，重试预算两秒。
  CONFIG_OBJ(write_retry, storage::client::RetryOptions, [](auto &c) {  // Write I/O retries
    c.set_init_wait_time(500_ms);
    c.set_max_wait_time(1_s);
    c.set_max_retry_time(2_s);
  });
  // 读后附加写的三个零值均继承写重试设置，不表示禁用重试。
  CONFIG_OBJ(read_side_effect_write_retry, storage::client::RetryOptions, [](auto &c) {  // Read-side write retries
    c.set_init_wait_time(0_ms);
    c.set_max_wait_time(0_ms);
    c.set_max_retry_time(0_ms);
  });

  /// Per-table configs. Every table must be declared here.
  /// Data layout fields (chains_per_tree, cr_chain_table_id) are mandatory per-table.
  /// TOML format: [[table_configs]] with name = "table_name"
  /// Hot-updatable as a whole: tables can be added/removed dynamically since every element
  /// is rebuilt from defaults on each update (per-element rules are enforced by
  /// KvTableConfig::overallValidate). This also means layout fields of EXISTING tables
  /// (chains_per_tree etc.) are no longer protected against hot updates — changing them
  /// remaps keys (reads miss, writes duplicate data), so ops must never touch them.
  /// The checker enforces per-element validity plus the only cross-element invariant:
  /// table names must be unique.
  // 整个表列表可热替换，改变已有表的布局会让后续请求重新映射同一键。
  CONFIG_HOT_UPDATED_ITEM(table_configs, std::vector<KvTableConfig>{}, [](const std::vector<KvTableConfig> &tables) {
    // 在校验期间借用各表名判重，避免后表在快照索引中覆盖前表。
    std::set<std::string_view> names;
    // 逐表检查必填项及布局组合，同时维护本轮已接受的名称集合。
    for (const auto &t : tables) {
      // 遇到无效布局或重复名称就拒绝整个候选列表。
      if (t.overallValidate().hasError() || !names.insert(t.name()).second) {
        // 向配置框架报告校验失败，不能只应用前面通过的表。
        return false;
      }
    }
    // 空列表也可通过，未知表维护扫描此时无需排除已配置区间。
    return true;
  });
};

/// Drop from `removing` every group whose resolved physical chains are FULLY COVERED by `newChains`
/// (the chains a new EC write lands on) — i.e. the group's fragments are overwritten in place, so
/// there is nothing left to clean. `resolveChains` maps a group to its k+m chains; if it fails (e.g.
/// the group's chain table/version no longer exists after an expansion) the group is conservatively
/// KEPT. This is a best-effort optimization for the expansion case where a changed chain table still
/// resolves to the same chains (which the cheap KvCacheEcGroup::sameEcGroup tuple check misses);
/// correctness never depends on it — the GC Meta-reference check is the backstop.
// 从待删列表剔除物理链全部被新写覆盖的旧组，解析失败或只覆盖部分时保留。
void pruneFullyCoveredGroups(std::vector<KvCacheEcGroup> &removing,
                             const detail::ECChainsView &newChains,
                             const std::function<Result<detail::ECChainsView>(const KvCacheEcGroup &)> &resolveChains);

// ============================================================================
// KvCacheClient — main client class
// Ref: StorageClientBlobImpl in blob/StorageClientBlobImpl.h
// ============================================================================

// 缓存客户端按表定位 CR 元数据，以版本条件协调正文、EC 分片和回收记录的多步变更。
class KvCacheClient {
 public:
  // 构造时借用两套配置和管理客户端并生成实例标识，底层事务服务由启动函数创建。
  KvCacheClient(const KvCacheClientConfig &config,
                const StorageClient::Config &storageConfig,
                hf3fs::client::ICommonMgmtdClient &mgmtdClient);

  // 析构使用默认成员销毁逻辑，持有方应先调用 stop 注销捕获本对象的路由监听。
  ~KvCacheClient();

  /// Start the underlying storage client. Must be called before any operations.
  // 用给定执行器启动存储事务客户端并建立首份快照，建表失败会停掉已启动的客户端。
  Result<Void> start(folly::Executor::KeepAlive<> executor);

  /// Stop the underlying storage client. Must be called before destruction.
  // 先撤销配置回调并清空快照，再移除路由监听、停止并释放事务客户端。
  void stop();

  // --------------------------------------------------------------------------
  // Public interface
  // --------------------------------------------------------------------------

  /// Batch read blobs by keys.
  /// @param table      Table name for namespace isolation.
  /// @param reqs       Read requests (key + data + length + buffer).
  /// @param metaOnly   If true, only read MetaChunk, skip data.
  /// @param timeout    Optional timeout in microseconds. 0 or nullopt means use default.
  /// @param skipUpdateAccessTs  If true, skip updating access timestamps on read.
  ///        By default (false), metaOnly reads update secondaryTs, full reads update primaryTs.
  ///        Only MetaChunk's access timestamp is updated (per-chunk ReadFlags).
  /// @return Vector of Result<std::optional<KvBlobReadRsp>>, one per request.
  ///         std::nullopt means blob not found; error means IO failure.
  // 逐项返回错误、成功空值或命中响应，库层的 read 和 check 会把成功空值转成 kChunkNotFound。
  CoTask<std::vector<Result<std::optional<KvBlobReadRsp>>>> read(const std::string &table,
                                                                 std::span<KvBlobReadReq> reqs,
                                                                 bool metaOnly,
                                                                 std::optional<uint64_t> timeout_us = std::nullopt,
                                                                 bool skipUpdateAccessTs = false);

  /// Fast-path check: bypass transaction framework, directly call batchMultiRead.
  /// Only reads MetaChunk (no data, no GC).
  // 直接批读元数据，只重试未解决项，退避结束时保留最后的具体错误，仅给仍未初始化的项补超时。
  CoTask<std::vector<Result<std::optional<KvBlobReadRsp>>>> checkFastPath(const std::string &table,
                                                                          std::span<KvBlobReadReq> reqs,
                                                                          std::optional<uint64_t> timeout_us,
                                                                          bool skipUpdateAccessTs);

  /// Batch write blobs.
  /// @param table      Table name for namespace isolation.
  /// @param blobs      Blob updates with data and metadata (each blob carries its own optional parentKey).
  /// @param timeout    Optional timeout in microseconds. 0 or nullopt means use default.
  /// @return Vector of Result<KvWriteRsp>, one per blob.
  // 每个对象单独保留写入版本并独立重试，调用方须在整批结束前保留请求和缓冲区。
  CoTask<std::vector<Result<KvWriteRsp>>> write(const std::string &table,
                                                std::span<KvBlobUpdate> blobs,
                                                std::optional<uint64_t> timeout_us = std::nullopt);

  /// Batch force remove — reads current state and deletes, retries on CAS failure.
  /// Idempotent: returns OK if the blob does not exist.
  /// @param table    Table name for namespace isolation.
  /// @param keys     Blob keys to remove.
  /// @param timeout  Optional timeout in microseconds. 0 or nullopt means use default.
  /// @return Vector of Result<KvRemoveRsp>, one per key.
  // 没有元数据时强删可成功返回空结果，即使仍有受保护的在途写，调用方也不能据此断定分片已清空。
  CoTask<std::vector<Result<KvRemoveRsp>>> remove(const std::string &table,
                                                  std::span<KvBlobKey> keys,
                                                  std::optional<uint64_t> timeout_us = std::nullopt);

  /// Batch conditional remove — deletes only if metadata matches (CAS on etag).
  /// NOT idempotent: returns kStaleVersion if the blob does not exist (CAS on MetaChunk fails).
  /// Unconfigured tables use global client settings. Every target must then carry a nonzero
  /// actual chainId, a nonempty metadata etag, and the original storageType and ec_groups.
  /// The metadata accessTimestamp is the maximum permitted access time for deletion;
  /// zero disables the access-time guard. Incomplete EC cleanup leaves a GcChunk for later GC.
  /// @param table    Table name for namespace isolation.
  /// @param targets  Blob info with expected metadata (e.g. from listBlobs).
  /// @param timeout  Optional timeout in microseconds. 0 or nullopt means use default.
  /// @return Vector of Result<KvRemoveRsp>, one per target.
  // 按列举快照条件删除，未知表须显式给出非零链号，成功后目标中的元数据会移入响应。
  CoTask<std::vector<Result<KvRemoveRsp>>> remove(const std::string &table,
                                                  std::span<KvBlobInfo> targets,
                                                  std::optional<uint64_t> timeout_us = std::nullopt);

  /// Batch migrate EC blobs to their CONFIGURED layout, converging each key in either direction:
  /// implicit → per-blob, or per-blob → implicit. The target for each key is decided by the SAME
  /// deterministic two-level gate the write path uses (shouldUsePerBlobEc on root+key); a blob already
  /// at its target layout is skipped. Data stays readable throughout (MetaChunk is never deleted); the
  /// blob's etag changes. Idempotent per key: returns a skip outcome (not an error) when the blob is
  /// missing/not-EC, already at target, has a GcChunk present, or the target chains are identical-to /
  /// overlapping the current chains. Migration only relocates when target chains are fully disjoint.
  /// Rejected (kInvalidArg for every key) when the per_blob_ec_group allocator has a TESTING-ONLY
  /// non-determinism switch on (random_group_id or random_mode_select) — migrate relies on a stable,
  /// deterministic target per key.
  /// Intended for an external migration driver; the driver must NOT migrate the same key concurrently.
  /// @param table                  Table name for namespace isolation. Its per_blob_ec_group config
  ///                               decides each key's target layout (and supplies the per-blob group's
  ///                               chain table / k / m / encoding when the target is per-blob).
  /// @param reqs                   Blobs to migrate, each with a caller-provided scratch buffer (see
  ///                               KvBlobMigrateReq). migrate does NOT allocate internally; an
  ///                               undersized buffer yields kInvalidArg for that key.
  /// @param timeout_us             Optional timeout in microseconds. 0 or nullopt means use default.
  /// @return Vector of Result<KvMigrateRsp>, one per req.
  // 按表的确定性规则迁移到不相交的目标链，每项单独报告迁移、跳过或工作区不足等错误。
  CoTask<std::vector<Result<KvMigrateRsp>>> migrate(const std::string &table,
                                                    std::span<KvBlobMigrateReq> reqs,
                                                    std::optional<uint64_t> timeout_us = std::nullopt);

  /// List blobs on a specific chain.
  /// @param table      Table name for namespace isolation.
  /// @param chainId    The chain to list.
  /// @param cursor     Pagination cursor from previous call, or nullopt to start from the end.
  /// @param maxResults Maximum number of blobs to return per page.
  /// @param targetIds  Target selection:
  ///                   - Empty (default): use the storage layer's default target selection.
  ///                   - Single element: route to that specific target.
  ///                   - Multiple elements: list from each target in parallel, merge results
  ///                     by key taking max access timestamp per blob. Partial failures are
  ///                     tolerated — results from successful targets are merged. Cursor comes
  ///                     from the first successful target.
  /// @param timeout    Optional timeout in microseconds. 0 or nullopt means use default.
  // 按链降序列举元数据，多目标时用成功结果中的最大续扫上界选主并合并时间，全部失败才报目标错误。
  CoTryTask<KvBlobList> listBlobs(const std::string &table,
                                  flat::ChainId chainId,
                                  std::optional<ListCursor> cursor = std::nullopt,
                                  uint32_t maxResults = 1000,
                                  std::vector<flat::TargetId> targetIds = {},
                                  std::optional<uint64_t> timeout_us = std::nullopt);

  /// List every blob whose table is absent from the effective table configs on an explicit chain.
  /// No key-to-chain mapping is required. Empty table_configs lists all tables.
  /// Configured table MetaChunk ranges are skipped by storage seeks.
  /// Each call lists at most one remaining range and returns at most maxResults blobs.
  /// Pass back only cursors returned by this method. Empty pages can have nextCursor:
  /// continue until nextCursor is absent. Keep chainId,
  /// table_configs and targetId unchanged between pages. Uses the existing listChunks RPC in
  /// storage's native key order, with an inclusive lookahead cursor to support prefix-related keys.
  /// No storage upgrade is required. Cursors are opaque; pass back the entire returned cursor.
  /// Malformed keys/metadata and storage failures are returned as errors, never silently skipped.
  /// Uses the accepted global uid (or storage client's identity), without per-table config overrides.
  /// Covers blobs with MetaChunks, including CR and EC; orphan Data/GC/EC chunks are not blobs.
  /// Online enumeration is not a snapshot across calls. It does not read blob payloads.
  // 在指定链跳过已配置表的元数据区间，每页只扫一个间隙，空页仍须检查续扫游标。
  CoTryTask<KvUnknownTableBlobList> listUnknownTableBlobs(flat::ChainId chainId,
                                                          std::optional<ListCursor> cursor = std::nullopt,
                                                          uint32_t maxResults = 1000,
                                                          std::optional<flat::TargetId> targetId = std::nullopt,
                                                          std::optional<uint64_t> timeout_us = std::nullopt);

  /// Scan GcChunks on a chain and clean up leftover EC fragments.
  /// For each GcChunk found in this table's namespace:
  ///   - started=true:  clean fragments immediately (removeECFragments + removeGC).
  ///   - started=false + age > gc_mark_started_after: writer is considered abandoned;
  ///     CAS GcChunk to started=true, then clean fragments and remove GcChunk.
  ///   - started=false + age <= gc_mark_started_after: skip (writer may still be active).
  /// Called repeatedly by a GC service; pass the returned nextCursor to continue scanning.
  /// @param table      Table name for namespace isolation.
  /// @param chainId    The CR chain to scan.
  /// @param cursor      Pagination cursor from previous call, or nullopt to start from the end.
  /// @param maxBlobs    Maximum number of GcChunks to scan (list) per call.
  /// @param gcBatchSize Maximum number of GcChunks to process in parallel per batch.
  ///                    0 means process all scanned GcChunks at once (no sub-batching).
  /// @param timeout     Optional timeout in microseconds. 0 or nullopt means use default.
  // 先按页列举 GC 记录再分批处理，批大小为零时本页一起处理，逐项错误计入失败数。
  CoTryTask<GcScanResult> scanAndGC(const std::string &table,
                                    flat::ChainId chainId,
                                    std::optional<GcScanCursor> cursor,
                                    uint32_t maxBlobs,
                                    uint32_t gcBatchSize,
                                    std::optional<uint64_t> timeout_us = std::nullopt);

  /// Scan and recover GcChunks belonging to tables absent from effective table configs on an explicit chain.
  /// This includes tables with no remaining MetaChunks. Configured table ranges are skipped by seeks.
  /// Uses global gc_mark_started_after and preserves the normal writer-grace, ownership and CAS checks.
  /// Each call scans at most one complement range; empty pages can carry nextCursor. Keep the chain
  /// and table_configs unchanged across pages, and continue until nextCursor is absent. Uses the same
  /// prefix-safe pagination as listUnknownTableBlobs. gcBatchSize=0 processes the page at once.
  // 未知表按实际链扫描 GC 记录，整页校验通过后分表清理，即使没有可见对象也能回收。
  CoTryTask<GcScanResult> scanAndGCUnknownTables(flat::ChainId chainId,
                                                 std::optional<GcScanCursor> cursor = std::nullopt,
                                                 uint32_t maxChunks = 1000,
                                                 uint32_t gcBatchSize = 0,
                                                 std::optional<uint64_t> timeout_us = std::nullopt);

  /// Inspect a single blob: read MetaChunk, DataChunk, GcChunk, and optionally EC fragments.
  /// Returns all chunk-level status for diagnostics. Does NOT read blob data contents.
  /// @param includeECFragments  If true and blob is EC, probes each EC fragment chain.
  // 探测同链三类块，按需读取所选 EC 组的各片状态，响应不携带正文。
  CoTryTask<KvBlobInspectResult> inspect(const std::string &table,
                                         const KvBlobKey &key,
                                         bool includeECFragments = false,
                                         std::optional<uint64_t> timeout_us = std::nullopt);

  /// Get all CR chain IDs for a table from routing info.
  // 从当前路由复制该表 CR 链列表，指定链表不存在时返回路由错误。
  Result<std::vector<flat::ChainId>> getAllCRChainIds(const std::string &table);

  /// Get the resolved table config. Returns error if table is not registered.
  // 通过表名取得可跨异步操作持有的配置，区分快照未初始化和表未注册。
  Result<std::shared_ptr<ResolvedTableConfig>> getTableConfig(const std::string &table) const;

  /// Table definitions and global maintenance defaults are published together.
  // 以表名索引共享的已解析配置，维护扫描还要据这些表名排除已知区间。
  using TableConfigs = std::map<std::string, std::shared_ptr<ResolvedTableConfig>>;
  // 将已接受的表集合与维护缺省值一起发布，防止一次扫描混用两次更新的配置。
  struct EffectiveConfig {
    // 快照只收录重建成功的整套表定义，查不到的表可进入显式链维护路径。
    TableConfigs tables;
    // 未配置表缺少单表策略，扫描方使用此全局写入保护期。
    Duration gc_mark_started_after = Duration::zero();
    // 未知表列举和维护事务从同一快照选取存储身份。
    std::optional<flat::Uid> uid;
    // 构造维护配置时用此全局值限制内联元数据字节数。
    Size max_meta_chunk_size;
    // 维护配置继承该读校验设置，事务底层是否强制校验还取决于接口类型。
    bool enable_checksum_on_read = false;
  };
  // 原子加载一次并返回共享引用，后续热更新不会使已取得的快照失效。
  std::shared_ptr<const EffectiveConfig> getEffectiveConfig() const { return effectiveConfig_.load(); }

  /// Validate table name and get resolved config in one step.
  // 先拒绝长度不在一至十六字节内或含冒号的表名，再查询有效快照。
  Result<std::shared_ptr<ResolvedTableConfig>> validateAndGetConfig(const std::string &table) const;

  /// For testing only: directly inject a GcChunk for a given key.
  /// Used by tests to set up GcChunk residual state without going through writeEC
  /// (which has a fail-fast check that skips GcChunk creation when EC chains are down).
  /// When deleteMetaChunk=true, atomically deletes the existing MetaChunk and creates
  /// GcChunk with the MetaChunk's etag — simulating remove step 1 without EC cleanup.
  CoTryTask<void> injectGcChunkForTest(const std::string &table,
                                       const KvBlobKey &key,
                                       bool started = false,
                                       bool deleteMetaChunk = false);

  /// Get all configured table names.
  // 按表名索引顺序返回当前已配置名称，尚无快照时返回空列表。
  std::vector<std::string> getConfiguredTableNames() const;

  /// For testing only: exercise the per-blob EC group-id selection in isolation, without
  /// driving the full write path. Forwards to the private allocator so tests can assert the
  /// deterministic selection and its out-of-range error.
  Result<KvCacheEcGroup> allocatePerBlobEcGroupForTest(const ResolvedTableConfig &config,
                                                       uint32_t crChainIdx,
                                                       uint32_t ecOffsetSeed,
                                                       const std::string &key = {}) {
    return allocatePerBlobEcGroup(config, key, crChainIdx, ecOffsetSeed);
  }

 private:
  // 写入和迁移复用同一种跨重试状态，避免重复生成提交标签。
  using BlobWriteCtx = detail::BlobWriteCtx;
  // 记录选定的布局模式和组，实际链视图按每轮路由重新取得。
  using EcWriteDecision = detail::EcWriteDecision;
  // 分片结果分类决定哪些可参与解码，哪些应留待补读。
  using ECFragmentReadStatus = detail::ECFragmentReadStatus;
  // 每个片位保留对应的标签和校验信息供恢复路径使用。
  using ECFragmentState = detail::ECFragmentState;
  // 分片写和回收都通过持有路由的切片访问实际链号。
  using ECChainsView = detail::ECChainsView;
  // 读路径把编码参数和轮转后的链视图作为一个整体传递。
  using ResolvedEcGroup = detail::ResolvedEcGroup;
  // 组合掩码使同链读取能按阶段只请求必要的块。
  using KvCRReadMask = detail::KvCRReadMask;
  // 同链读取返回可选的各类内容及实际请求的掩码。
  using KvCRReadResult = detail::KvCRReadResult;
  // 只取正文时可省去重复传输已经验证过的元数据。
  static constexpr auto kReadData = detail::KvCRReadMask::kReadData;
  // 确认写入归属或合并残留清理记录时选取 GC 块。
  static constexpr auto kReadGc = detail::KvCRReadMask::kReadGc;
  // 元数据决定当前版本是否可见以及正文应从何处读取。
  static constexpr auto kReadMeta = detail::KvCRReadMask::kReadMeta;

  // --------------------------------------------------------------------------
  // Routing info
  // --------------------------------------------------------------------------

  /// Update crEcMapping_ from latest routing info.
  // 启动及路由回调按映射变化重建索引，创建失败清空映射，编解码器预热失败仅告警。
  void updateCrEcMapping(std::shared_ptr<const hf3fs::client::RoutingInfo> routing);

  /// Build a candidate from raw config; publish only after every table validates.
  /// On error the existing effective snapshot is unchanged.
  // 合并表级覆盖并核对扩散布局，全部成功才原子发布，热更新失败保留旧表快照。
  Result<Void> rebuildResolvedTableConfigs();

  /// Create a KvChainMapper by name. Returns error if name is unknown.
  // 按名称创建三种哈希映射器之一或文件布局映射器，未知名称拒绝整次重建。
  static Result<std::shared_ptr<KvChainMapper>> createChainMapper(const std::string &name);

  // --------------------------------------------------------------------------
  // Read path
  // Ref: blob/BatchRead.cc (batchRead), blob/CRRead.cc (readCR),
  //      blob/ECRead.cc (readEC)
  // --------------------------------------------------------------------------

  /// Single blob read implementation.
  /// Reads MetaChunk (+ DataChunk for CR), dispatches to readEC if needed.
  /// Ref: blob readImpl() in blob/BatchRead.cc
  // 先按键读取可见版本，未命中、只查元数据和空对象提前返回，其余按布局取正文。
  CoTask<Result<std::optional<KvBlobReadRsp>>> readImpl(KvExecutionContextWrapper &context,
                                                        const std::string &table,
                                                        KvBlobReadReq &req,
                                                        bool metaOnly,
                                                        ReadFlags metaReadFlags);

  // --- check fast-path helpers ---

  /// Build a MetaChunk ReadIO and append to ios.
  // 从基础块号派生元数据块号，按表上限创建无用户数据区的读并附上访问标志。
  void appendMetaReadIO(std::vector<ReadIO> &ios,
                        flat::ChainId chainId,
                        const ChunkId &blobId,
                        uint32_t maxMetaSize,
                        ReadFlags readFlags);

  /// Build primary ReadIOs for all pending entries.
  // 只为本轮待处理下标构造读数组，数组位置与下标列表逐一对应。
  std::vector<ReadIO> buildPrimaryReadIOs(const CheckBatchContext &ctx, const std::vector<size_t> &pendingIndices);

  /// Deserialize primary ReadIO results. Returns entry indices that had transient errors.
  /// When skipResolved is true, entries whose result is already a success or permanent error are skipped —
  /// only transient-error entries are reprocessed (used for tail fallback in dual-target mode).
  // 将结果写回原请求槽并返回待重试下标，处理尾端时跳过已成功或已判永久失败的项。
  CoTask<std::vector<size_t>> processPrimaryResults(const CheckBatchContext &ctx,
                                                    const std::vector<size_t> &pendingIndices,
                                                    std::vector<ReadIO> &readIOs,
                                                    std::vector<Result<std::optional<KvBlobReadRsp>>> &results,
                                                    bool skipResolved = false);

  /// Resolve routing for one check entry. Returns nullopt on validation/routing failure (result set directly).
  // 校验键并解析物理块号与链，失败直接填回原结果槽且不进入待查集合。
  std::optional<CheckEntry> resolveCheckEntry(size_t reqIdx,
                                              KvBlobReadReq &req,
                                              const std::string &table,
                                              const ResolvedTableConfig &config,
                                              const std::vector<flat::ChainId> &crChains,
                                              std::vector<Result<std::optional<KvBlobReadRsp>>> &results);

  // --- check fast-path batch read ---

  /// Single batchRead round (no migration fallback).
  // 单路直接批读，双路等头尾都完成后优先处理头端，再用尾端补救未解决项。
  CoTask<std::vector<size_t>> checkBatchRead(const CheckBatchContext &ctx,
                                             const std::vector<size_t> &pendingIndices,
                                             std::vector<Result<std::optional<KvBlobReadRsp>>> &results);

  /// Meta-only read sent to both head and tail targets to update access timestamps on all replicas.
  /// Does NOT read DataChunk — caller must use readAndValidateCRData afterwards for CR blobs.
  // 等两路读完，首选链头的一路若报缺块便返回未命中，只有其他读错误才尝试采用另一路的成功或缺块结果。
  CoTryTask<detail::KvCRReadResult> readCRMetaAllReplicas(KvExecutionContextWrapper &context,
                                                          flat::ChainId chainId,
                                                          const ChunkId &blobId,
                                                          const KvBlobKey &blobKey,
                                                          ReadFlags metaReadFlags);

  /// Handle CR data: re-read if truncated, verify etag/checksum, copy to user buffer.
  /// Returns actual data length on success.
  // 单读正文缺块或标签不符时复查元数据，元数据消失或换版则请求重试，仍为原版则报 kChunkNotFound。
  CoTryTask<uint64_t> readAndValidateCRData(KvExecutionContextWrapper &context,
                                            flat::ChainId chainId,
                                            const ChunkId &blobId,
                                            const KvBlobKey &blobKey,
                                            const KvCacheBlobMeta &meta,
                                            detail::KvCRReadResult &crResult,
                                            net::RDMABuf buffer);

  /// Read CR state: MetaChunk is always read; DataChunk and GcChunk are controlled by readMask.
  /// @param readMask  Bitmask of KvCRReadMask flags. kReadMeta is always implicitly set.
  /// @param dataBuffer  Optional user-provided RDMA buffer for DataChunk. When valid, RDMA reads
  ///                    directly into it, avoiding a memcpy. Must be >= direct_write_ec_threshold.
  // 严格按掩码选择块，单读正文也合法且须提供缓冲区，缺块留空而其他读取错误向上传递。
  CoTryTask<KvCRReadResult> readCR(KvExecutionContextWrapper &context,
                                   flat::ChainId chainId,
                                   const ChunkId &blobId,
                                   const KvBlobKey &blobKey = {},
                                   uint8_t readMask = kReadMeta | kReadData | kReadGc,
                                   net::RDMABuf dataBuffer = {},
                                   ReadFlags metaReadFlags = ReadFlags{},
                                   const IOStepTag *ioTag = nullptr);

  /// EC read normal path: select k fragments, verify etag, decode.
  /// Returns decoded data on success; enters full scan on etag mismatch.
  /// Ref: blob readEC() in blob/ECRead.cc — but KvCache does NOT retry on
  ///      etag mismatch (no kTxnWaitAndRetry), instead enters readECWithFullScan.
  // 可用链不足 k 条时直接报错，首轮读回的同版本分片不足 k 个时转全量补读。
  CoTryTask<void> readEC(KvExecutionContextWrapper &context,
                         flat::ChainId chainId,
                         const ChunkId &blobId,
                         const KvBlobKey &blobKey,
                         const KvCacheBlobMeta &meta,
                         net::RDMABuf buffer);

  /// EC read full-scan path: read all k+m fragments, group by etag,
  /// decode from k matching fragments. Reuses already-classified fragment states from
  /// the normal path to skip re-reading definitive results.
  // 补读后仍不足 k 片时，确定坏片超过 m 才尝试清理并报不可恢复，否则保留对象并报可重试的服务错误。
  CoTryTask<void> readECWithFullScan(KvExecutionContextWrapper &context,
                                     flat::ChainId chainId,
                                     const ChunkId &blobId,
                                     const KvBlobKey &blobKey,
                                     const KvCacheBlobMeta &meta,
                                     net::RDMABuf buffer,
                                     const ResolvedEcGroup &ecGroup,
                                     std::vector<ECFragmentState> fragmentStates = {});

  // --------------------------------------------------------------------------
  // Write path
  // Ref: blob/write.cc (writeCRImpl, directWriteECImpl),
  //      blob/Encode.cc (encodeWrite, writeECFragments)
  // --------------------------------------------------------------------------

  /// Single blob write implementation.
  /// Reads current meta, checks overwrite decision, then dispatches to writeCR/writeEC.
  /// writeCtx holds etag, ecOffsetSeed, and data checksum — all generated once per blob in write()
  /// and persisted across transaction retries for idempotency.
  // 先用稳定标签、校验值和长度识别已提交重试，再检查覆盖资格并按数据长度选择布局。
  CoTask<Result<KvWriteRsp>> writeImpl(KvExecutionContextWrapper &context,
                                       const std::string &table,
                                       KvBlobUpdate &blob,
                                       BlobWriteCtx &writeCtx);

  /// Write small data as CR (DataChunk + MetaChunk).
  /// Handles two cases: new/CR-overwrite vs EC→CR conversion.
  /// Ref: blob writeCRImpl() in blob/write.cc — KvCache differs in that
  ///      MetaChunk is always present (updated, not created/deleted).
  // 在同链原子批次中创建或比较更新元数据并替换正文，空对象删除旧正文，旧 EC 片另记回收。
  CoTask<Result<KvWriteRsp>> writeCR(KvExecutionContextWrapper &context,
                                     flat::ChainId chainId,
                                     const ChunkId &blobId,
                                     KvBlobUpdate &blob,
                                     const ETag &newEtag,
                                     const ChecksumInfo &dataChecksum,
                                     std::optional<KvCacheBlobMeta> existingMeta,
                                     std::optional<KvCacheGcInfo> existingGcInfo);

  /// Write large data as EC — unified flow for both new and overwrite.
  /// Flow: atomic(delete Meta/Data + GcChunk) → EC fragments → atomic commit.
  // 首次写先撤下旧版本并登记在途组，重试认出自己的在途组时直接续写分片，最后凭 GC 标签发布元数据。
  CoTask<Result<KvWriteRsp>> writeEC(KvExecutionContextWrapper &context,
                                     flat::ChainId chainId,
                                     uint32_t crChainIdx,
                                     const ChunkId &blobId,
                                     KvBlobUpdate &blob,
                                     const ETag &newEtag,
                                     const ChecksumInfo &dataChecksum,
                                     BlobWriteCtx &writeCtx,
                                     std::optional<KvCacheBlobMeta> existingMeta,
                                     std::optional<KvCacheGcInfo> existingGcInfo);

  /// Decide per-blob vs implicit and construct the EC group for a blob's first write attempt.
  /// The per-blob-vs-implicit choice is the deterministic two-level gate (shouldUsePerBlobEc);
  /// the group is built via allocatePerBlobEcGroup (per-blob) or buildImplicitEcGroup (implicit).
  /// Result is cached in BlobWriteCtx so every retry reuses the identical decision/group.
  // 首次决定使用显式组还是隐式映射，返回的组固定在该对象的写上下文中。
  Result<EcWriteDecision> decideEcWrite(const ResolvedTableConfig &config,
                                        const KvBlobUpdate &blob,
                                        flat::ChainId chainId,
                                        uint32_t crChainIdx,
                                        uint32_t ecOffsetSeed);

  /// Fail-fast before doing any work: error if more than max_tolerated_failures of the target
  /// EC chains are currently unavailable per routing.
  // 登记在途写之前先按路由统计不可用链，超出本表失败额度就拒绝继续。
  Result<Void> checkEcChainsAvailable(KvExecutionContextWrapper &context,
                                      const ECChainsView &ecChains,
                                      flat::ChainId chainId,
                                      const KvBlobKey &key);

  /// Takeover coverage test: does THIS write's chains (ecChains) fully cover every in-progress
  /// fragment chain of the victim writer (its implicit write when usePerBlob, plus each foreign
  /// pendingGroup)? Full coverage means each victim fragment is CAS-overwritten in place, leaving
  /// no orphan — which lets writeEC use the small overwrite_in_progress_after window.
  // 无法解析旧组或有旧链未被覆盖时返回假，写入方改用 preempt_inprogress_write_after 判断能否接管。
  bool ecWriteCoversInProgressWriters(const KvCacheEcGroup &group,
                                      const ECChainsView &ecChains,
                                      flat::ChainId chainId,
                                      uint32_t ecOffsetSeed,
                                      bool usePerBlob,
                                      const ETag &newEtag,
                                      const KvCacheGcInfo &victim);

  /// Build the per-chain expectedTags (parallel to ecChains) for the EC fragment write: each
  /// chain's best guess of the etag currently on it, drawn from the committed live version and
  /// the residual/in-progress fragment sets. Best-effort — chains whose group fails to resolve
  /// are simply left empty (corrected per-fragment in round 2). See writeECFragments.
  // 按目标链填入预期旧标签，已提交版本优先于在途和待删记录，未知位置先按新建尝试。
  std::vector<ETag> buildEcExpectedTags(const ECChainsView &ecChains,
                                        const KvCacheEcGroup &group,
                                        flat::ChainId chainId,
                                        uint32_t ecOffsetSeed,
                                        const std::optional<KvCacheBlobMeta> &existingMeta,
                                        const std::optional<KvCacheGcInfo> &existingGcInfo);

  /// Write EC fragments to EC chains.
  /// Tolerates up to max_tolerated_failures write failures.
  /// @param ecChains  Pre-resolved, pre-rotated k+m EC chains. Caller is responsible
  ///                  for resolving chains (via resolveEcGroup / resolveEcGroupChains) before calling.
  /// @param expectedTags  Per-chain best-guess of the etag currently on each EC chain (parallel to
  ///                  ecChains): non-empty → TagMatchOrCreate (CAS if present, create if empty);
  ///                  empty entry → FailIfExists. An empty vector means "all empty" (all FailIfExists).
  ///                  Wrong per-chain guesses are corrected per-fragment in round 2.
  // 同标签冲突算已写成，异版片最多再尝试一次条件写，复查时若仍有元数据或所传 GC 标签失效则返回冲突。
  CoTryTask<void> writeECFragments(KvExecutionContextWrapper &context,
                                   flat::ChainId crChainId,
                                   const ChunkId &blobId,
                                   const ETag &desiredTag,
                                   std::vector<std::pair<net::RDMABuf, ChecksumInfo>> fragments,
                                   const ECChainsView &ecChains,
                                   std::vector<ETag> expectedTags = {},
                                   const ETag &ownGcEtag = ETag(),
                                   const KvBlobKey &blobKey = {});

  /// Static EC encode helper: encode buffer[0, length) into k+m fragments, parity placed right after
  /// the data in `buffer` (ISA-L types only). Overwrites `buffer` past `length`: the zero padding of
  /// the last data fragment and the parity region (see blob::encodeFragments).
  // 从用户缓冲区尾部划出校验片空间，填充并编码原文，返回各片视图及 CRC32C。
  static Result<std::vector<std::pair<net::RDMABuf, ChecksumInfo>>> ecEncode(uint64_t length,
                                                                             const EncodingArgs &encodingArgs,
                                                                             net::RDMABuf buffer);

  // --------------------------------------------------------------------------
  // Remove
  // Ref: blob/Remove.cc (removeChunksImpl)
  // --------------------------------------------------------------------------

  /// Force delete: reads CR state, dispatches to removeCR/removeEC, retries on CAS failure.
  /// Returns OK if blob does not exist (idempotent).
  // 无元数据且疑似写入仍在进行时，仅在接管时长为正且已到期时尝试把 GC 记录转为待清理。
  CoTask<Result<KvRemoveRsp>> removeForceImpl(KvExecutionContextWrapper &context,
                                              const std::string &table,
                                              KvBlobKey &key);

  /// Conditional delete: skips readCR, uses provided metadata, returns kStaleVersion on CAS failure.
  /// Also returns kStaleVersion if blob does not exist (CAS on MetaChunk fails).
  // 条件删除把元数据标签冲突转成 kStaleVersion，EC 创建 GC 记录遇到已有记录则报 kTxnPermanentError。
  CoTask<Result<KvRemoveRsp>> removeConditionalImpl(KvExecutionContextWrapper &context,
                                                    const std::string &table,
                                                    KvBlobInfo &target);

  // --------------------------------------------------------------------------
  // List
  // Ref: blob/ListChunks.cc, blob/ListECBlobs.cc
  // --------------------------------------------------------------------------

  /// Single blob inspect implementation.
  // 在选定的 CR 链探测各类块，若请求 EC 详情则逐片比较实际标签与组标签。
  CoTryTask<KvBlobInspectResult> inspectImpl(KvExecutionContextWrapper &context,
                                             const std::string &table,
                                             const KvBlobKey &key,
                                             bool includeECFragments);

  /// Single blob migrate implementation (converges to the target layout in either direction).
  /// targetUsePerBlob: the layout this key should end up in (computed once by the caller via the
  /// deterministic gate).
  // 保留旧元数据供并发读取，在独立链写成新组后原子切换元数据并登记旧片待删。
  CoTask<Result<KvMigrateRsp>> migrateImpl(KvExecutionContextWrapper &context,
                                           const std::string &table,
                                           const KvBlobKey &key,
                                           net::RDMABuf buffer,
                                           BlobWriteCtx &writeCtx);

  /// List blobs on a chain by scanning KvMetaChunks (0x11 prefix).
  // 校验游标属于该表元数据区间，向首选目标列举并跳过无法反序列化的条目。
  CoTryTask<KvBlobList> listBlobsImpl(KvExecutionContextWrapper &context,
                                      const std::string &table,
                                      flat::ChainId chainId,
                                      std::optional<ListCursor> cursor,
                                      uint32_t maxResults,
                                      std::optional<flat::TargetId> targetId);

  // 从指定类型的块号区间扣除已配置表，表示当前降序扫描可进入的一段间隙。
  struct UnknownTableScanRange {
    // 本次扫描包含的下界，位于块类型起点或相邻已配置表的结束位置。
    ChunkId begin;
    // 排他上界由续扫位置确定，落在已配置表内时退到该表起点。
    ChunkId end;
    // 当前间隙耗尽后用较低相邻表的起点越过该表，继续向小块号扫描。
    std::optional<ChunkId> nextRangeEnd;
  };
  // 按快照中的表前缀计算游标下方最近的间隙，拒绝超出指定块类型的游标。
  Result<UnknownTableScanRange> unknownTableScanRange(const TableConfigs &tables,
                                                      KvChunkType chunkType,
                                                      std::optional<ChunkId> cursor) const;

  // 未知表的元数据列举与 GC 扫描共用原始分页结果。
  struct UnknownTableChunkList {
    // 保存划分本页区间时的配置，后续分表处理沿用相同的维护缺省值。
    std::shared_ptr<const EffectiveConfig> config;
    // 存放校验过区间和顺序、已去掉重放项及预读项的块记录。
    storage::ChunkMetaVector chunks;
    // 页内未读项使用包含式游标，跨间隙则使用排他边界。
    std::optional<ListCursor> nextCursor;
  };
  // 直接按链列举并多取一条定位续页，校验键格式和顺序，消除前缀键造成的重放。
  CoTryTask<UnknownTableChunkList> listUnknownTableChunks(KvChunkType chunkType,
                                                          flat::ChainId chainId,
                                                          std::optional<ListCursor> cursor,
                                                          uint32_t maxResults,
                                                          std::optional<flat::TargetId> targetId,
                                                          std::optional<uint64_t> timeout_us);

  /// Only for maintenance paths with explicit chains; leaves key-to-chain layout unset.
  // 为未注册表取快照中的全局缺省值并只构造当前接口标签，寻址须由调用者给出链号。
  ResolvedTableConfig maintenanceConfig(const EffectiveConfig &snapshot,
                                        const std::string &table,
                                        KvApiType apiType) const;

  /// List GcChunks (0x12 prefix) on a chain — Phase 1 of scanAndGC.
  /// Returns the raw GcChunk entries (blobId + gcInfo) and pagination cursor.
  // 扫描阶段保留清理所需的对象标识和版本，处理阶段无需重新计算键映射。
  struct GcEntry {
    // 从 GC 块号还原基础块号，以便定位同一对象的分片和元数据。
    ChunkId blobId;
    // 保存列举时的写入状态和 GC 标签，接管时必须比较该标签。
    KvCacheGcInfo gcInfo;
  };
  // 将已解析的清理任务和分页进度分开，单项处理失败不影响本页边界。
  struct GcListResult {
    // 只向后续处理批次传递能解析的 GC 记录。
    std::vector<GcEntry> entries;
    // 已知表按原始页最小块号续扫，反序列化跳过的项也计入扫描进度。
    std::optional<GcScanCursor> nextCursor;
  };
  // 在指定表的 GC 前缀区间降序列举，按页上限取记录并生成下页边界。
  CoTryTask<GcListResult> listGcChunksImpl(KvExecutionContextWrapper &context,
                                           const std::string &table,
                                           flat::ChainId chainId,
                                           std::optional<GcScanCursor> cursor,
                                           uint32_t maxBlobs);

  /// Process a single GcChunk: clean fragments and remove GcChunk if safe.
  /// @return true if the GcChunk was fully processed, false if skipped (writer still active).
  ///         Returns error on IO failure.
  // 保护期内返回跳过，到期后以旧标签将待写组转为待删组，比较失败时让出清理权。
  CoTryTask<bool> processGcChunk(KvExecutionContextWrapper &context,
                                 flat::ChainId chainId,
                                 const ChunkId &blobId,
                                 const KvCacheGcInfo &gcInfo);

  /// Clean a GcChunk that has no active-writer suspect (implicit cleanable or no implicit, no
  /// pendingGroups): delete implicit fragments (if implicitEtag non-empty + implicitStarted) + every
  /// removingGroup, then remove the GcChunk. @return true if fully cleaned, false if preempted.
  /// Shared by GC (after promotion) and removeForce (after takeover).
  // 拒绝仍有疑似写者的记录，依次清理隐式和显式组，最后尝试删除 GC 记录并忽略其错误。
  CoTryTask<bool> cleanupGcChunk(KvExecutionContextWrapper &context,
                                 flat::ChainId chainId,
                                 const ChunkId &blobId,
                                 const KvCacheGcInfo &gcInfo);

  // --------------------------------------------------------------------------
  // GC helpers
  // Ref: blob/GC.cc (startGC, removeGC, gcImpl),
  //      blob/Encode.cc (removeECFragments)
  // --------------------------------------------------------------------------

  /// Remove implicit EC fragments by ecEtag (chains obtained from CrEcMapping).
  /// Delegates to removeFragmentsOnChains, which performs a MetaChunk read for the
  /// live-version safety check (required under the relaxed Meta(EC)+GcChunk invariant).
  /// @param ownGcEtag  The caller's GcChunk etag — used to detect preemption by a concurrent writer.
  /// @return true if fragments were cleaned and it is safe to remove the GcChunk; false if a
  ///         concurrent change interrupted cleanup (see removeFragmentsOnChains for the exact cases).
  // 按 CR 映射取得隐式组链集合，用待删分片版本和本次 GC 版本分别保护清片与归属。
  CoTryTask<bool> removeECFragmentsForImplicitGroup(KvExecutionContextWrapper &context,
                                                    flat::ChainId crChainId,
                                                    const ChunkId &blobId,
                                                    const ETag &ecEtag,
                                                    const ETag &ownGcEtag,
                                                    const KvBlobKey &blobKey = {});

  /// Core fragment deletion over a resolved chain set.
  /// Round 1: exact CAS(expectedTag=ecEtag). Round 2: for fragments whose etag differs,
  /// read the current MetaChunk and force-delete only those whose actual etag != metaEtag
  /// (i.e. not the live version) — this avoids deleting fragments shared via overlapping
  /// chains with a newer committed version. Shared by implicit and explicit-group paths.
  ///
  /// Return semantics — three distinct outcomes:
  ///   - true:  fragments cleaned (or already gone); the caller may safely remove the GcChunk.
  ///   - false: this GC attempt lost a race to concurrent activity and did NOT remove anything
  ///            unsafe; the GcChunk is left intact for a later GC pass to retry. Two such cases:
  ///            (a) the GcChunk was removed or its gcEtag changed (ownership lost to another actor);
  ///            (b) a fragment's etag changed between the round-1 read and the round-2 force-delete
  ///                (a concurrent writer rewrote the slot; the CAS failed so nothing was clobbered).
  ///   - error: an unexpected/hard failure (e.g. storage error) — propagate it.
  // 首轮按旧标签删片，冲突后复查 GC 归属并排除可见及在途版本，再按实际标签尝试一次。
  CoTryTask<bool> removeFragmentsOnChains(KvExecutionContextWrapper &context,
                                          flat::ChainId crChainId,
                                          const ChunkId &blobId,
                                          const ECChainsView &chains,
                                          const ETag &ecEtag,
                                          const ETag &ownGcEtag,
                                          const KvBlobKey &blobKey = {});

  /// Delete the fragments of one explicit EC group, located via the group's own chain table.
  /// @return true if fragments were cleaned and it is safe to remove the GcChunk; false if a
  ///         concurrent change interrupted cleanup (see removeFragmentsOnChains for the exact cases).
  // 显式组按自身链表和版本定位，用组中保存的分片标签执行条件删除。
  CoTryTask<bool> removeECFragmentsForGroup(KvExecutionContextWrapper &context,
                                            flat::ChainId crChainId,
                                            const ChunkId &blobId,
                                            const KvCacheEcGroup &gcGroup,
                                            const ETag &ownGcEtag,
                                            const KvBlobKey &blobKey = {});

  /// Remove GcChunk with CAS.
  // 用当前 GC 标签删除回收记录，已缺失视为成功，标签冲突不得删除后继者的记录。
  CoTryTask<void> removeGC(KvExecutionContextWrapper &context,
                           flat::ChainId chainId,
                           const ChunkId &blobId,
                           const KvCacheGcInfo &gcInfo,
                           const KvBlobKey &blobKey = {});

  // --------------------------------------------------------------------------
  // Reconstruct-on-read
  // Ref: blob/Reconstruct.cc (reconstructImpl) — blob uses a separate
  //      batchReconstruct API; KvCache does inline reconstruct during read.
  // --------------------------------------------------------------------------

  /// Shared gate for best-effort reconstruct-on-read, called by readEC / readECWithFullScan
  /// when the read saw at least one definitive fragment failure. Records
  /// num_ec_reconstruct_needed, then applies the enable_reconstruct_on_read probability,
  /// write-bandwidth and read-deadline gates (each recording its skip metric) before
  /// invoking reconstructOnRead. Reconstruct failures are logged, never propagated.
  // 解码成功后依次检查采样、带宽和时间预算，修复失败不改变已取得的读结果。
  CoTask<void> maybeReconstructOnRead(KvExecutionContextWrapper &context,
                                      flat::ChainId crChainId,
                                      const ChunkId &blobId,
                                      const KvBlobKey &blobKey,
                                      const KvCacheBlobMeta &meta,
                                      net::RDMABuf buffer,
                                      const ResolvedEcGroup &ecGroup,
                                      const std::vector<ECFragmentState> &fragmentStates);

  /// Best-effort repair of missing/inconsistent EC fragments after a successful read.
  /// Writes back correct fragment data using CAS. Failures do not affect read result.
  // 重读元数据确认版本未变后重新编码，只对确定缺失或过期的分片做条件写。
  CoTryTask<void> reconstructOnRead(KvExecutionContextWrapper &context,
                                    flat::ChainId crChainId,
                                    const ChunkId &blobId,
                                    const KvBlobKey &blobKey,
                                    const KvCacheBlobMeta &meta,
                                    net::RDMABuf buffer,
                                    const ResolvedEcGroup &ecGroup,
                                    const std::vector<ECFragmentState> &fragmentStates);

  /// Best-effort cleanup of a permanently unrecoverable EC blob (unavailable fragments > m).
  /// Step 1 (atomic delete MetaChunk + create GcChunk) is always executed unconditionally.
  /// Step 2-3 (fragment cleanup + GcChunk removal) are gated by sideEffectSkipThreshold —
  /// if deadline is too tight, they are skipped and left for background GC.
  // 不可恢复时先原子删除匹配版本并合并 GC 记录，时间不足则把清片留给后续扫描。
  CoTryTask<void> cleanupUnrecoverableBlob(KvExecutionContextWrapper &context,
                                           flat::ChainId crChainId,
                                           const ChunkId &blobId,
                                           const KvBlobKey &blobKey,
                                           const KvCacheBlobMeta &meta,
                                           const std::vector<ECFragmentState> &fragmentStates,
                                           Duration sideEffectSkipThreshold);

  // --------------------------------------------------------------------------
  // Batch transaction helper
  // Ref: blob startTransactions() in blob/StorageClientBlobImpl.h
  // --------------------------------------------------------------------------

  /// Build the effective UserInfo for a table operation, applying per-table uid from config.
  // 从合并后的表配置构造本批访问身份，最终缺省身份由存储客户端补齐。
  flat::UserInfo effectiveUserInfo(const ResolvedTableConfig &config) const {
    // 从默认用户信息开始，不从键或表名推导系统用户。
    flat::UserInfo ui;
    // 只有表级或全局配置提供了 uid 才覆盖默认字段。
    if (config.uid) {
      // 此处只赋用户号，组号仍保留默认值。
      ui.uid = *config.uid;
    }
    // 存储客户端在用户号和组号均为零时使用启动时取得的进程身份。
    return ui;
  }

  /// Resolve a retry duration: zero means "use storage client default".
  /// Mirrors RetryConfig::mergeWith behavior for zero-valued fields.
  // 解释重试总时长的零值，使后续比较使用实际生效的预算。
  Duration resolveRetryDuration(Duration current) const {
    // 显式时长直接沿用，零值才回退到存储客户端的总重试时间。
    return (current == Duration::zero()) ? storageConfig_.retry().max_retry_time() : current;
  }

  /// Resolve, then cap with timeout: resolve zero to storage default, then min(resolved, cap).
  /// Shared by startTransactions and checkFastPath to ensure consistent timeout behavior.
  // 将调用者的时间上限应用到已解析的重试预算。
  Duration capRetryDuration(Duration current, Duration cap) const {
    // 先补齐缺省时间再取较小值，避免零值传到底层后重新继承更长的预算。
    return std::min(resolveRetryDuration(current), cap);
  }

  /// Build ReadOptions from kvConfig_.read_retry(), applying timeout_us cap if present.
  /// Shared by startTransactions and checkFastPath.
  // 为直接存储读构造选项，未知表区间列举使用此路径并传入关闭校验的标志。
  ReadOptions buildReadOptions(bool enableChecksum, std::optional<uint64_t> timeout_us) const {
    // 每次构造独立选项，调用者的超时限制不会改写客户端全局配置。
    ReadOptions opts;
    // 将本次读取的校验选择传给底层客户端。
    opts.set_enableChecksum(enableChecksum);
    // 首次失败后的等待时间取自普通读配置。
    opts.retry().set_init_wait_time(kvConfig_.read_retry().init_wait_time());
    // 限制后续退避的单次等待，区别于整个读取允许重试的时长。
    opts.retry().set_max_wait_time(kvConfig_.read_retry().max_wait_time());
    // 先复制普通读总预算，未给正超时时保留其缺省语义。
    opts.retry().set_max_retry_time(kvConfig_.read_retry().max_retry_time());
    // 未提供或传零时不额外缩短本次读的重试时间。
    if (timeout_us.has_value() && *timeout_us > 0) {
      // 接口以微秒传入，转换为与配置相同的时长类型再比较。
      auto cap = Duration(std::chrono::microseconds(*timeout_us));
      // 仅收紧最大重试时间，保留配置的单次退避参数。
      opts.retry().set_max_retry_time(capRetryDuration(opts.retry().max_retry_time(), cap));
    }
    // 返回可直接交给存储读接口的独立选项。
    return opts;
  }

  /// Build outer retry config for checkFastPath, consistent with sendOpsWithRetry's
  /// config_.retry().mergeWith(options.retry()) pattern: zero fields resolve to storage defaults.
  // 此辅助函数只合并普通事务参数，快速检查实际调用 buildCheckOuterRetry 叠加检查专用配置。
  ExponentialBackoffRetry buildOuterRetry(std::optional<uint64_t> timeout_us) const {
    // 缓存层未指定的等待时长由底层默认重试配置补足。
    const auto &storageRetry = storageConfig_.retry();
    // 取普通事务层参数，避免把单次块读的预算当成整轮预算。
    auto txnRetry = kvConfig_.txn_retry();
    // 首次等待为零时沿用存储层的初始退避。
    auto initWait =
        (txnRetry.init_wait_time() == Duration::zero()) ? storageRetry.init_wait_time() : txnRetry.init_wait_time();
    // 单次最大等待独立继承，允许只覆盖初始时间。
    auto maxWait =
        (txnRetry.max_wait_time() == Duration::zero()) ? storageRetry.max_wait_time() : txnRetry.max_wait_time();
    // 将最大重试时长也解析为实际值后再施加调用方限制。
    auto maxRetry = resolveRetryDuration(txnRetry.max_retry_time());
    // 只有正的微秒数才构成额外上限。
    if (timeout_us.has_value() && *timeout_us > 0) {
      // 调用方可缩短外层预算，不能延长配置中已有的上限。
      maxRetry = std::min(maxRetry, Duration(std::chrono::microseconds(*timeout_us)));
    }
    // 退避器接收毫秒单位的初始等待、等待上界及总预算。
    return ExponentialBackoffRetry(initWait.asMs(), maxWait.asMs(), maxRetry.asMs());
  }

  /// Build ReadOptions for check, using check_read_retry with fallback to read_retry.
  // 快速检查绕过事务工厂，需在此单独合并每次元数据读的选项。
  ReadOptions buildCheckReadOptions(bool enableChecksum, std::optional<uint64_t> timeout_us) const {
    // 检查专用的非零时长优先，未设置的字段逐项继承普通读配置。
    auto checkRetry = kvConfig_.read_retry().mergeWith(kvConfig_.check_read_retry());
    // 使用独立副本便于头尾两路随后分别指定目标偏好。
    ReadOptions opts;
    // 检查只读元数据，仍按表配置决定是否启用底层校验。
    opts.set_enableChecksum(enableChecksum);
    // 第一次重试前等待合并后的初始时长。
    opts.retry().set_init_wait_time(checkRetry.init_wait_time());
    // 单次等待上限防止反复失败后退避持续增长。
    opts.retry().set_max_wait_time(checkRetry.max_wait_time());
    // 先采用合并后的读预算，检查外层另有独立总预算。
    opts.retry().set_max_retry_time(checkRetry.max_retry_time());
    // 传入正超时才进一步限制底层读重试。
    if (timeout_us.has_value() && *timeout_us > 0) {
      // 保留调用方给出的微秒精度参与时长比较。
      auto cap = Duration(std::chrono::microseconds(*timeout_us));
      // 若两层读配置均为零，先取存储默认值再按请求上限截短。
      opts.retry().set_max_retry_time(capRetryDuration(opts.retry().max_retry_time(), cap));
    }
    // 同一批待查项复用这份选项，重试无需重新解析表配置。
    return opts;
  }

  /// Build outer retry for check, using check_txn_retry with fallback to txn_retry.
  // 快速检查自己维护待查集合，用事务层的等待规则控制各轮之间的退避。
  ExponentialBackoffRetry buildCheckOuterRetry(std::optional<uint64_t> timeout_us) const {
    // 取最后一级缺省值，供两套事务配置均未设置的时间项使用。
    const auto &storageRetry = storageConfig_.retry();
    // 检查专用设置只覆盖对应的非零字段，其他项先继承普通事务设置。
    auto checkTxnRetry = kvConfig_.txn_retry().mergeWith(kvConfig_.check_txn_retry());
    // 合并后初始等待仍为零时再使用底层配置。
    auto initWait = (checkTxnRetry.init_wait_time() == Duration::zero()) ? storageRetry.init_wait_time()
                                                                         : checkTxnRetry.init_wait_time();
    // 对每次最大等待执行相同的逐级回退。
    auto maxWait = (checkTxnRetry.max_wait_time() == Duration::zero()) ? storageRetry.max_wait_time()
                                                                       : checkTxnRetry.max_wait_time();
    // 确定重试剩余条目可用的外层总时长。
    auto maxRetry = resolveRetryDuration(checkTxnRetry.max_retry_time());
    // 没有正超时限制时保留合并后的检查预算。
    if (timeout_us.has_value() && *timeout_us > 0) {
      // 对外层循环单独取较小预算，不改变每次读的配置对象。
      maxRetry = std::min(maxRetry, Duration(std::chrono::microseconds(*timeout_us)));
    }
    // 转为整毫秒后，退避器会把总预算抬到至少容纳一次最大等待，短超时不能保证按时返回。
    return ExponentialBackoffRetry(initWait.asMs(), maxWait.asMs(), maxRetry.asMs());
  }

  // 只转换交给调度器的状态，结果数组保留业务函数返回的原始错误。
  static folly::Unexpected<Status> toTransactionError(const Status status) {
    // 根据错误码区分重新读取状态可能解决的竞争与其他错误。
    switch (status.code()) {
      // 旧标签失效说明先前读取的版本可能已经变化。
      case StorageClientCode::kChunkETagMismatch:
      // 仅创建时发现目标已存在，也需要重新判断是否为本次已成功的操作。
      case StorageClientCode::kChunkAlreadyExists:
        // 将这两种块级冲突改为事务等待重试信号，同时保留原始消息。
        return makeError(StorageClientCode::kTxnWaitAndRetry, status.message());
      // 其他错误沿用原有分类，例如写者保护期内的冲突无需在此轮反复争抢。
      default:
        // 让底层重试框架按原错误码决定是否继续。
        return makeError(status);
    }
  }

  /// Per-API transaction policy: which CR-chain resolution and retry profile overrides an API needs.
  /// std::nullopt override → use the KvCacheClientConfig defaults. Returned by txnPolicyForApi.
  // 每个接口声明是否依赖按键寻址以及哪些阶段需要专用重试配置。
  struct ApiTxnPolicy {
    // 策略借用客户端配置中的选项，构造批次选项时才合并其值。
    using RetryRef = std::reference_wrapper<const storage::client::RetryOptions>;
    // 默认由调用者直接给出链，按键访问的接口需显式启用查表。
    bool resolveCrChains = false;
    // 读和检查可给附带的修复或清理写设置独立退避。
    std::optional<RetryRef> writeRetryOverride;
    // 事务式检查使用专门的元数据读重试参数，空值沿用普通读。
    std::optional<RetryRef> readRetryOverride;
    // 只覆盖整项事务重跑策略，不直接改变底层读写的退避。
    std::optional<RetryRef> txnRetryOverride;
  };

  /// Single source of truth mapping each API to its CR-chain + retry policy (see KvCacheClient.cc).
  // 按接口选择策略，检查继承普通读的附加写设置，列举和扫描直接使用指定链。
  ApiTxnPolicy txnPolicyForApi(KvApiType apiType) const;

  /// Build the TransactionOptions for a batch: merge the policy's retry overrides over the config
  /// defaults, cap all max_retry_time by timeout_us, and set the read/write checksum flags.
  // 正数 timeout_us 分别限制事务、读、写的重试配置，三者不共用倒计时，写校验始终开启。
  txn::TransactionOptions buildTxnOptions(const ApiTxnPolicy &policy,
                                          bool enableChecksumOnRead,
                                          std::optional<uint64_t> timeout_us) const;

  /// Wraps each element in ops into a transaction with context and calls batchTransaction.
  /// @param Op             Operation type.
  /// @param Ret            Result value type (default Void).
  /// @param Func           Callable: CoTask<Result<Ret>>(KvExecutionContextWrapper&, Op&)
  /// @param ops            Span of operations.
  /// @param func           The callable.
  /// @param descFunc       Callable: std::string(const Op&) producing a per-op log description.
  /// @param config         Resolved table config — source of userInfo, ioTagCache, maxMetaChunkSize, etc.
  /// @param apiType        Which public API; selects ioTagCache and the per-API policy (txnPolicyForApi).
  /// @param timeout_us     Optional hard cap on all retry max_retry_time values.
  /// @param resolveCrChains False only for maintenance callers that require explicit chains on every operation.
  /// @return Vector of Result<Ret>, one per op.
  ///
  /// Everything except the per-op work (ops/func/descFunc) and the runtime timeout is derived from
  /// `config` + `apiType`: userInfo, ioTagCache, maxMetaChunkSize, the read-checksum toggle (only the
  /// kRead/kCheck APIs honor config.enable_checksum_on_read — every other API always verifies read
  /// checksums, since its internal reads are correctness-critical), whether to resolve CR chains, and
  /// the per-API retry profile overrides (see txnPolicyForApi — the single source of truth for that policy).
  // 将每个输入包装成独立事务，保留同下标的执行状态和最近一次业务结果直到整批结束。
  template <typename Op, typename Ret = Void, typename Func, typename DescFunc = std::nullptr_t>
  CoTask<std::vector<Result<Ret>>> startTransactions(std::span<Op> ops,
                                                     Func func,
                                                     DescFunc descFunc,
                                                     const ResolvedTableConfig &config,
                                                     KvApiType apiType,
                                                     std::optional<uint64_t> timeout_us = std::nullopt,
                                                     bool resolveCrChains = true) {
    // 先生成本批共享的用户身份，后续上下文只借用它。
    auto userInfo = effectiveUserInfo(config);
    // 接口枚举选出当前表的标签缓存，各轮回调沿用同一份调用信息。
    const IOTagCache &ioTagCache = config.ioTagCaches[static_cast<size_t>(apiType)];
    // 只有普通读和检查服从表级读校验开关，其他操作依赖内部读取作出更新决定。
    const bool enableChecksumOnRead =
        (apiType == KvApiType::kRead || apiType == KvApiType::kCheck) ? config.enable_checksum_on_read : true;

    // Per-API CR-chain + retry policy, and the resulting transaction options (retry profiles merged,
    // timeout cap applied, checksum set) — both are non-templated machinery (see KvCacheClient.cc).
    // 查询当前接口的寻址要求以及各层重试覆盖项。
    const ApiTxnPolicy policy = txnPolicyForApi(apiType);
    // 本批统一生成读写校验和重试选项，避免各键在重试时重新选择参数。
    const auto txnOptions = buildTxnOptions(policy, enableChecksumOnRead, timeout_us);

    // Resolve CR chains once at entry point (key→chain paths only). The routing handle is kept
    // alive for the whole call so the chains span stays valid across the contexts/transactions.
    // 协程保留路由共享引用，使借出的 CR 链数组在挂起和重试期间仍有效。
    std::shared_ptr<const hf3fs::client::RoutingInfo> routing;
    // 默认不提供链数组，显式链路径不能再依赖按键映射。
    const std::vector<flat::ChainId> *crChains = nullptr;
    // 接口需要按键定位且调用者未关闭解析时才查表，未知表维护可显式跳过。
    if (policy.resolveCrChains && resolveCrChains) {
      // 整批在入口取得同一份 CR 路由，后续路由刷新不会替换这份引用。
      routing = txnClient_->getCurrentRoutingInfo();
      // 按表号和版本取链数组，版本为零时选择该快照里的最新版本。
      const auto *chainTable = routing->raw()->getChainTable(config.cr_chain_table_id, config.cr_chain_table_version);
      // 缺失指定链表会导致整批无法定位，无需再创建单键事务。
      if (!chainTable) {
        // 为每个输入返回同样的路由错误，保留结果与请求的一一对应关系。
        co_return std::vector<Result<Ret>>(ops.size(),
                                           MAKE_ERROR_F(StorageClientCode::kRoutingError,
                                                        "CR chain table not found, tableId={} version={}",
                                                        config.cr_chain_table_id,
                                                        config.cr_chain_table_version));
      }
      // 借用路由内部的链数组，不为每个操作复制整张表。
      crChains = &chainTable->chains;
    }

    // 先给所有槽填入未初始化错误，业务回调完成后才替换为真实结果。
    std::vector<Result<Ret>> results(ops.size(), makeError(StorageClientCode::kNotInitialized));

    // 每个事务保存独立回调和描述，部分失败时框架可只重试失败项。
    std::vector<txn::Transaction> transactions;
    // 按输入规模预留事务数组，待所有回调构造完毕后再提交连续区间。
    transactions.reserve(ops.size());

    // Create contexts outside the lambda so that randomSeed stays stable across retries.
    // 在回调外持有包装器，使读分片的随机种子不会随重试重新生成。
    std::vector<KvExecutionContextWrapper> contexts;
    // 一次预留整批空间，构造过程中无需搬移先前的包装器。
    contexts.reserve(ops.size());

    // 按请求顺序建立映射，各回调只写自己下标对应的上下文和结果。
    for (size_t i = 0; i < ops.size(); i++) {
      // 为当前项绑定本批共享的身份、选项、表配置及步骤标签。
      contexts.emplace_back(*txnClient_, userInfo, txnOptions, config, ioTagCache);
      // 按键路径复用入口查到的链数组，显式链路径保留空指针。
      contexts[i].crChains = crChains;
      // 用表级字节上限覆盖包装器构造时的元数据缺省容量。
      contexts[i].maxMetaChunkSize = config.max_meta_chunk_size;
      // 注册可供重试的事务函数，真正执行要等下方批量提交。
      transactions.push_back(txnClient_->createTransaction(
          // 按值捕获下标和独立轮次计数，引用的数组及函数由外层协程维持到整批结束。
          [&ops, &func, &contexts, &results, &ioTagCache, i, iter = 0](txn::ExecutionContext &ctx,
                                                                       txn::Transaction &) mutable -> CoTryTask<Void> {
            // 每轮都换成框架新传入的执行上下文，避免沿用上轮已销毁的队列或直连对象。
            contexts[i].ctx = &ctx;
            // Layer 2: per-transaction latency and retry tracking
            // 按本次尝试计时，作用域覆盖业务协程等待各阶段 I/O 的时间。
            monitor::ScopedLatencyWriter txnLat(txn_latency, ioTagCache.opTagSet);
            // 第一次执行不计重试，后续重新进入同一回调才增加计数。
            if (iter > 0) {
              num_txn_retries.addSample(1, ioTagCache.opTagSet);
            }
            // 计数保存在可变闭包中，下轮可据此识别重新执行。
            iter++;
            // 清空上一轮已汇总的块计数，防止重试重复上报成功流量。
            contexts[i].chunkIO.reset();

            // 等当前键的业务协程执行到返回，完成某个中间 I/O 并不代表事务成功。
            auto result = co_await func(contexts[i], ops[i]);
            // 无论本轮成功或失败都汇总已发生的块操作，下一轮再清零。
            contexts[i].chunkIO.flush(contexts[i].ioTagCache);
            // 先保存本轮业务结果，重试耗尽时仍可返回原始冲突码，下一轮执行后才会覆盖它。
            results[i] = std::move(result);
            // 只判断外层结果是否成功，读取未命中的空可选值也属于正常完成。
            if (results[i]) {
              // 通知框架当前项无需再运行，实际返回值仍保存在结果数组中。
              co_return Void{};
            } else {
              // Record the error that caused the retry before propagating
              // 先记录原始错误，避免事务级重试信号掩盖具体冲突原因。
              num_txn_retry_errors.addSample(1, errorTagSet(ioTagCache.opTagSet, results[i].error().code()));
              // 向调度器返回转换后的状态，由框架结合错误分类和预算决定是否再次调用。
              co_return toTransactionError(results[i].error());
            }
          },
          // 创建事务时立即生成描述，避免延迟引用循环变量导致错指其他请求。
          [&]() -> std::string {
            // 没有描述函数时在编译期省去对它的调用。
            if constexpr (std::is_same_v<DescFunc, std::nullptr_t>) {
              // 空描述仍可创建事务，最终日志可用输入下标定位。
              return {};
            } else {
              // 从当前输入生成描述，事务重试沿用这段标识。
              return descFunc(ops[i]);
            }
          }()));
    }

    // batchTransaction 返回只表示调度结束，逐项成败取自回调写入的 results，未执行的槽仍为 kNotInitialized。
    co_await txnClient_->batchTransaction({transactions.begin(), transactions.end()}, userInfo, txnOptions);

    // Log final transaction failures — the txn client only logs at DBG3 level.
    // 整批结束后按日志开关筛选最终失败，关闭日志不会影响结果返回。
    if (kvConfig_.enable_log_txn_failure()) {
      // 逐项检查最后一轮结果，成功项无需再记失败日志。
      for (size_t i = 0; i < results.size(); i++) {
        // 只有外层错误才进入此分支，正常缓存未命中不会作为事务失败报告。
        if (!results[i]) {
          // 使用业务错误码决定过滤和严重级别，不使用交给调度器的替代码。
          auto errCode = results[i].error().code();
          // 已提交版本尚在保护期时可省略高频的已存在日志。
          if (errCode == StorageClientCode::kBlobAlreadyExists &&
              !kvConfig_.enable_log_txn_failure_blob_already_exists()) {
            // 仅跳过这一项的输出，错误仍保留给调用方。
            continue;
          }
          // 访问时间保护导致的删除拒绝有独立日志开关。
          if (errCode == StorageClientCode::kChunkAccessTimestampMismatch &&
              !kvConfig_.enable_log_txn_failure_access_time_mismatch()) {
            // 该过滤只影响日志，继续检查批内其他项。
            continue;
          }
          // 延迟组织当前失败的日志内容，按是否提供描述函数选择定位方式。
          const auto message = [&](std::string_view prefix) {
            // 未提供描述函数的模板实例以请求下标标识失败项。
            if constexpr (std::is_same_v<DescFunc, std::nullptr_t>) {
              return fmt::format("{} [{}] error={}", prefix, i, results[i].error());
            } else {
              // 有描述函数时补入键或链等定位信息及原始错误。
              return fmt::format("{} {} error={}", prefix, descFunc(ops[i]), results[i].error());
            }
          };
          // 在途写者受保护属于预期竞争，按警告记录，其他最终失败走错误日志。
          if (errCode == StorageClientCode::kWriteConflict) {
            // Another writer still holds this key, so the client declines the overwrite instead of retrying.
            // This is normal under concurrency, so WARN rather than ERR.
            XLOG(WARN, message("Transaction failed:"));
          } else {
            // kChunkAlreadyExists triggers transaction retries; a final failure is logged as ERR.
            XLOG(ERR, message("Transaction failed after all retries:"));
          }
        }
      }
    }

    // 按原始顺序交回各项最后的业务结果，批内成功项不会因其他项失败被回滚。
    co_return results;
  }

  // --------------------------------------------------------------------------
  // Chain mapping helpers
  // Ref: blob CrEcMapping in blob/StorageClientBlobImpl.h
  // --------------------------------------------------------------------------

  /// Compute CR chain for a KvBlobKey using internal hash mapping.
  /// Note: No blob client equivalent — blob client receives chain mapping from
  ///       external caller. KvCache computes key→CR chain internally via hash.
  // 调用表选定的映射器，利用表名、树键和每树链数同时返回 CR 链号和表内下标。
  Result<CrChainSelection> getCRChain(const std::string &table,
                                      const KvBlobKey &key,
                                      const ResolvedTableConfig &config,
                                      const std::vector<flat::ChainId> &crChains);

  // --------------------------------------------------------------------------
  // CrEcMapping — reuses blob client pattern
  // Ref: blob CrEcMapping in blob/StorageClientBlobImpl.h
  // --------------------------------------------------------------------------

  // 将管理路由中的表级映射展开为按 CR 链直查的隐式 EC 组索引。
  struct CrEcMapping {
    // 每条 CR 链的映射项描述目标表、组位置及默认编码布局。
    struct MappingInfo {
      // 隐式分片所在的 EC 表编号来自管理路由中的映射定义。
      flat::ChainTableId ecTableId;
      // 按指定 EC 表版本解释组号，避免把旧下标套到其他链数组上。
      flat::ChainTableVersion ecTableVersion;
      // 用 CR 链表下标整除映射中的每组链数得到从零起算的组号。
      uint32_t ecGroupId;
      // 新写使用这里的编码参数，旧对象读取仍需结合已持久化的片数和算法。
      erasure_coding::EncodingArgs encodingArgs;
    };

    // 按映射编号保留原始定义，路由回调据此判断是否需要重建。
    std::unordered_map<flat::CrEcMappingId, flat::CrEcMappingInfo> mappings;
    // 以实际 CR 链号为键，读写与清理隐式组时无需重新遍历所有表。
    std::unordered_map<flat::ChainId, MappingInfo> chainsMapping;

    // 比较映射数量、编号和定义内容，只有这些发生变化才要求刷新索引。
    bool needUpdate(const std::shared_ptr<flat::RoutingInfo> routing);
    // 遍历固定版本的 CR 表展开分组，表缺失或同链指向冲突的目标时返回错误。
    static Result<std::shared_ptr<CrEcMapping>> create(std::shared_ptr<const flat::RoutingInfo> routing);
  };

  /// Resolve the EC group to use for reading a blob, hiding implicit-vs-new details.
  /// Explicit meta.ec_groups are used directly; an empty ec_groups (implicit
  /// group) is synthesized from the global CrEcMapping. Randomly picks one group when
  /// several exist, then resolves its chains from the chain table.
  /// Returns an owning, ecOffset-rotated view.
  // 显式组只有一个时直接使用，多个时随机选一个，列表为空才合成隐式组，组标签为空则沿用对象标签。
  Result<ResolvedEcGroup> resolveReadEcGroup(flat::ChainId crChainId, const KvCacheBlobMeta &meta);

  /// Allocate a per-blob EC group from the chain table specified in config.
  /// Deterministic placement uses the CR index and, when spreading, the blob key.
  // 按配置选组并检查实际表容量，用种子对组宽取模设置偏移，越界时返回路由错误。
  Result<KvCacheEcGroup> allocatePerBlobEcGroup(const ResolvedTableConfig &config,
                                                const std::string &key,
                                                uint32_t crChainIdx,
                                                uint32_t ecOffsetSeed);

  /// Build the implicit EC group for a CR chain from the live CrEcMapping (load + find).
  /// Layout source depends on `meta`:
  ///   - meta == nullptr (write/GC): derive k/encoding from the mapping's encodingArgs and
  ///     ecOffset from `ecOffsetSeed` (seed % (k+m)).
  ///   - meta != nullptr (read): use the blob's persisted meta.implicit* (k/encoding/ecOffset)
  ///     so the read reproduces the exact layout the blob was written with; `ecOffsetSeed` is ignored.
  /// Group only — chains are resolved separately via resolveEcGroup.
  // 读旧对象采用元数据记录的片数、算法和偏移，新写与清理按当前映射合成组。
  Result<KvCacheEcGroup> buildImplicitEcGroup(flat::ChainId crChainId,
                                              const KvCacheBlobMeta *meta = nullptr,
                                              uint32_t ecOffsetSeed = 0);

  /// Resolve a KvCacheEcGroup into a ResolvedEcGroup (k+m chains pre-rotated by ecOffset
  /// + the group). The single "group → resolved" step shared by read and write paths.
  // 将组描述与按表版本解析的链视图一同返回，解析失败时不产生部分结果。
  Result<ResolvedEcGroup> resolveEcGroup(KvCacheEcGroup group);

  /// One-shot implicit resolve for the write path: buildImplicitEcGroup + resolveEcGroup.
  /// For callers that already know the group is implicit (overwrite coverage checks).
  // 覆盖判断和预期标签推导需要同时取得隐式写布局及其实际链集合。
  Result<ResolvedEcGroup> resolveImplicitWriteEcGroup(flat::ChainId crChainId, uint32_t ecOffsetSeed);

  /// Build a KvCacheEcGroup from a CrEcMapping entry plus per-blob parameters.
  /// Shared by read, write, and GC implicit paths.
  // 继承映射的总链数，扣除指定数据片数得到校验片数，数据片超过组宽则拒绝。
  static Result<KvCacheEcGroup> synthesizeImplicitEcGroup(const CrEcMapping::MappingInfo &info,
                                                          uint8_t dataFragments,
                                                          EncodingType encoding,
                                                          uint8_t ecOffset);

  /// Resolve the k+m EC chains of an explicit KvCacheEcGroup from its own chain table
  /// (ecChainStart = (k+m) * ecGroupId) as a zero-copy view, pre-rotated by ecOffset.
  /// Shared by read, write, and GC paths.
  // 校验组宽、起始下标和链表范围，成功后返回持有路由快照的连续切片。
  Result<ECChainsView> resolveEcGroupChains(const KvCacheEcGroup &group);

  // --------------------------------------------------------------------------
  // Member variables
  // --------------------------------------------------------------------------

  // 借用管理客户端注册和移除路由监听，外部需让它存活到本客户端停止。
  hf3fs::client::ICommonMgmtdClient &mgmtdClient_;
  // 构造时随机分配，底层存储客户端和本实例的路由监听名称共用此标识。
  ClientId clientId_;
  // 启动时独占创建，表快照初始化失败或停止时先停用再释放。
  std::unique_ptr<txn::StorageClientTxn> txnClient_;
  // 路由回调原子替换映射，已加载的共享引用可继续使用原索引。
  folly::atomic_shared_ptr<CrEcMapping> crEcMapping_;
  // 借用可热更新的缓存配置，表项通过回调重建，重试和日志选项也会直接读取。
  const KvCacheClientConfig &kvConfig_;
  // 整套表定义与维护缺省值一次发布，停止时置空，已有持有者仍可读原快照。
  folly::atomic_shared_ptr<EffectiveConfig> effectiveConfig_;
  // 持有配置回调的注册凭据，停止时先释放它以撤销后续更新通知。
  std::unique_ptr<config::ConfigCallbackGuard> onConfigUpdated_;
  // 存储客户端构造和重试默认值解析都依赖这份外部配置。
  const StorageClient::Config &storageConfig_;

  // Reconstruct-on-read write bandwidth limiter (shared across all tables).
  // 同一客户端内所有表共用一个读后修复令牌桶，预算耗尽时跳过本次修复。
  TokenBucketRateLimiter reconstructWriteLimiter_;
};

}  // namespace hf3fs::kvcache
