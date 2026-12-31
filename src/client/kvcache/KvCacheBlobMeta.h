#pragma once

#include <cstdint>
#include <fmt/format.h>
#include <folly/logging/xlog.h>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "client/storage/blob/ErasureCode.h"
#include "common/serde/Serde.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "common/utils/TagsMap.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"
#include "common/utils/Varint32.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/storage/ChunkIdPrefix.h"
#include "fbs/storage/Common.h"

namespace hf3fs::kvcache {

// 元数据沿用存储层打包的主、次访问时间。
using hf3fs::storage::AccessTimestamp;
// 列举时用块头指定的算法重新计算内联内容校验值。
using hf3fs::storage::ChecksumInfo;
// 校验算法标识与存储协议保持一致。
using hf3fs::storage::ChecksumType;
// 对象及其关联块共用存储层的二进制标识类型。
using hf3fs::storage::ChunkId;
// 存储层的范围类型携带块标识边界和处理数量。
using hf3fs::storage::ChunkIdRange;
// 对象、分片和回收记录各自用版本标签做条件更新。
using hf3fs::storage::ETag;
// 点读结果同时提供序列化缓冲区和块头字段。
using hf3fs::storage::IOResult;
// 将组内持久化参数还原为纠删码实现接受的参数集合。
using hf3fs::storage::client::blob::EncodingArgs;
// 编码类型决定读取分片时采用的纠删码方案。
using hf3fs::storage::client::blob::EncodingType;
// 引入存储客户端用于按编码参数创建编解码器的工厂。
using hf3fs::storage::client::blob::ErasureCodeFactory;
// 编解码操作共用存储客户端的纠删码接口。
using hf3fs::storage::client::blob::IErasureCode;
// 指针别名沿用存储层编解码器的持有方式。
using hf3fs::storage::client::blob::IErasureCodePtr;

// ============================================================================
// KvChunkType — Chunk type prefix for KvCache (0x10~0x13, distinct from blob's 0x00~0x03)
// ============================================================================

/// Internal implementation details — not part of the public API.
// 将块前缀和标识转换集中在内部，外层按需引出。
namespace detail {

// 首字节区分同一物理键下的数据、索引、回收记录和分片。
enum KvChunkType : uint8_t {
  // 对象标识采用数据块前缀，零长度 CR 对象可以没有实际数据块。
  KvDataChunk = 0x10,        // Small data storage (CR state)
  // 列举以元数据块为入口，即使回滚策略让点读返回未命中，块仍可能被列出。
  KvMetaChunk = 0x11,        // Blob metadata (always exists)
  // 回收块既跟踪在写分片，也可在提交后保留待删旧组。
  KvGcChunk = 0x12,          // GC tracking info (during EC transitions)
  // 纠删码分片在各自的链上使用相同的物理键后缀。
  KvECFragmentChunk = 0x13,  // EC-encoded data fragments
};

// Bound to the central chunk id prefix registry (fbs/storage/ChunkIdPrefix.h).
// 编译期比对公共前缀，避免客户端构造的数据块落入错误命名空间。
static_assert(KvDataChunk == static_cast<uint8_t>(storage::ChunkIdPrefix::KvData));
// 元数据扫描边界必须与存储层登记的类型一致。
static_assert(KvMetaChunk == static_cast<uint8_t>(storage::ChunkIdPrefix::KvMeta));
// 回收扫描依赖同一个 GC 类型字节。
static_assert(KvGcChunk == static_cast<uint8_t>(storage::ChunkIdPrefix::KvGC));
// 校验分片寻址和存储层的 EC 前缀约定一致。
static_assert(KvECFragmentChunk == static_cast<uint8_t>(storage::ChunkIdPrefix::KvEC));

// ============================================================================
// Chunk ID helper functions (adapted for 0x10 prefix)
// ============================================================================

/// Returns [begin, end) range for KvDataChunk IDs.
// 给出跨表的数据块标识半开区间。
inline std::pair<ChunkId, ChunkId> kvBlobIdRange() {
  // 单字节下界包含全部数据键，下一类型是排他上界。
  return {ChunkId(std::string(1, KvChunkType::KvDataChunk)), ChunkId(std::string(1, KvChunkType::KvDataChunk + 1))};
}

/// Returns [begin, end) range for KvECFragmentChunk IDs.
// 构造覆盖所有表的纠删码分片范围。
inline std::pair<ChunkId, ChunkId> kvEcFragmentChunkRange() {
  // 从分片前缀开始，到紧邻的下一前缀之前结束。
  return {ChunkId(std::string(1, KvChunkType::KvECFragmentChunk)),
          ChunkId(std::string(1, KvChunkType::KvECFragmentChunk + 1))};
}

/// Returns [begin, end) range for KvMetaChunk IDs (0x11 prefix).
// 返回元数据块的完整命名空间，单表列举还需进一步限定表名。
inline std::pair<ChunkId, ChunkId> kvMetaChunkRange() {
  // 用相邻类型字节划界，不依赖物理键长度。
  return {ChunkId(std::string(1, KvChunkType::KvMetaChunk)), ChunkId(std::string(1, KvChunkType::KvMetaChunk + 1))};
}

/// Checks if chunkId starts with KvDataChunk prefix (0x10).
// 只检查对象标识的类型，不验证表名和逻辑键。
inline bool isKvBlobId(const ChunkId &chunkId) {
  // 先排除空串以免访问不存在的首字节。
  return !chunkId.data().empty() && static_cast<uint8_t>(chunkId.data()[0]) == KvChunkType::KvDataChunk;
}

/// Extracts the blob ID by replacing the first byte with KvDataChunk prefix.
// 从关联块还原统一的对象标识，供列举和回收路径使用。
inline ChunkId getKvBlobId(const ChunkId &chunkId) {
  // 空标识无法替换类型字节，按内部约束破坏处理。
  XLOGF_IF(FATAL, chunkId.data().empty(), "BUG: empty chunkId");
  // 复制原始字节，保留调用者持有的块标识。
  auto blobId = chunkId.data();
  // 只换前缀，表名和逻辑键都保持原样。
  blobId[0] = KvChunkType::KvDataChunk;
  // 让返回的对象标识接管改写后的缓冲区。
  return ChunkId(std::move(blobId));
}

/// Constructs a chunk ID with specific KvChunkType from a KvDataChunk-prefixed blob ID.
// 从标准对象标识派生指定类型的关联块标识。
inline ChunkId getKvChunkId(const ChunkId &blobId, KvChunkType chunkType) {
  // 输入必须带数据块前缀，避免把任意存储键当成对象。
  XLOGF_IF(FATAL, !isKvBlobId(blobId), "BUG: not a kv blob id");
  // 在副本上改写，原对象标识还能继续派生其他块。
  auto id = blobId.data();
  // 由调用者选择目标类型，链位置需要另行解析。
  id[0] = chunkType;
  // 移交新标识，保留全部二进制后缀。
  return ChunkId(std::move(id));
}

}  // namespace detail

// Re-export internal types used extensively in implementation.
// 对外提供从元数据或回收块找回对象的入口。
using detail::getKvBlobId;
// 让读写请求能从对象定位各类关联块。
using detail::getKvChunkId;
// 对外暴露数据前缀检查，供客户端校验内部约束。
using detail::isKvBlobId;
// 引出跨表数据块范围供按类型限定查询。
using detail::kvBlobIdRange;
// 对外共用单字节块类型定义。
using detail::KvChunkType;
// 提供分片命名空间的扫描边界。
using detail::kvEcFragmentChunkRange;
// 提供对象元数据命名空间的扫描边界。
using detail::kvMetaChunkRange;
// 直接引出数据类型，供构造读写操作时选择。
using detail::KvChunkType::KvDataChunk;
// 分片操作用该枚举值替换数据前缀。
using detail::KvChunkType::KvECFragmentChunk;
// 回收扫描和条件更新共用此类型。
using detail::KvChunkType::KvGcChunk;
// 元数据点读与范围扫描共用此类型。
using detail::KvChunkType::KvMetaChunk;

// ============================================================================
// StorageType — CR vs EC
// ============================================================================

// 元数据中的布局标志决定读路径去哪里取对象内容。
enum class StorageType : uint8_t {
  // 链式复制布局从对象所在 CR 链读取数据。
  CR = 0,  // Data stored in KvDataChunk
  // 纠删码布局还要根据显式组或全局映射解析分片链。
  EC = 1,  // Data stored in KvECFragmentChunks
};

// Per-blob EC group: records the EC location of a blob's fragments, replacing the
// global crEcMapping for flexible scaling. A blob may hold multiple groups (multi-replica
// for load balancing). When ec_groups is empty and storageType==EC, the blob uses
// an implicit group whose position is determined by the global CrEcMapping.

// 描述一批连续的分片链及其编码方式，既可供读取也可供回收。
struct KvCacheEcGroup {
  // 链表编号与下方版本一起定位路由中的 EC 链表。
  SERDE_STRUCT_FIELD(ecChainTable, Varint32{0});
  // 固定写入时的链表版本，避免用另一版排列解释组号。
  SERDE_STRUCT_FIELD(ecChainTableVer, Varint32{0});
  // 数据分片数决定分片长度及解码所需的数据规模。
  SERDE_STRUCT_FIELD(ecDataFragments, uint8_t(0));
  // 校验分片数与数据分片数相加得到整组链数。
  SERDE_STRUCT_FIELD(ecParityFragments, uint8_t(0));
  // 零基组号乘以组宽即为链表中连续切片的起点。
  SERDE_STRUCT_FIELD(ecGroupId, Varint32{0});
  // Per-blob rotation offset within the group's k+m chains (0 = no rotation).
  // Fragment i lives on chain[(i + ecOffset) % (k+m)].
  // 在组内循环平移分片到链的对应关系，零表示原顺序。
  SERDE_STRUCT_FIELD(ecOffset, uint8_t(0));
  // Erasure-coding scheme for this group. Self-describing so a blob may hold
  // multiple EC groups encoded differently.
  // 每个显式组自带编码类型，读取时无需从其他组推断。
  SERDE_STRUCT_FIELD(ecEncoding, EncodingType());
  // CAS etag of this group's fragments. Its meaning differs by where the group is stored:
  //
  //   - In KvCacheBlobMeta.ec_groups (a live blob's committed groups): normally LEFT EMPTY. An EC
  //     fragment is written under the same etag as its MetaChunk, so a committed group's fragment etag
  //     is just meta.etag — storing it here would be redundant. The read path falls back to meta.etag
  //     when this is empty (and the synthesized implicit group never carries one). The field is
  //     reserved only for a future blob whose groups were written at different times with diverging
  //     etags (e.g. multi-replica).
  //   - In KvCacheGcInfo.pendingGroups / removingGroups (groups tracked for cleanup): REQUIRED and
  //     authoritative — it is the CAS etag the GC/delete path uses to remove the fragments, and the
  //     reason this field exists at all.
  //
  // Kept as the last serde field per the "append only" rule.
  // 已提交组可继承元数据版本，回收组必须带有条件删除分片所需的实际版本。
  SERDE_STRUCT_FIELD(etag, ETag());

 public:
  // 先扩宽再求和，得到链切片长度和组内轮转周期。
  size_t totalFragments() const { return (size_t)ecDataFragments + ecParityFragments; }

  /// Return a copy of this group tagged with `e`. Used to pair a group with its fragments' etag when
  /// recording it in a GcChunk's pending/removing groups.
  // 为回收记录复制一个带指定分片版本的组，保留原布局描述。
  KvCacheEcGroup withEtag(ETag e) const {
    // 保留链表、组号、编码和轮转位置。
    KvCacheEcGroup g = *this;
    // 用本次写入的标签标识这一批分片。
    g.etag = std::move(e);
    // 返回独立副本，不改变已提交元数据中的组。
    return g;
  }

  // 把持久化组描述转换为编解码器的输入。
  EncodingArgs encodingArgs() const {
    // 仅提取编码所需参数，不把路由字段传给编解码器。
    return EncodingArgs{
        // 使用该组自己的编码算法。
        .encodingType = ecEncoding,
        // 数据片数量来自组描述，可能与当前配置不同。
        .dataFragments = ecDataFragments,
        // 校验片数量决定额外生成的冗余片数。
        .parityFragments = ecParityFragments,
        // 编码字长固定为八位。
        .wordSize = 8,
    };
  }

  /// Whether two groups are the SAME EC group — identical (ecChainTable, ecChainTableVer,
  /// ecDataFragments, ecParityFragments, ecGroupId). This is the group's identity/placement; ecOffset
  /// (only rotates fragment→chain assignment within the batch), ecEncoding and etag are attributes, not
  /// identity, and are intentionally NOT compared.
  ///
  /// Directional guarantee (the whole point): a TRUE result GUARANTEES the two groups resolve to the
  /// same batch of physical chains (no false positive — same table@ver + same groupId + same k/m ⇒ same
  /// k+m chains). A FALSE result does NOT prove they are disjoint: different (ecChainTable,
  /// ecChainTableVer) can still resolve to the same physical chains (the chain-table→chain mapping is
  /// neither injective nor predictable here), so this has false negatives. Therefore it is an
  /// OPTIMIZATION / diagnostic only — never rely on it to prove two groups are disjoint. Correctness
  /// under chain overlap is guaranteed solely by the GC Meta-reference check (removeFragmentsOnChains
  /// round 2), which refuses to delete any fragment whose actual etag equals the live
  /// MetaChunk etag. sameEcGroup only lets us skip the obvious same-table same-groupId case to avoid
  /// needless GC churn and a benign cross-check trip.
  // 判断两组是否必然复用同一批链，结果为假仍可能存在物理重叠。
  bool sameEcGroup(const KvCacheEcGroup &o) const {
    // 先要求路由中的链表和版本完全相同。
    return ecChainTable.value == o.ecChainTable.value && ecChainTableVer.value == o.ecChainTableVer.value &&
           // 两类分片数相同才能按相同布局解释组宽。
           ecDataFragments == o.ecDataFragments && ecParityFragments == o.ecParityFragments &&
           // 比较同一切片的组号，轮转、编码和分片版本不参与定位。
           ecGroupId.value == o.ecGroupId.value;
  }
};

// ============================================================================
// KvCacheBlobMeta — Blob metadata (stored in KvMetaChunk, always present)
//
// SERDE compatibility: binary serialization is positional (field order matters).
// After launch, only APPEND new fields at the end. Do NOT delete or insert
// fields in the middle — this would break deserialization of existing data.
// ============================================================================

// 合并元数据块内联负载与块头信息，供读、列举和条件删除共用。
struct KvCacheBlobMeta {
  // --- Core fields ---
  // 原始对象字节数，不含纠删码分片补齐部分。
  SERDE_STRUCT_FIELD(length, uint64_t(0));
  // 保存原文的 CRC32C，写入重试时与长度一起核对同标签的已提交版本，列举另验内联负载。
  SERDE_STRUCT_FIELD(checksum, uint32_t(0));
  // 默认按 CR 解释，只有 EC 布局才需进一步分辨分组方式。
  SERDE_STRUCT_FIELD(storageType, StorageType::CR);

  // --- EC encoding parameters for the IMPLICIT (mapping-based) group only ---
  // Authoritative only when storageType == EC AND ec_groups is empty (implicit blob). For per-blob
  // blobs each KvCacheEcGroup in ec_groups is self-describing; these mirror group[0] but are never
  // read on the per-blob path (see resolveReadEcGroup). Named implicit* to make that scope explicit.
  // 隐式组读取按写入时记录的编码类型恢复。
  SERDE_STRUCT_FIELD(implicitEncoding, EncodingType());
  // 隐式组用此数据片数与映射提供的总链数推导校验片数。
  SERDE_STRUCT_FIELD(implicitDataFragments, uint8_t(0));
  // 恢复隐式组写入时的分片轮转，避免把链序误作分片序。
  SERDE_STRUCT_FIELD(implicitEcOffset, uint8_t(0));  // EC chain rotation offset (0 = no rotation)

  // --- Tree structure fields ---
  // 保存逻辑根键，列举时无需从当前键反推出树根。
  SERDE_STRUCT_FIELD(root, std::string());        // Root key of the tree
  // 保存节点深度，文件布局重新寻址时需要它。
  SERDE_STRUCT_FIELD(depth, uint32_t(0));         // Depth in the tree (root node depth=0)
  // 写入方未给父节点时保存空串。
  SERDE_STRUCT_FIELD(parentKey, std::string());   // Parent key (empty string means no parent, i.e. root node)
  // 预留父版本字段，下面两个构造函数均不填充。
  SERDE_STRUCT_FIELD(parentEtag, std::string());  // Parent's etag at write time (reserved, not yet used)

  // --- Business fields ---
  // User-defined attributes. A TagsMap keeps map semantics but stores the tags as a flat vector of
  // pairs (insertion-ordered, no per-element node allocation); serde serialization is binary- and
  // readable-format compatible with the std::map used historically, so old on-disk data keeps parsing.
  //
  // Tags are written as-is and TagsMap does NOT deduplicate — the writer must guarantee unique keys.
  // 原样保存业务属性，重复键需由写入方自行避免。
  SERDE_STRUCT_FIELD(userAttrs, TagsMap{});

  // An EC blob with empty ec_groups uses the implicit group from the global CR-to-EC mapping.
  // KvCacheClient::resolveReadEcGroup synthesizes that group on read and uses explicit groups as stored.
  // EC 下空向量表示依赖全局映射，多组时 resolveReadEcGroup 随机选一组，本次解析失败不改试其他组。
  SERDE_STRUCT_FIELD(ec_groups, std::vector<KvCacheEcGroup>{});

 public:
  // Non-serialized fields (populated from IOResult / ChunkMeta after deserialization)
  // 来自元数据块头的版本，供条件更新和未单独标记版本的分片使用。
  ETag etag;
  // 从块时间戳恢复创建时间，多副本列举会取同键最大值。
  UtcTime createTime;  // From IOResult.timestamp / ChunkMeta.timestamp
  // 两个访问时间分量在列举合并时分别更新。
  AccessTimestamp accessTimestamp;
  // 记录块头中的访问次数，多副本合并仍沿用基准页的值。
  uint32_t accessCount = 0;
  // 点读可保留完整响应，直接从列举记录构造时无需存入点读结果。
  std::optional<IOResult> ioresult;

  /// Deserialize from IOResult (after reading KvMetaChunk).
  /// NOTE: checksum verification is NOT done here — the storage client already verifies
  /// via ReadIO::verifyChecksum() when enableChecksum(true) is set.
  // 点读解码内联元数据，块校验由启用校验的存储读路径负责。
  Result<Void> deserialize(flat::ChainId chainId, const ChunkId &blobId, IOResult ioresult) {
    // 从响应持有的缓冲区恢复参与序列化的字段。
    auto result = serde::deserialize(*this, ioresult.allocatedBuf);
    // 格式无法解析时不能继续用默认布局读取数据。
    if (!result) {
      // 用对象标识、链号和响应校验信息定位损坏记录。
      XLOGF(CRITICAL, "Failed to deserialize KvCacheBlobMeta {}@{}, checksum {}", blobId, chainId, ioresult.checksum);
      // 把解码失败归为数据损坏，阻止调用者消费部分字段。
      return makeError(StorageClientCode::kDataCorruption, "failed to deserialize kvcache meta");
    }
    // 从块头补齐内联负载中没有的对象版本。
    this->etag = ioresult.etag;
    // 使用存储返回的时间，避免把本地解码时间当作创建时间。
    this->createTime = ioresult.timestamp;
    // 保留读到的双访问时间，供后续条件操作使用。
    this->accessTimestamp = ioresult.accessTimestamp;
    // 同步带回块头记录的访问次数。
    this->accessCount = ioresult.accessCount;
    // 提取块头后才转移响应，保留原始读结果及其缓冲区。
    this->ioresult = std::move(ioresult);
    // 持久化字段和运行时字段均已就绪。
    return Void{};
  }

  /// Deserialize from ChunkMeta (inline data from listChunks).
  /// NOTE: checksum IS verified here because the storage client does NOT verify
  /// checksums in the listChunks path — this is the only verification point.
  // 列举没有普通读校验步骤，须先核实内联元数据再恢复对象。
  Result<Void> deserializeFromChunkMeta(flat::ChainId chainId, const storage::ChunkMeta &chunkMeta) {
    // 按块头指定的算法覆盖整个内联字节串，包含其中的零字节。
    auto checksum = ChecksumInfo::create(chunkMeta.checksum.type,
                                         (const uint8_t *)chunkMeta.inlineData.data(),
                                         chunkMeta.inlineData.size());
    // 重算结果与块头不符时不再尝试解码。
    if (chunkMeta.checksum != checksum) {
      // 记录损坏块及所在链，调试构建下该诊断可终止进程。
      XLOGF(DFATAL, "KvCacheBlobMeta listChunks {}@{}, checksum mismatch", chunkMeta.chunkId, chainId);
      // 返回校验损坏，已配置表可跳过该条，未知表则中止本页。
      return makeError(StorageClientCode::kDataCorruption, "kvcache meta checksum mismatch");
    }
    // 以完整内联长度构造反序列化所需的字节容器。
    storage::UInt8Vector buf((uint8_t *)chunkMeta.inlineData.data(), chunkMeta.inlineData.size());
    // 将通过校验的负载解码到当前元数据对象。
    auto result = serde::deserialize(*this, buf);
    // 校验一致也不能保证字节符合元数据格式。
    if (!result) {
      XLOGF(CRITICAL, "Failed to deserialize KvCacheBlobMeta from listChunks {}@{}", chunkMeta.chunkId, chainId);
      // 结构解析失败同样向列举方报告数据损坏。
      return makeError(StorageClientCode::kDataCorruption, "failed to deserialize kvcache meta");
    }
    // 从列举块头取版本，条件删除时用来识别对象是否已被覆盖。
    this->etag = chunkMeta.etag;
    // 用列举时观测到的块时间作为创建时间。
    this->createTime = chunkMeta.timestamp;
    // 取回访问时间，供跨目标逐分量比较。
    this->accessTimestamp = chunkMeta.accessTimestamp;
    // 访问次数直接沿用本条记录，不在这里累加。
    this->accessCount = chunkMeta.accessCount;
    // 返回解码成功，此路径没有点读响应需要保存。
    return Void{};
  }

  /// True iff this blob carries a per-blob EC group (storageType==EC AND ec_groups non-empty).
  /// Empty ec_groups under EC means the implicit (mapping-based) group. Single source of truth
  /// for the per-blob vs implicit discriminator used across read/check/write rollback paths.
  // 开启 per_blob_ec_rollback 时，正文读和快慢两条检查路径都把命中的显式 EC 对象当作未命中。
  bool isPerBlobEc() const { return storageType == StorageType::EC && !ec_groups.empty(); }

  /// Compute the length of each EC fragment for a given data-fragment count k.
  /// k comes from the EC group used to read (see KvCacheClient::ResolvedEcGroup);
  /// length is blob-level so the fragment length is ALIGN_UPPER(length, k) / k.
  // 以当前选中组的数据片数计算每片占用的字节数。
  uint32_t fragmentLength(uint8_t k) const {
    // 零数据片无法切分对象，调用方必须先取得有效编码参数。
    XLOGF_IF(FATAL, !k, "Invalid EC args");
    // 将原长度向上补齐到数据片数的倍数，再均分给各片。
    return ALIGN_UPPER(length, k) / k;
  }

  /// Factory method for CR storage type.
  // 为链式复制写入构造内联负载，块版本在提交时另设。
  static KvCacheBlobMeta createCR(uint64_t length,
                                  uint32_t checksum,
                                  const std::string &root,
                                  uint32_t depth,
                                  const std::string &parentKey,
                                  const TagsMap &userAttrs) {
    // 从默认对象开始，显式分组和预留字段保持空值。
    KvCacheBlobMeta meta;
    // 记录调用方提供的原始数据长度，允许零长度对象。
    meta.length = length;
    // 记录整份数据的校验值以便读回核验。
    meta.checksum = checksum;
    // 读方按此标志走 CR 数据块路径。
    meta.storageType = StorageType::CR;
    // 保留树根，使列举结果能重新构造逻辑键。
    meta.root = root;
    // 记录当前节点在树中的层次。
    meta.depth = depth;
    // 复制写入方提取的父键，未提供时为空串。
    meta.parentKey = parentKey;
    // 将用户属性随元数据写入，避免依赖原请求寿命。
    meta.userAttrs = userAttrs;
    // 返回待序列化的元数据，此时尚未写入存储。
    return meta;
  }

  /// Factory method for EC storage type.
  // 为纠删码写入构造基础元数据，显式组由写入路径在提交前追加。
  static KvCacheBlobMeta createEC(uint64_t length,
                                  uint32_t checksum,
                                  const EncodingArgs &args,
                                  const std::string &root,
                                  uint32_t depth,
                                  const std::string &parentKey,
                                  const TagsMap &userAttrs,
                                  uint8_t ecOffset = 0) {
    // 默认组向量为空，可直接描述依赖映射的隐式布局。
    KvCacheBlobMeta meta;
    // 记录编码前长度，重建后据此去除尾部补齐。
    meta.length = length;
    // 保存原对象校验值，用于核实读出或重建的数据。
    meta.checksum = checksum;
    // 标记数据分散在 EC 链上，避免后续按 CR 读取。
    meta.storageType = StorageType::EC;
    // 保存本次编码算法供隐式组读取使用。
    meta.implicitEncoding = args.encodingType;
    // 用实际编码时的数据片数恢复分片长度。
    meta.implicitDataFragments = args.dataFragments;
    // 保存组内轮转量，未指定时从首链开始排列。
    meta.implicitEcOffset = ecOffset;
    // 沿用逻辑根键，存储布局不改变树归属。
    meta.root = root;
    // 保留原树深度以支持后续按键定位。
    meta.depth = depth;
    // 记录父节点逻辑键，不从分片链推断父子关系。
    meta.parentKey = parentKey;
    // 复制本次写入携带的业务属性。
    meta.userAttrs = userAttrs;
    // 交回基础描述，调用方仍需提交元数据块才使新版本可见。
    return meta;
  }

  /// Return this blob's explicit EC groups tagged for recording in a GcChunk's removingGroups. Each
  /// group keeps its own etag; a group with no etag of its own falls back to the blob's meta.etag (an
  /// EC fragment is written with its MetaChunk's etag, so today they coincide). etag must be non-empty
  /// (populated from deserialization) when ec_groups is non-empty.
  // 把已提交的显式组转换成脱离原元数据也能条件删除的回收项。
  std::vector<KvCacheEcGroup> toGcEcGroups() const {
    // 显式组需要可靠的对象版本作为回退，缺失时触发内部致命检查。
    XLOGF_IF(FATAL, !ec_groups.empty() && etag.empty(), "Cannot create GcEcGroups with empty etag");
    // 在副本中补版本，不改动仍可能供读路径使用的原组。
    std::vector<KvCacheEcGroup> result = ec_groups;
    // 逐组检查分片是否已有独立版本。
    for (auto &g : result) {
      // 只补空标签，已有的组级版本比对象默认版本更具体。
      if (g.etag.empty()) g.etag = etag;
    }
    // 返回可直接并入待删列表的组，隐式布局在这里得到空向量。
    return result;
  }
};

// ============================================================================
// KvCacheGcInfo — GC tracking info (stored in KvGcChunk during EC transitions)
//
// SERDE compatibility: same rules as KvCacheBlobMeta — only append at end.
// ============================================================================

// 回收块同时记录可能仍在写的分片和待删旧组，写入与接管通过块版本协调。
struct KvCacheGcInfo {
  // --- Implicit group (mapping-based) fields. Named implicit* — they describe ONLY the
  //     implicit group's cleanup state; per-blob groups carry their own etag in
  //     pending/removingGroups. ---
  // implicitEtag is the etag of implicit fragments to track. Non-empty → implicit group exists;
  // empty → no implicit group (blob uses per-blob ec_groups only).
  // 空标签只表示本记录未跟踪隐式组，不能据此断言映射链上没有分片。
  SERDE_STRUCT_FIELD(implicitEtag, ETag());
  // implicitStarted=false: writer may still be active (implicit fragments being written, NOT safe to clean).
  // implicitStarted=true: no active writer for the implicit group — fragments are safe to delete / takeover.
  // 隐式槽非空时，假表示可能还在写，真表示该槽可清理，整条记录还要检查 pendingGroups。
  SERDE_STRUCT_FIELD(implicitStarted, false);
  // processGcChunk 用当前 UTC 时间减去记录时间，按微秒与 gc_mark_started_after 比较。
  SERDE_STRUCT_FIELD(timestamp, UtcTime{});
  // --- Explicit-group fields (appended for per-blob EC group support) ---
  // 显式在写组携带目标链布局和版本，接管前不能直接清理。
  SERDE_STRUCT_FIELD(pendingGroups, std::vector<KvCacheEcGroup>{});   // explicit groups being written (writer active)
  // 待删显式组各自携带删除版本，可与另一组正在写的分片并存。
  SERDE_STRUCT_FIELD(removingGroups, std::vector<KvCacheEcGroup>{});  // explicit groups pending deletion

 public:
  // Non-serialized fields
  // 回收块自身的版本用于条件替换和删除，区别于各组的分片版本。
  ETag gcEtag;
  // 点读时保留原始响应，扫描解码无需填充此字段。
  std::optional<IOResult> ioresult;

  // Whether the blob has an implicit (mapping-based) group. Encoded in implicitEtag non-emptiness:
  // writeEC Step1 sets implicitEtag=newEtag (non-empty); remove/GC sets implicitEtag=oldEtag (non-empty).
  // createForRemovingGroups (explicit-group-only) sets implicitEtag="".
  // 仅凭隐式标签是否为空判断有无分片记录，清理标志不能代替存在性。
  bool implicitExists() const { return !implicitEtag.empty(); }
  // Implicit group exists and has no active writer — fragments are safe to delete.
  // 仅判断隐式槽，若还有显式在写组，cleanupGcChunk 会拒绝清理整条记录。
  bool implicitCleanable() const { return !implicitEtag.empty() && implicitStarted; }
  // Implicit group exists and its writer may still be active (fragments NOT safe to clean / take over).
  // 有隐式标签但还未转为可清理状态时，需要保护潜在写者。
  bool implicitWriteInProgress() const { return implicitExists() && !implicitStarted; }

  /// True if a writer may still be active (implicit group not yet started, or explicit
  /// groups still being written). Such GcChunks are protected by the grace period.
  // 任一布局仍有在写记录就要检查保护期，待删列表本身不代表写者活跃。
  bool hasActiveWriterSuspect() const { return implicitWriteInProgress() || !pendingGroups.empty(); }

  /// True if an in-progress write owned by `writerEtag` created/owns this GcChunk:
  /// either an implicit write still in progress (implicitEtag==writerEtag, not yet started/taken over),
  /// or a per-blob write whose group is recorded in pendingGroups under writerEtag.
  /// Used to recognize our own previous attempt (resume) vs another writer's in-progress write.
  ///
  /// `expectUsePerBlob`/`expectedGroup` let a caller that KNOWS the exact shape of its own in-progress
  /// write assert it (so resume never runs on a foreign / garbled GcChunk):
  ///   - nullopt (default): lenient — match the etag in EITHER slot (the write path's takeover gates
  ///     only need the boolean).
  ///   - true:  expect a per-blob write — must match a pendingGroup (and, if `expectedGroup` is given,
  ///            the same chain batch).
  ///   - false: expect an implicit write — must match the implicit slot.
  /// etags are globally unique, so a match in the WRONG slot / group is an impossible state / logic bug:
  /// it is DFATAL'd AND reported as "not ours" (returns false) so the caller skips rather than resuming.
  // 同一次写入或迁移的事务重试沿用 writerEtag，重新发起调用会生成新标签。
  bool writeInProgressBy(const ETag &writerEtag,
                         std::optional<bool> expectUsePerBlob = std::nullopt,
                         const KvCacheEcGroup *expectedGroup = nullptr) const {
    // 空标签不能证明归属，也不能用来匹配空的隐式槽。
    if (writerEtag.empty()) return false;
    // 隐式版本须相同且尚未转入清理，才能作为恢复依据。
    bool implicitMatch = (implicitEtag == writerEtag && !implicitStarted);
    // 暂借命中的显式组，检查期间不修改向量。
    const KvCacheEcGroup *pendingMatch = nullptr;
    // 只搜索在写组，已经转为待删的组不能恢复提交。
    for (const auto &g : pendingGroups) {
      // 以版本识别本次请求，仅链位置相同不足以证明归属。
      if (g.etag == writerEtag) {
        // 保存同版本组供严格模式核对实际布局。
        pendingMatch = &g;
        // 标签应全局唯一，首次匹配即可结束查找。
        break;
      }
    }
    // 两种在写位置都没有该版本时，不能复用原写入状态。
    if (!implicitMatch && !pendingMatch) return false;
    // writeImpl 先按标签区分自己和其他写者，writeEC 跳过准备批之前还要核对布局和组。
    if (!expectUsePerBlob.has_value()) return true;  // lenient: etag matched in some slot
    // 明确选择显式布局的请求必须在显式在写列表中命中。
    if (*expectUsePerBlob) {
      // 若调用者还提供了目标组，则核对链表、版本、组宽参数和组号。
      if (!pendingMatch || (expectedGroup && !pendingMatch->sameEcGroup(*expectedGroup))) {
        // 同一标签对应了意外布局，记录重试状态不一致的调试诊断。
        XLOGF(DFATAL,
              "writeInProgressBy: expected per-blob in-progress write tagged {} not tracked as such",
              writerEtag);
        // 若诊断后继续执行，迁移会跳过该键，普通写入则不能按续写路径跳过准备批。
        return false;
      }
      // 显式版本命中，且满足调用方给出的目标组约束。
      return true;
    }
    // 明确选择隐式布局时，仅显式组命中仍属异常。
    if (!implicitMatch) {
      XLOGF(DFATAL, "writeInProgressBy: expected implicit in-progress write tagged {} not tracked as such", writerEtag);
      // 拒绝把其他布局的记录当成自己的隐式写入。
      return false;
    }
    // 隐式槽仍归本次写者，可复用原回收块继续写。
    return true;
  }

  /// True if the write identified by `writerEtag` (our own) has been preempted — taken over into a
  /// cleanable form by a concurrent delete/GC: implicit write promoted (implicitEtag==writerEtag &&
  /// implicitStarted), or a per-blob pendingGroup moved into removingGroups under writerEtag. etags are
  /// globally unique, so a removingGroup tagged writerEtag can only be our own promoted pending group.
  /// NOTE: writerEtag is the victim (our write), not the preemptor.
  // 判断本次写入是否已被删除、回收或竞争写入转入清理阶段。
  bool writePreempted(const ETag &writerEtag) const {
    // 缺少写者标签时无法指认哪一笔写入被接管。
    if (writerEtag.empty()) return false;
    // 本次隐式版本已允许回收，原写者不能再继续提交。
    if (implicitEtag == writerEtag && implicitStarted) return true;
    // 显式写入被接管时，其标签会跟随组进入待删列表。
    for (const auto &g : removingGroups) {
      // 命中后写路径会按永久事务错误退出，避免反过来抢占新写者。
      if (g.etag == writerEtag) return true;
    }
    // 未看到已接管的证据，恢复前仍要检查在写记录归属。
    return false;
  }

  /// Best-effort diagnostic, NOT an invariant: returns a human-readable reason if
  /// this GcChunk provably shares physical chains with the live Meta(EC) @p meta — i.e. an in-progress
  /// write or a pending-delete sitting on the live committed version's fragments (in-place clobber /
  /// wrong delete) — else an empty view. Only flags collisions cheaply provable via sameEcGroup; misses
  /// (different chain table/ver resolving to the same chains) are acceptable. The real safety net is
  /// the fragment-delete Meta-reference check; callers must NOT treat a hit as fatal — disjoint-
  /// chain out-of-place transitions (migration) are legitimate and live data stays readable.
  // 为读路径诊断回收记录是否与可见 EC 版本复用链，空结果不能证明链互斥。
  std::string_view liveMetaChainCollision(const KvCacheBlobMeta &meta) const {
    // 隐式可见版本与隐式在写版本使用同一套映射。
    if (meta.ec_groups.empty() && implicitWriteInProgress()) {
      // 返回潜在覆盖的原因，不在诊断函数中改变分片状态。
      return "implicit live version + implicit write in progress (same mapping chains)";
    }
    // 检查可能仍在写入的显式组。
    for (const auto &pg : pendingGroups) {
      // 与当前元数据中的每个可见组比较。
      for (const auto &mg : meta.ec_groups) {
        // 命中相同链批次时报告在写组可能覆盖可见分片。
        if (pg.sameEcGroup(mg)) return "pending group reuses a live meta group's chains";
      }
    }
    // 已转入清理的显式组也可能与可见版本重叠。
    for (const auto &rg : removingGroups) {
      // 对照全部可见组，不能只检查此次读选中的一个。
      for (const auto &mg : meta.ec_groups) {
        // 报告可确定的复用，实际删除仍要核对版本。
        if (rg.sameEcGroup(mg)) return "removing group reuses a live meta group's chains";
      }
    }
    // 没有直接命中，跨链表解析出的物理链仍可能重叠。
    return {};
  }

  /// True when there is nothing left to clean: no implicit group, no pending and no removing groups.
  // 三处跟踪项都为空时，提交方可以条件删除回收块。
  bool isFullyCleaned() const { return !implicitExists() && pendingGroups.empty() && removingGroups.empty(); }

  /// Return a copy promoted to a cleanable form (no active-writer suspect):
  /// implicitStarted: false→true, pendingGroups moved into removingGroups, fresh timestamp + gcEtag.
  /// Used when a writer has timed out and GC/remove takes over.
  // 这里只生成接管候选，扫描方用旧 gcEtag 条件写回，版本冲突时返回 false 并跳过清理。
  KvCacheGcInfo promotedForCleanup() const {
    // 原记录留给调用者做条件比较，副本继承已有的待删工作。
    KvCacheGcInfo p = *this;
    // 接管后允许清理隐式写者已经写出的分片。
    p.implicitStarted = true;
    // 在原待删列表后追加全部显式在写组，保留其分片标签。
    p.removingGroups.insert(p.removingGroups.end(),
                            // 从副本中移动组对象，不动调用者的原始记录。
                            std::make_move_iterator(p.pendingGroups.begin()),
                            std::make_move_iterator(p.pendingGroups.end()));
    // 清除移走后的元素，避免仍被判为有活跃写者。
    p.pendingGroups.clear();
    // 把时间更新为本次接管时刻。
    p.timestamp = UtcClock::now();
    // 生成新回收块版本，接管落地后旧写者的条件提交会失配。
    p.gcEtag = Uuid::random().asString();
    // 交回候选状态，比较写入失败时不能据此清理。
    return p;
  }

  /// Deserialize from IOResult (after reading KvGcChunk).
  /// NOTE: checksum verification is NOT done here — the storage client already verifies
  /// via ReadIO::verifyChecksum() when enableChecksum(true) is set.
  // 从回收块点读结果恢复分片清单和所有权版本。
  Result<Void> deserialize(flat::ChainId chainId, const ChunkId &blobId, IOResult ioresult) {
    // 解码响应中的负载，块校验由启用校验的存储读操作承担。
    auto result = serde::deserialize(*this, ioresult.allocatedBuf);
    // 不能依据部分解码出的清单删除分片。
    if (!result) {
      // 记录对象、链和校验信息以定位损坏的回收块。
      XLOGF(CRITICAL, "Failed to deserialize KvCacheGcInfo {}@{}, checksum {}", blobId, chainId, ioresult.checksum);
      // 按数据损坏返回，避免被误作没有待清理记录。
      return makeError(StorageClientCode::kDataCorruption, "failed to deserialize kvcache gc info");
    }
    // 从块头恢复后续条件更新所需的回收块版本。
    this->gcEtag = ioresult.etag;
    // 提取版本后再接管完整点读响应。
    this->ioresult = std::move(ioresult);
    // 返回可供写入重试或回收检查的状态。
    return Void{};
  }

  /// Deserialize from ChunkMeta (inline data from listChunks / scanAndGC).
  /// NOTE: checksum IS verified here because the storage client does NOT verify
  /// checksums in the listChunks path — this is the only verification point.
  // 扫描回收块时先校验内联字节，再恢复清理任务及回收块版本。
  Result<Void> deserializeFromChunkMeta(flat::ChainId chainId, const storage::ChunkMeta &chunkMeta) {
    // 采用块头指定的算法，按实际字节长度重算校验值。
    auto checksum = ChecksumInfo::create(chunkMeta.checksum.type,
                                         (const uint8_t *)chunkMeta.inlineData.data(),
                                         chunkMeta.inlineData.size());
    // 校验不符时拒绝使用其中的删除目标。
    if (chunkMeta.checksum != checksum) {
      // 输出具体块和链，调试构建下可能在这里终止。
      XLOGF(DFATAL, "KvCacheGcInfo listChunks {}@{}, checksum mismatch", chunkMeta.chunkId, chainId);
      // 将内联校验错误报告给扫描方。
      return makeError(StorageClientCode::kDataCorruption, "kvcache gc info checksum mismatch");
    }
    // 按完整长度构造解码输入，保留内嵌零字节。
    storage::UInt8Vector buf((uint8_t *)chunkMeta.inlineData.data(), chunkMeta.inlineData.size());
    // 恢复隐式槽、记录时间以及两类显式组。
    auto result = serde::deserialize(*this, buf);
    // 完整性校验通过后仍可能遇到无法解析的字段布局。
    if (!result) {
      XLOGF(CRITICAL, "Failed to deserialize KvCacheGcInfo from listChunks {}@{}", chunkMeta.chunkId, chainId);
      // 格式错误同样视作损坏，不交付部分清理状态。
      return makeError(StorageClientCode::kDataCorruption, "failed to deserialize kvcache gc info");
    }
    // 从扫描结果的块头取得用于检测并发改写的版本。
    this->gcEtag = chunkMeta.etag;
    // 结构解码完成，未知表扫描还要检查版本和组参数。
    return Void{};
  }

  // 默认对象未登记分片，供解码和各类工厂填充。
  KvCacheGcInfo() = default;

  /// Factory for an implicit (mapping-based) group GcChunk. `implicitStarted` keeps the original
  /// bool semantics: false=writer active, true=safe to delete.
  // 为隐式分片创建记录，由调用方注明是否已允许回收。
  static KvCacheGcInfo create(const ETag &implicitEtag, bool implicitStarted) {
    // 从没有显式组的状态开始。
    KvCacheGcInfo info;
    // 按给定版本识别映射链上的分片。
    info.implicitEtag = implicitEtag;
    // 新写入传入 false，清理已失效的旧版本传入 true。
    info.implicitStarted = implicitStarted;
    // 当前时间也是在写记录保护期的计算起点。
    info.timestamp = UtcClock::now();
    // 给回收块生成独立版本，不能与分片标签混用。
    info.gcEtag = Uuid::random().asString();
    // 返回尚待持久化的隐式跟踪记录。
    return info;
  }

  /// Factory for a GcChunk that only tracks explicit groups pending deletion
  /// (no implicit group). implicitEtag is empty → implicitExists() returns false.
  // 为仅含显式待删组的任务创建回收记录。
  static KvCacheGcInfo createForRemovingGroups(std::vector<KvCacheEcGroup> removing) {
    // 隐式标签和显式在写列表都保持为空。
    KvCacheGcInfo info;
    // 标记允许清理，空隐式槽不会触发映射链删除。
    info.implicitStarted = true;  // irrelevant since implicitEtag empty, but consistent with "safe to clean"
    // 记录建立待删清单的时间。
    info.timestamp = UtcClock::now();
    // 接管整个列表，保留各组原有的条件删除标签。
    info.removingGroups = std::move(removing);
    // 分配这次回收块更新使用的新版本。
    info.gcEtag = Uuid::random().asString();
    // 返回没有潜在写者的清理状态。
    return info;
  }

  /// Build a cleanable GcChunk (hasActiveWriterSuspect == false) for an existing blob.
  ///
  /// Core: implicit blob → implicit slot (implicitEtag=meta.etag); per-blob blob → removingGroups from
  /// meta.ec_groups. When @p existingGc is set — takeover of a coexisting GcChunk residual (prior
  /// overwrite, incomplete delete, migration crash) — its removingGroups and pendingGroups are appended
  /// (pending promoted to removing, so no active writer remains), and its implicit slot is adopted with
  /// implicitStarted=true if we don't already carry one. The forced promotion is symmetric with
  /// promotedForCleanup and prevents a not-started implicit slot from being carried forward verbatim,
  /// which would make the merged GcChunk active-writer-suspect and cause cleanupGcChunk to skip the
  /// implicit fragments then delete the GcChunk — permanently leaking them.
  ///
  /// Always satisfies cleanupGcChunk's precondition.
  // 调用方须先确认旧布局为 EC，这里仅凭组表是否为空决定要不要登记隐式分片。
  static KvCacheGcInfo forCleanup(const KvCacheBlobMeta &meta, const std::optional<KvCacheGcInfo> &existingGc) {
    // 隐式对象登记其元数据版本，显式对象则为各组补齐分片版本。
    auto gcInfo = meta.ec_groups.empty() ? create(meta.etag, true) : createForRemovingGroups(meta.toGcEcGroups());
    // 已有回收记录时，新清单还要继承未完成的工作。
    if (existingGc) {
      // 先保留此前已允许删除的显式组。
      gcInfo.removingGroups.insert(gcInfo.removingGroups.end(),
                                   existingGc->removingGroups.begin(),
                                   existingGc->removingGroups.end());
      // 再把接管的在写组转为待删，避免中断写入留下孤立分片。
      gcInfo.removingGroups.insert(gcInfo.removingGroups.end(),
                                   existingGc->pendingGroups.begin(),
                                   existingGc->pendingGroups.end());
      // 仅当本次元数据未占用隐式槽时，才接收旧记录中的隐式版本。
      if (existingGc->implicitExists() && !gcInfo.implicitExists()) {
        // 保留原映射链上的分片标签，供条件删除使用。
        gcInfo.implicitEtag = existingGc->implicitEtag;
        // 强制允许清理，不能沿用被接管写者的在写标志。
        gcInfo.implicitStarted = true;
      }
    }
    // 替换已有回收块时须匹配旧 gcEtag，新建时则要防止覆盖并发写者的记录。
    return gcInfo;
  }

  /// Build the in-progress GcChunk for a MIGRATION (converging to the target layout). Unlike writeEC,
  /// migration does NOT delete the live MetaChunk — the blob stays readable on its old group (E_old)
  /// throughout. So the old fragments are STILL LIVE and must NOT be recorded for cleanup here (doing so
  /// would let GC reclaim the live blob). Track ONLY the new (target) group under `newEtag` for
  /// crash recovery / writer identity; the old group's residual is added only at commit, once MetaChunk
  /// flips to E_new and E_old becomes stale (migrateImpl Step 3 CASes this into forCleanup(meta)).
  /// The shape of the in-progress tracking mirrors writeEC's new-write tracking for the SAME target:
  ///   - targetUsePerBlob: new group → pendingGroups (per-blob writer identity); implicit slot empty.
  ///   - !targetUsePerBlob (implicit target): new implicit fragments → implicitEtag=newEtag,
  ///     implicitStarted=false (active writer on the mapping chains); pendingGroups empty.
  /// hasActiveWriterSuspect()/writeInProgressBy(newEtag) are both true either way.
  // 迁移准备时只保护新目标，旧元数据仍可读，旧组要等切换提交才登记清理。
  static KvCacheGcInfo forMigrationInProgress(const ETag &newEtag,
                                              const KvCacheEcGroup &newGroup,
                                              bool targetUsePerBlob) {
    // 从空记录开始，避免把仍可见的源组列入待删清单。
    KvCacheGcInfo info;
    // 迁移中断后扫描方按此时间判断能否接管。
    info.timestamp = UtcClock::now();
    // 生成迁移提交时必须匹配的回收块版本。
    info.gcEtag = Uuid::random().asString();
    // 根据目标布局决定新写者标签应存放的位置。
    if (targetUsePerBlob) {
      // 显式目标登记具体组和新标签，重试时可核对链批次。
      info.pendingGroups.push_back(newGroup.withEtag(newEtag));
    // 迁入隐式布局时由映射还原目标链。
    } else {
      // 隐式槽登记新分片版本，旧版本仍由可见元数据保护。
      info.implicitEtag = newEtag;
      // 迁移仍在写入，不能直接回收目标分片。
      info.implicitStarted = false;
    }
    // 返回在写记录，迁移提交会以旧元数据另建清理清单。
    return info;
  }

  /// Build the GcChunk for an EC write that is IN PROGRESS — the one written atomically when writeEC
  /// makes the blob invisible (MetaChunk deleted/absent), before any fragment is written. It records
  /// (a) the in-progress new write of `newGroup` under `newEtag`, for crash recovery / writer
  /// identity, and (b) every OLD fragment set still to clean. `existingMeta`/`existingGc` are the
  /// state readCR observed. NOTE: this is a "writer active" GcChunk — `hasActiveWriterSuspect()` is
  /// true for its output (implicit `implicitStarted=false`, or a non-empty `pendingGroups`); it must NOT
  /// be confused with the `implicitStarted`/`implicitCleanable()` "safe to clean" notion.
  ///   - per-blob new write: new group → pendingGroups; the overwritten implicit group (if any) →
  ///     implicitEtag=E_old, implicitStarted=true (recorded for separate cleanup). Whether E_old's
  ///     mapping chains overlap the new group's chains is a per-chain question (a per-blob group CAN
  ///     resolve onto the mapping chains, e.g. expansion remap) — do NOT assume disjoint. Any overlap is
  ///     harmless: cleanup of E_old is gated by the GC Meta-reference check, which refuses to delete a
  ///     fragment whose etag equals the live MetaChunk etag (our just-committed new data).
  ///   - implicit new write: implicitEtag=newEtag, implicitStarted=false; the old implicit fragments share the
  ///     mapping chains and are CAS-overwritten in place while writing fragments, needing no tracking.
  ///   - old explicit ec_groups → removingGroups; a coexisting GcChunk's residual is merged.
  ///   - a DIFFERENT writer's in-progress pendingGroups (existingGc->pendingGroups whose etag !=
  ///     newEtag) → removingGroups: taking over a timed-out per-blob writer, its fragments live on
  ///     their own chains and must be cleaned, or they leak (GC scans GcChunks, so a dropped pending
  ///     group is never reclaimed). Our own resume (etag == newEtag) is re-added to pendingGroups
  ///     above, NOT promoted to removing.
  /// When per-blob, any old removing/explicit/pending group sharing newGroup's physical location is
  /// dropped (it is overwritten in place, not separately cleaned) — guards the random-ecGroupId
  /// collision. Pairs with toEcWriteResidual(), which transforms this into the post-commit form.
  // 普通 EC 写入隐藏旧元数据时，同时登记新写者和仍待回收的旧分片。
  static KvCacheGcInfo forEcWriteInProgress(const ETag &newEtag,
                                            const KvCacheEcGroup &newGroup,
                                            bool usePerBlob,
                                            const std::optional<KvCacheBlobMeta> &existingMeta,
                                            const std::optional<KvCacheGcInfo> &existingGc) {
    // 暂存可能需要另行回收的旧隐式标签，默认没有。
    ETag implicitEtag;
    // 已有回收记录占用隐式槽时优先使用其中的版本。
    if (existingGc && existingGc->implicitExists()) {
      // 继承之前未完成的映射链清理工作。
      implicitEtag = existingGc->implicitEtag;  // carry forward a residual implicit group to clean
    // 否则只从旧隐式 EC 对象提取标签，CR 对象即使组表为空也要排除。
    } else if (existingMeta && existingMeta->storageType == StorageType::EC && existingMeta->ec_groups.empty()) {
      // 旧隐式分片与其元数据共用对象版本。
      implicitEtag = existingMeta->etag;  // overwriting an implicit EC blob
    }

    // 新建在写记录，旧记录留给调用方作为条件更新依据。
    KvCacheGcInfo info;
    // 显式新组不占隐式槽，可以同时登记旧隐式分片。
    if (usePerBlob) {
      // 隐式槽只接收旧标签，新的写者由显式组标识。
      info.implicitEtag = implicitEtag;              // E_old or empty — a real implicit etag, never newEtag
      // 旧隐式版本存在时即允许清理，不把它误判成新写者。
      info.implicitStarted = !implicitEtag.empty();  // old implicit is committed-stale → safe to clean
      // 按本次写入时间重新计算保护期。
      info.timestamp = UtcClock::now();
      // 分配提交时用于检查是否已被接管的回收块版本。
      info.gcEtag = Uuid::random().asString();
      // 记录目标组和稳定的新分片版本，以便重试认领。
      info.pendingGroups.push_back(newGroup.withEtag(newEtag));
    // 隐式写入将原地覆盖同一批映射链上的旧隐式分片。
    } else {
      // 新标签占用隐式槽并保持在写状态。
      info = create(newEtag, false);  // implicit write in progress
    }

    // Best-effort: skip recording an old group that obviously reuses the new group's chain batch
    // (overwritten in place, not separately cleaned). This is an optimization, not a correctness
    // guard — overlap missed here (e.g. different chain table) is caught by the GC Meta-reference
    // check (see sameEcGroup).
    // 旧对象有显式组时，逐一判断哪些分片仍需另行清理。
    if (existingMeta && !existingMeta->ec_groups.empty()) {
      // 先为缺少独立版本的旧组补上元数据版本。
      for (auto &g : existingMeta->toGcEcGroups()) {
        // 显式新组会原地覆盖相同链批次，跳过重复清理。
        if (usePerBlob && g.sameEcGroup(newGroup)) continue;
        // 其余旧组连同版本移入待删列表。
        info.removingGroups.push_back(std::move(g));
      }
    }
    // 合并此前回收块里尚未收尾的显式任务。
    if (existingGc) {
      // 检查每个旧待删组是否会被这次写入覆盖。
      for (const auto &g : existingGc->removingGroups) {
        // 与显式新组身份相同的链批次无需重复登记。
        if (usePerBlob && g.sameEcGroup(newGroup)) continue;
        // 尚未确认覆盖的旧清理任务继续保留。
        info.removingGroups.push_back(g);
      }
      // Take over a different writer's timed-out in-progress per-blob write: promote its pending
      // group to removing so its fragments get cleaned. Our own resume (etag == newEtag) is already
      // re-added to pendingGroups above and must NOT be promoted to removing.
      // 接管其他写者时还要处理它们可能已写出部分分片的组。
      for (const auto &g : existingGc->pendingGroups) {
        // 同一版本属于本次重试，不能把自己的新分片列为待删。
        if (g.etag == newEtag) continue;
        // 其他写者的目标若会被本次原地覆盖，也无需另删。
        if (usePerBlob && g.sameEcGroup(newGroup)) continue;
        // 将剩余的被接管组转成待删项，供中断恢复时追踪。
        info.removingGroups.push_back(g);
      }
    }
    // 写路径还会按解析出的实际链裁剪完全被覆盖的组，再提交准备状态。
    return info;
  }

  /// Transform an in-progress-write GcChunk (built by forEcWriteInProgress) into the residual GcChunk
  /// written after writeEC commits. The new group is now live (committed into meta.ec_groups), so its
  /// tracking is dropped; what REMAINS is only the OLD fragments still to clean. The result has no
  /// active writer, so it may coexist with the committed Meta(EC) (relaxed invariant); if it
  /// isFullyCleaned() the caller deletes the GcChunk instead of writing this residual.
  ///   - per-blob: keep implicitEtag=E_old (+implicitStarted) and removingGroups; drop pendingGroups (the new group).
  ///   - implicit: implicitEtag was newEtag = just-committed live data → drop it; keep only removingGroups.
  /// A fresh gcEtag is assigned (the residual is a distinct GcChunk version). Pairs with
  /// forEcWriteInProgress().
  // writeEC 在提交前构造残留记录，发布元数据与按原 gcEtag 删除或替换回收块在同一原子批完成。
  KvCacheGcInfo toEcWriteResidual(bool usePerBlob) const {
    // 输入应为在写状态，重复转换已清理的记录会触发调试诊断。
    XLOGF_IF(DFATAL, !hasActiveWriterSuspect(), "toEcWriteResidual: source GcChunk is not an in-progress write");
    // 单独构造结果，原回收块版本仍用于约束提交。
    KvCacheGcInfo residual;
    // 显式写入提交后，新组由可见元数据接管。
    if (usePerBlob) {
      // 检查显式在写组存在且隐式槽没有并行在写的版本。
      XLOGF_IF(DFATAL,
               pendingGroups.empty() || implicitWriteInProgress(),
               "toEcWriteResidual(per-blob): expected non-empty pendingGroups and a non-in-progress implicit slot");
      // 保留旧隐式槽、待删组和原时间，继承尚未完成的清理任务。
      residual = *this;
      // 移除即将成为可见数据的在写组，避免被回收扫描接管。
      residual.pendingGroups.clear();
    // 隐式提交后，隐式槽原先指向的分片已成为可见数据。
    } else {
      // 检查只有隐式写者，防止遗漏仍在写的显式组。
      XLOGF_IF(DFATAL,
               !pendingGroups.empty() || !implicitWriteInProgress(),
               "toEcWriteResidual(implicit): expected empty pendingGroups and an in-progress implicit slot");
      // 仅从待删显式组重建记录，丢弃新隐式标签并刷新时间。
      residual = createForRemovingGroups(removingGroups);
    }
    // 给残留状态分配新版本，提交成功后旧在写状态的条件操作会失配。
    residual.gcEtag = Uuid::random().asString();
    // Post-commit residual is by definition cleanable: the new group is now live, so nothing here may
    // still have an active writer (no pendingGroups; any implicit slot must be the started E_old).
    // 若仍有潜在写者，生成的记录就不符合直接清理的前提。
    XLOGF_IF(DFATAL,
             residual.hasActiveWriterSuspect(),
             "toEcWriteResidual produced an active-writer-suspect GcChunk (usePerBlob={})",
             usePerBlob);
    // 若提交后仍有残留，写路径会等待一次清理，清理报错不改变已提交的写入结果。
    return residual;
  }
};

}  // namespace hf3fs::kvcache
