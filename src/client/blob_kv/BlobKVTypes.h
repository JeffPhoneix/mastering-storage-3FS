#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <cstdint>
#include <cstring>
#include <folly/container/F14Set.h>
#include <folly/logging/xlog.h>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "client/blob_kv/ChunkStoreTypes.h"
#include "client/storage/blob/Blob.h"
#include "common/serde/Serde.h"
#include "common/serde/SerdeHelper.h"
#include "common/utils/Crc32c.h"
#include "common/utils/Uuid.h"
#include "common/utils/Varint32.h"
#include "common/utils/Varint64.h"
#include "common/utils/coding.h"
#include "fbs/storage/ChunkIdPrefix.h"
#include "fbs/storage/Common.h"

namespace hf3fs::blob_kv {

// 沿用存储层的校验信息格式，避免在键值层另定义校验描述。
using hf3fs::storage::ChecksumInfo;
// 引入存储协议中的校验算法枚举。
using hf3fs::storage::ChecksumType;
// 索引、维护任务与数据块共用存储层的二进制标识类型。
using hf3fs::storage::ChunkId;

// ============================================================================
// Key / table prefix limits
//
// Keys are typically ~32B (hashes/UUIDs); the empty key is also allowed
// (length is encoded explicitly everywhere, so "" is a valid distinct key).
// Table identities are 16-byte UUIDs, independent of catalog names.
// Tight caps keep every derived structure small by construction:
//   - MetaChunkId (0x20 + UUID16 + LE16 + key) stays short
//   - KeyRecord and PendingRecord values stay within key_max_meta_chunk_size
//   - footer entries stay small (entryWireSize)
// ============================================================================

/// Server-side inline chunk threshold (chunk_engine CHUNK_SIZE_INLINE, constants.rs).
/// KeyStore writes values up to this size inline and larger values as regular chunks;
/// overwrites may cross it in either direction. A storage cost boundary, not a size limit.
// KeyStore 对不超过 4096 字节的整条记录设置 InlineChunk，值能否随索引存放则由表的内联预算决定。
inline constexpr uint32_t kInlineValueMaxSize = 4096;

/// Default max user key length in bytes.
// 表未扩展键长时按 128 字节限制用户键，长度不含表前缀。
inline constexpr uint32_t kMaxKeyLen = 128;

/// Maximum configurable per-table user key length in bytes (well below kInlineValueMaxSize).
// 扫描持久化记录时按所有表都不能突破的字节上限检查。
inline constexpr uint32_t kMaxConfigurableKeyLen = 1024;

/// Validate a user key: 0..maxKeyLen bytes (empty key is allowed).
// 按调用方传入的表级或全局上限校验二进制键。
inline Result<Void> validateKey(std::string_view key, uint32_t maxKeyLen) {
  // 只拒绝超长键，空键和恰好达到上限的键均合法。
  if (key.size() > maxKeyLen) {
    // 将实际字节数与限制交给上层，批处理可只拒绝这一项。
    return makeError(StatusCode::kInvalidArg, fmt::format("key length {} exceeds max {}", key.size(), maxKeyLen));
  }
  // 长度符合要求即可继续构造索引或规划打包。
  return Void{};
}

/// Decode a table identity at a byte-oriented API or persisted-key boundary.
// 将原始字节还原为独立的表标识，不解析带连字符的文本形式。
inline Result<Uuid> decodeTableId(std::string_view bytes) {
  // 复制前要求输入恰好容纳一个完整的表标识。
  if (bytes.size() != kTableIdSize) {
    // 拒绝截断或带额外字节的输入，避免混淆不同表。
    return makeError(StatusCode::kInvalidArg, "Table identity must contain exactly 16 bytes");
  }
  Uuid table;
  // 按原字节序复制，保留标识中可能出现的零字节。
  std::memcpy(table.data, bytes.data(), sizeof(table.data));
  // 即使长度正确也要拒绝全零表标识。
  RETURN_ON_ERROR(validateTableId(table));
  // 返回值拥有自己的字节，后续无需保留输入视图。
  return table;
}

// ============================================================================
// ChunkType — Chunk type prefix bytes for Blob KV (0x20~0x2F range).
//
// Two storage tiers:
//
// ── ChunkStore → StorageClientBlobImpl ──
//
//  Blob KV reuses StorageClientBlobImpl's blob semantics for EC/GC management.
//  A blobId is constructed as:
//    blob::DataChunk + kHddBlobSubtype + table UUID + chunk UUID.
//    - byte[0] = blob::DataChunk (0x00): identifies this as a blob for EC lifecycle.
//    - byte[1] = kHddBlobSubtype (0x02): distinguishes from filesystem blobs (0x00+0x00+...).
//    - StorageClientBlobImpl derives EC variants by replacing byte[0]:
//        0x00 DataChunk, 0x01 MetaChunk(EC), 0x02 GcChunk, 0x03 ECFragment.
//      The table prefix and UUID bytes remain unchanged across derivation.
//      These are managed automatically; blob_kv only deals with the blobId.
//
// ── KeyStore → StorageClientTxn ──
//
//  KeyStoreChunkType::MetaChunk (0x20): per-key metadata index (KeyRecord).
//    ChunkId = 0x20 + table UUID + LE16(key.len) + key.
//    Same-table keys remain contiguous, enabling per-table range scans.
//
//  KeyStoreChunkType::PendingChunk (0x21): immutable one-pass inspection request.
//    ChunkId = 0x21 + table UUID + task UUID.
//    Same fixed-length-prefix scheme as MetaChunk: same-table pending records
//    are lexicographically contiguous, enabling per-table maintenance scans.
//
// Prefix bytes are registered in the central chunk id prefix registry
// (fbs/storage/ChunkIdPrefix.h), which guards against conflicts with other
// namespaces (blob 0x00~0x03, KvCache 0x10~0x13, filesystem blobs 0x00+0x00+...).
// ============================================================================

/// SSD-side ChunkId prefix bytes used by KeyStore (StorageClientTxn path).
// KeyStore 用首字节隔离两类记录，按表扫描时只访问目标类别。
enum KeyStoreChunkType : uint8_t {
  // 用户键对应的当前索引和删除墓碑共享该前缀。
  MetaChunk = 0x20,     // per-key metadata index (KeyRecord)
  // 维护请求按任务标识寻址，同表可以同时存在多条。
  PendingChunk = 0x21,  // one-pass inspection request
};

// Bound to the central chunk id prefix registry (fbs/storage/ChunkIdPrefix.h).
// 编译时核对索引前缀，避免与存储层注册值偏离。
static_assert(MetaChunk == static_cast<uint8_t>(storage::ChunkIdPrefix::BlobKvMeta));
// 同步核对维护前缀，确保写入和按类别识别使用同一字节。
static_assert(PendingChunk == static_cast<uint8_t>(storage::ChunkIdPrefix::BlobKvPending));

// ============================================================================
// Chunk ID helpers
// ============================================================================

// ── Range helpers (following kvcache pattern) ──

/// Returns [begin, end) range for MetaChunk IDs (0x20 prefix).
// 给出覆盖所有表索引的左闭右开区间。
inline std::pair<ChunkId, ChunkId> metaChunkRange() {
  // 从单字节索引前缀开始，排除下一个类别及其所有后缀。
  return {ChunkId(std::string(1, KeyStoreChunkType::MetaChunk)),
          ChunkId(std::string(1, KeyStoreChunkType::MetaChunk + 1))};
}

// ── HDD BlobId (ChunkStore → StorageClientBlobImpl) ──
//
// Within the shared HDD chain table, byte[0] of a blobId must be blob::DataChunk (0x00)
// to reuse StorageClientBlobImpl's EC/GC lifecycle.  byte[1] acts as a sub-namespace
// identifier to distinguish ownership:
//
//   byte[1] = 0x00  →  filesystem (meta::ChunkId, 16B total)
//   byte[1] = 0x02  →  blob_kv
//                       (0x00 + 0x02 + table UUID + chunk UUID)
//
// byte[1] sub-namespace tags are registered in the central registry
// (fbs/storage/ChunkIdPrefix.h DataChunkSubtype).

/// byte[1] sub-namespace tag within the HDD blobId space.
/// Distinguishes blob_kv blobs from filesystem blobs on the same chain table.
// 数据块第二字节区分同一链表上的文件系统数据与键值数据。
inline constexpr uint8_t kHddBlobSubtype = static_cast<uint8_t>(storage::DataChunkSubtype::BlobKv);

// 固定长度包含两个类型字节和表、块两个标识。
inline constexpr size_t kBlobIdByteSize = kChunkStoreBlobIdByteSize;

// Compaction 扫描 HDD 时从数据块地址还原所属表和块标识。
struct ParsedBlobKvBlobId {
  // 表标识跨目录改名保持稳定。
  Uuid table;
  // 块标识与索引位置中的原始字节对应。
  Uuid uuid;
};

// 将表和块标识编码到固定数组，调用方负责提供有效表标识。
inline std::array<char, kBlobIdByteSize> encodeBlobIdBytes(const Uuid &table, const Uuid &uuid) {
  // 复用通用布局并指定键值子类型，首字节仍为普通数据块类型。
  return encodeChunkStoreBlobIdBytes(storage::DataChunkSubtype::BlobKv, table, uuid);
}

// 读计划用所属表和位置中的块标识还原存储请求的目标。
inline ChunkId makeBlobId(const Uuid &table, const Uuid &uuid) {
  // 底层构造器会对无效表标识触发致命检查，调用前须完成表校验。
  return makeChunkStoreBlobId(storage::DataChunkSubtype::BlobKv, table, uuid);
}

/// Strictly parse a BlobKV data blobId. Derived Meta/GC/EC chunk IDs must first be normalized with blob::getBlobId().
// 只接受原始数据块标识，派生的纠删码或回收标识须先由调用方归一化。
inline Result<ParsedBlobKvBlobId> parseBlobKvBlobId(const ChunkId &blobId) {
  // 依次核对长度、数据块类型、子类型和非零表标识，失败直接传出。
  CHECK_RESULT(parsed, parseChunkStoreBlobId(storage::DataChunkSubtype::BlobKv, blobId));
  // 将通用解析结果转成键值层使用的两个独立标识。
  return ParsedBlobKvBlobId{.table = parsed.tableId, .uuid = parsed.chunkUuid};
}

/// Check if a ChunkId is a strict BlobKV data blobId.
// 只需判定归属时复用严格解析并舍弃具体错误。
inline bool isBlobKvBlobId(const ChunkId &chunkId) { return parseBlobKvBlobId(chunkId).hasValue(); }

/// Returns the exact [begin, end) data-blob range for one table.
// 根据表标识限定数据块扫描范围，排除同表的派生块。
inline std::pair<ChunkId, ChunkId> blobIdRangeForTable(const Uuid &table) {
  // 通用助手以类型、子类型和表标识组成下界，前缀后继作为排他上界。
  return chunkStoreBlobIdRange(storage::DataChunkSubtype::BlobKv, table);
}

// ── SSD MetaChunk (KeyStore → StorageClientTxn) ──

/// MetaChunkId = 0x20 + table UUID + LE16(key.len) + key.
// 为读写和墓碑构造相同的索引地址，键内容按字节保留。
inline ChunkId makeMetaChunkId(const Uuid &table, std::string_view key) {
  // 调用方应已拒绝全零表标识，这里仅用断言检查前提。
  assert(validateTableId(table));
  // 长度必须能放入两字节字段，表级键长限制由入口另行检查。
  assert(key.size() <= UINT16_MAX);
  // 用一段连续存储拼出参与路由和查找的完整标识。
  std::string id;
  // 一次预留类别、表标识、键长以及键内容所占的空间。
  id.reserve(1 + kTableIdSize + 2 + key.size());
  // 先选索引命名空间，避免和维护任务共用地址。
  id.push_back(static_cast<char>(KeyStoreChunkType::MetaChunk));
  // 把表标识放在变长部分之前，保证同一表的索引连续排列。
  id.append(table.asStringView());
  // 暂存两字节长度，避免直接写入宿主机整数表示。
  char buf[2];
  // 按小端格式记录字节数，键内的零字节不会截断解析。
  EncodeFixed16(buf, static_cast<uint16_t>(key.size()));
  // 长度即使为零也占用完整的两个字节。
  id.append(buf, 2);
  // 原样追加键内容，空键在长度字段后即结束。
  id.append(key);
  // 转移拼好的标识，使其生命周期独立于传入的键视图。
  return ChunkId(std::move(id));
}

/// Parse a MetaChunkId back into (table UUID, key).
/// Caller must ensure chunkId was constructed by makeMetaChunkId.
// 仅拆解本地已构造的索引标识，返回的键视图依赖原标识存活。
inline std::pair<Uuid, std::string_view> parseMetaChunkId(const ChunkId &chunkId) {
  // 借用原始存储，后续移动视图起点不会修改标识本身。
  std::string_view data = chunkId.data();
  // 已知类别后直接越过首字节，此路径不复核前缀。
  data.remove_prefix(1);  // skip 0x20
  Uuid table;
  // 复制定长表标识，使返回的表字段不依赖视图。
  std::memcpy(table.data, data.data(), sizeof(table.data));
  // 将读取位置移到小端键长字段。
  data.remove_prefix(kTableIdSize);
  // 按构造时相同的编码读取键的字节数。
  uint16_t keyLen = DecodeFixed16(data.data());
  // 跳过长度本身，留下键内容。
  data.remove_prefix(2);
  // 在可信布局上截取键，外部扫描结果需走带校验的解析入口。
  auto key = data.substr(0, keyLen);
  // LWW 构造旧引用提示时会把这个键复制到维护记录中。
  return {table, key};
}

/// Key of a listed MetaChunkId; validates the stored length against the hard configurable key ceiling.
// 对按表范围列出的索引校验键长，类别和表归属依赖扫描范围。
inline Result<std::string_view> parseListedMetaChunkKey(const ChunkId &chunkId) {
  // 键起点固定在类别、表标识和两字节长度之后。
  constexpr size_t kKeyOffset = 1 + kTableIdSize + sizeof(uint16_t);
  // 返回的键将借用这条扫描结果的底层存储。
  const std::string_view bytes = chunkId.data();
  // 先确认头部完整，短路保护后面的定长读取和减法。
  if (bytes.size() < kKeyOffset ||
      // 声明长度必须与整个剩余区间吻合，不能缺字节或多出尾巴。
      DecodeFixed16(bytes.data() + kKeyOffset - sizeof(uint16_t)) != bytes.size() - kKeyOffset) {
    // 结构不符按持久化数据损坏返回，停止把该标识当成正常键。
    return makeError(StatusCode::kDataCorruption, "Invalid MetaChunk key");
  }
  // 结构合法后再检查全局键长上限，超限沿用参数错误码。
  RETURN_ON_ERROR(validateKey(bytes.substr(kKeyOffset), kMaxConfigurableKeyLen));
  // 直接返回已验证的键视图，保留空键语义。
  return bytes.substr(kKeyOffset);
}

/// Returns [begin, end) scan range for all MetaChunks of a specific table.
/// Same-table keys share the fixed prefix [0x20, table UUID], so they are
/// lexicographically contiguous regardless of the encoded key length/content.
// 统计和清理可按表枚举索引，无需预知各键长度。
inline std::pair<ChunkId, ChunkId> metaChunkRangeForTable(const Uuid &table) {
  // 构造扫描前缀前断言表标识非零。
  assert(validateTableId(table));
  // 从索引类别起始，排除维护记录。
  std::string prefix(1, KeyStoreChunkType::MetaChunk);
  // 固定表标识后，任意键长与内容都落在这个前缀之下。
  prefix.append(table.asStringView());
  // 下界只含公共前缀，因而包含空键对应的索引。
  ChunkId begin(std::move(prefix));
  // 对整个前缀按大端递增求排他上界，不对小端键长做运算。
  return {begin, begin.incrementedAsBigEndian()};
}

// ── SSD PendingChunk (KeyStore → StorageClientTxn) ──

/// PendingChunkId = 0x21 + table UUID + task UUID.
/// Table prefix lives in the chunkId (not in the record payload) so maintenance
/// workers can range-scan per table without deserializing every record.
// 将表标识和任务标识组合成维护记录地址，关闭分配组时复用原地址。
inline ChunkId makePendingChunkId(const Uuid &table, const Uuid &uuid) {
  // 表的有效性由上游保证，这里断言不接受全零表标识。
  assert(validateTableId(table));
  std::string id;
  // 两个定长标识加首字节即可确定所需空间。
  id.reserve(1 + kTableIdSize + sizeof(Uuid));
  // 选择维护任务前缀，使任务扫描与用户键扫描互不混入。
  id.push_back(static_cast<char>(KeyStoreChunkType::PendingChunk));
  // 表标识紧随类别，使维护端可以按表列举任务。
  id.append(table.asStringView());
  // 末尾追加任务标识，同一任务可以涉及多个数据块。
  id.append(uuid.asStringView());
  // 交给 KeyStore 的标识持有完整字节串。
  return ChunkId(std::move(id));
}

/// Parse a PendingChunk ID back into (table UUID, task UUID).
/// Returns error if prefix byte / structure / length is wrong.
// 维护端从列举结果中还原任务归属和任务标识。
inline Result<std::pair<Uuid, Uuid>> parsePendingChunkId(const ChunkId &chunkId) {
  // 借用原标识做边界检查，成功后再复制两个字段。
  auto &data = chunkId.data();
  // 按类别字节与两个标识的宽度计算唯一合法长度。
  constexpr size_t kFixedSize = 1 + kTableIdSize + sizeof(Uuid);
  // 先拒绝空串、截断和额外后缀，才可安全访问首字节。
  if (data.size() != kFixedSize) {
    // 返回实际长度和预期长度，便于定位错误的扫描结果。
    return makeError(StatusCode::kInvalidArg, fmt::format("pendingChunkId size {} != {}", data.size(), kFixedSize));
  }
  // 长度相同也可能属于其他命名空间，必须再核对任务类别。
  if (static_cast<uint8_t>(data[0]) != KeyStoreChunkType::PendingChunk) {
    // 将错误前缀作为参数错误交回维护端。
    return makeError(StatusCode::kInvalidArg,
                     fmt::format("pendingChunkId prefix 0x{:02x} != 0x{:02x}",
                                 static_cast<uint8_t>(data[0]),
                                 static_cast<uint8_t>(KeyStoreChunkType::PendingChunk)));
  }
  // 只截取中间的表标识，解码时一并拒绝全零表。
  CHECK_RESULT(table, decodeTableId(std::string_view(data).substr(1, kTableIdSize)));
  Uuid uuid;
  // 从固定尾部复制任务标识，这里不要求任务标识非零。
  std::memcpy(uuid.data, data.data() + 1 + kTableIdSize, sizeof(uuid.data));
  // 两个返回字段都独立于扫描结果的存储期。
  return std::make_pair(table, uuid);
}

/// Returns [begin, end) scan range for all PendingChunks of a specific table.
// 将维护任务分页扫描限制在一个表的命名空间内。
inline std::pair<ChunkId, ChunkId> pendingChunkRangeForTable(const Uuid &table) {
  // 要求调用方传入已验证的表标识。
  assert(validateTableId(table));
  // 选择维护类别而非用户索引类别。
  std::string prefix(1, KeyStoreChunkType::PendingChunk);
  // 保留表前缀，省略每条记录各自的任务标识。
  prefix.append(table.asStringView());
  // 以公共前缀本身作为包含所有任务的下界。
  ChunkId begin(std::move(prefix));
  // 大端递增得到排他上界，覆盖任意任务标识后缀。
  return {begin, begin.incrementedAsBigEndian()};
}

// ============================================================================
// SSD Metadata Serde Types
// ============================================================================

/// Location of a blob's data within a single DataChunk.
///
/// offset and size are always within a chunk — Varint64 serializes them in
/// 1-10 bytes (7 payload bits/byte: 3B < 2MiB, 4B < 256MiB) instead of a
/// fixed 8 bytes.
// 一个位置描述逻辑值在单个数据块中的连续区间，跨块值按顺序保存多个位置。
DEFINE_SERDE_HELPER_STRUCT(Location) {
  // 只保存块标识的原始字节，组装数据地址时由读请求补上表标识。
  SERDE_STRUCT_FIELD(chunkUuid, std::string{});  // 16B UUID as raw bytes
  // 从块起点计算的字节偏移，读取切片时还需加上片内偏移。
  SERDE_STRUCT_FIELD(offset, Varint64{});        // byte offset within chunk
  // 该段贡献的值字节数，逻辑长度按各段累加。
  SERDE_STRUCT_FIELD(size, Varint64{});          // data length in bytes
};

/// Parses a Uuid from a Location's chunkUuid field, validating the expected 16-byte length.
/// Returns kDataCorruption if the stored bytes are not exactly sizeof(Uuid).
// 读计划和维护路径在构造数据块地址前恢复块标识。
inline Result<Uuid> uuidFromLocation(const Location &loc) {
  // 字符串字段可变长，必须单独核对是否装有完整标识。
  if (loc.chunkUuid.size() != sizeof(Uuid)) {
    // 格式错误来自持久化索引，以数据损坏阻止后续寻址。
    return makeError(
        StatusCode::kDataCorruption,
        fmt::format("Location chunkUuid has invalid size {}, expected {}", loc.chunkUuid.size(), sizeof(Uuid)));
  }
  Uuid uuid;
  // 将已校验的原始字节复制到定长对象中。
  std::memcpy(uuid.data, loc.chunkUuid.data(), sizeof(uuid.data));
  // 返回独立标识，调用方可据此与表标识拼接。
  return uuid;
}

/// Per-key record stored on KeyStore (main index, generally on SSD).
///
/// Fields NOT stored here (provided by storage layer natively):
///   - etag: via IOResult.etag / expectedTag+desiredTag for CAS (see kvcache pattern)
///   - totalSize: derivable from sum(locations[i].size)
// 同一用户键的当前版本写入一个索引块，存储层另用 ETag 控制条件覆盖。
DEFINE_SERDE_HELPER_STRUCT(KeyRecord) {
  // 按值的逻辑顺序排列分段，读计划依次计算各段与请求切片的交集。
  SERDE_STRUCT_FIELD(locations, std::vector<Location>{});  // single or multi-partition (mostly single)
  // 保存完整值的校验和，读取时可与内联数据或按序合并的分段校验和比较。
  SERDE_STRUCT_FIELD(crc32, uint32_t{});                   // CRC32C of the blob data (for read-time verification)
  // 随值版本保存用户标签，读取元数据时无需读取数据块。
  SERDE_STRUCT_FIELD(tags, (std::map<std::string, std::string>{}));

  // Deletes publish a timestamped tombstone at the same MetaChunk. Empty
  // locations alone cannot distinguish deletion from a present zero-length value.
  // 置位表示已删除，未置位且没有任何值字节时仍可能是有效空值。
  SERDE_STRUCT_FIELD(tombstone, bool{false});

  // Persist ChunkStore chain routing info for online expansion.
  // Readers can locate the DataChunk even after the HDD chain table is expanded,
  // enabling a "read-new, fallback read-old" migration strategy without full data drop.
  // 读计划按写入时记录的链表编号定位外部数据。
  SERDE_STRUCT_FIELD(chunkChainTableId, Varint32{});       // flat::ChainTableId at write time
  // 与链表编号配对指定路由版本，避免只凭当前表配置解释旧位置。
  SERDE_STRUCT_FIELD(chunkChainTableVersion, Varint32{});  // flat::ChainTableVersion at write time

  // Original client batch timestamp for foreground PUT/DELETE LWW arbitration.
  // Never compare the storage-layer timestamp or use this as a GC safety token.
  // 前台写删在 ETag 冲突后重读索引，仍用原批次的 UTC 微秒时间比较，时间相等时保留已有记录。
  SERDE_STRUCT_FIELD(createTimestampUs, uint64_t{});

  // Non-zero when the value payload is stored inline immediately after this KeyRecord's
  // outer serde table inside the same SSD MetaChunk (`locations` must be empty).
  // 正值指示索引结构后紧随的值字节数，零值不声明内联载荷。
  SERDE_STRUCT_FIELD(inlineSize, Varint32{0});

 public:
  // 只有非墓碑且带正长度载荷才从索引尾部取值，空值另行处理。
  bool isInlineValue() const noexcept { return !tombstone && inlineSize > 0; }
};

// 校验删除标记是否仍夹带本应随旧版本移除的值信息。
inline Result<Void> validateTombstoneRecord(const KeyRecord &record) {
  // 普通记录允许携带值字段，仅对墓碑施加以下约束。
  if (record.tombstone &&
      // 位置、校验和、标签和内联长度必须同时清空。
      (!record.locations.empty() || record.crc32 != 0 || !record.tags.empty() || record.inlineSize != 0)) [[unlikely]] {
    // 拒绝语义矛盾的记录，避免把残留数据当成可见值。
    return makeError(StatusCode::kDataCorruption, "tombstone contains value locations, inlineSize, CRC, or tags");
  }
  // 通过此检查后仍需校验内联布局。
  return Void{};
}

// 检查内联值是否同时声称拥有外部数据位置或路由。
inline Result<Void> validateInlineRecordInvariants(const KeyRecord &record) {
  // 仅正长度内联载荷触发这组互斥条件。
  if (record.inlineSize > 0 &&
      // 位置必须为空，链表编号和版本也必须为零。
      (!record.locations.empty() || record.chunkChainTableId != 0 || record.chunkChainTableVersion != 0)) [[unlikely]] {
    // 布局冲突时返回损坏错误，读端无需猜测该走哪条路径。
    return makeError(StatusCode::kDataCorruption, "inline KeyRecord must have empty locations and zero chunk route");
  }
  // 此处只检查字段组合，实际尾部长度由解码入口核实。
  return Void{};
}

// 供编码器按标签和位置数预留空间，返回值不含内联载荷。
inline size_t keyRecordMaxSerdeSize(const std::map<std::string, std::string> &tags, size_t numLocations);

/// Encode a KeyRecord and optional inline payload (`inlinePayload.size() == record.inlineSize`) into a MetaChunk.
/// Uses `DownwardBytes` so the payload is copied once at the tail, optionally checksummed on the copied bytes
/// (preventing race conditions with concurrent caller mutation), and the KeyRecord is serialized once right in front.
// 按值接收索引副本，使编码时更新校验和不会修改调用方的记录。
inline std::string encodeMetaChunk(KeyRecord record, std::span<const uint8_t> inlinePayload, bool computeCrc32c) {
  // 调用方提供的载荷视图长度必须与将要写入的声明一致。
  assert(inlinePayload.size() == static_cast<size_t>(record.inlineSize));
  // 缓冲区从尾部向前增长，先写的载荷最终位于索引结构之后。
  serde::Out<DownwardBytes<net::Allocator<>>> out;
  // 把索引编码上界与实际载荷相加，避免遗漏结构之外的值字节。
  const size_t estimatedSize = keyRecordMaxSerdeSize(record.tags, record.locations.size()) + inlinePayload.size();
  // 一次预留两部分空间，减少向前写入时的扩容搬移。
  out.bytes().reserve(static_cast<uint32_t>(estimatedSize));
  // 空载荷无需复制，也不会重算传入记录的校验和。
  if (!inlinePayload.empty()) {
    // 先把调用方借出的值复制到输出区，后续计算只访问这份副本。
    out.append(inlinePayload.data(), inlinePayload.size());
    // 仅在调用方要求时覆盖记录中的校验和。
    if (computeCrc32c) {
      // 对即将存储的字节计算 CRC32C，避免再次读取外部缓冲区。
      record.crc32 = crc32c::checksum(out.bytes().data(), inlinePayload.size());
    }
  }
  // 校验和确定后再把索引序列化到载荷前方。
  serde::serialize(record, out);
  // 返回拥有完整索引块字节的字符串，供后续条件写使用。
  return out.bytes().toString();
}

/// Decode a persisted SSD MetaChunk into its validated KeyRecord.
/// When `inlineSize > 0`, strictly verifies that the trailing payload equals `inlineSize` bytes (which readers
/// slice directly from the end of the MetaChunk buffer).
/// When `inlineSize == 0`, preserves serde forward compatibility and ignores trailing bytes.
// 读取与写入仲裁共用此解码入口，分段范围还需结合表配置另验。
inline Result<KeyRecord> decodeMetaChunkRecord(std::string_view bytes) {
  // 先保留字段默认值，以兼容缺少尾部扩展的旧记录。
  KeyRecord record;
  // 输入游标借用整块字节，解析结构后剩余区间就是可能的载荷。
  serde::In<std::string_view> input(bytes);
  // 只解码前面的索引结构，保留游标以检查表外字节。
  if (auto res = serde::deserialize(record, input); res.hasError()) [[unlikely]] {
    // 将底层反序列化失败归为数据损坏，并带回原始原因。
    return makeError(StatusCode::kDataCorruption, fmt::format("failed to deserialize KeyRecord: {}", res.error()));
  }
  // 先排除夹带值信息的墓碑，防止后续按普通值解释。
  RETURN_ON_ERROR(validateTombstoneRecord(record));
  // 拒绝同时声明内联值和外部位置或路由的记录。
  RETURN_ON_ERROR(validateInlineRecordInvariants(record));
  // 声明内联值时，读端将按该长度从原缓冲区末尾截取。
  if (record.inlineSize > 0) {
    // 解码后剩余字节必须刚好等于声明长度，多余字节也会改变取值起点。
    if (input.str().size() != static_cast<size_t>(record.inlineSize)) [[unlikely]] {
      // 返回实际和声明的长度，阻止读取错位或截断的值。
      return makeError(StatusCode::kDataCorruption,
                       fmt::format("inline MetaChunk payload size {} does not match KeyRecord.inlineSize {}",
                                   input.str().size(),
                                   static_cast<uint32_t>(record.inlineSize)));
    }
  // 未声明内联且没有外部位置时，空值的校验和只能为零。
  } else if (record.locations.empty() && record.crc32 != 0) [[unlikely]] {
    // 非零校验和与空值冲突，不能当作正常命中返回。
    return makeError(StatusCode::kDataCorruption, "zero-size value has nonzero CRC32C");
  }
  // 只返回索引，内联值由读端保留原块后按需复制，无内联声明时忽略尾字节。
  return record;
}

/// Validate and sum an ordered logical location list without trusting persisted
/// arithmetic. Empty locations represent a zero-size value or a tombstone.
// 返回外部分段的总字节数，校验失败时读计划报数据损坏，captureRemoveRef 仍可保留块和键提示。
inline Result<uint64_t> validateLocations(const KeyRecord &record,
                                          uint64_t chunkSize,
                                          uint64_t maxValueSize,
                                          uint64_t chunkDataCapacity) {
  // 空位置表没有外部数据，内联值的逻辑长度由读端另取。
  if (record.locations.empty()) {
    // 空值和墓碑都不需要发起数据块读取。
    return 0;
  }
  // 用值上限除以扣除页脚后的非零容量并向上取整，得到允许的最大段数。
  const uint64_t maxLocations = (maxValueSize + chunkDataCapacity - 1) / chunkDataCapacity;
  // 在为去重分配空间之前先拒绝异常长的位置列表。
  if (record.locations.size() > maxLocations) [[unlikely]] {
    // 返回段数超限错误，防止损坏的索引扩大读计划。
    return makeError(StatusCode::kDataCorruption,
                     fmt::format("location count {} exceeds maximum {}", record.locations.size(), maxLocations));
  }

  // 仅累计已经通过边界检查的值字节数。
  uint64_t total = 0;
  // 用指向记录内部字符串的视图去重，校验期间记录保持不变。
  folly::F14FastSet<std::string_view> chunks;
  // 单段不可能重复，只有多段才预留集合空间。
  if (record.locations.size() > 1) {
    // 按已受限的位置数预留，减少逐段插入时的扩容。
    chunks.reserve(record.locations.size());
  }
  // 按逻辑顺序逐段验证，任一段损坏都使整个值不可用。
  for (const auto &loc : record.locations) {
    // 先检查块标识长度，确保读计划可以恢复完整标识。
    RETURN_ON_ERROR(uuidFromLocation(loc));
    // 多段值不允许两段引用同一块，即使字节区间互不重叠。
    if (record.locations.size() > 1 && !chunks.insert(loc.chunkUuid).second) [[unlikely]] {
      // 发现重复块即拒绝，避免用非法布局拼接逻辑值。
      return makeError(StatusCode::kDataCorruption, "key has multiple locations in the same Chunk");
    }
    // 将变长编码字段还原为块内字节起点。
    const uint64_t offset = loc.offset;
    // 用同宽无符号整数做范围检查，避免提前截断长度。
    const uint64_t size = loc.size;
    // 先排除空段和越界起点，再按块内剩余空间检查长度，避免端点加法溢出。
    if (size == 0 || offset > chunkSize || size > chunkSize - offset) [[unlikely]] {
      // 这里比较的是表配置的块长上限，尚未读取实际封块长度。
      return makeError(StatusCode::kDataCorruption,
                       fmt::format("invalid location range: offset={} size={} chunkSize={}", offset, size, chunkSize));
    }
    // 总量始终不超过值上限，先做减法再比较可避免累加回绕。
    if (size > maxValueSize - total) [[unlikely]] {
      // 即使每段单独合法，拼接后超出表限制仍视为损坏。
      return makeError(StatusCode::kDataCorruption,
                       fmt::format("logical value exceeds max_value_size {}", maxValueSize));
    }
    // 通过两层范围检查后才推进逻辑长度。
    total += size;
  }
  // 调用方用总长度安排输出缓冲区并校验读取切片。
  return total;
}

// ============================================================================
// Varint wire-size helpers
//
// Serde's Varint32/Varint64 encode 7 payload bits per byte (MSB continuation):
//   1B: [0, 128)    2B: [128, 16384)    3B: [16384, 2097152)
//   4B: [2097152, 268435456)            5B: [268435456, 2^35)
// ============================================================================

/// Wire bytes needed to encode `n` as a Varint32.
// 计算无符号长度或计数的实际编码开销，每字节承载七位。
inline constexpr size_t varint32WireSize(uint32_t n) {
  // 低七位已能表示时不需要续字节，零也占一个字节。
  if (n < (1u << 7)) return 1;
  // 需要八至十四位时，第二个字节即可结束编码。
  if (n < (1u << 14)) return 2;
  // 小于二的二十一次方时第三个字节即可结束。
  if (n < (1u << 21)) return 3;
  // 不超过二十八个有效位时无需第五字节。
  if (n < (1u << 28)) return 4;
  // 剩余的高四位需要第五字节承载。
  return 5;
}

/// Wire bytes needed to encode `n` as a Varint64.
// 按最高有效位计算偏移或长度的 Varint64 编码字节数。
inline constexpr size_t varint64WireSize(uint64_t n) {
  // 一个字节足以表示零到一百二十七。
  if (n < (1ull << 7)) return 1;
  // 第二字节把可表示范围扩到十四位。
  if (n < (1ull << 14)) return 2;
  // 长度小于 2 MiB 时至多占三个字节。
  if (n < (1ull << 21)) return 3;
  // 长度小于 256 MiB 时至多占四个字节。
  if (n < (1ull << 28)) return 4;
  // 五字节最多承载三十五个有效位。
  if (n < (1ull << 35)) return 5;
  // 需要第三十六至四十二位时再加一个字节。
  if (n < (1ull << 42)) return 6;
  // 七字节可容纳至多四十九位。
  if (n < (1ull << 49)) return 7;
  // 八字节仍有八个续位标志，只能存五十六位数值。
  if (n < (1ull << 56)) return 8;
  // 最高位为零的剩余输入可在第九字节结束。
  if (n < (1ull << 63)) return 9;
  // 第六十四位非零时必须写入第十字节。
  return 10;
}

/// Total serde wire bytes for a map<string,string> tag set:
/// per pair: key_data + varint32(key_len) + val_data + varint32(val_len)
/// trailing: varint32(pair_count)
// 计算标签映射的编码字节数，供索引大小预检使用。
inline size_t tagsSerdeWireSize(const std::map<std::string, std::string> &tags) {
  // 空映射也要保存一次元素个数。
  size_t bytes = varint32WireSize(static_cast<uint32_t>(tags.size()));
  // 每对标签的名称和值分别携带长度，不能按拼接后的总长估算。
  for (auto &[k, v] : tags) {
    // 计入名称原始字节及自身的变长长度字段。
    bytes += k.size() + varint32WireSize(static_cast<uint32_t>(k.size()));
    // 标签值同样单独计费，空字符串仍占一个长度字节。
    bytes += v.size() + varint32WireSize(static_cast<uint32_t>(v.size()));
  }
  // 返回完整映射开销，不含外层索引结构。
  return bytes;
}

/// Upper-bound estimate of a KeyRecord's serde wire size, given the user tags
/// and the number of Locations. Used by planPack / batchPut to reject requests
/// whose KeyRecord would exceed key_max_meta_chunk_size at publication time
/// (KeyStore::batchWrite). Callers must pass numLocations explicitly:
/// 0 for empty values, 1 for packed single-location values, and the part count
/// for large multi-part values.
///
/// Every varint term is rounded up to its worst case independently (no term
/// borrows slack from another), so the result is always >= actual.
// 打包时按标签和分段数估算索引上界，估算超预算就会拒绝外置方案，即使实际编码可能更短。
inline size_t keyRecordMaxSerdeSize(const std::map<std::string, std::string> &tags, size_t numLocations) {
  // Location body: 16B uuid + varint32(len=16)=1B + 5B offset + 5B size.
  // offset/size use 5B (covers up to 32GiB — future-proof against larger chunk_size configs).
  // Struct suffix varint32(body=27)=1B, vector suffix varint32(count=1)=1B.
  // 每个位置都包含块标识、长度、两个数值和位置结构自身的长度开销。
  constexpr size_t kLocationBody = 16 + 1 + 5 + 5 + 1;
  // crc32(4) + tombstone(1) + chunkChainTableId(5B worst) + chunkChainTableVersion(5B worst) +
  // createTimestampUs(8) + inlineSize(5B worst).
  // 路由和内联长度按各自最大编码宽度预留，其他标量按固定宽度计入。
  constexpr size_t kFixedFields = 4 + 1 + 5 + 5 + 8 + 5;
  // 分段数可以为零，位置数组的数量字段仍需单独编码一次。
  const size_t body = numLocations * kLocationBody + varint32WireSize(static_cast<uint32_t>(numLocations)) +
                      // 加上其余标量和本次请求的实际标签开销。
                      kFixedFields + tagsSerdeWireSize(tags);
  // Outer struct varint32(body).
  // 最后按整个结构体内容长度计算外层长度字段，内联值字节由调用方另加。
  return body + varint32WireSize(static_cast<uint32_t>(body));
}

// 维护记录按产生原因分类，单凭类别无法判定前台写入是否提交。
enum class PendingKind : uint8_t {
  // 写入组为计划中的新块登记分配信息，结果确定后可补写发布结论。
  kAllocation,
  // LWW 在条件写前暂存旧引用，只有本次写成功才把这份提示交给后续写入路径。
  kRemoveRef,
};

// 检查模式决定先查哪些键，不能据此认定全部引用已消失。
enum class PendingCheckMode : uint8_t {
  // 允许没有提示键，由块页脚列出需要核对的成员。
  kAllKeys,
  // 优先查提示键，命中仍存活的引用时可直接保护该块。
  kHintKeysFirst,
};

// 用两张列表的下标和块内区间描述一条被替换的旧引用。
DEFINE_SERDE_HELPER_STRUCT(PendingRef) {
  // 指向同一维护记录的块标识数组，合并提示时需重映射。
  SERDE_STRUCT_FIELD(chunkIndex, Varint32{});
  // 指向提示键数组，标明原先持有该区间的键。
  SERDE_STRUCT_FIELD(keyIndex, Varint32{});
  // 从旧数据块起点计算的字节偏移。
  SERDE_STRUCT_FIELD(offset, Varint64{});
  // 旧值在此块占用的字节数，精确引用不允许空区间。
  SERDE_STRUCT_FIELD(size, Varint64{});
};

/// Closure of an Allocation's write group, written once in the CAS that closes it: the group's layout and its
/// publication outcome. Every entry is either published or set in unpublishedBitmap; none is left uncertain.
/// Entries are numbered across the group by allocationEntryRanges. The arrays are uint32_t/uint64_t, not Varint:
/// serde bounds memcpyable arrays nested in a struct by the remaining bytes.
// 写入组每项发布状态都已确定后，客户端才尝试按原 ETag 补写这份结果。
DEFINE_SERDE_HELPER_STRUCT(AllocationOutcome) {
  // 按块标识列表的顺序保存各块条目数，前缀和决定组内编号。
  SERDE_STRUCT_FIELD(entryCounts, std::vector<uint32_t>{});  // Entries per chunk, indexed like chunkUuids.
  // Empty, or value bytes per entry, so maintenance can build a Candidate without reading the Footer. Writers fill
  // it only for groups with few entries; consumers must handle it empty.
  // 组内条数不超过写入方给定上限时才保存各段字节数，维护端可用前缀和重建块内偏移。
  SERDE_STRUCT_FIELD(entryLengths, std::vector<uint32_t>{});
  // One bitmap for the whole group, indexed by group-wide entry number, not one per chunk. 1 = no KeyRecord
  // references the entry now or later, so it is as good as retired; 0 = published. A 1 usually means the write never
  // committed. It can also be a commit the writer could not recognize: its response was lost, the retry re-executed
  // after the dedup cache was gone, and another writer had already replaced it. That entry is replaced for good too,
  // and the replacer's RemoveRef also names it. Empty = no unpublished entry; otherwise
  // exactly one bit per entry. All-zero is equivalent to empty, and writers write empty. Entry k is bit k % 64 of word
  // k / 64, least significant bit first. ChunkCandidateRecord::retired packs bits the same way but per chunk: group
  // entry k of chunk c, whose range is [begin, end) in allocationEntryRanges, is bit k - begin of that chunk's
  // Candidate.
  // 置位表示该条目可按已失效处理，也包括写成功但应答丢失、重试时已被其他版本替换的情形。
  SERDE_STRUCT_FIELD(unpublishedBitmap, std::vector<uint64_t>{});
  // 按已发布的用户键计数，跨块键仅在首段计一次。
  SERDE_STRUCT_FIELD(publishedKeys, Varint32{});
  // 累计所有已发布分段的值字节，不计页脚和未发布数据。
  SERDE_STRUCT_FIELD(publishedBytes, Varint64{});  // Value bytes of the published keys.

 public:
  // An entry beyond the bitmap reads as published: consumers only retire unpublished entries, so a wrong index
  // can leak space but never delete data.
  // 维护端用跨块的组内条目号判断能否将该条目标为已失效。
  bool isUnpublished(uint64_t entry) const {
    // 先检查所在字是否存在再取位，缺少位图或下标越界都保守返回假。
    return entry / 64 < unpublishedBitmap.size() && (unpublishedBitmap[entry / 64] >> (entry % 64)) & 1;
  }
};

/// Immutable request for one inspection. Kind records the source, not a
/// committed mutation; keys are hints, not a complete owner directory.
/// Check mode controls read order, never owner completeness or deletion rights.
/// AllKeys allows empty hints and discovers owners from the Footer; HintKeysFirst
/// requires at least one hint. Old records without refs keep ordinary hint semantics.
/// Delivery and coverage of later mutations are not guaranteed.
/// This is not a replay manifest, a lease, or a deletion authorization.
/// Fields by kind: both use kind, checkMode, createTimestampUs, chunkUuids and the chunk route. RemoveRef adds
/// keys (hints) and optional refs. Allocation keeps keys and refs empty and adds blobLengths/footerLengths and,
/// once its write group is closed, outcome.
// 表归属由任务地址提供，分配记录先于 HDD 写入创建，发布结论齐全后再按原 ETag 尝试补写 outcome。
DEFINE_SERDE_HELPER_STRUCT(PendingRecord) {
  // 默认记录新块分配，旧引用提示由覆盖路径显式改为移除类型。
  SERDE_STRUCT_FIELD(kind, PendingKind::kAllocation);
  // 默认按全部成员检查，优先提示模式必须同时给出键。
  SERDE_STRUCT_FIELD(checkMode, PendingCheckMode::kAllKeys);
  // 维护端据此计算任务年龄，时间单位为微秒，不能单独作为删除依据。
  SERDE_STRUCT_FIELD(createTimestampUs, uint64_t{});  // Time base for maintenance age filtering
  // 保存本次涉及的互异块标识，顺序决定布局数组和引用下标的含义。
  SERDE_STRUCT_FIELD(chunkUuids, std::vector<std::string>{});
  // 保存互异的提示键，未列出的键仍可能引用这些块。
  SERDE_STRUCT_FIELD(keys, std::vector<std::string>{});
  // 指定待检查数据块所在的链表编号。
  SERDE_STRUCT_FIELD(chunkChainTableId, Varint32{});
  // 配合编号复用记录产生时的链表版本。
  SERDE_STRUCT_FIELD(chunkChainTableVersion, Varint32{});
  // 旧格式可缺少精确区间，此时仍可按普通提示核对所有权。
  SERDE_STRUCT_FIELD(refs, std::vector<PendingRef>{});  // Optional tail; old records use ordinary hint checks.
  // Optional Allocation layout hints, indexed exactly like chunkUuids. Not publication/existence evidence.
  // 逐块记录含补零和页脚的计划封块字节数，不能证明块已写成。
  SERDE_STRUCT_FIELD(blobLengths, std::vector<Varint32>{});
  // 保存实际页脚字节数，候选维护只在两张长度表都与块数对齐时才取出对应的布局提示。
  SERDE_STRUCT_FIELD(footerLengths, std::vector<Varint32>{});
  // Allocation only: present once the write group is closed. Absent on RemoveRef and on Allocations that were never
  // closed, which maintenance handles the same way as Allocations from older writers.
  // 仅分配任务可携带发布结果，缺失时维护端按未关闭的分配处理。
  SERDE_STRUCT_FIELD(outcome, std::optional<AllocationOutcome>{});
};

/// Allocation entries are numbered across the group: chunk by chunk in chunkUuids order, offset order within a
/// chunk (the Footer directory order). AllocationOutcome's entryLengths and unpublishedBitmap use this numbering.
// 每块对应组内连续的半开条目区间，便于把全组位图转换为块内位图。
struct AllocationEntryRange {
  // 起点等于前面所有块的条目数之和。
  uint64_t begin;  // First entry of the chunk.
  // 终点指向下一块的首条，减去起点即本块条目数。
  uint64_t end;    // One past its last entry.
};

/// The entries of each chunk, indexed like entryCounts. Validation guarantees one range per chunk in chunkUuids.
// 从已验证的发布结果构造与块数组一一对应的区间。
inline std::vector<AllocationEntryRange> allocationEntryRanges(const AllocationOutcome &outcome) {
  // 保持原有块顺序，便于维护端按相同下标访问。
  std::vector<AllocationEntryRange> ranges;
  // 每个计数恰好产生一个区间，提前预留全部空间。
  ranges.reserve(outcome.entryCounts.size());
  // 第一块从全组第零条开始。
  uint64_t begin = 0;
  // 依次取各块的条目数，跨轮保留已分配的总条目数。
  for (const auto count : outcome.entryCounts) {
    // 当前前缀和与加上本块条数后的值构成本块区间。
    ranges.push_back({begin, begin + count});
    // 下一块紧接当前块，组内编号不会在块边界归零。
    begin += count;
  }
  // 返回按块索引的区间表，供候选记录和统计增量计算使用。
  return ranges;
}

/// Checks an outcome against the record alone; matching it to each chunk's Footer is the consumer's job.
/// - Layout: one entryCounts per chunk, each at least 1; entryLengths empty or one per entry, each at least 1
///   (empty values are never packed).
/// - Results: a closed group has no uncertain entry, so a zero bit means published. With `unpublished` = the number
///   of set bits: the bitmap is empty or has exactly one bit per entry; publishedKeys <= entries - unpublished;
///   publishedKeys == 0 exactly when every entry is unpublished; publishedKeys and publishedBytes are both zero or
///   both nonzero; with entryLengths, publishedBytes equals the lengths of the published entries.
/// These are equalities and necessary conditions, not estimates: consumers delete data by the bitmap, so
/// contradictory records are rejected. Harmless redundancy (an all-zero bitmap) is accepted.
// 只检查发布结果与任务块数的内部一致性，实际页脚仍需消费方核对。
inline Result<Void> validateAllocationOutcome(const AllocationOutcome &outcome, size_t chunks) {
  // 每个块都必须有且仅有一个条目计数。
  if (outcome.entryCounts.size() != chunks) {
    // 数量不符时无法确定各块的位图边界，拒绝整份结果。
    return makeError(StatusCode::kDataCorruption,
                     fmt::format("entryCounts has {} counts for {} chunks", outcome.entryCounts.size(), chunks));
  }
  // 用宽于单块计数的整数累计组内条目总数。
  uint64_t entries = 0;
  // 按任务中的块数逐个检查计数。
  for (size_t chunk = 0; chunk < chunks; ++chunk) {
    // 分配组中的每个块都应包含至少一条打包数据。
    if (!outcome.entryCounts[chunk]) {
      // 报出没有条目的块下标，阻止产生空区间。
      return makeError(StatusCode::kDataCorruption, fmt::format("Allocation chunk {} has no entries", chunk));
    }
    // 累加后用总数约束可选长度表和未发布位图。
    entries += outcome.entryCounts[chunk];
  }
  // 借用逐条长度，避免为校验复制整组数据。
  const auto &lengths = outcome.entryLengths;
  // 可以完全省略长度表，一旦提供就必须覆盖每个条目。
  if (!lengths.empty() && lengths.size() != entries) {
    // 拒绝残缺或多余的长度，避免按错误编号核算发布字节数。
    return makeError(StatusCode::kDataCorruption,
                     fmt::format("entryLengths has {} lengths for {} entries", lengths.size(), entries));
  }
  // 只有实际提供长度时才逐条检查。
  for (size_t entry = 0; entry < lengths.size(); ++entry) {
    // 空值不参与数据块打包，已列出的条目长度必须为正。
    if (!lengths[entry]) {
      // 用组内条目号定位不合法的零长度。
      return makeError(StatusCode::kDataCorruption, fmt::format("Allocation entry {} has no value bytes", entry));
    }
  }
  // 借用全组未发布位图，空数组代表没有未发布条目。
  const auto &bitmap = outcome.unpublishedBitmap;
  // 非空位图必须恰好容纳全部条目，末字不足六十四位时高位必须清零。
  if (!bitmap.empty() && (bitmap.size() != (entries + 63) / 64 || (entries % 64 && bitmap.back() >> (entries % 64)))) {
    // 拒绝多余字或越界置位，避免后续计数把填充位算成未发布条目。
    return makeError(
        StatusCode::kDataCorruption,
        fmt::format("unpublishedBitmap has {} words for {} entries, or bits beyond them", bitmap.size(), entries));
  }
  // 空位图自然得到零个未发布条目。
  uint64_t unpublished = 0;
  // 逐字累加置位数，前面的尾位检查保证结果不超过条目总数。
  for (const auto word : bitmap) unpublished += std::popcount(word);
  // A published key has at least one value byte.
  // 同时取出按键和按字节统计的发布量，交叉检查是否为空。
  const uint64_t keys = outcome.publishedKeys, bytes = outcome.publishedBytes;
  // 跨块键可占多条，键数不能超过已发布条数，三种发布量必须同时为零或同时非零。
  if (keys > entries - unpublished || (keys == 0) != (unpublished == entries) || (keys == 0) != (bytes == 0)) {
    // 拒绝计数相互矛盾的结果，避免维护端按错误位图回收或记账。
    return makeError(StatusCode::kDataCorruption,
                     fmt::format("publishedKeys {} and publishedBytes {} contradict {} entries with {} unpublished",
                                 keys,
                                 bytes,
                                 entries,
                                 unpublished));
  }
  // 有逐条长度时还能核对精确的发布字节数。
  if (!lengths.empty()) {
    // 重新从条目推算总量，不沿用记录中的汇总值。
    uint64_t publishedLengths = 0;
    // 按组内编号遍历长度表，与位图使用相同下标。
    for (uint64_t entry = 0; entry < lengths.size(); ++entry) {
      // 只累计未被标记为未发布的条目，跨块键的各段分别累加。
      if (!outcome.isUnpublished(entry)) publishedLengths += lengths[entry];
    }
    // 汇总值必须与按位图筛选后的长度和完全相等。
    if (bytes != publishedLengths) {
      // 两个来源不一致时报告损坏，不能择一继续记账。
      return makeError(
          StatusCode::kDataCorruption,
          fmt::format("publishedBytes {} differs from the {} bytes of published entries", bytes, publishedLengths));
    }
  }
  // 通过记录级检查，尚未证明磁盘上每个块的实际布局。
  return Void{};
}

// 在维护端消费任务前核对类型、索引关系、引用区间和可选发布结果。
inline Result<Void> validatePendingRecord(const PendingRecord &record) {
  // 仅识别新块分配和旧引用移除两类来源。
  if (record.kind != PendingKind::kAllocation && record.kind != PendingKind::kRemoveRef) {
    // 未知类别无法确定维护语义，按损坏返回。
    return makeError(StatusCode::kDataCorruption, "unknown Pending kind");
  }
  // 枚举解码后还要确认检查顺序是当前程序支持的两种之一。
  if (record.checkMode != PendingCheckMode::kAllKeys && record.checkMode != PendingCheckMode::kHintKeysFirst) {
    // 避免把未知模式静默降级成全量或提示检查。
    return makeError(StatusCode::kDataCorruption, "unknown Pending check mode");
  }
  // 两类任务都必须指定至少一个目标块。
  if (record.chunkUuids.empty()) {
    // 没有检查对象的任务不能进入维护队列的后续处理。
    return makeError(StatusCode::kDataCorruption, "Pending must contain chunks");
  }
  // 提示优先模式依赖至少一个键，全量模式则允许空列表。
  if (record.checkMode == PendingCheckMode::kHintKeysFirst && record.keys.empty()) {
    // 缺少必要提示时直接拒绝该任务。
    return makeError(StatusCode::kDataCorruption, "HintKeysFirst requires keys");
  }
  // 集合只借用记录内的块标识，在本次校验结束时释放。
  folly::F14FastSet<std::string_view> chunks;
  // 逐个验证后续引用所依赖的块标识表。
  for (const auto &uuid : record.chunkUuids) {
    // 先检查原始字节长度，再用插入结果检测同一块是否占用多个下标。
    if (uuid.size() != sizeof(Uuid) || !chunks.insert(uuid).second) {
      // 长度异常或重复都会使块列表不合法。
      return makeError(StatusCode::kDataCorruption, "invalid or duplicate Pending chunk UUID");
    }
  }
  // 提示键单独去重，键字节在整个检查期间由记录持有。
  folly::F14FastSet<std::string_view> keys;
  // 检查每个可被引用下标指向的键。
  for (const auto &key : record.keys) {
    // 允许空键但不允许重复键，长度按全局可配置上限检查。
    if (key.size() > kMaxConfigurableKeyLen || !keys.insert(key).second) {
      // 拒绝越界或重复的提示键，防止错误关联旧引用。
      return makeError(StatusCode::kDataCorruption, "invalid or duplicate Pending key");
    }
  }
  // 分配记录禁止携带精确旧引用，这里并未要求提示键列表为空。
  if (record.kind == PendingKind::kAllocation && !record.refs.empty()) {
    // 两类语义混用时终止解析。
    return makeError(StatusCode::kDataCorruption, "Allocation cannot contain retired references");
  }
  // 用块、起点、长度、键的顺序建立排序副本，保持原记录顺序不变。
  std::vector<std::tuple<uint32_t, uint64_t, uint64_t, uint32_t>> ranges;
  // 逐条检查引用在两张列表中的下标及字节范围。
  for (const auto &ref : record.refs) {
    // 先还原为六十四位整数，以便检查区间终点是否可表示。
    const uint64_t offset = ref.offset, size = ref.size;
    // 块和键下标都从零开始，必须落在对应数组内且区间非空。
    if (ref.chunkIndex >= record.chunkUuids.size() || ref.keyIndex >= record.keys.size() || size == 0 ||
        // 先从最大值减去长度，避免后续计算排他终点时溢出。
        offset > UINT64_MAX - size) [[unlikely]] {
      // 引用无效时不能交给候选记录更新路径。
      return makeError(StatusCode::kDataCorruption, "invalid Pending reference");
    }
    // 仅已通过检查的引用才参与区间冲突检测。
    ranges.emplace_back(ref.chunkIndex, offset, size, ref.keyIndex);
  }
  // 先按块聚集再按起点排序，使重叠区间可以通过相邻比较发现。
  std::sort(ranges.begin(), ranges.end());
  // 从第二项与前一项配对，零条或一条引用无需比较。
  for (size_t i = 1; i < ranges.size(); ++i) {
    // 取当前区间所属块及起点供重叠判断。
    const auto &[chunk, offset, size, key] = ranges[i];
    // 前一区间的起点和长度决定其排他终点。
    const auto &[prevChunk, prevOffset, prevSize, prevKey] = ranges[i - 1];
    // 同块区间允许首尾相接或四个字段完全相同，其他重叠均为冲突。
    if (chunk == prevChunk && offset < prevOffset + prevSize && ranges[i] != ranges[i - 1]) {
      // 拒绝有歧义的旧引用，避免同一段字节被归给不同条目。
      return makeError(StatusCode::kDataCorruption, "conflicting Pending reference ranges");
    }
  }
  // 缺少发布结果时直接通过，不能据此推断整组未发布或可以回收。
  if (!record.outcome) return Void{};
  // 带发布结果的任务只能来自新块分配。
  if (record.kind != PendingKind::kAllocation) {
    // 旧引用任务附带分配结果属于格式冲突。
    return makeError(StatusCode::kDataCorruption, "RemoveRef cannot carry an Allocation outcome");
  }
  // 以刚核验的块列表长度约束结果中的每块计数。
  return validateAllocationOutcome(*record.outcome, record.chunkUuids.size());
}

/// Compatible serde layout with maintenance array counts bounded before allocation.
/// Missing tail fields keep defaults; unknown tail fields are ignored.
// 按维护记录类型复用兼容解码，先约束顶层数组数量再分配。
template <typename Record>
// 从一份完整的持久化字节串恢复记录，具体业务校验由外层入口执行。
Result<Record> deserializeMaintenanceRecord(std::string_view serialized) {
  // 用借用视图跟踪外层尚未消费的字节。
  serde::In<std::string_view> input(serialized);
  // 按结构长度切出表体，区分表内扩展字段和表外多余数据。
  auto body = input.parseTable();
  // 外层长度无法解析时直接传播错误，不再访问字段。
  RETURN_ON_ERROR(body);
  // 以默认值初始化，旧记录未写出的尾部字段可以保持原值。
  Record record;
  // 按反射字段顺序消费同一个表体游标，任一字段失败都传给遍历结果。
  auto decoded = refl::Helper::iterate<Record>([&](auto field) -> Result<Void> {
    // 表体已耗尽时跳过后续字段，以兼容旧版较短的布局。
    if (body->str().empty()) return Void{};
    // 直接取得目标成员的引用，把解码结果写入本地记录。
    auto &value = record.*field.getter;
    // 顶层向量单独处理，避免按未经约束的持久化计数预留内存。
    if constexpr (is_vector_v<std::decay_t<decltype(value)>>) {
      // 数组元素个数按变长无符号整数编码。
      Varint32 count;
      // 计数本身被截断时立即结束当前字段解析。
      RETURN_ON_ERROR(serde::deserialize(count, *body));
      // 这些数组每项至少占一字节，剩余字节不足时不能按声明数量分配。
      if (count > body->str().size()) {
        // 在预留内存前拒绝明显不可能的数组长度。
        return makeError(StatusCode::kDataCorruption, "maintenance array count exceeds remaining bytes");
      }
      // 计数通过初步筛查后才为目标向量预留空间。
      value.reserve(count);
      // 严格按声明数量读取，元素的实际宽度由各自解码器检查。
      for (uint32_t i = 0; i < count; ++i) {
        // 先在临时对象中恢复单项，避免将半成品加入数组。
        typename std::decay_t<decltype(value)>::value_type item;
        // 任一元素解析失败就停止，不能把截短数组当作成功结果。
        RETURN_ON_ERROR(serde::deserialize(item, *body));
        // 完整解析后转移元素所有权并保留持久化顺序。
        value.push_back(std::move(item));
      }
      // 当前数组已读完，允许反射遍历继续处理下一字段。
      return Void{};
    // 非向量字段沿用通用解码器，包括嵌套的可选发布结果。
    } else {
      // 将字段解码状态直接交给遍历器决定是否继续。
      return serde::deserialize(value, *body);
    }
  });
  // 所有已知字段都成功后才检查外层边界，失败时局部记录随返回释放。
  RETURN_ON_ERROR(decoded);
  // 表体内未知尾字段可以忽略，但外层不应再跟其他字节。
  if (!input.str().empty()) {
    // 拒绝结构之外的残余数据，防止把拼接记录当成一条任务。
    return makeError(StatusCode::kDataCorruption, "unexpected trailing maintenance bytes");
  }
  // 返回已恢复的字段，业务上的引用关系仍待验证。
  return record;
}

// 维护扫描通过此入口把单条任务内容转换为可检查的记录。
inline Result<PendingRecord> deserializePendingRecord(std::string_view serialized) {
  // 先约束数组分配并完成兼容解码，失败时不进入业务校验。
  CHECK_RESULT(record, deserializeMaintenanceRecord<PendingRecord>(serialized));
  // 核对引用下标和发布结果，历史路由是否可用、布局提示是否匹配仍由维护端判断。
  RETURN_ON_ERROR(validatePendingRecord(record));
  // 交还拥有各字段内容的记录，扫描端可释放原始读取缓冲区。
  return record;
}

// ============================================================================
// Request / Response types
// ============================================================================

// 批量写入的一项，键和标签由请求持有，值字节向调用方借用。
struct PutReq {
  // 批次字节限额计入所有重复项，打包时只校验同键最后一项，较早项也收到它的结果。
  std::string key;      // variable-length user key
  // 规划时只检查非空值的指针是否为空，填块或内联编码才复制数据，调用方应保持内容稳定直到批写返回。
  const uint8_t *data;  // pointer to blob data
  // 按字节决定空值、内联或分块路径，零长度允许空指针。
  uint64_t size;        // blob size in bytes
  // 用户标签随索引发布，外部数据打包时还要计入页脚预算。
  std::map<std::string, std::string> tags{};
};

// Status-only response; a PUT losing LWW to a live value succeeds without writing.
// 允许覆盖时，遇到时间相同或更新的存活值会返回成功，关闭分配组时却要把本次外置条目标为未发布。
struct PutRsp {};

// 批量取值以键定位索引，是否只取元数据由批次读取模式决定。
struct GetReq {
  // 与批次表标识一起构成索引地址，空字符串也是有效键。
  std::string key;
};

// 索引不存在或为墓碑时返回空可选值，存活的零字节值仍返回 GetRsp。
struct GetRsp {
  // 保留本次读取所依据的索引版本内容，包含标签和位置。
  KeyRecord meta;
  // 仅承载本次响应自己持有的值，空向量不能单独说明键是否存在。
  std::vector<uint8_t> data;  // empty if metaOnly or readIntoOutputBuffer
  // 这是索引的版本标识，批读缺块后重查一次索引，若仍指向外置数据且 ETag 未变就报告数据损坏。
  storage::ETag etag;
  // 记录完整值的逻辑字节数，只取元数据时也能据此确定输出空间。
  uint64_t logicalSize = 0;
  // The value was read into the buffer attached by PreparedBatchGet::setOutputBuffer instead of `data`.
  // 仅为真时才从附加缓冲区取值，缺块后重查得到的新值可能改由 data 持有。
  bool readIntoOutputBuffer = false;
};

// 删除请求按键发布带批次时间的墓碑，旧数据块由维护路径另行检查。
struct DeleteReq {
  // 与写入使用同一索引地址，使删除与并发写入参与同一时间仲裁。
  std::string key;
};

// 已有记录的时间不早于本次删除时，存活值使删除返回 kStaleVersion，墓碑则使删除成功跳过。
struct DeleteRsp {
  // 仅实际覆盖存活值时为真，新建墓碑、覆盖或跳过已有墓碑均为假。
  bool found = false;  // whether the key existed before deletion
};

}  // namespace hf3fs::blob_kv
