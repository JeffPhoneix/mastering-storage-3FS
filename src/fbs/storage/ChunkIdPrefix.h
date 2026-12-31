#pragma once

#include <cstdint>
#include <optional>
#include <string_view>

namespace hf3fs::storage {

// ============================================================================
// ChunkIdPrefix — the single registry of every chunk id first byte.
//
// The first byte of a chunk id acts as a type/namespace tag on storage targets.
// Every chunk type MUST be registered in HF3FS_CHUNK_ID_PREFIX_TABLE below;
// subsystem-local enums (blob::ChunkType, kvcache KvChunkType, blob_kv
// KeyStoreChunkType) bind to these values with static_asserts at their
// definition sites. Registering two types with the same byte fails to compile
// (duplicated case label in chunkIdPrefixName), so a new type only needs one
// line here to be conflict-checked and to get a display name in admin tools.
//
// Allocated ranges:
//   0x00~0x0F  blob/file namespace (client/storage/blob/Blob.h)
//              0x00 is also the first byte of every plain 3FS file chunk;
//              blob chunk ids share the file chunk id layout. Only Data..EC
//              (0x00~0x03) are blob layout prefixes.
//              0x04 is the blob directory inline index (raw CR, not a blob layout);
//              0x05~0x0F remain unallocated. New blob layout prefixes also require
//              updating Common.cc layout branches that gate on ChunkIdPrefix::EC.
//   0x10~0x1F  KvCache namespace (client/kvcache/KvCacheBlobMeta.h)
//   0x20~0x2F  Blob KV KeyStore namespace (client/blob_kv/BlobKVTypes.h)
//   0x30~0x7F  unallocated, legacy range-query order
//   0x80~0xFF  unallocated, ascending unsigned-byte range-query order
//              (requires the V6 chunk engine and matching storage protocol support)
//
// Note: within the blob namespace, byte[1] is a further sub-namespace tag,
// registered in DataChunkSubtype below.
//
// The display name is what ChunkId::describeVerbose() prints; for the blob and
// KvCache namespaces it is also what ChunkId::fromVerboseString() accepts.
// Display names must be unique too: the switch only guards the byte value against
// duplicates, while a duplicated displayName would compile but make the reverse
// lookup chunkIdPrefixFromName() silently return the first match.
// ============================================================================

// X(name, value, displayName)
// 每行依次给出枚举名、写入块 ID 首字节的数值和文本名称，三处展开共用这份对应关系。
// 普通文件与 Blob 数据共用 0x00，Blob 的元数据、回收记录和纠删码分片依次用 0x01 至 0x03。
// 目录内联索引单用 0x04，即使第二字节与目录数据相同，也不能按 Blob 布局解析。
// KvCache 用 0x10 至 0x13 区分数据、元数据、回收记录与纠删码分片，后面接物理键。
// Blob KV 的 0x20 至 0x23 分别标识元数据、待处理记录、目录记录和候选记录。
// 首字节从 0x80 起采用无符号字节升序，跨链归并查询要求两个边界都落在这一区间。
#define HF3FS_CHUNK_ID_PREFIX_TABLE(X)                        \
  /* 0x00~0x0F: blob/file namespace */                        \
  X(Data, 0x00, "Data") /* also every plain 3FS file chunk */ \
  X(Meta, 0x01, "Meta")                                       \
  X(GC, 0x02, "GC")                                           \
  X(EC, 0x03, "EC")                                           \
  X(BlobDirIndex, 0x04, "BlobDir:Index")                      \
  /* 0x10~0x1F: KvCache namespace */                          \
  X(KvData, 0x10, "Kv:Data")                                  \
  X(KvMeta, 0x11, "Kv:Meta")                                  \
  X(KvGC, 0x12, "Kv:GC")                                      \
  X(KvEC, 0x13, "Kv:EC")                                      \
  /* 0x20~0x2F: Blob KV KeyStore namespace */                 \
  X(BlobKvMeta, 0x20, "BlobKv:Meta")                          \
  X(BlobKvPending, 0x21, "BlobKv:Pending")                    \
  X(BlobKvCatalog, 0x22, "BlobKv:Catalog")                    \
  X(BlobKvCandidate, 0x23, "BlobKv:Candidate")

// 这里的单字节标签属于业务块 ID，引擎另在其前拼接目标的 PrefixId 来隔离存储空间。
enum class ChunkIdPrefix : uint8_t {
// 显式使用表内数值，调整登记顺序不会改变已有块的键。
#define HF3FS_CHUNK_ID_PREFIX_ENUMERATOR(name, value, displayName) name = (value),
  // Blob、KvCache 和 Blob KV 的本地块类型用静态断言核对这些枚举值。
  HF3FS_CHUNK_ID_PREFIX_TABLE(HF3FS_CHUNK_ID_PREFIX_ENUMERATOR)
// 只撤销本次生成枚举的宏，后续名称查询仍需展开原表。
#undef HF3FS_CHUNK_ID_PREFIX_ENUMERATOR
};

// Display name of a registered prefix byte; empty for unregistered bytes.
// The switch doubles as the registry's uniqueness check: a duplicated byte in
// HF3FS_CHUNK_ID_PREFIX_TABLE produces a duplicated case label and fails to compile.
// describeVerbose 用首字节查显示名，单字节的扫描边界也可以标出所属类型。
constexpr std::string_view chunkIdPrefixName(uint8_t prefix) {
  // 以原始字节分派，尚未登记的取值也能进入兜底分支。
  switch (prefix) {
// 每个分支直接返回指向字符串字面量的视图，调用者无需保留输入缓冲区。
#define HF3FS_CHUNK_ID_PREFIX_CASE(name, value, displayName) \
  case (value):                                              \
    return displayName;
    // 所有取值在同一个 switch 中展开，两个类型若占用同一字节就会产生重复的 case。
    HF3FS_CHUNK_ID_PREFIX_TABLE(HF3FS_CHUNK_ID_PREFIX_CASE)
#undef HF3FS_CHUNK_ID_PREFIX_CASE
    // 未知前缀没有可附加到扫描边界的类型说明。
    default:
      // 空视图让 describeVerbose 保留原始表示，避免把未知值解释成数据块。
      return {};
  }
}

// Reverse lookup: display name -> registered prefix byte.
// 文本解析先查全表，typeNameToPrefix 再只放行能构造的 Blob 和 KvCache 布局。
constexpr std::optional<uint8_t> chunkIdPrefixFromName(std::string_view name) {
// 按完整显示名区分大小写，冒号也是 Kv:Data 等名称的一部分。
#define HF3FS_CHUNK_ID_PREFIX_FROM_NAME(name_, value, displayName) \
  if (name == std::string_view(displayName)) return (value);
  // 展开后按表序逐项比较，重名时首个匹配会遮住后面的登记项。
  HF3FS_CHUNK_ID_PREFIX_TABLE(HF3FS_CHUNK_ID_PREFIX_FROM_NAME)
#undef HF3FS_CHUNK_ID_PREFIX_FROM_NAME
  // 未命中用空可选值表示，数值零本身是合法的 Data 前缀。
  return std::nullopt;
}

// ============================================================================
// DataChunkSubtype — registry of byte[1] sub-namespace tags within the blob
// namespace (first byte one of the layout prefixes ChunkIdPrefix::Data..ChunkIdPrefix::EC).
//
// Subsystems share the blob namespace's chain tables and EC/GC lifecycle, and
// byte[1] tells their chunk ids apart. EC/GC derivation only rewrites byte[0]
// (see client/storage/blob/Blob.h getChunkId), so byte[1] stays stable across
// all four derived chunk types of one blob.
//
// Allocated values:
//   0x00  filesystem file chunks — meta::ChunkId's reserved_ byte; its
//         unpack() rejects any other value.
//   0x01  blob directory data (client/blobdir/BlobDirectory.cc); also used
//         under ChunkIdPrefix::BlobDirIndex for its inline index ids.
//   0x02  blob_kv HDD blobs (client/blob_kv/BlobKVTypes.h kHddBlobSubtype)
//   0x03~0xFF  unallocated
// ============================================================================

// X(name, value, displayName)
// 普通文件保留第二字节为零，meta::ChunkId::unpack 会拒绝其他子类型。
// 目录数据与内联索引都用 0x01，Blob KV 的硬盘 Blob 用 0x02，与其独立的键存储前缀分开。
#define HF3FS_DATA_CHUNK_SUBTYPE_TABLE(X) \
  X(File, 0x00, "File")                   \
  X(BlobDir, 0x01, "BlobDir")             \
  X(BlobKv, 0x02, "BlobKv")

// Blob 的 getChunkId 派生其他块时只替换首字节，因此第二字节仍能标识原业务。
enum class DataChunkSubtype : uint8_t {
// 把子类型固定到表中指定的字节，避免枚举顺序影响已保存的 ID。
#define HF3FS_DATA_CHUNK_SUBTYPE_ENUMERATOR(name, value, displayName) name = (value),
  // 文件编码、目录写入校验和 Blob KV 的 ID 构造都引用这里展开的常量。
  HF3FS_DATA_CHUNK_SUBTYPE_TABLE(HF3FS_DATA_CHUNK_SUBTYPE_ENUMERATOR)
// 名称查询会用另一种展开方式，枚举生成宏到此即可撤销。
#undef HF3FS_DATA_CHUNK_SUBTYPE_ENUMERATOR
};

// Display name of a registered subtype byte; empty for unregistered bytes.
// As with chunkIdPrefixName, the switch is the uniqueness check: a duplicated
// byte in HF3FS_DATA_CHUNK_SUBTYPE_TABLE fails to compile.
// 按第二字节查询子类型名，调用者需先辨明块布局并确认该字节存在。
constexpr std::string_view dataChunkSubtypeName(uint8_t subtype) {
  // 只在子类型表内分派，相同数值在首字节表中可以另有含义。
  switch (subtype) {
// 命中后返回表内名称的只读视图，名称存储期与程序相同。
#define HF3FS_DATA_CHUNK_SUBTYPE_CASE(name, value, displayName) \
  case (value):                                                 \
    return displayName;
    // 把子类型展开为同级分支，重复分配第二字节会在编译时暴露。
    HF3FS_DATA_CHUNK_SUBTYPE_TABLE(HF3FS_DATA_CHUNK_SUBTYPE_CASE)
#undef HF3FS_DATA_CHUNK_SUBTYPE_CASE
    // 未登记的子类型不能按普通文件解释。
    default:
      // 返回空名称，让调用者能区分未知值与已登记的 File。
      return {};
  }
}

// The X-macro tables above are expanded at each use site in this header and then
// #undef'd, so a TU that includes this header does not carry stray macro names.
// 正反向查询均已展开，撤销首字节表以免影响包含方的预处理环境。
#undef HF3FS_CHUNK_ID_PREFIX_TABLE
// 子类型表也仅供本头文件生成枚举和名称查询。
#undef HF3FS_DATA_CHUNK_SUBTYPE_TABLE

}  // namespace hf3fs::storage
