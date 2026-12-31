#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "client/blob_kv/BlobKVConfig.h"
#include "client/blob_kv/BlobKVTypes.h"
#include "client/blob_kv/ChunkFooter.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/Uuid.h"

namespace hf3fs::blob_kv {

// 按物理块数和全组条目数估算关闭后的分配记录上界，规划时据此限制组大小。
/// Upper bound on the serialized size of a writer's Allocation PendingRecord with `chunks` chunks and `entries`
/// entries, closed. Route ids, the struct lengths and the varints are counted at their maximum width.
size_t allocationRecordMaxSize(size_t chunks, size_t entries);

// 数据复制后记录实际块内位置和校验值，供尾记录与键索引共用。
/// Intermediate struct before packing.
struct PackEntry {
  // 对应原请求槽位，取回键和标签时不能用块内序号代替。
  size_t reqIndex;         // index into the original PutReq span
  // 相对目标块起点的字节偏移，与源值的切片偏移分开。
  uint64_t offset;         // byte offset within data region of the chunk
  // 本条有效字节数，排除补零区和尾记录。
  uint64_t size;           // data length
  // 对目标缓冲中的这段数据计算的校验值。
  uint32_t crc32c;         // CRC32C of the data
  // 从零开始的分片序号，用于恢复逻辑拼接次序。
  uint16_t partIndex = 0;  // 0-based part position (large-object dedicated chunk only)
  // 单段默认为一，多段时尾记录另存序号和总数。
  uint16_t partCount = 1;  // total parts; 1 = single-part (packed / whole value)

  // 将所属块标识和实际区间转换为持久化位置。
  Location buildLocation(const Uuid &chunkUuid) const;

  // 调用方提供标签、块路由及创建时间，单段校验值可直接作为整值校验。
  /// Build a complete KeyRecord only for a packed/single-location value.
  /// Multipart records require group-level location ordering and CRC combine.
  KeyRecord buildSingleLocationKeyRecord(const Uuid &chunkUuid,
                                         const std::map<std::string, std::string> &tags,
                                         flat::ChainTableId chunkChainTableId,
                                         flat::ChainTableVersion chunkChainTableVersion,
                                         uint64_t createTimestampUs) const;
};

// 已完成封装的物理块，交给写操作后仍需检查存储回执。
/// Final Packed request, with entry and packed payload.
struct PackedChunk {
  // 与分配记录及键位置中引用的块标识一致。
  Uuid chunkUuid;                  // UUIDv4 identifier
  // 持有注册缓冲，写入时只发送封装长度覆盖的前缀。
  net::RDMABuf buf;                // RDMA-registered buffer (data + zero gap + TailRecord footer)
  // 按块内偏移排列，写成功后用于生成发布记录。
  std::vector<PackEntry> entries;  // per-key position info
  // 下一条数据的写入位置，最终等于所有条目的有效长度之和。
  uint64_t usedDataBytes;          // actual data bytes (excluding gap + footer)
  // 数据、间隙及尾记录合计的字节数，可小于缓冲容量。
  uint64_t chunkSize;              // sealed Blob length captured in PhysicalChunkPlan.chunkSize
};

// 批量写按原下标回填拒绝原因，压实重打包遇到拒绝则终止本次窗口规划。
/// A request rejected during planning with a per-request terminal error
/// (e.g. oversized value, key too long for the footer).
struct PackReject {
  // 用原始下标将错误写回批量结果。
  size_t reqIndex;  // index into the input PutReq span
  // 保存具体拒绝原因，打开单键写入器时直接返回。
  Status status;    // terminal error for this request
};

// 描述从原请求取哪一段，实际块内位置在填充时确定。
/// One logical value slice placed into a physical chunk.
struct PlannedEntry {
  // 索引调用方提供的请求数组，同一值的分片共用此下标。
  size_t reqIndex;
  // 相对输入数据指针的字节偏移，流式刷出时需换算到当前暂存区。
  uint64_t valueOffset;
  // 本段复制长度，最后一片可小于块数据容量。
  uint64_t size;
  // 逻辑值内的分片编号，首片承担已发布键的计数。
  uint16_t partIndex = 0;
  // 每片都带完整片数，单段无需额外的分片字段。
  uint16_t partCount = 1;
};

// 固定一个物理块的布局，跨轮执行时无需重新划分请求。
/// Plan for one physical chunk, in data-region order.
/// Layout parameters are captured from config at plan time — fillChunk and
/// downstream writers consume them from the plan, never re-reading config,
/// so one batch always uses one consistent layout.
struct PhysicalChunkPlan {
  // 规划时生成初值，写入前可由放置策略重新分配。
  Uuid chunkUuid;
  // 顺序决定数据布局和尾记录条目顺序。
  std::vector<PlannedEntry> entries{};
  // 计划复制的有效字节总量，供填充后复核。
  uint64_t dataBytes = 0;
  // 预计尾记录的实际编码长度，包含尾部固定字段。
  uint64_t footerBytes = 0;
  // 计划发送的物理长度，尾记录必须在此边界结束。
  uint64_t chunkSize = 0;
};

// 组形态决定物理写成功后按几个逻辑键发布。
enum class WriteGroupShape : uint8_t {
  // 一块可容纳多个完整值，每个键独立仲裁。
  kPacked,
  // 一个值独占多块，全部写成后只发布一条键记录。
  kMultipart,
};

// 将键仲裁结果转换为维护端可使用的引用结论。
/// What a PUT did with one request's value, as the closure of its Allocation records it.
enum class Publication : uint8_t {
  // 无法确定键写是否生效，整组暂不关闭。
  kUncertain,  // The KeyRecord write may have committed or not: the group stays unclosed.
  // 本次键记录已写入，计入发布量。
  kPublished,  // The KeyRecord write committed.
  // No KeyRecord references the value now or later: never dispatched, or every attempt failed its condition. A
  // commit replaced before its retry could recognize it also lands here.
  // 当前及以后都不会再由本次写入引用，可标入未发布位图。
  kUnpublished,
};

// 将物理写入和后续发布关联到同一条分配记录。
/// One physical write / publication group. Packed groups contain one physical
/// chunk with M independent keys; multipart groups contain N physical chunks
/// that publish one logical key only after every part succeeds.
struct WriteGroupPlan {
  // 指示按块内各项还是按整组分片构造键记录。
  WriteGroupShape shape;
  // 与表标识一起定位 SSD 分配记录，区别于数据块标识。
  Uuid pendingGroupId;
  // 合包组只有一块，分片组按逻辑值顺序保存全部块。
  std::vector<PhysicalChunkPlan> chunks;

  // 以给定时间和路由登记所有计划块，尚不声明任何块已写成。
  /// Build the persisted discovery record for this physical write group.
  PendingRecord buildPendingRecord(uint64_t createTimestampUs,
                                   flat::ChainTableId chunkChainTableId,
                                   flat::ChainTableVersion chunkChainTableVersion) const;

  // 要求校验值与分片一一同序，按实际片长合并并保留整值标签。
  /// Build the published multipart KeyRecord from per-part CRC32Cs in plan (`partIndex`) order.
  KeyRecord buildMultipartKeyRecord(std::span<const uint32_t> partCrcs,
                                    const std::map<std::string, std::string> &tags,
                                    flat::ChainTableId chunkChainTableId,
                                    flat::ChainTableVersion chunkChainTableVersion,
                                    uint64_t createTimestampUs) const;

  // 按原请求下标读取发布状态，任一项不确定则无关闭结果，长度明细受条数限制。
  /// The closure of this group's Allocation, with `publication` indexed by request; nullopt while any of its
  /// requests is uncertain. Entries are numbered in plan order, which is the Footer's offset order; entryLengths is
  /// filled when the group has at most maxEntryLengths entries.
  std::optional<AllocationOutcome> buildOutcome(std::span<const Publication> publication,
                                                uint32_t maxEntryLengths) const;
};

// 批量规划一次完成去重与分流，调用方按原始槽位收集各路径的结果。
/// Complete pack plan for a batch. planPack is the single classification
/// authority: only the last occurrence of a key is planned; earlier duplicates
/// are listed in superseded so the caller can copy the last occurrence's result.
/// Each surviving request ends up in exactly one of three buckets.
///   - writeGroups:   packed and multipart physical write groups (HDD).
///   - inlineIndices: SSD-only writes (empty values and inline values) — no
///                    physical HDD chunk; the caller publishes them directly to KeyStore.
///   - rejected:      genuine terminal per-request errors (bad key, oversize
///                    value, tags that don't fit the footer). NOT used for
///                    zero/inline/large values. All buckets are known before buffers.
///
/// Physical chunks are immutable after planning and can be flattened into
/// buffer-sized jobs without re-planning between rounds. Write-group boundaries
/// remain explicit so packed M-key publication and multipart N-part atomicity
/// cannot be confused.
struct PackPlan {
  // 需要先登记分配记录再写 HDD 的组，合包组优先。
  std::vector<WriteGroupPlan> writeGroups;
  // 空值和内联值的原下标，直接在 SSD 发布。
  std::vector<size_t> inlineIndices;                  // SSD-only writes (empty values + inline values)
  // 每个键只校验最后一次请求，拒绝原因也只记在该位置。
  std::vector<PackReject> rejected;                   // genuine terminal errors (never zero/inline/large)
  // 从较早的重复项指向最后一项，批量结束时复制其成功或失败。
  std::vector<std::pair<size_t, size_t>> superseded;  // Earlier request index -> last occurrence of the same key.
};

// 将无需读取载荷的规划与持有注册缓冲的填充分开，允许分轮执行同一计划。
/// PackEngine packs a batch of PutReqs into chunks, in two phases:
///   1. planPack — pure planning: validates requests and assigns them to
///      chunks, accounting for both data region and footer budgets. No
///      buffer, no memcpy, no CRC.
///   2. fillChunk — execution: fills one planned chunk into an RDMA buffer
///      (memcpy + CRC32C + zero gap + TailRecord footer at the chunk tail).
/// Chunks are padded to their sealed plan length; the footer ends at that boundary
/// and the gap between data and footer is zero-filled.
/// Budget: dataBytes <= chunk_size - footer_reserved, and TailRecord wire
/// size <= footer_reserved. Small plans use actual Footer size, not the reserved budget.
class PackEngine {
 public:
  // 借用表配置，调用方需保证配置比打包器存活更久。
  explicit PackEngine(const TableConfig &config);

  // 按输入顺序向当前块追加完整值，自适应开关只改变封装长度，不改变切片步长或分组。
  /// Pure planning and classification: assign every request to exactly one of
  /// PackPlan's three buckets (writeGroups / inlineIndices / rejected), following
  /// `config_.max_inline_meta_chunk_size()` for inline routing.
  PackPlan planPack(Uuid table, std::span<const PutReq> reqs, bool adaptiveChunkSize) const;

  // 用数据和实际尾长选取物理长度，关闭自适应时使用表配置的整块长度。
  /// Sealed Blob length for one packed chunk: chunk_size without adaptive sizing, otherwise the
  /// smallest 64KiB power-of-two class holding the data and actual Footer, capped at chunk_size.
  uint64_t sealedChunkSize(uint64_t dataBytes, uint64_t footerBytes, bool adaptiveChunkSize) const;

  // 调用方须保证请求下标有效且源区间可读，流式刷出可用暂存区替换原数据源并同步调整源偏移。
  /// Fill one planned chunk into an RDMA buffer: copy data, compute per-entry
  /// CRC32C, zero the gap, serialize the TailRecord footer at the chunk tail.
  /// The UUID and layout come from the immutable physical plan.
  /// @param reqs  The same request span that was passed to planPack.
  /// @param batchTimestampUs  Pack materialization time; foreground PUT uses its LWW timestamp.
  Result<PackedChunk> fillChunk(Uuid table,
                                std::span<const PutReq> reqs,
                                const PhysicalChunkPlan &plan,
                                uint64_t batchTimestampUs,
                                net::RDMABuf buf) const;

 private:
  // 从实际条目重建尾记录，布局与计划不符则拒绝提交该块。
  /// Zero the gap and serialize the TailRecord footer at the tail of the
  /// chunk buffer (ends exactly at chunkSize).
  /// @param reqs  Same span as fillChunk — source of per-entry tags.
  static Result<Void> finalizeChunk(PackedChunk &chunk,
                                    Uuid table,
                                    std::span<const PutReq> reqs,
                                    const PhysicalChunkPlan &plan,
                                    uint64_t batchTimestampUs);

  // 结合单值上限、内联预算、数据容量与尾部开销判断请求是否可存。
  /// Per-request validation for planPack — the single authority for
  /// PackPlan::rejected terminal errors. Returns Status::OK when the request is
  /// storable (zero-size / packed / large), else the terminal error.
  /// planPack runs this for every request in a first pass, then packs the
  /// valid ones with only debug asserts for the invariants it guarantees.
  Status validateRequestForPacking(const PutReq &req,
                                   uint64_t chunkDataCapacity,
                                   uint64_t maxValueSize,
                                   size_t footerBase,
                                   uint64_t footerBudget,
                                   uint32_t maxInlineMetaChunkBytes) const;

  // 规划阶段从表配置读取布局和元数据大小限制。
  const TableConfig &config_;
};

}  // namespace hf3fs::blob_kv
