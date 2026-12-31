#pragma once

#include <cstdint>
#include <cstring>
#include <map>
#include <string>
#include <vector>

#include "common/utils/Result.h"

namespace hf3fs::blob_kv {

// ============================================================================
// ChunkFooter — self-describing TailRecord at the end of each packed HDD chunk
//
// Parquet-style footer layout:
//
//   [data records ...][zero gap][footer body][body_len u32][body_crc32 u32][flags u64][version u16][magic 8B]
//                                                                                     ↑ end of the chunk
//                                                                                       (actual Blob length)
//
// Chunks are padded to their planned length: the TailRecord ends exactly at
// that boundary, and the gap between the data region and the footer
// body is zero-filled by the writer. The committed length equals the plan's size,
// so the reader contract (fetch the last min(committed_len, footer_reserved)
// bytes, parse backwards) is unchanged.
//
// The last 10 bytes ([version u16][magic 8B]) are the immutable anchor:
// readers first verify the magic, then read `version` to decide how to parse
// everything before it. This lets the trailer layout itself evolve — a
// version field inside the body could not protect trailer changes, since the
// body can only be located by parsing the trailer first.
//
// FOOTER body wire format (version 1):
//   [prefix_len:2][prefix:prefix_len][create_ts_us:8][key_count:4]
//   for each entry:
//     [key_len:2][key][offset:8][size:8][crc32:4][flags:1]
//     [part_index:2][part_count:2]   (only if flags & kMultiPart)
//     [tag_count:2] then per tag: [tk_len:2][tk][tv_len:2][tv]
//
// `create_ts_us` is the physical materialization time for diagnostics and
// association with PendingRecord. It is not a business version: only the
// current KeyRecord determines whether a member is referenced.
//
// Per-entry `flags` bit0 (kMultiPart) marks an entry that is one part of a
// value spanning multiple chunks; part_index/part_count then give its position
// (keeps a large object's HDD chunks self-describing).
// For the common single-part entry the flag byte is the only cost. Remaining
// flag bits are reserved and must be zero (readers reject unknown bits).
// `crc32` covers this entry's physical bytes; whole-value CRC and logical part
// ordering live in KeyRecord.
//
// Trailer `flags` (u64, distinct from the per-entry flags — 64 bits so we
// never run out of reserved room; the footer budget easily absorbs it): bit0
// kTailReserved is RESERVED, never written today (a future in-chunk append back
// pointer). No PUT conflict policy is persisted in Footer or PendingRecord.
// With immutable sealed chunks every chunk
// is written once and sealed; readers reject unknown/reserved bits. Any further
// trailer-layout change goes through the `version` anchor, not reserved fields.
//
// Reader contract: read the last min(committed_len, footer_reserved) bytes,
// verify the tail magic, then parse backwards. The writer budgets
// body + trailer <= footer_reserved, so a footer_reserved-sized first read
// always yields the whole record, clamped to the committed length for small chunks.
// ============================================================================

/// TailRecord trailer flag bits (u64 on wire). Unknown bits are rejected by
/// the reader.
// 整条尾记录使用独立的 64 位标志，当前版本只接受全零。
enum TailRecordFlags : uint64_t {
  // 0x01 kTailReserved — RESERVED, not implemented. Earmarked for a future
  // in-chunk append back pointer (a prev_tail_end u64 in the body pointing at
  // the previous TailRecord in the same chunk). Writers never set it today.
  //
  // Footer describes immutable physical membership, never a replayable PUT.
  // 此位仅预留给后续格式，现有解码器遇到它也会拒绝整条记录。
  kTailReserved = 0x01,
};

/// FooterEntry flag bits. Unknown bits are rejected by the reader.
// 每个物理条目单独携带一字节标志，决定标签前是否还有分片信息。
enum FooterEntryFlags : uint8_t {
  // 置位时必须紧跟两个 16 位字段，分别表示片号和总片数。
  kMultiPart = 0x01,  // entry is one part of a value spanning multiple chunks
  // Remaining bits are reserved. Compaction preserves original LWW timestamps
  // in KeyRecord, not in per-entry Footer fields.
};

// 描述一个键在本块中的物理范围，是否仍被引用要另查当前 KeyRecord。
struct FooterEntry {
  // 保留完整用户键供维护路径查找索引，同一块内不能重复。
  std::string key;                            // variable-length user key
  // 相对块起点的字节偏移，维护时结合块尾起点核对范围。
  uint64_t offset;                            // byte offset within chunk data region
  // 仅计本条目的数据字节，不含标签、填充和尾记录。
  uint64_t size;                              // data length
  // 校验本块中的这段数据，尾记录正文另有独立校验值。
  uint32_t crc32 = 0;                         // CRC32C of the data (this part's bytes for multi-part)
  // 从零开始的逻辑片号，未编码分片字段时沿用零。
  uint16_t partIndex = 0;                     // 0-based part position (multi-part only)
  // 总片数为一时省略分片字段，零和越界片号会使序列化失败。
  uint16_t partCount = 1;                     // total parts; 1 = single-part (no part info on wire)
  // 标签随条目写入尾部，按映射的键序编码，不占用数据区。
  std::map<std::string, std::string> tags{};  // user tags stored with the physical entry

  // 片数大于一才为额外四字节计费并写入分片标志。
  bool isMultiPart() const { return partCount > 1; }
};

// 封装单块的物理目录，供打包器写入和维护任务从已提交末端解析。
struct ChunkFooter {
  // 写入前和解析后均按完整键查重，重复时返回数据损坏。
  Result<Void> validateUniqueKeys() const;
  /// 8-byte magic at the very end of the chunk.
  // 末端固定八字节用于确认读取窗口对齐到块尾。
  static constexpr char MAGIC[8] = {'3', 'F', 'S', '-', 'B', 'K', 'V', 'T'};
  /// TailRecord format version, stored in the trailer next to the magic.
  // 版本紧邻魔数，先确定版本才能解释之前的定长字段。
  static constexpr uint16_t VERSION = 1;
  /// Trailer: body_len(4) + body_crc32(4) + flags(8) + version(2) + magic(8).
  // 定长尾段共 26 字节，正文长度不含这部分。
  static constexpr size_t TRAILER_SIZE = 4 + 4 + 8 + 2 + 8;
  // 键长按字节计，写入两字节长度字段前必须能完整表示。
  static constexpr size_t MAX_KEY_LEN = UINT16_MAX;    // key_len is encoded as uint16
  // 每条记录的标签对数量单独受两字节计数限制。
  static constexpr size_t MAX_TAG_COUNT = UINT16_MAX;  // tag_count is encoded as uint16
  // 整块物理目录的条目数由四字节计数限定。
  static constexpr size_t MAX_KEY_COUNT = UINT32_MAX;  // key_count is encoded as uint32

  // 配置和维护入口先核对块大小与尾部预留量的基本关系。
  static Result<Void> validateBudget(uint64_t chunkSize, uint64_t footerReserved) {
    // 预留区至少能容纳定长尾段，同时要为数据区留出空间。
    if (footerReserved < TRAILER_SIZE || footerReserved >= chunkSize) {
      // 拒绝不满足边界的配置，并报告两个字节预算。
      return makeError(StatusCode::kInvalidArg,
                       fmt::format("footer_reserved ({}) must be >= trailer size ({}) and < chunk_size ({})",
                                   footerReserved,
                                   TRAILER_SIZE,
                                   chunkSize));
    }
    // 此处只检查基础边界，实际正文和条目能否装下还要由打包计划核算。
    return Void{};
  }

  /// Wire size of one tag pair: tk_len(2) + tk + tv_len(2) + tv.
  // 标签名和值各带两字节长度，按实际字节数计入预算。
  static constexpr size_t tagWireSize(size_t keyLen, size_t valueLen) { return 2 + keyLen + 2 + valueLen; }

  /// Wire size of an entry's tags block: tag_count(2) + each tag pair.
  // 汇总单个条目的标签开销，供计划和最终编码共用。
  static size_t tagsWireSize(const std::map<std::string, std::string> &tags) {
    // 即使没有标签也要编码零个标签的计数。
    size_t total = 2;
    // 每个键值对都按独立的变长字段计算。
    for (auto &[k, v] : tags) {
      // 把两份长度前缀和内容一起计入，避免低估块尾空间。
      total += tagWireSize(k.size(), v.size());
    }
    // 返回包含计数的完整标签区长度。
    return total;
  }

  /// Wire size of one serialized entry:
  /// key_len(2) + key + offset(8) + size(8) + crc32(4) + flags(1)
  /// [+ part_index(2) + part_count(2) if multi-part] + tags block.
  // 用键长、已含计数的标签区大小和分片状态估算单个成员的字节数。
  static constexpr size_t entryWireSize(size_t keyLen, size_t tagsWireBytes, bool multiPart) {
    // 片号和总片数只在多片时出现，标志字节则始终存在。
    return 2 + keyLen + 8 + 8 + 4 + 1 + (multiPart ? /*part_index*/ 2 + /*part_count*/ 2 : 0) + tagsWireBytes;
  }

  /// Wire size of the body excluding entries:
  /// prefix_len(2) + prefix + create_ts_us(8) + key_count(4).
  // 每块只计一次表前缀、物化时间和成员计数，定长尾段另计。
  static constexpr size_t bodyFixedWireSize(size_t prefixLen) { return 2 + prefixLen + 8 + 4; }

  // 记录解析出的版本，序列化时固定写当前 VERSION。
  uint16_t version = VERSION;
  // 打包器写入表 UUID 原始字节，维护方据此核对表归属。
  std::string tablePrefix;         // Raw table UUID16 bytes; v1 retains the length prefix.
  // 物化时间以微秒计，不能据此断定该键当前仍指向本块。
  uint64_t createTimestampUs = 0;  // Pack materialization time; foreground PUT uses its LWW time.
  // 打包器按物理偏移写入条目，footerDirectory 按偏移排序，只有从零连续排列才保留位图所需的边界。
  std::vector<FooterEntry> entries;

  /// Total wire size (body + trailer) when serialized.
  // 返回完整尾记录的字节数，打包器从计划块长中扣除此值确定写入位置。
  size_t wireSize() const;

  /// Serialize body + trailer into dst. Returns total bytes written (== wireSize()).
  /// Returns error if it does not fit in capacity or an entry exceeds a wire-format limit.
  // 打包器传入精确尾长，字段校验失败时 dst 可能已被部分改写，整块不能提交。
  Result<size_t> serializeInto(uint8_t *dst, size_t capacity) const;

  /// Parse a TailRecord whose trailer ends exactly at data+len (i.e. the buffer
  /// tail is the chunk's committed end). Verifies magic, trailer flags (must be
  /// contains only supported bits) and the body CRC32C, then parses backwards
  /// from the trailer.
  /// Error codes:
  ///   kInvalidArg     — body_len says the body starts before `data` (caller
  ///                     read fewer tail bytes than the record requires). This
  ///                     is NOT corruption: the caller should retry with a
  ///                     larger buffer (at least body_len + TRAILER_SIZE bytes).
  ///   kDataCorruption — magic mismatch, CRC failure, unknown flags/version,
  ///                     or body parse failure. Data is genuinely corrupt.
  // 窗口须止于已提交末端，不足 26 字节报损坏，尾段合法但声明的正文放不下才返回 kInvalidArg。
  static Result<ChunkFooter> deserializeFromTail(const uint8_t *data, size_t len);
};

}  // namespace hf3fs::blob_kv
