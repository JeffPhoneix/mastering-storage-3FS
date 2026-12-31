#pragma once

// Shared internals of the BlobDirectory implementation files (BlobDirectory.cc, Read.cc,
// Write.cc, Remove.cc) — not part of the public interface.

#include <cstring>
#include <folly/lang/Bits.h>
#include <folly/logging/xlog.h>
#include <limits>
#include <span>
#include <string_view>

#include "client/blobdir/BlobDirectory.h"
#include "common/monitor/Recorder.h"
#include "common/serde/Serde.h"
#include "common/utils/Varint64.h"

namespace hf3fs::blobdir::detail {

/* Operation metrics: one OperationRecorder over every public blob-granular operation —
   blob_dir.op.{total,fails,current,succ_latency,fail_latency}, tagged {instance = the
   operation} with statusCode on fails.
   Recorded at the BlobDirectory interface so every user is covered alike (FUSE, the meta
   GC sweep, tools); FUSE-only rejections and session lifecycle events stay
   under fuse.blob.*. Internal chunk primitives are not recorded — the storage client
   already meters the per-IO layer. */

// 所有目录操作共用一个记录器，定义放在寻址实现中。
monitor::OperationRecorder &opRecorder();  // defined in BlobDirectory.cc

// 为一次对象级操作建立计时作用域，调用方在返回前报告最终状态。
inline monitor::OperationRecorder::Guard recordOp(std::string_view op) {
  // 把操作名复制到实例标签，使统计能区分查属性、读数据和清理等路径。
  return opRecorder().record(monitor::instanceTagSet(std::string(op)));
}

// 为取模选链和按块切片检查布局，返回借用的链下标序列。
inline Result<std::span<const uint32_t>> layoutChains(const meta::Layout &layout) {
  // meta validates layouts at creation (Layout::valid rejects chunkSize/stripeSize 0);
  // this local gate only keeps a corrupt layout from dividing by zero in the callers
  // 空布局无法寻址，条带宽度或块大小为零还会使后续除法失效。
  if (layout.empty() || layout.stripeSize == 0 || layout.chunkSize == 0) {
    // 在构造任何分块请求前将非法布局退给调用方。
    return makeError(StatusCode::kInvalidArg, "blob dir layout is empty or invalid");
  }
  // 连续范围按布局记录的洗牌策略展开，显式列表直接借用，两者都保留重复槽位。
  auto chains = layout.getChainIndexList();
  // 槽数必须等于声明的条带宽度，否则按槽取模与布局不一致。
  if (chains.empty() || chains.size() != layout.stripeSize) {
    // 同时报出声明宽度和实际槽数，阻止按残缺条带路由。
    return makeError(StatusCode::kInvalidArg,
                     fmt::format("blob dir layout is invalid: stripe {} chains {}", layout.stripeSize, chains.size()));
  }
  // 返回视图供当前布局存活期间使用，调用者不应改排槽位。
  return chains;
}

/* BlobIndex — the entire content of an inline index chunk, the commit point.
   A serde-serialized table (protocol constant): the table's length prefix gives
   forward-compatible field extension (older readers skip appended fields, and fields
   missing from older records decode as defaults), the varint keeps small blobs' records
   small, and a record that fails to deserialize is corruption by definition — transport
   and at-rest integrity are the RPC and storage layers' checksums, so the record carries
   no checksum of its own. formatVersion marks incompatible changes only.
   Every field's position and wire type are frozen (new data goes into appended fields), so
   readers can decode a newer record and reject an unsupported version.
   Storage returns the index chunk's etag with point reads and range lists. It holds
   the data UUID in all supported formats and, from format 2 on, the revision sequence. */

// 内联索引的序列化字段按位置兼容，数据身份另取自存储返回的标签。
struct BlobIndex {
  // 对象总字节数用变长整数表示，空对象也会写入索引。
  SERDE_STRUCT_FIELD(blobLength, Varint64(0));
  // The default is the format of records written before this field, not the current one.
  // 老记录缺省为格式零，不能按本客户端支持的最高版本解释。
  SERDE_STRUCT_FIELD(formatVersion, uint8_t(0));
  // Present iff the generation's data does not use the directory's index layout;
  // requires format kBlobFormatDataLayout or later.
  // 记录本代独立的数据布局，使目录后续切换布局不影响旧数据读取。
  SERDE_STRUCT_FIELD(dataLayout, std::optional<meta::Layout>());
  // Unix microseconds of this content version; absent in older records.
  // 内容修改时间按 Unix 微秒保存，零值让读端回退到存储时间。
  SERDE_STRUCT_FIELD(mtimeUs, uint64_t(0));
};

// A data layout must be addressable like the index layout, without progressive stripes.
// 新写入和解码旧记录共用独立数据布局的可寻址性检查。
inline Result<Void> validateDataLayout(const meta::Layout &layout) {
  // 先验证块大小和条带中实际可用的链槽数。
  RETURN_ON_ERROR(layoutChains(layout));
  // 数据选链按固定宽度轮转，无法重现渐进条带的映射。
  if (layout.progressiveStripe()) {
    // 写入端直接收到参数错误，解码端会将其转换成记录损坏。
    return makeError(StatusCode::kInvalidArg, "blob data layout uses progressive stripes");
  }
  // 通过后可以按固定块大小和槽数计算位置。
  return Void{};
}

// The record a current writer commits for a generation of `blobLength` bytes: the lowest
// format version that can express it.
// 为提交或容量预检组装记录，只选择本次字段需要的最低格式。
inline BlobIndex makeIndex(uint64_t blobLength,
                           std::optional<meta::Layout> dataLayout = std::nullopt,
                           uint64_t mtimeUs = 0) {
  // 先取得旧格式也能识别的字段默认值。
  BlobIndex index;
  // 保存逻辑总长度，读者用它裁剪末块和文件尾。
  index.blobLength = Varint64(blobLength);
  // 仅独立数据布局需要格式一，普通提交不产生带序号的格式二。
  index.formatVersion = dataLayout ? BlobDirectory::kBlobFormatDataLayout : BlobDirectory::kBlobFormatBase;
  // 将布局移入记录，空值让后续读取沿用目录索引布局。
  index.dataLayout = std::move(dataLayout);
  // 保留提交传入的时间，容量预检可使用默认零值。
  index.mtimeUs = mtimeUs;
  // 返回结构化记录，供调用方序列化或测量大小。
  return index;
}

// Serialized bytes of `index`. The engine inline cap is the only size bound — the FATAL
// can only fire if BlobIndex grows past what an inline chunk can hold at all.
// 将索引编码为可直接随更新操作发送的内联负载。
inline auto encodeIndex(const BlobIndex &index) {
  // 使用与读端一致的表编码，字段顺序由 BlobIndex 声明决定。
  auto bytes = serde::serializeBytes(index);
  // 超出引擎内联上限属于致命错误，不能截断记录后继续发布。
  XLOGF_IF(FATAL,
           bytes.size() > BlobDirectory::kIndexChunkSize,
           "BUG: blob index record {} bytes exceeds the inline cap {}",
           bytes.size(),
           BlobDirectory::kIndexChunkSize);
  // 将字节容器交给写请求构造方持有。
  return bytes;
}

// 校验点读或列举取得的索引正文，标签留到格式确定后再解析。
inline Result<BlobIndex> decodeIndex(std::string_view bytes) {
  // The decode-side cap is the engine's inline cap: a newer writer's record may carry
  // fields this client does not know and must still decode here (the serde table's
  // length prefix skips them).
  // 空正文不表示空对象，超过内联容量的正文同样不合法。
  if (bytes.empty() || bytes.size() > BlobDirectory::kIndexChunkSize) {
    // 将长度异常报告为损坏，避免上层误判为名称缺失。
    return makeError(StatusCode::kDataCorruption, fmt::format("bad blob index size {}", bytes.size()));
  }
  // 用默认值承接旧表中尚不存在的字段。
  BlobIndex index;
  // 按表长度解析已知字段，允许后续版本追加字段。
  auto result = serde::deserialize(index, bytes);
  // 反序列化失败意味着无法可靠取得长度和布局。
  if (result.hasError()) {
    // 保留解码错误的细节，向读者统一返回数据损坏。
    return makeError(StatusCode::kDataCorruption, fmt::format("bad blob index record: {}", result.error()));
  }
  // 即使表能解析，也要检查当前客户端是否理解该格式。
  if (index.formatVersion > BlobDirectory::kMaxBlobFormatVersion) {
    // 新格式交给支持它的客户端读取，不能当作损坏清理。
    return makeError(StatusCode::kNotSupported,
                     fmt::format("blob index record uses format version {}, this client supports up to {}",
                                 index.formatVersion,
                                 BlobDirectory::kMaxBlobFormatVersion));
  }
  // 格式一和二缺少布局时也能通过解码，读端随后沿用目录布局。
  if (index.dataLayout) {
    // 格式零只能沿用目录布局，出现独立布局说明记录自相矛盾。
    if (index.formatVersion < BlobDirectory::kBlobFormatDataLayout) {
      // 拒绝在两个可能的布局之间猜测数据位置。
      return makeError(
          StatusCode::kDataCorruption,
          fmt::format("blob index record carries a data layout at format version {}", index.formatVersion));
    }
    // 用写入端的固定条带规则复核存储中的布局。
    if (auto valid = validateDataLayout(*index.dataLayout); valid.hasError()) {
      // 这里的错误来自已发布记录，不能归咎于读请求参数。
      return makeError(StatusCode::kDataCorruption, fmt::format("bad blob data layout: {}", valid.error()));
    }
  }
  // 解码通过后才允许按该格式解释标签。
  return index;
}

// Current puts and guarded removals use the 16-byte etag of formats 0/1.
// 普通提交和条件删除都使用 UUID 的原始字节作为标签。
inline storage::ETag generationTag(const Uuid &putUuid) { return putUuid.asString(); }

// 带修订号的标签在固定长度 UUID 后追加八字节序号。
inline constexpr size_t kVersionedETagSize = sizeof(Uuid::data) + sizeof(uint64_t);

// Both supported etag encodings start with the data UUID. Call after checking the size.
// 调用者检查长度后，从两类标签共同的前缀提取数据身份。
inline Uuid etagUuid(const storage::ETag &etag) {
  // 为数据键保留独立副本，避免引用临时响应。
  Uuid uuid;
  // 只拷贝 UUID 部分，序号不进入数据块键。
  std::memcpy(uuid.data, etag.data(), sizeof(uuid.data));
  // 按值交还可用于定位这一代数据的标识。
  return uuid;
}

// Decode the record first: an unsupported newer format fails with kNotSupported before
// its etag is inspected, and the supported version selects the etag encoding. Every
// format >= kBlobFormatVersionedETag carries (UUID, big-endian seq >= 1); older formats
// carry the UUID alone. Any other etag is a broken invariant, never a compatible
// record, hence DFATAL.
// 将同一索引响应中的正文、标签和时间合并为读者固定的属性。
inline Result<BlobDirectory::BlobAttr> decodeBlobAttr(std::string_view bytes,
                                                      const storage::ETag &etag,
                                                      const storage::ChunkId &indexId,
                                                      UtcTime timestamp) {
  // 先解析正文，避免用旧标签规则拒绝尚不支持的新格式。
  auto record = decodeIndex(bytes);
  // 未知格式和损坏记录在读取标签字节前返回。
  RETURN_ON_ERROR(record);
  // 由记录版本决定是否必须携带修订号。
  const bool versioned = record->formatVersion >= BlobDirectory::kBlobFormatVersionedETag;
  // 精确限定标签长度，旧格式也不能接受多余后缀。
  const size_t expected = versioned ? kVersionedETagSize : sizeof(Uuid::data);
  // 长度不符时用索引键定位异常，避免越界读取或丢掉修订号。
  if (etag.size() != expected) {
    auto msg = fmt::format("blob index {} format {} expects {} etag bytes, got {}",
                           indexId,
                           record->formatVersion,
                           expected,
                           etag.size());
    XLOGF(DFATAL, "{}", msg);
    // 无法建立可信的版本身份时拒绝交付属性。
    return makeError(StatusCode::kDataCorruption, std::move(msg));
  }
  // 先用副本时间填充旧记录的回退值，同时取出长度、UUID 和布局。
  BlobDirectory::BlobAttr attr{record->blobLength, etagUuid(etag), timestamp, std::move(record->dataLayout)};
  // 只有非零时间才代表内容版本自己保存的修改时间。
  if (record->mtimeUs != 0) {
    // 转入有符号微秒表示前排除不可表示的值。
    if (record->mtimeUs > uint64_t(std::numeric_limits<int64_t>::max())) {
      // 时间越界按索引损坏处理，避免转换后变成负数。
      return makeError(StatusCode::kDataCorruption,
                       fmt::format("blob index {} mtime out of range: {}", indexId, record->mtimeUs));
    }
    // 持久化时间优先于本次读到的副本时间。
    attr.timestamp = UtcTime::fromMicroseconds(record->mtimeUs);
    // FUSE 合并同版本属性时优先采纳持久化时间，避免副本时间覆盖它。
    attr.hasPersistedMtime = true;
  }
  // 旧格式保留默认序号零，只有新格式读取后八字节。
  if (versioned) {
    // 标签字节未必对齐，按大端解出紧跟 UUID 的序号。
    attr.seq = folly::Endian::big(folly::loadUnaligned<uint64_t>(etag.data() + sizeof(Uuid::data)));
    // 显式编码的零会与旧标签身份混淆，协议禁止该值。
    if (attr.seq == 0) {
      auto msg = fmt::format("blob index {} format {} has a zero etag sequence", indexId, record->formatVersion);
      XLOGF(DFATAL, "{}", msg);
      // 拒绝把非法修订降级为可被普通删除的旧格式。
      return makeError(StatusCode::kDataCorruption, std::move(msg));
    }
  }
  // 点读和目录列举由此得到相同的版本解释。
  return attr;
}

}  // namespace hf3fs::blobdir::detail
