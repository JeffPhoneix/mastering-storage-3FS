#include "client/blob_kv/ChunkFooter.h"

#include <cassert>
#include <folly/String.h>
#include <folly/container/F14Set.h>

#include "common/utils/Crc32c.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "common/utils/coding.h"

namespace hf3fs::blob_kv {

// 按实际字段重算尾记录长度，供打包器与计划值交叉检查。
size_t ChunkFooter::wireSize() const {
  // 先计入块级字段，表前缀使用实际字节数。
  size_t body = bodyFixedWireSize(tablePrefix.size());
  // 每个物理成员贡献一段独立的变长目录项。
  for (auto &entry : entries) {
    // 标签和分片状态都会改变本项占用，必须与编码分支一致。
    body += entryWireSize(entry.key.size(), tagsWireSize(entry.tags), entry.isMultiPart());
  }
  // 再加定长尾段，数据区后的补零不属于尾记录。
  return body + TRAILER_SIZE;
}

// 打包器已定位好尾记录起点，此处只向给定窗口编码。
Result<size_t> ChunkFooter::serializeInto(uint8_t *dst, size_t capacity) const {
  // 写任何字节前拒绝重复键，避免同块同键对应多个目录位置。
  RETURN_ON_ERROR(validateUniqueKeys());
  // 用与计划相同的尺寸公式计算完整写入需求。
  const size_t total = wireSize();
  // 正文和尾段必须同时装下，不能只截取能写入的部分。
  if (total > capacity) {
    // 将所需与可用长度返回给打包器，此时尚未改动目标区。
    return makeError(StatusCode::kInvalidArg,
                     fmt::format("TailRecord wire size {} exceeds buffer capacity {}", total, capacity));
  }

  // 直接使用 RDMA 缓冲区中的尾部窗口，供定宽编码函数按字节写入。
  char *out = reinterpret_cast<char *>(dst);
  // 游标以 dst 为原点，后续按实际编码宽度向前移动。
  size_t pos = 0;

  // ── body ──
  // PackEngine 传入 16 字节表 UUID，此处直接缩窄前缀长度，不另查两字节上限。
  EncodeFixed16(out + pos, static_cast<uint16_t>(tablePrefix.size()));
  pos += 2;
  // 按长度复制原始表标识，保留内部零字节。
  std::memcpy(out + pos, tablePrefix.data(), tablePrefix.size());
  pos += tablePrefix.size();

  // 前台 batchPut 在规划前已固定批次时间，等待缓冲和实际写盘都不会更新此值。
  EncodeFixed64(out + pos, createTimestampUs);
  pos += 8;

  // 在缩窄成四字节以前检查条目数。
  if (entries.size() > MAX_KEY_COUNT) [[unlikely]] {
    // 此时头部已有部分内容，失败后调用方须放弃这次打包结果。
    return makeError(StatusCode::kInvalidArg,
                     fmt::format("footer key count {} exceeds {}", entries.size(), MAX_KEY_COUNT));
  }
  // 解码器据此确定要顺序读取多少个成员。
  EncodeFixed32(out + pos, static_cast<uint32_t>(entries.size()));
  pos += 4;

  // 保持计划中的条目顺序，避免改变目录下标的含义。
  for (auto &entry : entries) {
    // 键长超出两字节范围会使后续偏移字段错位。
    if (entry.key.size() > MAX_KEY_LEN) [[unlikely]] {
      // 直接退回参数错误，不能截断键后继续编码。
      return makeError(StatusCode::kInvalidArg,
                       fmt::format("footer entry key length {} exceeds {}", entry.key.size(), MAX_KEY_LEN));
    }
    // 先写键的字节数，以支持包含零字节的键。
    EncodeFixed16(out + pos, static_cast<uint16_t>(entry.key.size()));
    pos += 2;
    // 紧接长度写键本身，不附带字符串终止符。
    std::memcpy(out + pos, entry.key.data(), entry.key.size());
    pos += entry.key.size();
    // 保存从物理块起点算起的数据位置。
    EncodeFixed64(out + pos, entry.offset);
    pos += 8;
    // 保存本片实际长度，跨块对象不能在这里填整值长度。
    EncodeFixed64(out + pos, entry.size);
    pos += 8;
    // 写入数据段的 CRC32C，后面的正文校验只保护目录。
    EncodeFixed32(out + pos, entry.crc32);
    pos += 4;

    // Per-entry flags byte, plus part_index/part_count only when multi-part.
    // 根据总片数决定标志和附加字段，需与 wireSize 保持一致。
    const bool multiPart = entry.isMultiPart();
    // 即使省略片号也要检查单片只能是第零片。
    if (entry.partCount == 0 || entry.partIndex >= entry.partCount) [[unlikely]] {
      // 无效分片关系无法供维护方还原，终止本次编码。
      return makeError(
          StatusCode::kInvalidArg,
          fmt::format("footer entry invalid part info: index={} count={}", entry.partIndex, entry.partCount));
    }
    // 无分片扩展时显式写零，让读取方直接进入标签区。
    out[pos++] = multiPart ? static_cast<char>(FooterEntryFlags::kMultiPart) : 0;
    // 多片条目才占用下面的四字节。
    if (multiPart) {
      // 先记当前片在逻辑值中的位置。
      EncodeFixed16(out + pos, entry.partIndex);
      pos += 2;
      // 再记总片数，读取时用于验证片号上界。
      EncodeFixed16(out + pos, entry.partCount);
      pos += 2;
    }

    // 标签对数量必须能无损写入两字节计数。
    if (entry.tags.size() > MAX_TAG_COUNT) [[unlikely]] {
      // 超限时拒绝整个尾记录，避免遗漏部分标签。
      return makeError(StatusCode::kInvalidArg,
                       fmt::format("footer entry tag count {} exceeds {}", entry.tags.size(), MAX_TAG_COUNT));
    }
    // 零个标签也要写计数，使下一条目的起点可确定。
    EncodeFixed16(out + pos, static_cast<uint16_t>(entry.tags.size()));
    pos += 2;
    // 按映射顺序逐对写入标签名和值。
    for (auto &[tk, tv] : entry.tags) {
      // 两个长度分别编码，任一超限都不能写入该对。
      if (tk.size() > UINT16_MAX || tv.size() > UINT16_MAX) [[unlikely]] {
        // 返回实际长度供调用方定位超限字段。
        return makeError(StatusCode::kInvalidArg,
                         fmt::format("footer entry tag too long: key {}B / value {}B", tk.size(), tv.size()));
      }
      // 以两字节长度标明标签名的结束位置。
      EncodeFixed16(out + pos, static_cast<uint16_t>(tk.size()));
      pos += 2;
      // 按原始字节复制名称，随后紧接值长度。
      std::memcpy(out + pos, tk.data(), tk.size());
      pos += tk.size();
      // 值可以为空，仍保留其独立的长度字段。
      EncodeFixed16(out + pos, static_cast<uint16_t>(tv.size()));
      pos += 2;
      // 写完值后游标指向下一对标签或下一条目。
      std::memcpy(out + pos, tv.data(), tv.size());
      pos += tv.size();
    }
  }

  // 在写尾段前固定正文边界，后续长度和校验共用此范围。
  const size_t bodyLen = pos;

  // ── trailer: body_len(4) + body_crc32(4) + flags(8) + version(2) + magic(8) ──
  // 尾段开头存四字节正文长度，供读取方从末端反推起点。
  EncodeFixed32(out + pos, static_cast<uint32_t>(bodyLen));
  pos += 4;
  // 校验从 dst 到正文末端的字节，排除前置填充和尾段自身。
  EncodeFixed32(out + pos, crc32c::checksum(dst, bodyLen));
  pos += 4;
  // 保留位全部清零，当前读取方会拒绝任一非零位。
  EncodeFixed64(out + pos, 0);  // trailer flags: none set today (kTailReserved unused)
  pos += 8;
  // 写编码器支持的常量版本，避免沿用对象中其他版本值。
  EncodeFixed16(out + pos, VERSION);
  pos += 2;
  // PackEngine::finalizeChunk 从计划块长减去精确尾长选定 dst，使魔数恰好落在块末端。
  std::memcpy(out + pos, MAGIC, sizeof(MAGIC));
  pos += sizeof(MAGIC);

  // 调试时核对游标与事先计算的长度，发现尺寸公式与布局偏差。
  assert(pos == total);
  // 返回内存中已写入的字节数，后续仍需提交块写入。
  return pos;
}

// 先从窗口末端定位并验证尾段，再顺序解码受校验保护的正文。
Result<ChunkFooter> ChunkFooter::deserializeFromTail(const uint8_t *data, size_t len) {
  // 窗口连固定尾段都放不下，无法安全使用反向偏移。
  if (len < TRAILER_SIZE) {
    // 该分支归为损坏，与已有完整尾段但正文不足的错误不同。
    return makeError(StatusCode::kDataCorruption,
                     fmt::format("buffer size {} smaller than TailRecord trailer {}", len, TRAILER_SIZE));
  }

  // 借用输入字节供定宽解码，返回的键和标签会自行持有内容。
  const char *src = reinterpret_cast<const char *>(data);

  // ── trailer (parse backwards from the end) ──
  // 魔数必须位于最后八字节，不在数据区内搜索相似内容。
  const size_t magicPos = len - sizeof(MAGIC);
  // 逐字节比较固定标识，先确认末端锚点。
  if (std::memcmp(src + magicPos, MAGIC, sizeof(MAGIC)) != 0) {
    // 锚点不符时不再信任前面的版本和长度。
    return makeError(StatusCode::kDataCorruption, "TailRecord magic mismatch");
  }
  // 从魔数前两字节读取格式版本。
  const uint16_t version = DecodeFixed16(src + magicPos - 2);
  // 只有已知版本才能套用下方的尾段偏移。
  if (version != VERSION) {
    // 未支持的布局按损坏返回，不尝试猜测正文结构。
    return makeError(StatusCode::kDataCorruption,
                     fmt::format("unsupported TailRecord version {}, expected {}", version, VERSION));
  }
  // 按当前版本取出紧邻版本号的整块标志。
  const uint64_t trailerFlags = DecodeFixed64(src + magicPos - 2 - 8);
  // 当前没有可用扩展，连预留位也必须为零。
  if (trailerFlags != 0) {
    // 报告无法解释的位值，停止使用该目录。
    return makeError(StatusCode::kDataCorruption,
                     fmt::format("TailRecord has unknown trailer flags 0x{:x}", trailerFlags));
  }
  // 尾段起点同时是正文的排他上界。
  const size_t trailerStart = len - TRAILER_SIZE;
  // 首个四字节指定需要从尾段向前回退多远。
  const uint32_t bodyLen = DecodeFixed32(src + trailerStart);
  // 紧随长度的是预期正文校验值。
  const uint32_t bodyCrc = DecodeFixed32(src + trailerStart + 4);

  // 先比较可用字节数，防止反推起点时无符号下溢。
  if (bodyLen > trailerStart) {
    // The footer body is larger than the buffer we were given (caller read too
    // few tail bytes). This is NOT data corruption — it means footer_reserved
    // is smaller than the actual footer wire size. Use kInvalidArg so callers
    // can distinguish "buffer too short, need retry with larger read" from
    // genuine corruption (kDataCorruption).
    // batchReadFooters 只对采用布局提示且单项报错的块重新探长一次，重读仍受 footerReserved 限制。
    return makeError(
        StatusCode::kInvalidArg,
        fmt::format("TailRecord body_len {} exceeds bytes available before trailer {} (buffer too short, need {})",
                    bodyLen,
                    trailerStart,
                    bodyLen + TRAILER_SIZE));
  }
  // 跳过窗口前方可能读到的数据或补零，仅定位声明的正文。
  const size_t bodyStart = trailerStart - bodyLen;
  // 解析任何变长字段前，先对完整正文重算 CRC32C。
  if (crc32c::checksum(data + bodyStart, bodyLen) != bodyCrc) {
    // 正文与尾段记录不符，不能继续使用其中的计数或位置。
    return makeError(StatusCode::kDataCorruption, "TailRecord body crc32 mismatch");
  }

  // ── body ──
  // 反向定位结束，从首个正文字段开始正向消费。
  size_t pos = bodyStart;
  // 所有变长字段均不得侵入定长尾段。
  const size_t bodyEnd = trailerStart;
  // 每次按最新游标检查接下来的 n 字节是否仍在正文内。
  auto need = [&](size_t n) { return pos + n <= bodyEnd; };

  // 先在局部对象内组装，任何错误都不交出部分目录。
  ChunkFooter footer;
  // 保存已经通过兼容性检查的版本。
  footer.version = version;
  // 至少要有两字节才能取得表前缀长度。
  if (!need(2)) [[unlikely]] {
    // 正文头截断时不能继续寻找成员计数。
    return makeError(StatusCode::kDataCorruption, "footer body truncated at header");
  }
  // 读出前缀字节数，表身份由维护方另行核对。
  uint16_t prefixLen = DecodeFixed16(src + pos);
  pos += 2;
  // 一次检查前缀及其后的时间和计数，覆盖接下来三次读取。
  if (!need(prefixLen + 8 + 4)) [[unlikely]] {
    // 缺少任一块级字段就无法定位第一条记录。
    return makeError(StatusCode::kDataCorruption, "footer body truncated at tablePrefix");
  }
  // 复制表前缀，使返回对象不依赖本轮读取缓冲区。
  footer.tablePrefix.assign(src + pos, prefixLen);
  pos += prefixLen;

  // 压实指定 retireUnreferencedAfter 时用此时间核对块龄，零值或晚于本轮开始时间都不达标。
  footer.createTimestampUs = DecodeFixed64(src + pos);
  pos += 8;

  // 取得声明的成员数量，分配内存前还需结合剩余长度验证。
  uint32_t keyCount = DecodeFixed32(src + pos);
  pos += 4;
  // Bound persisted counts before allocation, even when the body CRC is valid.
  // 空键、单片且仅含零标签计数时给出单项字节下界。
  constexpr size_t minEntrySize = entryWireSize(0, /*tagsWireBytes=*/2, /*multiPart=*/false);
  // 即使全部按最短布局也放不下，说明计数与正文矛盾。
  if (keyCount > (bodyEnd - pos) / minEntrySize) [[unlikely]] {
    // 在申请条目数组之前拒绝不可能的数量。
    return makeError(StatusCode::kDataCorruption, "footer key count exceeds remaining body capacity");
  }
  // 以通过容量核对的计数预留空间，后续逐项填充。
  footer.entries.reserve(keyCount);

  // 严格读取声明数量的条目，字段不足即拒绝整个目录。
  for (uint32_t i = 0; i < keyCount; i++) {
    // 每轮从两字节键长开始，不能沿用上个条目的长度。
    if (!need(2)) [[unlikely]] {
      // 前面变长条目消耗的空间可能使剩余字节连键长都放不下。
      return makeError(StatusCode::kDataCorruption, "footer body truncated at entry");
    }
    // 默认片号为零、总片数为一，无扩展时直接保留。
    FooterEntry entry;
    // 取出键长后再检查键及定长数据描述是否完整。
    uint16_t keyLen = DecodeFixed16(src + pos);
    pos += 2;
    // 同时覆盖键、偏移、长度、校验值和一字节标志。
    if (!need(keyLen + 8 + 8 + 4 + 1)) [[unlikely]] {
      // 基本字段越过正文末端，停止解析当前块。
      return makeError(StatusCode::kDataCorruption, "footer entry exceeds body bounds");
    }
    // 按声明长度持有键副本，供末尾查重和维护查表。
    entry.key.assign(src + pos, keyLen);
    pos += keyLen;
    // 这里只解码物理偏移，数据范围由 footerDirectory 等调用方检查。
    entry.offset = DecodeFixed64(src + pos);
    pos += 8;
    // 读取本片字节数，后续可与偏移一起定位数据。
    entry.size = DecodeFixed64(src + pos);
    pos += 8;
    // 恢复数据校验值，此处并未读取或验证实际载荷。
    entry.crc32 = DecodeFixed32(src + pos);
    pos += 4;

    // 以无符号字节检查每个标志位，避免符号扩展。
    const uint8_t entryFlags = static_cast<uint8_t>(src[pos]);
    pos += 1;
    // 除分片位外的任何位都可能意味着未知布局。
    if (entryFlags & ~static_cast<uint8_t>(FooterEntryFlags::kMultiPart)) [[unlikely]] {
      // 无法确定扩展长度时拒绝条目，防止把扩展误读为标签。
      return makeError(StatusCode::kDataCorruption, fmt::format("footer entry has unknown flags 0x{:x}", entryFlags));
    }
    // 只有置位才读取片号和片数，否则紧接标签计数。
    if (entryFlags & FooterEntryFlags::kMultiPart) {
      // 两个两字节字段必须同时存在。
      if (!need(2 + 2)) [[unlikely]] {
        // 拒绝只有部分分片描述的目录。
        return makeError(StatusCode::kDataCorruption, "footer entry truncated at part info");
      }
      // 先还原从零开始的逻辑片号。
      entry.partIndex = DecodeFixed16(src + pos);
      pos += 2;
      // 再取得其所属逻辑值的总片数。
      entry.partCount = DecodeFixed16(src + pos);
      pos += 2;
      // 显式分片要求至少两片，且当前片号严格小于总数。
      if (entry.partCount <= 1 || entry.partIndex >= entry.partCount) [[unlikely]] {
        // 不接受与标志冲突或无法定位的分片信息。
        return makeError(
            StatusCode::kDataCorruption,
            fmt::format("footer entry invalid part info: index={} count={}", entry.partIndex, entry.partCount));
      }
    }

    // 即使无标签，正文也必须容纳两字节计数。
    if (!need(2)) [[unlikely]] {
      // 缺失计数时无法判定下一条目起点。
      return makeError(StatusCode::kDataCorruption, "footer entry truncated at tag count");
    }
    // 标签计数仅作用于当前成员。
    uint16_t tagCount = DecodeFixed16(src + pos);
    pos += 2;
    // 逐对消费声明的标签，游标跨轮累进。
    for (uint16_t t = 0; t < tagCount; t++) {
      // 每对标签都要先取得名称长度。
      if (!need(2)) [[unlikely]] {
        // 连名称长度都缺失时报告标签截断。
        return makeError(StatusCode::kDataCorruption, "footer entry tag truncated");
      }
      // 读取当前名称的原始字节数。
      uint16_t tkLen = DecodeFixed16(src + pos);
      pos += 2;
      // 校验名称时一并确保后面的值长度可读。
      if (!need(tkLen + 2)) [[unlikely]] {
        // 拒绝名称或值长度跨越正文边界的记录。
        return makeError(StatusCode::kDataCorruption, "footer entry tag key exceeds body bounds");
      }
      // 将名称复制到临时字符串，待值验证后移入映射。
      std::string tk(src + pos, tkLen);
      pos += tkLen;
      // 取得值长度，零长度也允许进入映射。
      uint16_t tvLen = DecodeFixed16(src + pos);
      pos += 2;
      // 最后检查值本身仍在正文范围内。
      if (!need(tvLen)) [[unlikely]] {
        // 拒绝截断值，避免把尾段内容当成标签。
        return makeError(StatusCode::kDataCorruption, "footer entry tag value exceeds body bounds");
      }
      // 插入时复制值，若名称重复，映射保留首次插入的值。
      entry.tags.emplace(std::move(tk), std::string(src + pos, tvLen));
      pos += tvLen;
    }

    // 只有分片和所有标签均解析完成才按原序加入目录。
    footer.entries.push_back(std::move(entry));
  }

  // 声明的条目应恰好耗尽正文，前置补零不在此范围内。
  if (pos != bodyEnd) {
    // 多余字节意味着计数或布局不匹配，不能静默忽略。
    return makeError(StatusCode::kDataCorruption,
                     fmt::format("footer body has {} trailing bytes after last entry", bodyEnd - pos));
  }

  // 最后核对同块键唯一性，错误直接传给尾部读取方。
  RETURN_ON_ERROR(footer.validateUniqueKeys());
  // 目录已脱离读缓冲，footerDirectory 还要核对表归属、非空成员和数据区间是否重叠。
  return footer;
}

// 检查单块内的键是否唯一，分片序号不参与区分。
Result<Void> ChunkFooter::validateUniqueKeys() const {
  // 零项或单项必然无重复，省去集合分配。
  if (entries.size() < 2) return Void{};
  // 只借用条目中的键字节，集合在目录被修改前已销毁。
  folly::F14FastSet<std::string_view> keys;
  // 按本块条目数预留查重空间。
  keys.reserve(entries.size());
  // 每轮把当前键与本块已见键比较。
  for (const auto &entry : entries) {
    // 插入失败表示此前已有完全相同的键。
    if (!keys.insert(entry.key).second) [[unlikely]] {
      // 将重复键按十六进制报告，二进制键也能定位。
      return makeError(StatusCode::kDataCorruption,
                       fmt::format("duplicate key in Footer: key_hex={}", folly::hexlify(entry.key)));
    }
  }
  // 所有键仅出现一次，调用方可继续编码或交出目录。
  return Void{};
}

}  // namespace hf3fs::blob_kv
