#include "client/blob_kv/PackEngine.h"

#include <algorithm>
#include <bit>
#include <cassert>
#include <cstring>
#include <folly/container/F14Map.h>

#include "client/blob_kv/Metrics.h"
#include "common/serde/Serde.h"
#include "common/utils/Crc32c.h"
#include "common/utils/StatusCode.h"

namespace hf3fs::blob_kv {

namespace {

// An empty map means every key is unique; only duplicate batches need index lookups.
// 为批内同名键保留最后一次请求的位置，唯一键批次用空表表示。
folly::F14FastMap<std::string_view, size_t> lastOccurrencesIfDuplicates(std::span<const PutReq> reqs) {
  // 键视图借用请求字符串，只在规划期间查找。
  folly::F14FastMap<std::string_view, size_t> lastOccurrence;
  // 不足两项无需比较，直接走无重复路径。
  if (reqs.size() < 2) return lastOccurrence;
  // 两项时一次比较即可判断是否需要索引。
  if (reqs.size() == 2) {
    // 同名时下标一覆盖下标零，包括稍后校验失败的情况。
    if (reqs[0].key == reqs[1].key) lastOccurrence.emplace(reqs[1].key, 1);
    // 不同名时返回空表，第二遍无需逐项查找。
    return lastOccurrence;
  }
  // 按所有键都不同的规模预留槽位。
  lastOccurrence.reserve(reqs.size());
  // 从前向后覆盖下标，最终每个键只指向末次出现。
  for (size_t i = 0; i < reqs.size(); ++i) lastOccurrence[reqs[i].key] = i;
  // 键数等于请求数时清空索引，通知调用方跳过去重分支。
  if (lastOccurrence.size() == reqs.size()) lastOccurrence.clear();
  // 存在重复时连唯一键也保留，调用方可对任一键直接取下标。
  return lastOccurrence;
}

}  // namespace

// 同时计入初始布局和关闭时追加的结果，防止能创建却放不下关闭记录。
size_t allocationRecordMaxSize(size_t chunks, size_t entries) {
  // 每字节携带七位有效数据，三十二位变长数最多占五字节。
  constexpr size_t kMaxVarint32Bytes = 5;
  // 发布字节总量按六十四位变长数的最大宽度预算。
  constexpr size_t kMaxVarint64Bytes = 10;
  // Kind, check mode, timestamp, two route varints and struct length. Keys/refs are empty.
  // 先计入记录种类、检查模式、时间、两项路由和结构长度。
  constexpr size_t kFixed = sizeof(PendingKind) + sizeof(PendingCheckMode) + sizeof(uint64_t) + 3 * kMaxVarint32Bytes;
  // The closure adds the outcome: presence, struct length, the three arrays with their counts, and the two sums.
  // entryLengths is written only for groups of at most kMaxAllocationEntryLengths entries.
  // 关闭结果还需容纳每块条数、可选长度明细、未发布位图和汇总值。
  const size_t outcome = 1 + kMaxVarint32Bytes + 3 * kMaxVarint32Bytes + chunks * sizeof(uint32_t) +
                         // 长度明细按允许写入的最大条数封顶，超限组实际会省略整列。
                         std::min<size_t>(entries, kMaxAllocationEntryLengths) * sizeof(uint32_t) +
                         // 每六十四项占一个位图字，尾部不足一字也要计入。
                         (entries + 63) / 64 * sizeof(uint64_t) + kMaxVarint32Bytes + kMaxVarint64Bytes;
  // 每块贡献带长度的标识和两项变长布局长度。
  return kFixed + outcome + chunks * (sizeof(Uuid) + varint32WireSize(sizeof(Uuid)) + 2 * kMaxVarint32Bytes) +
         // 补计三组按块排列的数组长度，以及空键表和空引用表的计数。
         3 * varint32WireSize(chunks) + 2 * varint32WireSize(0);
}

// 保存调用方的配置引用，规划时据此计算各项预算。
PackEngine::PackEngine(const TableConfig &config)
    : config_(config) {}

// 把已复制数据的块内区间编码成读路径使用的位置。
Location PackEntry::buildLocation(const Uuid &chunkUuid) const {
  return Location{
      // 复制二进制标识，避免返回的位置依赖传入对象的生命周期。
      .chunkUuid = std::string(chunkUuid.asStringView()),
      // 起点相对块首，合包时后续键通常有非零偏移。
      .offset = Varint64(offset),
      // 只取该键的有效字节，读时无需返回间隙或尾部。
      .size = Varint64(size),
  };
}

// 为合包块内的一个完整值生成可单独仲裁的索引。
KeyRecord PackEntry::buildSingleLocationKeyRecord(const Uuid &chunkUuid,
                                                  const std::map<std::string, std::string> &tags,
                                                  flat::ChainTableId chunkChainTableId,
                                                  flat::ChainTableVersion chunkChainTableVersion,
                                                  uint64_t createTimestampUs) const {
  // 分片不能在这里单独发布，否则读者只能拿到部分值。
  assert(partIndex == 0 && partCount == 1);
  // 从空记录开始填充唯一的 HDD 位置。
  KeyRecord record;
  // 将所属块和本条区间绑定，供读取时定位。
  record.locations.push_back(buildLocation(chunkUuid));
  // 单段覆盖整个值，直接沿用填充时的校验值。
  record.crc32 = crc32c;
  // 复制原请求标签，使元数据查询无需读取块尾。
  record.tags = tags;
  // 保存数据所在链表编号，区别于存放索引的 SSD 链表。
  record.chunkChainTableId = static_cast<uint32_t>(chunkChainTableId);
  // 同时记录该链表版本，保留写入时的路由信息。
  record.chunkChainTableVersion = static_cast<uint32_t>(chunkChainTableVersion);
  // 使用调用方提供的微秒时间，与发布仲裁时间一致。
  record.createTimestampUs = createTimestampUs;
  // 交由批量写路径序列化，此时键还未发布。
  return record;
}

// 生成整组的分配记录，创建与关闭复用相同的块布局。
PendingRecord WriteGroupPlan::buildPendingRecord(uint64_t createTimestampUs,
                                                 flat::ChainTableId chunkChainTableId,
                                                 flat::ChainTableVersion chunkChainTableVersion) const {
  // 默认种类为分配记录，键和引用提示保持为空。
  PendingRecord pending;
  // 维护端可从已写成块的尾部枚举键，是否仍引用该块要另查键记录。
  pending.checkMode = PendingCheckMode::kAllKeys;
  // 创建时间是维护端判断记录年龄的起点，关闭时沿用原值。
  pending.createTimestampUs = createTimestampUs;
  // 填入该组 HDD 数据的链表编号。
  pending.chunkChainTableId = static_cast<uint32_t>(chunkChainTableId);
  // 配套保存链表版本，便于维护端核对块路由。
  pending.chunkChainTableVersion = static_cast<uint32_t>(chunkChainTableVersion);
  // 以下三列按同一块数预留，索引必须始终对齐。
  pending.chunkUuids.reserve(chunks.size());
  pending.blobLengths.reserve(chunks.size());
  pending.footerLengths.reserve(chunks.size());
  // 按计划顺序登记全部块，包含尚未派发的分片。
  for (const auto &chunk : chunks) {
    // 复制最终分配的块标识，后续可由此构造数据块地址。
    pending.chunkUuids.emplace_back(chunk.chunkUuid.asStringView());
    // 计划封装长度包含补零和尾记录，可用于定位块尾，不能证明对应块已存在。
    pending.blobLengths.emplace_back(chunk.chunkSize);
    // 保存尾记录实际长度，避免把整个预留区当作尾记录。
    pending.footerLengths.emplace_back(chunk.footerBytes);
  }
  // 此时尚无发布结论，关闭方另行附加结果。
  return pending;
}

// 在所有分片均写成后合成唯一的键记录，读者据此顺序拼接。
KeyRecord WriteGroupPlan::buildMultipartKeyRecord(std::span<const uint32_t> partCrcs,
                                                  const std::map<std::string, std::string> &tags,
                                                  flat::ChainTableId chunkChainTableId,
                                                  flat::ChainTableVersion chunkChainTableVersion,
                                                  uint64_t createTimestampUs) const {
  // 合包块中的多个条目属于不同键，不能使用此合并路径。
  assert(shape == WriteGroupShape::kMultipart);
  // 每块都须对应一个校验值，且至少要有首片。
  assert(!chunks.empty() && partCrcs.size() == chunks.size());
  // 所有位置共用同一份标签、路由及创建时间。
  KeyRecord record;
  // 每片独占一块，位置数与物理块数相同。
  record.locations.reserve(chunks.size());
  // 保存已遍历前缀的校验值，由首片初始化。
  uint32_t valueCrc = 0;
  // 按逻辑片序遍历，不能按存储请求返回次序合并。
  for (size_t i = 0; i < chunks.size(); ++i) {
    // 取与当前校验值同下标的块布局。
    const auto &chunk = chunks[i];
    // 每轮追加一个区间，位置顺序就是读取时的拼接顺序。
    record.locations.push_back(Location{
        // 位置引用已登记在分配记录中的块。
        .chunkUuid = std::string(chunk.chunkUuid.asStringView()),
        // 独占块从首字节开始存放本片。
        .offset = Varint64(0),
        // 尾片按实际数据长度读取，排除补零区。
        .size = Varint64(chunk.dataBytes),
    });
    // 首片直接取值，后续按新片字节数合并，无需重读先前数据。
    valueCrc = i == 0 ? partCrcs[0] : crc32c::combine(valueCrc, partCrcs[i], chunk.dataBytes);
  }
  // 写入覆盖整值的校验值，供读端校验拼接结果。
  record.crc32 = valueCrc;
  // 所有分片只发布一次逻辑键标签。
  record.tags = tags;
  // 记录整组共用的块链表编号及版本。
  record.chunkChainTableId = static_cast<uint32_t>(chunkChainTableId);
  record.chunkChainTableVersion = static_cast<uint32_t>(chunkChainTableVersion);
  // 流式写入传入提交时间，可晚于各片的封装时间。
  record.createTimestampUs = createTimestampUs;
  // 交还完整索引，由调用方执行条件写入。
  return record;
}

// 将按请求存放的发布结论展开为按物理条目编号的关闭结果。
std::optional<AllocationOutcome> WriteGroupPlan::buildOutcome(std::span<const Publication> publication,
                                                              uint32_t maxEntryLengths) const {
  // 统计的是全组切片数，一个多片键会贡献多个条目。
  uint64_t entries = 0;
  // 先累加各块条目数，以确定长度明细和位图的规模。
  for (const auto &chunk : chunks) entries += chunk.entries.size();
  // 只有所有请求结论都确定时才返回这份结果。
  AllocationOutcome outcome;
  // 为每一块保留条数，维护端据此还原组内编号区间。
  outcome.entryCounts.reserve(chunks.size());
  // 超过调用方上限时整组省略长度明细，维护端可另读块尾。
  const bool withLengths = entries <= maxEntryLengths;
  // 仅在确实要写入各项长度时预留空间。
  if (withLengths) outcome.entryLengths.reserve(entries);
  // 初始各位为零，遇到未发布项再按全组序号置位。
  std::vector<uint64_t> unpublished((entries + 63) / 64, 0);
  // 全部发布时可省略整个位图。
  bool anyUnpublished = false;
  // 按逻辑键统计，不能把同一值的每片都计为新键。
  uint32_t publishedKeys = 0;
  // 按有效字节汇总，排除封装开销。
  uint64_t publishedBytes = 0;
  // 条目序号跨块连续递增，切换块时不归零。
  uint64_t entry = 0;
  // 按分配记录的块顺序逐块展开。
  for (const auto &chunk : chunks) {
    // 记录本块占用的连续位数。
    outcome.entryCounts.push_back(static_cast<uint32_t>(chunk.entries.size()));
    // 块内顺序与尾记录中的偏移顺序一致。
    for (const auto &planned : chunk.entries) {
      // 同一请求的所有片共用一个发布结论。
      switch (publication[planned.reqIndex]) {
        // 键写可能已生效，不能把该项当作可回收数据。
        case Publication::kUncertain:
          // 放弃整份关闭结果，留待维护端检查实际引用。
          return std::nullopt;
        // 确定没有后续引用时才标记未发布。
        case Publication::kUnpublished:
          // 以组内序号定位六十四位字，再从低位起设置对应位。
          unpublished[entry / 64] |= uint64_t(1) << (entry % 64);
          // 要求最终结果携带位图，保留本次标记。
          anyUnpublished = true;
          break;
        // 已发布项保留零位并参与逻辑用量统计。
        case Publication::kPublished:
          // 每片都按实际长度累加，末片未用的空间不计入发布量。
          publishedBytes += planned.size;
          // 只有首片增加键数，单段值的默认编号也为零。
          if (planned.partIndex == 0) ++publishedKeys;  // A multipart key counts once.
          break;
      }
      // 若启用明细，已发布和未发布项都要占位以保持下标一致。
      if (withLengths) outcome.entryLengths.push_back(static_cast<uint32_t>(planned.size));
      // 推进到下一个物理条目，不能按请求下标跳转。
      ++entry;
    }
  }
  // 至少有一项未发布才转移位图，空数组表示全部发布。
  if (anyUnpublished) outcome.unpublishedBitmap = std::move(unpublished);
  // 多片值按首片统计一个键，位图若存在则每片各占一位。
  outcome.publishedKeys = publishedKeys;
  // 保存所有已发布片的有效字节和。
  outcome.publishedBytes = publishedBytes;
  // 返回可附加到分配记录的结果，仍需条件写成功才算关闭。
  return outcome;
}

// 按表设置和本块实际占用选取最终写入长度。
uint64_t PackEngine::sealedChunkSize(uint64_t dataBytes, uint64_t footerBytes, bool adaptiveChunkSize) const {
  // 表配置的块长也是自适应模式的上限。
  const uint64_t chunkSize = config_.chunk_size();
  // 关闭自适应时，小值同样使用整块布局。
  if (!adaptiveChunkSize) return chunkSize;
  // Preserve the configured maximum, including smaller/non-power-of-two legacy test layouts.
  // 从至少六十四 KiB 向上取二次幂，再截到配置上限。
  return std::min(chunkSize, std::bit_ceil(std::max(uint64_t(64_KB), dataBytes + footerBytes)));
}

namespace {

// 估算非空值能否与无位置索引一起存入 SSD 元数据块。
bool fitsInlineMetaChunk(const PutReq &req, uint32_t maxInlineMetaChunkBytes) {
  // 禁用内联、空值或仅数据就超预算时不再做减法。
  if (maxInlineMetaChunkBytes == 0 || req.size == 0 || req.size > maxInlineMetaChunkBytes) {
    // 空值由调用者单独分流，其他情况继续判断 HDD 布局。
    return false;
  }
  // 剩余空间须覆盖含标签的键记录编码上界。
  return keyRecordMaxSerdeSize(req.tags, /*numLocations=*/0) <= maxInlineMetaChunkBytes - req.size;
}

}  // namespace

// 对有效表上的整批请求先去重校验，再划分物理组，全程不解引用载荷。
PackPlan PackEngine::planPack(Uuid table, std::span<const PutReq> reqs, bool adaptiveChunkSize) const {
  // 表标识由入口校验，此处调试断言复核调用前提。
  assert(validateTableId(table));

  // Layout parameters are read from config exactly once, here at plan time,
  // and stamped into every PhysicalChunkPlan. All downstream consumers (fillChunk,
  // writeHddChunks) take them from the plan/packed artifact.
  //
  // Footer budget: the TailRecord (body + trailer) must fit in footer_reserved
  // so that a reader fetching the last footer_reserved bytes always gets the
  // complete record in one tail read. Chunks are padded to their sealed length:
  // the footer sits at the very tail and the gap between data and footer is
  // zero-filled at fill time.
  // 单块数据容量已经扣除尾部预留，作为切片步长。
  const uint64_t chunkDataCapacity = config_.chunkDataCapacity();
  // 在区分内联和分片前，先取得整值的字节上限。
  const uint64_t maxValueSize = config_.max_value_size();
  // 尾部预算独立于数据容量，标签过多也可能触发换块。
  const uint64_t footerBudget = config_.footer_reserved();
  // 零预算禁用非空内联，空值仍直接走键存储。
  const uint32_t effectiveInlineBudget = config_.max_inline_meta_chunk_size();
  // 每块先扣除表标识等固定字段及尾部定位信息所占的预算。
  const size_t footerBase = ChunkFooter::bodyFixedWireSize(kTableIdSize) + ChunkFooter::TRAILER_SIZE;
  // 本批各类块共用调用方选择的尺寸策略。
  const auto sealedLength = [&](uint64_t dataBytes, uint64_t footerBytes) -> uint64_t {
    // 传入实际尾长，避免把全部保留区计入小块占用。
    return sealedChunkSize(dataBytes, footerBytes, adaptiveChunkSize);
  };

  // 结果分别保存物理组、内联项、错误和重复映射。
  PackPlan plan;
  // 此处去重只影响后续规划，batchPut 在此之前已将同键的每次输入都计入整批字节预算。
  const auto lastOccurrence = lastOccurrencesIfDuplicates(reqs);

  // ── Pass 1: validation. This is the single authority for the zero/inline/large/
  // normal split's terminal errors: every request that cannot be stored (bad
  // key, oversize value, tags that don't fit the footer, serde ceilings) is
  // reported here as a per-request `rejected`. Empty, inline, and large values are
  // valid and are NOT rejected — they route to dedicated paths in pass 2.
  // 此掩码同时跳过被覆盖项和非法项，只有后者进入错误列表。
  std::vector<bool> rejected(reqs.size(), false);
  // 按原序列检查各槽位，为第二遍保留稳定下标。
  for (size_t i = 0; i < reqs.size(); i++) {
    // 空索引说明键全都唯一，省去逐项查询。
    if (!lastOccurrence.empty()) {
      // 取出同名键最后一次出现的位置。
      const size_t last = lastOccurrence.at(reqs[i].key);
      // 较早的值不会单独写入，也不参与有效性判断。
      if (i != last) {
        // 记录结果复制方向，批量提交后由末项回填早先槽位。
        plan.superseded.emplace_back(i, last);
        // 阻止第二遍给被覆盖项分配空间。
        rejected[i] = true;
        // 即使较早值非法，也只看最后一次请求的结果。
        continue;
      }
    }
    // 用本批数据、尾部及内联预算校验胜出的请求。
    auto status = validateRequestForPacking(reqs[i],
                                            chunkDataCapacity,
                                            maxValueSize,
                                            footerBase,
                                            footerBudget,
                                            effectiveInlineBudget);
    // 单项无法存储时其余请求仍可继续。
    if (!status.isOK()) {
      // 连同原始下标交回错误，避免执行阶段再次判断。
      plan.rejected.push_back(PackReject{i, std::move(status)});
      // 第二遍只给通过校验的项分配布局。
      rejected[i] = true;
    }
  }

  // ── Pass 2: classification + first-fit packing of the valid requests.
  // Validation above guaranteed the invariants the packing arithmetic relies
  // on (entry fits a fresh chunk, part counts in range), so those are debug
  // asserts rather than runtime checks.
  // 只维护一个尚未封口的合包块，内联和分片项不占用它。
  PhysicalChunkPlan current;
  // 首条数据从块首开始。
  current.dataBytes = 0;
  // 空块也要为尾记录的固定部分留出空间。
  size_t footerUsed = footerBase;

  // 当前块容纳不下新值或遍历结束时，冻结已有布局。
  auto sealCurrent = [&]() {
    // 没有数据就不生成空的 HDD 写任务。
    if (!current.entries.empty()) {
      // 固定实际尾长，供填充时与编码结果核对。
      current.footerBytes = footerUsed;
      // 先确定物理长度，分配记录与实际发送共用该值。
      current.chunkSize = sealedLength(current.dataBytes, footerUsed);
      // 先生成块标识，后续放置阶段可按链分布替换。
      current.chunkUuid = Uuid::random();
      // 一块合包数据对应一条分配记录。
      WriteGroupPlan group{
          // 此形态允许块内各键独立发布。
          .shape = WriteGroupShape::kPacked,
          // 组标识单独生成，用于定位待关闭的记录。
          .pendingGroupId = Uuid::random(),
      };
      // 移交当前块及其全部条目，避免复制布局数组。
      group.chunks.push_back(std::move(current));
      // 将完整组加入执行计划，稍后再调整调度顺序。
      plan.writeGroups.push_back(std::move(group));
      // 新块从空条目表开始，不能沿用已移交的布局。
      current = PhysicalChunkPlan{};
      // 重置数据区游标，新块的首项偏移为零。
      current.dataBytes = 0;
      // 新块只继承固定开销，不沿用上一块的标签费用。
      footerUsed = footerBase;
    }
  };

  // 再按原下标遍历，保留有效小值的相对顺序。
  for (size_t i = 0; i < reqs.size(); i++) {
    // 已拒绝或已有末次结果来源的项都不再分配。
    if (rejected[i]) continue;
    // 借用当前请求以计算长度和尾记录开销。
    const auto &req = reqs[i];

    // 空值或能连索引一同内联的值无需 HDD 空间。
    if (req.size == 0 || fitsInlineMetaChunk(req, effectiveInlineBudget)) {
      // 仅保留下标，发布时才从原请求取值。
      plan.inlineIndices.push_back(i);
      // 保留当前合包块，允许后续小值继续填入。
      continue;
    }
    // 超出单块数据容量的值单独建组，不能与其他键共用块。
    if (req.size > chunkDataCapacity) {
      // 按容量向上取整，先减一避免加法上溢。
      const uint64_t partCount64 = 1 + (req.size - 1) / chunkDataCapacity;
      // 第一遍已确认总片数可用十六位表示。
      const auto partCount = static_cast<uint16_t>(partCount64);
      // 为此键的全部物理块建立一份共同的发布计划。
      WriteGroupPlan group{
          // 只有所有片都写成才允许构造键索引。
          .shape = WriteGroupShape::kMultipart,
          // 多片共用同一个分配记录标识。
          .pendingGroupId = Uuid::random(),
      };
      // 每片独占一个块，预留与片数相同的槽位。
      group.chunks.reserve(partCount);
      // 各片重复存键和标签，尾部还要容纳片序与总数。
      const size_t entryFooterBytes =
          ChunkFooter::entryWireSize(req.key.size(), ChunkFooter::tagsWireSize(req.tags), /*multiPart=*/true);
      // 复核第一遍已保证单个分片的尾记录可容纳。
      assert(footerBase <= footerBudget && entryFooterBytes <= footerBudget - footerBase);
      // 从首片到末片顺序生成，后续按此顺序组合校验值。
      for (uint16_t partIndex = 0; partIndex < partCount; ++partIndex) {
        // 从整值起点按数据容量跨过前面的满片。
        const uint64_t valueOffset = static_cast<uint64_t>(partIndex) * chunkDataCapacity;
        // 末片只取剩余字节，整除时仍为满片。
        const uint64_t partSize = std::min(chunkDataCapacity, req.size - valueOffset);
        // 每片独立确定封装长度，尾片可能使用更小的块。
        PhysicalChunkPlan chunk{
            // 先给此片分配独立标识，放置阶段可重新指定。
            .chunkUuid = Uuid::random(),
            // 本块只有一条数据，有效字节数就是片长。
            .dataBytes = partSize,
            // 每块都包含固定尾部和一条分片描述。
            .footerBytes = footerBase + entryFooterBytes,
            // 尺寸选择同时覆盖本片数据和完整尾记录。
            .chunkSize = sealedLength(partSize, footerBase + entryFooterBytes),
        };
        // 单条布局引用原值的一段，填充时无需先复制整值。
        chunk.entries.push_back(PlannedEntry{
            // 所有片都回指同一请求，共享最终结果。
            .reqIndex = i,
            // 保存源区间起点，目标块内从零开始。
            .valueOffset = valueOffset,
            // 保存实际片长，禁止末片读过源值边界。
            .size = partSize,
            // 序号从零开始，供尾记录恢复片序。
            .partIndex = partIndex,
            // 记录总数以区分多片与完整单段。
            .partCount = partCount,
        });
        // 依序追加这一片，保持下标与分片序号相同。
        group.chunks.push_back(std::move(chunk));
      }
      // 整个大值只产生一个发布组。
      plan.writeGroups.push_back(std::move(group));
      // 不把大值再次放入当前合包块。
      continue;
    }

    // Packed small value: validation guaranteed the entry fits in a fresh chunk
    // (footerBase + entry <= footerBudget); here we decide first-fit placement.
    // 标签按编码长度占用尾部，不能只累计字符串净长。
    const size_t tagsBytes = ChunkFooter::tagsWireSize(req.tags);
    // 完整单值无需分片序号和总数的额外空间。
    const size_t entryFooterBytes = ChunkFooter::entryWireSize(req.key.size(), tagsBytes, /*multiPart=*/false);
    // 单项已能放入空块，换块后无需循环试放。
    assert(entryFooterBytes <= footerBudget - footerBase);
    // 三项预算任一超限就封住当前块，后续小值不会再回填已封块的余量。
    if (current.dataBytes + req.size > chunkDataCapacity || footerUsed + entryFooterBytes > footerBudget ||
        // 即使 HDD 仍有空间，关闭后的 SSD 分配记录也必须能容纳新增条目。
        allocationRecordMaxSize(1, current.entries.size() + 1) > config_.key_max_meta_chunk_size()) {
      // 冻结的是加入新项之前的布局，新项将放到空块。
      sealCurrent();
    }

    // 完整值从源起点复制，块内目标偏移到填充时再确定。
    current.entries.push_back(PlannedEntry{.reqIndex = i, .valueOffset = 0, .size = req.size});
    // 累计有效数据，作为下一项的数据预算起点。
    current.dataBytes += req.size;
    // 独立累计尾部开销，供下一项判断和封口使用。
    footerUsed += entryFooterBytes;
  }
  // 最后一块即使没有装满也要进入写计划。
  sealCurrent();

  // Preserve the pre-unification scheduling policy: packed groups run first so
  // small objects are not queued behind multipart writes when buffers are
  // scarce. With enough buffers both shapes still share the same round.
  // 稳定分区让合包组优先取得有限缓冲，同时保持各类组的内部次序。
  std::stable_partition(plan.writeGroups.begin(), plan.writeGroups.end(), [](const auto &group) {
    // 按组形态划分，分片组内的块序完全不变。
    return group.shape == WriteGroupShape::kPacked;
  });

  // 返回的计划仍需放置、填充和实际写入才会产生存储结果。
  return plan;
}

// 在申请缓冲前排除无法编码或无法存入表中任一层的请求。
Status PackEngine::validateRequestForPacking(const PutReq &req,
                                             uint64_t chunkDataCapacity,
                                             uint64_t maxValueSize,
                                             size_t footerBase,
                                             uint64_t footerBudget,
                                             uint32_t maxInlineMetaChunkBytes) const {
  // Validate the KeyRecord serde size against the KeyStore MetaChunk budget so
  // oversized tags or part lists are rejected before any HDD write or publish.
  // 按预计位置数校验发布记录，空值、合包和分片各自传入对应数量。
  auto checkKeyRecordSize = [&](size_t numLocations) -> Status {
    // 以标签和位置列表的保守编码上界估算 SSD 占用。
    const size_t keyRecordSize = keyRecordMaxSerdeSize(req.tags, numLocations);
    // 估算上界超过单块限制即拒绝，不再尝试按实际字段宽度编码。
    if (keyRecordSize > config_.key_max_meta_chunk_size()) {
      // 返回估算大小和限制，供调用方定位元数据超限。
      return Status(StatusCode::kInvalidArg,
                    fmt::format("estimated KeyRecord serde size {} exceeds key_max_meta_chunk_size {}",
                                keyRecordSize,
                                config_.key_max_meta_chunk_size()));
    }
    // 此处只确认键记录预算，HDD 路径还需检查尾部及分配记录。
    return Status::OK;
  };

  // Key validity, non-null payload, and table max_value_size apply to every request before any inline/HDD routing.
  // 键按字节长度受表限制，允许空键。
  if (auto v = validateKey(req.key, config_.max_key_len()); v.hasError()) {
    // 原样传回键长校验错误，避免后续布局计算。
    return std::move(v.error());
  }
  // 非空数据最终要复制，规划阶段只检查指针是否存在。
  if (req.size > 0 && req.data == nullptr) {
    // 拒绝缺少数据源的请求，零长度时允许空指针。
    return Status(StatusCode::kInvalidArg, fmt::format("non-empty value (size={}) has null data pointer", req.size));
  }
  // 在内联分流前统一执行整值大小限制。
  if (req.size > maxValueSize) {
    // 超出表上限时不尝试通过增加片数绕过。
    return Status(StatusCode::kInvalidArg,
                  fmt::format("value size {} exceeds max_value_size {}", req.size, maxValueSize));
  }
  // Empty values skip HDD packing (0 locations, no footer entry); only the KeyRecord itself (mainly tags) must fit.
  // 空值没有 HDD 位置，也无需生成尾记录。
  if (req.size == 0) {
    // 仍须验证标签等元数据能单独存入键记录。
    return checkKeyRecordSize(/*numLocations=*/0);
  }
  // Inline values stay in SSD KeyStore (0 HDD locations, no footer entry) and already fit effectiveInlineBudget.
  // 非空内联判定已经计入数据和索引的总长度。
  if (fitsInlineMetaChunk(req, maxInlineMetaChunkBytes)) {
    // 内联不占用 HDD 尾部，跳过下方校验。
    return Status::OK;
  }
  // Every non-empty value needs a footer entry, so a footer budget that cannot
  // even hold the base record makes the whole request unstorable.
  // 剩余路径必须先装得下固定尾部，后续才能安全扣减。
  if (footerBase > footerBudget) {
    // 连基础结构都放不下时直接报告布局限制。
    return Status(StatusCode::kInvalidArg,
                  fmt::format("TailRecord base {} exceeds footer_reserved {}", footerBase, footerBudget));
  }
  // 多片值需要分别检查单片尾部和整组元数据。
  if (req.size > chunkDataCapacity) {
    // Large values still carry their tags in a (multi-part) footer entry, so
    // validate the footer budget here as well — same terminal error the packed
    // path would raise. footerBase <= footerBudget is guaranteed above, so the
    // subtraction cannot underflow.
    // 任一片都要写入全部标签，数量和分片格式编码长度都受限。
    if (req.tags.size() > ChunkFooter::MAX_TAG_COUNT ||
        ChunkFooter::entryWireSize(req.key.size(), ChunkFooter::tagsWireSize(req.tags), /*multiPart=*/true) >
            footerBudget - footerBase) {
      // 任一限制不满足就拒绝整值，切成更多片也不会缩短标签。
      return Status(StatusCode::kInvalidArg, "tags do not fit in the chunk footer");
    }
    // 使用宽整数计算片数，在转换为尾部字段前检查范围。
    const uint64_t partCount64 = 1 + (req.size - 1) / chunkDataCapacity;
    // 片数不能超出尾记录的十六位字段。
    if (partCount64 > UINT16_MAX) {
      // 这里尚未估算索引字节数，虽然报错同为元数据超限，触发条件是片数超过 65535。
      return Status(StatusCode::kInvalidArg, "multi-location KeyRecord exceeds key_max_meta_chunk_size");
    }
    // 多片共用一条键记录，所有位置必须能一起存储。
    if (auto s = checkKeyRecordSize(partCount64); !s.isOK()) {
      // 保留索引估算超限的详细错误。
      return s;
    }
    // 每片一块且每块一项，按此估算整组关闭记录。
    if (allocationRecordMaxSize(partCount64, partCount64) > config_.key_max_meta_chunk_size()) {
      // 即使键记录合规，分配记录过大也不能启动写入。
      return Status(StatusCode::kInvalidArg, "PendingRecord exceeds key_max_meta_chunk_size");
    }
    // 分片布局和两类 SSD 记录都满足约束。
    return Status::OK;
  }
  // Packing seals a chunk before its closed Allocation would outgrow the limit.
  // 合包至少要能在空块中放入一个条目并关闭其分配记录。
  if (allocationRecordMaxSize(1, 1) > config_.key_max_meta_chunk_size()) {
    // 连单条也无法关闭时，提前换块无济于事。
    return Status(StatusCode::kInvalidArg, "PendingRecord exceeds key_max_meta_chunk_size");
  }
  // 合包尾部的标签数量另有编码上限。
  if (req.tags.size() > ChunkFooter::MAX_TAG_COUNT) {
    // 返回实际个数和允许上限，区别于总字节超限。
    return Status(StatusCode::kInvalidArg,
                  fmt::format("tag count {} exceeds TailRecord limit {}", req.tags.size(), ChunkFooter::MAX_TAG_COUNT));
  }
  // Together with the footer_reserved check below, this bounds per-key tags.
  // 合包中的每个键只引用一个区间，分别校验索引大小。
  if (auto s = checkKeyRecordSize(/*numLocations=*/1); !s.isOK()) {
    // 将单位置索引超限反馈到该请求的结果槽。
    return s;
  }
  // 用普通条目格式检查扣除固定开销后的尾部余量。
  if (ChunkFooter::entryWireSize(req.key.size(), ChunkFooter::tagsWireSize(req.tags), /*multiPart=*/false) >
      footerBudget - footerBase) {
    // 单项无法装入新块时报告固定开销和条目开销。
    return Status(StatusCode::kInvalidArg,
                  fmt::format("TailRecord base {} plus entry {} exceeds footer_reserved {}",
                              footerBase,
                              ChunkFooter::entryWireSize(req.key.size(), ChunkFooter::tagsWireSize(req.tags), false),
                              footerBudget));
  }
  // 通过后第二遍只需判断当前块是否还有余量。
  return Status::OK;
}

// 把一份物理计划落实到一个注册缓冲，成功只表示可交给存储层。
Result<PackedChunk> PackEngine::fillChunk(Uuid table,
                                          std::span<const PutReq> reqs,
                                          const PhysicalChunkPlan &plan,
                                          uint64_t batchTimestampUs,
                                          net::RDMABuf buf) const {
  // Layout comes from the plan (stamped at plan time), not from live config —
  // pack and write must see the same layout even if config changes in between.
  // 缓冲必须覆盖完整封装长度，包括补零间隙和块尾。
  if (buf.size() < plan.chunkSize) [[unlikely]] {
    // 容量不足时在复制前返回错误，调用方不能派发此块。
    return makeError(StatusCode::kInvalidArg,
                     fmt::format("chunk buffer size {} < planned chunk size {}", buf.size(), plan.chunkSize));
  }

  // 组装写操作将接管的缓冲和发布时仍需使用的条目。
  PackedChunk chunk;
  // 沿用放置后的标识，确保写入地址与分配记录一致。
  chunk.chunkUuid = plan.chunkUuid;
  // 将注册缓冲的持有权转给结果对象，出错时随局部对象释放。
  chunk.buf = std::move(buf);
  // 从块首开始紧密排列数据。
  chunk.usedDataBytes = 0;
  // 以计划长度为发送边界，忽略更大缓冲的剩余部分。
  chunk.chunkSize = plan.chunkSize;

  // 每个计划切片生成一个带实际位置和校验值的条目。
  chunk.entries.reserve(plan.entries.size());
  // 严格按计划顺序填充，保持与关闭位图的编号相同。
  for (const auto &planned : plan.entries) {
    // 按计划直接索引请求，下方只校验源切片范围，目标空间依赖规划时的累计长度约束。
    const auto &req = reqs[planned.reqIndex];
    // 先排除空片和越界起点，再用剩余长度检查片尾，避免无符号下溢。
    if (planned.size == 0 || planned.valueOffset > req.size || planned.size > req.size - planned.valueOffset) {
      // 非法切片终止整个块的填充，之前复制的部分也不会返回。
      return makeError(StatusCode::kInvalidArg, "planned entry slice is outside its request");
    }

    // Checksum the destination chunk buffer after copying so concurrent caller mutation of req.data
    // cannot desynchronize the stored payload from its recorded CRC32C.
    // 当前已用字节数就是本段在目标块中的起点。
    uint64_t offset = chunk.usedDataBytes;
    // 从请求的源偏移复制到目标游标，两种偏移可不同。
    std::memcpy(chunk.buf.ptr() + offset, req.data + planned.valueOffset, planned.size);
    // 对实际将发送的字节计算校验值，避免再次读取源区间。
    uint32_t entryCrc32c = crc32c::checksum(chunk.buf.ptr() + offset, planned.size);

    // 写下实际布局，尾记录和键记录可复用同一结果。
    chunk.entries.push_back(PackEntry{
        // 保留请求关联，以便取回键、标签并回填结果。
        .reqIndex = planned.reqIndex,
        // 发布位置使用目标块偏移，不能沿用源切片起点。
        .offset = offset,
        // 区间长度与刚刚复制的字节数一致。
        .size = planned.size,
        // 尾记录保存本段校验值，分片发布时另行合并。
        .crc32c = entryCrc32c,
        // 沿用逻辑片序，避免把当前块内的条目序号当作片序。
        .partIndex = planned.partIndex,
        // 总片数决定尾记录是否写入分片扩展字段。
        .partCount = planned.partCount,
    });
    // 游标跨过本段，下一项紧接其后。
    chunk.usedDataBytes += planned.size;
  }
  // 复核全部切片长度之和与计划数据区一致。
  if (chunk.usedDataBytes != plan.dataBytes) {
    // 总量不符时停止封装，避免使用错误的尾部间隙。
    return makeError(StatusCode::kInvalidArg,
                     fmt::format("chunk used size {} != planned data size {}", chunk.usedDataBytes, plan.dataBytes));
  }

  // 完成补零和尾记录编码，失败直接返回给本轮执行者。
  RETURN_ON_ERROR(finalizeChunk(chunk, table, reqs, plan, batchTimestampUs));
  // 返回持有完整发送缓冲的块，尚未执行 HDD 写入。
  return chunk;
}

// 按实际复制结果生成尾记录并让它恰好结束于计划块尾。
Result<Void> PackEngine::finalizeChunk(PackedChunk &chunk,
                                       Uuid table,
                                       std::span<const PutReq> reqs,
                                       const PhysicalChunkPlan &plan,
                                       uint64_t batchTimestampUs) {
  // Build footer from entries
  // 从空尾记录开始，按物理顺序填入所有条目。
  ChunkFooter footer;
  // 写入所属表的二进制标识，供尾读时核对归属。
  footer.tablePrefix = table.asStringView();
  // 使用本批封装时刻，流式写入的各批时间可以不同。
  footer.createTimestampUs = batchTimestampUs;
  // 为每个已复制区间预留一条尾部描述。
  footer.entries.reserve(chunk.entries.size());
  // 按数据偏移顺序重建键到区间的映射。
  for (auto &entry : chunk.entries) {
    // 每条同时携带原请求元数据和实际复制结果。
    footer.entries.push_back(FooterEntry{
        // 维护端可从尾部取得原键，再查询当前引用。
        .key = reqs[entry.reqIndex].key,
        // 起点相对物理块首，与索引中的位置对应。
        .offset = entry.offset,
        // 仅记录载荷长度，间隙不属于任何键。
        .size = entry.size,
        // 保存该段校验值，多片时仅覆盖当前片。
        .crc32 = entry.crc32c,
        // 用逻辑序号标明该块承载的分片。
        .partIndex = entry.partIndex,
        // 总数为一时编码器省略分片扩展。
        .partCount = entry.partCount,
        // Tags live in the footer entry; the data region stays pure payload.
        // 标签只进入尾部描述，不混入载荷校验区间。
        .tags = reqs[entry.reqIndex].tags,
    });
  }

  // Sealed layout: zero-fill the gap between the data region and
  // the TailRecord, then serialize the footer so it ends exactly at chunkSize.
  // 根据真实键、标签和分片字段重新计算编码字节数。
  const size_t footerBytes = footer.wireSize();
  // 实际尾长与计划值不同会使已登记的尾读区间失准。
  if (footerBytes != plan.footerBytes) [[unlikely]] {
    // 将规划与编码不一致标为内部错误，拒绝生成写任务。
    return makeError(StatusCode::kFoundBug,
                     fmt::format("actual TailRecord size {} != planned size {}", footerBytes, plan.footerBytes));
  }
  // 检查首尾区域没有重叠，确保后续间隙长度不会下溢。
  if (chunk.usedDataBytes + footerBytes > plan.chunkSize) [[unlikely]] {
    // 封装边界不足时返回布局错误，不能覆盖有效载荷。
    return makeError(
        StatusCode::kInvalidArg,
        fmt::format("data {} + TailRecord {} exceed chunk size {}", chunk.usedDataBytes, footerBytes, plan.chunkSize));
  }
  // 从计划末端倒推尾部起点，不能从缓冲实际容量倒推。
  const uint64_t footerOffset = plan.chunkSize - footerBytes;
  // 清零将随块发送的整个空隙，避免夹带池中旧数据。
  std::memset(chunk.buf.ptr() + chunk.usedDataBytes, 0, footerOffset - chunk.usedDataBytes);
  // 直接写入目标缓冲尾段，并以精确尾长限制编码空间。
  auto usedBytes = footer.serializeInto(chunk.buf.ptr() + footerOffset, footerBytes);
  // 传播编码器返回的字段或空间错误。
  RETURN_ON_ERROR(usedBytes);
  // 调试时确认编码恰好填满预定尾段。
  assert(*usedBytes == footerBytes);

  footer_used_bytes.addSample(*usedBytes);

  // 数据区、零间隙和尾记录均已就绪。
  return Void{};
}

}  // namespace hf3fs::blob_kv
