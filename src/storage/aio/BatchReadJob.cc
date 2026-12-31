#include "storage/aio/BatchReadJob.h"

#include <folly/hash/Checksum.h>

#include "common/monitor/Recorder.h"
#include "common/utils/Duration.h"
#include "fbs/storage/Common.h"
#include "storage/event/Event.h"
#include "storage/service/HotChunkCache.h"
#include "storage/store/ChunkHolder.h"
#include "storage/store/StorageTarget.h"

namespace hf3fs::storage {

// 统计成功加入远端写列表的请求数，实际发送由服务层执行。
monitor::CountRecorder rdmaWriteCount{"storage.rdma_write.count"};
// 记录组装远端写请求时的失败，发送阶段的错误由上层另行处理。
monitor::CountRecorder rdmaWriteFails{"storage.rdma_write.fails"};
// 最后一笔任务完成时采样，此时还未等待网络传输。
monitor::LatencyRecorder batchReadLatency{"storage.aio.batch_latency"};

// 每次发现校验不符都计数，同一笔读可以涉及多个坏片。
monitor::CountRecorder aioChecksumMismatch{"storage.aio.checksum_mismatch"};

// 校验前按缓存命中的有效字节数计量，后续校验失败也已计入。
monitor::CountRecorder hotChunkCacheServedBytes{"storage.hot_chunk_cache.served_bytes"};

// 为带算法类型的校验差异上报一次包含请求定位信息的事件。
void AioReadJob::reportChecksumMismatch(std::string_view scope,
                                        const ChecksumInfo &expectedChecksum,
                                        const ChecksumInfo &actualChecksum) noexcept {
  // 同一笔读可能发现多处损坏，已有事件时不再重复上报。
  if (checksumMismatchReported_) {
    return;
  }
  // 先占用本任务的上报名额，后续校验仍继续执行。
  checksumMismatchReported_ = true;
  // 通过不向外抛出异常的事件入口填充诊断信息，读错误由调用方写回。
  ImportantEvent::reportNoexcept(ImportantEvent::Type::ReadChecksumMismatch, "aio_read", [&](ImportantEvent &event) {
    // 记录校验范围、链和块身份、原请求区间以及两份带类型的校验值。
    event.addField("operation", "read")
        .addField("scope", std::string(scope))
        .addField("chain_id", readIO_.key.vChainId.chainId.toUnderType())
        .addField("chunk_id", fmt::format("{}", readIO_.key.chunkId))
        .addField("offset", readIO_.offset)
        .addField("length", readIO_.length)
        .addField("expected_checksum", fmt::format("{}", expectedChecksum))
        .addField("actual_checksum", fmt::format("{}", actualChecksum));
    // 未绑定目标时仍可报告请求信息，跳过设备定位字段。
    if (state_.storageTarget != nullptr) {
      // 补充目标编号、磁盘序号和目标路径以定位存储位置。
      event.addField("target_id", fmt::format("{}", state_.storageTarget->targetId()))
          .addField("disk_index", state_.storageTarget->diskIndex())
          .addField("target_path", state_.storageTarget->path().string());
    }
    // 使用读操作标签汇总事件，具体块标识保留在事件字段中。
    event.addMetricTag(monitor::TagKey::kTag, "read");
  });
}

// 为分片元数据中的原始整数校验值上报差异，保留八位十六进制表示。
void AioReadJob::reportChecksumMismatch(std::string_view scope,
                                        uint32_t expectedChecksum,
                                        uint32_t actualChecksum) noexcept {
  // 与带类型的重载共用去重状态，避免一笔读按坏片数产生事件。
  if (checksumMismatchReported_) {
    return;
  }
  // 首次不符就锁定本次上报机会，后续不再替换事件内容。
  checksumMismatchReported_ = true;
  // 事件回调读取当前任务的请求和目标信息，不负责完成读任务。
  ImportantEvent::reportNoexcept(ImportantEvent::Type::ReadChecksumMismatch, "aio_read", [&](ImportantEvent &event) {
    // 将出错分片的范围类别与原始请求位置一起写入事件。
    event.addField("operation", "read")
        .addField("scope", std::string(scope))
        .addField("chain_id", readIO_.key.vChainId.chainId.toUnderType())
        .addField("chunk_id", fmt::format("{}", readIO_.key.chunkId))
        .addField("offset", readIO_.offset)
        .addField("length", readIO_.length)
        // 固定宽度保留前导零，便于逐位比较原始校验值。
        .addField("expected_checksum", fmt::format("{:08X}", expectedChecksum))
        .addField("actual_checksum", fmt::format("{:08X}", actualChecksum));
    // 只有任务带有存储目标时才可追溯具体磁盘。
    if (state_.storageTarget != nullptr) {
      // 由目标取得设备序号和路径，便于和磁盘错误关联。
      event.addField("target_id", fmt::format("{}", state_.storageTarget->targetId()))
          .addField("disk_index", state_.storageTarget->diskIndex())
          .addField("target_path", state_.storageTarget->path().string());
    }
    // 两种上报入口使用相同读标签，按操作聚合异常。
    event.addMetricTag(monitor::TagKey::kTag, "read");
  });
}

// 建立请求、结果槽与父批次的引用关系，不复制调用方的数组。
AioReadJob::AioReadJob(const ReadIO &readIO, IOResult &result, BatchReadJob &batch)
    : readIO_(readIO),
      result_(result),
      batch_(batch) {}

// 将块内请求裁剪到有效数据，再为直接读或分片校验补齐两端。
void AioReadJob::updateReadLength() {
  // 先按块尾截断右界，若请求起点更远则把右界抬到起点以免相减下溢。
  auto rightBound = std::max(readIO_.offset, std::min(state_.chunkLen, readIO_.offset + readIO_.length));
  // 保存客户端能取得的字节数，后续对齐不再改变它。
  state_.dataLength = rightBound - readIO_.offset;

  // 策略允许且块有分片校验值时，读出边缘分片的其余内容供核验。
  if (batch_.checkFragmentChecksums() && hasFragmentChecksums()) {
    // 取请求起点在 64 KiB 分片内的偏移作为额外前缀。
    state_.headLength = readIO_.offset % kFragmentSize;
    // 补到下一处分片边界，已对齐时第二次取模使后缀为零。
    state_.tailLength = (kFragmentSize - (readIO_.offset + state_.dataLength) % kFragmentSize) % kFragmentSize;
  } else {
    // 未启用分片校验或没有分片基准时按 4 KiB 对齐，缓冲读也沿用此范围。
    state_.headLength = readIO_.offset % kAIOAlignSize;
    // 按同一直接读粒度补齐右端，超出块尾的部分不要求实际读足。
    state_.tailLength = (kAIOAlignSize - (readIO_.offset + state_.dataLength) % kAIOAlignSize) % kAIOAlignSize;
  }
}

// 把一个连续逻辑区间拆成指向不同文件位置、写入同一缓冲的读段。
Result<Void> AioReadJob::prepareReadSegments() {
  // 已生成的段直接复用，避免改动提交项引用的数组地址和完成进度。
  if (!state_.readSegments.empty()) {
    return Void{};
  }
  // 首次分段从零个终态开始，后续跨轮收集不重置它。
  state_.finishedReadSegments = 0;
  // 在任何段返回错误前，整笔读先按成功累计。
  state_.readResult = Void{};
  // 逻辑起点已计入分片对齐或整块扩读带来的前缀。
  const uint64_t begin = alignedOffset();
  // 用宽整数算出对齐区间的右开边界。
  const uint64_t end = begin + alignedLength();
  // 物理读取可以越过有效块尾，但成功判定只要求覆盖块内部分。
  const uint64_t requiredEnd = std::min<uint64_t>(end, state_.chunkLen);
  // 通过持有者借用块，分配器返回的文件描述符要供后续异步读使用。
  const auto *chunk = state_.chunkHolder.chunk();
  // 没有块就无法解析文件区间，必须在提交前失败。
  if (UNLIKELY(!chunk)) {
    // 按元数据获取错误返回，区别于执行读后产生的介质错误。
    return makeError(StorageCode::kChunkMetadataGetError, "missing chunk for extent read");
  }
  // 引擎按逻辑顺序返回各分配槽的完整长度，累加槽宽才能定位下一槽的块内起点。
  uint64_t logicalOffset = 0;
  // 逐个检查引擎由分配位置映射出的文件区间，直到覆盖对齐终点。
  for (const auto &extent : chunk->read_extents()) {
    // 本区间的逻辑终点也将成为下一物理区间的逻辑起点。
    const uint64_t extentEnd = logicalOffset + extent.length;
    // 取两个左界中较大者，跳过本次读之前的字节。
    const uint64_t segmentBegin = std::max(begin, logicalOffset);
    // 取两个右界中较小者，防止单次读跨出当前物理区间。
    const uint64_t segmentEnd = std::min(end, extentEnd);
    // 只保留非空且含必需数据的交集，纯块外对齐区不单独发读。
    if (segmentBegin < segmentEnd && segmentBegin < requiredEnd) {
      // 为交集保存独立的文件位置和缓冲位置，允许内核乱序完成。
      state_.readSegments.push_back(
          // 反向关联父任务，完成项可直接累加到这笔逻辑读。
          ReadSegment{.job = this,
                      // 按目标的缓冲读配置选择普通描述符或直接读描述符。
                      .fd = state_.useBufferIO ? extent.normal_fd : extent.direct_fd,
                      // 将块内逻辑位移换成相对当前文件区间基址的位移。
                      .offset = extent.offset + segmentBegin - logicalOffset,
                      // 按交集起点距对齐起点的差值安排写入位置，使相邻段连续。
                      .bufferOffset = static_cast<uint32_t>(segmentBegin - begin),
                      // 向内核请求整个交集长度，包括可能存在的末尾对齐区。
                      .length = static_cast<uint32_t>(segmentEnd - segmentBegin),
                      // 只把块有效范围内的交集计作最低成功长度。
                      .requiredLength = static_cast<uint32_t>(std::min(segmentEnd, requiredEnd) - segmentBegin)});
    }
    // 即使当前区间未命中也要前移逻辑游标，保持后续映射正确。
    logicalOffset = extentEnd;
    // 覆盖对齐右界后更远的物理区间不可能再有交集。
    if (logicalOffset >= end) {
      break;
    }
  }
  // 物理布局只需覆盖到 requiredEnd，缺少块外的对齐尾部不算映射失败。
  if (logicalOffset < requiredEnd || state_.readSegments.empty()) {
    // 丢弃部分映射，避免后续误将非空数组视为准备成功。
    state_.readSegments.clear();
    // 将布局不足报告为元数据错误，调用方直接结束该任务。
    return makeError(StorageCode::kChunkMetadataGetError, "chunk extents do not cover the read range");
  }
  // 读段数组已就绪，此时尚未向内核提交请求。
  return Void{};
}

// 返回只含客户端有效数据的借用视图，供校验或复制响应使用。
std::string_view AioReadJob::buffer() const {
  // 命中时优先从整块缓存取数，即使另有网络缓冲也沿用缓存视图。
  if (state_.cacheEntry) {
    // 空读的请求起点可能超出缓存末尾，直接返回空视图以免越界切片。
    if (state_.dataLength == 0) {
      return {};
    }
    // 缓存从块头开始，按原始请求偏移截取已经裁剪的长度。
    return std::string_view(state_.cacheEntry->data).substr(readIO_.offset, state_.dataLength);
  }
  // 本地读缓冲从对齐位置开始，实际数据前可能有额外前缀。
  if (state_.localbuf.valid()) {
    // 跳过对齐或整块扩读的前缀，限制视图长度以排除后缀。
    return std::string_view{reinterpret_cast<const char *>(state_.localbuf.ptr()) + state_.headLength,
                            state_.dataLength};
  } else {
    // 未使用注册缓冲的内联读已将有效数据复制到结果中。
    return result_.allocatedBuf;
  }
}

// 给分片校验提供从对齐起点开始的视图，使首尾补读字节可参与核验。
std::string_view AioReadJob::alignedBuffer() const {
  // 缓存命中时注册缓冲可能只含有效数据，校验需回到整块缓存。
  if (state_.cacheEntry) {
    // 空读不需要补齐分片，也不能用越界起点切缓存。
    if (state_.dataLength == 0) {
      return {};
    }
    // 从块内对齐起点截取，视图在缓存真实末尾自动截短。
    return std::string_view(state_.cacheEntry->data).substr(alignedOffset(), alignedLength());
  }
  // 磁盘读直接从本地缓冲起点取视图，有效尾部由校验逻辑限定。
  return {reinterpret_cast<const char *>(state_.localbuf.ptr()), state_.localbuf.size()};
}

// 从本地注册缓冲中取出实际需要传输的连续字节区间。
net::RDMABuf AioReadJob::rdmaBuffer(uint32_t length) const {
  // 命中项只复制了有效数据，若先清掉缓存引用，这里会误跳过 headLength 个字节。
  return state_.localbuf.subrange(state_.cacheEntry ? 0 : state_.headLength, length);
}

// 将物理读取范围扩大到整块，以便上层在验证后填充缓存。
void AioReadJob::expandForCachePopulate() {
  // 与常规读保持相同的分片或直接读对齐粒度。
  const uint32_t align =
      (batch_.checkFragmentChecksums() && hasFragmentChecksums()) ? uint32_t{kFragmentSize} : uint32_t{kAIOAlignSize};
  // 将整块长度向上取整，便于按最终范围一次分配缓冲。
  const uint32_t alignedChunkLen = (state_.chunkLen + align - 1) / align * align;
  // 将前缀扩大到原始偏移，使对齐起点回到块头。
  state_.headLength = readIO_.offset;
  // 把请求结束后的全部剩余空间计入后缀，保持客户端有效长度不变。
  state_.tailLength = alignedChunkLen - state_.headLength - state_.dataLength;
  // 标明本次应校验整块，并供服务层决定是否尝试写缓存。
  state_.cachePopulate = true;
}

// 汇合磁盘、内联、缓存和准备失败路径，先确定校验结果再通知批次。
void AioReadJob::setResult(Result<uint32_t> lengthInfo) {
  // 即使返回长度为零，成功结果也必须有块作为元数据依据。
  if (UNLIKELY(lengthInfo && !state_.chunkHolder.has_chunk())) {
    // 将缺块的成功结果改为元数据错误，跳过后续校验。
    lengthInfo = makeError(StorageCode::kChunkMetadataGetError, "read completed without a chunk");
  }
  // 仅在扩读成功时核验待缓存的整块内容，失败读不访问缓冲。
  if (lengthInfo && state_.cachePopulate) {
    // the read was expanded to the whole chunk for hot chunk cache population: verify the
    // full content against the committed whole-chunk checksum (the per-fragment verification
    // below does not support the expanded geometry; this check is strictly stronger).
    // 按元数据算法计算整块校验，只覆盖有效块长，排除末尾对齐区。
    auto realChecksum =
        // 缺少本地缓冲时使用默认校验信息参与比较，不解引用空地址。
        state_.localbuf.valid()
            ? ChecksumInfo::create(
                  state_.chunkChecksum.type,
                  std::string_view{reinterpret_cast<const char *>(state_.localbuf.ptr()), state_.chunkLen})
            : ChecksumInfo{};
    // 整块内容与元数据不符时，同时阻止缓存发布和本次成功响应。
    if (UNLIKELY(realChecksum != state_.chunkChecksum)) {
      // 记录一次扩读校验失败。
      aioChecksumMismatch.addSample(1);
      // 撤销缓存填充资格，上层遍历候选任务时会跳过此项。
      state_.cachePopulate = false;  // must not be cached.
      // 标明错误发生在整块填充阶段，和普通整块复核区分开。
      reportChecksumMismatch("cache_populate_full_chunk", state_.chunkChecksum, realChecksum);
      auto msg = fmt::format("aio full chunk checksum mismatch, read: {}, state: {}, checksum: {}",
                             readIO(),
                             state(),
                             realChecksum.value);
      XLOG(CRITICAL, msg);
      // 将校验错误写入长度结果，使后续成功分支和数据传输跳过该项。
      lengthInfo = makeError(StorageCode::kChecksumMismatch, std::move(msg));
    }
  }

  // 只有此前读取和整块扩读校验都成功时才准备响应校验值。
  if (lengthInfo) {
    // 响应算法由请求指定，未必能直接复用块元数据中的值。
    auto checksumType = batch_.checksumType();
    // 任一标志开启都要求复核多片读中的完整片，走非分片路径时只有整块请求能据此复核。
    auto needVerify = batch_.verifyAllFragments() || batch_.recalculateChecksum();
    // 按客户端看到的起点和长度识别整块读，物理扩读不改变这个判定。
    auto fullChunkRead = (readIO_.offset == 0 && *lengthInfo == state_.chunkLen);

    // 仅在要求 CRC32C、有可读对齐区和分片基准且未扩读填缓存时走分片路径。
    if (checksumType == ChecksumType::CRC32C && (state_.localbuf.valid() || state_.cacheEntry) &&
        batch_.checkFragmentChecksums() && !state_.cachePopulate && hasFragmentChecksums()) {
      // 按有效数据组合响应校验值，任一坏片可将成功长度改为错误。
      checkFragmentChecksums(lengthInfo, needVerify, alignedBuffer());
    } else {
      // 非分片路径仅在要求复核且请求覆盖整块时重算，已验证的扩读无需再验。
      if (fullChunkRead && needVerify && !state_.cachePopulate) {
        // 使用块自身的算法核验有效数据，独立于请求的响应算法。
        auto realChecksum = ChecksumInfo::create(state_.chunkChecksum.type, buffer());
        // 整块重算与元数据不符时保留诊断并令本笔读失败。
        if (UNLIKELY(realChecksum != state_.chunkChecksum)) {
          // 累计整块复核失败次数。
          aioChecksumMismatch.addSample(1);
          // 用普通整块重算的范围标签上报预期值和实测值。
          reportChecksumMismatch("recalculate_full_chunk", state_.chunkChecksum, realChecksum);
          auto msg = fmt::format("aio checksum mismatch, read: {}, state: {}, checksum: {}",
                                 readIO(),
                                 state(),
                                 realChecksum.value);
          XLOG(CRITICAL, msg);
          // 即使下方仍填入校验字段，上层也会依据该错误跳过数据传输。
          lengthInfo = makeError(StorageCode::kChecksumMismatch, std::move(msg));
        }
      }

      // 整块请求与元数据算法一致时，响应可以沿用已存值。
      if (fullChunkRead && checksumType == state_.chunkChecksum.type) {
        // 将算法和值一起写入结果，是否成功仍以长度结果为准。
        result_.checksum = state_.chunkChecksum;
      } else {
        // 局部读或算法不同就按请求范围生成响应校验，NONE 直接得到零值。
        result_.checksum = ChecksumInfo::create(checksumType, buffer());
      }
    }
  }

  // 块不存在仍返回原错误，但不在此按一般读失败输出错误日志。
  if (!lengthInfo && lengthInfo.error().code() != StorageCode::kChunkMetadataNotFound) {
    XLOGF(ERR, "Read job failed, result: {}, read io: {}, state: {}", lengthInfo, readIO_, state_);
  }
  XLOGF(DBG7, "Read job completed, result: {}, read io: {}, state: {}", lengthInfo, readIO_, state_);

  // 先把最终长度或错误移入调用方的结果槽，再发布任务完成。
  result_.lengthInfo = std::move(lengthInfo);
  // 最后一笔通知可能唤醒并销毁整个批次，此后不再访问成员。
  batch_.finish(this);
}

// 根据分片基准核验边界数据，并按逻辑顺序组合仅覆盖请求区的校验值。
void AioReadJob::checkFragmentChecksums(Result<uint32_t> &lengthInfo, bool verifyAllFragments, std::string_view buf) {
  // 1. calculate length of head/data/tail.
  // 前缀长度决定首片哪些字节只参与验证而不进入响应。
  const auto headLength = state_.headLength;
  // 有效数据长度已经按块尾裁剪，后续组合均以它为界。
  const auto dataLength = state_.dataLength;
  // 对齐长度按整片计算，即使最后一片只有部分有效内容也占一片。
  const auto fragmentCount = alignedLength() / kFragmentSize;
  // 没有分片或有效数据时无需访问校验数组。
  if (fragmentCount == 0 || dataLength == 0) {
    // 空内容采用 CRC32C 的全一初始值。
    result_.checksum = ChecksumInfo{.type = ChecksumType::CRC32C, .value = ~0u};
    return;
  }
  // 将尾部补读限制在真实块尾以内，不把块外未读字节纳入校验。
  const auto tailLength = std::min(state_.tailLength, state_.chunkLen - (readIO_.offset + dataLength));

  // 2. calculate checksums of head and tail.
  // 计算首片请求前的校验，之后与首段有效数据拼回整片。
  const auto headChecksum = ChecksumInfo::create(ChecksumType::CRC32C, buf.substr(0, headLength));
  // 计算请求结束后仍在块内的后缀校验，用于复原末片。
  const auto tailChecksum = ChecksumInfo::create(ChecksumType::CRC32C, buf.substr(headLength + dataLength, tailLength));

  // 3. get fragment checksums.
  // 把块内对齐偏移转换为校验数组中的首片下标。
  const auto fragmentOffset = alignedOffset() / kFragmentSize;
  // 借用块的原始校验数组，引擎准备时已检查非空数组能覆盖块长。
  const auto fragmentChecksums = state_.chunkHolder.chunk()->raw_fragment_checksums();

  // 4. check fragment checksums.
  // 只涉及一片时首尾补读属于同一片，必须合并后一次比较。
  if (fragmentCount == 1) {
    // single fragment.
    // 单独计算有效数据区的值，避免将首尾额外字节返回给客户端。
    const auto contentChecksum = ChecksumInfo::create(ChecksumType::CRC32C, buf.substr(headLength, dataLength));
    // 响应始终使用请求区的校验值，即使稍后整片比对失败。
    result_.checksum = contentChecksum;

    // 从前缀开始按原始字节次序重建分片校验。
    auto combinedChecksum = headChecksum;
    // 追加请求数据，合并时使用被追加部分的字节数。
    combinedChecksum.combine(contentChecksum, dataLength);
    // 再追加块内后缀，得到整个有效分片的校验。
    combinedChecksum.combine(tailChecksum, tailLength);

    // 取反转换为引擎分片数组采用的原始表示。
    const auto combinedCrc32c = ~combinedChecksum.value;
    // 单片请求只需读取对齐起点对应的那一项。
    const auto expectedCrc32c = fragmentChecksums[fragmentOffset];
    // 即使未启用全片重算，单片路径也会验证实际内容。
    if (combinedCrc32c != expectedCrc32c) {
      // 统计当前单片不一致。
      aioChecksumMismatch.addSample(1);
      // 按原始整数形式记录单片的预期与实际校验值。
      reportChecksumMismatch("single_fragment", expectedCrc32c, combinedCrc32c);
      auto msg = fmt::format("aio fragment checksum mismatch, read: {}, state: {}, checksum: {:08X}",
                             readIO(),
                             state(),
                             expectedCrc32c);
      XLOG(CRITICAL, msg);
      // 比对失败时覆盖原成功长度，防止上层发送这些字节。
      lengthInfo = makeError(StorageCode::kChecksumMismatch, std::move(msg));
    }
  } else {
    // multi fragment.
    // 多片响应从空数据的 CRC32C 初始值开始依次拼接。
    auto combinedChecksum = ChecksumInfo{.type = ChecksumType::CRC32C, .value = ~0u};
    // 相对片号同时定位缓冲内的片和元数据数组中的对应项。
    auto idx = 0ul;

    // 1. handle head.
    // 请求没有从片边界开始时，先单独核验并截取首片。
    if (headLength) {
      // 从请求所涉首片取得原始校验基准。
      const auto expectedCrc32c = fragmentChecksums[fragmentOffset + idx];

      // 首片扣除前缀后，余下字节全部属于跨片请求。
      const auto remainLength = kFragmentSize - headLength;
      // 计算首片中应进入响应的那部分校验值。
      const auto remainChecksum = ChecksumInfo::create(ChecksumType::CRC32C, buf.substr(headLength, remainLength));

      // 用补读前缀作为首片校验的起点。
      auto firstFragmentChecksum = headChecksum;
      // 拼入首片剩余内容，恢复完整首片供核验。
      firstFragmentChecksum.combine(remainChecksum, remainLength);

      // 将组合值转换成引擎保存的原始形式。
      const auto actualCrc32c = ~firstFragmentChecksum.value;
      // 只要首片不完整覆盖就执行实测比对，不受全片复核开关限制。
      if (expectedCrc32c != actualCrc32c) {
        // 记录该首片的校验失败。
        aioChecksumMismatch.addSample(1);
        // 标记差异出现在首片，后续片再失败也不会重复上报事件。
        reportChecksumMismatch("head_fragment", expectedCrc32c, actualCrc32c);
        auto msg = fmt::format("aio fragment checksum mismatch, read: {}, state: {}, checksum: {:08X}",
                               readIO(),
                               state(),
                               expectedCrc32c);
        XLOG(CRITICAL, msg);
        // 保留失败状态并继续检查剩余片，后续成功不会清除此错误。
        lengthInfo = makeError(StorageCode::kChecksumMismatch, std::move(msg));
      }

      // 跳过已单独处理的首片，防止在主循环重复拼接。
      idx += 1;
      // 响应累计值只保留首片有效后半段，不包含补读前缀。
      combinedChecksum = remainChecksum;
    }

    // 2. handle data.
    // 只有块内后缀才需单验末片，读到块尾时即使末片不足 64 KiB 也可复用基准。
    const auto bound = tailLength == 0 ? fragmentCount : fragmentCount - 1;
    // 按片号顺序累积完全落在请求内的片，已单独处理的首尾不参与。
    for (; idx < bound; ++idx) {
      // 最后一片可能在块尾截短，合并长度不能超出有效数据。
      const auto length = std::min(kFragmentSize * 1, headLength + dataLength - idx * kFragmentSize);
      // 将引擎原始校验取反转为响应表示，通常无需扫描完整片内容。
      auto checksum = ChecksumInfo{.type = ChecksumType::CRC32C, .value = ~fragmentChecksums[fragmentOffset + idx]};
      // 按该片实际字节数拼接到此前已累计的响应校验中。
      combinedChecksum.combine(checksum, length);

      // 强制复核时才逐片读取缓冲内容与元数据比较。
      if (verifyAllFragments) {
        // 从对齐缓冲的相对片首取出本片有效区并重算。
        auto realChecksum = ChecksumInfo::create(ChecksumType::CRC32C, buf.substr(kFragmentSize * idx, length));
        // 已存值与实测值不同意味着仅复用元数据会掩盖数据异常。
        if (checksum != realChecksum) {
          // 逐个累计坏片次数，即使本任务已报告过其他坏片。
          aioChecksumMismatch.addSample(1);
          // 上报完整覆盖分片的不一致，使用带算法类型的重载。
          reportChecksumMismatch("full_fragment", checksum, realChecksum);
          auto msg = fmt::format("aio fragment checksum mismatch, read: {}, state: {}, checksum: {}",
                                 readIO(),
                                 state(),
                                 realChecksum);
          XLOG(CRITICAL, msg);
          // 记录失败但继续遍历，以便统计同一请求中的其他坏片。
          lengthInfo = makeError(StorageCode::kChecksumMismatch, std::move(msg));
        }
      }
    }

    // 3. handle tail.
    // 末片有块内补读字节时，不能把整片校验直接拼入响应。
    if (tailLength) {
      // 主循环结束的片号正好指向预留末片。
      const auto expectedCrc32c = fragmentChecksums[fragmentOffset + idx];

      // 计算末片在对齐缓冲中的起始字节位置。
      const auto offset = idx * kFragmentSize;
      // 从有效区右界减去末片起点，得到本次请求覆盖的末片前缀长度。
      const auto remainLength = headLength + dataLength - offset;
      // 只计算需要返回的末片前缀，供验证和响应两处复用。
      const auto remainChecksum = ChecksumInfo::create(ChecksumType::CRC32C, buf.substr(offset, remainLength));

      // 从末片有效前缀开始重建整片校验值。
      auto lastChecksum = remainChecksum;
      // 追加块内补读部分，恢复引擎计算时的有效末片范围。
      lastChecksum.combine(tailChecksum, tailLength);

      // 取反后按引擎原始格式比较末片。
      const auto actualCrc32c = ~lastChecksum.value;
      // 末片不一致即判读失败，即使前面所有片都已通过。
      if (expectedCrc32c != actualCrc32c) {
        // 将末片失败计入分片错误次数。
        aioChecksumMismatch.addSample(1);
        // 标记末片范围并上报首个尚未报告的差异。
        reportChecksumMismatch("tail_fragment", expectedCrc32c, actualCrc32c);
        auto msg = fmt::format("aio fragment checksum mismatch, read: {}, state: {}, checksum: {:08X}",
                               readIO(),
                               state(),
                               expectedCrc32c);
        XLOG(CRITICAL, msg);
        // 将末片错误带回统一完成路径，后续校验赋值不会恢复成功。
        lengthInfo = makeError(StorageCode::kChecksumMismatch, std::move(msg));
      }

      // 只拼入末片属于请求的前缀，排除为验证读入的尾部。
      combinedChecksum.combine(remainChecksum, remainLength);
    }

    // 保存按字节顺序组合出的请求校验值，调用方另行检查长度结果。
    result_.checksum = combinedChecksum;
  }
}

// 直接从块内联区提供内容，省去分段和内核读操作。
void AioReadJob::setInlineResult(std::string_view inlineData) {
  // 空读跳过指针运算，避免使用可能超出内联区的请求偏移。
  if (state_.dataLength != 0) {
    // 内联数据从块头开始，按原始块内偏移定位有效区。
    auto ptr = inlineData.data() + readIO_.offset;
    // 已分配注册缓冲时要沿用普通读的有效数据位置。
    if (state_.localbuf.valid()) {
      // 复制到前缀之后，使后续取网络传输子区间时偏移一致。
      memcpy(state_.localbuf.ptr() + state_.headLength, ptr, state_.dataLength);
    } else {
      // 无需网络缓冲时直接复制到随响应序列化的字节数组。
      result_.allocatedBuf.data.assign(ptr, ptr + state_.dataLength);
    }
  }
  // 复制完毕才计算响应校验并向批次报告完成。
  setResult(state_.dataLength);
}

// 从已固定的缓存快照完成请求，校验时仍可访问整块数据。
void AioReadJob::setCachedResult() {
  // Checksums can use the aligned range in the entry. The RDMA buffer only needs
  // the payload bytes, and inline replies copy those bytes directly from the entry.
  // 只有已分配本地缓冲的命中项需要在这里准备网络传输源。
  if (state_.localbuf.valid()) {
    // 按块内请求偏移从缓存取得有效视图。
    auto data = buffer();
    // 有效数据从注册缓冲首字节开始存放，不再复制首尾对齐区。
    memcpy(state_.localbuf.ptr(), data.data(), data.size());
  }
  // 零字节命中不增加缓存服务字节数。
  if (state_.dataLength != 0) {
    // 按有效返回范围计量，整块缓存大小不影响本次统计。
    hotChunkCacheServedBytes.addSample(state_.dataLength);
  }
  // 交由统一路径校验，缓存引用仍保留到响应准备完成。
  setResult(state_.dataLength);
}

// 按请求顺序构造任务，使并发完成时仍写回同下标的结果。
BatchReadJob::BatchReadJob(std::span<const ReadIO> readIOs, std::span<IOResult> results, ChecksumType checksumType)
    : checksumType_(checksumType) {
  // 以请求数为批次大小，调用方已按此大小准备结果数组。
  auto batchSize = readIOs.size();
  // 一次预留全部任务空间，构造期间无需反复迁移任务。
  jobs_.reserve(batchSize);
  // 每个请求对应一个独立状态和一个结果槽。
  for (auto i = 0ul; i < batchSize; ++i) {
    // 直接绑定两侧数组元素及当前批次，数组生命周期由调用协程保证。
    jobs_.emplace_back(readIOs[i], results[i], *this);
  }
}

// 为不经远端写或拉取的读准备可随响应序列化的数据。
void BatchReadJob::copyToAllocatedBuffers() {
  // 按原始任务顺序检查每项应采用的传输方式。
  for (auto &job : jobs_) {
    // 仅复制成功且有数据源的普通响应，内联块已复制，远端写和拉取另行传输。
    if (job.result().lengthInfo && (job.state().localbuf.valid() || job.state().cacheEntry) &&
        !job.readIO().rdmabuf.valid() && !job.readIO().useRDMAPull() && !job.inlineData()) {
      // 按实际成功长度复制，不能按客户端原始请求长度越过块尾。
      auto length = *job.result().lengthInfo;
      // 缓存命中可能没有本地注册缓冲，因此直接从缓存取视图。
      if (job.state().cacheEntry) {
        // 空结果无需构造指针区间，也不访问缓存末尾以外的位置。
        if (length != 0) {
          // 将缓存视图转换为响应字节数组所需的起始指针。
          auto *begin = reinterpret_cast<const uint8_t *>(job.buffer().data());
          // 复制后结果独立持有内容，后续可释放缓存引用。
          job.result().allocatedBuf.data.assign(begin, begin + length);
        }
      } else {
        // 从本地缓冲跳过对齐前缀，复用传输路径的有效区间计算。
        auto localbuf = job.rdmaBuffer(length);
        // 把该区间复制到响应拥有的数组，不暴露注册缓冲生命周期。
        job.result().allocatedBuf.data.assign(localbuf.ptr(), localbuf.ptr() + length);
      }
    }
  }
}

// 为同批中的普通响应和远端写准备数据，实际提交由服务层负责。
size_t BatchReadJob::addBufferToBatch(serde::CallContext::RDMATransmission &batch) {
  // 普通响应先从缓存或本地缓冲复制，远端写项还要用缓存命中标记选择传输起点。
  copyToAllocatedBuffers();

  // 单独统计成功加入写列表的任务数量。
  size_t writeCount = 0;
  // 累计成功加入列表的有效字节，调用方据此判断传输规模。
  size_t writeBytes = 0;
  // 每个远端写项分别验证并登记，一项失败不阻止后续组批。
  for (auto &job : jobs_) {
    // 只为成功且本地源与远端目标均有效的读构建写操作。
    if (job.result().lengthInfo && job.state().localbuf.valid() && job.readIO().rdmabuf.valid()) {
      // 使用实际有效长度，块尾短读不会写满原请求缓冲。
      auto length = *job.result().lengthInfo;
      // 取出正确起点的注册子区间，缓存和普通读的前缀不同。
      auto localbuf = job.rdmaBuffer(length);

      // 底层检查本地缓冲、远端键、远端容量和端口消息长度上限，通过后才保留缓冲引用。
      auto result = batch.add(job.readIO().rdmabuf, localbuf);
      // 组批参数无效时单独标记当前请求，不将其计入待写字节。
      if (UNLIKELY(!result)) {
        // 组批失败与稍后整批发送失败分别计量。
        rdmaWriteFails.addSample(1);
        // 此处只改当前项，若后续整批 post 失败，服务层会再覆盖所有项的长度结果。
        job.result().lengthInfo = makeError(std::move(result.error()));
      } else {
        // 仅成功登记的写操作进入计数。
        ++writeCount;
        // 加入该项实际传输长度，排除额外对齐字节。
        writeBytes += length;
      }
    }
  }
  // 按本批成功组装的远端写条数采样。
  rdmaWriteCount.addSample(writeCount);
  // 返回计划写出的总字节数，普通批读在总数为零时跳过 post。
  return writeBytes;
}

// 在响应数据与网络传输源都已独立保存后解除缓存持有。
void BatchReadJob::releaseCacheEntries() {
  // 逐项释放任务引用，同一缓存条目可能仍有其他持有者。
  for (auto &job : jobs_) {
    // 仅放弃本任务的共享所有权，此后不能再依赖之前借用的缓存视图。
    job.state().cacheEntry.reset();
  }
}

// 汇合工作线程、缓存直返和绕过磁盘路径的完成通知。
void BatchReadJob::finish(AioReadJob *job) {
  // 当前实现只计数而不按指针去重，调用方必须保证每笔恰好完成一次。
  (void)job;
  // 原子递增选出唯一达到批次大小的调用者，其他任务无需等待同伴。
  if (++finishedCount_ == jobs_.size()) {
    // 在唤醒调用方之前采样，计时区间不含后续响应传输。
    batchReadLatency.addSample(RelativeTime::now() - startTime());
    // 发布完成通知后等待协程可立即销毁批次，不再访问任何任务。
    baton_.post();
  }
}

}  // namespace hf3fs::storage
