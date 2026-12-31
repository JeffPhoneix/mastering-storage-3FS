#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <folly/Varint.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <random>
#include <set>
#include <span>
#include <vector>

#include "client/mgmtd/RoutingInfo.h"
#include "client/storage/StorageClient.h"
#include "client/storage/StorageClientImpl.h"
#include "client/storage/blob/Blob.h"
#include "client/storage/blob/ECReadInternal.h"
#include "client/storage/blob/Metrics.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/mgmtd/RoutingInfo.h"
#include "fbs/storage/Common.h"
#include "fmt/core.h"

namespace hf3fs::storage::client::blob {

// 将用户需要的直接读和解码辅助读合成实际发往各链的区间表。
static std::map<uint32_t, std::vector<IORange>> mergeReadRanges(
    const std::set<uint32_t> &unavailable,
    const std::map<uint32_t, std::vector<IORange>> &ecRanges,
    const std::map<uint32_t, std::vector<IORange>> &reconstructReadRanges) {
  // 没有直接读范围时只需保留解码输入。
  if (ecRanges.empty()) return reconstructReadRanges;
  // 不需要补读时原计划已足够，调用点通常直接借用原表。
  if (reconstructReadRanges.empty()) return ecRanges;

  // 新表只描述物理读取，原表仍用于按逻辑顺序回填。
  auto res = std::map<uint32_t, std::vector<IORange>>();
  // 逐片筛选用户请求涉及的直接读。
  for (auto &[fragmentIdx, ranges] : ecRanges) {
    // 不向已判定不可用的片发请求，其数据稍后由其他片恢复。
    if (!unavailable.contains(fragmentIdx)) {
      // 保留可读片原有区间，后面可能还要加入解码所需字节。
      res[fragmentIdx] = ranges;
    }
  }
  // 对每个解码来源追加相同片内位置的辅助读。
  for (auto &[fragmentIdx, ranges2] : reconstructReadRanges) {
    // 选源结果不能重新包含已排除的目标片。
    XLOGF_IF(FATAL, unavailable.contains(fragmentIdx), "BUG");
    // 纯辅助片在这里建立空列表，已有直接读的片则复用原列表。
    auto &ranges = res[fragmentIdx];
    // 先拼入所有补读段，允许它们与直接读相交。
    ranges.insert(ranges.end(), ranges2.begin(), ranges2.end());
    // 合并相接或重叠的区间，使同一段数据只读取一次。
    IORange::merge(ranges);
    // 每个选中的来源至少要有一段实际读取范围。
    XLOGF_IF(FATAL, ranges.empty(), "BUG");
  }

  // 返回按分片号排好序的物理读取计划。
  return res;
}

// 根据同一份路由快照识别缺片并选出足够的解码来源。
static Result<Void> getECReconstructReadRanges(const ECRead &ecRead,
                                               const std::shared_ptr<const hf3fs::client::RoutingInfo> &routingInfo,
                                               const std::map<uint32_t, std::vector<IORange>> &dataRanges,
                                               std::map<uint32_t, std::vector<IORange>> &reconstructReadRanges,
                                               std::set<uint32_t> &unavailable) {
  // 编码器决定需要多少输入，片内对齐粒度决定补读边界。
  const auto &ec = ecRead.ec;
  // 按编码时的片序查链号，数据片在前，校验片在后。
  const auto &ecChains = ecRead.ecChains;

  // 单独记录用户需要但无法直接读取的分片号。
  std::set<uint32_t> reconstructFragments;
  // 已有直接读的可用片优先作为解码输入，减少额外访问的链。
  std::set<uint32_t> includeFragments;
  // 各缺片所需的片内区间在这里汇总，供所有来源共同读取。
  std::vector<IORange> reconstructRanges;
  // 先只检查实际请求覆盖的片，未命中的链故障无需触发重建。
  for (auto &[fragmentIdx, ranges] : dataRanges) {
    // 按分片号取链，不能把分片序号直接当成链号。
    auto &chainId = ecChains.at(fragmentIdx);
    // 路由无服务目标或命中模拟故障时，改为从其他片解码。
    if (!checkChainAvailable(*routingInfo->raw(), chainId, ecRead.injectErrorChain)) {
      // 向合并计划的调用者标明应剔除的直接读。
      unavailable.insert(fragmentIdx);
      // 把缺片交给编码器作为待恢复目标。
      reconstructFragments.insert(fragmentIdx);
      // 同一片可能因覆盖写留下两段，逐段计算解码所需范围。
      for (auto &r : ranges) {
        // 向两端扩展到编码器要求的边界，最终回填时再裁剪。
        reconstructRanges.push_back(r.align(ec.alignSize));
      }
    } else {
      // 记录能复用的直接读来源，选源时优先计入它们。
      includeFragments.insert(fragmentIdx);
    }
  }

  // 所需分片均可直读时跳过全布局扫描和选源。
  if (reconstructFragments.empty()) return Void{};

  // 完整排除集合还要包含原请求没有涉及的故障片。
  std::set<uint32_t> unavailableFragments;
  // 遍历全部数据片和校验片，避免把不可用校验片选作来源。
  for (uint32_t fragmentIdx = 0; fragmentIdx < ecRead.blobMeta.totalFragments(); fragmentIdx++) {
    // 使用与首轮预判相同的分片到链映射。
    auto &chainId = ecChains.at(fragmentIdx);
    // 对候选来源应用同一份路由和模拟故障条件。
    if (!checkChainAvailable(*routingInfo->raw(), chainId, ecRead.injectErrorChain)) {
      // 这些片即使没有直接读任务也不能参与解码。
      unavailableFragments.insert(fragmentIdx);
    }
  }

  // 优先选已有直接读的片，再从其余可用片中无放回抽样，凑足 k 个不同片号。
  auto fragmentsNeeded = ec.instance->fragmentsNeeded(reconstructFragments, includeFragments, unavailableFragments);
  // 可用来源不足时不能通过减少输入来完成本次解码。
  if (!fragmentsNeeded) {
    // 对外报告当前不可恢复，让上层按可用性错误处理。
    return makeError(StorageClientCode::kNotAvailable, "too many unavailable fragments, can't reconstruct");
  }

  // 不同缺片可能需要相同片内位置，先合并再复制给来源。
  IORange::merge(reconstructRanges);
  // 每个选中片都必须提供相同位置的字节才能组合解码。
  for (auto fragmentIdx : *fragmentsNeeded) {
    // 按来源片号保存一份区间表，后续再与其直接读合并。
    reconstructReadRanges[fragmentIdx] = reconstructRanges;
  }

  // 计划生成成功，实际链状态仍需由读取结果确认。
  return Void{};
}

// 把逐片计划展开为一组连续子读，并建立按片回查结果的视图。
static Result<Void> createReads(ExecutionContextWrapper &context,
                                ECRead &ecRead,
                                const std::map<uint32_t, std::vector<IORange>> &readRanges,
                                std::map<uint32_t, std::span<ReadIO>> &reads,
                                std::vector<ReadIO> &flatReads,
                                std::vector<IOBuffer> &iobufs,
                                net::RDMABuf dataBuffer,
                                net::RDMABuf extraBuffer,
                                std::vector<net::RDMABuf> allocBufs,
                                size_t inlineReadSize) {
  // 复用本轮解析的链序，按片号区分相同块号所在的链。
  const auto &ecChains = ecRead.ecChains;
  // 同一对象的分片使用同一派生块号，由目标链区分具体分片。
  auto fragChunkId = getChunkId(ecRead.blobId, ChunkType::ECFragmentChunk);

  // 容量以区间数计，单个分片可能需要多次读取。
  size_t totalReads = 0;
  // 累加各片实际区间数，为后续所有借用地址预留空间。
  for (auto &[fragmentIdx, ranges] : readRanges) totalReads += ranges.size();
  // Exact reserves: the per-fragment spans below alias into flatReads and the ReadIOs
  // hold IOBuffer pointers into iobufs, so neither may reallocate.
  // 后续按片建立的视图指向此数组，追加时不能再搬迁。
  flatReads.reserve(totalReads);
  // 子读保存包装对象的地址，即使全走注册内存也要能一次容纳。
  iobufs.reserve(totalReads);

  // 按申请顺序逐个消费独立的辅助缓冲块。
  size_t allocIdx = 0;
  // 同片子读连续追加，便于完成后按片号查找其中任一段。
  for (auto &[fragmentIdx, ranges] : readRanges) {
    // 片号乘片长得到其在全局坐标中的基址。
    auto fragmentOffset = fragmentIdx * ecRead.ec.fragmentLength;
    // 记下首个子读下标，构造视图时从此处开始。
    auto fragmentBegin = flatReads.size();
    // 按预分配时相同的顺序为每个区间选择接收位置。
    for (auto range : ranges) {
      // 默认空视图让小段辅助数据随响应内联返回。
      net::RDMABuf buf;
      // 将片内范围还原到全局，只有整段落入输出区才能直接写入。
      if (ecRead.dataRange.contains(IORange(fragmentOffset + range.offset, range.length))) {
        // 减去输出区的逻辑起点，得到相对于缓冲区首字节的偏移。
        buf = dataBuffer.subrange(fragmentOffset + range.offset - ecRead.dataRange.offset, range.length);
        // 计划内的直接读必须能截取到完整目标视图。
        XLOGF_IF(FATAL, !buf, "BUG");
      // 超过内联阈值的区外读需要单独的注册空间。
      } else if (range.length > inlineReadSize) {
        // 优先切取输出区后的剩余空间，容量不足时游标不前进。
        buf = extraBuffer.takeFirst(range.length);
        // 尾部放不下完整区间时改用预先申请的独立块。
        if (!buf) {
          // 独立块耗尽说明预估容量与实际分配顺序不一致。
          XLOGF_IF(FATAL, allocIdx >= allocBufs.size(), "BUG: ran out of allocated buffers");
          // 每个未能复用尾部的大区间消耗一个独立块。
          buf = allocBufs[allocIdx++];
        }
        // 大段辅助读不能以空视图继续提交。
        XLOGF_IF(FATAL, !buf, "BUG");
      }
      // 只有实际分到注册内存的子读才需要缓冲区包装对象。
      if (buf) {
        // 将包装对象留在外层数组中，确保等待底层读取时仍有效。
        iobufs.emplace_back(buf);
      }
      // 以片内偏移创建子读，空地址和空包装指针表示取内联载荷。
      flatReads.push_back(context.client.createReadIO(ecChains.at(fragmentIdx),
                                                      fragChunkId,
                                                      range.offset,
                                                      range.length,
                                                      buf ? buf.ptr() : nullptr,
                                                      buf ? &iobufs.back() : nullptr));
    }
    // 保存该片在连续数组中的借用范围，后续只读取这些子请求的结果。
    reads[fragmentIdx] = std::span<ReadIO>(flatReads.data() + fragmentBegin, ranges.size());
  }

  // 此时只完成请求组装，尚未提交任何分片读取。
  return Void{};
}

// 对每个逻辑区间先找直读结果，找不到时才解码，返回值只校验交付的字节。
static Result<ChecksumInfo> finishRead(const ECRead &ecRead,
                                       uint32_t fragmentIdx,
                                       const IORange &range,
                                       const std::map<uint32_t, std::span<ReadIO>> &reads,
                                       net::RDMABuf dataBuffer,
                                       ChecksumType checksumType) {
  // 片长和解码对齐粒度沿用生成读取计划时的值。
  const auto &ec = ecRead.ec;

  // 目标片在分片序列中的起点由片号确定。
  auto fragmentOffset = fragmentIdx * ec.fragmentLength;
  // 叠加片内偏移还原这段数据的全局位置。
  auto offset = range.offset + fragmentOffset;
  // 输出缓冲区以包围范围起点为零，截取恰好需要交付的字节。
  auto buffer = dataBuffer.subrange(offset - ecRead.dataRange.offset, range.length);
  // 无法取得目标视图说明拆片范围与输出空间不一致。
  XLOGF_IF(FATAL, !buffer, "No RDMA buffer");

  // 先检查目标片自身是否有可直接使用的结果。
  auto fragmentIter = reads.find(fragmentIdx);
  // 目标片未被排除时，实际读段可能因辅助读而扩大。
  if (fragmentIter != reads.end()) {
    // 遍历该片的所有物理读段，寻找完整覆盖逻辑区间的一段。
    for (const auto &read : fragmentIter->second) {
      // 读请求的偏移和长度仍使用片内坐标。
      auto readRange = IORange(read.offset, read.length);
      // 只有整段包含才能从同一份响应中连续取出目标数据。
      if (readRange.contains(range)) {
        // 统一记录实际载荷起点，下面区分注册区和内联响应。
        uint8_t *src = nullptr;
        // 有接收地址时直接在子读缓冲区内定位。
        if (read.data) {
          // 跳过合并读取时多读的前缀字节。
          src = read.data + range.offset - readRange.offset;
        } else {
          // 内联载荷必须覆盖完整物理读段，才能按片内差值偏移。
          XLOGF_IF(FATAL, read.result.allocatedBuf.data.size() != read.length, "BUG");
          // 从响应持有的字节中截取逻辑区间的起点。
          src = (uint8_t *)read.result.allocatedBuf.data.data() + range.offset - readRange.offset;
        }
        // 子读已经落在最终位置时省去一次复制。
        if (src != buffer.ptr()) {
          // 仅复制目标字节，不能让辅助区间覆盖相邻输出。
          memcpy(buffer.ptr(), src, range.length);
        }
        // 对实际交付区间计算校验值，排除合并时额外读取的字节。
        return ChecksumInfo::create(checksumType, src, range.length);
      }
    }
  }

  // 找不到直接来源时按选源阶段相同的对齐规则还原解码区间。
  auto reconstructRange = range.align(ec.alignSize);
  // 解码输入只借用子读的字节，实际存储由响应或注册区持有。
  std::vector<erasure_coding::FragmentRef> availableFragments;
  // 遍历实际读回的来源片，此处循环变量表示来源而非待恢复片。
  for (const auto &[fragmentIdx, readFragment] : reads) {
    // 在每个来源片中查找覆盖整个对齐区间的读段。
    for (const auto &read : readFragment) {
      // 以物理请求边界判断该段能否提供等长解码输入。
      auto readRange = IORange(read.offset, read.length);
      // 仅部分相交的读段不能单独作为这个区间的解码来源。
      if (readRange.contains(reconstructRange)) {
        // 保存对齐后输入的首地址，供下方构造借用视图。
        uint8_t *src = nullptr;
        // 注册缓冲区可能含有更早的直接读数据。
        if (read.data) {
          // 从该物理段内跳到解码所需的对齐起点。
          src = read.data + reconstructRange.offset - readRange.offset;
        } else {
          // 校验内联响应大小，避免引用超过载荷末尾的字节。
          XLOGF_IF(FATAL, read.result.allocatedBuf.data.size() != read.length, "BUG");
          // 用同样的片内偏移差定位内联解码输入。
          src = (uint8_t *)read.result.allocatedBuf.data.data() + reconstructRange.offset - readRange.offset;
        }
        // 记录真实来源片号、等长区间和编码参数，使解码器能识别各行。
        availableFragments.push_back({{fragmentIdx, reconstructRange.length, ecRead.blobMeta.encodingArgs()},
                                      {src, src + reconstructRange.length}});
      }
    }
  }

  // 各来源提供相同片内偏移和长度的字节，目标片号取自外层参数。
  auto result = ec.instance->reconstruct(fragmentIdx, {availableFragments.begin(), availableFragments.end()});
  // 已完成选源和响应检查却解码失败时按内部异常记录致命日志。
  if (!result) {
    XLOGF(FATAL,
          "Failed to reconstruct fragment {} of blob {}@{} error: {}",
          fragmentIdx,
          ecRead.blobId,
          ecRead.chainId,
          result.error());
    // 上面的 FATAL 会终止进程，事务层不能依靠这里的错误码重试解码。
    return makeError(StorageClientCode::kFoundBug, "Failed to reconstruct fragment");
  }

  // 跳过向下对齐额外恢复的前缀，取回原请求起点。
  auto src = result.value()->getRef().data.data() + range.offset - reconstructRange.offset;
  // 只回填原长度，避免把对齐补读或覆盖区写入用户结果。
  memcpy(buffer.ptr(), src, range.length);
  // 在解码结果释放前计算这段实际输出的校验值。
  return ChecksumInfo::create(checksumType, src, range.length);
}

// Verify reconstructed data against the blob checksum stored in BlobMeta.
//
// BlobMeta.checksum is the CRC of the original blob data. Encoding is systematic, so
// with the zero padding appended it equals the in-order combination of all data
// fragment CRCs (same equation as verifyFragmentChecksums in Encode.cc). During
// reconstruct we hold full copies of the fragments read for decoding plus the
// reconstructed fragment itself, so any data fragment that was not read can be
// recomputed locally from the fragments at hand -- no extra IO is needed.
// 显式修复分片时尽量用现有完整分片复算原对象校验值，无需再发读请求。
static Result<Void> verifyBlobChecksumForReconstruct(const ECRead &ecRead,
                                                     const std::map<uint32_t, std::span<ReadIO>> &reads,
                                                     net::RDMABuf dataBuffer) {
  // 元数据提供数据片数、原始对象长度和编码时记录的校验值。
  const auto &blobMeta = ecRead.blobMeta;
  // 复算时必须采用原对象的校验算法。
  auto checksumType = blobMeta.checksum.type;
  // 元数据未记录校验算法时直接跳过，返回成功不代表执行了比对。
  if (checksumType == ChecksumType::NONE) return Void{};

  // 取本次读已解析的编码器，供缺失数据片的本地重算使用。
  const auto &ec = ecRead.ec;
  // 以包含尾部填充的统一片长判断哪些输入完整。
  const auto fragmentLength = ec.fragmentLength;

  // full fragments held in memory: the fragments read for decoding ...
  // 按片号去重并保存借用指针，指向本轮仍存活的载荷。
  std::map<uint32_t, uint8_t *> fragments;
  // 先扫描各来源片实际发出的请求。
  for (const auto &[fragmentIdx, readFragment] : reads) {
    // 同片可能有多个区间，这里仅采纳单次完整读片的结果。
    for (const auto &read : readFragment) {
      // 起点非零或长度不足整片的结果无法直接用于整片校验。
      if (read.offset != 0 || read.length != fragmentLength) continue;
      // 有接收地址时直接借用该片完整缓冲区。
      if (read.data) {
        // 按真实片号登记地址，后面按数据片顺序查找。
        fragments[fragmentIdx] = read.data;
      } else {
        // 内联结果宣称整片成功时，载荷长度必须与请求一致。
        XLOGF_IF(FATAL, read.result.allocatedBuf.data.size() != read.length, "BUG");
        // 借用子读结果内的存储，校验期间不能释放子读数组。
        fragments[fragmentIdx] = (uint8_t *)read.result.allocatedBuf.data.data();
      }
    }
  }
  // ... plus the reconstructed target fragment sitting in the caller's buffer
  // (readEC rejects reconstruct with overwrite, so dataBuffer has no overwrite hole)
  // 请求正好覆盖一个边界对齐的整片时，输出区也能作为解码来源。
  if (ecRead.readRange.length == fragmentLength && ecRead.readRange.offset % fragmentLength == 0) {
    // 以全局偏移反算目标片号，同一片已直读时覆盖其旧指针。
    fragments[ecRead.readRange.offset / fragmentLength] =
        dataBuffer.ptr() + (ecRead.readRange.offset - ecRead.dataRange.offset);
  }

  // 不足数据片数就无法从手头输入复算所有缺少的数据片。
  if (fragments.size() < blobMeta.dataFragments) {
    // not enough fragments in hand to recompute the missing data fragments, e.g. the
    // target fragment was read directly because its origin chain is available again
    XLOGF(INFO,
          "Skip blob {}@{} checksum verification on reconstruct, only {} fragments in hand, need {}",
          ecRead.blobId,
          ecRead.chainId,
          fragments.size(),
          blobMeta.dataFragments);
    // 此分支允许跳过整对象比对，目标片可用并不等于已验证全对象。
    return Void{};
  }

  // 为后续可能发生的多次本地解码准备共享输入视图。
  std::vector<erasure_coding::FragmentRef> availableFragments;
  // 遍历已去重的完整分片，既可包含数据片也可包含校验片。
  for (auto &[fragmentIdx, data] : fragments) {
    // 为每片附带编码参数并限定输入为完整片长。
    availableFragments.push_back(
        {{fragmentIdx, fragmentLength, blobMeta.encodingArgs()}, {data, data + fragmentLength}});
  }

  // 从空串校验值开始，按原始字节顺序逐片追加。
  auto combined = ChecksumInfo::create(checksumType, (uint8_t *)nullptr, 0);
  // 只拼接数据片，校验片可参与解码但不属于原始载荷。
  for (uint32_t fragmentIdx = 0; fragmentIdx < blobMeta.dataFragments; fragmentIdx++) {
    // 暂存本轮数据片的校验值，直接读取和本地恢复共用合并逻辑。
    ChecksumInfo crc;
    // 若已有完整内容则无需再次调用解码器。
    if (auto iter = fragments.find(fragmentIdx); iter != fragments.end()) {
      // 对整片求值，最后一片可能包含编码时补入的零。
      crc = ChecksumInfo::create(checksumType, iter->second, fragmentLength);
    } else {
      // 用已有分片临时恢复缺少的数据片，仅用于这次校验。
      auto result = ec.instance->reconstruct(fragmentIdx, {availableFragments.begin(), availableFragments.end()});
      // 来源数足够仍无法重算时，不能继续拼接不完整的校验值。
      if (!result) {
        XLOGF(DFATAL,
              "Failed to recompute data fragment {} of blob {}@{} for checksum verification, error: {}",
              fragmentIdx,
              ecRead.blobId,
              ecRead.chainId,
              result.error());
        // 区分本地解码失败与稍后的校验值实际不相等。
        return makeError(StorageClientCode::kFoundBug, "failed to recompute data fragment");
      }
      // 在解码结果仍持有内存时取得片内容的引用。
      auto ref = result.value()->getRef();
      // 解码器必须返回完整片长，才能与其他数据片等长拼接。
      XLOGF_IF(FATAL, ref.data.size() != fragmentLength, "BUG");
      // 趁临时片仍有效计算校验值，无需保留整片到下一轮。
      crc = ChecksumInfo::create(checksumType, ref.data.data(), fragmentLength);
    }
    // 按追加段的字节数合并，算法不兼容等错误立即上报。
    RETURN_ON_ERROR(combined.combine(crc, fragmentLength));
  }

  // extend the blob checksum with the zero padding CRC so both sides cover
  // dataFragments * fragmentLength bytes, same as verifyFragmentChecksums
  // 复制元数据中的原始校验值，追加填充时不修改共享元数据。
  auto expected = blobMeta.checksum;
  // 总数据片容量减去对象实际长度即为尾部补零数。
  uint32_t paddingZeros = fragmentLength * blobMeta.dataFragments - blobMeta.length;
  // 恰好整除时两侧已覆盖相同长度，免去补零运算。
  if (paddingZeros > 0) {
    // paddingZeros < dataFragments <= 255 since fragmentLength = ALIGN_UPPER(length, dataFragments) / dataFragments
    // 复用固定零数组，只取编码时实际追加的前若干字节。
    static constexpr std::array<uint8_t, 255> kZeros{};
    // 超过零数组容量说明片长或分片数不满足预期约束。
    XLOGF_IF(FATAL, paddingZeros > kZeros.size(), "BUG");
    // 用与原对象相同的算法计算填充部分的校验值。
    auto paddingCRC = ChecksumInfo::create(checksumType, kZeros.data(), paddingZeros);
    // 将填充追加到期望值一侧，使两边都覆盖所有完整数据片。
    RETURN_ON_ERROR(expected.combine(paddingCRC, paddingZeros));
  }

  // 比较按片序重算的结果和含补零的期望值。
  if (combined != expected) {
    XLOGF(DFATAL,
          "Blob {}@{} reconstruct checksum mismatch, combined data fragment checksum {} != {}, meta {}",
          ecRead.blobId,
          ecRead.chainId,
          combined,
          expected,
          blobMeta);
    // 校验不一致时阻止修复流程把该结果继续写入目标链。
    return makeError(StorageClientCode::kChecksumMismatch, "blob checksum mismatch on reconstruct");
  }
  // 比对的是按序拼接的数据片总校验值，未单独比对校验片内容。
  return Void{};
}

// 执行一次纠删读，支持普通范围读、保留未覆盖旧数据及显式分片修复。
CoTryTask<ECReadResult> StorageClientBlobImpl::readEC(ExecutionContextWrapper &context,
                                                      flat::ChainId chainId,
                                                      const ChunkId &blobId,
                                                      const BlobMeta &blobMeta,
                                                      uint32_t readOffset,
                                                      uint32_t readLength,
                                                      uint32_t overwriteOffset,
                                                      uint32_t overwriteLength,
                                                      net::RDMABuf &rdmabuf,
                                                      bool reconstruct) {
  // 按调用计入纠删读取次数，包括随后提前返回的尝试。
  num_read_ec.addSample(1, context.requestTagSet);

  // 同一事务跨轮保留缺片或版本冲突时的元数据 ETag，显式修复另按请求快照处理。
  if (!reconstruct && context.unexpectedEtags.contains(blobMeta.etag)) {
    XLOGF(DFATAL, "blob {}@{} etag is still {} after retry, {}", blobId, chainId, blobMeta.etag, blobMeta);
    // 重探仍命中已记录的 ETag 时不再读片，kFoundBug 默认退出事务重试。
    co_return makeError(StorageClientCode::kFoundBug);
  }
  // Reconstruct reads the on-disk fragment as-is; an overwrite hole makes no sense here
  // and would break verifyBlobChecksumForReconstruct, which assumes dataBuffer holds
  // exactly the on-disk target fragment.
  // 显式修复要求完整还原目标片，不能同时跳过覆盖区。
  if (reconstruct && overwriteLength != 0) {
    XLOGF(DFATAL, "reconstruct blob {}@{} with overwrite {}+{}", blobId, chainId, overwriteOffset, overwriteLength);
    // 组合参数无效时在申请缓冲区前退出。
    co_return makeError(StorageClientCode::kInvalidArg, "reconstruct with overwrite");
  }

  // 只有从零开始、覆盖对象全长且没有写入空洞时才可直接比对整对象校验值。
  auto fullRead = readOffset == 0 && readLength == blobMeta.length && overwriteLength == 0;
  // Holds DMA-pool buffers allocated during this call. Lifetime:
  //   - caller provided rdmabuf: freed before return (data already copied to user buffer)
  //   - caller did NOT provide rdmabuf: returned via ECReadResult, kept alive by caller
  //     while it uses `rdmabuf` (which aliases into the first allocated block).
  // 用唯一所有者管理本轮池分配，提前返回时随协程局部对象释放。
  std::unique_ptr<Allocation> allocHolder;
  // Saved before rdmabuf may be overwritten to alias into allocHolder.
  // 先记住入口是否已有缓冲区，后续可能把引用改成池内视图。
  bool callerProvidedBuf = static_cast<bool>(rdmabuf);
  // 无旧字节需要读取时跳过布局解析和分片请求。
  if (readLength == 0) {
    // 纯覆盖写若未提供内存，仍需为待写数据准备连续空间。
    if (overwriteLength != 0 && !rdmabuf) {
      // Allocate a single contiguous buffer spanning [overwriteOffset, overwriteOffset+overwriteLength).
      // Lifetime: allocHolder → ECReadResult.alloc; rdmabuf aliases into allocHolder.
      // 从零预留到覆盖终点，调用者可以按写偏移放置新字节。
      auto allocResult = co_await allocateDma(context, {{overwriteOffset + overwriteLength}});
      // 分配失败或等待超时时没有有效视图可交付。
      CO_RETURN_ON_ERROR(allocResult);
      // 接管分配对象，避免局部申请结果销毁时归还池内存。
      allocHolder = std::move(*allocResult);
      // 通过引用向调用者暴露首块，所有权随返回结果转移。
      rdmabuf = allocHolder->bufs()[0];
    }
    // 覆盖前没有读到旧数据，使用空串作为合并起点。
    auto checksum1 = ChecksumInfo::create(ChecksumType::CRC32C, (uint8_t *)nullptr, 0);
    // 覆盖后也没有旧数据，后缀校验同样为空。
    auto checksum2 = ChecksumInfo::create(ChecksumType::CRC32C, (uint8_t *)nullptr, 0);
    // 一并交出空校验值和可能为写入申请的空间。
    co_return ECReadResult{checksum1, checksum2, std::move(allocHolder)};
  }

  // 读取范围使用全局字节坐标，修复请求可超出原始数据区。
  auto readRange = IORange(readOffset, readLength);
  // 覆盖范围描述写入方稍后自行填入的部分。
  auto overwriteRange = IORange(overwriteOffset, overwriteLength);
  // 输出空间同时容纳保留的旧数据和待写入的新数据。
  auto dataRange = readRange.merge(overwriteRange);
  // 读取非空数据前检查对象编号能否合法派生分片块号。
  if (!isBlobId(blobId)) {
    // 非对象编号不能进入分片路由。
    co_return makeError(StorageClientCode::kInvalidArg, "not valid blob id");
  }
  // 对已有接收区先检查请求读取长度，完整输出范围还要由后面的截取决定。
  if (rdmabuf && rdmabuf.size() < readLength) {
    // 注册空间连待读字节都放不下时返回参数错误。
    co_return makeError(StorageClientCode::kInvalidArg, "buffer too small");
  }

  // 尝试将连续前缀留给最终输出，截取失败会得到空视图。
  auto dataBuffer = rdmabuf.first(dataRange.length);
  // 默认没有可借用的额外空间。
  auto extraBuffer = net::RDMABuf{};
  // 只有传入视图长于输出范围才存在可复用尾部。
  if (rdmabuf.size() > dataRange.length) {
    // 剩余字节作为辅助片暂存区，与输出前缀分开使用。
    extraBuffer = rdmabuf.subrange(dataRange.length, rdmabuf.size() - dataRange.length);
  }
  // 聚合本次读的引用和区间，链列表与编码信息随后填充。
  auto ecRead = ECRead{chainId, blobId, blobMeta, readRange, overwriteRange, dataRange, {}, {}, {}};
  {
    // 用元数据编码参数取得缓存实例、对齐粒度和统一片长。
    auto ec = blobMeta.getErasureCode();
    // 编码参数无效时无法拆分字节范围。
    CO_RETURN_ON_ERROR(ec);
    // 将布局保留在本轮上下文，避免各阶段反复计算。
    ecRead.ec = std::move(*ec);
  }

  // 固定本轮使用的路由快照，链映射和可用性预判使用同一版本。
  const auto routing = getCurrentRoutingInfo();
  {
    // 按元数据的链表版本、起始位置和打乱种子恢复分片链序列。
    auto ecChains = blobMeta.ecChains(routing);
    // 缺少路由或无法解析链表时将错误交回事务层。
    CO_RETURN_ON_ERROR(ecChains);
    // 保存按片号索引的链列表供拆片后选源。
    ecRead.ecChains = std::move(*ecChains);
  }

#ifndef NDEBUG
  // 调试构建可在本次读内模拟部分链不可用。
  if (config_.fault_injection_ec_read()) {
    // 先统计真实不可用数量，估算剩余容错空间。
    auto unavailableChains = 0;
    // 遍历布局中所有数据链和校验链。
    for (auto &chainId : ecRead.ecChains) {
      // 传空故障集合以便只检查路由公开状态。
      if (!checkChainAvailable(*routing->raw(), chainId, {})) {
        // 每个无可服务目标的链位置占用一份容错额度。
        unavailableChains++;
      }
    }
    // 真实故障数少于校验片数才追加模拟故障。
    if (unavailableChains < ecRead.blobMeta.parityFragments) {
      // 复制链序列用于洗牌，原始片号映射必须保持不变。
      auto chains = ecRead.ecChains;
      // 用当前事务上下文的种子初始化伪随机序列。
      auto rng = std::mt19937_64(context.randomSeed);
      // 打乱候选顺序，随后从前部取出模拟故障链。
      std::shuffle(chains.begin(), chains.end(), rng);
      // 用剩余校验片数限制抽取次数，候选中仍可能包含已故障链。
      auto numInjection = ecRead.blobMeta.parityFragments - unavailableChains;
      // 按预算逐个选取打乱后的链号。
      for (auto i = 0; i < numInjection; i++) {
        // 仅加入本轮排除集合，不改变其他事务的路由视图。
        ecRead.injectErrorChain.insert(chains[i]);
      }
    }
  }
#endif

  // TODO(perf): these per-fragment range maps (plus the `reads` span map below) allocate
  // one tree node per fragment and one inner vector per fragment on every read. All fill
  // sites insert in ascending fragment order and the inner vectors hold at most 2 ranges
  // outside reconstruct, so folly::sorted_vector_map<uint32_t, folly::small_vector<IORange, 2>>
  // would cut this to ~2 allocations per read. Needs care in the reconstruct paths
  // (mergeReadRanges / getECReconstructReadRanges / finishRead).
  // 原始分片区间表保留逻辑顺序，重建额外读取不应计入交付长度。
  std::map<uint32_t, std::vector<IORange>> ecRanges;
  // 拆出各片需要保留的旧字节，剔除将被覆盖的部分。
  CO_RETURN_ON_ERROR(getECRanges(ecRead, ecRanges));

  // 按来源片号记录解码必须补读的片内范围。
  std::map<uint32_t, std::vector<IORange>> reconstructReadRanges;
  // 保存无法直读的目标片号，合并计划时去掉其物理请求。
  std::set<uint32_t> unavailable;
  // 是否解码取决于所需链的可用性，即使显式修复也可从已恢复服务的原链直读。
  auto getReconstructRes = getECReconstructReadRanges(ecRead, routing, ecRanges, reconstructReadRanges, unavailable);
  // 无法凑足解码来源时不再分配或提交部分请求。
  if (!getReconstructRes) {
    // 记录计划阶段就已无法恢复的尝试。
    num_ec_cannot_reconstruct.addSample(1, context.requestTagSet);
    // 保留选源阶段返回的错误码，让事务层决定后续动作。
    CO_RETURN_ERROR(getReconstructRes);
  }
  // fast path: no reconstruction, use ecRanges directly without copying the map
  // 仅需要辅助读时才填充独立的物理计划。
  std::map<uint32_t, std::vector<IORange>> mergedReadRanges;
  // 有解码来源说明至少一个目标片无法直接读取。
  if (!reconstructReadRanges.empty()) {
    // 过滤不可用片并将同片直接读与补读去重。
    mergedReadRanges = mergeReadRanges(unavailable, ecRanges, reconstructReadRanges);
  }
  // 无需重建时直接引用原表，避免复制每片区间。
  const auto &readRanges = reconstructReadRanges.empty() ? ecRanges : mergedReadRanges;
  // 只有确实安排了辅助读取才统计重建开销。
  if (!reconstructReadRanges.empty()) {
    // 按本次纠删调用计一次，即使多个目标片同时缺失。
    num_ec_reconstruct.addSample(1, context.requestTagSet);
    // 累加合并计划的物理请求字节数。
    auto totalReadSize = 0ull;
    // 单独计数完全位于原读范围之外的来源片。
    auto overheadChunks = 0ull;
    // 逐片统计实际计划，合并后同片只计一次。
    for (auto &[fragmentIdx, ranges] : readRanges) {
      // 取固定片长以便恢复该片在全局的位置。
      auto fragmentLength = ecRead.ec.fragmentLength;
      // 用整片覆盖范围判断是否属于额外来源。
      auto fragmentRange = IORange(fragmentIdx * fragmentLength, fragmentLength);
      // 与原始读区间完全不相交才计作额外分片。
      if (!readRange.intersect(fragmentRange)) {
        // 同片即使有多个子区间也只增加一次。
        overheadChunks += 1;
      }
      // 字节开销则需要逐段累加所有实际请求。
      for (auto &range : ranges) {
        // 直接读与辅助读重叠的部分已经合并，不重复计算。
        totalReadSize += range.length;
      }
    }
    // 用物理字节数减去包围范围扣除覆盖区后的长度，差值最低取零。
    auto overheadBytes = totalReadSize > (dataRange.length - overwriteRange.length)
                             ? totalReadSize - (dataRange.length - overwriteRange.length)
                             : 0;
    // 记录该统计口径下的有效字节基数。
    ec_reconstruct_read_bytes.addSample(dataRange.length - overwriteRange.length, context.requestTagSet);
    // 单独记录为解码多请求的字节数。
    ec_reconstruct_read_overhead_bytes.addSample(overheadBytes, context.requestTagSet);
    // 以物理计划中的不同片号数计量访问规模。
    ec_reconstruct_read_chunks.addSample(readRanges.size(), context.requestTagSet);
    // 区分总访问片数与完全在请求范围外的片数。
    ec_reconstruct_read_overhead_chunks.addSample(overheadChunks, context.requestTagSet);
  }
  // Enumerate per-fragment buffers needed for ranges > inlineReadSize, after
  // exhausting extraBuffer. Allocate each as a separate block (non-contiguous).
  //
  // Lifetime of allocated buffers:
  //   - dataBuffer (if !rdmabuf):  aliased by `rdmabuf`, returned via ECReadResult,
  //     caller must keep ECReadResult alive while using the rdmabuf reference.
  //   - per-fragment bufs (allocBufs): consumed in createReads(), data copied to
  //     dataBuffer by finishRead(); freed before return if caller provided rdmabuf,
  //     otherwise returned via ECReadResult.
  // 读取本次区外辅助段允许内联返回的最大字节数。
  auto inlineReadSize = config_.ec_inline_read_size();
  // 按实际消费顺序列出需向池申请的各块容量。
  std::vector<uint32_t> sizes;
  // 缺少完整输出视图时首块必须能连续容纳整个输出范围。
  if (!dataBuffer) sizes.push_back(dataRange.length);
  // 只用计数模拟尾部消耗，保留原视图供真正组装请求时切取。
  uint32_t extraRemaining = extraBuffer.size();
  // 依照物理计划顺序预估各片注册内存需求。
  for (auto &[fragmentIdx, ranges] : readRanges) {
    // 同片有多段时分别判断能否直接落入输出区。
    for (auto &range : ranges) {
      // 仅无法完整直写且超过内联阈值的区间需要额外注册内存。
      if (!ecRead.dataRange.contains(IORange(fragmentIdx * ecRead.ec.fragmentLength + range.offset, range.length)) &&
          range.length > inlineReadSize) {
        // 尾部能装下整段才可以复用，不能把一个子读拆到两个地址。
        if (extraRemaining >= range.length) {
          // 扣除这段容量，后续读段只能使用尚未分配的尾部。
          extraRemaining -= range.length;
        } else {
          // 尾部不足时申请独立块，剩余空间仍可供后面较小的段使用。
          sizes.push_back(range.length);
        }
      }
    }
  }
  // 仅保存辅助块视图，实际分配仍统一由持有者管理。
  std::vector<net::RDMABuf> allocBufs;
  // 所有数据都有落点或可内联时跳过池申请。
  if (!sizes.empty()) {
    // 批量申请各块，不能立即满足时通过事务上下文等待池分配。
    auto allocResult = co_await allocateDma(context, sizes);
    // 分配超时或失败时不提交任何子读。
    CO_RETURN_ON_ERROR(allocResult);
    // 跨分片读取和解码持有全部已申请内存。
    allocHolder = std::move(*allocResult);
    // 借用分配结果中的视图列表，顺序与容量清单一致。
    auto &bufs = allocHolder->bufs();
    // 从首块开始分配用途，输出区可能先消费一个位置。
    size_t bi = 0;
    // 当入口没有可用的完整输出前缀时启用首块。
    if (!dataBuffer) {
      // Caller did not provide rdmabuf: the first allocated block becomes the
      // dataBuffer and rdmabuf aliases into allocHolder. Caller must keep
      // allocHolder alive while using rdmabuf.
      // 将连续首块留作所有逻辑区间的最终落点。
      dataBuffer = bufs[bi++];
      // 更新调用者引用，使用这块内存时必须保留对应分配对象。
      rdmabuf = dataBuffer;
    }
    // 将尚未消费的独立块按申请顺序转交给组装阶段。
    while (bi < bufs.size()) {
      // 每个视图对应一个尾部空间无法容纳的大段辅助读。
      allocBufs.push_back(bufs[bi++]);
    }
  }

  // create reads
  // 包装对象数组在等待期间持有子读引用的注册缓冲区描述。
  std::vector<IOBuffer> iobufs;
  // 连续保存所有物理子读及其返回结果，供一次批量提交。
  std::vector<ReadIO> flatReads;
  // 按片号索引连续数组中的子区间，避免复制请求或响应。
  std::map<uint32_t, std::span<ReadIO>> reads;
  // 按预估顺序切分输出区、尾部和独立块，构造分片请求。
  CO_RETURN_ON_ERROR(createReads(context,
                                 ecRead,
                                 readRanges,
                                 reads,
                                 flatReads,
                                 iobufs,
                                 dataBuffer,
                                 extraBuffer,
                                 std::move(allocBufs),
                                 inlineReadSize));

  // Single span submission for all fragments (one suspend/resume of this transaction
  // instead of one per fragment); fault injection and delay are applied inside batchRead.
  // 等待整批子读回填，链不可用时请求快速失败，本轮不会根据失败响应临时换源。
  co_await context.batchRead({flatReads.begin(), flatReads.end()}, true);

  // 先核验所有来源的状态、版本标记和长度，再用它们回填或解码。
  for (auto &[fragmentIdx, readFragment] : reads) {
    // 没有物理子读的视图无需检查。
    if (readFragment.empty()) {
      // 转到下一来源片，不能对空视图取首元素。
      continue;
    }
    // 同片分段读取时每个响应都要独立验证。
    for (auto &read : readFragment) {
      // 从子读结果取得底层传输或校验错误。
      auto status = read.status();
      // 失败响应没有可用长度，先按错误类型分流。
      if (!status) {
        // 分片消失可能是探测元数据后对象已被删除或改写。
        if (status.code() == StorageClientCode::kChunkNotFound) {
          XLOGF(ERR,
                "Failed to read blob {}@{} fragment {}@{}, chunk not found, need retry",
                blobId,
                chainId,
                fragmentIdx,
                read.chainId());
          // 显式修复需要由上层重查元数据，区分已删除和仍应存在的分片。
          if (reconstruct) {
            // reconstructImpl 复查不到元数据就以零字节成功收尾，仍有元数据则触发致命检查。
            co_return makeError(StorageClientCode::kChunkNotFound);
          }
          // 记录本轮元数据的 ETag，若事务获准重试且重探仍为纠删布局，入口会复查它。
          context.unexpectedEtags.insert(blobMeta.etag);
          // 请求事务等待后重试，重新探测当前存储形态。
          co_return makeError(StorageClientCode::kTxnWaitAndRetry);
        }
        XLOGF(ERR,
              "Failed to read blob {}@{} fragment {}@{}, error {}",
              blobId,
              chainId,
              fragmentIdx,
              read.chainId(),
              status);
        // 其他分片错误保留原状态，不擅自判定元数据过期。
        co_return makeError(status);
      }

      // 比较每个来源与本轮元数据的版本标记，避免拼接不同代的数据。
      if (read.result.etag != blobMeta.etag) {
        XLOGF(ERR,
              "Blob {}@{} fragment {} on chain {}, etag {} != {}, need retry",
              blobId,
              chainId,
              fragmentIdx,
              read.chainId(),
              read.result.etag,
              blobMeta.etag);
        // 显式修复按指定元数据工作，版本变化须交给修复调用方处理。
        if (reconstruct) {
          // shouldn't happen
          XLOGF(DFATAL,
                "reconstruct {}@{} fragment {}@{}, etag {} != {}, meta {}",
                blobId,
                chainId,
                fragmentIdx,
                read.chainId(),
                read.result.etag,
                blobMeta.etag,
                blobMeta);
          // 修复调用方保留此错误码，toTransactionError 再把它转成等待重试信号。
          co_return makeError(StorageClientCode::kChunkETagMismatch);
        }
        // 普通事务跨轮保留这份已失配的元数据标记。
        context.unexpectedEtags.insert(blobMeta.etag);
        // 放弃本轮所有片的组合结果，交给事务重试。
        co_return makeError(StorageClientCode::kTxnWaitAndRetry);
      }

      // 分片范围已按布局确定，成功响应必须恰好读满请求长度。
      if (read.length != *read.result.lengthInfo) {
        XLOGF(DFATAL,
              "Blob {}@{} fragment {} on chain {}, read length {} != {}",
              blobId,
              chainId,
              fragmentIdx,
              read.chainId(),
              read.length,
              *read.result.lengthInfo);
        // 长度异常时不允许后续按请求长度读取未填满的缓冲区。
        co_return makeError(StorageClientCode::kFoundBug);
      }
    }
  }

  // 使用片长把片内起点换回全局坐标，判断是否位于覆盖区之后。
  auto fragmentLength = ecRead.ec.fragmentLength;
  // 第一段累计覆盖前的旧数据，普通读则累计全部逻辑数据。
  auto checksum1 = ChecksumInfo::create(ChecksumType::CRC32C, (uint8_t *)nullptr, 0);
  // 第二段只累计覆盖后的旧数据，写路径会在两者间插入新数据校验值。
  auto checksum2 = ChecksumInfo::create(ChecksumType::CRC32C, (uint8_t *)nullptr, 0);

  // 逻辑字节计数排除辅助读和被覆盖的旧字节。
  size_t bytes = 0;
  // 按原计划的片号递增顺序回填，不能按物理响应到达顺序合并校验。
  for (auto &[fragmentIdx, ranges] : ecRanges) {
    // 同片内仍按前段、后段的顺序处理。
    for (auto &range : ranges) {
      // 每段只计实际需要保留的长度。
      bytes += range.length;
      // 从直接响应截取或用其他片解码，并取得该段的校验值。
      auto result = finishRead(ecRead, fragmentIdx, range, reads, dataBuffer, ChecksumType::CRC32C);
      // 任一段无法完成就停止合并，不发布部分成功。
      CO_RETURN_ON_ERROR(result);
      // 仅当存在覆盖区且该段起点已到覆盖终点时才归入后缀。
      if (ecRead.overwriteRange &&
          range.offset + fragmentIdx * fragmentLength >= ecRead.overwriteRange.offset + ecRead.overwriteRange.length) {
        // 按实际追加的字节数拼接后缀，供写入流程组合新对象校验值。
        CO_RETURN_ON_ERROR(checksum2.combine(*result, range.length));
      } else {
        // 普通读及覆盖前缀都按逻辑顺序追加到第一段。
        CO_RETURN_ON_ERROR(checksum1.combine(*result, range.length));
      }
    }
  }

  // 统计回填字节，后续整对象校验仍可能失败。
  read_ec_bytes.addSample(bytes, context.requestTagSet);
  // 从零读满且无覆盖时直接比较整对象 CRC，普通局部读只返回所读区间的 CRC。
  if (fullRead && checksum1 != blobMeta.checksum) {
    XLOGF(DFATAL, "Blob {}@{} checksum {} != {}", ecRead.blobId, ecRead.chainId, checksum1, blobMeta.checksum);
    // 即使各子读都已成功，整对象不一致仍使本轮失败。
    co_return makeError(StorageClientCode::kChecksumMismatch);
  }
  // 显式修复可额外启用基于完整来源片的对象级校验。
  if (reconstruct && config_.verify_blob_checksum_on_reconstruct()) {
    // 若能复算则在交付修复数据前检查，来源不足由辅助函数决定跳过。
    CO_RETURN_ON_ERROR(verifyBlobChecksumForReconstruct(ecRead, reads, dataBuffer));
  }

  // If the caller provided rdmabuf, all data has been copied to the user buffer
  // by finishRead() above and the allocated buffers are no longer needed.
  // If the caller did NOT provide rdmabuf, allocHolder must outlive the caller's
  // use of `rdmabuf` (which aliases into it), so we return it via ECReadResult.
  // 入口已有注册区时按约定由调用者持有最终数据。
  if (callerProvidedBuf) {
    // 此时辅助数据已消费完，可在返回前归还临时池内存。
    allocHolder.reset();
  }
  // 内联读持有分配对象直到复制结束，覆盖写和截断则将它移出结果并持有到写回结束。
  co_return ECReadResult{checksum1, checksum2, std::move(allocHolder)};
}

}  // namespace hf3fs::storage::client::blob