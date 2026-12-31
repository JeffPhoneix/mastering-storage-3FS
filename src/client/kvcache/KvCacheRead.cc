#include <algorithm>
#include <cstring>
#include <fmt/format.h>
#include <folly/Random.h>
#include <folly/logging/xlog.h>
#include <random>
#include <vector>

#include "client/kvcache/KvCacheBlobMeta.h"
#include "client/kvcache/KvCacheClient.h"
#include "client/kvcache/KvCacheKey.h"
#include "client/kvcache/Metrics.h"
#include "client/storage/blob/Blob.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/Result.h"
#include "common/utils/Status.h"
#include "common/utils/StatusCode.h"
#include "erasure_coding/IsalErasureCodeHelper.h"
#include "fbs/storage/Common.h"

namespace hf3fs::kvcache {

using hf3fs::storage::client::isPermanentError;

namespace {

// 读阶段和修复阶段共用这组状态，未读、暂时出错和确认失效需要分别处理。
using ECFragmentReadStatus = detail::ECFragmentReadStatus;

/// Classify a single EC fragment read result.
// 按单片读状态和所选组的版本判断该片能否解码或进入修复名单。
ECFragmentReadStatus classifyFragmentRead(const ReadIO &read, const ETag &expectedEtag) {
  // 先取存储层最终状态，失败响应中的标签不能当成有效版本。
  auto statusCode = read.statusCode();
  // 读成功且组标签匹配即归为可用片，此处不另查返回字节数是否等于片长。
  if (statusCode == StatusCode::kOK && read.result.etag == expectedEtag) return ECFragmentReadStatus::kSuccess;
  // 读到了其他版本，保留其标签可在修复时做条件覆盖。
  if (statusCode == StatusCode::kOK) return ECFragmentReadStatus::kDefinitiveFailure;  // etag mismatch
  // 明确不存在的分片可以尝试创建，也计入超出冗余能力的判断。
  if (statusCode == StorageClientCode::kChunkNotFound) return ECFragmentReadStatus::kDefinitiveFailure;
  // 其他错误无法证明分片丢失，全扫可以重读但不能据此覆盖或删除。
  return ECFragmentReadStatus::kTransientError;
}

/// Check chain availability and select k+extra fragments to read.
/// Prefers data fragments (indices < k) when preferDataFragments is true,
/// otherwise randomly shuffles using randomSeed.
/// Returns error if fewer than k chains are available.
// 从当前路由可服务的链中挑出首批分片，返回组内原始下标供读缓冲区定位。
template <typename ECChainsT>
Result<std::vector<uint32_t>> selectFragmentsToRead(const flat::RoutingInfo &routingInfo,
                                                    const ECChainsT &ecChains,
                                                    uint8_t k,
                                                    uint8_t m,
                                                    uint32_t extraFragments,
                                                    bool preferDataFragments,
                                                    uint32_t randomSeed) {
  // 数据片和校验片共用连续编号，前 k 个位置对应原始数据。
  auto total = (uint32_t)(k + m);
  // 候选项只保存位置，实际链号仍由解析后的 EC 组提供。
  std::vector<uint32_t> availableIndices;
  availableIndices.reserve(total);

  // 按原顺序检查每个位置，供优先读数据片的策略沿用。
  for (uint32_t i = 0; i < total; i++) {
    // 路由中必须能找到链且至少一个目标处于 SERVING 状态。
    if (hf3fs::storage::client::blob::chainAvailable(routingInfo, ecChains[i])) {
      // 此时只确认可发起读取，分片是否存在及版本仍待响应验证。
      availableIndices.push_back(i);
    }
  }
  // 即便读完所有候选也凑不齐 k 片时，尚无分片丢失的证据。
  if (availableIndices.size() < k) {
    // 把链不足作为路由可用性错误返回，不进入不可恢复清理。
    return MAKE_ERROR_F(StorageClientCode::kChainUnavailable,
                        "only {} available EC chains, need {}",
                        availableIndices.size(),
                        k);
  }

  // 额外读取的片数最多等于校验片数，避免超出组规模。
  auto extra = std::min(extraFragments, (uint32_t)m);
  // 实际请求数还受当前可服务链数限制。
  auto numToRead = std::min((uint32_t)k + extra, (uint32_t)availableIndices.size());

  // 将首批读计划与全部候选分开，保留每项对应的原始位置。
  std::vector<uint32_t> selectedIndices;
  selectedIndices.reserve(numToRead);

  // 本轮命中数据优先策略时，尽量让读出的内容能直接交给调用方。
  if (preferDataFragments) {
    // 先遍历所有候选，保留可用数据片的自然顺序。
    for (auto idx : availableIndices) {
      // 前 k 个位置存放数据，校验片留到下一轮补足。
      if (idx < k && selectedIndices.size() < numToRead) {
        // 选中的数据片可直接落到用户缓冲区的对应位置。
        selectedIndices.push_back(idx);
      }
    }
    // 再从同一批可用链中寻找校验片。
    for (auto idx : availableIndices) {
      // 只用校验片填补缺口及配置要求的额外读取名额。
      if (idx >= k && selectedIndices.size() < numToRead) {
        // 保留校验片原编号，解码时据此确定编码矩阵中的行。
        selectedIndices.push_back(idx);
      }
    }
  } else {
    // 同一键重试时沿用洗牌种子，但选中的组、可用链和是否优先读数据片都可能变化。
    std::mt19937 rng(randomSeed);
    // 混排全部可用位置，使校验链也有机会分担首轮读取。
    std::shuffle(availableIndices.begin(), availableIndices.end(), rng);
    // 截取计划数量的不同位置，后续按这一顺序关联响应。
    selectedIndices.assign(availableIndices.begin(), availableIndices.begin() + numToRead);
  }

  // 返回的是组内编号，调用方还需据此查链并计算字节偏移。
  return selectedIndices;
}

/// Select k fragments from matchedIndices (preferring data fragments), then EC-decode
/// any missing data fragments into buffer. Returns error on decode failure.
// 从至少 k 个版本匹配的位置选出解码输入，只在用户缓冲区内补齐缺失的数据片。
Result<Void> selectAndDecodeFragments(const std::vector<uint32_t> &matchedIndices,
                                      uint8_t k,
                                      uint32_t fragmentLen,
                                      erasure_coding::IsalErasureCodeHelper &ecHelper,
                                      net::RDMABuf buffer,
                                      const ChunkId &blobId,
                                      flat::ChainId chainId) {
  // 保存本轮固定的输入集合，恢复出的片不会再成为下一片的输入。
  std::vector<uint32_t> selected;
  // 解码只需 k 片，多读成功的冗余片无需全部传入。
  selected.reserve(k);

  // 先收集已在最终位置上的数据片，减少逐片恢复次数。
  for (auto idx : matchedIndices) {
    // 只取数据区内的匹配位置，选满 k 片即无须增加输入。
    if (idx < k && selected.size() < k) {
      // 保留原始片号，后面可直接判断哪些数据位置已有内容。
      selected.push_back(idx);
    }
  }
  // 再遍历匹配集合，以校验片替代未取得的数据片。
  for (auto idx : matchedIndices) {
    // 数据片已齐时忽略所有额外成功的校验片。
    if (idx >= k && selected.size() < k) {
      // 选入的校验片与已有数据片共同提供恢复所需的 k 个输入。
      selected.push_back(idx);
    }
  }

  // 由调用方保证匹配数充足，因此选出的 k 片全在数据区就表示原文已齐。
  bool allDataFragments = std::all_of(selected.begin(), selected.end(), [k](uint32_t idx) { return idx < k; });
  // 无须解码时也无须重排数据，读取时已按原编号写入。
  if (allDataFragments) {
    // 直接交回上层执行可选的整块校验。
    return Void{};
  }

  // Some selected fragments are parity — need EC decode for missing data fragments.
  // 地址数组指向缓冲区中保持不变的输入片。
  const uint8_t *fragmentPtrs[256];
  // 编号数组与地址逐项对应，供 ISA-L 区分数据行和校验行。
  uint32_t fragmentIndices[256];
  // 将紧凑的输入序号映射回原始分片布局。
  for (size_t i = 0; i < selected.size(); i++) {
    // 按每片字节数定位输入，不能用选择顺序作为缓冲区偏移。
    fragmentPtrs[i] = buffer.ptr() + selected[i] * fragmentLen;
    // 同步记录该地址对应的编码位置。
    fragmentIndices[i] = selected[i];
  }

  // 只累计实际恢复的数据字节，排除直接读入的分片。
  uint64_t decodedBytes = 0;
  // 逐个检查前 k 个数据槽，缺少校验片不会妨碍交付原文。
  for (uint32_t dataIdx = 0; dataIdx < k; dataIdx++) {
    // 从固定输入集合判断该数据槽是否已经含有正确版本。
    bool isSelected = std::any_of(selected.begin(), selected.end(), [dataIdx](auto idx) { return idx == dataIdx; });
    // 命中的数据片也可能是恢复其他片的输入。
    if (isSelected) {
      // 跳过已有数据，避免覆盖仍需使用的输入。
      continue;
    }

    // 用同一组输入恢复一个缺口，输出直接写回该片在原文中的字节区间。
    auto reconstructResult = ecHelper.reconstruct(dataIdx,
                                                  fragmentPtrs,
                                                  fragmentIndices,
                                                  selected.size(),
                                                  fragmentLen,
                                                  buffer.ptr() + dataIdx * fragmentLen);
    // 任一缺口恢复失败时，已写入的部分数据不能作为完整结果交付。
    if (!reconstructResult) {
      XLOGF(ERR,
            "EC blob {}@{} reconstruct data fragment {} failed: {}",
            blobId,
            chainId,
            dataIdx,
            reconstructResult.error());
      // 将底层解码失败统一映射为存储客户端的服务错误。
      return makeError(StorageClientCode::kServerError, "EC reconstruct failed");
    }
    // 以整片长度计量解码工作量，包含尾部对齐字节。
    decodedBytes += fragmentLen;
  }

  // 仅在所有缺口补齐后记录一次成功解码。
  num_ec_decoded.addSample(1);
  // 对本次恢复的所有数据片合计采样。
  num_ec_decoded_bytes.addSample(decodedBytes);
  // 此时缓冲区前 k 片已齐，仍需由调用方决定是否校验和修复。
  return Void{};
}

/// Verify EC data checksum using CRC combine.
/// dataFragIOCrcs.size() == k. Each element is the IO-returned checksum for that data fragment
/// if available, or nullopt to compute from buffer.
// 按原始数据顺序合并各片 CRC32C，并将元数据中的原文校验值补齐到同一长度。
Result<Void> verifyECDataChecksum(uint32_t fragmentLen,
                                  uint64_t dataLength,
                                  uint32_t expectedChecksum,
                                  net::RDMABuf buffer,
                                  std::span<const std::optional<ChecksumInfo>> dataFragIOCrcs,
                                  const ChunkId &blobId,
                                  flat::ChainId chainId) {
  // 每个数据位置对应一个可选校验值，校验片不参与原文校验。
  auto k = static_cast<uint8_t>(dataFragIOCrcs.size());
  // 累积值表示截至当前片末尾的连续数据校验值。
  ChecksumInfo combined{ChecksumType::CRC32C, 0};
  // 按数据片编号递增合并，读取完成顺序不能改变拼接结果。
  for (uint8_t dataIdx = 0; dataIdx < k; dataIdx++) {
    // 直接读到的片复用存储返回值，解码补出的片从缓冲区扫描整片计算。
    auto fragCrc = dataFragIOCrcs[dataIdx].has_value()
                       ? *dataFragIOCrcs[dataIdx]
                       : ChecksumInfo::create(ChecksumType::CRC32C, buffer.ptr() + dataIdx * fragmentLen, fragmentLen);
    // 首片之前没有数据前缀，直接用其校验值起算。
    if (dataIdx == 0) {
      // 保留首片的校验类型，后续合并还会检查兼容性。
      combined = fragCrc;
    } else {
      // 将右侧整片的字节数传给合并算法，使结果对应拼接后的内容。
      auto r = combined.combine(fragCrc, fragmentLen);
      // 同种 CRC 应能合并，失败按内部约束被破坏处理。
      XLOGF_IF(FATAL, !r, "BUG: CRC combine failed");
    }
  }

  // combined covers k*fragmentLen bytes (padded); expectedChecksum covers dataLength bytes.
  // Extend expectedChecksum with zero-padding CRC so both sides match the same byte range.
  // 元数据只记录有效载荷的 CRC32C，先复制一份用于追加补零。
  auto expected = ChecksumInfo{ChecksumType::CRC32C, expectedChecksum};
  // 用完整数据区大小减去有效字节数，得到编码时补入的零字节数。
  auto padLen = static_cast<size_t>((uint64_t)k * fragmentLen - dataLength);
  // 只有原文不能均分为 k 片时才需扩展期望值。
  if (padLen > 0) {
    // 将原文长度向上补齐至 k 的倍数，最多需要 k−1 个零字节。
    uint8_t zeros[256] = {};
    // 在按补齐长度读取栈上数组前检查上界。
    XLOGF_IF(FATAL, padLen > sizeof(zeros), "BUG: padLen {} exceeds zeros buffer", padLen);
    // 只计算实际补入的零串，不能把整个临时数组都算进去。
    auto zeroCrc = ChecksumInfo::create(ChecksumType::CRC32C, zeros, padLen);
    // 将零串拼到原文末尾，使期望值与逐片合并值覆盖相同区间。
    auto r = expected.combine(zeroCrc, padLen);
    // 补零校验合并失败意味着内部计算条件不成立。
    XLOGF_IF(FATAL, !r, "BUG: CRC combine (padding) failed");
  }

  // 同组标签匹配仍可能读到错误内容，最终用整块校验值判断。
  if (combined.value != expected.value) {
    XLOGF(DFATAL,
          "EC blob {}@{} checksum mismatch (combine): combined={}, expected={} (length={}, k={})",
          blobId,
          chainId,
          combined.value,
          expected.value,
          dataLength,
          k);
    // 将校验失败传回读协程，阻止使用这份内容修复其他分片。
    return makeError(StorageClientCode::kChecksumMismatch, "EC blob checksum mismatch");
  }

  // 合并值与补齐后的期望一致，调用方可以继续处理修复或返回。
  return Void{};
}

}  // namespace

// ============================================================================
// read — batch read entry point
// Ref: blob batchRead() in blob/BatchRead.cc
// ============================================================================

// 按请求顺序返回每个键的错误、未命中或命中结果，完整读取的字节写入各自的请求缓冲区。
CoTask<std::vector<Result<std::optional<KvBlobReadRsp>>>> KvCacheClient::read(const std::string &table,
                                                                              std::span<KvBlobReadReq> reqs,
                                                                              bool metaOnly,
                                                                              std::optional<uint64_t> timeout_us,
                                                                              bool skipUpdateAccessTs) {
  // 先取得表配置，检查快路径和事务路径都依赖其中的路由及读取策略。
  auto configResult = validateAndGetConfig(table);
  // 表级校验失败时无法为任何键选择读取路径。
  if (!configResult) {
    // 为每个输入位置填入同一错误，保持批量接口的结果数量。
    std::vector<Result<std::optional<KvBlobReadRsp>>> results(reqs.size(), makeError(configResult.error()));
    // 在创建事务前结束整批请求。
    co_return results;
  }
  // 由配置结果持有本次读取使用的表配置，跨协程等待继续引用。
  auto &config = **configResult;

  // Fast path for metaOnly (check): bypass transaction framework.
  // 仅元数据检查且表启用快路径时，绕过逐键事务。
  if (metaOnly && config.enable_check_fast_path) {
    // 快路径自行重试未决项并处理显式 EC 回滚，不进入下方的单键事务。
    co_return co_await checkFastPath(table, reqs, timeout_us, skipUpdateAccessTs);
  }

  // 慢路径检查与完整读取使用各自的事务策略和统计标签。
  const auto apiType = metaOnly ? KvApiType::kCheck : KvApiType::kRead;
  // 取当前表为该接口预建的标签，后续汇总沿用同一维度。
  const auto &tableTagSet = config.ioTagCaches[static_cast<size_t>(apiType)].opTagSet;
  // 计时对象跨越事务等待，作用域结束时记录整批耗时。
  monitor::ScopedLatencyWriter overallLat(overall_latency, tableTagSet);
  // 按一次接口调用计数，区别于下面按键统计的数量。
  num_ops.addSample(1, tableTagSet);
  // 记录本批涉及的键数，包含以后可能未命中的键。
  batch_size.addSample(reqs.size(), tableTagSet);

  // Per-chunk access timestamp control: only update MetaChunk's access time.
  // Full read updates primaryTs; metaOnly updates secondaryTs.
  // 默认不请求更新时间戳，只有首次读取元数据时才传入此标志。
  auto metaReadFlags = ReadFlags{};
  // 调用方要求无痕读取时保留空标志，也不会触发首尾双读。
  if (!skipUpdateAccessTs) {
    // 检查更新次访问时间，读取正文更新主访问时间。
    metaReadFlags = metaOnly ? ReadFlags::UPDATE_ACCESS_TS_SECONDARY : ReadFlags::UPDATE_ACCESS_TS_PRIMARY;
  }

  // 整批共用这个起点判断是否还有时间启动修复或清理分片，单键重试不重置起点。
  auto readStartTime = RelativeTime::now();
  // 为每个键建立独立事务，等待整批结束后按原下标取回各次尝试的最终结果。
  auto results = co_await startTransactions<KvBlobReadReq, std::optional<KvBlobReadRsp>>(
      reqs,
      // 捕获本批固定的读选项，事务重试时用同一键的上下文重新执行。
      [this, &table, metaOnly, metaReadFlags, readStartTime, timeout_us](
          KvExecutionContextWrapper &context,
          KvBlobReadReq &req) -> CoTask<Result<std::optional<KvBlobReadRsp>>> {
        // 只有显式给出的正微秒数才设置读后修复和清理所用的截止时间。
        if (timeout_us.has_value() && *timeout_us > 0) {
          // 用批次起点加超时值，排队和已耗费的重试时间也计入预算。
          context.readDeadline = readStartTime + Duration(std::chrono::microseconds(*timeout_us));
        }
        // 将单键协程交给事务框架等待，版本冲突可在框架内重新执行。
        return readImpl(context, table, req, metaOnly, metaReadFlags);
      },
      // 用逻辑键标识事务，便于将失败记录对应到批内请求。
      [](const KvBlobReadReq &r) { return fmt::format("read {}", r.key); },
      config,
      apiType,
      timeout_us);

  // 批次完成后统计所有请求，命中、未命中和错误分别归类。
  num_blobs.addSample(reqs.size(), tableTagSet);
  // 字节数只统计成功响应声明的有效载荷。
  int64_t totalDataBytes = 0;
  // 空可选值单独累计，避免将正常未命中记作读失败。
  int64_t notFoundCount = 0;
  // 按结果下标回查原请求，事务完成顺序不影响键与错误的对应。
  for (size_t i = 0; i < results.size(); i++) {
    // 外层结果失败时没有可消费的元数据或正文。
    if (!results[i]) {
      // 按实际错误码记录失败，保留与未命中的区别。
      num_failed_blobs.addSample(1, errorTagSet(tableTagSet, results[i].error().code()));
      // 确认超出 EC 冗余能力时额外记录表和逻辑键。
      if (results[i].error().code() == StorageClientCode::kECBlobUnrecoverable) {
        XLOGF(ERR, "read {} blob unrecoverable: key={}", table, reqs[i].key);
      }
    // 内层有值表示命中，元数据检查及空对象的返回字节数均为零。
    } else if (results[i]->has_value()) {
      // 只计响应长度，排除 EC 校验片和填充区。
      totalDataBytes += (*results[i])->dataLength;
    } else {
      // 事务成功但没有对象，向上层保留空可选值。
      notFoundCount++;
    }
  }
  // 批内确有有效载荷才上报本批读出字节。
  if (totalDataBytes > 0) {
    data_bytes.addSample(totalDataBytes, tableTagSet);
  }
  // 有正常未命中时再提交累计数。
  if (notFoundCount > 0) {
    num_blob_not_found.addSample(notFoundCount, tableTagSet);
  }
  // 库层透传逐键错误，将空结果转为 kChunkNotFound，命中时从元数据取对象长度。
  co_return results;
}

// ============================================================================
// readImpl — single blob read
// Ref: blob readImpl() in blob/BatchRead.cc
// ============================================================================

// 单键事务先查 CR 链上的元数据，再按实际存储类型读取正文或直接返回检查结果。
CoTask<Result<std::optional<KvBlobReadRsp>>> KvCacheClient::readImpl(KvExecutionContextWrapper &context,
                                                                     const std::string &table,
                                                                     KvBlobReadReq &req,
                                                                     bool metaOnly,
                                                                     ReadFlags metaReadFlags) {
  // 使用本键事务绑定的配置，确定探读长度和访问时间策略。
  const auto &config = context.config;
  // 此处只验证键，缓冲区容量要等元数据揭示布局后才能判断。
  CO_RETURN_ON_ERROR(req.validate());

  // 把表名和逻辑键用冒号连接，区分不同表中的同名对象。
  auto physicalKey = makePhysicalKey(table, req.key.key);

  // 用表的映射器和批次持有的链表确定元数据所在的 CR 链。
  auto crChainResult = getCRChain(table, req.key, config, *context.crChains);
  // 映射失败时没有可读取的元数据位置，直接返回该键的错误。
  CO_RETURN_ON_ERROR(crChainResult);
  // 后续元数据复查和清理都回到这条链。
  auto crChainId = crChainResult->chainId;
  // 从物理键构造公共对象标识，各类块再替换相应的类型前缀。
  auto blobId = blobKeyToChunkId(physicalKey);
  // 检查内部生成的前缀，避免把其他类别的块当成缓存对象。
  XLOGF_IF(FATAL, !isKvBlobId(blobId), "BUG: blobId has invalid prefix, key={}", req.key);

  // Read CR state. For metaOnly, only read MetaChunk.
  // GcChunk is not needed on the read path — it is only used by write/remove/GC.
  // When read_cr_buffer_size == 0, skip DataChunk in the initial probe — only read data
  // after confirming the blob is CR (avoids unnecessary DataChunk read for EC blobs).
  // 只有需要更新访问时间且对应接口开启多副本更新时才分别偏向链首和链尾读取。
  bool updateAllReplicas = metaReadFlags != ReadFlags{} && (metaOnly ? config.check_update_all_replicas_access_ts
                                                                     : config.read_update_all_replicas_access_ts);
  // 首轮一定要读元数据，普通读取无需取得垃圾回收记录。
  uint8_t crReadMask = kReadMeta;
  // 未启用探读时以空缓冲区调用只读元数据的路径。
  auto initialDataBuf = net::RDMABuf{};
  // Speculative DataChunk read. Clamp the probe to the buffer size and skip it entirely when there
  // is no buffer: subrange() returns an empty RDMABuf when the requested range exceeds the buffer,
  // which would make readCR fail with "kReadData requires a valid dataBuffer". A zero-length blob
  // has no DataChunk and is read without a buffer at all.
  // 探读字节数同时受配置和用户容量约束，防止越界切片返回空句柄。
  auto probeLen = std::min<uint64_t>(config.read_cr_buffer_size, req.buffer.size());
  // 只在单路完整读取且有可写空间时合并探读，避免两路请求写同一数据区。
  if (!metaOnly && probeLen > 0 && !updateAllReplicas) {
    // 将数据块加入同一次多块读，命中完整 CR 数据即可省去补读。
    crReadMask |= kReadData;
    // 只借用用户缓冲区前缀，补读仍可使用原始全部容量。
    initialDataBuf = req.buffer.subrange(0, static_cast<size_t>(probeLen));
  }

  // Read CR.
  Result<detail::KvCRReadResult> crResult = makeError(StorageClientCode::kNotInitialized);
  // 需要触达首尾时将元数据读取与正文读取分离。
  if (updateAllReplicas) {
    // 等两路都完成再选结果，偏向链首的请求即使报缺块也优先于尾路命中。
    crResult = co_await readCRMetaAllReplicas(context, crChainId, blobId, req.key, metaReadFlags);
  } else {
    // 按掩码一次提交元数据和可选的数据前缀，时间戳标志只给元数据。
    crResult = co_await readCR(context, crChainId, blobId, req.key, crReadMask, initialDataBuf, metaReadFlags);
  }
  // 存储或反序列化错误直接上送，不能把它们当作缓存未命中。
  CO_RETURN_ON_ERROR(crResult);

  // MetaChunk not found — blob does not exist
  // 元数据决定对象是否可见，即使探读得到数据也不能单独返回。
  if (!crResult->meta) {
    // 普通读可按配置记录缺失键，批量检查不逐键打印。
    if (kvConfig_.enable_log_blob_not_found() && !metaOnly) {
      XLOGF(INFO, "read blob not found: key={} chain={}", req.key, crChainId);
    }
    // 用成功的空结果表示未命中，区别于命中长度为零的对象。
    co_return std::optional<KvBlobReadRsp>(std::nullopt);
  }

  // 先借用已解析的元数据，完成正文处理后才移入响应。
  auto &meta = *crResult->meta;

  // Reads and slow-path checks both treat per-blob EC data as missing during rollback.
  // 回滚开关对带显式 EC 组的对象隐藏可见性，慢路径检查也遵循该规则。
  if (config.per_blob_ec_rollback && meta.isPerBlobEc()) {
    // 只为启用缺失日志的正文读记录回滚原因。
    if (kvConfig_.enable_log_blob_not_found() && !metaOnly) {
      XLOGF(INFO, "read per-blob EC blob treated as not-found under rollback: key={} chain={}", req.key, crChainId);
    }
    // 直接报告未命中，不尝试读取显式组或改用隐式映射。
    co_return std::optional<KvBlobReadRsp>(std::nullopt);
  }

  // metaOnly — return meta without data
  // 仅检查存在性时不要求正文缓冲区，也不触发数据恢复。
  if (metaOnly) {
    // 响应保留元数据中的对象长度，本次实际交付字节数为零。
    co_return KvBlobReadRsp{std::move(meta), 0};
  }

  // Validate user buffer size before reading data
  // CR 正文连续存储，可直接按元数据长度检查用户容量。
  if (meta.storageType == StorageType::CR) {
    // 按实际读到的布局计数，空 CR 对象也属于该路径。
    num_read_cr.addSample(1, context.ioTagCache.opTagSet);
    // Zero-length blob: by design it has no DataChunk, so there is nothing to read
    // and no buffer is required. Short-circuit before readAndValidateCRData, which would otherwise
    // treat the absent DataChunk as corruption.
    // 空对象没有数据块，缺少正文符合写入布局。
    if (meta.length == 0) {
      // 首轮即使携带探读请求，此处也不再补读或要求调用方提供缓冲区。
      co_return KvBlobReadRsp{std::move(meta), 0};
    }
    // 非空对象必须能一次容纳完整正文，前缀探读成功也不例外。
    if (req.buffer.size() < meta.length) {
      // 容量不足按调用参数错误返回，不能把已探读前缀交付为完整对象。
      co_return MAKE_ERROR_F(StorageClientCode::kInvalidArg,
                             "CR read buffer too small: {} < {}",
                             req.buffer.size(),
                             meta.length);
    }
  } else {
    // EC 还需容纳校验片，留待解析实际组后计算容量。
    num_read_ec.addSample(1, context.ioTagCache.opTagSet);
    // EC buffer-size validation is done inside readEC, after the EC group is resolved
    // (k+m and fragment length depend on the selected group).
  }

  // 完成布局相关的前置检查后，分别执行正文读取。
  if (meta.storageType == StorageType::CR) {
    // 传入首轮结果和完整用户缓冲区，复用已读正文或补读并核验版本。
    auto dataLen = co_await readAndValidateCRData(context, crChainId, blobId, req.key, meta, *crResult, req.buffer);
    // 补读冲突或校验失败时不能发布缓冲区中的数据。
    CO_RETURN_ON_ERROR(dataLen);
    // 将实际读取字节数和对应版本的元数据一并交给调用方。
    co_return KvBlobReadRsp{std::move(meta), *dataLen};
  } else {
    // 等待分片读取、必要的解码及受限的读后修复结束，读错误直接返回。
    CO_RETURN_ON_ERROR(co_await readEC(context, crChainId, blobId, req.key, meta, req.buffer));
    // 移走元数据前保存逻辑长度，排除对齐和校验片占用的空间。
    auto len = meta.length;
    // 调用方只消费缓冲区前面这段有效原文。
    co_return KvBlobReadRsp{std::move(meta), len};
  }
}

// ============================================================================
// readCRMetaAllReplicas — meta-only read sent to both head and tail targets
// Updates access timestamps on all replicas. Data is NOT read here — the caller
// must use readAndValidateCRData afterwards for CR blobs.
// ============================================================================

// 为同一元数据分别发起偏向链首和链尾的读请求，等两路结束后按首选规则返回一份结果。
CoTryTask<detail::KvCRReadResult> KvCacheClient::readCRMetaAllReplicas(KvExecutionContextWrapper &context,
                                                                       flat::ChainId chainId,
                                                                       const ChunkId &blobId,
                                                                       const KvBlobKey &blobKey,
                                                                       ReadFlags metaReadFlags) {
  // 单独保存链首请求，避免并发完成时共用结果槽。
  std::vector<ReadIO> headReads;
  // 从块首按元数据上限读取，空目标指针让读结果携带数据。
  headReads.push_back(
      context.createGet(chainId, blobId, KvMetaChunk, context.maxMetaChunkSize, nullptr, nullptr, metaReadFlags));
  // 链尾请求有独立的响应存储，生命周期覆盖两路等待。
  std::vector<ReadIO> tailReads;
  // 沿用同一访问时间标志，使两路均请求更新相同类别的时间戳。
  tailReads.push_back(
      context.createGet(chainId, blobId, KvMetaChunk, context.maxMetaChunkSize, nullptr, nullptr, metaReadFlags));

  // 并行等待两次多块读，目标选择只是偏好，不能据此确认每个副本都已更新。
  co_await folly::coro::collectAll(context.multiRead({headReads.begin(), headReads.end()},
                                                     false,
                                                     context.ioTagCache.readCR,
                                                     storage::client::TargetSelectionMode::PreferHead),
                                   // 第二路偏向链尾，也不要求链不可用时立即失败。
                                   context.multiRead({tailReads.begin(), tailReads.end()},
                                                     false,
                                                     context.ioTagCache.readCR,
                                                     storage::client::TargetSelectionMode::PreferTail));

  // Pick head result; fall back to tail if head had a hard error.
  // 默认使用首路响应，不按两路的返回先后或版本大小选择。
  ReadIO *primary = &headReads[0];
  // 先看存储状态，元数据反序列化发生在选定响应之后。
  auto headStatus = primary->status();
  // 链首明确未找到也算有效结论，只有其他错误才检查备选结果。
  if (!headStatus && headStatus.code() != StorageClientCode::kChunkNotFound) {
    // 首路不可用时查看尾路能否提供确定结论。
    auto tailStatus = tailReads[0].status();
    // 尾路成功或明确缺失均可替代首路错误。
    if (tailStatus || tailStatus.code() == StorageClientCode::kChunkNotFound) {
      // 后续只解析尾路结果，两路都失败时仍保留首路错误。
      primary = &tailReads[0];
    }
  }

  // 从最终选中的请求提取状态，统一处理缺失和失败。
  auto status = primary->status();
  // 排除允许的缺失后，剩余失败都不能构造元数据结果。
  if (!status && status.code() != StorageClientCode::kChunkNotFound) {
    // 将选中请求的错误交给单键事务处理。
    co_return makeError(status);
  }

  // 构造与普通 CR 读取共用的返回结构。
  detail::KvCRReadResult result;
  // 标记本轮只请求了元数据，非空 CR 正文还需单独读取。
  result.readMask = kReadMeta;

  // 在已排除其他错误的前提下，没有长度结果即为块不存在。
  if (!primary->result.lengthInfo) {
    // 向上层提供正常未命中的判据。
    result.meta = std::nullopt;
  } else {
    // 移交选中响应给元数据解析器，解析失败不再切换副本。
    CO_RETURN_ON_ERROR(result.meta.emplace().deserialize(chainId, blobId, std::move(primary->result)));
  }

  // 返回元数据状态，由单键入口决定是否继续读正文。
  co_return result;
}

// ============================================================================
// readAndValidateCRData — handle CR data: re-read, etag/checksum verify, copy
// ============================================================================

// 复用同批探读或单独补读 CR 数据，用版本和可选校验判断能否交付实际读取的字节。
CoTryTask<uint64_t> KvCacheClient::readAndValidateCRData(KvExecutionContextWrapper &context,
                                                         flat::ChainId chainId,
                                                         const ChunkId &blobId,
                                                         const KvBlobKey &blobKey,
                                                         const KvCacheBlobMeta &meta,
                                                         detail::KvCRReadResult &crResult,
                                                         net::RDMABuf buffer) {
  // 沿用表的读取校验开关，单独补读时需要在此对照元数据。
  const auto &config = context.config;
  // Zero-length CR blob has no DataChunk by design — nothing to read or validate.
  // readImpl already short-circuits this case; this is a defensive backstop for direct callers.
  // 即使调用方未提前拦截空对象，也不能按缺少数据块报损坏。
  if (meta.length == 0) {
    // 返回零字节，不解引用空缓冲区。
    co_return 0;
  }
  // If DataChunk was not read in the initial probe (read_cr_buffer_size == 0) or
  // was truncated (read_cr_buffer_size < actual data length), (re-)read with full buffer.
  // 未探读、探读缺失或只拿到前缀时，都需要重新取得正文。
  if (!crResult.dataResult || static_cast<uint64_t>(*crResult.dataResult->lengthInfo) < meta.length) {
    // Fast path: re-read the DataChunk ONLY. This re-read fires on the common path (every read when
    // read_cr_buffer_size == 0, i.e. data is not pre-probed), so carrying the MetaChunk along on every
    // re-read is pure overhead. The DataChunk carries its own etag; comparing it against the meta we
    // already validated is enough to confirm the data on the happy path, with no second meta read.
    // 只请求数据块并使用完整容量，从块首重读而非接着前缀续读。
    auto reRead = co_await readCR(context, chainId, blobId, blobKey, kReadData, buffer);
    // 传输等错误按原状态返回，只有能判定缺失或版本不同时才复查元数据。
    CO_RETURN_ON_ERROR(reRead);

    // 数据块必须存在且标签与首次元数据一致，才能沿用最初的对象布局。
    const bool dataOk = reRead->dataResult && reRead->dataResult->etag == meta.etag;
    // 单读正文无法区分并发改写和同版本下的数据异常。
    if (!dataOk) {
      // The DataChunk is missing, or its etag disagrees with the meta we validated. This is either a
      // benign concurrent-write race (writeCR flipping to a new version, CR→EC converting/deleting the
      // DataChunk, or a remove landing between the initial meta read and now) or genuine corruption.
      // A data-only read cannot tell them apart, so NOW — and only on this rare failure path — re-read
      // the MetaChunk to disambiguate. Note this meta read is sequenced after the data read rather than
      // atomic with it; that only makes the meta reflect a possibly-later state, which biases the
      // verdict toward "retry" (fewer false corruption reports), never toward masking a real race.
      // metaReadFlags defaults to ReadFlags{} (no access-ts update), so this does not re-bump the
      // access timestamp already updated by the initial meta read.
      // 在数据读取之后重新取元数据，不再次请求更新访问时间。
      auto metaReRead = co_await readCR(context, chainId, blobId, blobKey, kReadMeta, {});
      // 复查本身失败时缺少判断依据，直接传播读取错误。
      CO_RETURN_ON_ERROR(metaReRead);

      // meta advanced to a new version, or the blob was removed / converted (CR→EC): the meta we
      // validated is stale. Surface a retriable conflict (kChunkETagMismatch → kTxnWaitAndRetry via
      // toTransactionError) so the transaction re-runs readImpl against a fresh meta+data snapshot
      // (removed → not-found; new CR version → new data; EC → EC path). This is the benign race.
      // 元数据消失或版本推进都表明首次读取的依据已经失效。
      const bool metaStale = !metaReRead->meta || metaReRead->meta->etag != meta.etag;
      // 遇到并发变化时让整个单键流程重新选取存储布局。
      if (metaStale) {
        XLOGF(INFO,
              "CR blob key={} chain={} meta changed on re-read (concurrent overwrite/remove), retrying",
              blobKey,
              chainId);
        // 只向调度器发送 kTxnWaitAndRetry，若重试耗尽，结果槽仍保留最后一次业务错误。
        co_return makeError(StorageClientCode::kChunkETagMismatch, "CR meta changed on re-read (concurrent write)");
      }
      // The meta is still the SAME version we just validated, yet the DataChunk is missing (or its
      // etag disagrees). This is NOT a write race — it is genuine corruption. Surface it hard instead
      // of looping retries until the txn deadline (which would mask the corruption as a spurious
      // kTxnWaitAndRetry timeout).
      // 复查仍是原版本时，将正文缺失或错版按数据损坏处理。
      XLOGF(DFATAL,
            "CR blob key={} chain={} stable meta etag={} but DataChunk {} on re-read — corruption",
            blobKey,
            chainId,
            meta.etag,
            reRead->dataResult ? fmt::format("etag={}", reRead->dataResult->etag) : "missing");
      // 以默认不重试的 kChunkNotFound 结束本次尝试，在客户端内计为失败而非未命中。
      co_return makeError(StorageClientCode::kChunkNotFound,
                          "CR DataChunk missing/etag-mismatch under stable meta (corruption)");
    }

    // 用版本确认过的补读结果替换原探读结果，保留其中可能持有的内联数据。
    crResult.dataResult = std::move(*reRead->dataResult);

    // Verify checksum using storage-returned checksum (no need to recompute).
    // 补读没有同时携带元数据，启用校验时在这里比对存储返回的 CRC。
    if (config.enable_checksum_on_read && crResult.dataResult->checksum.value != meta.checksum) {
      XLOGF(DFATAL,
            "CR blob key={} chain={} re-read checksum mismatch: data={}, meta={}",
            blobKey,
            chainId,
            crResult.dataResult->checksum.value,
            meta.checksum);
      // 校验不一致时阻止把补读结果作为成功响应返回。
      co_return makeError(StorageClientCode::kChecksumMismatch, "CR blob checksum mismatch on re-read");
    }
  }
  // Non-truncated path: checksum already verified by readCR.

  // 两条路径汇合后，数据结果由调用方传入的 CR 结果对象持有。
  auto &dataResult = *crResult.dataResult;
  // 补读后不再与 meta.length 比较，复制和内部响应均使用存储实际返回的字节数。
  auto dataLen = static_cast<uint64_t>(*dataResult.lengthInfo);

  // When RDMA read directly into user buffer (non-inline mode), allocatedBuf is empty
  // and data is already at buffer.ptr(). In inline transmission mode (TCP),
  // data is in allocatedBuf regardless of whether user buffer was provided.
  // 结果未携带内联字节时，数据已由读操作写入目标缓冲区。
  bool directRead = dataResult.allocatedBuf.data.empty();

  // Copy only if RDMA didn't read directly into user's buffer.
  // 存储客户端已向指定地址复制内联载荷，这里仍会从保留的响应再复制一次。
  if (!directRead) {
    // 在结果对象释放前借用其内部字节地址。
    auto dataPtr = (uint8_t *)dataResult.allocatedBuf.data.data();
    // 将内联正文复制到与直接读取相同的缓冲区起点。
    memcpy(buffer.ptr(), dataPtr, dataLen);
  }

  // read 用此长度统计读出字节，库层 toLibType 则用 meta.length 填写公开响应。
  co_return dataLen;
}

// ============================================================================
// readCR — parallel read MetaChunk + DataChunk + optional GcChunk
// All requested chunks are read in a single multiRead call, which provides
// atomicity: MetaChunk and DataChunk are guaranteed to be from the same
// snapshot, so we won't see a stale DataChunk with a newer MetaChunk.
// Ref: blob readCR() in blob/CRRead.cc
// ============================================================================

// 按掩码在同一 CR 链上读取指定块，区分未请求、块缺失和读取失败，并核对同批结果。
CoTryTask<detail::KvCRReadResult> KvCacheClient::readCR(KvExecutionContextWrapper &context,
                                                        flat::ChainId chainId,
                                                        const ChunkId &blobId,
                                                        const KvBlobKey &blobKey,
                                                        uint8_t readMask,
                                                        net::RDMABuf dataBuffer,
                                                        ReadFlags metaReadFlags,
                                                        const IOStepTag *ioTag) {
  // 共享读函数按当前表策略决定是否校验同批返回的 CR 正文。
  const auto &config = context.config;
  // 生成各类块标识前检查传入的是缓存对象的基础标识。
  XLOGF_IF(FATAL, !isKvBlobId(blobId), "BUG: not a kv blob id");

  // 元数据位决定本次能否判断对象可见性和存储布局。
  bool readMeta = readMask & kReadMeta;
  // 数据位要求调用方提供可写缓冲区，单独补读也使用此位。
  bool readData = readMask & kReadData;
  // 回收位供写入、删除及清理路径查询遗留记录。
  bool readGc = readMask & kReadGc;

  // Create ReadIOs based on readMask.
  // 只为掩码指定的块构造请求，所有请求共用一条 CR 链。
  std::vector<ReadIO> reads;
  // 按选中块数预留空间，后续按插入位置取回对应响应。
  reads.reserve((readMeta ? 1 : 0) + (readData ? 1 : 0) + (readGc ? 1 : 0));

  // 负下标表示本轮未查元数据，不能据其空值判断对象被删除。
  int metaIdx = -1;
  // 数据块位置随元数据是否入批而变化。
  int dataIdx = -1;
  // 回收块也可以单独读取，因此不能假定固定下标。
  int gcIdx = -1;

  // IOBuffer must outlive multiRead — store here so its address stays stable.
  // 读请求借用包装对象地址，将其放在协程局部以跨越异步等待。
  std::optional<IOBuffer> dataIOBuffer;

  // 请求元数据时由存储返回内容，无须占用用户正文区。
  if (readMeta) {
    // 在追加之前记住元数据将占用的结果位置。
    metaIdx = reads.size();
    // 按表配置限制元数据读取长度，访问时间标志只附在此项。
    reads.push_back(
        context.createGet(chainId, blobId, KvMetaChunk, context.maxMetaChunkSize, nullptr, nullptr, metaReadFlags));
  }

  // 数据块直接使用调用方选定的探读区或完整缓冲区。
  if (readData) {
    // 掩码要求读数据但未提供有效区间时，不能构造目标地址。
    if (!dataBuffer) {
      // 在整批提交前拒绝不一致的参数。
      co_return makeError(StorageClientCode::kInvalidArg, "readCR: kReadData requires a valid dataBuffer");
    }
    // 保存数据项在本次紧凑请求数组中的位置。
    dataIdx = reads.size();
    // 从块首最多读取所给区间的字节数，允许只探测前缀。
    auto readLen = static_cast<uint32_t>(dataBuffer.size());
    // 包装同一段 RDMA 内存供存储客户端访问。
    dataIOBuffer.emplace(dataBuffer);
    // 将数据地址与其内存描述一并传入，不对数据块更新访问时间。
    reads.push_back(context.createGet(chainId, blobId, KvDataChunk, readLen, dataBuffer.ptr(), &*dataIOBuffer));
  }

  // 只有调用方需要检查或合并回收状态时才增加此项。
  if (readGc) {
    // 保存回收块对应的响应下标，避免与可选数据项混淆。
    gcIdx = reads.size();
    // 以回收记录自身的大小上限读取，内容随响应返回。
    reads.push_back(context.createGet(chainId, blobId, KvGcChunk, kMaxGcChunkSize, nullptr, nullptr));
  }

  // 同链多块读在排队模式下等 Baton 通知，单事务直发时直接等待存储调用，结束后再解包。
  co_await context.multiRead({reads.begin(), reads.end()}, false, ioTag ? *ioTag : context.ioTagCache.readCR);

  // Check for non-recoverable errors
  // 在解包前逐项检查，防止用部分成功的结果推断整组状态。
  for (auto &read : reads) {
    // 从各自响应获取最终状态，多块读完成并不表示每块都存在。
    auto status = read.status();
    // 只有明确缺失可以转换为空字段，其他失败使本次读取无效。
    if (!status && status.code() != StorageClientCode::kChunkNotFound) {
      // 返回首个不可忽略的错误，不继续解析其他块。
      co_return makeError(status);
    }
  }

  // 为通过状态检查的请求建立可选字段集合。
  auto crResult = KvCRReadResult();
  // 连同请求掩码返回，使消费者能区分没查过和查过但缺失。
  crResult.readMask = readMask;

  // Process MetaChunk result
  // 仅在元数据确实入批时解释该位置的返回值。
  if (metaIdx >= 0) {
    // 按构造时记录的位置引用元数据响应。
    auto &metaResult = reads[metaIdx].result;
    // 缺少成功长度且此前已排除其他错误，表示元数据不存在。
    if (!metaResult.lengthInfo) {
      // 保留空字段供读入口判断未命中。
      crResult.meta = std::nullopt;
    } else {
      // 将响应移交解析器，损坏或不兼容的元数据按解析错误返回。
      CO_RETURN_ON_ERROR(crResult.meta.emplace().deserialize(chainId, blobId, std::move(metaResult)));
    }
  }

  // Process DataChunk result
  // 只有数据位被选中时才取出正文结果。
  if (dataIdx >= 0) {
    // 按数据项下标取得长度、版本、校验和及可能的内联内容。
    auto &dataResult = reads[dataIdx].result;
    // 缺失的数据块尚需结合对象类型和逻辑长度解释。
    if (!dataResult.lengthInfo) {
      // 留空供非空 CR 读路径决定是否补读。
      crResult.dataResult = std::nullopt;
    } else {
      // 转移完整响应，使内联数据能在本地请求数组销毁后继续使用。
      crResult.dataResult = std::move(dataResult);
    }
  }

  // Process GcChunk result
  // 读回收记录的调用方需要区分首次创建与带版本更新。
  if (gcIdx >= 0) {
    // 定位本轮回收响应，独立于元数据是否存在。
    auto &gcResult = reads[gcIdx].result;
    // 已请求但无成功长度时，此次未找到回收记录。
    if (!gcResult.lengthInfo) {
      // 上层可据此使用仅允许新建的写条件。
      crResult.gcInfo = std::nullopt;
    } else {
      // 解析回收组和版本，失败时不能把未知记录当成空记录覆盖。
      CO_RETURN_ON_ERROR(crResult.gcInfo.emplace().deserialize(chainId, blobId, std::move(gcResult)));
    }
  }

  // Sanity checks for inconsistent states
  // 只有拿到元数据时才有依据核对其他块与当前布局的关系。
  if (crResult.meta) {
    // 以下判断都基于本批读到的元数据版本。
    auto &meta = *crResult.meta;
    // 已提交的 EC 对象应从分片读取，同批出现 CR 数据块表示布局冲突。
    if (meta.storageType == StorageType::EC && crResult.dataResult) {
      XLOGF(DFATAL,
            "Inconsistent state: blob key={} chain={} meta indicates EC but DataChunk exists",
            blobKey,
            chainId);
      // 不在两种正文来源间猜测，直接返回服务错误。
      co_return makeError(StorageClientCode::kServerError, "meta indicates EC but DataChunk exists");
    }
    // 同批取得的 CR 元数据和正文应属于同一版本。
    if (meta.storageType == StorageType::CR && crResult.dataResult && crResult.dataResult->etag != meta.etag) {
      XLOGF(DFATAL,
            "Inconsistent state: blob key={} chain={} CR DataChunk etag={} != MetaChunk etag={}",
            blobKey,
            chainId,
            crResult.dataResult->etag,
            meta.etag);
      // 同批版本冲突按状态异常上报，与分次补读遇到并发更新的处理不同。
      co_return makeError(StorageClientCode::kServerError, "CR DataChunk etag mismatch");
    }
    // Meta(EC) + GcChunk coexistence — best-effort diagnostic only, NOT an
    // invariant and NEVER a read failure. A GcChunk sharing the live Meta(EC)'s physical chains (an
    // in-progress write or pending-delete sitting on the committed version's fragments) is a latent
    // cleanup hazard, but the data we just read is the valid live version — failing the read here would
    // only convert a background-cleanup concern into a spurious foreground error (and a same-table
    // groupId collision could even make it a false positive). The real safety net is GC's fragment-
    // delete Meta-reference check. We log provable collisions to surface bugs; disjoint-chain
    // out-of-place transitions (migration) are legitimate and intentionally not flagged.
    // EC 元数据与回收记录可同时存在，需检查是否指向重合的物理链。
    if (meta.storageType == StorageType::EC && crResult.gcInfo) {
      // 借用已解析的回收组，避免仅凭存在回收块就判错。
      auto &gc = *crResult.gcInfo;
      // 检出可证明的链冲突时输出诊断，此分支没有返回读错误。
      if (auto reason = gc.liveMetaChainCollision(meta); !reason.empty()) {
        XLOGF(DFATAL,
              "Meta(EC)+GcChunk same-chain collision (diagnostic, read still served): blob key={} chain={} {} "
              "(gcEtag={}, implicitEtag={}, implicitStarted={}, pending={}, removing={})",
              blobKey,
              chainId,
              reason,
              gc.gcEtag,
              gc.implicitEtag,
              gc.implicitStarted,
              gc.pendingGroups.size(),
              gc.removingGroups.size());
      }
    }
  }

  // CR data checksum verification against meta
  // Skip if data was truncated (dataLen < meta.length) — readImpl will re-read and verify.
  // 只有启用校验且同批持有 CR 元数据和数据时，才能在这里核对正文。
  if (config.enable_checksum_on_read && crResult.meta && crResult.meta->storageType == StorageType::CR &&
      crResult.dataResult) {
    // 取出保留的响应，后面依传输方式确定真实数据地址。
    auto &dr = *crResult.dataResult;
    // 按实际返回长度判断是否只有探读前缀。
    auto dataLen = static_cast<size_t>(*dr.lengthInfo);
    // 前缀不能与整块 CRC 比较，长度不足时留给完整补读。
    if (dataLen >= crResult.meta->length) {
      // 通过响应是否持有字节区分直接写入和内联返回。
      bool directRead = dr.allocatedBuf.data.empty();
      // 内联时直接校验响应载荷，非内联时校验传入的目标区。
      auto dataPtr = directRead ? dataBuffer.ptr() : (const uint8_t *)dr.allocatedBuf.data.data();
      // 对读到的完整区间重新计算 CRC32C，而非复用单独补读的校验路径。
      auto dataChecksum = ChecksumInfo::create(ChecksumType::CRC32C, dataPtr, dataLen);
      // 与元数据中的原文校验值不符时，本批结果不可交付。
      if (dataChecksum.value != crResult.meta->checksum) {
        XLOGF(DFATAL,
              "readCR: blob key={} chain={} CR data checksum={} != meta checksum={}",
              blobKey,
              chainId,
              dataChecksum.value,
              crResult.meta->checksum);
        // 将内容错误作为校验失败返回，避免误判为块缺失。
        co_return makeError(StorageClientCode::kChecksumMismatch, "CR data checksum mismatch in readCR");
      }
    }
  }

  // 把掩码及已解析的可选结果交还读、写或回收调用方。
  co_return crResult;
}

// ============================================================================
// readEC — normal EC read path
// Ref: blob readEC() in blob/ECRead.cc
// ============================================================================

// 为前台读或迁移选定一个 EC 组，先读部分分片，匹配数不足时在同组追加扫描。
CoTryTask<void> KvCacheClient::readEC(KvExecutionContextWrapper &context,
                                      flat::ChainId chainId,
                                      const ChunkId &blobId,
                                      const KvBlobKey &blobKey,
                                      const KvCacheBlobMeta &meta,
                                      net::RDMABuf buffer) {
  // 本轮选择策略、冗余读取数和校验开关均取自事务的表配置。
  const auto &config = context.config;
  // 隐式组由 CR 链映射合成，多个显式组中随机选一个，本次全扫也不切换到其他组。
  auto ecGroupResult = resolveReadEcGroup(chainId, meta);
  // 组或链表无法解析时尚未读取任何分片，直接返回定位错误。
  CO_RETURN_ON_ERROR(ecGroupResult);
  // 在协程中持有所选组及其链视图，供后续全扫和修复沿用。
  auto ecGroup = std::move(*ecGroupResult);
  // 按组内原始片号访问经偏移映射后的物理链。
  auto &ecChains = ecGroup;

  // 数据片数决定最少需要多少个匹配响应。
  auto k = ecGroup.group.ecDataFragments;
  // 校验片数限制额外读取量和可容忍的缺失数。
  auto m = ecGroup.group.ecParityFragments;
  // 将逻辑长度除以数据片数并向上取整，得到每个槽的字节跨度。
  auto fragmentLen = meta.fragmentLength(k);

  // 解析出的链位必须与组内所有数据片和校验片一一对应。
  XLOGF_IF(FATAL, ecChains.size() != (size_t)(k + m), "BUG: ecChains.size={} != k+m={}", ecChains.size(), k + m);

  // Validate user buffer can hold all k+m fragments (full recovery uses the whole buffer).
  // 按全组槽数计算容量，即使首轮只读少数片也要允许任意位置落入缓冲区。
  auto requiredSize = (uint64_t)fragmentLen * ecChains.size();
  // 仅够放原文的缓冲区可能放不下尾部填充和校验区。
  if (buffer.size() < requiredSize) {
    // 在建立分片地址之前拒绝容量不足的请求。
    co_return MAKE_ERROR_F(StorageClientCode::kInvalidArg,
                           "EC read buffer too small: {} < {}",
                           buffer.size(),
                           requiredSize);
  }

  // 用选中组的编码参数取得 ISA-L 实例，为可能的缺片恢复做准备。
  auto ecResult = erasure_coding::IsalErasureCodeHelper::getOrCreate(ecGroup.encodingArgs());
  // 编码参数无法支持时直接结束，避免发出无法解码的分片读。
  CO_RETURN_ON_ERROR(ecResult);
  // 保留实例引用，首轮凑齐匹配片后由它恢复数据缺口。
  auto &ecHelper = *ecResult;

  // Check chain availability and select k+extra fragments to read.
  // 取得当前路由判断哪些组内链有可服务目标。
  auto routing = txnClient_->getCurrentRoutingInfo();
  // 根据可用链、额外片数和本轮策略选择首批位置，保留原片号。
  auto selectedResult = selectFragmentsToRead(*routing->raw(),
                                              ecChains,
                                              k,
                                              m,
                                              config.ec_read_extra_fragments,
                                              // 配置是优先读取数据片的概率，每轮在此决定是否采用。
                                              folly::Random::randBool(config.ec_read_prefer_data_fragments),
                                              // 随机分支使用该键跨事务重试保留的种子。
                                              context.randomSeed);
  // 初筛不足 k 条可用链时返回链不可用，不能推断磁盘上已丢片。
  CO_RETURN_ON_ERROR(selectedResult);
  // 后续读数组的第 i 项对应此列表中的第 i 个原始片号。
  auto &selectedIndices = *selectedResult;

  // Read selected fragments in parallel.
  // Use a single shared IOBuffer wrapping the original buffer instead of per-fragment
  // subranges to avoid N shared_ptr copies and N IOBuffer constructions.
  // 将选中链上的读操作集中提交，各片仍单独返回状态。
  std::vector<ReadIO> reads;
  // 按首轮选中数预留请求位置，不为未读片创建请求。
  reads.reserve(selectedIndices.size());
  // 所有目标地址都在同一缓冲区内，只需一份跨批读等待有效的内存描述。
  IOBuffer sharedBuffer(buffer);
  // 同一对象各片共用块标识，靠目标链区分位置。
  auto ecChunkId = getKvChunkId(blobId, KvECFragmentChunk);

  // Only k etag-matching fragments are needed to decode; once satisfied, the storage
  // client stops retrying the remaining reads (they keep their last transient error,
  // classified as transient below) instead of driving all k+extra to completion.
  // 共享计数只用于停止多余重试，实际解码前仍需逐项检查状态和组标签。
  ReadQuorum readQuorum(k, ecGroup.group.etag);
  // 按计划顺序为每个入选位置构造整片读。
  for (auto idx : selectedIndices) {
    // 用原片号确定字节偏移，保证数据片直接落入原文顺序。
    uint8_t *data = buffer.ptr() + idx * fragmentLen;
    // 在对应物理链上从块首读取一片，所有请求借用同一内存描述。
    reads.push_back(context.createGet(ecChains[idx], ecChunkId, fragmentLen, data, &sharedBuffer));
    // 将同一计数器地址交给存储层，其生命周期覆盖批读等待。
    reads.back().quorum = &readQuorum;
  }

  // 等待各片结果回填，首轮遇链不可用或带宽限流时快速失败，留给全扫判断。
  co_await context.batchRead({reads.begin(), reads.end()},
                             true /*failFastIfChainUnavailable*/,
                             context.ioTagCache.readEC,
                             /*failFastIfBandwidthThrottled=*/true);

  // Classify read results and build fragment states for potential reconstruct-on-read.
  // 状态表覆盖整组，包含首轮从未提交的位置。
  auto total = (uint32_t)(k + m);
  // 未读位置保留默认状态，避免被当作确认缺失而触发写回。
  std::vector<ECFragmentState> fragmentStates(total);  // default: kNotRead
  // 只收集能参与当前版本解码的片号。
  std::vector<uint32_t> goodIndices;
  // 首轮可用片数最多等于提交的请求数。
  goodIndices.reserve(selectedIndices.size());
  // 读到校验片不代表需要修复，必须另有确定失效的证据。
  bool needsReconstruct = false;

  // 逐条检查完成后的请求，成功计数本身不提供解码所需的片号。
  for (size_t i = 0; i < reads.size(); i++) {
    // 将紧凑请求序号还原成状态表和缓冲区共用的位置。
    auto idx = selectedIndices[i];
    // 对照组标签分类，显式组的标签可能与对象元数据标签不同。
    auto readStatus = classifyFragmentRead(reads[i], ecGroup.group.etag);
    // 全扫和读后修复都按原片号复用本次判断。
    fragmentStates[idx].status = readStatus;
    // 只有内容读取成功且属于目标组版本时才接受该片。
    if (readStatus == ECFragmentReadStatus::kSuccess) {
      // 将可用位置加入解码候选，额外成功的片也先保留。
      goodIndices.push_back(idx);
      // 记录已确认的组版本，供后续阶段识别该位置。
      fragmentStates[idx].currentEtag = ecGroup.group.etag;
      // 保存整片校验值，直接读出的数据片可免去再次扫描。
      fragmentStates[idx].ioChecksum = reads[i].result.checksum;
    // 只有缺块或成功读到错版时才标记为可尝试修复。
    } else if (readStatus == ECFragmentReadStatus::kDefinitiveFailure) {
      // 即使已读够 k 片，也要记下存在可修复的缺口。
      needsReconstruct = true;
      // 错版保留实际标签供条件覆盖，缺块留空供仅新建写入。
      fragmentStates[idx].currentEtag = reads[i].success() ? reads[i].result.etag : ETag();
    }
  }

  // 匹配数不足时不能直接解码，先利用剩余位置和可重试的失败请求。
  if (goodIndices.size() < k) {
    // Not enough good fragments even with extras — fall back to full scan.
    // 记录一次从首轮读取转入全扫的对象。
    num_read_ec_full_scan.addSample(1, context.ioTagCache.opTagSet);
    // 将状态表移交全扫并复用已填充的缓冲区，全扫负责后续校验和修复。
    co_return co_await readECWithFullScan(context,
                                          chainId,
                                          blobId,
                                          blobKey,
                                          meta,
                                          buffer,
                                          ecGroup,
                                          std::move(fragmentStates));
  }

  // Select k good fragments, decode missing data fragments.
  // 已凑齐 k 片时直接在原缓冲区补齐数据区，解码失败立即终止。
  CO_RETURN_ON_ERROR(selectAndDecodeFragments(goodIndices, k, fragmentLen, *ecHelper, buffer, blobId, chainId));

  // Verify checksum using CRC combine.
  // 表开启校验时，整块内容通过验证后才能用于修复。
  if (config.enable_checksum_on_read) {
    // 按数据片号保留可选校验值，空项要求从恢复后的字节计算。
    std::vector<std::optional<ChecksumInfo>> dataFragIOCrcs(k);
    // 只遍历原文所在的前 k 片，校验片不属于原文。
    for (uint32_t i = 0; i < k; i++) {
      // 仅信任首轮实际读到且标签正确的数据片校验值。
      if (fragmentStates[i].status == ECFragmentReadStatus::kSuccess) {
        // 以原文顺序保存读响应的校验值，避开随机读取顺序的影响。
        dataFragIOCrcs[i] = fragmentStates[i].ioChecksum;
      }
    }
    // 合并直接读取与本地恢复的数据校验值，失败时跳过全部修复写。
    CO_RETURN_ON_ERROR(
        verifyECDataChecksum(fragmentLen, meta.length, meta.checksum, buffer, dataFragIOCrcs, blobId, chainId));
  }

  // Best-effort reconstruct-on-read for definitively inconsistent fragments.
  // 只有明确发现缺片或版本不符才进入修复策略判断。
  if (needsReconstruct) {
    // 等待修复尝试结束再释放分片状态和缓冲区，修复结果不改变读成功。
    co_await maybeReconstructOnRead(context, chainId, blobId, blobKey, meta, buffer, ecGroup, fragmentStates);
  }

  // 原文已在用户缓冲区前部，交由调用方按元数据长度消费。
  co_return Void{};
}

// ============================================================================
// readECWithFullScan — full fragment scan and recovery
// Note: No blob client equivalent (blob retries via kTxnWaitAndRetry).
// ============================================================================

// 沿用首轮选中的组和已读内容，补查未知位置并区分暂时读不够与确定无法恢复。
CoTryTask<void> KvCacheClient::readECWithFullScan(KvExecutionContextWrapper &context,
                                                  flat::ChainId chainId,
                                                  const ChunkId &blobId,
                                                  const KvBlobKey &blobKey,
                                                  const KvCacheBlobMeta &meta,
                                                  net::RDMABuf buffer,
                                                  const ResolvedEcGroup &ecGroup,
                                                  std::vector<ECFragmentState> fragmentStates) {
  // 读取全扫专用的链不可用策略及后续校验、清理配置。
  const auto &config = context.config;
  // 继续按同一组的片号查链，避免把不同布局的片拼在一起。
  auto &ecChains = ecGroup;

  // 恢复门槛沿用本组数据片数，首轮成功片也计入其中。
  auto k = ecGroup.group.ecDataFragments;
  // 仅当确认失效的片数超过校验片数时，才能判定此组无法恢复。
  auto m = ecGroup.group.ecParityFragments;
  // 使用首轮相同的片长，确保新增读取不会覆盖已保留的输入。
  auto fragmentLen = meta.fragmentLength(k);
  // 按全组规模遍历状态，包括首轮未选中的位置。
  auto total = (uint32_t)(k + m);

  // 依据传入组的编码参数取得全扫完成后使用的解码器。
  auto ecResult = erasure_coding::IsalErasureCodeHelper::getOrCreate(ecGroup.encodingArgs());
  // 无法构造解码器时不进入缺片统计或清理。
  CO_RETURN_ON_ERROR(ecResult);
  // 在全扫等待期间由获取结果保有解码器。
  auto &ecHelper = *ecResult;

  // 每个状态位置必须能映射到组内一条链。
  XLOGF_IF(FATAL, ecChains.size() != total, "BUG: ecChains.size={} != total={}", ecChains.size(), total);
  // 调用方应已保证缓冲区能覆盖最后一个校验片的末尾。
  XLOGF_IF(FATAL,
           buffer.size() < (size_t)fragmentLen * total,
           "BUG: buffer too small for recovery: {} < {}",
           buffer.size(),
           (size_t)fragmentLen * total);

  // Initialize fragmentStates if not provided by readEC's normal path.
  // 没有传入首轮状态时，所有位置都需要重新判断。
  if (fragmentStates.empty()) {
    // 用未读取状态填满整组，避免误用缓冲区里的历史字节。
    fragmentStates.resize(total);  // default: kNotRead
  }
  // 已有状态表必须与当前组等长，不能把另一种布局的下标沿用至此。
  XLOGF_IF(FATAL,
           fragmentStates.size() != total,
           "BUG: fragmentStates.size={} != total={}",
           fragmentStates.size(),
           total);

  // Collect already-classified results from the normal path.
  // Definitive results (kSuccess / kDefinitiveFailure) are kept; transient errors and kNotRead
  // fragments need (re-)reading.
  // 汇合首轮和本轮的匹配位置，解码时将从中选 k 片。
  std::vector<uint32_t> matchedIndices;
  // 用独立标志记录读成功后是否仍有明确的修复对象。
  bool needsReconstruct = false;
  // 确认失效计数用于清理决策，超时和未读位置都不计入。
  uint32_t permanentlyBadCount = 0;

  // 先遍历已有状态，确定哪些结果无须再次访问存储。
  for (uint32_t i = 0; i < total; i++) {
    // 按原片号取出首轮的分类结论。
    auto st = fragmentStates[i].status;
    // 成功片的内容仍在原缓冲区中，可以直接参加恢复。
    if (st == ECFragmentReadStatus::kSuccess) {
      // 将已匹配片计入全扫开始前的可用数。
      matchedIndices.push_back(i);
    // 首轮确认缺失或错版的位置保留原判断和条件写依据。
    } else if (st == ECFragmentReadStatus::kDefinitiveFailure) {
      // 如果其他片能还原正文，这些位置才有机会被修复。
      needsReconstruct = true;
      // 先计入首轮已证实的损失，补读时跳过它们以免重复累计。
      permanentlyBadCount++;
    }
  }

  // Read remaining fragments: those that are kNotRead or kTransientError.
  // Use a single shared IOBuffer wrapping the original buffer instead of per-fragment subranges.
  // 重新取得路由评估未决链的可用性，已选组和片号保持不变。
  auto routing = txnClient_->getCurrentRoutingInfo();
  // 本批只包含尚需取得结果的分片请求。
  std::vector<ReadIO> reads;
  // 单独保存请求到组内片号的反向映射，跳过的链不占请求槽。
  std::vector<uint32_t> readIndices;
  // 新一批读仍共享原缓冲区，先前成功的数据无需复制。
  IOBuffer sharedBuffer(buffer);
  // 沿用对象的分片块标识，补读的物理位置由组内链决定。
  auto ecChunkId = getKvChunkId(blobId, KvECFragmentChunk);

  // k matching fragments are needed in total; those from the normal path already count.
  // 用已匹配数初始化共享计数，新增成功片只需补足距离 k 的缺口。
  ReadQuorum readQuorum(k, ecGroup.group.etag, matchedIndices.size());
  // 逐个筛选组内位置，未读和暂时失败的片才有机会加入本轮。
  for (uint32_t i = 0; i < total; i++) {
    // 每个位置按先前分类判断是否已经有确定结论。
    auto st = fragmentStates[i].status;
    // 已成功和已确认失效的位置都无需补读。
    if (st == ECFragmentReadStatus::kSuccess || st == ECFragmentReadStatus::kDefinitiveFailure) {
      // 保留原数据或旧标签，避免覆盖已用于计数的结果。
      continue;
    }
    // 当前路由没有可服务目标时，无法取得新的分片证据。
    if (!hf3fs::storage::client::blob::chainAvailable(*routing->raw(), ecChains[i])) {
      // 维持未知状态，不能因链不可达增加确定失效数。
      continue;
    }
    // 以原始片号寻址，保留其他位置已读入的内容。
    uint8_t *data = buffer.ptr() + i * fragmentLen;
    // 对仍可访问的未决链追加整片读取。
    reads.push_back(context.createGet(ecChains[i], ecChunkId, fragmentLen, data, &sharedBuffer));
    // 共享包含首轮成功数的门槛，足够解码后停止多余重试。
    reads.back().quorum = &readQuorum;
    // 与请求同序记下片号，供批读结束后回填状态。
    readIndices.push_back(i);
  }

  // 即使没有可补读的链，也要继续依据已有计数判断失败类型。
  if (!reads.empty()) {
    // 等待补读完成，链不可用是否快速失败由全扫配置决定，带宽限流仍快速失败。
    co_await context.batchRead({reads.begin(), reads.end()},
                               config.ec_read_full_scan_fail_fast_if_chain_unavailable /*failFastIfChainUnavailable*/,
                               context.ioTagCache.readECFullScan,
                               /*failFastIfBandwidthThrottled=*/true);
  }

  // Classify newly-read fragments
  // 只遍历本轮发出的请求，旧结论已在首轮统计中计入。
  for (size_t readIdx = 0; readIdx < reads.size(); readIdx++) {
    // 从本轮映射表找回原片号，不能直接使用紧凑的请求序号。
    auto i = readIndices[readIdx];
    // 补读与首轮使用相同的组标签和缺失判据。
    auto readStatus = classifyFragmentRead(reads[readIdx], ecGroup.group.etag);
    // 用最新结果替换未读或暂时失败状态，供后续修复筛选。
    fragmentStates[i].status = readStatus;
    // 补读拿到正确版本后，本片可与首轮输入合并。
    if (readStatus == ECFragmentReadStatus::kSuccess) {
      // 新位置只追加一次，确保解码门槛按不同分片计数。
      matchedIndices.push_back(i);
      // 保存本次确认的组标签，与首轮成功状态保持一致。
      fragmentStates[i].currentEtag = ecGroup.group.etag;
      // 复用补读返回的校验值，省去扫描该数据片的开销。
      fragmentStates[i].ioChecksum = reads[readIdx].result.checksum;
    // 新发现的缺块和错版会改变是否还能恢复的判断。
    } else if (readStatus == ECFragmentReadStatus::kDefinitiveFailure) {
      // 保存错版标签或缺失标记，避免对未知版本做无条件覆盖。
      fragmentStates[i].currentEtag = reads[readIdx].success() ? reads[readIdx].result.etag : ETag();
      // 若最后凑齐输入，允许尝试修复本轮发现的问题。
      needsReconstruct = true;
      // 将新增确定失败累加到首轮计数，暂时出错不增加损失。
      permanentlyBadCount++;
    }
  }

  // 全扫仍不足 k 片时，依据确定失效数决定能否清理对象。
  if (matchedIndices.size() < k) {
    // 超过 m 片已确认失效，即使所有未知片都可用，本组也凑不齐 k 片。
    if (permanentlyBadCount > m) {
      // 按对象记录确定无法解码的次数，与单纯链不可用区分。
      num_ec_cannot_reconstruct.addSample(1, context.ioTagCache.opTagSet);
      XLOGF(ERR,
            "EC blob key={} chain={} permanently unrecoverable: {} permanently bad fragments > m={}, cleaning up",
            blobKey,
            chainId,
            permanentlyBadCount,
            m);
      // 判据只来自所选组，清理却针对整个对象，撤下元数据前不会探测其他组。
      auto cleanupResult = co_await cleanupUnrecoverableBlob(context,
                                                             chainId,
                                                             blobId,
                                                             blobKey,
                                                             meta,
                                                             fragmentStates,
                                                             config.read_side_effect_skip_threshold);
      // 清理冲突或失败只记日志，保留原始不可恢复结论。
      if (!cleanupResult) {
        XLOGF(WARN,
              "Best-effort cleanupUnrecoverableBlob failed for blob key={} chain={}: {}",
              blobKey,
              chainId,
              cleanupResult.error());
      }
      // 无论清理成功还是发生版本冲突，都返回默认不重试的不可恢复错误。
      co_return makeError(StorageClientCode::kECBlobUnrecoverable, "not enough matching EC fragments for recovery");
    } else {
      // 确定损失未超过冗余上限时，未知位置仍有可能补足所需片数。
      XLOGF(ERR,
            "EC blob key={} chain={} recovery failed: only {} matching fragments, need {} (transient, may retry)",
            blobKey,
            chainId,
            matchedIndices.size(),
            k);
      // 返回可由事务策略重试的服务错误，保留元数据及现有分片。
      co_return makeError(StorageClientCode::kServerError, "not enough matching EC fragments for recovery (transient)");
    }
  }

  // Select k good fragments, decode missing data fragments.
  // 从两轮累计的匹配位置恢复缺失数据，解码错误直接传回原读协程。
  CO_RETURN_ON_ERROR(selectAndDecodeFragments(matchedIndices, k, fragmentLen, *ecHelper, buffer, blobId, chainId));

  // Verify checksum using CRC combine.
  // 校验开启时须验证恢复后的原文，再考虑写回其他链。
  if (config.enable_checksum_on_read) {
    // 为每个原始数据位置准备校验来源，默认使用本地字节。
    std::vector<std::optional<ChecksumInfo>> dataFragIOCrcs(k);
    // 按逻辑数据顺序处理两轮汇合后的状态。
    for (uint32_t i = 0; i < k; i++) {
      // 只有确实读到正确版本的片才有可复用的存储校验值。
      if (fragmentStates[i].status == ECFragmentReadStatus::kSuccess) {
        // 填入对应片的 CRC，解码得到的位置继续留空。
        dataFragIOCrcs[i] = fragmentStates[i].ioChecksum;
      }
    }
    // 按元数据长度补齐期望 CRC 后比较，拒绝用校验失败的内容修复。
    CO_RETURN_ON_ERROR(
        verifyECDataChecksum(fragmentLen, meta.length, meta.checksum, buffer, dataFragIOCrcs, blobId, chainId));
  }

  // Best-effort reconstruct-on-read for definitively missing/mismatched fragments.
  // 两轮中任一轮发现确定失效都可触发修复判断。
  if (needsReconstruct) {
    // 只对确认失效的片尝试写回，未读或暂时出错的数据槽即使已解码也不写回。
    co_await maybeReconstructOnRead(context, chainId, blobId, blobKey, meta, buffer, ecGroup, fragmentStates);
  }

  // 全扫已取得可交付原文，向首轮调用者返回成功。
  co_return Void{};
}

// ============================================================================
// maybeReconstructOnRead — gated entry to reconstruct-on-read
// Only called when at least one fragment has a confirmed problem (etag mismatch
// or kChunkNotFound). Transient errors (timeout, server error) are unknown state
// and must NOT trigger reconstruct.
// ============================================================================

// 在读成功后按表配置的概率、客户端写带宽和剩余时间决定是否等待分片修复。
CoTask<void> KvCacheClient::maybeReconstructOnRead(KvExecutionContextWrapper &context,
                                                   flat::ChainId crChainId,
                                                   const ChunkId &blobId,
                                                   const KvBlobKey &blobKey,
                                                   const KvCacheBlobMeta &meta,
                                                   net::RDMABuf buffer,
                                                   const ResolvedEcGroup &ecGroup,
                                                   const std::vector<ECFragmentState> &fragmentStates) {
  // 使用本次读取的表配置，修复写带宽则由客户端统一限制。
  const auto &config = context.config;
  // 在各项限制之前计数，区分发现问题与真正尝试修复。
  num_ec_reconstruct_needed.addSample(1, context.ioTagCache.opTagSet);
  // 以配置值作为抽样概率，未选中的读请求无需额外访问存储。
  if (!folly::Random::randBool(config.enable_reconstruct_on_read)) {
    // 单列因修复策略未选中而跳过的对象数。
    num_reconstruct_skipped_disabled.addSample(1, context.ioTagCache.opTagSet);
    // 保留已恢复的原文并直接结束，读成功不依赖写回。
    co_return;
  }

  // 按确定需要写回的片数估算带宽，包含缺失的校验片。
  uint32_t numDefinitiveFailures = 0;
  // 遍历全组状态，未读取的位置也可能留在表中。
  for (auto &fs : fragmentStates) {
    // 只有缺块或错版会生成写请求，暂时不可达的片不参与计费。
    if (fs.status == ECFragmentReadStatus::kDefinitiveFailure) ++numDefinitiveFailures;
  }
  // 按实际组的整片字节数估算总写入量，包含分片尾部的填充。
  uint64_t reconstructBytes = (uint64_t)meta.fragmentLength(ecGroup.group.ecDataFragments) * numDefinitiveFailures;
  // 取得客户端级每秒写入字节额度，零值绕过限流。
  auto bwLimit = kvConfig_.reconstruct_write_bandwidth_limit();
  // 在共享令牌桶中一次尝试扣除本次写入量，额度不足时不等待补充。
  if (bwLimit > 0 && reconstructWriteLimiter_.tryConsume(reconstructBytes,
                                                         bwLimit,
                                                         kvConfig_.reconstruct_write_bandwidth_burst_seconds()) ==
                         TokenBucketRateLimiter::Outcome::kExhausted) {
    // 记录因带宽不足跳过的修复，拒绝时令牌桶不扣费。
    num_reconstruct_skipped_bandwidth.addSample(1, context.ioTagCache.opTagSet);
    // 让前台读直接结束，不为修复排队。
    co_return;
  }
  // 未设截止时间或阈值为零时放行，否则仅在启动修复前检查剩余时间是否达到阈值。
  if (!context.shouldAttemptSideEffect(config.read_side_effect_skip_threshold)) {
    // 将时间预算不足与带宽不足分开记录。
    num_reconstruct_skipped_deadline.addSample(1, context.ioTagCache.opTagSet);
    // 跳过写回不影响读成功，也不退还前面已扣的带宽额度。
    co_return;
  }

  // 这里统计获准尝试的对象，后续仍可能因版本变化跳过。
  num_ec_reconstruct.addSample(1, context.ioTagCache.opTagSet);
  // 记录计划修复字节数，实际写成功量可能更少。
  num_ec_reconstruct_bytes.addSample(reconstructBytes, context.ioTagCache.opTagSet);
  // 等待元数据复查和条件写结束，期间继续持有原文、组视图和分片状态。
  auto reconstructResult =
      co_await reconstructOnRead(context, crChainId, blobId, blobKey, meta, buffer, ecGroup, fragmentStates);
  // 即使修复协程返回错误，也只报告诊断而不改变主读结果。
  if (!reconstructResult) {
    XLOGF(WARN,
          "Best-effort reconstructOnRead failed for blob key={} chain={}: {}",
          blobKey,
          crChainId,
          reconstructResult.error());
  }
}

// ============================================================================
// cleanupUnrecoverableBlob — best-effort cleanup of permanently unrecoverable EC blob
// ============================================================================

// 对无法恢复的对象按元数据版本原子撤下可见记录并登记回收位置，再视时间预算清理分片。
CoTryTask<void> KvCacheClient::cleanupUnrecoverableBlob(KvExecutionContextWrapper &context,
                                                        flat::ChainId crChainId,
                                                        const ChunkId &blobId,
                                                        const KvBlobKey &blobKey,
                                                        const KvCacheBlobMeta &meta,
                                                        const std::vector<ECFragmentState> &fragmentStates,
                                                        Duration sideEffectSkipThreshold) {
  // 删除和写回收记录都从同一缓存对象标识派生块号。
  XLOGF_IF(FATAL, !isKvBlobId(blobId), "BUG: not a kv blob id");

  // Step 1: Atomic operation — delete MetaChunk (CAS) + create-or-update GcChunk (cleanable).
  // forCleanup records the blob's actual EC location: implicit → implicit slot (mapping chains);
  // per-blob → removingGroups (the group's own chain table). Using create(meta.etag,true)
  // unconditionally would point GC at the mapping chains and leak a per-blob blob's fragments.
  //
  // Under the relaxed coexistence invariant a no-active-writer residual GcChunk (leftover
  // removingGroups / implicit slot from a prior overwrite) may coexist with this live Meta(EC), so a
  // blind FailIfExists create would fail and abort the whole cleanup. Read the GcChunk first and merge
  // its residual, then CAS-update if one exists else FailIfExists-create. Mirrors removeForceImpl's EC path.
  // 保留旧回收记录及其版本，合并时依据元数据布局而非传入的逐片状态确定回收范围。
  std::optional<KvCacheGcInfo> existingGc;
  {
    // 只在原 CR 链查询回收块，不额外更新对象的访问时间。
    auto crResult =
        co_await readCR(context, crChainId, blobId, blobKey, kReadGc, {}, ReadFlags{}, &context.ioTagCache.cleanupBlob);
    // 读失败时无法安全合并旧任务，不能继续删除元数据。
    CO_RETURN_ON_ERROR(crResult);
    // 移出可选记录供后续构造条件写，空值表示需要首次创建。
    existingGc = std::move(crResult->gcInfo);
  }

  // 隐式布局登记映射槽，显式布局登记全部已提交组，旧记录中的 pendingGroups 也转入待删列表。
  auto gcInfo = KvCacheGcInfo::forCleanup(meta, existingGc);
  {
    // 将撤下元数据和保存回收依据放入同一个同链更新批次。
    std::vector<UpdateOp> updates;
    // 预留两项，分别对应元数据删除和回收块写入。
    updates.reserve(2);

    // Delete MetaChunk with CAS (expectedTag = meta.etag)
    // 删除只接受读到的元数据版本，避免误删并发覆盖后的新对象。
    updates.push_back(context.createRemoveUpdate(crChainId, blobId, KvMetaChunk, meta.etag));

    // GcChunk: CAS-update if one already exists (relaxed coexistence), else FailIfExists create.
    // 把合并后的回收记录序列化为内联写，用新回收标签标识此次任务。
    auto gcOp = context.createInlineWrite(crChainId,
                                          blobId,
                                          KvGcChunk,
                                          gcInfo,
                                          // 原先没有回收块时要求仅创建，阻止覆盖刚由其他请求建立的任务。
                                          existingGc ? UpdateFlags{} : UpdateFlags::FailIfExists,
                                          // 已有回收块则以它的旧标签为更新条件，防止丢失并发追加的记录。
                                          existingGc ? existingGc->gcEtag : ETag(),
                                          gcInfo.gcEtag);
    // 内联写构造失败时整批尚未发出，已准备的删除也不会执行。
    CO_RETURN_ON_ERROR(gcOp);
    // 只有回收写准备就绪才将两项一起提交。
    updates.push_back(std::move(*gcOp));

    // 等待同链原子更新完成，链不可用时不要求立即失败。
    co_await context.multiUpdate({updates.begin(), updates.end()}, false, context.ioTagCache.cleanupBlob);

    // Check results — any failure means concurrent activity, abort cleanup
    // 逐项检查更新结果，不能仅凭异步调用返回就开始删除分片。
    for (auto &update : updates) {
      // 使用每个操作回填的状态识别条件冲突或存储失败。
      auto status = update.status();
      // 任一项失败都不能确认本次已取得清理依据。
      if (!status) {
        XLOGF(WARN,
              "cleanupUnrecoverableBlob key={} chain={} atomic step failed: {}, aborting cleanup",
              blobKey,
              crChainId,
              status);
        // 将失败交给全扫路径记录，不在此继续跨链删除。
        co_return makeError(status);
      }
    }
  }

  XLOGF(INFO,
        "cleanupUnrecoverableBlob key={} chain={}: MetaChunk deleted, GcChunk created, cleaning up EC fragments",
        blobKey,
        crChainId);

  // Side-effect threshold: atomic step done, fragment cleanup can be deferred to background GC.
  // 时间不足时只推迟物理清理，此前元数据撤下和回收登记已成功。
  if (!context.shouldAttemptSideEffect(sideEffectSkipThreshold)) {
    // 记录因读时限而交给后续回收扫描的任务。
    num_cleanup_skipped_deadline.addSample(1, context.ioTagCache.opTagSet);
    // 保留回收块作为继续清理的依据，本次无需等分片删除。
    co_return Void{};
  }

  // Step 2-3: Best-effort cleanup of EC fragments (implicit and/or explicit groups) + GcChunk removal.
  // cleanupGcChunk resolves each group's chains correctly (mapping for implicit, the group's own chain
  // table for explicit), so it works for both implicit and per-blob blobs. On failure the GcChunk is
  // kept for the next GC scan.
  // 清完各组后才尝试删除回收块，cleanupGcChunk 忽略最后这次删除的错误，返回真仍可能留下记录。
  auto cleaned = co_await cleanupGcChunk(context, crChainId, blobId, gcInfo);
  // 删除出错或被其他操作抢占时仅告警，后续扫描可再处理仍存在的记录。
  if (!cleaned || !*cleaned) {
    XLOGF(WARN,
          "cleanupUnrecoverableBlob key={} chain={}: cleanup incomplete, keeping GcChunk for later GC",
          blobKey,
          crChainId);
  }

  // 返回表示本轮清理尝试结束，原读请求仍会收到不可恢复错误。
  co_return Void{};
}

}  // namespace hf3fs::kvcache
