#include "client/blob_kv/ReadPlanner.h"

#include <algorithm>
#include <cassert>
#include <cstring>
#include <folly/memory/UninitializedMemoryHacks.h>
#include <limits>
#include <tuple>
#include <utility>

#include "common/utils/Crc32c.h"

namespace hf3fs::blob_kv {

namespace {

// 按载荷存放方式检查表级限制，给后续切片和内存分配提供可信长度。
Result<uint64_t> validateLogicalSize(const KeyRecord &record, const TableConfig &config) {
  // 内联值没有外置位置，长度直接取自已解码的记录。
  if (record.isInlineValue()) {
    // 用与表容量一致的宽度比较内联字节数。
    const uint64_t logicalSize = static_cast<uint64_t>(record.inlineSize);
    // 记录格式正确仍可能超过当前表允许的单值上限。
    if (logicalSize > config.max_value_size()) [[unlikely]] {
      // 将超限的持久化长度报告为数据损坏，阻止按该长度分配。
      return makeError(StatusCode::kDataCorruption,
                       fmt::format("inline value size {} exceeds max_value_size {}",
                                   logicalSize,
                                   static_cast<uint64_t>(config.max_value_size())));
    }
    // 内联尾部长度已在解码时核实，可直接作为逻辑大小。
    return logicalSize;
  }
  // 外置值逐段检查块内范围并累加字节数，同一值即使区间互不相交也不能重复引用同一块。
  return validateLocations(record, config.chunk_size(), config.max_value_size(), config.chunkDataCapacity());
}

}  // namespace

// 先核实元数据块编码，再按表配置验证可用于读取的逻辑布局。
Result<ValidatedKeyRecord> decodeKeyRecord(std::string_view bytes, const TableConfig &config) {
  // 从原始字节解析记录并检查墓碑、内联尾部及空值校验约束。
  auto record = decodeMetaChunkRecord(bytes);
  // 格式有误时保留解码错误，不能继续解释位置列表。
  RETURN_ON_ERROR(record);
  // 用该表的块大小和单值上限检查持久化字段。
  auto logicalSize = validateLogicalSize(*record, config);
  // 拒绝将越界位置或错误长度交给物理规划器。
  RETURN_ON_ERROR(logicalSize);
  // 一次交付记录及验证所得长度，调用方无需重新累加。
  return ValidatedKeyRecord{.record = std::move(*record), .logicalSize = *logicalSize};
}

// 把对象内的一段连续区间拆成逐块读取的交集，同时固定逻辑拼装顺序。
void appendReadParts(Uuid table,
                     size_t requestIndex,
                     const KeyRecord &meta,
                     uint64_t sliceOffset,
                     uint64_t sliceLength,
                     ReadBatchRuntime *batch) {
  // 调用方须先建立批次及该请求的输出槽位。
  assert(batch != nullptr);
  // 请求号随后同时用于索引运行状态和回填结果。
  assert(requestIndex < batch->requests.size());
  // 空区间不需要任何物理操作或校验槽。
  if (sliceLength == 0) {
    // 保持已有物理工作列表不变。
    return;
  }
  // 同一切片跨多个位置时共用这一请求的校验数组。
  auto &request = batch->requests[requestIndex];
  // 每个请求只规划一次，片号必须从零开始。
  assert(request.partCrc32cs.empty());
  // 每个位置最多贡献一个交集，按此上限预留槽位。
  request.partCrc32cs.reserve(meta.locations.size());
  // 用调用方已检查过边界的起点和长度得到右开端点。
  const uint64_t sliceEnd = sliceOffset + sliceLength;
  // 从快照提取写入时的链表编号，供后续按组查路由。
  const auto chainTableId = flat::ChainTableId(static_cast<uint32_t>(meta.chunkChainTableId));
  // 配套保留历史版本，避免扩容改变旧块的映射。
  const auto chainTableVersion = flat::ChainTableVersion(static_cast<uint32_t>(meta.chunkChainTableVersion));
  // 位置列表按对象顺序连接，首个位置从逻辑零点开始。
  uint64_t locationLogicalStart = 0;

  // 依次累加位置长度，块内物理偏移不参与对象位置的推进。
  for (const auto &location : meta.locations) {
    // 已到达切片右端时，后续位置都不再相交。
    if (locationLogicalStart >= sliceEnd) {
      // 提前结束遍历，避免为对象剩余部分建立读计划。
      break;
    }
    // 当前右端同时是下一个位置的逻辑起点。
    const uint64_t locationLogicalEnd = locationLogicalStart + location.size;
    // 当前位置必须延伸到切片起点之后，恰好相接时没有公共字节。
    if (locationLogicalEnd > sliceOffset) {
      // decodeKeyRecord has already validated every UUID and physical range.
      // 只为相交位置提取组成数据块号所需的标识。
      auto chunkUuid = uuidFromLocation(location);
      // 此处依赖记录解码阶段已经逐项检查过块标识。
      assert(chunkUuid.hasValue());
      // 裁掉当前物理位置中早于切片起点的前缀。
      const uint64_t overlapStart = std::max(locationLogicalStart, sliceOffset);
      // 末片只读到切片右端，不能越过当前位置末尾。
      const uint64_t overlapEnd = std::min(locationLogicalEnd, sliceEnd);
      // 交集非空且不超过单个位置长度，可用物理读的长度类型表示。
      const auto length = static_cast<uint32_t>(overlapEnd - overlapStart);
      // 在物理排序前按对象次序分配连续片号。
      const size_t partIndex = request.partCrc32cs.size();
      // 先保存合并所需的字节数，校验值留待本片读完后填写。
      request.partCrc32cs.push_back(ReadRequestRuntime::PartCrc32c{.length = length, .crc32c = 0});
      // 将交集加入可跨请求重排的物理工作列表。
      batch->parts.push_back(ReadPartPlan{
          // 保留逻辑归属，派发失败时据此定位结果槽。
          .requestIndex = requestIndex,
          // 即使片段被排到另一轮，也能找到预留的校验槽。
          .partIndex = partIndex,
          // 物理读取和提交复制使用同一交集长度。
          .length = length,
          // 目标缓冲区从切片首字节开始，不能直接使用对象绝对偏移。
          .logicalOffset = overlapStart - sliceOffset,
          // 结合对象表和位置中的块标识构造存储层使用的块号。
          .dataChunkId = makeBlobId(table, *chunkUuid),
          // 同一对象的各片段携带记录中指定的链表编号。
          .tableId = chainTableId,
          // 解析具体目标链时还需匹配该链表版本。
          .tableVersion = chainTableVersion,
          // 在位置原有块内偏移上加上被切掉的前缀字节数。
          .chunkOffset = static_cast<uint32_t>(uint64_t(location.offset) + (overlapStart - locationLogicalStart)),
      });
    }
    // 即使整段位于切片之前，也要累计其长度以定位后续交集。
    locationLogicalStart = locationLogicalEnd;
  }
  // 校验位置列表确实覆盖到请求末尾，防止遗漏尾段。
  assert(sliceEnd <= locationLogicalStart);
}

// 为首次写入提供逻辑输出，跨轮重复调用时保留已拼好的内容。
std::span<uint8_t> ReadOutputBuffer::ensureAllocated(uint64_t size) {
  // 外借、零长度或已分配的目标都无需再申请内存。
  if (!attached_ && size > 0 && owned_.empty()) {
    // 成功读会覆盖整个目标，分配时省去逐字节初始化。
    folly::resizeWithoutInitialization(owned_, size);
    // 将后续提交的写入视图绑定到自有存储。
    span_ = owned_;
  }
  // 两种所有权路径都通过同一视图交付写入地址。
  return span_;
}

// 将调用方提供的整段可写内存设为本次逻辑请求的输出。
void ReadRequestRuntime::attachOutput(std::span<uint8_t> callerOutput) {
  // 所有片段都按逻辑长度规划，目标大小必须与之相符。
  assert(callerOutput.size() == logicalSize);
  // 只保存视图，调用方在完成前仍负责维持内存有效。
  destination.attach(callerOutput);
}

// 首个读轮次按请求长度准备输出，已挂接时沿用原地址。
void ReadRequestRuntime::ensureOutputBuffer() { destination.ensureAllocated(logicalSize); }

// 失败请求在等候版本复查前就可放弃本次拼装占用的内存。
void ReadRequestRuntime::releaseOutput() {
  // 解除外部绑定或释放自有向量，已写到外部的字节不会回滚。
  destination.release();
  // 同时归还尚未复制的内联源块容量。
  std::vector<uint8_t>{}.swap(inlineMetaChunk);
}

// 读取成功后趁本轮接收区仍有效，将字节和校验值分别归位。
void ReadRequestRuntime::commitPart(const ReadPartPlan &part, const uint8_t *scratchData, uint32_t scratchCrc32c) {
  // 取得跨轮目标，避免把临时缓冲区地址保存到请求中。
  const auto dst = destination.span();
  // 先确认逻辑起点有效，随后才能安全计算剩余空间。
  assert(part.logicalOffset <= dst.size());
  // 本次拷贝长度必须完全落在目标视图内。
  assert(part.length <= dst.size() - part.logicalOffset);
  // 校验槽的序号和长度必须与规划时生成的片段配对。
  assert(part.partIndex < partCrc32cs.size() && partCrc32cs[part.partIndex].length == part.length);
  // 按请求内偏移写入，其他轮次可独立填充前后片段。
  std::memcpy(dst.data() + part.logicalOffset, scratchData, part.length);
  // 保存 ChunkStore 从返回校验信息还原或从接收区算出的 CRC32C，合并时无需再扫描输出。
  partCrc32cs[part.partIndex].crc32c = scratchCrc32c;
}

// 从已保留的元数据块尾部交付内联字节，按配置决定是否先验算。
Result<Void> ReadRequestRuntime::materializeInlineValue(bool verifyCrc) {
  // 只有内联记录才允许把元数据尾部解释成载荷。
  assert(hasInlineValue());
  // 提取尾部视图前确认源块至少容纳完整逻辑值。
  assert(logicalSize <= inlineMetaChunk.size());
  // 只取末尾载荷，排除序列化记录头对校验和输出的影响。
  const auto payload = std::span<const uint8_t>(inlineMetaChunk).last(logicalSize);
  // 启用整值校验时在写入调用方目标前检查源数据。
  if (verifyCrc) {
    // 在原始内联字节上计算校验值，无需先分配输出。
    const uint32_t actual = crc32c::checksum(payload.data(), payload.size());
    // 与记录中的整值校验不符时，本请求不能交付数据。
    if (actual != meta.crc32) [[unlikely]] {
      // 解除目标并释放源块，后续不再使用载荷视图。
      releaseOutput();
      // 向批次返回数据损坏以及实测和预期校验值。
      return makeError(
          StatusCode::kDataCorruption,
          fmt::format("BlobKV inline value CRC32C mismatch: actual={:08x}, expected={:08x}", actual, meta.crc32));
    }
  }
  // 校验通过或关闭校验后才按需取得最终目标。
  const auto dst = destination.ensureAllocated(logicalSize);
  // 两端长度必须一致，确保一次复制交付完整内联值。
  assert(dst.size() == payload.size());
  // 从元数据块直接写入最终目标，中间不再保存载荷副本。
  std::memcpy(dst.data(), payload.data(), payload.size());
  // 复制结束即可释放源块，此后只保留目标中的字节。
  std::vector<uint8_t>{}.swap(inlineMetaChunk);
  // 通知批次可以将该请求转为命中响应。
  return Void{};
}

// 消费已完成的请求状态，区分随响应返回数据与写入外部目标两种结果。
GetRsp ReadRequestRuntime::intoResponse() && {
  // 把记录所有权交给响应，避免复制位置和标签。
  return GetRsp{.meta = std::move(meta),
                // 只转移自有存储，外借缓冲区仍归调用方。
                .data = destination.takeOwned(),
                // 保留与本次数据对应的元数据修订标识。
                .etag = std::move(etag),
                // 即使响应向量为空，也要独立交付有效字节数。
                .logicalSize = logicalSize,
                // 缺块复查另建请求，替代值随响应返回，不能沿用首轮挂接目标的标志。
                .readIntoOutputBuffer = destination.isAttached()};
}

// 按预留片号还原逻辑字节顺序，避免物理调度顺序改变校验结果。
uint32_t ReadRequestRuntime::computeCombinedCrc32c() const {
  // 没有片段时不能访问首项。
  if (partCrc32cs.empty()) {
    // 空字节串以零作为拼接初值。
    return 0;
  }
  // 首片校验值直接代表初始逻辑前缀。
  uint32_t combinedCrc32c = partCrc32cs[0].crc32c;
  // 从第二片开始依次扩展前缀，单片请求无需合并。
  for (size_t partIndex = 1; partIndex < partCrc32cs.size(); ++partIndex) {
    // 合并需要新追加片段的长度，不能使用累计前缀长度。
    combinedCrc32c = crc32c::combine(combinedCrc32c, partCrc32cs[partIndex].crc32c, partCrc32cs[partIndex].length);
  }
  // 整值读将结果与记录比较，切片读还会与其他切片继续拼接。
  return combinedCrc32c;
}

// 扫描本批内联请求并逐键交付，返回值仅表示是否走过内联路径。
bool ReadBatchRuntime::materializeInlineValues(bool verifyCrc, GetResults *results) {
  // 结果数组由调用方按原请求数创建并贯穿两个阶段。
  assert(results != nullptr);
  // 没有暂存的内联载荷时省去整个请求数组的扫描。
  if (!hasInlineReads) {
    // 让本地完成路径知道本次没有内联数据需要计量。
    return false;
  }
  // 按原请求号遍历，使每个响应和错误都回到调用方对应位置。
  for (size_t i = 0; i < requests.size(); ++i) {
    // 读取准备阶段保留的源及可能在两阶段之间挂接的目标。
    auto &request = requests[i];
    // 外置值和已直接回答的请求都不应从元数据尾部取数。
    if (!request.hasInlineValue()) {
      // 留给相应完成路径处理，避免覆盖已有响应。
      continue;
    }
    // 准备阶段后若挂接的目标长度不符，setOutputBuffer 已将该项标为失败。
    if ((*results)[i].hasError()) {
      // 放弃失败请求占用的内存，保留原结果中的失败原因。
      request.releaseOutput();
      // 不再为这个键分配或复制载荷。
      continue;
    }
    // 各键独立按开关校验并复制，一项失败不阻断其余键。
    if (auto res = request.materializeInlineValue(verifyCrc); res.hasError()) {
      // 将内联校验失败写回对应请求，避免被解释成未命中。
      (*results)[i] = makeError(std::move(res.error()));
      // 失败请求不能再转换为成功响应。
      continue;
    }
    // 把完成的记录和目标状态移入结果，供本地完成或混合批次返回。
    (*results)[i] = std::optional<GetRsp>(std::move(request).intoResponse());
  }
  // 即使某个键失败也已执行内联处理，具体成败看各项结果。
  return true;
}

// 从原请求筛出可查询的键，建立紧凑块号与原结果下标的对应关系。
MetaReadBatch MetaReadBatch::build(Uuid table, std::span<const GetReq> reqs, uint32_t maxKeyLen, GetResults &results) {
  // 新批次只包含即将送往键存储的有效项。
  MetaReadBatch batch;
  // 按全部键都合法的情形预留块号与原下标空间。
  batch.metaChunkIds_.reserve(reqs.size());
  batch.requestIndices_.reserve(reqs.size());

  // 保持原始遍历次序，重复键也分别拥有自己的结果位置。
  for (size_t i = 0; i < reqs.size(); ++i) {
    // 键长按字节比较，空键和长度恰好达到上限的键都可送读。
    if (auto validation = validateKey(reqs[i].key, maxKeyLen); validation.hasError()) [[unlikely]] {
      // 参数错误直接归到原请求，不影响同批合法键。
      results[i] = makeError(std::move(validation.error()));
      // 无效键不生成块号，也不占元数据返回数组的位置。
      continue;
    }
    // 在指定表的命名空间中生成该键的元数据块号。
    batch.metaChunkIds_.push_back(makeMetaChunkId(table, reqs[i].key));
    // 与新块号同步追加原下标，便于后续恢复请求顺序。
    batch.requestIndices_.push_back(i);
  }
  // 全部键无效时返回空批次，调用方可跳过存储访问。
  return batch;
}

// 将元数据读结果分为直接回答、暂存内联源和规划外置读取三类。
Result<ReadBatchRuntime> prepareReadBatch(const MetaReadBatch &metaBatch,
                                          std::span<KeyStore::ReadResult> metaResults,
                                          Uuid table,
                                          ReadPayloadMode mode,
                                          const TableConfig &tableConfig,
                                          uint64_t maxLogicalBytes,
                                          GetResults &results) {
  // 紧凑结果须与送读的有效键逐项对应，否则无法可靠归属数据。
  if (metaBatch.size() != metaResults.size()) [[unlikely]] {
    // 返回整批内部错误，交由元数据查询方统一标记失败。
    return makeError(
        StatusCode::kFoundBug,
        fmt::format("read preparation size mismatch: requests={} metadata={}", metaBatch.size(), metaResults.size()));
  }

  // 原结果数包含未送读的非法键，决定逻辑状态数组大小。
  const size_t requestCount = results.size();
  // 将本批待完成的请求状态和物理计划一起返回给客户端。
  ReadBatchRuntime runtime;
  // 保留每个原请求的位置，直接完成的键无需额外压缩映射。
  runtime.requests.resize(requestCount);
  // 只有完整取值模式会在此阶段产生外置读计划。
  if (mode == ReadPayloadMode::kFullValues) {
    // 先按有效键数预留片段空间，跨块对象可继续扩展。
    runtime.parts.reserve(metaBatch.size());
  }

  // 从零累计完整取值模式下命中对象的逻辑字节。
  uint64_t aggregateReadBytes = 0;
  // 遍历紧凑元数据结果，分别决定该键的后续读取方式。
  for (size_t j = 0; j < metaBatch.size(); ++j) {
    // 恢复过滤超长键之前的请求号，供所有结果分支使用。
    const size_t requestIndex = metaBatch.requestIndex(j);
    // 映射必须落在原请求数组内才能写入对应状态。
    if (requestIndex >= requestCount) [[unlikely]] {
      // 下标错误使批次映射不可信，停止继续规划。
      return makeError(
          StatusCode::kFoundBug,
          fmt::format("read preparation request index {} exceeds request count {}", requestIndex, requestCount));
    }
    // 按紧凑下标取源，稍后可直接移走其中的载荷和版本。
    auto &metaResult = metaResults[j];
    // 先区分元数据块不存在与其他读取失败。
    if (!metaResult.status.isOK()) {
      // 元数据块缺失代表键未命中，与外置数据块丢失的语义不同。
      if (metaResult.status.code() == StorageClientCode::kChunkNotFound) {
        // 保留预置空结果，只累计未命中数。
        ++runtime.numNotFound;
      // 其他存储错误需要明确交给该键的调用者。
      } else {
        // 转移逐项错误，其他成功键仍可继续准备。
        results[requestIndex] = makeError(std::move(metaResult.status));
      }
      // 没有可用元数据时跳过解码。
      continue;
    }

    // 按实际字节数构造二进制视图，使用该表配置核实布局。
    auto decoded = decodeKeyRecord(
        std::string_view(reinterpret_cast<const char *>(metaResult.data.data()), metaResult.data.size()),
        tableConfig);
    // 持久化格式或位置校验失败时只拒绝当前键。
    if (decoded.hasError()) {
      // 保存具体损坏原因，避免误报键不存在。
      results[requestIndex] = makeError(std::move(decoded.error()));
      // 坏记录不参与字节预算或物理读规划。
      continue;
    }

    // 墓碑虽有元数据块，对查询者仍表现为键不存在。
    if (decoded->record.tombstone) {
      // 与块缺失共用未命中统计，结果继续保持空值。
      ++runtime.numNotFound;
      // 删除记录不生成可见的空对象响应。
      continue;
    }

    // 纯元数据读以及打开非内联对象都可直接交付记录和版本。
    if (mode == ReadPayloadMode::kMetadataOnly ||
        (mode == ReadPayloadMode::kInlineOnly && !decoded->record.isInlineValue())) {
      // 保留逻辑长度但不携带数据，读器之后可按位置按需取片。
      results[requestIndex] = std::optional<GetRsp>(GetRsp{.meta = std::move(decoded->record),
                                                           .data = {},
                                                           .etag = std::move(metaResult.etag),
                                                           .logicalSize = decoded->logicalSize});
      // 直接回答的键无需占用整值读取预算或保留载荷。
      continue;
    }

    // 打开读器只取快照，不受整批完整值字节上限约束。
    if (mode == ReadPayloadMode::kFullValues) {
      // 用剩余额度比较当前长度，避免先相加导致无符号溢出。
      if (decoded->logicalSize > maxLogicalBytes - aggregateReadBytes) {
        // 首查超限时 lookupKeyRecords 改写整批结果，缺块复查超限时调用方保留首轮缺块错误。
        return makeError(StatusCode::kInvalidArg,
                         fmt::format("batchGet logical bytes exceed limit {}", maxLogicalBytes));
      }
      // 内联和外置值按同一逻辑字节口径扣减额度。
      aggregateReadBytes += decoded->logicalSize;
    }

    // 内联值也没有外置位置，须同时排除内联载荷才能把这条活记录判为零字节对象。
    if (decoded->record.locations.empty() && !decoded->record.isInlineValue()) {
      // 用有值的可选响应保留空对象与缺失键的区别。
      results[requestIndex] = std::optional<GetRsp>(GetRsp{.meta = std::move(decoded->record),
                                                           .data = {},
                                                           .etag = std::move(metaResult.etag),
                                                           .logicalSize = decoded->logicalSize});
      // 零字节对象没有待复制的源或待派发的片段。
      continue;
    }

    // 需要延后完成的键将元数据保存在原请求对应的运行状态中。
    auto &request = runtime.requests[requestIndex];
    // 保留位置和整值校验信息，供规划及完成阶段使用。
    request.meta = std::move(decoded->record);
    // 缺块后可用此版本与再次读取的记录比较。
    request.etag = std::move(metaResult.etag);
    // 目标分配和完整区间规划都以已验证的长度为准。
    request.logicalSize = decoded->logicalSize;
    // 内联值已随元数据到达，只需等待最终输出确定。
    if (request.hasInlineValue()) {
      // 移走整块原始字节，避免在挂接目标前先复制一次载荷。
      request.inlineMetaChunk = std::move(metaResult.data);
      // 让完成阶段知道需要扫描并交付内联值。
      runtime.hasInlineReads = true;
    // 其余待完成请求均有外置位置，需要生成物理读。
    } else {
      // 从对象零偏移覆盖整个值，按位置拆分为可排序的片段。
      appendReadParts(table, requestIndex, request.meta, /*sliceOffset=*/0, request.logicalSize, &runtime);
    }
  }

  // 返回跨轮状态，直接完成项和逐键错误已写入外部结果数组。
  return runtime;
}

// 清理已有错误的请求，路由前后均可调用以避免无效派发。
void eraseFailedParts(std::vector<ReadPartPlan> &parts, const GetResults &results) {
  // 任一片段导致请求失败时，按共同的请求号移除其所有片段。
  std::erase_if(parts, [&results](const ReadPartPlan &part) { return results[part.requestIndex].hasError(); });
}

// 计算已成功交付的逻辑字节，复查替换值时仍需遵守原批次上限。
uint64_t returnedValueBytes(const GetResults &results) {
  // 失败和未命中都不占已交付额度。
  uint64_t bytes = 0;
  // 按请求累计，跨块对象只统计一次。
  for (const auto &result : results) {
    // 外层成功且内层存在对象才算命中。
    if (result.hasValue() && result->has_value()) {
      // 使用逻辑大小，避免漏计写入外部目标的字节。
      bytes += (**result).logicalSize;
    }
  }
  // 返回已用额度供调用方计算剩余可读量。
  return bytes;
}

// 为普通批量读挑出需要重查元数据的外置缺块请求。
std::vector<size_t> requestsToReread(const ReadBatchRuntime &batch, const GetResults &results) {
  // 保存原请求下标，复查结果还需映射回首轮位置。
  std::vector<size_t> indices;
  // 每个结果槽最多入选一次，同一键在输入中重复出现时仍分开复查。
  for (size_t i = 0; i < results.size(); ++i) {
    // 只有缺块错误且原记录确实引用外置数据时才可通过版本复查判别。
    if (results[i].hasError() && results[i].error().code() == StorageClientCode::kChunkNotFound &&
        !batch.requests[i].meta.locations.empty()) {
      // 保留该键在原请求和首轮快照中的共同索引。
      indices.push_back(i);
    }
  }
  // 空列表让完成阶段跳过额外的元数据往返。
  return indices;
}

// 在链路由解析后重排物理工作，使相近读尽量落入相邻缓冲区。
void sortReadPartsByLocality(std::span<ReadPartPlan> parts) {
  // Physical locality sort (see header): group by target HDD node, then 16MiB
  // chunk, then ascending offset. Logical part order is preserved separately
  // via logicalOffset, so this is safe to reorder for disk access patterns.
  // 原地调整片段次序，逻辑输出和校验槽均保持不动。
  std::sort(parts.begin(), parts.end(), [](const ReadPartPlan &a, const ReadPartPlan &b) {
    // 先按目标链聚集，再按块号分组，最后按块内偏移递增排列。
    return std::tie(a.chainId, a.dataChunkId, a.chunkOffset) < std::tie(b.chainId, b.dataChunkId, b.chunkOffset);
  });
}

}  // namespace hf3fs::blob_kv
