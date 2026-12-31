#include <algorithm>
#include <cassert>
#include <folly/logging/xlog.h>

#include "client/storage/StorageClient.h"
#include "client/storage/blob/Blob.h"
#include "client/storage/blob/Helper.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/Result.h"
#include "common/utils/SemaphoreGuard.h"
#include "common/utils/StatusCode.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/storage/Common.h"
#include "fmt/core.h"

namespace hf3fs::storage::client::blob {

namespace {
// Combine the data-chunk list and meta-chunk list of one blob-id range into the blob-level chunk
// list. A blob is represented either by a plain data chunk (CR) or by a meta chunk (EC); both lists
// must come from the same snapshot so a blob is neither missed nor double-counted. Returns an error
// result if a meta chunk fails to deserialize.
// 把同一快照的两路降序结果合成逻辑页，只交付双方都已扫过的标识区间。
ListChunksResult combineBlobLists(ChainId chainId,
                                  const ChunkIdRange &blobRange,
                                  const ListChunksOp &dataList,
                                  const ListChunksOp &metaList) {
  // 只有另一路已扫过候选标识，才能把它作为下一页的排他上界。
  auto noMoreBlobAfter = [&](auto &list, auto blobId) -> bool {
    // 比较双方边界前必须统一为数据块前缀，否则类型字节会主导排序。
    XLOGF_IF(FATAL, !isBlobId(blobId), "BUG");
    // 例如另一路降序返回 9、7 且还有续页，候选 8 可以交付，候选 5 要等可能存在的 6。
    return !list.result.moreChunksInRange || blobId >= getBlobId(list.result.chunkMetaVec.back().chunkId);
  };

  // 按逻辑标识统一排序并去重，后续逆序遍历即可从最大标识开始交付。
  std::map<ChunkId, ChunkMeta> blobs;
  // 任一路尚未读完都需要续页，合并后超过页大小也会置位。
  bool moreChunksInRange = dataList.result.moreChunksInRange || metaList.result.moreChunksInRange;
  // 先检查普通副本数据块能否进入本页的共同覆盖区间。
  for (auto &chunk : dataList.result.chunkMetaVec) {
    // 数据块标识本身就是对外使用的 Blob 标识。
    auto blobId = chunk.chunkId;
    // 数据区间返回其他前缀意味着底层结果与请求不符。
    XLOGF_IF(FATAL, !isBlobId(blobId), "Not blobid");
    // 元数据页若尚未扫到此处，提前交付会让续页跳过更大的编码对象。
    if (noMoreBlobAfter(metaList, blobId)) {
      // 普通副本直接沿用数据块的长度、版本和校验信息。
      blobs.emplace(blobId, chunk);
    } else {
      // 暂缓交付该对象，让下一次范围查询重新覆盖它。
      moreChunksInRange = true;
    }
  }

  // 再从元数据页补入普通数据区间无法列出的纠删码对象。
  for (auto &metaChunk : metaList.result.chunkMetaVec) {
    // 去掉元数据类型造成的排序差异，再与数据页末项比较。
    auto blobId = getBlobId(metaChunk.chunkId);
    // 仅在数据页也已覆盖该标识时才解码，避免越过尚未读取的数据块。
    if (noMoreBlobAfter(dataList, blobId)) {
      auto blobMeta = BlobMeta{};
      // 解析失败使整个逻辑页报错，底层查询重试已结束，本层不会重发这对请求。
      RETURN_ON_ERROR(blobMeta.deserialize(chainId, metaChunk));

      // create chunk meta from blob meta
      // 为编码对象构造与普通数据块同形的结果，调用方无需识别元数据前缀。
      auto dataChunk = ChunkMeta{.chunkId = blobId,
                                 // 更新版本、提交版本和链版本均取自本次快照中的元数据块。
                                 .updateVer = metaChunk.updateVer,
                                 .commitVer = metaChunk.commitVer,
                                 .chainVer = metaChunk.chainVer,
                                 // 合成项固定报告干净状态，不逐个查询分片状态。
                                 .chunkState = ChunkState::CLEAN,
                                 // 沿用元数据块的校验字段，此处没有读取并重算逻辑数据的校验值。
                                 .checksum = metaChunk.checksum,
                                 // 文件长度查询需要编码前的逻辑字节数。
                                 .length = blobMeta.length,
                                 // 保留元数据块的标签和时间戳以标识这一版本。
                                 .etag = metaChunk.etag,
                                 .timestamp = metaChunk.timestamp,
                                 // 内联编码信息已在本层消费，不作为普通块内容向上返回。
                                 .inlineData = {}};
      // 按逻辑标识插入，若已有同键数据项则保留先插入的值。
      blobs.emplace(blobId, dataChunk);
    } else {
      // 数据页尚未覆盖此对象，需在后续页重新枚举。
      moreChunksInRange = true;
    }
  }

  // 单独构造受调用方页大小限制的输出序列。
  ChunkMetaVector chunkVec;
  // 从最大逻辑标识向下遍历，首项可直接用于末块查询。
  for (auto iter = blobs.rbegin(); iter != blobs.rend(); iter++) {
    // 逐项检查左闭右开边界，避免把错误映射的键作为合法续页位置。
    XLOGF_IF(FATAL,
             iter->second.chunkId < blobRange.begin || iter->second.chunkId >= blobRange.end,
             "BUG: {} {}",
             iter->second.chunkId,
             blobRange);
    // 最终输出必须全部使用逻辑前缀。
    XLOGF_IF(FATAL, !isBlobId(iter->second.chunkId), "Not blob id");
    // 两路各自最多返回一页，合并后再按逻辑对象数截断，入口已拒绝零上限。
    if (chunkVec.size() < std::max(blobRange.maxNumChunkIdsToProcess, 1u)) {
      // 按降序追加，使最后交付的标识可以用作下一页的排他上界。
      chunkVec.push_back(iter->second);
    } else {
      // 即使两路都已扫完，被页大小截掉的对象仍要求调用方继续查询。
      moreChunksInRange = true;
    }
  }

  // 空页没有可用的标识游标，需要核实输入也确实为空。
  if (chunkVec.empty()) {
    // 任一路有记录时至少应能交付最大标识，否则分页无法前进。
    XLOGF_IF(FATAL, !dataList.result.chunkMetaVec.empty() || !metaList.result.chunkMetaVec.empty(), "BUG");
  }

  // 将逻辑页和续页标志一起写入成功结果。
  return ListChunksResult{Void{}, chunkVec, moreChunksInRange};
}
}  // namespace

// 按整批请求的范围类型选择扫描路径，禁止在一次调用中混用两种游标。
CoTryTask<void> StorageClientBlobImpl::listChunks(std::span<ListChunksOp> ops,
                                                  const flat::UserInfo &userInfo,
                                                  const ReadOptions &options,
                                                  std::vector<ListChunksOp *> *failedOps) {
  // 以设置了时间范围的操作数区分纯时间批次和混合批次。
  size_t numTimestampOps = 0;
  // 先检查整批再发请求，避免发现混用时已有部分操作执行。
  for (auto &op : ops) {
    // 只有显式携带时间范围的项才计入时间扫描。
    numTimestampOps += op.timestampRange.has_value();
  }

  // Timestamp-range and chunk-id-range listing take different paths with different semantics, so
  // one call must not mix them; reject the whole batch instead of silently splitting it.
  // 时间项只占一部分时整批拒绝，两种路径对块类型和空页的约定不同。
  if (numTimestampOps > 0 && numTimestampOps < ops.size()) {
    XLOGF(ERR,
          "listChunks call mixes {} timestamp-range and {} chunk-id-range ops, not supported",
          numTimestampOps,
          ops.size() - numTimestampOps);
    // 保留原数组地址以便把错误写回每个调用方操作。
    std::vector<ListChunksOp *> ioPtrs = createVectorOfPtrsFromOps<ListChunksOp>(ops);
    // 混合批次中两类请求都失败，不单独执行其中一类。
    for (auto op : ioPtrs) {
      // 逐项标记参数错误，让未提供失败列表的调用方也能识别拒绝原因。
      setErrorCodeOfOp(op,
                       Status(StorageClientCode::kInvalidArg,
                              "cannot mix timestamp-range and chunk-id-range ops in one listChunks call"));
    }
    // 仅在调用方请求明细时收集整批失败项。
    if (failedOps != nullptr) {
      // 追加原操作指针，调用方仍负责操作数组的生命周期。
      collectFailedOps(ioPtrs, *failedOps, MethodType::listChunks, userInfo);
    }
    // 直接结束批量调用，具体错误保存在各项状态中。
    co_return Void{};
  }

  // 排除混用后只要存在时间项，整批就按时间索引扫描。
  if (numTimestampOps > 0) {
    // 时间扫描保留底层游标，仅向编码工作线程交付普通数据块。
    co_await listChunksByTimestamp(ops, userInfo, options, failedOps);
  } else {
    // 纯标识范围和空批次走双区间查询路径。
    co_await listChunksBypassTxn(ops, userInfo, options, failedOps);
  }
  // 两条路径都在等待结束前完成原操作结果的回填。
  co_return Void{};
}

// Timestamp-range listing bypasses the transaction framework like the chunk-id-range path: the
// ops are forwarded directly to the storage client, which owns retry and sets nextTimestampRange
// from the last (pre-filter) chunk of each page. The blob layer then drops every non-DataChunk
// entry in place: the server's timestamp index covers all chunk types on the chain, but callers
// (the EC worker scan) want CR blobs only. A page may end up empty while moreChunksInRange is
// still set; callers continue via nextTimestampRange.
// 按时间索引获取原始页，再就地筛出可供编码扫描的普通副本。
CoTryTask<void> StorageClientBlobImpl::listChunksByTimestamp(std::span<ListChunksOp> ops,
                                                             const flat::UserInfo &userInfo,
                                                             const ReadOptions &options,
                                                             std::vector<ListChunksOp *> *failedOps) {
  // 记录起点，统计从提交到底层返回及过滤完成的耗时。
  auto startTime = hf3fs::SteadyClock::now();
  // 两种扫描共用枚举方法标签，用户维度再按调用者区分。
  auto requestTagSet = monitor::instanceTagSet(std::string{magic_enum::enum_name(MethodType::listChunks)});
  auto userTagSet = requestTagSet.newTagSet(monitor::TagKey::kUid, fmt::to_string(userInfo.uid));
  // 作用域结束时记录本次调用的整体延迟。
  monitor::ScopedLatencyWriter overallLatency(overall_latency, requestTagSet);
  // 用作用域计数器跟踪并发调用，协程等待期间仍计入在途数。
  monitor::ScopedCounterWriter userCalls(
      concurrent_user_calls,
      atomic_concurrent_user_calls[static_cast<size_t>(MethodType::listChunks)].value,
      1,
      requestTagSet);
  // 按批次增加运行数，不随本页返回的块数变化。
  num_running_ops.addSample(1, requestTagSet);
  // 离开作用域时配对扣减，覆盖底层请求失败的情况。
  SCOPE_EXIT { num_running_ops.addSample(-1, requestTagSet); };

  // 保存原操作地址，底层回填和后续过滤都作用于同一批对象。
  std::vector<ListChunksOp *> ioPtrs = createVectorOfPtrsFromOps<ListChunksOp>(ops);
  // 未要求返回明细时用局部容器承接失败指针。
  std::vector<ListChunksOp *> failedIOVec;
  // 保持后续失败统计和通道检查不依赖调用方是否提供输出容器。
  if (failedOps == nullptr) failedOps = &failedIOVec;

  // 底层负责重试，并在过滤前用末项时间戳和标识设置续页位置。
  co_await txnClient_->listChunks(ops, userInfo, options);

  // 时间页共用检查入口，但只检查续页非空，不做按块类型的计数。
  ChunkTagSets chunkTagSets{requestTagSet};
  // 分别处理每个时间范围，某一项失败不影响其他成功页。
  for (auto op : ioPtrs) {
    // Checks the pre-filter invariant (moreChunksInRange implies a non-empty page).
    // 原始页按时间扫描，块号不必严格降序。
    checkAndRecordListResult(*op, chunkTagSets);
    // 失败项保留底层状态，不能把它解释成没有候选对象。
    if (!op->status()) {
      // 跳过过滤，稍后统一收集失败指针。
      continue;
    }
    // 末项即使是被滤掉的元数据块，也要保留它的时间戳和块号，才能接着扫同一时间戳下的其他块。
    std::erase_if(op->result.chunkMetaVec,
                  // 按前缀剔除元数据、回收记录和纠删码分片等非数据块。
                  [](const ChunkMeta &chunk) { return !chunk.chunkId.data().starts_with(ChunkType::DataChunk); });
  }

  // 在过滤完成后汇总调用方实际可见的处理量及错误。
  addMetrics(ops, requestTagSet, userTagSet, startTime);
  // 从全部原操作中追加状态非成功的项。
  collectFailedOps(ioPtrs, *failedOps, MethodType::listChunks, userInfo);
  // 检查失败项是否仍占用已分配的通道，发现残留时触发诊断。
  reportNumFailedOps(*failedOps, MethodType::listChunks, userInfo);
  // 过滤后可能一项不剩，scanEcTaskSync 在配额未满时仍按 nextTimestampRange 续扫。
  co_return Void{};
}

// 为每个逻辑范围成对查询数据块和元数据块，由存储客户端统一重试。
CoTryTask<void> StorageClientBlobImpl::listChunksBypassTxn(std::span<ListChunksOp> ops,
                                                           const flat::UserInfo &userInfo,
                                                           const ReadOptions &options,
                                                           std::vector<ListChunksOp *> *failedOps) {
  // 从校验前开始计时，使双路查询和本地合并都计入本批耗时。
  auto startTime = hf3fs::SteadyClock::now();
  // 用枚举方法及用户标识分别汇总请求与用户维度的指标。
  auto requestTagSet = monitor::instanceTagSet(std::string{magic_enum::enum_name(MethodType::listChunks)});
  auto userTagSet = requestTagSet.newTagSet(monitor::TagKey::kUid, fmt::to_string(userInfo.uid));
  // 整体延迟覆盖等待同链查询和逐页合并的时间。
  monitor::ScopedLatencyWriter overallLatency(overall_latency, requestTagSet);
  // 并发调用数按外层批次计量，不因拆成两路而翻倍。
  monitor::ScopedCounterWriter userCalls(
      concurrent_user_calls,
      atomic_concurrent_user_calls[static_cast<size_t>(MethodType::listChunks)].value,
      1,
      requestTagSet);
  // 批次进入执行阶段时增加运行计数。
  num_running_ops.addSample(1, requestTagSet);
  // 即使所有范围都校验失败，退出时也要扣回本批计数。
  SCOPE_EXIT { num_running_ops.addSample(-1, requestTagSet); };

  // 保留全量原操作指针，最终收集失败项时还要包含未通过校验的范围。
  std::vector<ListChunksOp *> ioPtrs = createVectorOfPtrsFromOps<ListChunksOp>(ops);
  // 为不接收失败明细的调用方准备临时指针列表。
  std::vector<ListChunksOp *> failedIOVec;
  // 使用局部列表时只在本次协程内检查失败项。
  if (failedOps == nullptr) failedOps = &failedIOVec;

  // 逐项检查范围顺序、非零上限和逻辑边界，错误写回原项后从待发集合剔除。
  auto validOps = validateChunkIdRange(ioPtrs);

  // 至少有一个有效范围才分配子操作并访问存储。
  if (!validOps.empty()) {
    // Build one MultiListChunksOp per blob-level op, each carrying the data-chunk range and the
    // meta-chunk range on the same chain, so both ranges are listed from a single snapshot.
    // Fault tolerance is handled entirely by batchMultiListChunks' storage-client-level retry
    // (including debug-flag fault injection), so there is no blob-layer injection here.
    //
    // The sub-ops are kept in one flat vector (2 per op: [data, meta]) to avoid a heap allocation
    // per op; each MultiListChunksOp then spans a 2-element window into it. The flat vector is
    // fully populated (and reserved so it never reallocates) before any span is taken, so the
    // spans stay valid for the whole call.
    // 由当前协程持有两路请求及返回页，组合操作只借用其中的连续元素。
    std::vector<ListChunksOp> subOps;
    // 每个有效范围固定占两个位置，提前分配整批所需容量。
    subOps.reserve(validOps.size() * 2);
    // 按有效项顺序构造相邻的一对请求，回填时按同一顺序定位原操作。
    for (auto op : validOps) {
      // 第一项直接查询数据块，逻辑范围和原链无需转换。
      subOps.push_back(txnClient_->createListChunksOp(op->chainId(),
                                                      op->chunkRange().begin,
                                                      op->chunkRange().end,
                                                      op->chunkRange().maxNumChunkIdsToProcess));
      // 第二项替换起止前缀，整段扫描的排他上界也随类型切换。
      auto metaRange = getChunkIdRange(op->chunkRange(), ChunkType::MetaChunk);
      // 元数据查询使用同一条链和相同页大小，覆盖对应的编码对象。
      subOps.push_back(txnClient_->createListChunksOp(op->chainId(),
                                                      metaRange.begin,
                                                      metaRange.end,
                                                      metaRange.maxNumChunkIdsToProcess));
    }

    // 每个组合操作是底层路由和重试的一个单位。
    std::vector<MultiListChunksOp> multiOps;
    // 组合操作数与有效原操作数一一对应。
    multiOps.reserve(validOps.size());
    // 子操作全部就位后再建立视图，后续等待期间不再改变底层数组大小。
    for (size_t i = 0; i < validOps.size(); i++) {
      // 从偶数位置借用连续两项，使同一对象范围的两路查询随同一次请求发送。
      multiOps.push_back(txnClient_->createMultiListChunksOp(std::span<ListChunksOp>(subOps).subspan(i * 2, 2)));
    }

    // 同一对范围随组合请求一起重试，成功时两页来自同一快照，后续翻页会重新取快照。
    co_await txnClient_->batchMultiListChunks(multiOps, userInfo, options);

    // 复用块类型标签，分别统计两路返回的物理块。
    ChunkTagSets chunkTagSets{requestTagSet};
    // 使用有效项下标关联组合状态和两个子页，跳过此前已拒绝的原项。
    for (size_t i = 0; i < validOps.size(); i++) {
      // 写回目标是调用方的逻辑操作，不能把子请求地址交给调用方。
      auto op = validOps[i];
      // 偶数位置保存普通数据块页。
      auto &dataList = subOps[i * 2];
      // 紧邻的奇数位置保存同一快照下的元数据页。
      auto &metaList = subOps[i * 2 + 1];
      // 组合失败时不能只用成功的一路拼出可能缺项的页面。
      if (!multiOps[i].status()) {
        // 把组合错误写回对应逻辑操作，留给批末统一收集。
        setResultOfOp(op, makeError(multiOps[i].status()));
        // 跳过本对结果，继续交付其他独立范围。
        continue;
      }
      // Same result invariants + metrics as the transaction path (see checkAndRecordListResult).
      // 检查数据页严格降序且续页时非空，合并依赖其末项边界。
      checkAndRecordListResult(dataList, chunkTagSets);
      // 对元数据页执行相同检查，保证转换前缀后可比较双方进度。
      checkAndRecordListResult(metaList, chunkTagSets);
      // 将合并出的逻辑页或元数据解析错误写回原操作。
      setResultOfOp(op, combineBlobLists(op->chainId(), op->range, dataList, metaList));
    }
  } else {
    // 没有有效项时仅对非空输入报错，空批次无需发送请求。
    XLOGF_IF(ERR, ops.size() > 0, "Empty list of ops: all the {} listChunks ops are invalid", ops.size());
  }

  // 按原始请求统计完成量和错误，避免把两个子查询算作两次逻辑操作。
  addMetrics(ops, requestTagSet, userTagSet, startTime);
  // 同时收集范围校验、底层查询和合并解码三个阶段的失败项。
  collectFailedOps(ioPtrs, *failedOps, MethodType::listChunks, userInfo);
  // 核对失败操作的通道编号已清零，此处只检查而不负责释放。
  reportNumFailedOps(*failedOps, MethodType::listChunks, userInfo);
  // 批量等待已结束，各范围的成败由各自结果表示。
  co_return Void{};
}

// 从逻辑页首项取末块，供 FileOperation 按链推算文件长度或按单块范围查询块长。
CoTryTask<void> StorageClientBlobImpl::queryLastChunk(std::span<QueryLastChunkOp> ops,
                                                      const flat::UserInfo &userInfo,
                                                      const ReadOptions &options,
                                                      std::vector<QueryLastChunkOp *> *failedOps) {
  // 按末块查询方法建立请求上下文，记录用户、调试选项和原批大小。
  ClientRequestContext requestCtx(MethodType::queryLastChunk, userInfo, &options.debug(), config_, ops.size());

  // 临时列表只保存原查询地址，随协程结束释放容器。
  std::vector<QueryLastChunkOp *> failedIOVec;
  // 未传失败列表时也为逐项错误提供可追加的容器。
  if (failedOps == nullptr) failedOps = &failedIOVec;

  // 固定输入顺序，以便把枚举页映射回原末块查询。
  auto opsPtrs = createVectorOfPtrsFromOps<QueryLastChunkOp>(ops);
  // 由当前协程持有中间枚举请求，直至所有末块结果转换完成。
  std::vector<ListChunksOp> listOps;
  // 每个查询生成一个同链同范围的枚举操作，不跨链合并统计。
  for (auto op : opsPtrs) {
    // queryChunksByChain 只查末块时每链取一项，要求统计全部块时把上限设为 UINT32_MAX。
    auto listOp = createListChunksOp(op->chainId(),
                                     op->chunkRange().begin,
                                     op->chunkRange().end,
                                     op->chunkRange().maxNumChunkIdsToProcess,
                                     op->userCtx);
    // 依次移入临时数组，使查询和枚举的下标保持一致。
    listOps.push_back(std::move(listOp));
  }

  // queryLastChunk (used for the file-length query) is read-only and lists chunk-id ranges (never
  // timestamp ranges), so it takes the same atomic batchMultiListChunks path as listChunks.
  // 等待双区间快照合并完成，失败明细稍后转换为原查询指针。
  co_await listChunksBypassTxn({listOps.begin(), listOps.end()}, userInfo, options, nullptr);

  // 按输入下标逐页转换，单项错误不会阻止其他链返回末块。
  for (size_t idx = 0; idx < listOps.size(); idx++) {
    // 直接写调用方的查询对象，结果在中间数组销毁后仍有效。
    auto &op = *opsPtrs[idx];
    // 借用对应枚举页读取状态、逻辑长度和续页标志。
    auto &list = listOps[idx];
    // 先区分查询失败与成功空页，避免把存储错误误报为文件无数据。
    if (!list.status()) {
      // 保留原错误供文件操作层区分块不存在与其他失败。
      op.result = {list.status()};
      if (failedOps) {
        // 追加原查询地址，避免返回即将销毁的临时枚举操作。
        failedOps->push_back(&op);
      }
    // 成功但无逻辑块时没有可读取的首项。
    } else if (list.chunkMetaVec()->empty()) {
      // 标识扫描的空页不能带续页标志，否则没有可用于推进的末项。
      XLOGF_IF(FATAL, list.result.moreChunksInRange, "BUG");
      // FileOperation 按零计数跳过空范围，避免把存在但长度为零的块误判为缺块。
      op.result = QueryLastChunkResult{Void{}, ChunkId(), 0, 0, 0, false};
    } else {
      // queryChunksByChain 用最大块号乘布局块大小再加末块字节数，空洞也计入文件长度。
      op.result = QueryLastChunkResult{Void{},
                                       list.result.chunkMetaVec[0].chunkId,
                                       list.result.chunkMetaVec[0].length,
                                       0,
                                       0,
                                       list.result.moreChunksInRange};
      // 只累计本页已交付的对象，存在续页时这些数值不代表完整范围。
      for (auto &chunk : list.result.chunkMetaVec) {
        // 普通副本和编码对象都按一个逻辑块计数。
        op.result.totalNumChunks++;
        // 累加逻辑字节数，不计元数据或冗余分片占用的空间。
        op.result.totalChunkLen += chunk.length;
      }
    }
  }

  // 所有原查询已写回，调用方逐项检查状态后再使用末块信息。
  co_return Void{};
}

}  // namespace hf3fs::storage::client::blob