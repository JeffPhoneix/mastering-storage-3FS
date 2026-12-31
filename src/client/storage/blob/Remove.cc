#include <algorithm>
#include <folly/container/Enumerate.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/logging/xlog.h>
#include <functional>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "client/storage/ClientRequestContext.h"
#include "client/storage/StorageClient.h"
#include "client/storage/StorageClientImpl.h"
#include "client/storage/blob/Blob.h"
#include "client/storage/blob/Helper.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/Status.h"
#include "common/utils/StatusCode.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client::blob {

// 按逻辑块范围识别复制和纠删码两种表示，分窗口提交删除并跨事务重试累计进度。
CoTask<RemoveChunksResult> StorageClientBlobImpl::removeChunksImpl(ExecutionContextWrapper &context,
                                                                   const RemoveChunksOp &remove) {
  // 只允许用户数据键区间，防止直接扫描和删除内部回收块或分片。
  if (!inBlobIdRange(remove.chunkRange())) {
    // 非法边界在读取链上状态前就返回参数错误。
    co_return makeError(StorageClientCode::kInvalidArg);
  }

  // Chunks to remove, either listed from the range or point-read by exact id; the removal logic
  // below is shared by both.
  // 保存可直接从复制链删除的数据块，精确查询时只需填块号。
  ChunkMetaVector dataChunks;
  // 保存带内联布局和版本标签的元数据，供后续定位旧分片。
  ChunkMetaVector metaChunks;
  // 精确查询无需翻页，范围查询则由两次列表结果共同决定。
  bool moreChunksInRange = false;

  // 上界恰为当前块的排他终点时改用点查，避免倒序扫描漏掉该键。
  if (remove.chunkRange().end == remove.chunkRange().begin.rangeEndForCurrentChunk()) {
    // [id, id.rangeEndForCurrentChunk()) removes exactly id. With byte-inverted metadata
    // keys, a descending scan from this upper bound can skip id. Probe the DataChunk
    // with a zero-length read and fetch the inline MetaChunk by exact id. One multiRead
    // keeps CR/EC classification in a single server-side request.
    // 精确查询的下界就是两种物理键共同对应的逻辑块号。
    const auto blobId = remove.chunkRange().begin;
    // 两个结果槽位分别表示数据块和元数据块是否存在。
    std::vector<ReadIO> reads;
    reads.reserve(2);
    // 用零长度读取探测数据块，无需把待删内容传回客户端。
    reads.push_back(context.createReadIO(remove.chainId(), blobId, ChunkType::DataChunk, 0, 0, nullptr, nullptr));
    // 读取最多 4096 字节的内联元数据，后面需要从中恢复分片布局。
    reads.push_back(context.createReadIO(remove.chainId(), blobId, ChunkType::MetaChunk, 0, 4096, nullptr, nullptr));
    // 同一请求读取两种键，等待两个结果都回填后再分类。
    co_await context.multiRead({reads.begin(), reads.end()});
    // 逐项排除真实读取失败，任一表示缺失本身都不构成删除错误。
    for (auto &read : reads) {
      // 单独检查子请求状态，防止把链错误误判为键不存在。
      auto status = read.status();
      // 只有明确的块未找到可以当作该表示缺失。
      if (!status && status.code() != StorageClientCode::kChunkNotFound) {
        // 在删除前向事务层传播其他探测错误。
        co_return makeError(status);
      }
    }
    // 长度结果有效就表示数据块存在，返回字节数为零也成立。
    if (reads[0].result.lengthInfo) {
      // The CR removal below only needs the blob id.
      // 数据键与逻辑块号相同，后续无条件删数据时只需这个键。
      dataChunks.emplace_back().chunkId = blobId;
    }
    // 元数据读取成功时还须检查内联内容是否完整。
    if (reads[1].result.lengthInfo) {
      // 借用第二项结果，复制出可在读取数组销毁后使用的元数据。
      const auto &ioresult = reads[1].result;
      // The read must cover the whole inline payload or the BlobMeta deserialization below would
      // see a truncated buffer.  MetaChunks are written with chunkSize 4096 (createInlineWrite),
      // matching the read window above, so a shorter read means a malformed chunk.
      // 实际读到的字节少于块总长时，不能据残缺布局清理分片。
      if (*ioresult.lengthInfo < ioresult.chunkTotalLen) {
        XLOGF(DFATAL,
              "Blob {}@{} meta chunk read truncated: read {} of {} bytes",
              blobId,
              remove.chainId(),
              *ioresult.lengthInfo,
              ioresult.chunkTotalLen);
        // 将超出内联读窗口的异常报告给上层，不执行部分解析。
        co_return makeError(StorageClientCode::kFoundBug, "blob meta chunk larger than the read window");
      }
      // Rebuild the ChunkMeta a list of the meta range would have returned.
      // 将点查结果整理为与范围列举相同的结构，复用后续删除流程。
      auto &meta = metaChunks.emplace_back();
      // 恢复元数据类型前缀，满足反序列化对物理键的要求。
      meta.chunkId = getChunkId(blobId, ChunkType::MetaChunk);
      // BlobMeta::deserialize 会用这三个版本字段重建内联读取结果。
      meta.updateVer = ioresult.updateVer;
      meta.commitVer = ioresult.commitVer;
      meta.chainVer = ioresult.commitChainVer;
      // 记录内联元数据块的完整字节数，逻辑内容长度另由反序列化取得。
      meta.length = ioresult.chunkTotalLen;
      // 保存此次观察到的标签，删除时只能匹配该版元数据。
      meta.etag = ioresult.etag;
      // 复制内联字节，使点查数组离开作用域后仍可解析布局。
      meta.inlineData.assign(ioresult.allocatedBuf.data.begin(), ioresult.allocatedBuf.data.end());
    }
  } else {
    // 范围删除需分别列举数据键和映射后的元数据键。
    std::vector<ListChunksOp> lists;
    // 原范围直接对应复制链数据块，按请求给出的数量上限列举。
    lists.push_back(txnClient_->createListChunksOp(remove.chainId(),
                                                   remove.chunkRange().begin,
                                                   remove.chunkRange().end,
                                                   remove.chunkRange().maxNumChunkIdsToProcess));
    // 将逻辑区间转换到元数据键空间，保持对应的块号边界。
    auto metaRange = getChunkIdRange(remove.chunkRange(), ChunkType::MetaChunk);
    // 对转换后的范围单独应用列举上限，两个列表的数量可以不同。
    lists.push_back(txnClient_->createListChunksOp(remove.chainId(),
                                                   metaRange.begin,
                                                   metaRange.end,
                                                   metaRange.maxNumChunkIdsToProcess));
    // Both ranges are wrapped in one MultiListChunksOp so they come from a single server-side
    // snapshot and a blob mid CR<->EC transition is classified exactly once; a torn read would
    // only be caught later by the update-time conflict checks and cost a useless retry.
    // 用一个外层操作承载两个同链范围，避免跨表示切换时分两次观察。
    std::vector<MultiListChunksOp> multiLists;
    // 外层操作借用已构造好的列表数组，等待期间保持其地址稳定。
    multiLists.push_back(txnClient_->createMultiListChunksOp(std::span<ListChunksOp>(lists)));
    // 等待同一服务端快照的两组结果，之后再构造删除条件。
    co_await context.batchMultiListChunks({multiLists.begin(), multiLists.end()});
    // 先检查整个多范围请求能否成功执行。
    if (!multiLists[0].status()) {
      // 外层失败时不能使用可能尚未填好的子列表。
      co_return makeError(multiLists[0].status());
    }
    // 逐个核对数据范围和元数据范围的子操作状态。
    for (auto &list : lists) {
      // 任一范围失败都会使本轮分类不完整。
      if (!list.status()) {
        // 返回具体列表错误，避免只删除另一类可见的块。
        co_return makeError(list.status());
      }
    }
    // 接管第一组数据块列表，供复制链窗口逐批消费。
    dataChunks = std::move(lists[0].result.chunkMetaVec);
    // 第二组还包含每个纠删码块的内联元数据。
    metaChunks = std::move(lists[1].result.chunkMetaVec);
    // 只要任一键空间尚有未列出的项，就提示调用方继续扫描。
    moreChunksInRange = lists[0].result.moreChunksInRange || lists[1].result.moreChunksInRange;
  }

  // No DataChunk and no MetaChunk in the range: nothing to remove (the chain holds
  // no live blobs in this range).
  // 两种表示都缺失时本轮无需更新，之前重试轮次的计数仍有效。
  if (dataChunks.empty() && metaChunks.empty()) {
    // 记录空范围命中，后续空循环自然跳过全部提交。
    num_empty_removes.addSample(1, context.requestTagSet);
  }

  // 两类键各自最多列出 maxChunks 项，成功窗口跨轮累加，返回总数可能超过这个值。
  // 只有窗口更新的常规错误才按此阈值交付已有进度，下面显式识别的冲突会先返回重试。
  const auto maxChunks = remove.chunkRange().maxNumChunkIdsToProcess;
  // Number of blobs coalesced into one multiUpdate.  With batchSize == 1 each window
  // holds a single blob, so the per-blob handling below is identical to the legacy,
  // one-blob-per-RPC behavior; larger values just fold more blobs into the same RPC.
  // 每个窗口至少处理一个逻辑块，避免配置为零时循环无法推进。
  const size_t batchSize = std::max<size_t>(1, config_.remove_batch_size());

  // Plain data (CR) chunks: coalesce the per-blob [remove DataChunk, check MetaChunk
  // not exists] pairs into a single multiUpdate per window.
  {
    // 先处理数据块，后续窗口失败不会撤销已完成窗口的删除。
    auto &chunks = dataChunks;
    // 每轮从上个窗口之后继续，直到耗尽本次列出的复制块。
    for (size_t base = 0; base < chunks.size(); base += batchSize) {
      // 最后一批只处理实际剩余的块，成功计数也使用这个值。
      size_t count = std::min(batchSize, chunks.size() - base);
      // 每个窗口独立提交，操作和结果只在本轮内使用。
      std::vector<UpdateOp> updates;
      // 一个逻辑块需要一项删除和一项表示检查。
      updates.reserve(count * 2);
      // 为窗口内每个数据块连续追加一对同链操作。
      for (size_t i = base; i < base + count; ++i) {
        // 不限定数据版本，按逻辑块号删除当前复制数据。
        updates.push_back(context.createRemoveUpdate(remove.chainId(), chunks[i].chunkId, ChunkType::DataChunk, ""));
        // 同批断言元数据不存在，若已切到纠删码表示则中止整个窗口。
        updates.push_back(context.createCheckNotExists(remove.chainId(), chunks[i].chunkId, ChunkType::MetaChunk));
      }
      // 等待本窗口原子更新完成，不能按单个子操作提前累计删除量。
      co_await context.multiUpdate({updates.begin(), updates.end()});

      // multiUpdate is atomic: the whole batch commits or aborts together, so the
      // batch must be judged as a whole rather than blob by blob.  Whichever op
      // tripped the abort carries the real status; its siblings only show
      // kAbortedByBatch, so we scan every op for the conflict signals first.  A
      // concurrent writer can drop the DataChunk (kUpdateChunkNotFound) or
      // resurrect the MetaChunk (kChunkAlreadyExists); either means back off and
      // retry the whole range.
      // 遍历所有子结果寻找真正的冲突，首项可能只是被同批失败牵连。
      for (auto &update : updates) {
        // 取出本项状态码，区分表示变化与一般更新错误。
        auto code = update.statusCode();
        // 收到更新缺块或元数据已存在时，下一轮从原范围重新点查或列举。
        if (code == StorageClientCode::kUpdateChunkNotFound || code == StorageClientCode::kChunkAlreadyExists) {
          // 统计引发范围重试的冲突，一次窗口失败只记一次。
          num_remove_conflict_retry.addSample(1, context.requestTagSet);
          // 将重试交给事务层，已成功窗口的计数留在上下文中。
          co_return makeError(StorageClientCode::kTxnWaitAndRetry);
        }
      }
      // 其余错误优先报告导致整批中止的那一项。
      auto result = checkUpdateResults(updates);
      // 本窗口失败时不能把其中任何数据块算入完成数。
      if (!result) {
        // 若此前累计删除已达到请求上限，可先返回已确认的进度。
        if (context.removedBlobs >= maxChunks) {
          // 强制标记还有后续工作，提醒调用方重新扫描未完成的范围。
          co_return RemoveChunksResult(Void{}, context.removedBlobs, true);
        }
        // 尚未达到可返回的进度时传播原错误。
        CO_RETURN_ERROR(result);
      }
      // 整窗成功才累加逻辑块数，重试重新列举时不会重置该字段。
      context.removedBlobs += count;
      // 指标按删除的数据块数统计，排除配套的存在性检查。
      num_removed_cr_blobs.addSample(count, context.requestTagSet);
    }
  }

  // EC blobs: coalesce the per-blob [remove MetaChunk, write GcChunk] pairs into a
  // single multiUpdate per window, then clean up the EC fragments concurrently.
  {
    // 每个元数据块都要与对应回收记录在同一窗口内原子交接。
    auto &chunks = metaChunks;
    // 按窗口推进纠删码块，每轮先完成逻辑删除再尝试物理清理。
    for (size_t base = 0; base < chunks.size(); base += batchSize) {
      // 用剩余数量限制末窗大小，避免访问列表末尾以外的元素。
      size_t count = std::min(batchSize, chunks.size() - base);
      // 同批保存元数据删除与回收记录创建两类操作。
      std::vector<UpdateOp> updates;
      // 按窗口内顺序保留逻辑块号，清理回调用下标找回所属块。
      std::vector<ChunkId> blobIds;
      // 平行保存各块的旧分片布局和标签，删除元数据后仍能定位分片。
      std::vector<GcInfo> gcInfos;
      // 为每个块预留两个原子更新槽位。
      updates.reserve(count * 2);
      blobIds.reserve(count);
      // 回收记录与块号一一对应，两者在异步清理结束前保持有效。
      gcInfos.reserve(count);
      // 每个元数据块都要在提交前解析并构造对应的回收记录。
      for (size_t i = base; i < base + count; ++i) {
        // 将元数据键前缀换回数据前缀，得到生成其他物理键所需的逻辑块号。
        auto blobId = getBlobId(chunks[i].chunkId);
        // 使用独立对象接收当前块的长度、编码参数和版本。
        auto blobMeta = BlobMeta{};
        // 无法解析旧布局时停止本窗口，避免删掉唯一的分片定位信息。
        CO_RETURN_ON_ERROR(blobMeta.deserialize(remove.chainId(), chunks[i]));
        // 先记住当前逻辑块号，随后按相同位置存入回收记录。
        blobIds.push_back(blobId);
        // 复制旧编码布局并标记回收已开始，提交后即可清理分片。
        gcInfos.push_back(GcInfo(blobMeta, true));
        // 使用刚加入的记录生成同版本的内联写请求。
        auto &gcInfo = gcInfos.back();
        // remove meta
        // 只删除列举时看到的元数据版本，避免误删并发重编码的结果。
        updates.push_back(context.createRemoveUpdate(remove.chainId(), blobId, ChunkType::MetaChunk, blobMeta.etag));
        // write GC
        // 排他创建回收块，已有记录时不能覆盖另一轮清理或编码的状态。
        updates.push_back(context.createInlineWrite(remove.chainId(),
                                                    blobId,
                                                    ChunkType::GcChunk,
                                                    gcInfo,
                                                    UpdateFlags::FailIfExists,
                                                    "",
                                                    gcInfo.gcEtag));
      }
      // 将整个窗口的移除引用和登记回收放在同一个原子批次中。
      co_await context.multiUpdate({updates.begin(), updates.end()});

      // multiUpdate is atomic: the whole batch commits or aborts together, so it
      // is checked as a whole.  Scan every op for the conflict signals first
      // (the aborting op carries the real status, its siblings only show
      // kAbortedByBatch): a concurrent writer can drop the MetaChunk
      // (kUpdateChunkNotFound) or leave a stale GcChunk (kChunkAlreadyExists),
      // both of which mean back off and retry the whole range.
      // 逐项查找触发中止的操作，不能把同批中止当作首要原因。
      for (auto &update : updates) {
        // 使用子操作状态区分元数据消失和回收块已被占用等情况。
        auto code = update.statusCode();
        // 元数据缺失或回收块已存在时须重新观察整个范围。
        if (code == StorageClientCode::kUpdateChunkNotFound || code == StorageClientCode::kChunkAlreadyExists) {
          // 按请求记录本次纠删码删除冲突。
          num_remove_conflict_retry.addSample(1, context.requestTagSet);
          // 先返回等待重试，不对未提交窗口发起分片清理。
          co_return makeError(StorageClientCode::kTxnWaitAndRetry);
        }
      }
      // 标签不匹配走通用检查，只有未按下方阈值返回进度时，事务层才会将它转成等待重试。
      auto result = checkUpdateResults(updates);
      // 更新未全部成功时只能交付此前窗口的进度。
      if (!result) {
        // 此前成功的复制块和纠删码块共同计入请求上限。
        if (context.removedBlobs >= maxChunks) {
          // 返回已有数量并要求续扫，不能据本次列表断言删除完毕。
          co_return RemoveChunksResult(Void{}, context.removedBlobs, true);
        }
        // 进度不足时交给事务层按错误类型决定是否重试。
        CO_RETURN_ERROR(result);
      }
      // 元数据移除并登记回收即计为逻辑删除，计数无需等待分片回收。
      context.removedBlobs += count;
      // 按逻辑块计量，分片多少不会放大删除数量。
      num_removed_ec_blobs.addSample(count, context.requestTagSet);

      // Fragment + GcChunk cleanup is best-effort (leftovers are reclaimed later by
      // the GC scanner) and batched by chain across the whole window.
      // 等本窗口的清理尝试结束才进入下一窗，清理失败不扣减已确认的逻辑删除数。
      co_await removeECBlobsBatched(context, remove.chainId(), {blobIds.begin(), blobIds.end()}, gcInfos);
    }
  }

  // 返回跨轮累计的逻辑删除数及本轮列举得到的续扫标志。
  co_return RemoveChunksResult(Void{}, context.removedBlobs, moreChunksInRange);
}

namespace {

// 一项清理任务携带条件删除所需的键和版本，以及重组结果所需的标识。
struct RemoveOpTask {
  // 由调用方解释的下标，按链重排和独立重试后仍原样传回。
  size_t tag;  // opaque caller id, echoed back in onResult
  // 实际执行删除的链，也是划分原子批次的依据。
  flat::ChainId chain;
  // 保留逻辑块号，构造请求时再按块类型派生物理键。
  ChunkId blobId;
  // 区分纠删码分片与复制链上的回收记录。
  ChunkType chunkType;
  // 要求服务端匹配的版本，分片使用编码标签，回收块使用自身标签。
  ETag etag;
};

// Remove chunks, coalesced into one atomic multiUpdate per chain to save RPC round
// trips.  Because the per-chain multiUpdate is atomic, one op failing (not found /
// etag mismatch / error) aborts its whole chain and tags the innocent siblings
// kAbortedByBatch.  Those victims are retried individually (batchUpdate runs
// independent single-op updates) so one bad blob can't block the rest of the window.
// `onResult` is invoked once per task with its definitive status.
// 按链并发删除，只对受同批失败牵连的任务独立重试，最后逐项同步回报。
CoTask<void> removeByChainWithRetry(ExecutionContextWrapper &context,
                                    std::vector<RemoveOpTask> tasks,
                                    const std::function<void(const RemoveOpTask &, const Status &)> &onResult) {
  // 没有待清理任务时无需建立链分组或调用回调。
  if (tasks.empty()) {
    co_return;
  }

  // 每条链各有一组原子更新，跨链操作互不构成提交条件。
  std::map<flat::ChainId, std::vector<UpdateOp>> chainOps;
  // 按相同链和槽位保存原任务，供重试重建请求和最终回调使用。
  std::map<flat::ChainId, std::vector<RemoveOpTask>> chainTasks;
  // 按实际目标链分组，同链任务保留输入次序。
  for (auto &task : tasks) {
    // 将逻辑键、类型和期望标签转换为条件删除请求。
    chainOps[task.chain].push_back(context.createRemoveUpdate(task.chain, task.blobId, task.chunkType, task.etag));
    // 保存与刚追加的操作同下标的任务，避免依赖异步完成顺序。
    chainTasks[task.chain].push_back(task);
  }

  // Round 1: one atomic multiUpdate per chain, run concurrently.
  {
    // 收集每条链的协程，分组数组在全部等待结束前保持存活。
    std::vector<CoTask<void>> waves;
    // 每个不同链号只需启动一次原子更新。
    waves.reserve(chainOps.size());
    // 逐链创建任务，各协程只使用本链的操作数组。
    for (auto &[chain, ops] : chainOps) {
      // 链不可用时快速失败，避免清理阶段为单链长期等待。
      waves.push_back(context.multiUpdate({ops.begin(), ops.end()}, true));
    }
    // 并发执行并等待所有链返回，之后才读取第一轮状态。
    co_await folly::coro::collectAllRange(std::move(waves));
  }

  // Round 2: retry the siblings that were only aborted because another op on the same
  // chain failed.  Each retried op is an independent single-op update, so they cannot
  // re-abort each other.  UpdateOp has const members (not move-assignable), so retry
  // results are kept in `retryOps` and looked up by index when reporting.
  // 重试单独保存结果，避免覆盖含常量成员的原操作。
  std::vector<UpdateOp> retryOps;
  // 以链号和原槽位映射到紧凑重试数组，负值表示沿用首轮结果。
  std::map<flat::ChainId, std::vector<int>> retryIdxOf;
  // 遍历首轮各链的结果，为同批中止的项建立重试映射。
  for (auto &[chain, ops] : chainOps) {
    // 各链的槽位从零开始，索引表必须按链分开。
    auto &idx = retryIdxOf[chain];
    // 先假定每项已有确定结果，只有被牵连的操作会覆盖哨兵值。
    idx.assign(ops.size(), -1);
    // 从原任务取回重建条件删除所需的键和版本。
    auto &ctasks = chainTasks[chain];
    // 在链内按原序逐项判断是否需要解除同批依赖。
    for (size_t j = 0; j < ops.size(); ++j) {
      // 只重试被其他操作拖累的项，保留真正触发失败的原始状态。
      if (ops[j].abortedByBatch()) {
        // 在追加前记录新槽位，回报时据此找到第二轮结果。
        idx[j] = (int)retryOps.size();
        // 沿用原标签重新构建请求，不能因重试放宽删除条件。
        retryOps.push_back(context.createRemoveUpdate(chain, ctasks[j].blobId, ctasks[j].chunkType, ctasks[j].etag));
      }
    }
  }
  // 没有被牵连的任务时直接使用首轮状态。
  if (!retryOps.empty()) {
    // 每项独立提交，某个版本冲突不会再中止其他重试项。
    co_await context.batchUpdate({retryOps.begin(), retryOps.end()}, true);
  }

  // Report the definitive status of every task; a retried op wins for its victim slot.
  // 所有网络操作结束后按链顺序串行回报，回调无需并发修改清理标记。
  for (auto &[chain, ops] : chainOps) {
    // 取回该链任务，保留调用方分配的原始标识。
    auto &ctasks = chainTasks[chain];
    // 读取同链的重试下标表，确定每个槽位的最终来源。
    auto &idx = retryIdxOf[chain];
    // 每个原任务只触发一次回调，无论是否经历第二轮。
    for (size_t j = 0; j < ops.size(); ++j) {
      // 重试结果优先，未重试项保留第一轮成功或实际错误。
      const UpdateOp &eff = idx[j] >= 0 ? retryOps[idx[j]] : ops[j];
      // 同步传递原任务和最终状态，回调在本协程返回前消费它们。
      onResult(ctasks[j], eff.status());
    }
  }
}

}  // namespace

// 先按真实分片链批量清理，再为已确认清理的块移除复制链上的回收记录。
CoTask<void> StorageClientBlobImpl::removeECBlobsBatched(ExecutionContextWrapper &context,
                                                         flat::ChainId chainId,
                                                         std::span<const ChunkId> blobIds,
                                                         std::span<GcInfo> gcInfos) {
  // 两个借用区间按窗口内的逻辑块下标对应。
  const size_t n = blobIds.size();
  // 数量不一致会使删除条件错配到别的块，属于调用约定错误。
  XLOGF_IF(FATAL, gcInfos.size() != n, "BUG, blobIds/gcInfos size mismatch {} {}", n, gcInfos.size());
  // 空窗口无需获取路由或启动清理。
  if (n == 0) {
    co_return;
  }

  // 各块用同一份路由快照还原各自的旧链布局。
  auto routing = getCurrentRoutingInfo();

  // A blob is removed (its GcChunk dropped) only when every fragment is confirmed
  // gone.  Start optimistic and clear the flag on any unresolved failure.
  // 每块初始假设可清理，任何未确认的分片都会永久清除此轮资格。
  std::vector<bool> cleaned(n, true);

  // Phase A: remove fragments, batched by real target chain (blobs use different
  // shuffle seeds, so fragment index does not map to a shared chain).  Batch victims
  // are retried inside the helper.  Any unresolved failure (including an etag mismatch
  // from a concurrent re-encode that took over the fragment slot) clears `cleaned`, so
  // the GcChunk is kept and the GC scanner reconciles it later via removeECFragments.
  {
    // 汇集整个窗口的分片任务，稍后按目标链重新分组。
    std::vector<RemoveOpTask> tasks;
    // 用任务标识映射回所属块和片号，避免重排后把错误归给其他块。
    std::vector<std::pair<size_t, uint32_t>> taskMeta;  // tag -> (blobIdx, fragmentIdx)
    // 逐块还原布局，单块路由失败不阻止其余块清理。
    for (size_t b = 0; b < n; ++b) {
      // 使用该块保存的链表版本和种子，不能把不同块的同号分片视为同链。
      auto ecChains = gcInfos[b].ecChains(routing);
      // 解析失败时无法证明该块的旧片已清空。
      if (!ecChains) {
        XLOGF(ERR, "Failed to get ec chains of blob {}@{}, {}", blobIds[b], chainId, ecChains.error());
        // 保留该块的回收记录，供路由恢复后重试。
        cleaned[b] = false;
        // 跳过本块的全部分片任务，继续处理下一块。
        continue;
      }
      // 为当前块的每个数据片和校验片生成一个删除任务。
      for (auto [fragmentIdx, ecChain] : folly::enumerate(*ecChains)) {
        // 以映射表当前大小分配任务标识，并按旧编码标签约束删除。
        tasks.push_back({taskMeta.size(), ecChain, blobIds[b], ChunkType::ECFragmentChunk, gcInfos[b].ecEtag});
        // 记录该任务对应的窗口下标和片号，供回调定位失败。
        taskMeta.push_back({b, (uint32_t)fragmentIdx});
      }
    }
    // 转交任务数组并等待所有回调，引用捕获的映射表在此期间保持有效。
    co_await removeByChainWithRetry(context, std::move(tasks), [&](const RemoveOpTask &task, const Status &status) {
      // 通过原标识还原块和分片位置，不依赖链分组后的回报顺序。
      auto [b, fragmentIdx] = taskMeta[task.tag];
      // 删除成功或目标分片已缺失都不影响该块的清理资格。
      if (status || status.code() == StorageClientCode::kUpdateChunkNotFound) {
        // 只结束当前回调，其他片的失败标记不会被成功结果重置。
        return;
      }
      // 批删遇到标签冲突不在这里换标签再删，保留回收记录供 gcImpl 调用 removeECFragments 复查。
      cleaned[b] = false;
      XLOGF(ERR,
            "Failed to remove blob {}@{} fragment {}@{}, error {}",
            blobIds[b],
            chainId,
            fragmentIdx,
            task.chain,
            status);
      // 按最终失败的分片数计量，同批中止后重试成功的项不计入。
      num_remove_fragments_failed.addSample(1, context.requestTagSet);
    });
  }

  // Phase B: drop the GcChunks of fully-cleaned blobs.  They all live on the CR chain,
  // so they coalesce into one atomic multiUpdate; batch victims are retried so one
  // GcChunk whose etag was taken over by a concurrent encode can't strand the rest.
  // A leftover GcChunk is reclaimed by the GC scanner, so failures are only logged.
  {
    // 第二阶段只收集有资格移除回收记录的逻辑块。
    std::vector<RemoveOpTask> tasks;
    // 重新遍历窗口，使用第一阶段所有回调合并后的判断。
    for (size_t b = 0; b < n; ++b) {
      // 只有路由有效且每片都确认消失的块才能撤销回收凭据。
      if (cleaned[b]) {
        // 在原复制链按回收标签删除，任务标识可直接使用窗口下标。
        tasks.push_back({b, chainId, blobIds[b], ChunkType::GcChunk, gcInfos[b].gcEtag});
      }
    }
    // Blobs whose fragments weren't all confirmed gone keep their GcChunk for the GC
    // scanner to reclaim later.
    // 未进入第二阶段的块数等于窗口大小减去可删除记录数。
    if (auto notCleaned = n - tasks.size(); notCleaned > 0) {
      // 单独统计因分片未确认而保留回收记录的逻辑块数。
      num_remove_blob_not_cleaned.addSample(notCleaned, context.requestTagSet);
    }
    // 等待同链批次和必要的独立重试，最终失败仅记录日志。
    co_await removeByChainWithRetry(context, std::move(tasks), [&](const RemoveOpTask &task, const Status &status) {
      // 回收块已不存在与本次删除成功具有相同效果。
      if (status || status.code() == StorageClientCode::kUpdateChunkNotFound) {
        // 已清理的记录无需告警，也不影响其他任务。
        return;
      }
      XLOGF(ERR, "Failed to remove GcInfo of blob {}@{}, error {}", blobIds[task.tag], chainId, status);
    });
  }

  // 结束尽力清理，已提交的逻辑删除结果由调用方保留。
  co_return;
}

namespace {

// Conditional-remove guards and flags are not supported by the blob client (conditional removal
// is owned by the kvcache client); reject ops that set them explicitly instead of silently
// ignoring them. Clean ops in the same call still proceed.
// 在通用范围校验后逐项排除不支持的条件删除，合法请求继续执行。
std::vector<RemoveChunksOp *> validateRemoveOps(const std::vector<RemoveChunksOp *> &ops) {
  // 先检查区间顺序、非零处理上限和逻辑块键空间。
  auto validOps = validateChunkIdRange(ops);
  // 只从调度指针列表剔除非法项，原操作仍用于回填失败结果。
  std::erase_if(validOps, [](RemoveChunksOp *op) {
    // 无更新标志、无期望标签且访问时间上限为零才是无条件删除。
    if (op->flags == UpdateFlags{} && op->expectedEtag.empty() && op->maxAccessTimestamp == 0) {
      // 保留该操作交给范围删除事务。
      return false;
    }
    XLOGF(ERR,
          "removeChunks op on chain {} range {} sets flags/expectedEtag/maxAccessTimestamp, not supported",
          op->chainId(),
          op->chunkRange());
    // 在原对象标记参数错误，避免忽略调用方的保护条件而误删数据。
    setErrorCodeOfOp(op,
                     Status(StorageClientCode::kInvalidArg,
                            "blob removeChunks does not support flags/expectedEtag/maxAccessTimestamp"));
    // 将已标错的操作从有效列表移除。
    return true;
  });
  // 只调度既满足范围约束又未携带条件的请求。
  return validOps;
}

}  // namespace

// 按范围分别运行删除事务，调用方从各项取得完成数和是否需要续扫。
CoTryTask<void> StorageClientBlobImpl::removeChunks(std::span<RemoveChunksOp> removeOps,
                                                    const flat::UserInfo &userInfo,
                                                    const WriteOptions &options,
                                                    std::vector<RemoveChunksOp *> *failedOps) {
  // 先筛选合法范围，再等待各事务及重试完成并收集失败项。
  co_await startTransactions(MethodType::removeChunks,
                             removeOps,
                             &StorageClientBlobImpl::removeChunksImpl,
                             userInfo,
                             options,
                             validateRemoveOps,
                             failedOps);
  // BlobDirectory::removeRangeOnChains 逐链检查状态并累加删除数，只对仍需续扫的链重发原范围。
  co_return Void{};
}

}  // namespace hf3fs::storage::client::blob
