#include <folly/logging/xlog.h>
#include <string>

#include "client/storage/blob/Blob.h"
#include "client/storage/blob/Helper.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/serde/Serde.h"
#include "common/utils/Result.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client::blob {

// 为回收工作线程创建单链扫描请求，范围使用逻辑 Blob 标识。
ListGCInfos StorageClientBlobImpl::createListGCInfos(ChainId chainId,
                                                     ChunkId chunkIdBegin,
                                                     ChunkId chunkIdEnd,
                                                     uint32_t maxNumChunkIdsToProcess,
                                                     void *userCtx) {
  // 把扫描边界和页大小保存在请求中，用户上下文随原操作保留。
  return ListGCInfos(chainId, ChunkIdRange{chunkIdBegin, chunkIdEnd, maxNumChunkIdsToProcess}, userCtx);
}

// 枚举一页回收记录，是否达到回收时间由工作线程根据记录决定。
CoTryTask<GcInfoList> StorageClientBlobImpl::listGCInfosImpl(ExecutionContextWrapper &context,
                                                             const ListGCInfos &listGCInfos) {
  // 转换回收块前缀前核对逻辑范围，允许以数据块前缀的下一值作为排他上界。
  if (!inBlobIdRange(listGCInfos.chunkRange())) {
    // 边界越出逻辑空间时拒绝扫描，避免混入其他类型的块。
    co_return makeError(StorageClientCode::kInvalidArg);
  }

  // 把逻辑区间映射到回收块区间，保留数量上限并转换全范围的结束哨兵。
  auto gcRange = getChunkIdRange(listGCInfos.range, ChunkType::GcChunk);
  // 在记录所属链上查询回收块，此时尚未访问待清理的分片链。
  auto list = txnClient_->createListChunksOp(listGCInfos.chainId(),
                                             gcRange.begin,
                                             gcRange.end,
                                             gcRange.maxNumChunkIdsToProcess);
  // 通过事务上下文等待局部枚举操作完成，成功页会先检查降序和续页约束。
  co_await context.listChunks({&list, 1});
  // 单项错误不能当作没有待回收对象的空页。
  if (!list.status()) {
    // 保留底层错误，让事务框架判断是否还能重试。
    co_return makeError(list.status());
  }

  // 本次尝试独立组装记录和续页范围，只有整页成功才返回。
  GcInfoList gcInfoList;
  // 按本页回收块数预留结果空间，尚未按时间或链状态筛选。
  gcInfoList.gcInfos.reserve(list.result.chunkMetaVec.size());
  // 有后续记录时当前页保证非空，可直接取末项作为边界。
  if (list.result.moreChunksInRange) {
    // 沿用本次扫描的下界和页大小。
    gcInfoList.nextRange = listGCInfos.range;
    // 把降序末项转回逻辑标识作为排他上界，即使本页随后被删除也可按键继续扫描。
    gcInfoList.nextRange->end = getBlobId(list.result.chunkMetaVec.back().chunkId);
  }

  // 逐个解码回收块，已开始和未开始的记录都交给工作线程。
  for (auto &chunk : list.result.chunkMetaVec) {
    // 回收记录必须内联在块元数据中，缺失会触发致命检查。
    XLOGF_IF(FATAL, chunk.inlineData.empty(), "GC Chunk {} doesn't have inline data", chunk.chunkId);
    // 将回收块前缀换回数据块前缀，得到后续回收使用的逻辑标识。
    auto blobId = getBlobId(chunk.chunkId);
    // 为当前记录单独保存分片布局、时间和开始标志。
    auto gcInfo = GcInfo{};
    // 解码内联记录并从块标签取得回收版本，失败时丢弃整页局部结果。
    CO_RETURN_ON_ERROR(gcInfo.deserialize(listGCInfos.chainId(), chunk));
    // 把逻辑标识与回收记录配对，工作线程筛选后据此创建 GCIO。
    gcInfoList.gcInfos.push_back({getBlobId(chunk.chunkId), gcInfo});
  }
  // 没有下一范围时工作线程完成当前链的枚举。
  co_return gcInfoList;
}

// 按范围分别执行扫描事务，调用方可从原操作读取回收列表或错误。
CoTryTask<void> StorageClientBlobImpl::listGCInfos(std::span<ListGCInfos> listOps,
                                                   const flat::UserInfo &userInfo,
                                                   const ReadOptions &options,
                                                   std::vector<ListGCInfos *> *failedOps) {
  // 等待所有有效范围完成，事务重试时会重新读取该范围的整页。
  co_await startTransactions(MethodType::listGCInfos,
                             listOps,
                             &StorageClientBlobImpl::listGCInfosImpl,
                             userInfo,
                             options,
                             // 先检查区间顺序、非零页大小和逻辑边界，无效项不发起存储请求。
                             validateChunkIdRange,
                             // 需要失败明细时返回指向调用方操作数组的指针。
                             failedOps);
  // 批量调用结束仍需逐项确认成功，失败页不能用于推进扫描范围。
  co_return Void{};
}

}  // namespace hf3fs::storage::client::blob