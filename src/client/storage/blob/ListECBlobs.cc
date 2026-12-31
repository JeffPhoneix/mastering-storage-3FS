#include <folly/logging/xlog.h>

#include "client/storage/blob/Blob.h"
#include "client/storage/blob/Helper.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/serde/Serde.h"
#include "common/utils/Result.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client::blob {

// 为重同步扫描创建单链枚举请求，调用方使用逻辑 Blob 标识指定范围。
ListECBlobs StorageClientBlobImpl::createListECBlobs(ChainId chainId,
                                                     ChunkId chunkIdBegin,
                                                     ChunkId chunkIdEnd,
                                                     uint32_t maxNumChunkIdsToProcess,
                                                     void *userCtx) {
  // 保存左闭右开区间、单页数量上限和用户上下文，提交时再校验范围。
  return ListECBlobs(chainId, ChunkIdRange{chunkIdBegin, chunkIdEnd, maxNumChunkIdsToProcess}, userCtx);
}

// 从元数据块还原一页已编码的 Blob，供重同步统计和选择重建对象。
CoTryTask<BlobList> StorageClientBlobImpl::listECBlobsImpl(ExecutionContextWrapper &context,
                                                           const ListECBlobs &listECBlobs) {
  // 检查两个边界是否落在数据块标识空间允许的范围内。
  if (!inBlobIdRange(listECBlobs.chunkRange())) {
    // 越界时返回参数错误，避免转换前缀后扫到其他块类型。
    co_return makeError(StorageClientCode::kInvalidArg);
  }

  // 将首尾映射到元数据块区间，整段扫描的排他上界改为元数据前缀的下一值。
  auto metaRange = getChunkIdRange(listECBlobs.range, ChunkType::MetaChunk);
  // 沿用原链和页大小创建底层请求，无需读取各条分片链。
  auto list = txnClient_->createListChunksOp(listECBlobs.chainId(),
                                             metaRange.begin,
                                             metaRange.end,
                                             metaRange.maxNumChunkIdsToProcess);
  // 事务上下文等待这一个局部请求完成，并检查成功页的降序和续页约束。
  co_await context.listChunks({&list, 1});
  // 等待结束后仍需检查单项状态，失败结果没有可用的元数据页。
  if (!list.status()) {
    // 将底层错误交回事务框架决定是否重试。
    co_return makeError(list.status());
  }

  // 在本次尝试内组装整页，解码中途出错时不会交付半页。
  BlobList blobList;
  // 只有底层报告还有块时才构造下一次扫描范围，此时当前页必非空。
  if (list.result.moreChunksInRange) {
    // 复制逻辑范围以保留下界和每页上限。
    blobList.nextRange = listECBlobs.chunkRange();
    // 把降序末项恢复为逻辑标识并用作排他上界，下一页从更小的标识继续。
    blobList.nextRange->end = getBlobId(list.result.chunkMetaVec.back().chunkId);
  }
  // 每个元数据块对应一个结果，按本页实际条数预留空间。
  blobList.blobs.reserve(list.result.chunkMetaVec.size());
  // 沿用底层降序，使调用方看到的末项与续页边界一致。
  for (auto &chunk : list.result.chunkMetaVec) {
    // 元数据必须随块内联返回，缺失会触发致命检查。
    XLOGF_IF(FATAL, chunk.inlineData.empty(), "Blob Meta Chunk {} doesn't have inline data", chunk.chunkId);
    // 替换类型前缀，让重建请求可用逻辑标识定位同一对象。
    auto blobId = getBlobId(chunk.chunkId);
    // 每个对象独立保存解码出的布局和版本信息。
    auto blobMeta = BlobMeta{};
    // 从内联字节解析编码布局并保留块标签，解析失败则整页返回错误。
    CO_RETURN_ON_ERROR(blobMeta.deserialize(listECBlobs.chainId(), chunk));
    // 将逻辑标识与对应布局配对，供重同步判断涉及哪些分片链。
    blobList.blobs.push_back({blobId, blobMeta});
  }
  // 返回完整页，未设置下一范围时调用方结束本链扫描。
  co_return blobList;
}

// 为每个有效范围启动独立枚举事务，并等待本批请求全部结束。
CoTryTask<void> StorageClientBlobImpl::listECBlobs(std::span<ListECBlobs> listOps,
                                                   const flat::UserInfo &userInfo,
                                                   const ReadOptions &options,
                                                   std::vector<ListECBlobs *> *failedOps) {
  // 事务回调把每次尝试的结果写回原操作，调用方须保留操作数组直到等待结束。
  co_await startTransactions(MethodType::listECBlobs,
                             listOps,
                             &StorageClientBlobImpl::listECBlobsImpl,
                             userInfo,
                             options,
                             // 预先剔除起点大于终点、页大小为零或超出逻辑标识范围的请求。
                             validateChunkIdRange,
                             // 按需收集校验失败和事务执行失败的原操作指针。
                             failedOps);
  // 调用结束后重同步方还要检查单项结果再读取本页。
  co_return Void{};
}

}  // namespace hf3fs::storage::client::blob