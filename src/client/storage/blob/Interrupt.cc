#include <cassert>
#include <folly/container/Enumerate.h>
#include <folly/lang/Bits.h>
#include <folly/logging/xlog.h>
#include <optional>
#include <vector>

#include "client/storage/ClientRequestContext.h"
#include "client/storage/StorageClient.h"
#include "client/storage/StorageClientImpl.h"
#include "client/storage/blob/Blob.h"
#include "client/storage/blob/Helper.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "common/utils/Uuid.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client::blob {

// 构造一页编码中断请求，用户上下文仍由调用者管理。
InterruptEncodeOp StorageClientBlobImpl::createInterruptEncodeOp(ChainId chainId,
                                                                 ChunkId chunkIdBegin,
                                                                 ChunkId chunkIdEnd,
                                                                 uint32_t maxNumChunkIdsToProcess,
                                                                 void *userCtx) {
  // 分配请求号并保存对象区间，执行时才切换到回收块前缀。
  return InterruptEncodeOp(nextRequestId(),
                           chainId,
                           ChunkIdRange{chunkIdBegin, chunkIdEnd, maxNumChunkIdsToProcess},
                           userCtx);
}

// 通过条件改写回收记录，使仍持有旧标签的编码提交无法按原条件完成。
CoTryTask<InterruptEncodeResult> StorageClientBlobImpl::interruptEncodeImpl(ExecutionContextWrapper &context,
                                                                            const InterruptEncodeOp &interrupt) {
  // 拒绝越过数据前缀的范围，避免在错误的键空间启动回收。
  if (!inBlobIdRange(interrupt.range)) {
    co_return makeError(StorageClientCode::kInvalidArg);
  }

  // 替换区间前缀，整段扫描的排他上界也随之平移。
  auto range = getChunkIdRange(interrupt.range, ChunkType::GcChunk);
  // 只向指定副本链请求这一页回收记录。
  auto list =
      txnClient_->createListChunksOp(interrupt.chainId(), range.begin, range.end, range.maxNumChunkIdsToProcess);
  // 等待操作结果写回后再读取状态和分页信息。
  co_await context.listChunks({&list, 1});
  // 列举失败时没有可靠游标，整页错误交给事务层。
  if (!list.status()) {
    co_return makeError(list.status());
  }

  // 本轮单独积累续扫范围与成功改写的块号。
  InterruptEncodeResult result;
  // 还有更小的键时才安排续扫。
  if (list.result.moreChunksInRange) {
    // 保留原下界和每页数量限制。
    result.nextRange = interrupt.range;
    // 降序页尾换回对象编号，作为下一页不包含的上界。
    result.nextRange->end = getBlobId(list.chunkMetaVec()->back().chunkId);
  }

  // 每个更新对象持有自己的序列化字节，直至批量写结束。
  std::vector<UpdateOp> updates;
  // 按源链逐条处理，既不按记录年龄筛选，也不检查布局是否包含待重建的分片链。
  for (auto &chunk : list.result.chunkMetaVec) {
    // 回收块缺少内联内容会触发致命检查。
    XLOGF_IF(FATAL, chunk.inlineData.empty(), "GC Chunk {} doesn't have inline data", chunk.chunkId);
    // 写入助手需要对象编号来重新构造回收块键。
    auto blobId = getBlobId(chunk.chunkId);
    auto gcInfo = GcInfo{};
    // 解码失败立即退出，此前组装的更新尚未发出。
    CO_RETURN_ON_ERROR(gcInfo.deserialize(interrupt.chainId(), chunk));
    // 已启动的记录仍占本页名额，重试再遇到它时不改标签，也不计入 interrupted。
    if (gcInfo.started) {
      continue;
    }

    // 仅修改待写副本的启动标志，保留原分片标签和时间戳。
    gcInfo.started = true;
    // 换标成功后，编码端按旧 gcEtag 删除回收块的提交条件就不再成立。
    auto newGCEtag = Uuid::random().asString();
    // 以列举时的回收标签为前提写入新状态，并由更新对象接管内联缓冲区。
    updates.push_back(context.createInlineWrite(interrupt.chainId(),
                                                blobId,
                                                ChunkType::GcChunk,
                                                gcInfo,
                                                UpdateFlags{},
                                                gcInfo.gcEtag,
                                                newGCEtag));
  }
  // 等待本批条件写完成，链不可用时不要求快速失败。
  co_await context.batchUpdate({updates.begin(), updates.end()}, false);

  // 多个更新可能部分成功，批次返回后仍要逐项读取结果。
  for (auto &update : updates) {
    auto status = update.status();
    // 首个失败结束本次尝试，此处不会撤销其他已成功的更新。
    if (!status) {
      XLOGF(WARN, "Failed to start GC {}@{}, error {}", update.chunkId, interrupt.chainId(), status);
      // 标签冲突交给事务层等待重试，若获重试则从原范围重新列举，先前的成功项不会累加。
      co_return makeError(status);
    }
    // 成功项保留实际写入的回收块编号及其前缀。
    result.interrupted.push_back(update.chunkId);
  }

  // 返回本轮中断结果，删除分片另由回收流程执行。
  co_return result;
}

// 等待各链中断事务结束并按需收集失败操作。
CoTryTask<void> StorageClientBlobImpl::batchInterruptEncode(std::span<InterruptEncodeOp> interruptOps,
                                                            const flat::UserInfo &userInfo,
                                                            const txn::TransactionOptions &options,
                                                            std::vector<InterruptEncodeOp *> *failedIOs) {
  // 先过滤非法区间，再为每个有效请求运行可重试的中断逻辑。
  co_await startTransactions(MethodType::batchInterruptEncode,
                             interruptOps,
                             &StorageClientBlobImpl::interruptEncodeImpl,
                             userInfo,
                             options,
                             validateChunkIdRange,
                             failedIOs);
  // createRecoveryTarget 逐链检查状态，再按 nextRange 续扫，即使本页没有改写任何记录。
  co_return Void{};
}

}  // namespace hf3fs::storage::client::blob