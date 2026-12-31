#include <cstring>
#include <folly/logging/xlog.h>

#include "client/storage/StorageClient.h"
#include "client/storage/blob/Helper.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client::blob {

// 按块容量筛选截断请求，把越界错误留在原操作上供批次收尾时收集。
static std::vector<TruncateChunkOp *> validateChunkSize(const std::vector<TruncateChunkOp *> &ops) {
  // 这里只保存借用的指针，事务结果仍写回调用方的操作数组。
  std::vector<TruncateChunkOp *> validOps;
  // 按全部通过时的数量预留位置，筛选过程中无需扩容。
  validOps.reserve(ops.size());

  // 逐项核对目标字节数，一项越界不妨碍其余块提交。
  for (size_t opIndex = 0; opIndex < ops.size(); opIndex++) {
    // 保留原数组中的位置，便于将错误对应到具体请求。
    auto op = ops[opIndex];
    // 目标长度可以等于块容量，超过容量才拒绝。
    if (op->chunkLen > op->chunkSize) {
      XLOGF(ERR,
            "#{}/{} Invalid chunk length/size: length {} > size {}",
            opIndex + 1,
            ops.size(),
            op->chunkLen,
            op->chunkSize);
      // 越界项不会进入事务，必须在这里填好失败状态。
      setErrorCodeOfOp(op, StorageClientCode::kInvalidArg);
    } else {
      // 合法项保持输入顺序，稍后各自启动事务。
      validOps.push_back(op);
    }
  }

  // 返回的列表只决定调度范围，失败项仍在原数组中。
  return validOps;
}

// 先尝试在复制链上截断，遇到纠删码元数据时再按目标长度重建数据块。
CoTask<IOResult> StorageClientBlobImpl::truncateImpl(ExecutionContextWrapper &context,
                                                     const TruncateChunkOp &truncate) {
  // 内部元数据和分片的键不能作为用户截断的逻辑块号。
  if (!isBlobId(truncate.chunkId)) {
    // 在派生其他类型的键之前拒绝非法编号。
    co_return makeError(StorageClientCode::kInvalidArg, "chunkId is not blobId");
  }

  // truncate CR
  {
    // 两个操作按固定顺序保存，第二项负责判定是否需要恢复分片。
    std::vector<UpdateOp> updates{};
    // write CR data
    // 将目标长度、容量和只扩展标志交给块引擎，并为本次变更生成新标签。
    updates.push_back(context.createTruncateUpdate(truncate.chainId(),
                                                   truncate.chunkId,
                                                   truncate.chunkLen,
                                                   truncate.chunkSize,
                                                   truncate.onlyExtendChunk,
                                                   UpdateFlags{},
                                                   "",
                                                   Uuid::random().asString()));
    // 用带 FailIfExists 的删除操作断言元数据不存在，防止同时留下两种表示。
    updates.push_back(context.createCheckNotExists(truncate.chainId(), truncate.chunkId, ChunkType::MetaChunk));

    // 两项在同一链上原子执行，元数据存在时数据块的截断也会中止。
    co_await context.multiUpdate({updates.begin(), updates.end()});

    // 只有第二项明确发现元数据才转入纠删码路径。
    if (updates[1].statusCode() != StorageClientCode::kChunkAlreadyExists) {
      // 其余情况沿用第一项的长度或错误，由事务层决定是否重试。
      co_return updates[0].result;
    }
  }

  // read meta
  // 只读复制链上的内联元数据，取得旧长度、分片布局和条件删除所需的标签。
  auto crReadResult = co_await readCR(context, truncate.chainId(), truncate.chunkId, 0, 0, net::RDMABuf{}, READ_META);
  // 探测失败时无法确定保留范围，直接向事务层传播错误。
  CO_RETURN_ON_ERROR(crReadResult);
  // 先前触发冲突的元数据可能在两次请求之间被并发移除。
  if (!crReadResult->blobMeta) {
    XLOGF(ERR, "Blob meta of {}@{} is removed, need retry", truncate.chunkId, truncate.chainId());
    // 让下一轮从复制链重新判断当前表示。
    co_return makeError(StorageClientCode::kTxnWaitAndRetry);
  }
  // 借用本协程保存的读取结果，直到条件更新完成。
  const auto &blobMeta = *crReadResult->blobMeta;

  // 空视图让后续分片读取按目标范围申请连续缓冲区。
  auto buffer = net::RDMABuf{};
  // 写回复制链时需要覆盖整个新内容的校验值。
  auto checksum = ChecksumInfo{};
  // 只扩展模式保留较长的旧内容，普通截断则严格采用指定字节数。
  auto newLength = truncate.onlyExtendChunk ? std::max(truncate.chunkLen, blobMeta.length) : truncate.chunkLen;
  // When readEC allocates buffers (rmdabuf was empty), we move the Allocation
  // out of ECReadResult to keep it alive past the else block — `buffer` aliases
  // into it and is used by the memset and writeCRAndRemoveEC below.
  // 将分配对象保留到函数退出，使分支外的补零和异步写回都能访问底层内存。
  std::unique_ptr<Allocation> readAlloc;
  // 截为零字节时没有旧前缀要恢复，仍须提交表示转换。
  if (newLength == 0) {
    // 空内容无需申请分片读取缓冲区。
    buffer = net::RDMABuf{};
    // 使用空串的 CRC32C，使零长度写回也携带明确的校验类型。
    checksum = ChecksumInfo::create(ChecksumType::CRC32C, (uint8_t *)nullptr, 0);
  } else {
    // 缩短时只读保留的前缀，扩展时最多读到旧内容末尾。
    auto readLength = std::min(newLength, blobMeta.length);
    // rdmabuf is empty, so readEC allocates DMA-pool buffers and sets `buffer`
    // to alias into them. We move ECReadResult::alloc to readAlloc below to
    // keep the backing memory alive past this else block (used by memset and
    // writeCRAndRemoveEC below).
    // 把新增尾部标成待覆盖区，让读取端为它留出空间且只恢复旧前缀。
    auto ecReadResult = co_await readEC(context,
                                        truncate.chainId(),
                                        truncate.chunkId,
                                        blobMeta,
                                        0,
                                        readLength,
                                        readLength,
                                        newLength > readLength ? newLength - readLength : 0,
                                        buffer);
    // 分片读取或重建失败时保留原元数据，不提交截断。
    CO_RETURN_ON_ERROR(ecReadResult);
    // Take ownership of the allocated read buffers: `buffer` aliases into them,
    // and buffer.first(newLength) is used by writeCRAndRemoveEC below. readAlloc
    // scoped outside the if/else keeps the backing memory alive until we return.
    // 接管分配对象，避免读结果离开分支时归还内存池。
    readAlloc = std::move(ecReadResult->alloc);
    // 传入空视图时，非空结果必须附带分配对象。
    XLOGF_IF(FATAL, !readAlloc, "expected alloc: rdmabuf was empty");

    // 在写入零字节前确认缓冲区容得下扩展后的完整内容。
    XLOGF_IF(FATAL, buffer.size() < newLength, "BUG, {} {}", newLength, buffer.size());

    // 待覆盖区从前缀末尾开始，第一段校验值已包含全部保留字节。
    checksum = ecReadResult->checksum1;
    // 仅扩展超出旧长度的部分需要补零并追加校验。
    if (newLength > readLength) {
      // 从保留区之后开始写，避免覆盖刚恢复的前缀。
      auto zeroPtr = buffer.ptr() + readLength;
      // 差值是新增的字节数，也是拼接校验时的后段长度。
      auto zeroBytes = newLength - readLength;
      // 将扩展区显式清零，避免把内存池里的旧字节写回。
      memset(zeroPtr, 0, zeroBytes);
      // 按前缀再零段的顺序合成新内容的 CRC32C。
      auto result = checksum.combine(ChecksumInfo::create(ChecksumType::CRC32C, zeroPtr, zeroBytes), zeroBytes);
      // 合并失败时原前缀的校验值不能代表扩展后的内容。
      if (!result) {
        XLOGF(DFATAL, "Failed to combine checksum, error {}", result.error());
        // 结束本轮并释放读缓冲区，不发送未校验的数据。
        CO_RETURN_ERROR(result);
      }
    }
  }

  // 非空写回必须能取得恰好覆盖目标长度的有效视图。
  XLOGF_IF(FATAL, newLength && !buffer.first(newLength), "BUG, {} {}", newLength, buffer.size());

  // 原子创建数据块、按旧标签删除元数据并登记回收，随后尝试清理旧分片。
  auto res = co_await writeCRAndRemoveEC(context,
                                         truncate.chainId(),
                                         truncate.chunkId,
                                         truncate.chunkSize,
                                         buffer.first(newLength),
                                         checksum,
                                         blobMeta);
  // 只在成功时核对实际写入长度，失败结果留给上层处理。
  XLOGF_IF(FATAL, res.lengthInfo && *res.lengthInfo != newLength, "BUG");
  // 返回重写结果，清理遗留分片的失败不会撤销已提交的截断。
  co_return res;
}

// 批量截断按操作分别记录结果，调用方可通过失败列表定位受影响的块。
CoTryTask<void> StorageClientBlobImpl::truncateChunks(std::span<TruncateChunkOp> truncateOps,
                                                      const flat::UserInfo &userInfo,
                                                      const WriteOptions &options,
                                                      std::vector<TruncateChunkOp *> *failedOps) {
  // 先过滤容量越界项，再等待每个合法项的截断事务及其重试结束。
  co_await startTransactions(MethodType::truncateChunks,
                             truncateOps,
                             &StorageClientBlobImpl::truncateImpl,
                             userInfo,
                             options,
                             validateChunkSize,
                             failedOps);
  // 批次结束后仍需检查各项结果，PioV 会跳过截断失败所关联的写入。
  co_return Void{};
}

}  // namespace hf3fs::storage::client::blob