#include <cassert>
#include <folly/container/Enumerate.h>
#include <folly/lang/Bits.h>
#include <folly/logging/xlog.h>
#include <optional>
#include <vector>

#include "client/storage/StorageClient.h"
#include "client/storage/StorageClientTxn.h"
#include "client/storage/blob/Blob.h"
#include "client/storage/blob/Helper.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/Status.h"
#include "common/utils/StatusCode.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"
#include "fbs/storage/Common.h"
#include "fmt/core.h"

namespace hf3fs::storage::client::blob {
// 把工作线程筛出的回收记录封装成单个 Blob 的请求，实际删除由批量入口驱动。
GCIO StorageClientBlobImpl::createGCIO(ChainId chainId, ChunkId blobId, GcInfo gcInfo, void *userCtx) {
  // 分配请求号并保存链、逻辑标识和回收记录，用户上下文只随操作透传。
  return GCIO(nextRequestId(), chainId, std::move(blobId), std::move(gcInfo), userCtx);
}

// 按标记开始、清理分片、删除记录的顺序推进一次回收尝试。
CoTryTask<void> StorageClientBlobImpl::gcImpl(ExecutionContextWrapper &context, const GCIO &gc) {
  // 回收以数据块前缀的逻辑标识定位各类块，传入物理分片标识会被拒绝。
  if (!isBlobId(gc.chunkId)) {
    // 参数错误在访问存储前返回给事务框架。
    co_return makeError(StorageClientCode::kInvalidArg);
  }
  // 缺少回收记录的版本标签就无法限定更新或删除针对哪一版记录。
  if (gc.gcInfo.gcEtag.empty()) {
    // 即使准备重试也先要求原始请求带有标签。
    co_return makeError(StorageClientCode::kInvalidArg);
  }

  // 在副本上更新开始标志和标签，保留请求中只读的枚举结果。
  auto gcInfo = gc.gcInfo;
  // 前次尝试可能已经写入开始标志甚至删完记录，重入时以链上的状态为准。
  if (gc.retry) {
    // reload gcInfo
    // 只读取内联回收记录，零长度和空缓冲区无需承接用户数据。
    auto crResult = co_await readCR(context, gc.chainId(), gc.chunkId, 0, 0, net::RDMABuf{}, READ_GC);
    // 读取或解码失败时不能据此判定记录已消失。
    CO_RETURN_ON_ERROR(crResult);
    // 成功读取但找不到回收块，说明本次已没有可继续执行的记录。
    if (!crResult->gcInfo) {
      // 按成功结束，避免再用旧记录删除分片。
      co_return Void{};
    }
    // 同时换用当前记录的分片布局、开始标志和版本标签。
    gcInfo = *crResult->gcInfo;
  }
  // 在首次可能修改存储之前标记重试，使后续事务尝试重新读取记录。
  gc.retry = true;

  // 保留逻辑标识，收尾时由它定位原链上的回收块。
  auto blobId = gc.chunkId;
  // 已开始的记录可直接继续清理，无需再次改写标签。
  if (!gcInfo.started) {
    // 以旧标签为条件写入开始标志，成功后副本持有新标签，失败则不删分片。
    CO_RETURN_ON_ERROR(co_await startGC(context, gc.chainId(), gc.chunkId, gcInfo));
  }
  // 按编码标签批删分片，缺失视为已删，标签冲突需复查引用，失败时保留回收记录。
  CO_RETURN_ON_ERROR(co_await removeECFragments(context, gc.chainId(), gc.chunkId, gcInfo));
  // 分片清理成功后才按当前回收标签删除记录，避免误删随后写入的版本。
  CO_RETURN_ON_ERROR(co_await removeGC(context, gc.chainId(), blobId, gcInfo));

  // 两阶段删除都已返回成功，本次事务无需再重试。
  co_return Void{};
}

// 按请求分别执行回收事务，调用方通过每个 GCIO 的状态识别部分失败。
CoTryTask<void> StorageClientBlobImpl::batchGC(std::span<GCIO> gcIOs,
                                               const flat::UserInfo &userInfo,
                                               const txn::TransactionOptions &options,
                                               std::vector<GCIO *> *failedIOs) {
  // 等待整批事务结束，标签冲突可触发重试，回收遇到链不可用则按永久事务错误处理。
  co_await startTransactions(MethodType::batchGC,
                             gcIOs,
                             &StorageClientBlobImpl::gcImpl,
                             userInfo,
                             options,
                             // 批量入口不预筛请求，由单项回收逻辑校验标识和标签。
                             noop,
                             // 可选失败列表保存调用方原始操作的指针。
                             failedIOs);
  // 批量协程正常结束时仍可能存在失败项。
  co_return Void{};
}

}  // namespace hf3fs::storage::client::blob