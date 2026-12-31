#include <algorithm>
#include <cassert>
#include <folly/container/Enumerate.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/experimental/symbolizer/DwarfUtil.h>
#include <folly/lang/Bits.h>
#include <folly/logging/xlog.h>
#include <iterator>
#include <memory>
#include <sys/syslog.h>
#include <utility>
#include <vector>

#include "client/storage/StorageClient.h"
#include "client/storage/StorageClientTxn.h"
#include "client/storage/blob/Blob.h"
#include "client/storage/blob/Helper.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/utils/Result.h"
#include "common/utils/Status.h"
#include "common/utils/StatusCode.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/storage/Common.h"
#include "fmt/core.h"

// 失败日志同时标出目标片和原 Blob，尚未解析出片号时用占位值记录。
#define LOG_RECONSTRUCT_ERROR(level, msg, ...)                      \
  XLOGF(level,                                                      \
        "Failed to reconstruct fragment {}@{} of blob {}@{}, " msg, \
        reconstruct.fragmentIdx.value_or(-1),                       \
        reconstruct.targetChainId,                                  \
        reconstruct.chunkId,                                        \
        reconstruct.chainId() __VA_OPT__(, ) __VA_ARGS__)
namespace hf3fs::storage::client::blob {

// 为重同步任务保存一份布局快照，并借用调用方划给该 Blob 的工作区。
ReconstructIO StorageClientBlobImpl::createReconstructIO(ChainId chainId,
                                                         ChunkId chunkId,
                                                         BlobMeta blobMeta,
                                                         flat::ChainId originChainId,
                                                         flat::ChainId targetChainId,
                                                         uint8_t *data,
                                                         uint32_t length,
                                                         IOBuffer *buffer,
                                                         void *userCtx) {
  // 分配请求号并封装参数，实际读写要等批量事务执行。
  return ReconstructIO(nextRequestId(),
                       chainId,
                       std::move(chunkId),
                       // 移入元数据以便重试时仍按同一编码代次和链表版本定位。
                       std::move(blobMeta),
                       // 用原链定位片号，目标链只负责接收该片。
                       originChainId,
                       targetChainId,
                       // 从 data 起的 length 字节可供本次重建使用，调用方须保留所属 IOBuffer。
                       data,
                       length,
                       buffer,
                       // 原样携带调用方上下文，重建逻辑不接管其所有权。
                       userCtx);
}

// 按原链找出待恢复的分片，写入备用链并核对重复写入的结果。
CoTask<IOResult> StorageClientBlobImpl::reconstructImpl(ExecutionContextWrapper &context,
                                                        const ReconstructIO &reconstruct) {
  // 只有 Blob 标识才能派生出对应的元数据块和分片块。
  if (!isBlobId(reconstruct.chunkId)) {
    // 拒绝错误标识，避免把普通块当作分片读取。
    co_return makeError(StorageClientCode::kInvalidArg);
  }
  // get fragment id
  // 用当前路由解析快照中的链表版本、起点和洗牌种子，恢复编码时的片序。
  auto ecChains = reconstruct.blobMeta.ecChains(getCurrentRoutingInfo());
  // 路由或链表无法解析时没有可靠的片号映射。
  CO_RETURN_ON_ERROR(ecChains);
  // 在恢复出的片序中按原链查找，备用链未必属于原布局。
  auto iter = std::find(ecChains->begin(), ecChains->end(), reconstruct.originChainId);
  // 原链不属于该组时不能推断应恢复哪一片。
  if (iter == ecChains->end()) {
    LOG_RECONSTRUCT_ERROR(ERR, "origin chain {} not in EC chains list", reconstruct.originChainId);
    // 将链与元数据不匹配报告为请求参数错误。
    co_return makeError(StorageClientCode::kInvalidArg);
  }
  // 记录从零开始的片号，后续按它计算逻辑偏移并标识失败位置。
  reconstruct.fragmentIdx = std::distance(ecChains->begin(), iter);
  // check buffer length
  // 此次读取和写入都以请求携带的同一份元数据为准。
  auto &blobMeta = reconstruct.blobMeta;
  // 原文长度除以数据片数后向上取整，校验片也使用这一长度。
  auto fragmentLength = blobMeta.fragmentLength();
  // 一次只恢复一片，但目标已存在时要按片号回读，因此要求工作区容纳全部数据片和校验片。
  if (fragmentLength * blobMeta.totalFragments() > reconstruct.length) {
    // 容量不足时在发起任何分片读取前返回所需布局信息。
    co_return MAKE_ERROR_F(StorageClientCode::kInvalidArg,
                           "No enough buffer for reconstruct, {}, {}, {}",
                           reconstruct.length,
                           fragmentLength,
                           blobMeta.totalFragments());
  }

  // 片号乘片长得到整组内的逻辑字节偏移，校验片位于数据片之后。
  auto fragmentOffset = *reconstruct.fragmentIdx * fragmentLength;
  // 只借用当前请求在批量缓冲区中划定的区间。
  auto rdmabuf = reconstruct.rdmabuf();
  // rdmabuf is provided (from user ReconstructIO), so readEC copies data
  // directly into the user buffer and ECReadResult::alloc is always null.
  // 请求完整一片且不留覆盖区，readEC 按路由预判原链不可用时才改选其他片解码。
  auto ecReadResult = co_await readEC(context,
                                      reconstruct.chainId(),
                                      reconstruct.chunkId,
                                      reconstruct.blobMeta,
                                      fragmentOffset,
                                      fragmentLength,
                                      0,
                                      0,
                                      rdmabuf,
                                      // 重建模式让缺块和代次冲突返回这里判断，避免沿普通读路径切换布局。
                                      true /** reconstruct */);
  // 读取未完成时不能向备用链发送工作区里的内容。
  if (!ecReadResult) {
    // 按缺块、代次变化和其他读失败分别决定是否需要复查元数据。
    switch (ecReadResult.error().code()) {
      // 直读片或解码来源片返回缺块时先复查元数据，本轮不会另选一组来源补读。
      case StorageClientCode::kChunkNotFound: {
        // chunk is removed or restore to CR state
        XLOGF(INFO, "Blob {} is removed or restore to CR state.", reconstruct.chunkId);
        // 只读 Blob 所在链的元数据块，无需把副本数据读回工作区。
        auto crResult =
            co_await readCR(context, reconstruct.chainId(), reconstruct.chunkId, 0, 0, net::RDMABuf{}, READ_META);
        // 复查本身失败时不能认定重建任务已经失效。
        CO_RETURN_ON_ERROR(crResult);
        // 复查只判断元数据是否存在，即使读到另一代布局也会触发致命检查。
        if (crResult->blobMeta) {
          XLOGF(FATAL,
                "Reconstruct {}@{}, read from EC fragments get ChunkNotFound, but blob meta exists {}, origin meta {}",
                reconstruct.chunkId,
                reconstruct.chainId(),
                *crResult->blobMeta,
                reconstruct.blobMeta);
        }
        // 已无 EC 元数据时以零字节成功结束，备用链无需再补片。
        co_return IOResult(0, ChunkVer{}, ChunkVer{});
      }
      // 读取的片与请求快照代次不同，不能将其写成旧代次的片。
      case StorageClientCode::kChunkETagMismatch:
        // shouldn't happen
        LOG_RECONSTRUCT_ERROR(DFATAL, "EC etag changed during reconstruct, this shouldn't happen");
        // 事务层把标签冲突转为等待重试，再次执行仍使用请求中的元数据快照。
        co_return makeError(StorageClientCode::kChunkETagMismatch);
      // 其他失败包括可用片不足或重建校验失败。
      default:
        LOG_RECONSTRUCT_ERROR(ERR, "read EC failed {}", ecReadResult.error());
        // 保留读路径的错误，跳过目标链写入。
        co_return makeError(ecReadResult.error());
    }
  }

  // 已提供输出区，读操作的临时分配应在返回前释放。
  XLOGF_IF(FATAL, ecReadResult->alloc, "unexpected alloc: rdmabuf was provided");
  // checksum1 覆盖整个目标片，直读时若手头不足 k 个完整片，即使开启重建校验也会跳过额外的整对象复算。
  auto checksum = ecReadResult->checksum1;
  // 缺少校验信息就无法验证写回内容，视为内部错误。
  XLOGF_IF(FATAL, checksum.type == ChecksumType::NONE, "BUG");

  // write target chain
  // 以原 Blob 的标识和代次在目标链新建分片块，实际块内偏移从零开始。
  auto update = context.createWriteUpdate(reconstruct.targetChainId,
                                          reconstruct.chunkId,
                                          ChunkType::ECFragmentChunk,
                                          0,
                                          fragmentLength,
                                          // 分片块容量至少为 512 KiB，较大片向上取到二的幂。
                                          std::max(512u << 10, folly::nextPowTwo(fragmentLength)),
                                          // readEC 把所请求范围放在工作区开头，不能再加一次逻辑偏移。
                                          reconstruct.data,
                                          reconstruct.buffer,
                                          // 禁止覆盖已有分片，重试碰到旧结果时另行回读确认。
                                          UpdateFlags::FailIfExists,
                                          "",
                                          // 目标片沿用原布局的标签，使后续读取能识别同一代的分片。
                                          blobMeta.etag,
                                          checksum);
  // 等待单项更新返回后再复用工作区或检查服务端结果。
  co_await context.multiUpdate({&update, 1});
  // 写成功还要核对目标链返回的校验和。
  if (update.status()) {
    // 返回值与读出片不一致时触发致命检查，不能报告修复成功。
    if (update.result.checksum != checksum) {
      LOG_RECONSTRUCT_ERROR(FATAL,
                            "checksum {} != {}, {} {}",
                            update.result.checksum,
                            checksum,
                            ecReadResult->checksum1,
                            ecReadResult->checksum2);
    }
    // 把目标写入返回的版本、长度和校验信息交给事务层。
    co_return update.result;
  }

  // 根据目标写入的具体错误区分代次冲突和可能的重复请求。
  switch (update.statusCode()) {
    // 目标报告标签冲突时不尝试覆盖现有内容。
    case StorageClientCode::kChunkETagMismatch:
      // shouldn't happen
      XLOGF(DFATAL, "failed to write target fragment, etag mismatch!!!");
      // 将异常代次交回事务层按标签冲突处理。
      co_return makeError(StorageClientCode::kChunkETagMismatch);
    // 先前写入可能已成功，只有现存片与本次预期一致才能按成功收尾。
    case StorageClientCode::kChunkAlreadyExists: {
      // verify checksum
      // 从块内偏移零请求一个片长，回读会覆盖工作区中的对应槽位，比较时使用已保存的校验和。
      auto read = context.createReadIO(reconstruct.targetChainId,
                                       reconstruct.chunkId,
                                       ChunkType::ECFragmentChunk,
                                       0,
                                       fragmentLength,
                                       // 回读使用工作区内对应片号的槽位，片号为零时会复用首片空间。
                                       reconstruct.data + fragmentOffset,
                                       reconstruct.buffer);
      // 目标链不可用时要求快速失败，交由外层事务处理。
      co_await context.multiRead({&read, 1}, true);
      // 读不回现有内容就没有证据把写入冲突视为成功。
      if (!read.status()) {
        // 刚报告已存在又报告缺块被视为内部状态矛盾。
        XLOGF_IF(FATAL, read.statusCode() == StorageClientCode::kChunkNotFound, "BUG");
        LOG_RECONSTRUCT_ERROR(ERR, "read failed while checking existing EC chunk, {}", read.status());
        // 向上返回回读错误，保留定位失败的直接原因。
        co_return makeError(read.status());
      }

      // 借用回读结果完成三项核验，无需再次发送写请求。
      auto &result = read.result;
      // 标签必须属于请求快照指定的编码代次。
      auto etagMatch = result.etag == reconstruct.blobMeta.etag;
      // 用回读校验和比对恢复出的片内容。
      auto checksumMatch = result.checksum == checksum;
      // 核对块总长，防止仅请求前缀相同而块尾还有额外字节。
      auto lengthMatch = result.chunkTotalLen == fragmentLength;
      // 任一条件不符都不能接受该片，也不在此处删除或替换它。
      if (!etagMatch || !checksumMatch || !lengthMatch) {
        LOG_RECONSTRUCT_ERROR(DFATAL,
                              "EC chunk already exists but not same, blob meta {}, EC chunk checksum, "
                              "existing chunk {}, etag {}, total len {}, checksum {}, reason {} {} {}",
                              reconstruct.blobMeta,
                              result,
                              result.etag,
                              result.chunkTotalLen,
                              result.checksum,
                              !etagMatch ? "etag mismatch" : (!checksumMatch ? "checksum mismatch" : "length not same"),
                              fragmentLength,
                              reconstruct.blobMeta.fragmentLength());
        // 将已有片不一致上报为内部错误，避免误判为幂等成功。
        co_return makeError(StorageClientCode::kFoundBug);
      }
      // 三项相符就返回回读结果，协调器按成功计数，无需覆盖先前写入的片。
      co_return result;
    }
    // 没有专门恢复策略的写错误保留原状态。
    default:
      XLOGF(ERR,
            "Failed to reconsturct {}, write target chain {} failed {}",
            reconstruct.chunkId,
            reconstruct.targetChainId,
            update.status());
      // 事务层根据此次写失败决定是否还有重试机会。
      co_return makeError(update.status());
  }
}

// 批量等待各 Blob 重建结束，由重同步协调器逐项检查结果并扣减剩余数量。
CoTryTask<void> StorageClientBlobImpl::batchReconstruct(std::span<ReconstructIO> reconstructIOs,
                                                        const flat::UserInfo &userInfo,
                                                        const txn::TransactionOptions &options,
                                                        std::vector<ReconstructIO *> *failedIOs) {
  // 任一工作区缺失、越界或重叠都会阻止整批启动，校验通过后各项独立执行和重试。
  co_await startTransactions(MethodType::batchReconstruct,
                             reconstructIOs,
                             &StorageClientBlobImpl::reconstructImpl,
                             userInfo,
                             options,
                             validateDataRange,
                             failedIOs);
  // 协调器逐项检查 failure()，遇到首个失败就返回，已写入备用链的分片留待重试时核验。
  co_return Void{};
}

}  // namespace hf3fs::storage::client::blob