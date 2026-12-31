#include <cassert>
#include <folly/container/Enumerate.h>
#include <folly/lang/Bits.h>
#include <folly/logging/xlog.h>
#include <map>
#include <string>

#include "client/storage/StorageClient.h"
#include "client/storage/StorageClientImpl.h"
#include "client/storage/blob/Blob.h"
#include "client/storage/blob/Metrics.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client::blob {

// 将编码结果按分片序号写到各自的链，全部通过校验后才允许编码方发布元数据。
CoTryTask<void> StorageClientBlobImpl::writeECFragments(ExecutionContextWrapper &context,
                                                        flat::ChainId chainId,
                                                        ChunkId blobId,
                                                        const BlobMeta &blobMeta,
                                                        std::vector<std::pair<net::RDMABuf, ChecksumInfo>> fragments) {
  // 分片键由逻辑块号派生，传入内部键会破坏类型前缀约定。
  XLOGF_IF(FATAL, !isBlobId(blobId), "BUG");
  XLOGF(DBG, "writeECFragments...");
  // 用本次编码记录的链表版本、起点和打乱种子还原分片顺序。
  auto ecChains = blobMeta.ecChains(getCurrentRoutingInfo());
  // 路由不足以定位全部分片时不发送任何写入。
  CO_RETURN_ON_ERROR(ecChains);

  // 根据编码参数取得分片字节数，数据片与校验片使用相同长度。
  auto ec = blobMeta.getErasureCode();
  // 无法取得编码实例时将参数错误交还编码流程。
  CO_RETURN_ON_ERROR(ec);

  // 为每段 RDMA 内存建立写操作能引用的缓冲区描述。
  std::vector<IOBuffer> iobuffers;
  // 一次预留所有描述的位置，后面按分片下标取地址。
  iobuffers.reserve(fragments.size());
  // 按编码输出顺序包装内存，校验值仍由原数组提供。
  for (auto &[rdmabuf, checksum] : fragments) {
    // IOBuffer 只借用分片内存，encodeWrite 等待本协程返回期间仍持有原文视图和校验片分配。
    iobuffers.emplace_back(rdmabuf);
  }

  // 每个目标链对应一项独立更新，结果也按此顺序回填。
  std::vector<UpdateOp> writes;
  // 按路由展开后的链数预留所有数据片和校验片的操作。
  writes.reserve(ecChains->size());
  // 同一下标将目标链、分片内容、缓冲区和预计算校验值配对。
  for (auto [fragmentIdx, ecChain] : folly::enumerate(*ecChains)) {
    // 从偏移零排他创建分片，以元数据标签标识这一代编码，避免覆盖已有分片。
    auto writeEC = context.createWriteUpdate(ecChain,
                                             blobId,
                                             ChunkType::ECFragmentChunk,
                                             0,
                                             ec->fragmentLength,
                                             // 分片容量取至少 512 KiB 的二次幂，实际传输量仍是分片长度。
                                             std::max(512u << 10, folly::nextPowTwo(ec->fragmentLength)),
                                             fragments[fragmentIdx].first.ptr(),
                                             &iobuffers[fragmentIdx],
                                             UpdateFlags::FailIfExists,
                                             "",
                                             blobMeta.etag,
                                             fragments[fragmentIdx].second);
    // 将操作移入数组，待所有分片就绪后一起调度。
    writes.push_back(std::move(writeEC));
  }
  XLOGF(DBG, "batchUpdate...");
  // 各片独立更新，链不可用时快速失败，任一片失败都不会回滚其他链上的成功写入。
  co_await context.batchUpdate({writes.begin(), writes.end()}, true);
  XLOGF(DBG, "batchUpdate finished");

  // 等所有更新返回后按原分片顺序查验，先遇到的错误决定本轮结果。
  for (auto [fragmentIdx, ecChain] : folly::enumerate(*ecChains)) {
    // 从对应槽位取得事务层回填的状态和服务端校验值。
    auto &writeEC = writes[fragmentIdx];
    // 写入失败时不能发布引用这组分片的元数据。
    if (!writeEC.status()) {
      XLOGF(ERR,
            "Failed to write blob {}@{} fragment {}@{}, error {}",
            blobId,
            chainId,
            fragmentIdx,
            ecChain,
            writeEC.status());
      // encodeWrite 将分片已存在转为 kTxnWaitAndRetry，其余错误原样上交。
      co_return makeError(writeEC.status());
    }

    // 取编码阶段针对该片字节计算的期望校验值。
    auto checksum = fragments[fragmentIdx].second;
    // 服务端报告的整片校验必须与编码输出一致。
    if (writeEC.result.checksum != checksum) {
      XLOGF(DFATAL,
            "Blob {}@{} fragment {}@{}, checksum {} != {}",
            blobId,
            chainId,
            fragmentIdx,
            ecChain,
            writeEC.result,
            checksum);
      // 编码开始时已登记 GcChunk，校验失败就停止发布，保留记录供后续清理。
      co_return makeError(StorageClientCode::kChecksumMismatch);
    }
  }

  // 全部分片验证通过，后续仍需在复制链提交元数据。
  co_return Void{};
}

// 按回收记录删除一代分片，遇到标签变化时重新核实哪些分片仍被引用。
CoTryTask<void> StorageClientBlobImpl::removeECFragments(ExecutionContextWrapper &context,
                                                         flat::ChainId chainId,
                                                         ChunkId blobId,
                                                         const GcInfo &gcInfo) {
  // 只有已进入回收阶段的记录才允许发起分片删除。
  XLOGF_IF(FATAL, !isBlobId(blobId) || !gcInfo.started, "BUG");
  // 使用回收记录保存的旧布局定位分片，避免按新编码策略删错链。
  auto ecChains = gcInfo.ecChains(getCurrentRoutingInfo());
  // 无法还原分片位置时保留回收记录供后续重试。
  CO_RETURN_ON_ERROR(ecChains);

  // 每个删除操作对应旧布局中的一个分片位置。
  std::vector<UpdateOp> removes;
  // 为所有旧分片预留结果槽位，便于按链序号检查失败。
  removes.reserve(ecChains->size());
  // 按旧布局枚举目标链，分片在链内使用相同的逻辑块号派生键。
  for (auto [fragmentIdx, ecChain] : folly::enumerate(*ecChains)) {
    // 以旧编码标签约束删除，阻止误删已被新编码占用的分片。
    removes.push_back(context.createRemoveUpdate(ecChain, blobId, ChunkType::ECFragmentChunk, gcInfo.ecEtag));
  }
  // 让不可用链快速报错，各链成功删除的分片在重试时可能已经不存在。
  co_await context.batchUpdate({removes.begin(), removes.end()}, true);

  // 按分片序号保存冲突链和服务端实际标签，稍后再判断能否删除。
  std::map<uint32_t, std::pair<flat::ChainId, ETag>> mismatches;

  // 对照发出请求时的链顺序，逐片区分已清理、版本变化和其他错误。
  for (auto [fragmentIdx, ecChain] : folly::enumerate(*ecChains)) {
    // 取回对应分片的条件删除结果，保留其原始期望标签。
    auto &remove = removes[fragmentIdx];
    // 读取操作自身的状态，批量调度完成并不代表全部删除成功。
    auto status = remove.status();
    // 删除成功或目标已不存在都满足该片的回收目标。
    if (status || status.code() == StorageClientCode::kUpdateChunkNotFound) {
      continue;
    // 标签冲突表明该位置另有版本，暂缓删除并继续收集其他冲突。
    } else if (status.code() == StorageClientCode::kChunkETagMismatch) {
      // 后续条件删除依赖服务端返回非空且不同于旧值的实际标签。
      XLOGF_IF(FATAL, remove.result.etag.empty() || remove.result.etag == remove.expectedTag, "BUG");
      XLOGF(ERR, "Failed to remove blob {}@{} fragment {}@{}, error {}", blobId, chainId, fragmentIdx, ecChain, status);
      // 记录冲突时观察到的版本，复查后也只能删除这一版。
      mismatches[fragmentIdx] = {ecChain, remove.result.etag};
    } else {
      XLOGF(ERR, "Failed to remove blob {}@{} fragment {}@{}, error {}", blobId, chainId, fragmentIdx, ecChain, status);
      // 统计无法通过标签复查处理的分片删除失败。
      num_remove_fragments_failed.addSample(1, context.requestTagSet);
      // 其他错误直接中断本轮，调用方不能据此清除回收记录。
      co_return makeError(status);
    }
  }

  // 所有分片都已删除或缺失时，无需再读复制链。
  if (mismatches.empty()) {
    // 通知调用方可以继续移除或替换本代回收记录。
    co_return Void{};
  } else {
    // 只有首轮全是成功、缺片或标签冲突才会走到这里，复查范围限于标签冲突的片。
    co_return co_await removeECFragmentsIfUnneed(context, chainId, blobId, mismatches);
  }
}

// 重新读取复制链上的引用关系，仅对没有被保护的冲突版本发起第二次条件删除。
CoTryTask<void> StorageClientBlobImpl::removeECFragmentsIfUnneed(
    ExecutionContextWrapper &context,
    flat::ChainId chainId,
    ChunkId blobId,
    std::map<uint32_t, std::pair<flat::ChainId, ETag>> fragments) {
  // todo: how to trigger this in unittest?
  // 复查时仍以逻辑块号同时派生元数据键和回收键。
  XLOGF_IF(FATAL, !isBlobId(blobId), "BUG");
  // 同次读取已发布的元数据和编码中的回收记录，判断冲突分片是否仍有用途。
  auto crResult = co_await readCR(context, chainId, blobId, 0, 0, net::RDMABuf{}, READ_META | READ_GC);
  // 引用状态不明时终止清理，避免把读取失败当作没有引用。
  CO_RETURN_ON_ERROR(crResult);

  // 发现已发布的纠删码表示时，整组冲突分片都暂不删除。
  if (crResult->blobMeta) {
    XLOGF(ERR, "blob {}@{} meta exists, can't remove fragments", blobId, chainId);
    // gcImpl 和 encodeStart 会传播重试请求，已提交的复制写只保留清理记录。
    co_return makeError(StorageClientCode::kTxnWaitAndRetry);
  }

  // 空标签表示暂未发现需要保护的在途编码。
  ETag currEtag;
  // 回收尚未启动的记录可能属于正在写分片的编码事务。
  if (crResult->gcInfo && !crResult->gcInfo->started) {
    // 用该事务的编码标签识别它可能仍需提交的分片。
    currEtag = crResult->gcInfo->ecEtag;
  }

  // 先收集全部可删项，检查期间不会提前发出部分删除。
  std::vector<UpdateOp> removes;
  // 仅遍历首轮标签不符的分片，映射顺序也决定后面结果的下标。
  for (auto [fragmentIdx, pair] : fragments) {
    // 取出首轮返回的实际版本及其所在链。
    auto [fragmentChain, fragmentEtag] = pair;
    // 与在途编码同代的分片必须保留，否则编码提交后会缺片。
    if (fragmentEtag == currEtag) {
      // can't remove this fragment
      XLOGF(ERR, "Can't remove blob {}@{} fragment {}@{}, still needed", blobId, chainId, fragmentIdx, pair.first);
      // 将仍被占用的分片计入未清理的失败次数。
      num_remove_fragments_failed.addSample(1, context.requestTagSet);
      // 立即返回标签冲突，先前组装的删除也不会提交。
      co_return makeError(StorageClientCode::kChunkETagMismatch);
    } else {
      XLOGF(WARN, "remove blob {}@{} unneed fragment {}@{}", blobId, chainId, fragmentIdx, pair.first);
      // 以实际标签重新发起条件删除，复查后再次换代仍会触发冲突。
      removes.push_back(context.createRemoveUpdate(pair.first, blobId, ChunkType::ECFragmentChunk, pair.second));
    }
  }

  // 全部候选通过引用检查后独立提交，目标链不可用时快速返回。
  co_await context.batchUpdate(removes, true);

  // 结果数组是紧凑排列的，原分片序号可能不连续。
  size_t idx = 0;
  // 以构造删除数组时相同的映射顺序关联结果和分片。
  for (auto [fragmentIdx, pair] : fragments) {
    // 每检查一个冲突分片就向前消费一个结果槽位。
    auto status = removes[idx++].status();
    // 复查期间被其他清理者删掉也视为完成。
    if (status || status.code() == StorageClientCode::kUpdateChunkNotFound) {
      continue;
    } else {
      XLOGF(ERR,
            "Failed to remove blob {}@{} fragment {}@{}, error {}",
            blobId,
            chainId,
            fragmentIdx,
            pair.first,
            status);
      // 记录第二次条件删除后仍未解决的失败。
      num_remove_fragments_failed.addSample(1, context.requestTagSet);
      // 将再次冲突或链错误交还外层，避免在这里无限追逐新版本。
      co_return makeError(status);
    }
  }

  // 所有待复查分片现已删除或确认缺失。
  co_return Void{};
}

// 用回收块的旧标签有条件地启动清理，换发标签使旧编码方无法继续按原标签提交。
CoTryTask<void> StorageClientBlobImpl::startGC(ExecutionContextWrapper &context,
                                               flat::ChainId chainId,
                                               ChunkId blobId,
                                               GcInfo &gcInfo) {
  // 按启动尝试计数，后面的条件更新仍可能失败。
  num_gc_started.addSample(1, context.requestTagSet);
  // 这里只接受尚未进入清理阶段的逻辑块记录。
  XLOGF_IF(FATAL, !isBlobId(blobId) || gcInfo.started, "BUG");
  // 先修改本地副本，使序列化的内联内容带上已启动标志。
  gcInfo.started = true;
  // 只更换回收块的 gcEtag，内联记录中的 ecEtag 仍须匹配原分片。
  auto newGCEtag = Uuid::random().asString();
  // 仅当服务端仍持有原回收标签时才允许替换记录。
  auto update =
      context.createInlineWrite(chainId, blobId, ChunkType::GcChunk, gcInfo, UpdateFlags{}, gcInfo.gcEtag, newGCEtag);
  // 等待复制链返回更新结果，再决定本地应保留哪一版标签。
  co_await context.multiUpdate({&update, 1});
  // 条件不符或请求失败时不能据本地标志继续删片。
  if (!update.status()) {
    XLOGF(WARN, "Failed to start GC {}@{}, error {}", blobId, chainId, update.status());
    // 恢复本地标志，服务端的实际状态由后续重读确认。
    gcInfo.started = false;
    // 将失败传给编码准备或后台回收流程。
    co_return makeError(update.status());
  }
  // 用确认的新标签约束后续移除或替换回收块的操作。
  gcInfo.gcEtag = newGCEtag;

  // 调用方现在可以按记录中的编码标签清理旧片。
  co_return Void{};
}

// 分片清理完成后按当前回收标签删除记录，避免移除后继编码留下的记录。
CoTryTask<void> StorageClientBlobImpl::removeGC(ExecutionContextWrapper &context,
                                                flat::ChainId chainId,
                                                ChunkId blobId,
                                                GcInfo &gcInfo) {
  // 未启动清理的记录仍可能保护在途分片，不能直接移除。
  XLOGF_IF(FATAL, !isBlobId(blobId) || !gcInfo.started, "BUG");
  // 匹配回收块自身的标签，它在启动清理后可能已不同于分片标签。
  auto removeGC = context.createRemoveUpdate(chainId, blobId, ChunkType::GcChunk, gcInfo.gcEtag);
  // 等待复制链确认该记录的条件删除结果。
  co_await context.multiUpdate({&removeGC, 1});
  // 此处保留包括记录缺失在内的错误，由调用方决定是否继续。
  if (!removeGC.status()) {
    XLOGF(ERR, "Failed to remove GcInfo of blob {}@{}, error {}", blobId, chainId, removeGC.status());
    // gcImpl 会传播错误，若事务重入则重读回收块，届时记录已缺失才按完成返回。
    co_return makeError(removeGC.status());
  }
  // 本轮所持版本的回收记录已删除。
  co_return Void{};
}

// 将纠删码内容切回复制链，原子提交新数据和回收凭据后再清理旧片。
CoTask<IOResult> StorageClientBlobImpl::writeCRAndRemoveEC(ExecutionContextWrapper &context,
                                                           flat::ChainId chainId,
                                                           ChunkId blobId,
                                                           size_t chunkSize,
                                                           net::RDMABuf rdmabuf,
                                                           ChecksumInfo checksum,
                                                           const BlobMeta &blobMeta,
                                                           uint32_t offset,
                                                           UpdateFlags extraFlags) {
  // 三项更新必须从同一个合法逻辑块号派生。
  XLOGF_IF(FATAL, !isBlobId(blobId), "BUG");
  // 普通恢复必须从零写回完整内容，只有整体替换才允许服务端补齐前缀。
  XLOGF_IF(FATAL,
           offset != 0 && (extraFlags & UpdateFlags::PutChunk) == UpdateFlags{},
           "non-zero offset requires put semantics, blob {}@{}",
           blobId,
           chainId);

  // 旧元数据标签同时作为分片和回收块的初始标签，started 为真，提交后无需再调用 startGC。
  auto gcInfo = GcInfo(blobMeta, true);
  // 为借用的写回区建立描述，底层分配仍由调用协程持有。
  auto iobuffer = IOBuffer(rdmabuf);
  // 固定按数据、元数据、回收块排列，以便按下标识别并发冲突。
  auto updateCRs = std::vector<UpdateOp>{};
  // write CR data
  // 只在数据块不存在时创建新版本，传入的校验值覆盖本次发送的字节。
  updateCRs.push_back(context.createWriteUpdate(chainId,
                                                blobId,
                                                ChunkType::DataChunk,
                                                offset,
                                                rdmabuf.size(),
                                                chunkSize,
                                                rdmabuf.ptr(),
                                                &iobuffer,
                                                UpdateFlags::FailIfExists | extraFlags,
                                                "",
                                                Uuid::random().asString(),
                                                checksum));

  // remove meta
  // 用读取时的标签删除元数据，防止用过期内容覆盖新一代编码。
  updateCRs.push_back(context.createRemoveUpdate(chainId, blobId, ChunkType::MetaChunk, blobMeta.etag));
  // write GC
  // 排他写入内联回收记录，使失去元数据引用的分片仍可被后台定位。
  updateCRs.push_back(context.createInlineWrite(chainId,
                                                blobId,
                                                ChunkType::GcChunk,
                                                gcInfo,
                                                UpdateFlags::FailIfExists,
                                                "",
                                                gcInfo.gcEtag));
  // 在复制链一次提交三项变更，任一条件失败都会中止同批其他项。
  co_await context.multiUpdate({updateCRs.begin(), updateCRs.end()});

  // 数据已出现、元数据换代或回收位置被占用都说明原转换条件已经改变。
  if (updateCRs[0].statusCode() == StorageClientCode::kChunkAlreadyExists ||
      updateCRs[1].statusCode() == StorageClientCode::kChunkETagMismatch ||
      updateCRs[2].statusCode() == StorageClientCode::kChunkAlreadyExists) {
    XLOGF(ERR,
          "Failed to write CR of blob {}@{} because of conflict, data {}, meta {}, GC {}",
          blobId,
          chainId,
          updateCRs[0].status(),
          updateCRs[1].status(),
          updateCRs[2].status());
    // 交由事务层重新探测表示，不能直接重放旧缓冲区的转换。
    co_return makeError(StorageClientCode::kTxnWaitAndRetry);
  }
  // 优先传播引起整批中止的真实错误，失败时不触碰旧分片。
  CO_RETURN_ON_ERROR(checkUpdateResults(updateCRs));

  // 新数据已提交，写入和截断都等待清理尝试结束，但不把清理错误交给事务层重放数据写入。
  auto cleanFragments = co_await removeECFragments(context, chainId, blobId, gcInfo);
  // 仅在所有旧片都确认清理后才能撤掉后台回收线索。
  if (cleanFragments) {
    // 等待条件删除但不传播其错误，残留记录可由后续回收处理。
    co_await removeGC(context, chainId, blobId, gcInfo);
  }

  // 返回数据块的写入结果，保留服务端计算的完整内容校验值。
  co_return updateCRs[0].result;
}

}  // namespace hf3fs::storage::client::blob