#include <cstring>
#include <folly/container/Enumerate.h>
#include <folly/lang/Bits.h>
#include <folly/logging/xlog.h>
#include <vector>

#include "client/kvcache/KvCacheBlobMeta.h"
#include "client/kvcache/KvCacheClient.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "fbs/storage/Common.h"

namespace hf3fs::kvcache {

// ============================================================================
// reconstructOnRead — best-effort repair of EC fragments after successful read
//
// Safety: Before writing any fragment, re-read MetaChunk to confirm its etag
// still matches meta.etag. This prevents reverting fragments written by a
// concurrent overwrite:
//   1. A writes blob (E1), all fragments E1
//   2. B overwrites (E2), 1 fragment write fails (tolerated) → k+m-1 E2, 1 stale E1
//   3. C reads MetaChunk(E2), recovery decodes successfully, calls reconstructOnRead
//   4. reconstructOnRead re-reads MetaChunk → still E2 → safe to fix the stale E1 fragment
//
// If MetaChunk is gone or has a different etag, a concurrent write is in progress
// and we must skip reconstruction entirely.
// ============================================================================

// 在原文已恢复后复查对象版本，只对所选组内确认缺失或错版的分片尝试条件写回。
CoTryTask<void> KvCacheClient::reconstructOnRead(KvExecutionContextWrapper &context,
                                                 flat::ChainId crChainId,
                                                 const ChunkId &blobId,
                                                 const KvBlobKey &blobKey,
                                                 const KvCacheBlobMeta &meta,
                                                 net::RDMABuf buffer,
                                                 const ResolvedEcGroup &ecGroup,
                                                 const std::vector<ECFragmentState> &fragmentStates) {
  // 复用读阶段持有的链视图，按原片号取得偏移映射后的目标链。
  auto &ecChains = ecGroup;

  // 数据片数决定缓冲区前部有多少个已恢复的原文槽。
  auto k = ecGroup.group.ecDataFragments;
  // 校验片也可能缺失，重新编码时要为它们保留尾部空间。
  auto m = ecGroup.group.ecParityFragments;
  // 用全组位置数遍历状态，不能只检查成功解码所用的 k 片。
  auto total = (uint32_t)(k + m);
  // 按元数据逻辑长度和本组数据片数计算每次整片写入的字节数。
  auto fragmentLen = meta.fragmentLength(k);

  // 调用方必须为每个组内位置提供状态，否则无法将旧标签与物理链对应。
  XLOGF_IF(FATAL,
           fragmentStates.size() != total,
           "BUG: fragmentStates.size={} != total={}",
           fragmentStates.size(),
           total);

  // Check if any fragment needs repair
  // 先判断是否有写回对象，避免无目标时额外读取元数据。
  bool needsRepair = false;
  // 从数据区到校验区逐个检查本轮读取留下的判断。
  for (uint32_t i = 0; i < total; i++) {
    // 只有明确缺块或读到其他版本才允许写回，超时和未读位置都跳过。
    if (fragmentStates[i].status == detail::ECFragmentReadStatus::kDefinitiveFailure) {
      // 找到一个确定失效的位置就需要继续做版本复查。
      needsRepair = true;
      // 此处只判断是否值得复查，完整写入名单稍后再收集。
      break;
    }
  }
  // 没有确定失效的片时，解码所得原文已经足够完成前台读取。
  if (!needsRepair) {
    // 直接结束修复，不向任何链发起写入。
    co_return Void{};
  }

  // Re-read MetaChunk to verify no concurrent write is in progress.
  // If MetaChunk is gone (deleted by writeEC step 1) or has a different etag,
  // a concurrent write is active and we must not touch any fragments.
  {
    // 在原 CR 链仅复读元数据，使用空访问时间标志，避免修复再次刷新热度。
    auto crResult = co_await readCR(context,
                                    crChainId,
                                    blobId,
                                    blobKey,
                                    kReadMeta,
                                    {},
                                    ReadFlags{},
                                    &context.ioTagCache.reconstruct_readMeta);
    // 读取失败或对象已不可见时，无法确认缓冲区中的原文仍属于当前对象。
    if (!crResult || !crResult->meta) {
      XLOGF(INFO,
            "reconstructOnRead: skip, MetaChunk read failed/missing for blob key={} chain={}",
            blobKey,
            crChainId);
      // 放弃整组修复，保留调用方已经成功读取的内容。
      co_return Void{};
    }
    // 此处比较对象级标签，防止用旧快照去修复已经换版的对象。
    if (crResult->meta->etag != meta.etag) {
      XLOGF(INFO,
            "reconstructOnRead: skip, MetaChunk etag changed for blob key={} chain={}: {} -> {}",
            blobKey,
            crChainId,
            meta.etag,
            crResult->meta->etag);
      // 版本已变化时不再编码旧内容，也不重试覆盖新版本。
      co_return Void{};
    }
  }

  // Re-encode the decoded data to get correct fragment content (data + parity).
  // The buffer already holds decoded data in [0, k*fragmentLen) and has room for parity.
  // 以读时选中的组为准重新取得编码参数，确保校验片布局一致。
  auto encodingArgs = ecGroup.encodingArgs();
  // 将原文尾部补零并在缓冲区后段重算校验片，返回各片视图和对应的 CRC32C。
  auto fragments = ecEncode(meta.length, encodingArgs, buffer);
  // 编码未完成时不能从缓冲区构造可信的整片写请求。
  if (!fragments) {
    XLOGF(WARN,
          "reconstructOnRead: ecEncode failed for blob key={} chain={}: {}",
          blobKey,
          crChainId,
          fragments.error());
    // 编码错误只影响本次写回，不向上层报告读失败。
    co_return Void{};
  }

  // CAS write each mismatched/missing fragment.
  // For missing fragments (empty etag): use FailIfExists.
  // For mismatched fragments (stale etag): use CAS with expectedTag=currentEtag.
  // Both are safe because we just verified MetaChunk still has meta.etag.
  // Fragments are written under the EC group's own etag (fragEtag); it equals meta.etag for the common
  // single-group blob but may diverge for a group written at a different time, so use the group's etag.
  // IMPORTANT: two-phase construction.
  // 写入的目标标签取自分片组，可能不同于刚复查的对象版本。
  const ETag &fragEtag = ecGroup.group.etag;
  // 用紧凑列表保存待写片号，随后按列表顺序配对内存描述和写请求。
  std::vector<uint32_t> writeChainIndices;
  // 再次遍历全组，这一轮收集全部目标而非找到首个问题就停止。
  for (uint32_t i = 0; i < total; i++) {
    // 仅对已知缺失或错版的位置构造条件写，避免改动其他可用片。
    if (fragmentStates[i].status == detail::ECFragmentReadStatus::kDefinitiveFailure) {
      // 保存原始下标，供查询目标链、重新编码的内容和读到的旧标签。
      writeChainIndices.push_back(i);
    }
  }

  // 写操作借用内存描述的地址，先单独构造并持有全部描述。
  std::vector<IOBuffer> iobuffers;
  // 按待修复数量预留空间，使后续取址对应固定的存储位置。
  iobuffers.reserve(writeChainIndices.size());
  // 只为实际写回的分片包装缓冲区，顺序与目标列表一致。
  for (auto i : writeChainIndices) {
    // 按原片号获取重编码后的切片，此阶段只需要它的内存视图。
    auto &[rdmabuf, checksum] = (*fragments)[i];
    // 保留每片的内存描述直到异步批量写完成。
    iobuffers.emplace_back(rdmabuf);
  }

  // 每个目标链生成独立更新，允许部分片成功、部分片发生冲突。
  std::vector<UpdateOp> writes;
  // 一个目标对应一项写入，后续按相同次序读取结果。
  writes.reserve(writeChainIndices.size());
  // 所有分片沿用同一对象的分片块号，具体位置由各自的链区分。
  auto ecChunkId = getKvChunkId(blobId, KvECFragmentChunk);
  // 紧凑序号用于取内存描述，原片号用于查链及版本，二者可能不同。
  for (size_t j = 0; j < writeChainIndices.size(); j++) {
    // 从待写列表还原该请求对应的组内位置。
    auto i = writeChainIndices[j];
    // 取出整片内容及重新计算的校验值，不能沿用错版响应中的校验值。
    auto &[rdmabuf, checksum] = (*fragments)[i];
    // 使用读阶段实际看到的旧标签作为覆盖条件，缺块时该标签为空。
    auto expectedTag = fragmentStates[i].currentEtag;
    // 空标签只允许新建，非空标签要求旧版本仍匹配，限制元数据复查之后的并发覆盖。
    auto flags = expectedTag.empty() ? UpdateFlags::FailIfExists : UpdateFlags{};
    // 在原链从偏移零写入整片，将旧标签条件、目标组标签和校验值一起提交。
    writes.push_back(context.createPut(ecChains[i],
                                       ecChunkId,
                                       fragmentLen,
                                       // 块容量取不小于片长的二次幂并至少为 512 KiB，实际传输仍按片长计算。
                                       std::max(512u << 10, folly::nextPowTwo(fragmentLen)),
                                       rdmabuf.ptr(),
                                       // 传入先前固定的描述地址，批量写结束前不能释放或移动它。
                                       &iobuffers[j],
                                       flags,
                                       expectedTag,
                                       fragEtag,
                                       checksum));
  }

  // 若没有生成任何写请求，省去一次空批次调度。
  if (writes.empty()) {
    // 无需写回也按修复尝试成功结束。
    co_return Void{};
  }

  // 并行提交各链条件写并等待结果回填，链不可用时快速失败，整批不提供跨链原子性。
  co_await context.batchUpdate({writes.begin(), writes.end()}, true, context.ioTagCache.reconstruct_writeFrags);

  // Log failures but don't fail the operation
  // 逐片检查写入结果，某一片失败不撤销其他片已完成的更新。
  for (auto [idx, write] : folly::enumerate(writes)) {
    // 只有失败响应需要进一步区分目标已正确与仍未修复。
    if (!write.status()) {
      // 先辨别创建冲突或标签冲突，其他错误不能据此推断写入成功。
      auto code = write.statusCode();
      // 服务端回报的当前标签可用于判断其他请求是否已经写入目标版本。
      auto serverEtag = write.result.etag;
      // 仅在条件冲突且现有标签等于目标组标签时，视为该位置已被修复。
      if ((code == StorageClientCode::kChunkAlreadyExists || code == StorageClientCode::kChunkETagMismatch) &&
          serverEtag == fragEtag) {
        XLOGF(INFO,
              "reconstructOnRead: fragment already has correct etag for blob key={} chain={}: code={}, etag={}",
              blobKey,
              crChainId,
              code,
              serverEtag);
      } else {
        XLOGF(INFO,
              // 其余失败只留下诊断，本轮不更换旧标签再次覆盖。
              "reconstructOnRead: best-effort write for blob key={} chain={} fragment failed: {}",
              blobKey,
              crChainId,
              write.status());
      }
    }
  }

  // 即使部分片仍未修好，也让等待中的前台读按原结果完成。
  co_return Void{};
}

}  // namespace hf3fs::kvcache
