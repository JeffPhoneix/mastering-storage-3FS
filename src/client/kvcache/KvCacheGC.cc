#include <folly/container/Enumerate.h>
#include <folly/logging/xlog.h>
#include <map>
#include <set>
#include <string_view>
#include <vector>

#include "client/kvcache/KvCacheBlobMeta.h"
#include "client/kvcache/KvCacheClient.h"
#include "client/kvcache/KvCacheKey.h"
#include "client/kvcache/Metrics.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "fbs/storage/Common.h"

namespace hf3fs::kvcache {

// ============================================================================
// removeECFragmentsForImplicitGroup — remove EC fragments by ecEtag
// ============================================================================

// 回收记录的隐式槽只保存分片版本和清理状态，需从 CR 链反查分片布局。
CoTryTask<bool> KvCacheClient::removeECFragmentsForImplicitGroup(KvExecutionContextWrapper &context,
                                                                 flat::ChainId crChainId,
                                                                 const ChunkId &blobId,
                                                                 const ETag &ecEtag,
                                                                 const ETag &ownGcEtag,
                                                                 const KvBlobKey &blobKey) {
  // Implicit path: synthesize the group from the live CrEcMapping, then resolve chains from it.
  // ecOffsetSeed defaults to 0 → ecOffset=0; removal is by ecEtag across all k+m chains, so rotation is irrelevant.
  // 用当前 CR 到 EC 映射合成组描述，遍历整组时无需恢复写入时的分片轮转次序。
  auto g = buildImplicitEcGroup(crChainId);
  // 映射不可用时保留回收记录，不能猜测分片所在链。
  CO_RETURN_ON_ERROR(g);
  // 根据组号和总片数截取指定版本链表中的连续区间。
  auto chains = resolveEcGroupChains(*g);
  // 链表缺失或组范围越界时不发出删除操作。
  CO_RETURN_ON_ERROR(chains);
  // ecEtag 限定待删分片版本，ownGcEtag 用于冲突后复核回收权，键用于读回诊断。
  co_return co_await removeFragmentsOnChains(context, crChainId, blobId, *chains, ecEtag, ownGcEtag, blobKey);
}

// 显式组自带布局和版本，可按回收记录中的旧位置清理迁移前的分片。
CoTryTask<bool> KvCacheClient::removeECFragmentsForGroup(KvExecutionContextWrapper &context,
                                                         flat::ChainId crChainId,
                                                         const ChunkId &blobId,
                                                         const KvCacheEcGroup &gcGroup,
                                                         const ETag &ownGcEtag,
                                                         const KvBlobKey &blobKey) {
  // Explicit group: chains come from the group's own chain table.
  // 按记录中的链表编号、版本、组号和偏移还原分片链视图。
  auto chains = resolveEcGroupChains(gcGroup);
  // 无法定位该组时将路由或布局错误传给整条记录的清理流程。
  CO_RETURN_ON_ERROR(chains);
  // 用该组自己的版本发起条件删除，保留 CR 位置以便冲突时复查引用。
  co_return co_await removeFragmentsOnChains(context, crChainId, blobId, *chains, gcGroup.etag, ownGcEtag, blobKey);
}

// 先按待删版本清理整组，只有异版补删才复查引用，回收记录失效或补删再次遇到版本冲突时返回假。
CoTryTask<bool> KvCacheClient::removeFragmentsOnChains(KvExecutionContextWrapper &context,
                                                       flat::ChainId crChainId,
                                                       const ChunkId &blobId,
                                                       const ECChainsView &chains,
                                                       const ETag &ecEtag,
                                                       const ETag &ownGcEtag,
                                                       const KvBlobKey &blobKey) {
  // 要求传入数据块前缀的对象号，后续才能派生分片号和 CR 各块号。
  XLOGF_IF(FATAL, !isKvBlobId(blobId), "BUG: not a kv blob id");

  // 按进入清理的分片组计数，同一回收记录可能包含多个组。
  num_gc_started.addSample(1);

  // Round 1: CAS-delete all fragments with ecEtag
  // 各链使用同一个分片块号，由目标链区分实际分片。
  auto ecChunkId = getKvChunkId(blobId, KvECFragmentChunk);
  // 保存独立的删除操作，跨链更新可能只有部分成功。
  std::vector<UpdateOp> removes;
  // 为数据片和校验片各保留一个操作槽。
  removes.reserve(chains.size());
  // 按链视图顺序遍历整个组，包括写入时可能未成功生成的分片。
  for (size_t i = 0; i < chains.size(); i++) {
    // 以待回收版本作为删除条件，防止首轮直接删除共享位置上的异版分片。
    removes.push_back(context.createRemoveUpdate(chains[i], ecChunkId, ecEtag));
  }

  // 各链独立删除且允许不可用链快速失败，队列模式由 IOWork::complete 通知等待者读取结果。
  co_await context.batchUpdate({removes.begin(), removes.end()}, true, context.ioTagCache.gc_removeFrags);

  // Analyze failures: collect ETagMismatch fragments for retry
  // 标记是否需要额外读取 CR 状态，全部删除或已缺失时省去这次读取。
  bool hasRetryable = false;
  // 以分片下标记录首轮冲突证据，后续复查与重试都使用同一位置。
  struct FragmentRemoveState {
    // 存储端在版本不匹配时返回的实际版本，作为第二轮删除条件。
    ETag actualEtag;
    // 默认不补删，只有取得非空实际版本的冲突才会置位。
    bool needsRetry = false;
  };
  // 状态数组与链视图等长，避免压缩失败项后丢失物理位置。
  std::vector<FragmentRemoveState> states(chains.size());

  // 累计首轮已删除和原本就不存在的分片。
  int64_t numFragRemoveOk = 0;
  // 首轮请求均已返回，逐链判断是否可完成、可复查或必须中止。
  for (size_t idx = 0; idx < chains.size(); idx++) {
    // 取出与操作同下标的链号，用于定位失败分片。
    auto ecChain = chains[idx];
    // 检查单项状态，整批等待结束并不表示所有链都成功。
    auto status = removes[idx].status();
    // 正常删除及两种缺块状态均已达到该位置无需再删的目标。
    if (status || status.code() == StorageClientCode::kUpdateChunkNotFound ||
        status.code() == StorageClientCode::kChunkNotFound) {
      // 将幂等成功也计入本轮已处理片数。
      numFragRemoveOk++;
      // 跳过已完成位置，不把它列入第二轮。
      continue;
    }
    // 仅当版本冲突且返回了实际版本时才有条件进行安全补删。
    if (status.code() == StorageClientCode::kChunkETagMismatch && !removes[idx].result.etag.empty()) {
      // ETag mismatch — fragment has a different etag than expected. Either a prior writeEC
      // tolerated failures leaving a stale fragment, or (with overlapping chains) this slot now
      // holds a newer committed version's fragment. Decide in round 2 via a Meta-reference check.
      XLOGF(WARN,
            "EC fragment {}@{} etag mismatch (expected={}, actual={}), checking meta to decide",
            idx,
            ecChain,
            ecEtag,
            removes[idx].result.etag);
      // 固定首轮看到的版本，复查后若再次改写，第二轮条件删除会失败。
      states[idx].actualEtag = removes[idx].result.etag;
      // 保留下标对应的候选资格，稍后还要排除在用版本。
      states[idx].needsRetry = true;
      // 任一候选都要求在补删前复读元数据与回收记录。
      hasRetryable = true;
      // 继续收集其他链上的冲突，整组共用一次引用检查。
      continue;
    }
    XLOGF(ERR, "Failed to remove kvcache blob {} EC fragment {}@{}, error {}", blobId, idx, ecChain, status);
    // 无实际版本的冲突和其他不可处理的错误均记作分片清理失败。
    num_gc_frag_remove_failed.addSample(1);
    // 将错误上交并保留回收记录，其他链已完成的删除不会回滚。
    co_return makeError(status);
  }

  // 首轮顺利遍历完且存在成功项时才汇总上报。
  if (numFragRemoveOk > 0) {
    // 此处只包含首轮成功项，补删成功数另计。
    num_gc_frag_remove_ok.addSample(numFragRemoveOk);
  }

  // 没有版本冲突需要判定时，该组清理已经结束。
  if (!hasRetryable) {
    // 向上层报告可以继续处理下一组或删除回收记录。
    co_return true;
  }

  // Count how many fragments need retry
  {
    // 统计需要复核的分片数，尚未排除仍被引用的版本。
    uint32_t retryCount = 0;
    // 扫描整组首轮状态，每个冲突位置单独计数。
    for (const auto &s : states) {
      // 同一版本在多条链上冲突时按位置分别计入。
      if (s.needsRetry) retryCount++;
    }
    // 记录候选规模，实际发出的第二轮操作可能更少。
    num_gc_frag_etag_retry.addSample(retryCount);
  }

  // Before force-deleting mismatched fragments, read GcChunk (ownership) + MetaChunk (live version)
  // in one batch. The reference check is the key safety guarantee under chain overlap: a fragment
  // whose actual etag matches something still in use must NOT be deleted. etags are globally unique
  // and monotonic, so a fragment whose etag matches none of the protected etags is provably stale.
  // Two sources of protected etags:
  //   - the current committed (LIVE) version: MetaChunk.etag plus each per-blob ec_groups entry's own
  //     etag (a live fragment carries its group's etag, which need not equal MetaChunk.etag), shared
  //     via an overlapping chain with a newer committed version;
  //   - any in-progress writer's etag recorded in the GcChunk (pendingGroups, or an implicit write
  //     not yet started). Deleting such a fragment would corrupt an active write. In practice the GC
  //     owner does not race its own in-progress writes, but guarding against it is essentially free
  //     since the GcChunk is already read here for the ownership check.
  // 用版本集合合并已提交对象及在写组的引用，跨链共享位置也按版本保护。
  std::set<ETag> protectedEtags;
  {
    // 在原 CR 链上同批读取 MetaChunk 与 GcChunk，不取对象数据也不主动更新时间。
    auto crResult = co_await readCR(context,
                                    crChainId,
                                    blobId,
                                    blobKey,
                                    kReadMeta | kReadGc,
                                    {},
                                    ReadFlags{},
                                    &context.ioTagCache.gc_ownershipCheck);
    // 无法确认清理权或当前引用时停止，不能仅凭首轮冲突补删。
    CO_RETURN_ON_ERROR(crResult);

    // Ownership check: GcChunk must still be ours (gcEtag unchanged), else give up.
    // 回收记录已经消失时，首轮看到的分片不再能由本次清理接管。
    if (!crResult->gcInfo) {
      XLOGF(WARN, "Blob {}@{} GcChunk not found during fragment removal retry, giving up", blobId, crChainId);
      // 通知 cleanupGcChunk 停止处理后续组，也不再按旧版本删除回收记录。
      co_return false;
    }
    // 引用这次复读到的记录，用它核对版本及尚在写入的组。
    auto &gcResult = *crResult->gcInfo;
    // 即使块号相同，回收版本改变也说明旧清理者已失去依据。
    if (gcResult.gcEtag != ownGcEtag) {
      XLOGF(WARN,
            "Blob {}@{} GcChunk preempted during fragment removal retry (own gcEtag={}, current={})",
            blobId,
            crChainId,
            ownGcEtag,
            gcResult.gcEtag);
      // 放弃按旧记录补删，让持有新版本的一方决定后续动作。
      co_return false;
    }
    // In-progress writers: their fragments must survive force-delete even though they are not the
    // committed version yet. A per-blob write records its group under pendingGroups; an implicit
    // write that has not yet started (!implicitStarted) is still being written.
    // 遍历尚未提交的显式写组，它们的分片可能还没有出现在可见元数据中。
    for (const auto &g : gcResult.pendingGroups) {
      // 只保护有实际版本标识的在写组。
      if (!g.etag.empty()) protectedEtags.insert(g.etag);
    }
    // 隐式版本非空且尚未标为可清理时也可能仍有写入。
    if (gcResult.implicitWriteInProgress()) {
      // 将该隐式写版本加入保护集合，防止误删未提交片。
      protectedEtags.insert(gcResult.implicitEtag);
    }

    // Live version: protect the current committed version's fragment etags. For an implicit blob the
    // fragments carry MetaChunk.etag; for a per-blob blob each ec_groups entry carries its OWN etag
    // (falling back to MetaChunk.etag when empty — mirror KvCacheBlobMeta::toGcEcGroups), and a live
    // fragment is written with its group's etag, which need not equal MetaChunk.etag. So protect
    // MetaChunk.etag plus every non-empty per-group etag, else overlapping per-blob live fragments
    // could be force-deleted.
    // 元数据存在时还要保护已经对读者可见的分片。
    if (crResult->meta) {
      // 使用复读到的当前版本，不能依赖开始清理时的旧元数据。
      auto &liveMeta = *crResult->meta;
      // 对象版本覆盖隐式组及没有独立版本的显式组。
      if (!liveMeta.etag.empty()) protectedEtags.insert(liveMeta.etag);
      // 所有可见显式组都需保护，不能只检查一次读取会选中的组。
      for (const auto &g : liveMeta.ec_groups) {
        // 额外纳入各组独立版本，防止重叠链上的有效片被补删。
        if (!g.etag.empty()) protectedEtags.insert(g.etag);
      }
    }
  }

  // Round 2: retry ETagMismatch fragments with their actual etag, skipping protected fragments.
  {
    // 只保存通过引用检查的原链下标，方便将紧凑重试结果映射回去。
    std::vector<size_t> retryIndices;
    // 逐个复查第一轮留下的候选位置。
    for (size_t i = 0; i < states.size(); i++) {
      // 首轮已经删除或缺失的位置不再触碰。
      if (!states[i].needsRetry) continue;
      // 实际版本仍被当前对象或在写组引用时，保留该分片。
      if (protectedEtags.contains(states[i].actualEtag)) {
        // Fragment belongs to the live committed version or an in-progress writer (shared via an
        // overlapping chain) — keep it.
        XLOGF(DBG1, "Skip force-delete of protected EC fragment {}@{} (etag={})", i, chains[i], states[i].actualEtag);
        // 跳过受保护版本，不视为本组清理失败。
        continue;
      }
      // 只有未发现引用的异版分片才进入第二轮条件删除。
      retryIndices.push_back(i);
    }

    // 候选全都受保护时无需再访问 EC 链。
    if (retryIndices.empty()) {
      // 这些分片不属于本次应删的残留，允许调用方继续收尾。
      co_return true;
    }

    // 补删使用新操作，保留首轮状态供构造条件和诊断。
    std::vector<UpdateOp> retryRemoves;
    // 按筛选后的候选数分配操作空间。
    retryRemoves.reserve(retryIndices.size());
    // 使用原链下标取得正确的链和该位置实测版本。
    for (auto idx : retryIndices) {
      // 将首轮实测版本作为比较条件，复查后发生的改写也能阻止删除。
      retryRemoves.push_back(context.createRemoveUpdate(chains[idx], ecChunkId, states[idx].actualEtag));
    }

    // 第二轮仍逐链独立执行并等待返回，失败时不能撤销其他位置已完成的删除。
    co_await context.batchUpdate({retryRemoves.begin(), retryRemoves.end()},
                                 true,
                                 context.ioTagCache.gc_removeFragsRetry);

    // 只累计第二轮已确认成功的操作。
    int64_t numRetryOk = 0;
    // 遍历压缩后的补删结果，遇到失败再反查原下标。
    for (size_t i = 0; i < retryRemoves.size(); i++) {
      // 用第二轮状态判断复查之后该位置是否再次变化。
      auto status = retryRemoves[i].status();
      // 本次删除成功或目标已被其他清理者移除都算完成。
      if (status || status.code() == StorageClientCode::kUpdateChunkNotFound ||
          status.code() == StorageClientCode::kChunkNotFound) {
        // 将本次幂等成功并入第二轮统计。
        numRetryOk++;
        // 继续核对其他候选，不重复处理该位置。
        continue;
      }
      // 中途退出前先上报已遍历部分的成功数。
      if (numRetryOk > 0) {
        num_gc_frag_remove_ok.addSample(numRetryOk);
      }
      // 由补删序号还原原分片位置，避免日志指向错误的链。
      auto idx = retryIndices[i];
      // 再次版本冲突说明条件删除没能移除首轮观察到的版本。
      if (status.code() == StorageClientCode::kChunkETagMismatch) {
        // The fragment's etag changed again between the round-1 read and this force-delete: a
        // concurrent writer rewrote the slot. The CAS failed, so we deleted nothing (no risk of
        // clobbering the new version) — treat as a lost race and leave the GcChunk for a later pass.
        XLOGF(WARN,
              "Blob {}@{} EC fragment {}@{} rewritten during round-2 removal, treating as preempted",
              blobId,
              crChainId,
              idx,
              chains[idx]);
        // 本次不再追删新版本，扫描方把这条记录计为跳过，前台已提交的逻辑删除不受影响。
        co_return false;
      }
      XLOGF(ERR,
            "Retry failed to remove kvcache blob {} EC fragment {}@{}, error {}",
            blobId,
            idx,
            chains[idx],
            status);
      // 除竞争外的第二轮错误计为分片清理失败。
      num_gc_frag_remove_failed.addSample(1);
      // 返回存储错误，让后续扫描重新判断尚存的分片。
      co_return makeError(status);
    }
    // 正常遍历结束后统一上报第二轮成功数。
    if (numRetryOk > 0) {
      // 此路径与提前退出时的统计互斥。
      num_gc_frag_remove_ok.addSample(numRetryOk);
    }
  }

  // 该组无需再处理，回收记录本身仍由上层负责。
  co_return true;
}

// ============================================================================
// removeGC — remove GcChunk with CAS
// ============================================================================

// 清理分片后按回收记录自己的版本删除 CR 上的 GcChunk。
CoTryTask<void> KvCacheClient::removeGC(KvExecutionContextWrapper &context,
                                        flat::ChainId chainId,
                                        const ChunkId &blobId,
                                        const KvCacheGcInfo &gcInfo,
                                        const KvBlobKey &blobKey) {
  // 防止将带回收块前缀的编号误当成对象号。
  XLOGF_IF(FATAL, !isKvBlobId(blobId), "BUG: not a kv blob id");
  // 使用 gcEtag 限制删除，避免清掉并发写入者新建或接管的记录。
  auto removeOp = context.createRemoveUpdate(chainId, blobId, KvGcChunk, gcInfo.gcEtag);
  // 等待同链删除结束，链不可用时未要求快速失败。
  co_await context.multiUpdate({&removeOp, 1}, false, context.ioTagCache.gc_removeGC);
  // 从操作槽读取最终状态，区分已经消失和其他失败。
  if (!removeOp.status()) {
    // 读写路径的两种缺块码都表明回收记录已不在。
    if (removeOp.statusCode() == StorageClientCode::kChunkNotFound ||
        removeOp.statusCode() == StorageClientCode::kUpdateChunkNotFound) {
      // GcChunk already removed, treat as success
      // 并发清理已达成目标，也计为完成。
      num_gc_completed.addSample(1);
      // 幂等返回成功，无需重新创建回收记录。
      co_return Void{};
    }
    XLOGF(ERR, "Failed to remove GcChunk of kvcache blob {}@{}, error {}", blobId, chainId, removeOp.status());
    // 其他错误保留原状态交给调用者，此处不计完成。
    co_return makeError(removeOp.status());
  }
  // 条件删除成功才从正常路径增加完成计数。
  num_gc_completed.addSample(1);
  // 该记录的删除请求已成功结束。
  co_return Void{};
}

// ============================================================================
// processGcChunk — process a single GcChunk entry
// ============================================================================

// 扫描事务根据写入状态和记录年龄决定直接清理、尝试接管或跳过。
CoTryTask<bool> KvCacheClient::processGcChunk(KvExecutionContextWrapper &context,
                                              flat::ChainId chainId,
                                              const ChunkId &blobId,
                                              const KvCacheGcInfo &gcInfo) {
  // 使用当前表或维护配置中的扫描接管宽限期。
  const auto &config = context.config;
  // 扫描条目应已从回收块号还原为对象号。
  XLOGF_IF(FATAL, !isKvBlobId(blobId), "BUG: not a kv blob id");

  // 未开始清理的隐式写或非空待提交组都意味着可能仍有写入者。
  if (gcInfo.hasActiveWriterSuspect()) {
    // A writer may still be active (implicit group not started, or explicit groups still being
    // written). Honor the grace period before taking over.
    // 取当前 UTC 时间与记录中保存的时间比较。
    auto now = UtcClock::now();
    // 用有符号微秒差保留时间倒退时的负值。
    int64_t age = now.toMicroseconds() - gcInfo.timestamp.toMicroseconds();
    // 扫描使用 gc_mark_started_after，与按键强删的接管阈值分开。
    auto threshold = config.gc_mark_started_after;
    // 仅正阈值且记录尚新时等待，零阈值允许扫描立即尝试接管。
    if (threshold.count() > 0 && age < threshold.asUs().count()) {
      XLOGF(DBG3,
            "GC skip: blob {}@{} active-writer suspect, age={}us < threshold={}us",
            blobId,
            chainId,
            age,
            threshold.asUs().count());
      // 向扫描方报告跳过，保留原记录供后续轮次复查。
      co_return false;
    }

    // Writer has timed out. CAS GcChunk to a cleanable form: started: false→true,
    // and pendingGroups → removingGroups. This prevents the original writer from committing
    // (writeEC step 4 CAS-deletes/updates the GcChunk by its gcEtag).
    // 生成新时间和回收版本，标记隐式组可清理并把待提交组转入待删列表。
    KvCacheGcInfo promoted = gcInfo.promotedForCleanup();

    // 用旧 gcEtag 作比较条件，将接管后的记录和新版本一同写回。
    auto casOpResult =
        context.createInlineWrite(chainId, blobId, KvGcChunk, promoted, UpdateFlags{}, gcInfo.gcEtag, promoted.gcEtag);
    // 内联编码失败时尚未接管，不能开始删除分片。
    CO_RETURN_ON_ERROR(casOpResult);
    // 保留写操作至异步更新结束，以便读取接管结果。
    auto casOp = std::move(*casOpResult);
    // 只有条件写成功，原写入者再用旧 gcEtag 提交时才会因这次接管而失配。
    co_await context.multiUpdate({&casOp, 1}, false, context.ioTagCache.scanGC_markStarted);

    // 接管未成功时不得使用本地生成的新记录清理。
    if (!casOp.status()) {
      // 缺块、版本不符或创建冲突都按并发状态已改变处理。
      if (casOp.statusCode() == StorageClientCode::kChunkNotFound ||
          casOp.statusCode() == StorageClientCode::kUpdateChunkNotFound ||
          casOp.statusCode() == StorageClientCode::kChunkETagMismatch ||
          casOp.statusCode() == StorageClientCode::kChunkAlreadyExists) {
        XLOGF(DBG3,
              "GC skip: blob {}@{} GcChunk CAS failed ({}), concurrent writer took over",
              blobId,
              chainId,
              casOp.status());
        // 竞争退出只计跳过，不能删除其他请求持有的记录。
        co_return false;
      }
      // 其他写入故障交给扫描事务计为失败。
      co_return makeError(casOp.status());
    }

    // 接管成功后必须使用新版本复核所有权和删除回收记录。
    co_return co_await cleanupGcChunk(context, chainId, blobId, promoted);
  }

  // No active-writer suspect: clean directly.
  // 已无在写迹象的记录直接沿用扫描所得版本，无需先改写。
  co_return co_await cleanupGcChunk(context, chainId, blobId, gcInfo);
}

// ============================================================================
// cleanupGcChunk — delete implicit + explicit-group fragments, then remove GcChunk.
// Precondition (ENFORCED, see guard below): gcInfo has no active-writer suspect (implicit started or
// no implicit, and no pendingGroups). Callers must promote first (promotedForCleanup / forCleanup with existingGc).
// ============================================================================

// 删除、覆盖、迁移、读到不可恢复对象后的清理和后台扫描都先清分片，再尝试删除回收记录。
CoTryTask<bool> KvCacheClient::cleanupGcChunk(KvExecutionContextWrapper &context,
                                              flat::ChainId chainId,
                                              const ChunkId &blobId,
                                              const KvCacheGcInfo &gcInfo) {
  // 分片号与回收块号都从同一数据块前缀派生。
  XLOGF_IF(FATAL, !isKvBlobId(blobId), "BUG: not a kv blob id");

  // Enforce the precondition: this function only cleans the IMPLICIT slot when started and the
  // removingGroups — it never touches pendingGroups, and skips a not-started implicit. So an
  // active-writer-suspect gcInfo would have its in-progress fragments silently skipped and then the
  // GcChunk deleted by removeGC → permanent leak. Callers must promote first (promotedForCleanup /
  // forCleanup with existingGc). Refuse rather than leak (keep the GcChunk for a later, properly-promoted pass).
  // 拒绝仍含在写状态的记录，否则跳过的在写组可能失去唯一的回收线索。
  if (gcInfo.hasActiveWriterSuspect()) {
    XLOGF(DFATAL,
          "cleanupGcChunk called with active-writer-suspect GcChunk {}@{} (must promote first)",
          blobId,
          chainId);
    // 返回参数错误并保留记录，调用者应先完成接管。
    co_return makeError(StorageClientCode::kInvalidArg, "cleanupGcChunk: active-writer-suspect GcChunk");
  }

  // Clean implicit (mapping-based) fragments if present.
  // 仅隐式版本非空且已标记为可清理时访问映射链。
  if (gcInfo.implicitCleanable()) {
    // 传入不同的分片版本与回收版本，分别约束删除和所有权复查。
    auto r = co_await removeECFragmentsForImplicitGroup(context, chainId, blobId, gcInfo.implicitEtag, gcInfo.gcEtag);
    // 隐式组清理报错时不再处理显式组，也不移除记录。
    CO_RETURN_ON_ERROR(r);
    // 成功返回假表示发生竞争，本次清理应停止。
    if (!*r) {
      XLOGF(DBG3, "GC skip: blob {}@{} preempted during implicit fragment removal", blobId, chainId);
      // 本次不再处理显式组，回收记录可能已经消失或被其他请求改写。
      co_return false;
    }
  }

  // Clean each explicit removing group.
  // 逐组处理待删显式布局，每组内部再并行删除各片。
  for (const auto &g : gcInfo.removingGroups) {
    // 采用该组保存的链表和版本，所有组共享本条记录的 gcEtag。
    auto r = co_await removeECFragmentsForGroup(context, chainId, blobId, g, gcInfo.gcEtag);
    // 任一组出错即保留记录，下一轮可幂等重查之前已清的组。
    CO_RETURN_ON_ERROR(r);
    // 复查发现回收记录失效或补删时分片再次换版，都要停止处理后续组。
    if (!*r) {
      XLOGF(DBG3, "GC skip: blob {}@{} preempted during group fragment removal", blobId, chainId);
      // 告知上层本次未完成，避免使用旧版本收尾。
      co_return false;
    }
  }

  // Everything cleaned — remove the GcChunk.
  // 等待删除回收记录但忽略其错误，残留记录仍可能被后续扫描发现。
  IGNORE_RESULT(co_await removeGC(context, chainId, blobId, gcInfo));
  // removeGC failures (e.g. GcChunk already removed) are treated as success.
  // 即使收尾失败，扫描仍会计入 processed，但 removeGC 只有成功或缺块时才增加 num_gc_completed。
  co_return true;
}

// ============================================================================
// listGcChunksImpl — list GcChunks on a chain (Phase 1 of scanAndGC)
// Design: analogous to listBlobsImpl but over GcChunk range
// ============================================================================

// 在单条 CR 链上反向列出指定表的一页回收块，使用内联内容构造清理任务。
CoTryTask<KvCacheClient::GcListResult> KvCacheClient::listGcChunksImpl(KvExecutionContextWrapper &context,
                                                                       const std::string &table,
                                                                       flat::ChainId chainId,
                                                                       std::optional<GcScanCursor> cursor,
                                                                       uint32_t maxBlobs) {
  // Build table-scoped scan range for GcChunks.
  // GcChunk ID = 0x12 + physicalKey = 0x12 + table + ':' + logicalKey
  // Scan range: [0x12 + table + ':', 0x12 + table + ';')
  // 构造包含表名分隔符的下界，避免匹配表名前缀相同的其他表。
  std::string beginStr;
  // 首字节只选取回收记录，排除数据与元数据块。
  beginStr.push_back(static_cast<char>(KvGcChunk));
  // 追加已校验的物理表名。
  beginStr.append(table);
  // 冒号之后才是逻辑键，下界覆盖该表所有键。
  beginStr.push_back(':');
  // 将完整前缀作为包含式起点。
  ChunkId gcBegin(beginStr);

  // 单独构造排他上界，首屏从此处向前列举。
  std::string endStr;
  // 上下界必须落在相同的回收块编号空间。
  endStr.push_back(static_cast<char>(KvGcChunk));
  // 使用同一表名收紧扫描范围。
  endStr.append(table);
  // 用冒号的下一字节排除其他表及更大前缀。
  endStr.push_back(';');  // ':' + 1
  // 保存表范围上界，用于首屏请求及续页校验。
  ChunkId gcEnd(endStr);

  // 已配置表始终排除游标所指的块，这里不读取未知表续扫用的 inclusive 标志。
  if (cursor) {
    // 上界必须大于起点且不得超过本表终点。
    if (cursor->chunkIdEnd <= gcBegin || cursor->chunkIdEnd > gcEnd) {
      // 游标越界直接失败，避免清理其他表的回收块。
      co_return makeError(StorageClientCode::kInvalidArg, "cursor chunkIdEnd out of table GcChunk range");
    }
  }

  // 首次从表尾开始，之后从上一页末项之前继续。
  ChunkId chunkIdEnd = cursor ? cursor->chunkIdEnd : gcEnd;

  // 在调用方指定链上限制最多返回 maxBlobs 个原始记录。
  auto op = context.createListChunksOp(chainId, gcBegin, chunkIdEnd, maxBlobs);
  // 等待列举操作填充块元数据、范围余量和单项状态。
  co_await context.listChunks({&op, 1});

  // 列举失败不能解释为本表已扫描完毕。
  if (!op.result.statusCode) {
    // 向整页调用者传播错误，不启动清理事务。
    co_return makeError(op.result.statusCode.error());
  }

  // 分开保存可解码的条目与原始页的续扫位置。
  GcListResult result;

  // 逐条处理存储返回的内联块元数据，无需为每条再发一次读。
  for (auto &chunkMeta : op.result.chunkMetaVec) {
    // 将回收块首字节换回数据块前缀，保留物理键。
    auto blobId = getKvBlobId(chunkMeta.chunkId);

    // 每个块使用独立对象接收回收状态。
    KvCacheGcInfo gcInfo;
    // 先校验内联数据再反序列化，并从块元数据取得 gcEtag。
    auto deserResult = gcInfo.deserializeFromChunkMeta(chainId, chunkMeta);
    // 已配置表遇到损坏记录时只跳过该项，其他项仍可清理。
    if (!deserResult) {
      XLOGF(WARN,
            "listGcChunks: failed to deserialize GcChunk {}@{}: {}",
            chunkMeta.chunkId,
            chainId,
            deserResult.error());
      // 该项不进入后续事务，也不会计入事务失败数。
      continue;
    }

    // 保存对象号与对应回收状态，供第二阶段按项处理。
    result.entries.push_back({blobId, std::move(gcInfo)});
  }

  // Pagination: listChunks returns back-to-front, last entry is the smallest.
  // 仅在范围仍有余项且取得了可推进的边界时生成游标。
  if (op.result.moreChunksInRange && !op.result.chunkMetaVec.empty()) {
    // 取原始页末项，即使该项解码失败也能推进扫描。
    auto &smallest = op.result.chunkMetaVec.back();
    // 下一页以此块号为排他上界，避免重读本项。
    result.nextCursor = GcScanCursor{smallest.chunkId};
  }

  // 返回可清理列表和独立的续页位置。
  co_return result;
}

// ============================================================================
// scanAndGC — public entry point (Phase 1: list, Phase 2: parallel process)
// ============================================================================

// GC 工作线程按表和链逐页调用，先列举，再分批等待每条记录的独立事务。
CoTryTask<GcScanResult> KvCacheClient::scanAndGC(const std::string &table,
                                                 flat::ChainId chainId,
                                                 std::optional<GcScanCursor> cursor,
                                                 uint32_t maxBlobs,
                                                 uint32_t gcBatchSize,
                                                 std::optional<uint64_t> timeout_us) {
  // 按表取得有效配置，扫描中沿用其中的宽限期和身份。
  auto configResult = validateAndGetConfig(table);
  // 无效表或配置缺失时整页失败，工作线程会跳过该表。
  CO_RETURN_ON_ERROR(configResult);
  // 保留配置引用直至列举与所有处理批次结束。
  auto &config = **configResult;

  // 使用当前表的扫描标签归集本页结果。
  const auto &opTagSet = config.ioTagCaches[static_cast<size_t>(KvApiType::kScanAndGC)].opTagSet;
  // 计时范围包含列举和逐批清理的等待时间。
  monitor::ScopedLatencyWriter overallLat(overall_latency, opTagSet);
  // 按页统计调用次数，不按内部事务数累加。
  num_ops.addSample(1, opTagSet);

  // Phase 1: List GcChunks (single transaction).
  // 把单页查询参数保存在协程帧内，供列举事务重试时复用。
  struct ListReq {
    // 链由工作线程选定，不通过键重新映射。
    flat::ChainId chainId;
    // 空游标表示首屏，非空时保存上一页的排他上界。
    std::optional<GcScanCursor> cursor;
    // 限制列举记录数，独立于第二阶段的事务批大小。
    uint32_t maxBlobs;
  };
  // 将传入游标移交给本次单页请求。
  ListReq listReq{chainId, std::move(cursor), maxBlobs};

  // 将列举作为一个事务执行，timeout_us 传给本次事务的重试配置。
  auto listResults = co_await startTransactions<ListReq, GcListResult>(
      // 单页只有一个列举结果，后面固定取首项。
      std::span<ListReq>{&listReq, 1},
      [this, &table](KvExecutionContextWrapper &context, ListReq &r) -> CoTask<Result<GcListResult>> {
        // 每次执行都用相同的表、链和边界重新列举。
        co_return co_await listGcChunksImpl(context, table, r.chainId, r.cursor, r.maxBlobs);
      },
      [](const ListReq &r) { return fmt::format("scanAndGC.list chain={}", r.chainId); },
      config,
      KvApiType::kScanAndGC,
      timeout_us);

  // 列举失败直接向工作线程报错，不把查询失败算作某条清理失败。
  CO_RETURN_ON_ERROR(listResults[0]);
  // 取得本页有效条目，后续批次视图均借用这里的存储。
  auto gcList = std::move(*listResults[0]);

  // 本页的完成、跳过和失败数从零开始。
  GcScanResult scanResult;
  // 先保存游标，即使整页记录都无法解码也能继续翻页。
  scanResult.nextCursor = gcList.nextCursor;

  // 没有可处理条目时无需计算批大小或启动清理。
  if (gcList.entries.empty()) {
    // 返回零计数并保留可能存在的下一页位置。
    co_return scanResult;
  }

  // Phase 2: Process GcChunks in batches (one transaction per GcChunk).
  // 借用本页条目，所有批次处理完成前保持向量不变。
  auto &entries = gcList.entries;
  // gcBatchSize 为零表示整页一起处理，正值限制每次提交的事务数。
  uint32_t effectiveBatch = (gcBatchSize > 0) ? gcBatchSize : static_cast<uint32_t>(entries.size());

  // 依次等待各批结束，避免一次提交过多分片删除请求。
  for (size_t start = 0; start < entries.size(); start += effectiveBatch) {
    // 尾批右边界不能超过有效条目总数。
    size_t end = std::min(start + static_cast<size_t>(effectiveBatch), entries.size());
    // 借用本批连续区间，无需复制每条记录的组列表。
    auto batch = std::span<GcEntry>{entries.data() + start, end - start};

    // 每批重新用 timeout_us 配置重试窗口，前面的列举和清理耗时不会从本批预算中扣除。
    auto processResults = co_await startTransactions<GcEntry, bool>(
        batch,
        [this, chainId](KvExecutionContextWrapper &context, GcEntry &entry) -> CoTask<Result<bool>> {
          // 依据扫描时的版本处理该链上的一个对象，必要时先条件接管。
          auto r = co_await processGcChunk(context, chainId, entry.blobId, entry.gcInfo);
          // 区分清理报错与主动跳过，后者是成功的布尔结果，不进入错误重试。
          if (!r) {
            // GC is best-effort: don't retry on failure, report as permanent error.
            // 将清理错误标为永久错误，默认不再用同一页的旧版本重跑事务，底层读写仍有各自的重试。
            co_return makeError(StorageClientCode::kTxnPermanentError, r.error().message());
          }
          // 保留真和假的区别，分别表示完成分片阶段与跳过。
          co_return *r;
        },
        [chainId](const GcEntry &e) { return fmt::format("scanAndGC.gc {}@{}", e.blobId, chainId); },
        config,
        KvApiType::kScanAndGC,
        timeout_us);

    // 等所有事务返回后串行累计本页结果，无需并发更新计数。
    for (auto &r : processResults) {
      // 事务错误只影响本条，仍会处理剩余批次。
      if (!r) {
        // 失败数只覆盖已进入事务的条目。
        scanResult.failed++;
      // 真值表明分片阶段已完成，回收记录删除仍可能失败。
      } else if (*r) {
        // 增加本页处理数供工作线程汇总。
        scanResult.processed++;
      } else {
        // 宽限期未过或清理竞争退出都归入跳过。
        scanResult.skipped++;
      }
    }
  }
  // 本页有失败时按表上报失败条目数。
  if (scanResult.failed > 0) num_gc_scan_failed.addSample(scanResult.failed, opTagSet);
  // 只为实际完成分片处理的条目提交处理数。
  if (scanResult.processed > 0) num_gc_scan_processed.addSample(scanResult.processed, opTagSet);
  // 跳过单独汇报，避免把等待写入和清理故障混在一起。
  if (scanResult.skipped > 0) num_gc_scan_skipped.addSample(scanResult.skipped, opTagSet);

  // 工作线程据计数上报本页结果，并按 nextCursor 决定是否继续。
  co_return scanResult;
}

// 工作线程额外扫描未配置表的回收块，即便表中已没有元数据也能发现残留。
CoTryTask<GcScanResult> KvCacheClient::scanAndGCUnknownTables(flat::ChainId chainId,
                                                              std::optional<GcScanCursor> cursor,
                                                              uint32_t maxChunks,
                                                              uint32_t gcBatchSize,
                                                              std::optional<uint64_t> timeout_us) {
  // 在已配置表范围之间列举回收块，沿用返回页所持的配置快照。
  auto page = co_await listUnknownTableChunks(
      // 仅查找回收块前缀，不依赖先发现可见对象。
      KvGcChunk,
      chainId,
      // 转换游标时保留包含标记，预读的下一条记录不能被跳过。
      cursor ? std::make_optional(ListCursor{cursor->chunkIdEnd, cursor->inclusive}) : std::nullopt,
      maxChunks,
      // 不指定首选目标，由存储客户端在给定链上选点。
      std::nullopt,
      timeout_us);
  // 列举或校验失败时尚未发出删除，scanAndGcOnChain 会结束本链本轮的未知表扫描。
  CO_RETURN_ON_ERROR(page);

  // Validate the complete page before issuing any cleanup. Group only by physical
  // table name for transaction metrics; placement always comes from this chain and
  // the self-describing GC record, never from a configured table's mapping.
  // 按物理表名组织已验证条目，整页验证结束前不发出任何清理请求。
  std::map<std::string, std::vector<GcEntry>> tables;
  // 遍历本页所有未知表记录，单项异常会阻止整页进入删除阶段。
  for (const auto &chunk : page->chunks) {
    // 借用列表持有的块号字节，前一步已校验其类型和键格式。
    const auto &id = chunk.chunkId.data();
    // 去掉一个字节的回收块前缀，保留表名和逻辑键。
    std::string_view physicalKey(id.data() + 1, id.size() - 1);
    // 只取首个冒号之前的表名，逻辑键内部的冒号不参与分组。
    const auto colon = physicalKey.find(':');
    // 为当前记录独立保存隐式版本和显式组列表。
    KvCacheGcInfo gcInfo;
    // 校验内联内容及解码结果，未知表遇到损坏记录直接中止整页。
    CO_RETURN_ON_ERROR(gcInfo.deserializeFromChunkMeta(chainId, chunk));
    // 待提交组与待删组采用相同的最小布局校验。
    const auto validGroup = [](const KvCacheEcGroup &group) {
      // 要求组版本非空、至少一个数据片且轮转偏移落在组内。
      return !group.etag.empty() && group.ecDataFragments > 0 && group.ecOffset < group.totalFragments();
    };
    // 缺失回收版本或任一显式组不合法都不能用来构造条件删除。
    if (gcInfo.gcEtag.empty() || !std::all_of(gcInfo.pendingGroups.begin(), gcInfo.pendingGroups.end(), validGroup) ||
        !std::all_of(gcInfo.removingGroups.begin(), gcInfo.removingGroups.end(), validGroup)) {
      // 报告损坏记录所在的块和链，此前收集的条目也不会执行。
      co_return MAKE_ERROR_F(StorageClientCode::kDataCorruption,
                             "invalid KvCache GcChunk ownership or EC group {} on chain {}",
                             chunk.chunkId,
                             chainId);
    }
    // 从已校验的回收块号恢复对象号，保留真实物理表前缀。
    auto blobId = getKvBlobId(chunk.chunkId);
    // 复制表名作为分组键，转移该对象的标识与回收状态。
    tables[std::string(physicalKey.substr(0, colon))].push_back({std::move(blobId), std::move(gcInfo)});
  }

  // 多个未知表共享同一页的计数和续扫位置。
  GcScanResult result;
  // 可能还有预读记录或下一个未配置表区间，即使本页为空也要传递游标。
  if (page->nextCursor) {
    // 同时保留下一块编号和边界是否包含该块的语义。
    result.nextCursor = GcScanCursor{std::move(page->nextCursor->chunkIdEnd), page->nextCursor->inclusive};
  }

  // 全页验证通过后按物理表依次启动清理。
  for (auto &[table, entries] : tables) {
    // 从列举快照提取维护身份、扫描宽限期和标签，不借用其他表的键映射。
    auto config = maintenanceConfig(*page->config, table, KvApiType::kScanAndGC);
    // 按物理表拆分统计，避免多个未知表共用同一个操作标签。
    const auto &tags = config.ioTagCaches[static_cast<size_t>(KvApiType::kScanAndGC)].opTagSet;
    // 计时覆盖该表在本页的所有清理批次。
    monitor::ScopedLatencyWriter overallLat(overall_latency, tags);
    // 本页每个实际出现的物理表计一次调用。
    num_ops.addSample(1, tags);
    // 批大小为零时一次提交该表在本页的全部条目。
    const size_t effectiveBatch = gcBatchSize > 0 ? gcBatchSize : entries.size();
    // 当前表各批依次等待，下一批只在本批完成后启动。
    for (size_t start = 0; start < entries.size(); start += effectiveBatch) {
      // 最后一批取剩余条目数，视图借用分组向量直到事务结束。
      auto batch = std::span<GcEntry>{entries.data() + start, std::min(effectiveBatch, entries.size() - start)};
      // 每条记录独立执行，复用已知表的清理状态机。
      auto results = co_await startTransactions<GcEntry, bool>(
          batch,
          [this, chainId](KvExecutionContextWrapper &context, GcEntry &entry) -> CoTask<Result<bool>> {
            // 按扫描链及记录定位对象，隐式组仍由该链的 CR 到 EC 映射解析。
            auto cleaned = co_await processGcChunk(context, chainId, entry.blobId, entry.gcInfo);
            // 清理失败时保留原错误消息供诊断。
            if (!cleaned) {
              // 与已配置表一样标为永久错误，默认等下一次扫描重新取回记录再尝试。
              co_return makeError(StorageClientCode::kTxnPermanentError, cleaned.error().message());
            }
            // 保留竞争退出或宽限期内跳过的假值。
            co_return *cleaned;
          },
          [chainId](const GcEntry &entry) {
            return fmt::format("scanAndGCUnknownTables.gc {}@{}", entry.blobId, chainId);
          },
          config,
          KvApiType::kScanAndGC,
          timeout_us,
          // 已有物理链号，显式关闭按表配置解析 CR 链。
          false /*resolveCrChains*/);
      // 串行汇总本批结果，同时更新跨表总数与本表指标。
      for (const auto &cleaned : results) {
        // 单条事务失败不阻止下一条记录被统计。
        if (!cleaned) {
          // 将失败计入整页结果，交给工作线程汇总。
          ++result.failed;
          num_gc_scan_failed.addSample(1, tags);
        // 分片处理结束即计完成，不要求确认回收记录已经消失。
        } else if (*cleaned) {
          // 跨表累计已处理记录数。
          ++result.processed;
          num_gc_scan_processed.addSample(1, tags);
        } else {
          // 将仍需等待或已失去清理权的记录单列为跳过。
          ++result.skipped;
          num_gc_scan_skipped.addSample(1, tags);
        }
      }
    }
  }
  // 返回全部未知表的合计结果和下一段扫描位置。
  co_return result;
}

}  // namespace hf3fs::kvcache
