#include <algorithm>
#include <cstring>
#include <fmt/format.h>
#include <folly/Random.h>
#include <folly/container/Enumerate.h>
#include <folly/lang/Bits.h>
#include <folly/logging/xlog.h>
#include <functional>
#include <set>
#include <vector>

#include "client/kvcache/KvCacheBlobMeta.h"
#include "client/kvcache/KvCacheChainMapping.h"
#include "client/kvcache/KvCacheClient.h"
#include "client/kvcache/KvCacheKey.h"
#include "client/kvcache/Metrics.h"
#include "client/storage/blob/Blob.h"
#include "client/storage/blob/ECEncode.h"
#include "common/net/ib/RDMABuf.h"
#include "common/serde/Serde.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "common/utils/Uuid.h"
#include "fbs/storage/Common.h"

namespace hf3fs::kvcache {

/// Find the root cause error from a multiUpdate batch.
/// Returns OK if all operations succeeded.
/// Otherwise returns the first non-kAbortedByBatch error (the root cause),
/// or the first kAbortedByBatch error if all errors are kAbortedByBatch.
// 从同链原子批的逐项状态中提取可供事务层判断是否重试的错误。
static Result<Void> findBatchRootError(std::span<UpdateOp> updates) {
  // 以成功值标记尚未遇到连带取消的操作。
  Status firstAborted = Status(StatusCode::kOK);
  // 按构造批次时的顺序遍历已完成的更新。
  for (auto &update : updates) {
    // 先看错误码，只有返回失败时才需要完整状态。
    auto updateStatusCode = update.statusCode();
    // 成功项不影响后续根因判断。
    if (updateStatusCode == StatusCode::kOK) continue;
    // 服务端会将同批受牵连项标成取消，优先找直接失败的操作。
    if (updateStatusCode != StorageClientCode::kAbortedByBatch) {
      // 原样传回具体错误，保留版本冲突等可供事务层识别的信息。
      return makeError(update.status());
    }
    // 后续取消项无需覆盖第一次记录的诊断信息。
    if (firstAborted.isOK()) {
      // 暂存首个取消状态，继续向后找真正失败的项。
      firstAborted = update.status();
    }
  }
  // 若失败项全是连带取消，也要把这批更新判为失败。
  if (!firstAborted.isOK()) {
    // 把首个取消状态交给调用方，登记失败时停止写片，提交失败时跳过清理。
    return makeError(firstAborted);
  }
  // 只有全批未发现错误时才允许继续。
  return Void{};
}

/// Per-fragment write outcome, independent of the underlying IO status.
/// Some IO errors are logically successful (e.g., etagMatch, alreadyExistsOurs).
/// This enum captures the logical outcome, replacing needsRetry and nonRetryableFailures.
// 分片按已达到目标版本、可换预期版本再写、本轮不再补写三类汇总，避免把幂等命中算作失败。
enum class FragWriteResult : uint8_t { kSuccess, kRetryable, kNonRetryable };

// 按目标链集合裁剪显式待删组，此时尚未写片，覆盖范围不代表各片都能写成功。
void pruneFullyCoveredGroups(std::vector<KvCacheEcGroup> &removing,
                             const detail::ECChainsView &newChains,
                             const std::function<Result<detail::ECChainsView>(const KvCacheEcGroup &)> &resolveChains) {
  // 对每个旧组独立判断是否还存在新写触及不到的链。
  auto fullyCovered = [&](const KvCacheEcGroup &g) -> bool {
    // 通过调用方提供的解析器，把旧组描述还原为对应版本的链视图。
    auto chains = resolveChains(g);
    // 解析失败或没有可验证的链时，不能凭空认定旧分片都将被替换。
    if (!chains || chains->empty()) {
      // Cannot resolve (e.g. chain table/version gone after expansion) → conservatively keep it;
      // GC + the Meta-reference check will handle whatever is actually on those chains.
      // 留下回收记录，由后续清理路径核对当前元数据引用。
      return false;
    }
    // 遍历旧组的全部数据链和校验链，轮转顺序不影响覆盖关系。
    for (size_t i = 0; i < chains->size(); i++) {
      // 只要一条旧链不在本次目标集合中，就必须保留整组清理信息。
      if (!newChains.contains((*chains)[i])) {
        // 发现缺口即可结束当前组的判定。
        return false;  // a fragment chain is NOT overwritten by this write → still needs cleanup
      }
    }
    // 所有旧链都在写入范围内，该组可从待清理列表移除。
    return true;  // every chain of this old group is overwritten in place by the new write
  };
  // 先把仍需清理的组移到前部，再删除多余尾段，不在此处发送删片请求。
  removing.erase(
      // 逐组应用覆盖判断，允许跨链表版本识别相同物理链。
      std::remove_if(removing.begin(), removing.end(), [&](const KvCacheEcGroup &g) { return fullyCovered(g); }),
      removing.end());
}

// ============================================================================
// write — batch write entry point
// Ref: blob batchWrite() in blob/BatchWrite.cc
// ============================================================================

// 将一批缓存写入拆成独立的单对象事务，按输入顺序返回各自结果。
CoTask<std::vector<Result<KvWriteRsp>>> KvCacheClient::write(const std::string &table,
                                                             std::span<KvBlobUpdate> blobs,
                                                             std::optional<uint64_t> timeout_us) {
  // 先验证表名并取得共享的已解析配置，再决定路由和重试参数。
  auto configResult = validateAndGetConfig(table);
  // 表级失败影响所有请求，尚未启动任何单键写入。
  if (!configResult) {
    // 给每个输入位置填入相同错误，调用方仍可按下标对应。
    std::vector<Result<KvWriteRsp>> results(blobs.size(), makeError(configResult.error()));
    // 配置不可用时直接交回整批失败结果。
    co_return results;
  }
  // 配置结果持有共享对象，等待批事务时引用仍然有效。
  auto &config = **configResult;

  // 选择当前表的写接口标签，批次和单对象指标沿用同一维度。
  const auto &tableTagSet = config.ioTagCaches[static_cast<size_t>(KvApiType::kWrite)].opTagSet;
  // 计时范围覆盖整批事务的等待和重试。
  monitor::ScopedLatencyWriter overallLat(overall_latency, tableTagSet);
  // 每次进入有效表的批写只计一次调用。
  num_ops.addSample(1, tableTagSet);
  // 以输入对象数记录本批规模。
  batch_size.addSample(blobs.size(), tableTagSet);
  // 逐个采集请求大小，包含后续可能因冲突而跳过的对象。
  for (auto &blob : blobs) {
    // 按有效数据字节数采样，排除为校验片预留的缓冲区空间。
    blob_data_size.addSample(blob.dataLength, tableTagSet);
  }

  // Generate stable write contexts per blob — persist across transaction retries for idempotency.
  // 将每个对象的写入身份留在外层协程，事务重跑时仍可取回。
  std::vector<BlobWriteCtx> writeCtxs;
  // 为所有输入位置一次预留上下文空间。
  writeCtxs.reserve(blobs.size());
  // 按请求下标分配，即使同键重复出现也各自拥有写入身份。
  for (size_t i = 0; i < blobs.size(); i++) {
    // 固定版本号和轮转种子，整段校验和与 EC 决策延迟到实际使用时生成。
    writeCtxs.push_back({Uuid::random().asString(), folly::Random::rand32(), std::nullopt, std::nullopt});
  }

  // timeout_us 大于零时按微秒分别限制事务、读、写的重试时长，零或未传时沿用各层配置。
  auto results = co_await startTransactions<KvBlobUpdate, KvWriteRsp>(
      blobs,
      // 闭包借用本批数组，框架每次重试都传入原请求元素的引用。
      [this, &table, &writeCtxs, &blobs](KvExecutionContextWrapper &context,
                                         KvBlobUpdate &blob) -> CoTask<Result<KvWriteRsp>> {
        // 用原数组内的地址差定位对应上下文，无需以可能重复的键查找。
        size_t idx = &blob - blobs.data();
        // 把本轮执行环境和跨轮保留的写入状态一并交给单键协程。
        return writeImpl(context, table, blob, writeCtxs[idx]);
      },
      // 在事务描述中保留键和原文长度，供失败诊断使用。
      [](const KvBlobUpdate &b) { return fmt::format("write {} size={}", b.key, b.dataLength); },
      config,
      KvApiType::kWrite,
      timeout_us);

  // 按输入量统计已结束的单键请求，不累加重试次数。
  num_blobs.addSample(blobs.size(), tableTagSet);
  // 从零累计最终成功的有效字节数。
  int64_t totalDataBytes = 0;
  // 结果与输入同序，可直接取回该项原始长度。
  for (size_t i = 0; i < results.size(); i++) {
    // 失败项只记录错误，不计入成功写入量。
    if (!results[i]) {
      // 使用最终状态码区分覆盖冲突与实际存储失败。
      num_failed_blobs.addSample(1, errorTagSet(tableTagSet, results[i].error().code()));
    } else {
      // 成功项只累加原文，排除冗余片和元数据开销。
      totalDataBytes += blobs[i].dataLength;
    }
  }
  // 全部失败或仅成功写入空对象时无需报告正向字节流量。
  if (totalDataBytes > 0) {
    // 每批汇总一次成功字节数，避免重复计入重试传输。
    data_bytes.addSample(totalDataBytes, tableTagSet);
  }
  // KvCacheLibImplClient::write 只把各项转成 Status，元数据留在内部响应中。
  co_return results;
}

// ============================================================================
// writeImpl — single blob write
// ============================================================================

// 在每轮事务中重读当前状态，先识别已提交的写入，再判断是否允许覆盖和采用哪种布局。
CoTask<Result<KvWriteRsp>> KvCacheClient::writeImpl(KvExecutionContextWrapper &context,
                                                    const std::string &table,
                                                    KvBlobUpdate &blob,
                                                    BlobWriteCtx &writeCtx) {
  // 从执行上下文取得本批固定的表配置，统一使用其中的大小和时间阈值。
  const auto &config = context.config;
  // 检查键、非空数据的缓冲区容量以及可选父键的根和深度关系。
  CO_RETURN_ON_ERROR(blob.validate());

  // 拼接表名、分隔符和逻辑键，使不同表的同名对象具有不同块号。
  auto physicalKey = makePhysicalKey(table, blob.key.key);

  // 用表配置的映射器和本批 CR 链表定位控制块所在链。
  auto crChainResult = getCRChain(table, blob.key, config, *context.crChains);
  // 选链失败时无法安全读取旧版本，直接向事务层返回。
  CO_RETURN_ON_ERROR(crChainResult);
  // 链号用于 CR 数据与控制块操作，也是隐式 EC 映射的查找键。
  auto crChainId = crChainResult->chainId;
  // 链表下标供逐对象分组使用，不能用链号替代。
  auto crChainIdx = crChainResult->index;
  // 物理键加数据块前缀形成基础块号，其他块类型共用其键部分。
  auto blobId = blobKeyToChunkId(physicalKey);
  // 沿用本请求的稳定版本，后续控制块和数据分片据此关联。
  auto &newEtag = writeCtx.etag;

  // Only need meta + gc for write decision; skip data read.
  // 同批读取可见版本与在途写入记录，覆盖判断无需读旧数据正文。
  auto crResult = co_await readCR(context, crChainId, blobId, blob.key, kReadMeta | kReadGc);
  // 只有块确实缺失时才可按空状态处理，读取或解码异常直接返回。
  CO_RETURN_ON_ERROR(crResult);

  // Retry detection: check if a previous attempt already committed this blob.
  // newEtag is stable across transaction retries, so matching etag proves it's our own write.
  // 可见版本等于本次写入身份时，前次提交可能已成功但应答丢失。
  if (crResult->meta && crResult->meta->etag == newEtag) {
    // 取首次计算后缓存的原文 CRC32C，避免重试反复扫描数据。
    auto &checksum = writeCtx.ensureChecksum(blob.buffer.ptr(), blob.dataLength);
    // 只比对元数据中的 CRC32C 和原文字节数，幂等检查不回读正文或分片。
    if (crResult->meta->checksum == checksum.value && crResult->meta->length == blob.dataLength) {
      XLOGF(INFO,
            "writeImpl: blob key={} chain={} already committed with matching etag and checksum, skipping",
            blob.key,
            crChainId);
      // 直接交回已提交元数据，此时无法从当前版本恢复被覆盖的旧元数据。
      co_return KvWriteRsp{.meta = std::move(*crResult->meta), .overwrittenMeta = std::nullopt};
    }
    // etag matches but checksum doesn't — data corruption, cannot recover by retrying
    // 同一版本对应不同长度或校验和违反写入约定，记录异常供排查。
    XLOGF(DFATAL,
          "writeImpl: blob key={} chain={} etag={} matches but checksum mismatch (meta={}, data={})",
          blob.key,
          crChainId,
          newEtag,
          crResult->meta->checksum,
          checksum.value);
    // 返回校验错误，防止把不一致的数据当作幂等成功。
    co_return MAKE_ERROR_F(StorageClientCode::kChecksumMismatch,
                           "etag matches but checksum mismatch for blob key={} chain={}",
                           blob.key,
                           crChainId);
  }

  // 记录本轮检查时刻，供在途记录和已提交版本分别计算年龄。
  auto now = UtcClock::now();

  // Single point of truth for the CR/EC routing rule. Zero-length blobs always take the CR path
  // (writeEC rejects them, see its entry check); test dataLength == 0 explicitly so a
  // `direct_write_ec_threshold` of 0 cannot route them into writeEC.
  // 空对象固定走 CR，非空对象达到阈值就走 EC，包括恰好等于阈值的情况。
  const bool isWriteCr = blob.dataLength == 0 || blob.dataLength < config.direct_write_ec_threshold;

  // Overwrite decision for in-progress write (GcChunk exists)
  // 回收块可能只含旧片，也可能登记了自己或其他写者的在途分片。
  if (crResult->gcInfo) {
    // 借用本次读取的记录，后续分流时再将它移交给具体写路径。
    auto &gc = *crResult->gcInfo;
    // Detect preemption FIRST, before the active-writer / resume branching. A concurrent delete/GC or a
    // competing writer can take over our GcChunk (implicit promoted to implicitStarted, or our pending
    // group moved into removingGroups) while the GcChunk STILL has an active-writer suspect — namely the
    // preemptor's own in-progress write now sits in pendingGroups/implicit. In that state
    // hasActiveWriterSuspect() is true and writeInProgressBy(newEtag) is false, so without this up-front
    // check we'd wrongly fall into the takeover branch and re-attempt a write that was already preempted.
    // 自己的版本已转为可清理的隐式槽或待删组时，说明写入资格已被接管。
    if (gc.writePreempted(newEtag)) {
      // 返回事务永久错误，默认不再重跑已被接管的写入。
      co_return makeError(StorageClientCode::kTxnPermanentError,
                          "GcChunk preempted by concurrent delete/GC or competing write");
    }
    // 仅剩可清理分片时无需等待在途写保护期，后续写入会接续回收。
    if (!gc.hasActiveWriterSuspect()) {
      // GcChunk has no active writer: committed cleanup pending (implicit started and/or
      // explicit removingGroups). Safe to proceed with overwrite — no age check needed.
    // 在途标签不属于本次请求时按记录年龄判断能否接管，写者可能已经退出。
    } else if (!gc.writeInProgressBy(newEtag)) {
      // Taking over another writer's in-progress write. The small overwrite_in_progress_after window is
      // safe ONLY when this write CAS-overwrites every one of the victim's fragment chains (full coverage
      // ⇒ no orphan). Coverage is a per-chain property that depends on this write's
      // resolved chains, only known inside the write path:
      //   - writeCR writes a CR DataChunk + MetaChunk and NO EC fragments → it covers none of an
      //     in-progress EC write's chains → always conservative. Gate it here.
      //   - writeEC needs its resolved ecChains to judge coverage → its gate lives in writeEC.
      // CR 写不会替换任何 EC 分片，直接使用保守的抢占等待期。
      if (isWriteCr) {
        // 将当前时间与回收记录的时间戳换算为微秒后求差。
        int64_t age = now.toMicroseconds() - gc.timestamp.toMicroseconds();
        // 从表配置取得不覆盖原分片时的保护时长。
        auto threshold = config.preempt_inprogress_write_after;
        // 正值才启用等待限制，达到阈值即可继续尝试覆盖。
        if (threshold.count() > 0 && age < threshold.asUs().count()) {
          // 记录本轮因在途写过新而放弃的覆盖。
          num_overwrite_skipped.addSample(1, context.ioTagCache.opTagSet);
          // 写冲突默认不触发事务重试，调用方可在保护期后重新提交。
          co_return makeError(StorageClientCode::kWriteConflict, "in-progress blob too recent to overwrite");
        }
      }
    }
    // writeInProgressBy(newEtag): our own previous attempt's Step 1, resume the write.
  }

  // Overwrite decision for existing blob (MetaChunk exists)
  // 可见版本有独立的覆盖保护，即使回收记录允许接管也要再检查。
  if (crResult->meta) {
    // During rollback, allow immediate overwrite of committed per-blob data with an implicit version.
    // writeEC records the old fragments in GcChunk.removingGroups for garbage collection.
    // 回滚时覆盖显式 EC 版本可跳过已提交对象的保护期，新写仍按长度选择 CR 或隐式 EC。
    bool rollbackPerBlob = config.per_blob_ec_rollback && crResult->meta->isPerBlobEc();
    // 其他已提交对象按其创建时间判断能否覆盖。
    if (!rollbackPerBlob) {
      // 用元数据创建时间计算对象年龄，与在途记录的时间戳分开。
      int64_t age = now.toMicroseconds() - crResult->meta->createTime.toMicroseconds();
      // 取已提交版本专用的覆盖间隔。
      auto threshold = config.overwrite_existing_after;
      // 仅当限制启用且对象仍过新时拒绝覆盖。
      if (threshold.count() > 0 && age < threshold.asUs().count()) {
        // 将保留旧版本的请求计入跳过覆盖次数。
        num_overwrite_skipped.addSample(1, context.ioTagCache.opTagSet);
        // 对象过新返回 kBlobAlreadyExists，默认不重试，块级创建冲突 kChunkAlreadyExists 则会转成等待重试。
        co_return makeError(StorageClientCode::kBlobAlreadyExists, "existing blob too recent to overwrite");
      }
    }
  }

  // Decide write path based on data size (isWriteCr above). GcChunk cleanup is handled inside
  // writeCR/writeEC.
  // 仅已有可见元数据才算覆盖尝试，恢复在途写不一定有旧版本。
  if (crResult->meta) num_overwrite.addSample(1, context.ioTagCache.opTagSet);
  // 按前面统一计算的大小条件分流，保证保护期判定与实际写法一致。
  if (isWriteCr) {
    // 记录走同链写入的尝试数，包含空对象。
    num_write_cr.addSample(1, context.ioTagCache.opTagSet);
    // 等待数据、元数据和可选回收记录同批更新，直接转交该路径的结果。
    co_return co_await writeCR(context,
                               crChainId,
                               blobId,
                               blob,
                               newEtag,
                               // 仅对有效原文计算或复用整段校验和，作为数据和元数据的共同依据。
                               writeCtx.ensureChecksum(blob.buffer.ptr(), blob.dataLength),
                               // 移交旧元数据与回收状态，以便条件替换并登记遗留的 EC 分片。
                               std::move(crResult->meta),
                               std::move(crResult->gcInfo));
  } else {
    // 记录进入分片写入流程的尝试数。
    num_write_ec.addSample(1, context.ioTagCache.opTagSet);
    // 将 CR 链号和表内位置一并传入，供两种 EC 选组方式分别使用。
    co_return co_await writeEC(context,
                               crChainId,
                               crChainIdx,
                               blobId,
                               blob,
                               newEtag,
                               // 在编码补零之前取得整段校验和，避免把填充字节算入原文。
                               writeCtx.ensureChecksum(blob.buffer.ptr(), blob.dataLength),
                               // 传递可变上下文，使首次决策能在后续事务尝试中复用。
                               writeCtx,
                               // 移交旧状态，供构造在途记录并推断各目标链的预期版本。
                               std::move(crResult->meta),
                               std::move(crResult->gcInfo));
  }
}

// ============================================================================
// writeCR — small data write (DataChunk + MetaChunk)
// ============================================================================

// 通过一次同链原子更新发布小对象，并为被替换的 EC 分片保留清理依据。
CoTask<Result<KvWriteRsp>> KvCacheClient::writeCR(KvExecutionContextWrapper &context,
                                                  flat::ChainId chainId,
                                                  const ChunkId &blobId,
                                                  KvBlobUpdate &blob,
                                                  const ETag &newEtag,
                                                  const ChecksumInfo &dataChecksum,
                                                  std::optional<KvCacheBlobMeta> existingMeta,
                                                  std::optional<KvCacheGcInfo> existingGcInfo) {
  // 有父节点时只持久化其逻辑键，缺省用空串表示。
  auto parentKeyStr = blob.parentKey ? blob.parentKey->key : std::string();
  // 用原文长度、整段校验和、树位置和用户属性生成 CR 元数据。
  auto meta = KvCacheBlobMeta::createCR(blob.dataLength,
                                        dataChecksum.value,
                                        blob.key.root,
                                        blob.key.depth,
                                        parentKeyStr,
                                        blob.userAttrs);

  // The UpdateOp references this buffer, so it must outlive the batch — keep it in the function
  // scope even though the zero-length branch below does not use it.
  // 数据写操作借用这个包装对象的地址，需让它跨越整批异步等待。
  auto iobuffer = IOBuffer(blob.buffer);

  // Build multiUpdate batch
  // 按需收集数据、元数据和回收块操作，最终作为一个整体提交。
  std::vector<UpdateOp> updates;

  // DataChunk: unconditional write (the MetaChunk CAS/FailIfExists detects concurrency).
  // Zero-length blob: there is no DataChunk by design (a CR blob has a DataChunk
  // iff meta.length > 0), so instead of a put we unconditionally remove any DataChunk left behind by
  // a previous non-empty version of this blob. Removing a chunk that does not exist is a successful
  // no-op in the storage engine, so this is also correct for a fresh zero-length blob. The remove
  // rides in the same multiUpdate batch as the MetaChunk CAS/FailIfExists, so batch atomicity keeps
  // it from clobbering a concurrent writer that wins the MetaChunk race.
  // 空对象只保留元数据，覆盖非空旧版本时还需去掉原数据块。
  if (blob.dataLength == 0) {
    // 无条件删除同键数据块，缺失也可成功，版本竞争由同批元数据约束。
    updates.push_back(context.createRemoveUpdate(chainId, blobId, KvDataChunk, ""));
  } else {
    // 非空对象从缓冲区起点整块写入，块大小与有效字节数相同。
    updates.push_back(context.createPut(chainId,
                                        blobId,
                                        KvDataChunk,
                                        blob.dataLength,
                                        blob.dataLength,
                                        blob.buffer.ptr(),
                                        // 传入稳定的缓冲区地址，数据传输期间由本协程保留包装对象。
                                        &iobuffer,
                                        UpdateFlags{},
                                        "",
                                        // 数据块使用与新元数据相同的版本和原文校验和，便于读取时交叉核对。
                                        newEtag,
                                        dataChecksum));
  }

  // MetaChunk: CAS if existing, FailIfExists if new
  // 将新元数据序列化为内联更新，由这一项承担可见版本的并发检查。
  auto metaOp = context.createInlineWrite(chainId,
                                          blobId,
                                          KvMetaChunk,
                                          meta,
                                          // 旧版本存在时走条件替换，首次创建则要求元数据仍不存在。
                                          existingMeta ? UpdateFlags{} : UpdateFlags::FailIfExists,
                                          // 条件替换只接受刚读到的旧版本，防止并发写在读写之间插入。
                                          existingMeta ? existingMeta->etag : "",
                                          newEtag);
  // 元数据超过内联块上限等错误会在提交数据前返回。
  CO_RETURN_ON_ERROR(metaOp);
  // 把版本检查加入数据所在批次，二者只能一起生效。
  updates.push_back(std::move(*metaOp));

  // GcChunk handling: record old EC fragments for cleanup when converting EC→CR or taking over
  // an in-progress writeEC. The GcChunk's implicit part (implicitEtag/implicitStarted=true) covers mapping-based
  // fragments; explicit groups go into removingGroups.
  // Case 1: EC→CR conversion (existingMeta is EC). Implicit meta → implicit part; meta with explicit
  //         ec_groups → removingGroups. A coexisting GcChunk may carry residual removingGroups.
  // Case 2: overwriting an in-progress writeEC (no meta, existingGcInfo exists) — take over by
  //         promoting it (blocks the original writer via a new gcEtag).
  // 仅需要处理遗留分片时才保留提交后清理所需的回收记录。
  std::optional<KvCacheGcInfo> gcInfo;
  // 从 EC 切换到 CR 后，旧元数据引用的分片也要纳入回收。
  if (existingMeta && existingMeta->storageType == StorageType::EC) {
    // Coexistence is only diagnosed (logged) by readCR, never enforced; the real safety net is the
    // fragment-delete Meta-reference check (see KvCacheRead.cc).
    // 将旧隐式版本或显式组与既有清理项、待写组合并为可清理状态。
    gcInfo = KvCacheGcInfo::forCleanup(*existingMeta, existingGcInfo);
    // 已有回收块时要求版本匹配，否则防止并发创建被覆盖。
    auto flags = existingGcInfo ? UpdateFlags{} : UpdateFlags::FailIfExists;
    // 取旧回收块自身的版本作比较条件，与数据版本分别校验。
    ETag expectedGc = existingGcInfo ? existingGcInfo->gcEtag : ETag();
    // 构造带新回收版本的更新，让旧写者不能再按原登记提交。
    auto gcOp = context.createInlineWrite(chainId, blobId, KvGcChunk, *gcInfo, flags, expectedGc, gcInfo->gcEtag);
    // 合并后的记录过大时中止，避免发布丢失清理依据的 CR 版本。
    CO_RETURN_ON_ERROR(gcOp);
    // 将接管旧分片的操作加入发布批次。
    updates.push_back(std::move(*gcOp));
  // 即使没有旧 EC 元数据，也可能残留未完成写入或上次清理的记录。
  } else if (existingGcInfo) {
    // In-progress writeEC: take over by promoting (implicitStarted: false→true, pending→removing,
    // removing, new gcEtag). The new gcEtag fails the original writer's ownership check.
    // 把待写组移到待删列表并标记隐式槽可清理，同时换发回收版本。
    gcInfo = existingGcInfo->promotedForCleanup();
    // 只有旧回收版本仍匹配时才接管，避免覆盖并发清理或新登记。
    auto gcOp = context.createInlineWrite(chainId,
                                          blobId,
                                          KvGcChunk,
                                          *gcInfo,
                                          UpdateFlags{},
                                          existingGcInfo->gcEtag,
                                          gcInfo->gcEtag);
    // 接管记录构造失败时不发送前面已组装的数据更新。
    CO_RETURN_ON_ERROR(gcOp);
    // 要求回收资格的转换和新 CR 版本同步生效。
    updates.push_back(std::move(*gcOp));
  }

  // 服务端按块号顺序独占本批更新的块，客户端等同链批次完成后再检查回执。
  co_await context.multiUpdate({updates.begin(), updates.end()}, false, context.ioTagCache.writeCR);

  // 提取真正导致整批失败的状态，未确认提交时不得据此删除旧片。
  CO_RETURN_ON_ERROR(findBatchRootError({updates.begin(), updates.end()}));

  // Best-effort cleanup of old EC fragments (implicit + explicit groups) + GcChunk.
  // 只在已提交清理记录时尝试回收旧分片。
  if (gcInfo) {
    // 等待一次清理，失败或被抢占也不撤销已发布的 CR 版本。
    IGNORE_RESULT(co_await cleanupGcChunk(context, chainId, blobId, *gcInfo));  // best-effort
  }

  // 将写入时单独传递的块版本补回响应元数据。
  meta.etag = newEtag;
  // 同时交回新元数据和本轮读到的可选旧版本。
  co_return KvWriteRsp{.meta = std::move(meta), .overwrittenMeta = std::move(existingMeta)};
}

// ============================================================================
// writeEC helpers — independent steps extracted from writeEC for readability/testing
// ============================================================================

// 为一次 EC 写入选定布局和组描述，调用方将结果保留到整笔事务结束。
Result<KvCacheClient::EcWriteDecision> KvCacheClient::decideEcWrite(const ResolvedTableConfig &config,
                                                                    const KvBlobUpdate &blob,
                                                                    flat::ChainId chainId,
                                                                    uint32_t crChainIdx,
                                                                    uint32_t ecOffsetSeed) {
  // Two-level gate (shouldUsePerBlobEc): root — hash(root) < root_ratio (whole tree gated together)
  // when gating is active (root_ratio < 1); key — hash(key) < ratio. Both levels are deterministic
  // on their inputs, so the choice is stable across retries AND across overwrites of the same blob.
  // Testing-only escape hatch: random_mode_select flips the per-write choice at random (50%) so a
  // test can exercise the same blob bouncing between implicit and per-blob modes across overwrites.
  // 默认通过 CR 到 EC 的映射确定隐式组。
  bool usePerBlob = false;
  // 只有表配置了逐对象分组时才参与布局选择。
  if (config.per_blob_ec_group.has_value()) {
    // 随机模式按次二选一，常规模式则要求根和逻辑键的哈希比例都达标。
    usePerBlob = config.per_blob_ec_group->random_mode_select ? folly::Random::oneIn(2)
                                                              : shouldUsePerBlobEc(blob.key.key,
                                                                                   blob.key.root,
                                                                                   config.per_blob_ec_group->root_ratio,
                                                                                   config.per_blob_ec_group->key_ratio);
  }
  // Construct the chosen group only (chains are resolved per-attempt by the caller, since routing
  // may refresh between retries). Both branches yield a KvCacheEcGroup.
  // 显式组依据表配置、逻辑键和 CR 链下标分配，偏移由固定种子计算。
  auto groupResult = usePerBlob ? allocatePerBlobEcGroup(config, blob.key.key, crChainIdx, ecOffsetSeed)
                                // 隐式组使用链号查当前映射，空元数据表示按新写参数构造。
                                : buildImplicitEcGroup(chainId, /*meta=*/nullptr, ecOffsetSeed);
  // 分组失败时不切换到另一种布局，以免重试写到非预期位置。
  RETURN_ON_ERROR(groupResult);
  // 把模式与组一起返回，后续登记和提交都依赖相同选择。
  return EcWriteDecision{usePerBlob, std::move(*groupResult)};
}

// 在编码前按路由检查目标链，提前拒绝明显超过容错上限的写入或迁移。
Result<Void> KvCacheClient::checkEcChainsAvailable(KvExecutionContextWrapper &context,
                                                   const ECChainsView &ecChains,
                                                   flat::ChainId chainId,
                                                   const KvBlobKey &key) {
  // 使用本表允许的最大失败片数评估当前路由。
  const auto &config = context.config;
  // 取当前路由快照，在同一份目标状态上检查整组链。
  auto routing = txnClient_->getCurrentRoutingInfo();
  // 每条不可用链对应一个可能无法写入的分片。
  uint32_t unavailable = 0;
  // 另存不可用链号，以便错误返回时指出具体位置。
  std::vector<std::string> unavailableChains;
  // 遍历目标组全部链，数据片与校验片使用同一判断。
  for (size_t i = 0; i < ecChains.size(); i++) {
    // 通过已轮转的视图取得当前分片对应的链号。
    auto ec = ecChains[i];
    // 链不存在或所有目标都不处于服务状态时视为不可用。
    if (!hf3fs::storage::client::blob::chainAvailable(*routing->raw(), ec)) {
      // 累计不可用片数，稍后统一与表级上限比较。
      unavailable++;
      // 保存该链的可打印标识，便于和路由信息核对。
      unavailableChains.push_back(fmt::format("{}", ec));
    }
  }
  // 等于容忍上限仍允许尝试，只有严格超出才提前终止。
  if (unavailable > config.max_tolerated_failures) {
    // 按当前操作类型统计因链状态被拒的请求。
    num_chain_unavailable.addSample(1, context.ioTagCache.opTagSet);
    // 返回不可用链清单以及源 CR 链和对象键，便于定位受影响的写入。
    return MAKE_ERROR_F(StorageClientCode::kChainUnavailable,
                        "too many unavailable EC chains: {} > max_tolerated {}, unavailable=[{}], crChain={}, key={}",
                        unavailable,
                        config.max_tolerated_failures,
                        fmt::join(unavailableChains, ", "),
                        chainId,
                        key);
  }
  // 预检通过仅表示可以尝试，实际成功片数还要看写回执。
  return Void{};
}

// 判断本次写入能否覆盖其他在途写者的全部链，以选择接管等待期。
bool KvCacheClient::ecWriteCoversInProgressWriters(const KvCacheEcGroup &group,
                                                   const ECChainsView &ecChains,
                                                   flat::ChainId chainId,
                                                   uint32_t ecOffsetSeed,
                                                   bool usePerBlob,
                                                   const ETag &newEtag,
                                                   const KvCacheGcInfo &victim) {
  // 用目标链集合检查一个在途组，忽略不同组内的片号顺序。
  auto coveredByEcChains = [&](const auto &victimChains) {
    // 逐一验证被接管组可能已经写入的每条链。
    for (size_t i = 0; i < victimChains.size(); i++) {
      // 有一条链不会被替换就不能采用完全覆盖时的短等待期。
      if (!ecChains.contains(victimChains[i])) return false;
    }
    // 当前组的所有链都在新写范围内。
    return true;
  };
  // Victim's in-progress implicit write lives on the mapping chains. Whether our write covers them is a
  // per-chain question, NOT an implicit/per-blob category check: a per-blob group can resolve onto the
  // implicit mapping chains (e.g. expansion remap). sameEcGroup is the cheap "definitely covered"
  // shortcut; otherwise resolve the mapping chains and test coverage.
  // 旧写使用隐式映射而新写使用显式组时，需核实两者是否落在相同链上。
  if (victim.implicitWriteInProgress() && usePerBlob) {
    // 根据 CR 链号还原隐式组，种子只影响轮转而不改变链集合。
    auto impl = resolveImplicitWriteEcGroup(chainId, ecOffsetSeed);
    // 解析失败或存在未覆盖的隐式链时，不能采用完全覆盖的等待期。
    if (!impl || (!impl->group.sameEcGroup(group) && !coveredByEcChains(impl->chains))) {
      // 要求调用方使用保守的抢占等待期。
      return false;
    }
  }
  // Victim's in-progress per-blob groups (foreign pendingGroups) live on their own chains.
  // 继续检查回收记录中尚未转入清理的显式组。
  for (const auto &g : victim.pendingGroups) {
    // 本次写入自己的待写组用于续写，不属于需要接管的其他写者。
    if (g.etag == newEtag) continue;     // our own resume group, not a victim
    // 表、版本、片数和组号相同即可确认使用同一段链。
    if (g.sameEcGroup(group)) continue;  // same physical chain batch → fully covered, skip resolve
    // 组描述不同仍可能跨表复用链，需按旧组实际位置判断。
    auto gChains = resolveEcGroupChains(g);
    // 解析失败和存在未覆盖旧链都不能通过快速接管检查。
    if (!gChains || !coveredByEcChains(*gChains)) {
      // 任一外部待写组有缺口，就对整笔写入采用保守等待期。
      return false;
    }
  }
  // 所有需接管的在途组都通过覆盖检查，可使用完全覆盖的时间阈值。
  return true;
}

// 按目标分片顺序推断各链当前可能保存的版本，为首轮条件写准备比较值。
std::vector<ETag> KvCacheClient::buildEcExpectedTags(const ECChainsView &ecChains,
                                                     const KvCacheEcGroup &group,
                                                     flat::ChainId chainId,
                                                     uint32_t ecOffsetSeed,
                                                     const std::optional<KvCacheBlobMeta> &existingMeta,
                                                     const std::optional<KvCacheGcInfo> &existingGcInfo) {
  // 每条目标链先留空，找不到旧版本依据时只允许创建。
  std::vector<ETag> expectedTags(ecChains.size());  // default empty → fresh chain → FailIfExists
  // 把一组旧链的版本填到相交的目标位置，是否替换已有推断由来源优先级决定。
  auto assign = [&](const auto &chains, const ETag &etag, bool overwrite) {
    // 空版本不能提供比较依据，也不应抹去先前推断。
    if (etag.empty()) return;
    // 遍历这条旧版本记录覆盖的物理链。
    for (size_t j = 0; j < chains.size(); j++) {
      // 取旧链号作为匹配依据，旧片序号可能与目标片序号不同。
      auto c = chains[j];
      // 扫描新组的各个位置，兼容部分重叠和不同轮转偏移。
      for (size_t i = 0; i < ecChains.size(); i++) {
        // 仅在链号相同且允许覆盖或尚无推断时填入旧版本。
        if (ecChains[i] == c && (overwrite || expectedTags[i].empty())) expectedTags[i] = etag;
      }
    }
  };
  // Assign an old explicit group's etag onto our target chains it occupies. Fast path: a group in the
  // SAME chain batch as our write group (sameEcGroup: same table/ver/k/m/groupId) resolves to exactly
  // our ecChains — assign to all of them without re-resolving. sameEcGroup has no false positive (same
  // batch ⇒ same physical chains); a false negative (different table that still overlaps) falls through to
  // the precise resolve, which catches the partial/full overlap.
  // 对显式组先尝试按组描述匹配，省去相同链段的重复路由解析。
  auto assignGroup = [&](const KvCacheEcGroup &g, const ETag &etag, bool overwrite) {
    // 缺少旧组版本时维持各链已有的条件。
    if (etag.empty()) return;
    // 同一链段即使轮转不同也覆盖全部目标位置。
    if (g.sameEcGroup(group)) {
      // 给所有目标片应用同一个候选版本。
      for (auto &t : expectedTags) {
        // 低优先级候选只补空位，已提交版本可以替换先前推断。
        if (overwrite || t.empty()) t = etag;
      }
    // 不同组尝试还原链集合，解析失败则沿用已有推断。
    } else if (auto ch = resolveEcGroupChains(g)) {
      // 仅把该组版本填入两组确实共用的链。
      assign(*ch, etag, overwrite);
    }
  };
  // Residual / in-progress sets (lower priority — may be partially written or already partly cleaned).
  // 先处理回收块记录的候选版本，这些分片可能只写入或清理了一部分。
  if (existingGcInfo) {
    // 隐式槽只记录版本，需另查映射才能确定对应链。
    if (existingGcInfo->implicitExists()) {
      // 用当前 CR 链和偏移种子还原隐式目标链集合。
      auto implicitChains = resolveImplicitWriteEcGroup(chainId, ecOffsetSeed);
      // 映射可用时填入隐式版本，否则留给其他来源或首轮回执判断。
      if (implicitChains) assign(implicitChains->chains, existingGcInfo->implicitEtag, /*overwrite=*/false);
    }
    // 待删组的旧版本只补尚无候选的链。
    for (const auto &g : existingGcInfo->removingGroups) assignGroup(g, g.etag, /*overwrite=*/false);
    // 待写组最后补空位，续写时可能由此得到自己的新版本。
    for (const auto &g : existingGcInfo->pendingGroups) assignGroup(g, g.etag, /*overwrite=*/false);
  }
  // Committed live version occupies its own chains for certain → highest priority.
  // 可见 EC 版本的链优先于回收记录，CR 正文不提供分片版本。
  if (existingMeta && existingMeta->storageType == StorageType::EC) {
    // 显式组为空表示读端依赖隐式映射。
    if (existingMeta->ec_groups.empty()) {
      // 结合旧元数据中的片数和偏移恢复可见组，解析不成则保留较低优先级推断。
      if (auto implicitResolved = resolveReadEcGroup(chainId, *existingMeta))
        // 用可见版本替换相交链上来自回收块的候选值。
        assign(implicitResolved->chains, existingMeta->etag, /*overwrite=*/true);
    } else {
      // 对每个已提交显式组应用元数据版本，覆盖其占用链上的旧推断。
      for (const auto &g : existingMeta->toGcEcGroups()) assignGroup(g, existingMeta->etag, /*overwrite=*/true);
    }
  }
  // 返回与新组片序一一对应的比较值，实际不符时由写回执校正。
  return expectedTags;
}

// ============================================================================
// writeEC — unified large data write (both new and overwrite)
// ============================================================================

// 先登记在途写并撤下旧版本，再写分片，最后通过回收版本校验发布新元数据。
CoTask<Result<KvWriteRsp>> KvCacheClient::writeEC(KvExecutionContextWrapper &context,
                                                  flat::ChainId chainId,
                                                  uint32_t crChainIdx,
                                                  const ChunkId &blobId,
                                                  KvBlobUpdate &blob,
                                                  const ETag &newEtag,
                                                  const ChecksumInfo &dataChecksum,
                                                  BlobWriteCtx &writeCtx,
                                                  std::optional<KvCacheBlobMeta> existingMeta,
                                                  std::optional<KvCacheGcInfo> existingGcInfo) {
  // 本次尝试按同一份表配置检查可用性和抢占时间。
  const auto &config = context.config;
  // 入口要求基础块号带缓存数据块前缀，后面才能派生其他块号。
  XLOGF_IF(FATAL, !isKvBlobId(blobId), "BUG: not a kv blob id");
  // writeImpl always sends zero-length blobs to writeCR. Guard that invariant here as well.
  // EC 编码至少需要完整的非空原文，校验片所需的额外空间在编码时检查。
  if (!blob.buffer || blob.dataLength == 0 || blob.buffer.size() < blob.dataLength) {
    // 输入无效时在改变可见版本之前返回参数错误。
    co_return makeError(StorageClientCode::kInvalidArg,
                        "EC write requires valid non-empty data with sufficient buffer");
  }

  // Decide per-blob vs implicit and the EC group ONCE, then persist in writeCtx so retries reuse
  // the exact same decision (deterministic on the key, so also stable across overwrites). The group
  // is cached too — its random ecGroupId/ecOffset MUST NOT drift across retries, or a retry would
  // write to different chains and orphan a prior attempt's fragments. See decideEcWrite.
  // 选组成功后才缓存决策，选组本身失败时下次尝试仍需重新计算。
  if (!writeCtx.ecDecision) {
    // 用当前键、链号、表内位置和稳定种子计算布局与轮转偏移。
    auto decision = decideEcWrite(config, blob, chainId, crChainIdx, writeCtx.ecOffsetSeed);
    // 选组失败不建立在途记录，也不撤下旧元数据。
    CO_RETURN_ON_ERROR(decision);
    // 保存完整决策，保证即使启用随机选择也能在原组续写。
    writeCtx.ecDecision = std::move(*decision);
  }
  // 布局模式决定在途身份放在隐式槽还是待写组中。
  bool usePerBlob = writeCtx.ecDecision->usePerBlob;
  // 保持对已选组的引用，供编码、覆盖检查和最终发布共用。
  const auto &group = writeCtx.ecDecision->group;
  // Recompute chains from the persisted group (routing may have refreshed between attempts).
  // 每轮按跨重试保存的组描述查询当前路由中的指定表版本。
  auto ecChainsResult = resolveEcGroupChains(group);
  // 找不到对应链段时不改用其他组，避免把同一版本散写到不同位置。
  CO_RETURN_ON_ERROR(ecChainsResult);
  // 链视图保留路由快照，按编码后的片号映射实际写入链。
  auto &ecChains = *ecChainsResult;
  // 从已选组提取算法、数据片数与校验片数。
  auto encodingArgs = group.encodingArgs();
  // 记下组内轮转量，提交后读端需要重现相同的片序。
  auto ecOffset = group.ecOffset;

  // Fail-fast: check EC chain availability before doing any work.
  // 在隐藏旧版本前排除不可用链数已经超限的情况。
  CO_RETURN_ON_ERROR(checkEcChainsAvailable(context, ecChains, chainId, blob.key));

  // Meta(EC) + GcChunk same-chain coexistence is only diagnosed (logged) by readCR, never enforced;
  // the real safety net is the fragment-delete Meta-reference check.

  // Takeover gate: when overwriting another writer's in-progress write (not our own
  // resume), the small overwrite_in_progress_after window is safe only if THIS write's chains fully
  // cover every fragment chain of the victim's in-progress write — each victim fragment is then
  // CAS-overwritten in place, leaving no orphan. Partial / zero coverage requires the conservative
  // preempt_inprogress_write_after window. Coverage is judged per-chain against the now-resolved ecChains.
  // 仅当回收记录含疑似活动写者且不符合本次续写身份时检查接管保护期。
  if (existingGcInfo && existingGcInfo->hasActiveWriterSuspect() &&
      !existingGcInfo->writeInProgressBy(newEtag, usePerBlob, &group)) {
    // 新旧均为隐式写时沿用同一映射，涉及显式组时再按组描述或实际链检查覆盖。
    bool fullyCovers = ecWriteCoversInProgressWriters(group,
                                                      ecChains,
                                                      chainId,
                                                      writeCtx.ecOffsetSeed,
                                                      usePerBlob,
                                                      newEtag,
                                                      *existingGcInfo);
    // 完全覆盖时采用覆盖等待期，否则采用可能遗留旧片时的抢占等待期。
    auto threshold = fullyCovers ? config.overwrite_in_progress_after : config.preempt_inprogress_write_after;
    // 以回收记录时间为起点计算已过去的微秒数。
    int64_t age = UtcClock::now().toMicroseconds() - existingGcInfo->timestamp.toMicroseconds();
    // 等待期为正且尚未届满时保留其他写者的在途记录。
    if (threshold.count() > 0 && age < threshold.asUs().count()) {
      // 统计因保护期未结束而跳过的 EC 覆盖。
      num_overwrite_skipped.addSample(1, context.ioTagCache.opTagSet);
      // 返回默认不重试的写冲突，本轮尚未修改旧写者的回收块。
      co_return makeError(StorageClientCode::kWriteConflict, "in-progress blob too recent to overwrite");
    }
  }

  // Step 1: Atomic operation — delete existing chunks + create GcChunk (skipped on resume).
  // Resume case: our own previous Step 1 already built & persisted this GcChunk (implicit
  // implicitEtag==newEtag, or per-blob pendingGroup tagged newEtag) and removed MetaChunk/DataChunk.
  // Reuse that GcChunk as-is and skip Step 1 — rebuilding via forEcWriteInProgress would only re-derive
  // the same thing from our own residual. Asserting our exact shape (usePerBlob + group) makes a
  // wrong-shape match an impossible-state DFATAL → resumeWrite=false → fresh write (etag uniqueness).
  // 再按版本、布局和显式组身份识别续写，避免重复执行撤下旧版本的原子批。
  bool resumeWrite = existingGcInfo && existingGcInfo->writeInProgressBy(newEtag, usePerBlob, &group);
  // 保存本次有权提交的回收记录，片写复查和最终提交都要使用其版本。
  KvCacheGcInfo gcInfo;
  // 前次已完成登记时跳过创建，避免与自己的回收块冲突。
  if (resumeWrite) {
    XLOGF(DBG,
          "writeEC: resuming previous attempt for blob key={} chain={}, reusing gcEtag={}",
          blob.key,
          chainId,
          existingGcInfo->gcEtag);
    // 沿用原回收版本和待删组，不重新生成时间戳或写入身份。
    gcInfo = *existingGcInfo;
  } else {
    // The GcChunk records both the in-progress new write (crash recovery / writer identity) and every
    // old fragment set to clean — see KvCacheGcInfo::forEcWriteInProgress.
    // 将新写凭据和旧片清单合并，隐式写占用隐式槽，显式写进入待写组。
    gcInfo = KvCacheGcInfo::forEcWriteInProgress(newEtag, group, usePerBlob, existingMeta, existingGcInfo);

    // forEcWriteInProgress only dropped old groups that share the new group's chain-batch tuple. Also
    // drop any old group whose RESOLVED chains are fully covered by this write's chains (ecChains) —
    // this catches cross-chain-table overlap (the common expansion case: a new chain table that still
    // maps a blob to the same chains), which the tuple check cannot see. Best-effort; correctness
    // rests on the GC Meta-reference check.
    // 再按实际链集合剔除跨表但完全覆盖的旧组，部分覆盖仍保留清理记录。
    pruneFullyCoveredGroups(gcInfo.removingGroups, ecChains, [this](const KvCacheEcGroup &g) {
      // 以旧组自身的链表版本和组号解析其物理链段。
      return resolveEcGroupChains(g);
    });

    // 将撤下旧数据、约束元数据和登记新写组装为同链原子批。
    std::vector<UpdateOp> updates;

    // Delete DataChunk if CR→EC conversion. A zero-length CR blob has no DataChunk, but removing a
    // non-existent chunk is a successful no-op, so no length check is needed here.
    // 只有从 CR 转换时才可能遗留独立的数据块。
    if (existingMeta && existingMeta->storageType == StorageType::CR) {
      // 删除旧正文，原对象为空时缺失的数据块也允许删除。
      updates.push_back(context.createRemoveUpdate(chainId, blobId, KvDataChunk, ""));
    }

    // Delete MetaChunk if exists (CAS with old etag);
    // otherwise check it hasn't appeared (transaction conflict detection).
    // 依据前面是否读到可见版本选择相应的并发条件。
    if (existingMeta) {
      // 按旧版本删除元数据，防止撤下读后才发布的并发版本。
      updates.push_back(context.createRemoveUpdate(chainId, blobId, KvMetaChunk, existingMeta->etag));
    } else {
      // 若其他写者已抢先发布，缺失检查会让整个登记批失败。
      updates.push_back(context.createCheckNotExists(chainId, blobId, KvMetaChunk));
    }

    // GcChunk: CAS-update existing or FailIfExists create new
    // 根据回收块是否存在选择接管旧登记或首次创建。
    if (existingGcInfo) {
      // 以旧回收版本为条件写入新记录，使已被接管的写者无法再据旧版本提交。
      auto gcOp = context.createInlineWrite(chainId,
                                            blobId,
                                            KvGcChunk,
                                            gcInfo,
                                            UpdateFlags{},
                                            existingGcInfo->gcEtag,
                                            gcInfo.gcEtag);
      // 构造失败时尚未下发删除操作，旧版本不受本批影响。
      CO_RETURN_ON_ERROR(gcOp);
      // 将回收版本检查与前面的元数据条件绑定。
      updates.push_back(std::move(*gcOp));
    } else {
      // 首次登记要求回收块仍不存在，避免覆盖并发写者刚建的记录。
      auto gcOp =
          context.createInlineWrite(chainId, blobId, KvGcChunk, gcInfo, UpdateFlags::FailIfExists, "", gcInfo.gcEtag);
      // 在途记录过大等错误会阻止整批发送。
      CO_RETURN_ON_ERROR(gcOp);
      // 只有新登记可创建时才允许同时撤下旧版本。
      updates.push_back(std::move(*gcOp));
    }

    // 等待 CR 链原子批完成，服务端块锁不跨越后续写片阶段，提交时仍需核对回收版本。
    co_await context.multiUpdate({updates.begin(), updates.end()}, false, context.ioTagCache.writeEC_start);

    // 批中任一条件失败都不能继续写片，版本类冲突可触发整笔事务重试。
    CO_RETURN_ON_ERROR(findBatchRootError({updates.begin(), updates.end()}));
  }
  // At this point blob is invisible (MetaChunk deleted or never existed)

  // Step 2: EC encode
  // 登记成功后才检查编码空间，覆盖写到这里时已撤下旧元数据。
  auto fragments = ecEncode(blob.dataLength, encodingArgs, blob.buffer);
  // 编码失败不会自动恢复旧元数据，已登记的在途状态留给续写或回收。
  CO_RETURN_ON_ERROR(fragments);

  // Step 3: Write EC fragments (with retry logic).
  // expectedTags is PER-CHAIN: each target chain's best guess of the etag currently on
  // it, which differs across chains — an old implicit version, an old per-blob group, a crashed writer's
  // residual, our own resume's newEtag, or empty. It is NOT a per-blob / implicit category choice.
  // Non-empty → TagMatchOrCreate (CAS if present, create if empty); empty → FailIfExists. Built from the
  // known old/in-progress fragment sets; a chain whose actual etag differs is corrected per-chain in round 2.
  // 依据本轮读到的旧状态为各条目标链推断首轮比较版本。
  std::vector<ETag> expectedTags =
      buildEcExpectedTags(ecChains, group, chainId, writeCtx.ecOffsetSeed, existingMeta, existingGcInfo);
  // 移交分片和逐链预期版本，等待补写与容错判断完成再决定是否发布。
  auto writeResult = co_await writeECFragments(context,
                                               chainId,
                                               blobId,
                                               newEtag,
                                               std::move(*fragments),
                                               ecChains,
                                               std::move(expectedTags),
                                               // 传入本次登记的回收版本，发生分片冲突时用它识别并发接管。
                                               gcInfo.gcEtag,
                                               blob.key);
  // 分片失败超限或失去写入资格时不发布元数据。
  CO_RETURN_ON_ERROR(writeResult);

  // Step 4: Atomic commit — write MetaChunk + delete GcChunk
  {
    // 将可选父键转为持久化的逻辑键字符串，没有父节点时留空。
    auto parentKeyStr = blob.parentKey ? blob.parentKey->key : std::string();
    // 记录原文长度和整段校验和，附上编码参数、树位置、用户属性与轮转量。
    auto meta = KvCacheBlobMeta::createEC(blob.dataLength,
                                          dataChecksum.value,
                                          encodingArgs,
                                          blob.key.root,
                                          blob.key.depth,
                                          parentKeyStr,
                                          blob.userAttrs,
                                          ecOffset);
    // 只有逐对象模式需要把具体链组写进元数据。
    if (usePerBlob) {
      // Leave the committed group's etag empty: a fragment's etag equals its MetaChunk's etag, so the
      // read path falls back to meta.etag (see resolveReadEcGroup). The per-group etag is reserved for
      // a future blob whose groups diverge from meta.etag.
      // 发布本次选定的单个组，组内版本为空时读路径使用元数据版本。
      meta.ec_groups = {group};
    }

    // 提交批同时约束元数据仍为空以及回收记录仍属本次写入。
    std::vector<UpdateOp> updates;
    // 仅允许新建元数据，不能替换分片写入期间其他事务发布的版本。
    auto metaOp = context.createInlineWrite(chainId, blobId, KvMetaChunk, meta, UpdateFlags::FailIfExists, "", newEtag);
    // 元数据无法内联写入时保留在途登记，不能只删除回收块。
    CO_RETURN_ON_ERROR(metaOp);
    // 将新版本的发布操作放入待提交批次。
    updates.push_back(std::move(*metaOp));

    // Build the post-commit residual: the new group is now live (committed into meta.ec_groups), so
    // its tracking is dropped; only the OLD fragments to clean remain (see toEcWriteResidual).
    // 从在途记录去掉即将可见的新组，只留下仍需回收的旧片。
    KvCacheGcInfo residual = gcInfo.toEcWriteResidual(usePerBlob);

    // 仅在提交后还需清理时保存残留记录和它的新版本。
    std::optional<KvCacheGcInfo> residualForCleanup;
    // 没有旧组或隐式旧片需要清理时无需保留回收块。
    if (residual.isFullyCleaned()) {
      // Nothing else to clean — delete the GcChunk.
      // 按在途回收版本删除登记，若已被接管则新元数据也不能发布。
      updates.push_back(context.createRemoveUpdate(chainId, blobId, KvGcChunk, gcInfo.gcEtag));
    } else {
      // Old fragments (implicit E_old and/or explicit groups) still need deletion. Keep a residual
      // GcChunk; it has no active writer so it coexists with Meta(EC) (relaxed invariant).
      // 仍有旧片时用在途版本作条件，将回收块替换为不含活动写者的清理记录。
      auto residualOp =
          context
              .createInlineWrite(chainId, blobId, KvGcChunk, residual, UpdateFlags{}, gcInfo.gcEtag, residual.gcEtag);
      // 残留记录无法写入时不单独发布新版本。
      CO_RETURN_ON_ERROR(residualOp);
      // 把清理责任的转移与新版本发布合并提交。
      updates.push_back(std::move(*residualOp));
      // 保存与提交内容一致的残留记录，供成功后按版本清理。
      residualForCleanup = std::move(residual);
    }

    // 等待原子批回执，只有新元数据与回收块变更一起成功才完成发布。
    co_await context.multiUpdate({updates.begin(), updates.end()}, false, context.ioTagCache.writeEC_commit);
    // 检查所有操作，避免把回收块版本冲突误判为提交成功。
    CO_RETURN_ON_ERROR(findBatchRootError({updates.begin(), updates.end()}));

    // 将存储层写入的版本号填入返回给调用方的元数据。
    meta.etag = newEtag;

    // 仅当提交批保留了旧片清单时才等待内联清理。
    if (residualForCleanup) {
      // Best-effort: try to clean old explicit groups inline. If successful, the residual
      // GcChunk is removed immediately (no async GC needed); if it fails, the GcChunk stays
      // and will be picked up by the next GC scan.
      // 清理报错或被接管都不改变写入结果，留下的回收块仍可由 GC 扫描。
      IGNORE_RESULT(co_await cleanupGcChunk(context, chainId, blobId, *residualForCleanup));
    }

    // 返回新版本及本轮看到的旧版本，续写时旧元数据可能已在前一轮撤下。
    co_return KvWriteRsp{.meta = std::move(meta), .overwrittenMeta = std::move(existingMeta)};
  }
}

// ============================================================================
// writeECFragments — write EC fragments to EC chains with retry logic
// ============================================================================

// 为普通 EC 写和迁移逐链写片，识别重复成功并在仍有写入资格时补写版本冲突的片。
CoTryTask<void> KvCacheClient::writeECFragments(KvExecutionContextWrapper &context,
                                                flat::ChainId crChainId,
                                                const ChunkId &blobId,
                                                const ETag &desiredTag,
                                                std::vector<std::pair<net::RDMABuf, ChecksumInfo>> fragments,
                                                const ECChainsView &ecChains,
                                                std::vector<ETag> expectedTags,
                                                const ETag &ownGcEtag,
                                                const KvBlobKey &blobKey) {
  // 两轮写入共用同一张表的失败片数上限。
  const auto &config = context.config;
  // 校验传入的是缓存基础块号，随后才替换为分片前缀。
  XLOGF_IF(FATAL, !isKvBlobId(blobId), "BUG: not a kv blob id");

  // 每个编码片必须恰好有一个目标链位置，数量不同会导致按下标错写。
  XLOGF_IF(FATAL,
           ecChains.size() != fragments.size(),
           "BUG: ecChains.size={} != fragments.size={}",
           ecChains.size(),
           fragments.size());
  // 预期版本向量可以整体省略，提供时则必须覆盖每个目标位置。
  XLOGF_IF(FATAL,
           !expectedTags.empty() && expectedTags.size() != ecChains.size(),
           "BUG: expectedTags.size={} != ecChains.size={}",
           expectedTags.size(),
           ecChains.size());

  // IMPORTANT: all IOBuffers must be fully allocated before creating UpdateOps
  // that reference them.
  // 两轮更新都会借用缓冲区对象的地址，统一在外层协程保存。
  std::vector<IOBuffer> iobuffers;
  // 预留所有分片的位置，避免容器扩容造成地址变化。
  iobuffers.reserve(fragments.size());
  // 按编码顺序遍历数据片和校验片，保持与链视图的下标一致。
  for (auto &[rdmabuf, checksum] : fragments) {
    // 包装对应的 RDMA 子区间，后续补写仍引用同一段数据。
    iobuffers.emplace_back(rdmabuf);
  }

  // 编码后各片等长，取第一片包含补齐字节的实际写入长度。
  auto fragmentLen = (uint32_t)fragments[0].first.size();
  // 分配规格取不小于片长的二次幂且至少为 512 KiB，实际传输仍按片长。
  auto chunkSize = std::max(512u << 10, folly::nextPowTwo(fragmentLen));

  // Per-fragment state for retry logic
  // 每个原始片号保存自己的比较版本和逻辑结果，跨越首轮操作对象的生命周期。
  struct FragmentWriteState {
    // 首轮来自旧状态推断，冲突后改成服务端实际返回的版本。
    ETag currentExpectedTag;
    // 默认按成功处理，只有需要补写或计入失败的回执才改写分类。
    FragWriteResult result = FragWriteResult::kSuccess;
  };
  // 状态表按完整片数分配，第二轮只选其中一部分。
  std::vector<FragmentWriteState> states(fragments.size());
  // 为每片初始化首轮并发条件，后续各片独立修正。
  for (size_t i = 0; i < fragments.size(); i++) {
    // 迁移省略整张版本表时所有片都按仅创建处理，否则取本片候选值。
    states[i].currentExpectedTag = expectedTags.empty() ? ETag() : expectedTags[i];
  }
  // 按逻辑结果统计片数，避免把已写成目标版本的冲突回执误算为失败。
  auto countByResult = [&](FragWriteResult r) -> uint32_t {
    // 每次统计从零开始，不沿用前一次汇总。
    uint32_t n = 0;
    // 检查全体分片状态，包含不参与第二轮的片。
    for (auto &s : states) {
      // 仅累加调用方指定的结果类别。
      if (s.result == r) n++;
    }
    // 返回该类片数供失败上限判断使用。
    return n;
  };

  // Round 1: write all fragments
  // 同一对象的分片共用块号，由不同链号区分存放位置。
  auto ecChunkId = getKvChunkId(blobId, KvECFragmentChunk);
  {
    // 首轮为全部分片保存操作和独立回执。
    std::vector<UpdateOp> writes;
    // 首轮为每片追加一个操作，回执下标就是原始片号。
    writes.reserve(fragments.size());
    // 逐片将缓冲区、版本条件和轮转后的物理链配对。
    for (size_t idx = 0; idx < ecChains.size(); idx++) {
      // 从链视图取得当前片实际落到的链号。
      auto ecChain = ecChains[idx];
      // 未知旧版本时只许新建，已知时要求匹配旧版本或在块缺失时创建。
      auto flags = states[idx].currentExpectedTag.empty() ? UpdateFlags::FailIfExists : UpdateFlags::TagMatchOrCreate;
      // 构造整片写入，实际字节长度和块分配规格分别传入。
      writes.push_back(context.createPut(ecChain,
                                         ecChunkId,
                                         fragmentLen,
                                         chunkSize,
                                         fragments[idx].first.ptr(),
                                         // 借用与该片数据指针对应的缓冲区包装，保留到异步写完成。
                                         &iobuffers[idx],
                                         flags,
                                         // 预期版本约束当前链，目标版本则由同一对象的所有分片共用。
                                         states[idx].currentExpectedTag,
                                         desiredTag,
                                         // 使用编码时对整片计算的校验和，包含末尾填充。
                                         fragments[idx].second));
    }

    // 各链独立写入，链不可用时快速失败，队列模式下收集协程等本轮操作完成后才用 Baton 唤醒等待者。
    co_await context.batchUpdate({writes.begin(), writes.end()}, true, context.ioTagCache.writeEC_frags);

    // Analyze failures for retry.
    // Some IO errors are logically successful (etagMatch, alreadyExistsOurs),
    // so we track nonRetryableFailures separately instead of relying on writes[idx].status().
    // 只有遇到需换版本再写的片才进行回收块归属复查。
    bool hasRetryable = false;
    // 将原始片号和实际链号配对，便于定位两种版本冲突。
    auto fragLabel = [&](size_t idx) { return fmt::format("{}@{}", idx, ecChains[idx]); };
    // 汇总条件写遇到其他版本、需要补写的片。
    std::vector<std::string> etagMismatchFrags;
    // 汇总条件虽不匹配但已是目标版本的片。
    std::vector<std::string> etagMatchFrags;
    // 记录仅创建失败却已由本次请求写好的片。
    std::vector<std::string> alreadyExistsOursFrags;
    // 记录仅创建时发现其他版本的片，后面改用条件替换。
    std::vector<std::string> alreadyExistsStaleFrags;

    // 按输入片号核对所有回执，不能凭一次批量调用推断全部成功。
    for (size_t idx = 0; idx < ecChains.size(); idx++) {
      // 取对应链号，异常回执需要同时定位片号和链。
      auto ecChain = ecChains[idx];
      // 引用本片写操作，从其结果中读取服务端版本。
      auto &write = writes[idx];
      // 正常成功的片沿用初始成功分类。
      if (write.success()) {
        // 跳过冲突分析，避免把正常回执加入补写列表。
        continue;  // success
      }

      // 对失败回执按状态码区分版本冲突、已存在和其他错误。
      auto code = write.statusCode();
      // kChunkNotFound/kUpdateChunkNotFound should never occur on the CAS path: non-empty expectedTag
      // uses TagMatchOrCreate, which creates the chunk if it doesn't exist. checkUpdateResult also asserts this.
      // 非空预期使用允许缺块创建的标志，此时返回缺块违反存储接口约定。
      XLOGF_IF(FATAL,
               (code == StorageClientCode::kChunkNotFound || code == StorageClientCode::kUpdateChunkNotFound) &&
                   !states[idx].currentExpectedTag.empty(),
               "BUG: EC fragment {}@{} returned ChunkNotFound despite TagMatchOrCreate, key={}",
               idx,
               ecChain,
               blobKey);
      // 比较版本落空时需进一步区分先前已写成功与确实存在异版数据。
      if (code == StorageClientCode::kChunkETagMismatch) {
        // ETag mismatch — check if the chunk on server already has our desiredTag.
        // This means our previous write succeeded but the response was lost.
        // 服务端已持有目标版本时，本片无须再传一次。
        if (write.result.etag == desiredTag) {
          // 仅记入幂等命中清单，逻辑状态继续保持成功。
          etagMatchFrags.push_back(fragLabel(idx));
        } else {
          // Stale fragment from a previous write (e.g., prior writeEC tolerated some fragment failures,
          // so those fragments kept the old etag while MetaChunk advanced to a new one).
          // Use the server-returned etag for CAS in Round 2 to overwrite the stale fragment.
          // 记录实际版本与预期、目标均不相同的片。
          etagMismatchFrags.push_back(fragLabel(idx));
          // 用服务端刚返回的实际版本替换首轮推断，防止无条件覆盖后续更新。
          states[idx].currentExpectedTag = write.result.etag;
          // 将该片列为第二轮条件写的候选。
          states[idx].result = FragWriteResult::kRetryable;
          // 标记整批需要在补写前复查当前写入资格。
          hasRetryable = true;
        }
      // 仅创建被拒说明目标块已存在，需核对它属于哪次写入。
      } else if (code == StorageClientCode::kChunkAlreadyExists) {
        // FailIfExists failed — chunk already exists. Server always returns etag+checksum on kChunkAlreadyExists.
        // 取引擎返回的现有块版本，作为幂等判断或补写依据。
        auto serverEtag = write.result.etag;
        // 已存在却没有版本时无法安全做比较更新，属于异常回执。
        XLOGF_IF(FATAL, serverEtag.empty(), "BUG: kChunkAlreadyExists but server returned empty etag, key={}", blobKey);
        // 命中本次版本可直接接受，迁移续写也通过此分支识别已完成片。
        if (serverEtag == desiredTag) {
          // Already written by us — no retry needed
          // 保持默认成功状态，只记录重复创建命中。
          alreadyExistsOursFrags.push_back(fragLabel(idx));
        } else {
          // Chunk exists but belongs to someone else (stale fragment from a previous blob version).
          // Use the server-returned etag for CAS in Round 2 to overwrite.
          // 保留意外占用目标链的片号，供批量诊断。
          alreadyExistsStaleFrags.push_back(fragLabel(idx));
          // 首轮没有预期值，下一轮改为只替换刚观察到的版本。
          states[idx].currentExpectedTag = serverEtag;
          // 将其他版本的已存在块纳入补写集合。
          states[idx].result = FragWriteResult::kRetryable;
          // 触发写入资格复查，不能只凭链上旧版本直接覆盖。
          hasRetryable = true;
        }
      } else {
        XLOGF(ERR, "Failed to write EC fragment {}@{}, key={}, error {}", idx, ecChain, blobKey, write.status());
        // 其他错误不在本函数内补写，最终按失败片数判断是否容忍。
        states[idx].result = FragWriteResult::kNonRetryable;
      }
    }

    // Emit batched summary log
    // 有任一类版本冲突才输出汇总，包含逻辑上已成功的情况。
    bool hasAnyResult = !etagMatchFrags.empty() || !etagMismatchFrags.empty() || !alreadyExistsOursFrags.empty() ||
                        !alreadyExistsStaleFrags.empty();
    XLOGF_IF(WARN,
             hasAnyResult,
             "EC fragment write results: key={}"
             "{}{}{}{}",
             blobKey,
             etagMatchFrags.empty() ? "" : fmt::format(", etagMatch(success)=[{}]", fmt::join(etagMatchFrags, ", ")),
             etagMismatchFrags.empty()
                 ? ""
                 : fmt::format(", etagMismatch(retry CAS)=[{}]", fmt::join(etagMismatchFrags, ", ")),
             alreadyExistsOursFrags.empty()
                 ? ""
                 : fmt::format(", alreadyExistsOurs(success)=[{}]", fmt::join(alreadyExistsOursFrags, ", ")),
             alreadyExistsStaleFrags.empty()
                 ? ""
                 : fmt::format(", alreadyExistsStale(retry CAS)=[{}]", fmt::join(alreadyExistsStaleFrags, ", ")));

    // 没有可修正的版本冲突时，无需再访问 CR 链或发送第二轮。
    if (!hasRetryable) {
      // No retryable failures; count non-retryable from fragment states
      // 仅统计未达到目标且本轮不能补写的片。
      auto nonRetryableFailures = countByResult(FragWriteResult::kNonRetryable);
      // 失败数严格超过容忍值才阻止发布，等于上限仍可继续。
      if (nonRetryableFailures > config.max_tolerated_failures) {
        // 返回服务端错误，普通写或迁移都不能据此提交新元数据。
        co_return MAKE_ERROR_F(StorageClientCode::kServerError,
                               "EC fragment write failures {} > max_tolerated {}",
                               nonRetryableFailures,
                               config.max_tolerated_failures);
      }
      // 存在失败但仍在允许范围内时记录降级写入。
      if (nonRetryableFailures > 0) {
        // 计入实际容忍的片数，排除版本已命中的重复写。
        num_tolerated_frag_failures.addSample(nonRetryableFailures, context.ioTagCache.opTagSet);
      }
      // 通知上层可进入提交阶段，此时尚未发布新元数据。
      co_return Void{};
    }
  }

  // For etag mismatch / transient error cases, read meta/gc to decide if we can continue
  {
    // 补写前重读同一对象的可见版本与回收登记，检查首轮等待期间是否发生接管。
    auto crResult = co_await readCR(context, crChainId, blobId, blobKey, kReadMeta | kReadGc);
    // 无法核实当前状态时停止补写，不能仅凭先前片版本继续。
    CO_RETURN_ON_ERROR(crResult);

    // 这里遇到任何可见元数据都会退出，迁移保留的旧元数据也会触发该判断。
    if (crResult->meta) {
      // Someone committed a new blob — give up
      XLOGF(WARN,
            "Blob key={} chain={} meta exists during fragment retry, another writer committed, giving up",
            blobKey,
            crChainId);
      // 即使只有一片冲突且未超容忍值，也先返回版本冲突，由外层按重试预算重跑该键。
      co_return makeError(StorageClientCode::kChunkETagMismatch, "another writer committed during EC fragment write");
    }
    // Check GcChunk: if it changed, we've been preempted
    // 调用方提供在途回收版本时，还需核实登记仍归本次写入。
    if (!ownGcEtag.empty()) {
      // 记录已消失或版本已更换都说明不能再依赖原写入资格。
      if (!crResult->gcInfo || crResult->gcInfo->gcEtag != ownGcEtag) {
        XLOGF(WARN,
              "Blob key={} chain={} GcChunk preempted during fragment retry (own gcEtag={}, current={})",
              blobKey,
              crChainId,
              ownGcEtag,
              (crResult && crResult->gcInfo) ? crResult->gcInfo->gcEtag : "<none>");
        // 以版本冲突结束本轮，防止继续覆盖接管者的分片。
        co_return makeError(StorageClientCode::kChunkETagMismatch, "GcChunk preempted during EC fragment write");
      }
    }
    // GcChunk still ours — proceed with Round 2 retry.
    // ETagMismatch/AlreadyExists handlers already set currentExpectedTag to the server-returned etag.
  }

  // Round 2: retry failed fragments
  {
    // 单独保存补写位置到原始片号的映射，避免用子批下标误选目标链。
    std::vector<size_t> retryIndices;
    // 遍历首轮分类，筛出拥有新比较版本的片。
    for (size_t i = 0; i < states.size(); i++) {
      // 只补写版本冲突项，跳过已成功和本轮不能修正的失败项。
      if (states[i].result == FragWriteResult::kRetryable) {
        // 记录原始下标，后面用它取回链、数据和校验和。
        retryIndices.push_back(i);
      }
    }

    // 为第二轮建立独立操作数组，不再依赖首轮回执对象。
    std::vector<UpdateOp> retryWrites;
    // 只按需要补写的片数预留空间。
    retryWrites.reserve(retryIndices.size());
    // 按筛选后的原始片号重新构造写操作。
    for (auto idx : retryIndices) {
      // Round 2 only handles etagMismatch/alreadyExists cases — expectedTag is always non-empty (CAS).
      // 补写必须有服务端返回的非空版本，空值会失去比较保护。
      XLOGF_IF(FATAL, states[idx].currentExpectedTag.empty(), "BUG: Round 2 retry with empty expectedTag");
      // 仍写原链和原块号，沿用首次编码的片内容与校验和。
      retryWrites.push_back(context.createPut(ecChains[idx],
                                              ecChunkId,
                                              fragmentLen,
                                              chunkSize,
                                              fragments[idx].first.ptr(),
                                              &iobuffers[idx],
                                              // 第二轮使用普通条件写，若块已被删除则不允许顺带重建。
                                              UpdateFlags{},
                                              // 以首轮实际版本为条件，目标仍是同一请求的稳定版本。
                                              states[idx].currentExpectedTag,
                                              desiredTag,
                                              fragments[idx].second));
    }

    // 本次写片只补写一轮，外层重试若再次进入写片函数，仍从全组首轮写入开始。
    co_await context.batchUpdate({retryWrites.begin(), retryWrites.end()}, true, context.ioTagCache.writeEC_fragsRetry);

    // Count Round 2 failures
    // 这里只累计补写后仍失败的片，首轮未补写的失败另计。
    uint32_t failures = 0;
    // 用原始片号标明重试结果，避免把子批次序号当作片号。
    auto fragLabel = [&](size_t idx) { return fmt::format("{}@{}", idx, ecChains[idx]); };
    // 收集补写回执再次冲突但目标版本已存在的片。
    std::vector<std::string> retrySuccessFrags;
    // 收集最终仍需占用容错额度的补写失败项。
    std::vector<std::string> retryFailFrags;

    // 按子批位置检查第二轮操作，成功回执无需额外处理。
    for (size_t i = 0; i < retryWrites.size(); i++) {
      // 失败回执仍有可能证明前一次写入已经成功。
      if (retryWrites[i].failure()) {
        // 映射回完整片数组的下标，保证诊断中的链和片号正确。
        auto idx = retryIndices[i];
        // 取第二轮失败码，只有指定的版本类错误允许按幂等成功处理。
        auto retryCode = retryWrites[i].statusCode();
        // kChunkAlreadyExists or kChunkETagMismatch: check if server has our desiredTag,
        // meaning our previous write actually succeeded (write-ok-but-response-lost).
        // 从最新回执读取实际版本，不能复用首轮看到的值。
        auto serverEtag = retryWrites[i].result.etag;
        // 已存在的块必须带回版本，否则无法识别重复成功。
        XLOGF_IF(FATAL,
                 retryCode == StorageClientCode::kChunkAlreadyExists && serverEtag.empty(),
                 "BUG: kChunkAlreadyExists but server returned empty etag, key={}",
                 blobKey);
        // 只有已存在或比较失败且实际版本正是目标版本，才能免计本次失败。
        if ((retryCode == StorageClientCode::kChunkAlreadyExists ||
             retryCode == StorageClientCode::kChunkETagMismatch) &&
            serverEtag == desiredTag) {
          // 记录由服务端版本证明成功的片。
          retrySuccessFrags.push_back(fragLabel(idx));
          // 这次冲突没有造成缺片，不消耗整组的容错额度。
          continue;
        }
        // 其他回执无法确认已写成目标版本，记入最终失败清单。
        retryFailFrags.push_back(fragLabel(idx));
        // 同一补写片只在第二轮仍未成功时计一次失败。
        failures++;
      }
    }

    // 仅在出现需解释的冲突命中或实际失败时汇总补写结果。
    XLOGF_IF(WARN,
             !retrySuccessFrags.empty() || !retryFailFrags.empty(),
             "EC fragment retry results: key={}{}{}",
             blobKey,
             retrySuccessFrags.empty()
                 ? ""
                 : fmt::format(", previousWriteSucceeded=[{}]", fmt::join(retrySuccessFrags, ", ")),
             retryFailFrags.empty() ? "" : fmt::format(", failed=[{}]", fmt::join(retryFailFrags, ", ")));

    // 从原状态表取回首轮没有进入补写集合的失败数。
    auto nonRetryableFailures = countByResult(FragWriteResult::kNonRetryable);
    // 两类失败片互不重叠，合计与整组容忍上限比较。
    if (failures + nonRetryableFailures > config.max_tolerated_failures) {
      // 超限时分别报告补写失败数和首轮无法补写数，阻止调用方提交。
      co_return MAKE_ERROR_F(StorageClientCode::kServerError,
                             "EC fragment write failures after retry {} + {} non-retryable > max_tolerated {}",
                             failures,
                             nonRetryableFailures,
                             config.max_tolerated_failures);
    }
    // 合并本次实际容忍的两类缺片数量。
    auto totalFailures = failures + nonRetryableFailures;
    // 所有分片均达目标时无需记录容错消耗。
    if (totalFailures > 0) {
      // 用最终失败总数更新指标，不重复统计已补写成功的片。
      num_tolerated_frag_failures.addSample(totalFailures, context.ioTagCache.opTagSet);
    }
  }

  // 补写后的失败数在上限内，交还控制权由调用方执行条件提交。
  co_return Void{};
}

// ============================================================================
// ecEncode — static EC encode helper, a thin wrapper of blob::encodeFragments
// ============================================================================

// 在调用方的 RDMA 缓冲区内编码，按数据片在前、校验片在后的顺序返回子区间和校验和。
Result<std::vector<std::pair<net::RDMABuf, ChecksumInfo>>> KvCacheClient::ecEncode(uint64_t length,
                                                                                   const EncodingArgs &encodingArgs,
                                                                                   net::RDMABuf buffer) {
  // Parity goes right after the data in `buffer`. ISA-L only, matching KvCache reconstruct:
  // encodeFragments rejects any other encoding.
  // 在补齐后的数据区之后切出每个校验片的空间，长度参数只计原文字节。
  auto parityBufs = storage::client::blob::tailParityBufs(encodingArgs, length, buffer);
  // 片数无效或尾部空间不足时立即返回，避免编码写越界。
  RETURN_ON_ERROR(parityBufs);
  // 编码器拒绝 ISA-L 不支持的算法，成功时返回的各片仍引用补零并写入校验片后的原缓冲区。
  return storage::client::blob::encodeFragments(encodingArgs,
                                                length,
                                                buffer,
                                                std::move(*parityBufs),
                                                // 逐片使用 CRC32C，计算范围覆盖整片，区别于仅覆盖原文的对象校验和。
                                                ChecksumType::CRC32C);
}

// ============================================================================
// injectGcChunkForTest — test-only helper to inject GcChunk state
// Bypasses writeEC's fail-fast chain availability check, allowing tests to set up
// GcChunk residual state directly without depending on real EC write failures.
// When deleteMetaChunk=true, atomically deletes MetaChunk + creates GcChunk,
// simulating remove step 1 without EC cleanup (no stop/restart needed).
// ============================================================================

CoTryTask<void> KvCacheClient::injectGcChunkForTest(const std::string &table,
                                                    const KvBlobKey &key,
                                                    bool started,
                                                    bool deleteMetaChunk) {
  auto configResult = validateAndGetConfig(table);
  CO_RETURN_ON_ERROR(configResult);
  auto &config = **configResult;

  auto physicalKey = makePhysicalKey(table, key.key);
  auto routing = txnClient_->getCurrentRoutingInfo();
  auto chainTable = routing->raw()->getChainTable(config.cr_chain_table_id, config.cr_chain_table_version);
  if (!chainTable) {
    co_return MAKE_ERROR_F(StorageClientCode::kRoutingError,
                           "CR chain table not found, tableId={} version={}",
                           config.cr_chain_table_id,
                           config.cr_chain_table_version);
  }
  auto crChainResult = getCRChain(table, key, config, chainTable->chains);
  CO_RETURN_ON_ERROR(crChainResult);
  auto crChainId = crChainResult->chainId;
  auto blobId = blobKeyToChunkId(physicalKey);

  struct Req {
    flat::ChainId chainId;
    ChunkId blobId;
    bool started;
    bool deleteMetaChunk;
  };
  Req req{crChainId, blobId, started, deleteMetaChunk};

  auto results = co_await startTransactions<Req, Void>(
      std::span<Req>{&req, 1},
      [this, &key](KvExecutionContextWrapper &context, Req &r) -> CoTask<Result<Void>> {
        if (r.deleteMetaChunk) {
          // Read MetaChunk to get its etag.
          auto crResult = co_await readCR(context, r.chainId, r.blobId, key, kReadMeta);
          CO_RETURN_ON_ERROR(crResult);
          if (!crResult->meta) {
            co_return makeError(StorageClientCode::kChunkNotFound, "MetaChunk not found");
          }
          auto &meta = *crResult->meta;

          // Atomic: delete MetaChunk + create GcChunk.
          auto gcInfo = KvCacheGcInfo::create(meta.etag, r.started);
          std::vector<UpdateOp> updates;
          updates.reserve(2);
          updates.push_back(context.createRemoveUpdate(r.chainId, r.blobId, KvMetaChunk, meta.etag));
          auto gcOp = context.createInlineWrite(r.chainId,
                                                r.blobId,
                                                KvGcChunk,
                                                gcInfo,
                                                UpdateFlags::FailIfExists,
                                                "",
                                                gcInfo.gcEtag);
          CO_RETURN_ON_ERROR(gcOp);
          updates.push_back(std::move(*gcOp));

          co_await context.multiUpdate({updates.begin(), updates.end()},
                                       false,
                                       context.ioTagCache.injectGcChunk_delMeta);
          if (updates[0].failure()) {
            co_return makeError(updates[0].status());
          }
        } else {
          // Just create GcChunk (no MetaChunk deletion).
          auto gcInfo = KvCacheGcInfo::create(Uuid::random().asString(), r.started);
          auto writeOpResult = context.createInlineWrite(r.chainId,
                                                         r.blobId,
                                                         KvGcChunk,
                                                         gcInfo,
                                                         UpdateFlags::FailIfExists,
                                                         "",
                                                         gcInfo.gcEtag);
          CO_RETURN_ON_ERROR(writeOpResult);
          auto writeOp = std::move(*writeOpResult);
          co_await context.multiUpdate({&writeOp, 1}, false, context.ioTagCache.injectGcChunk);
          if (writeOp.failure()) {
            co_return makeError(writeOp.status());
          }
        }
        co_return Void{};
      },
      [](const Req &r) { return fmt::format("injectGcChunk {}@{}", r.blobId, r.chainId); },
      config,
      KvApiType::kInjectGcChunkForTest,
      /*timeout_us=*/std::nullopt);

  CO_RETURN_ON_ERROR(results[0]);
  co_return Void{};
}

}  // namespace hf3fs::kvcache
