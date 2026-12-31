#include <algorithm>
#include <cstring>
#include <fmt/format.h>
#include <folly/Random.h>
#include <folly/logging/xlog.h>
#include <optional>
#include <unordered_set>
#include <vector>

#include "client/kvcache/KvCacheBlobMeta.h"
#include "client/kvcache/KvCacheChainMapping.h"
#include "client/kvcache/KvCacheClient.h"
#include "client/kvcache/KvCacheKey.h"
#include "client/kvcache/Metrics.h"
#include "client/storage/blob/Blob.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "common/utils/Uuid.h"
#include "fbs/storage/Common.h"

namespace hf3fs::kvcache {

// Local copy of writeEC's batch-error extraction (the original is file-static in KvCacheWrite.cc).
// 迁移提交同时更新两个块，优先返回首个非批取消错误，保留可供事务层识别的冲突码。
static Result<Void> migrateBatchRootError(std::span<UpdateOp> updates) {
  // 用成功状态表示目前还没碰到被同批操作连带取消的项。
  Status firstAborted = Status(StatusCode::kOK);
  // 按提交顺序检查元数据和回收记录的独立回执。
  for (auto &update : updates) {
    // 成功项不参与失败原因的选择。
    if (update.status().isOK()) continue;
    // 存储端用批取消标记受牵连的操作，其他错误才可能直接说明冲突。
    if (update.statusCode() != StorageClientCode::kAbortedByBatch) {
      // 保留原状态，让事务层识别版本不匹配等可重试错误。
      return makeError(update.status());
    }
    // 只在第一次遇到连带取消时保留其详细状态。
    if (firstAborted.isOK()) {
      // 暂存这项错误，继续查找后续操作的直接失败原因。
      firstAborted = update.status();
    }
  }
  // 扫完仍只有批取消时，也不能把这次提交判为成功。
  if (!firstAborted.isOK()) {
    // 缺少具体根因时把首个取消状态交给调用方。
    return makeError(firstAborted);
  }
  // 所有操作都成功，迁移才可进入旧组清理阶段。
  return Void{};
}

// ============================================================================
// migrate — batch migration entry point (converges each blob to its configured layout, either
// direction: implicit ↔ per-blob).
// ============================================================================

// 按请求位置独立迁移各个键，结果区分迁移成功、主动跳过和事务出错。
CoTask<std::vector<Result<KvMigrateRsp>>> KvCacheClient::migrate(const std::string &table,
                                                                 std::span<KvBlobMigrateReq> reqs,
                                                                 std::optional<uint64_t> timeout_us) {
  // 校验表名并取得本批共用的表配置，后续选链与写路径使用相同规则。
  auto configResult = validateAndGetConfig(table);
  // 配置获取失败时还没有为任何键启动事务。
  if (!configResult) {
    // 每个输入位置都收到同一配置错误，保留批量接口的对应关系。
    std::vector<Result<KvMigrateRsp>> results(reqs.size(), makeError(configResult.error()));
    // 整批直接结束，无需访问旧分片。
    co_return results;
  }
  // 由配置结果持有共享对象，引用在等待所有事务期间有效。
  auto &config = **configResult;

  // Migrate needs a STABLE, deterministic target per key (computed by the same gate the write path
  // uses, and reused unchanged across transaction retries). The testing-only non-determinism switches
  // break that premise: random_group_id randomizes per-blob group selection (a retry would target a
  // different group); random_mode_select randomizes the implicit/per-blob choice per call. Refuse.
  // 配置了逐对象分组时，随机选组或随机切换布局都会破坏重复迁移的目标一致性。
  if (config.per_blob_ec_group &&
      (config.per_blob_ec_group->random_group_id || config.per_blob_ec_group->random_mode_select)) {
    // 将不确定的目标配置作为每个键的参数错误返回。
    std::vector<Result<KvMigrateRsp>> results(
        reqs.size(),
        MAKE_ERROR_F(StorageClientCode::kInvalidArg,
                     "migrate rejected: per_blob_ec_group has a testing-only non-determinism switch "
                     "on (random_group_id or random_mode_select), table {}",
                     table));
    // 拒绝整批，避免重复扫描让同一键在不同组间来回移动。
    co_return results;
  }

  // 使用迁移专属的表标签，区分迁移流量和普通覆盖写。
  const auto &tableTagSet = config.ioTagCaches[static_cast<size_t>(KvApiType::kMigrate)].opTagSet;
  // 计时对象跨越事务等待，包含内联回收所用的时间。
  monitor::ScopedLatencyWriter overallLat(overall_latency, tableTagSet);
  // 一次批量调用计一次，单键重试不增加调用数。
  num_ops.addSample(1, tableTagSet);
  // 批大小按输入统计，包含随后可能跳过的键。
  batch_size.addSample(reqs.size(), tableTagSet);

  // Stable per-key write contexts — persist the EC decision (target group + new etag) across
  // transaction retries so a retry reuses the exact same group/etag (same invariant as writeEC).
  // 把每个请求的写入身份保存在外层协程中，单次事务退出后仍可重用。
  std::vector<BlobWriteCtx> writeCtxs;
  // 按请求数预留上下文，分配完成后再交给事务回调引用。
  writeCtxs.reserve(reqs.size());
  // 相同键出现多次时也按位置分别分配迁移身份。
  for (size_t i = 0; i < reqs.size(); i++) {
    // 固定新标签和轮转种子，目标组按需分配，迁移直接沿用旧元数据中的正文校验和。
    writeCtxs.push_back({Uuid::random().asString(), folly::Random::rand32(), std::nullopt, std::nullopt});
  }

  // timeout_us 大于零时按微秒分别限制事务和底层读写的重试时长，零或未传时不缩短配置值。
  auto results = co_await startTransactions<KvBlobMigrateReq, KvMigrateRsp>(
      reqs,
      // 回调借用外层请求和上下文数组，事务框架每次传回原请求元素。
      [this, &table, &writeCtxs, &reqs](KvExecutionContextWrapper &context,
                                        KvBlobMigrateReq &req) -> CoTask<Result<KvMigrateRsp>> {
        // 用元素地址还原输入下标，重试时找到同一次迁移留下的版本和目标组。
        size_t idx = &req - reqs.data();
        // 将调用方的工作缓冲区交给单键协程，读旧数据和编码新分片共用它。
        return migrateImpl(context, table, req.key, req.buffer, writeCtxs[idx]);
      },
      // 用键标识事务，便于把最终错误对应到批内请求。
      [](const KvBlobMigrateReq &r) { return fmt::format("migrate {}", r.key); },
      config,
      KvApiType::kMigrate,
      timeout_us);

  // 统计参与本批迁移的请求数，包含无需搬移的结果。
  num_blobs.addSample(reqs.size(), tableTagSet);
  // 逐项检查最终结果，不重复计算中间重试。
  for (size_t i = 0; i < results.size(); i++) {
    // 各种跳过都属于成功响应，只有 Result 携带错误时才计入失败数。
    if (!results[i]) {
      // 按最终错误码区分路由、缓冲区和提交等失败。
      num_failed_blobs.addSample(1, errorTagSet(tableTagSet, results[i].error().code()));
    }
  }
  // 调用方可按原下标读取迁移结论及可选的元数据。
  co_return results;
}

// ============================================================================
// migrateImpl — single blob migration (converges to targetUsePerBlob, either direction)
//
// Invariant exploited for simplicity: migration only relocates when the target chains
// are FULLY DISJOINT from the current chains. That lets us (a) never delete the MetaChunk — the blob
// stays readable on its live group (E_old) throughout, only flipping to the new layout / E_new at the
// atomic commit; and (b) write the new group's fragments with plain FailIfExists onto fresh chains (no
// in-place CAS / chain-overlap handling needed).
//
// Crash/abort safety (the reason a GcChunk IS written before fragments): GC only ever scans GcChunks,
// so any fragment not referenced by a GcChunk leaks forever. Step 2 therefore records the new group in
// an in-progress GcChunk (writer-active, grace-protected) BEFORE writing fragments — exactly how
// writeEC tracks its in-progress write (per-blob target → pendingGroups; implicit target → implicit
// slot, started=false). Because the live MetaChunk is NOT deleted, this GcChunk coexists with Meta(EC);
// the coexistence check only DFATALs on a GcChunk that claims the SAME chains as the live version, so an
// in-progress group on chains DISJOINT from the live version (C_new ∩ C_old = ∅, enforced above) is
// legal in BOTH directions (the implicit-write-in-progress DFATAL only fires when the LIVE version is
// itself implicit). On abort/crash the in-progress tracking is reclaimed by GC (or promoted to
// removingGroups by whoever preempts); only the new group is ever cleaned — E_old (live) is added to
// the residual only AT commit (Step 3, via forCleanup which reads the OLD meta's layout).
// ============================================================================

// 将一个已有 EC 对象搬到互不重叠的目标链，直到条件提交才切换读路径。
CoTask<Result<KvMigrateRsp>> KvCacheClient::migrateImpl(KvExecutionContextWrapper &context,
                                                        const std::string &table,
                                                        const KvBlobKey &key,
                                                        net::RDMABuf buffer,
                                                        BlobWriteCtx &writeCtx) {
  // 本次尝试沿用批入口确定的表配置。
  const auto &config = context.config;
  // 校验键、根和深度等约束，非法键不参与分组或寻址。
  CO_RETURN_ON_ERROR(key.validate());

  // Target layout for this key — the same deterministic gate the write path uses (decideEcWrite).
  // No random_mode_select hatch here: migration must converge to a deterministic target.
  // 回滚配置会清空逐对象分配器，此时与未配置分组一样以隐式映射为目标。
  bool targetUsePerBlob =
      config.per_blob_ec_group.has_value() &&
      // 同时应用根和键的比例规则，使迁移与正常写入对同一键得出一致的布局选择。
      shouldUsePerBlobEc(key.key, key.root, config.per_blob_ec_group->root_ratio, config.per_blob_ec_group->key_ratio);

  // 表名和逻辑键拼成物理键，隔离不同表中的同名对象。
  auto physicalKey = makePhysicalKey(table, key.key);
  // 从事务持有的 CR 链表中定位存放元数据与回收记录的链。
  auto crChainResult = getCRChain(table, key, config, *context.crChains);
  // 映射失败时没有可靠的版本检查位置，停止迁移。
  CO_RETURN_ON_ERROR(crChainResult);
  // 链号用于读写控制块，也用于查询隐式 EC 映射。
  auto crChainId = crChainResult->chainId;
  // 保留链在表内的下标，按逐对象配置分组时使用。
  auto crChainIdx = crChainResult->index;
  // 以数据块前缀构造基础块号，后续按块类型替换前缀。
  auto blobId = blobKeyToChunkId(physicalKey);
  // 引用批入口生成的版本号，区分本次提交与其他写入。
  auto &newEtag = writeCtx.etag;

  // Step 0: read current state (meta + gc only).
  // 同批读取当前可见版本和回收状态，不在 CR 链上取对象正文。
  auto crResult = co_await readCR(context, crChainId, blobId, key, kReadMeta | kReadGc);
  // 读失败不能视作对象缺失，否则会把异常误报成正常跳过。
  CO_RETURN_ON_ERROR(crResult);
  // 后续用旧元数据还原布局，并在提交时校验源版本。
  auto &meta = crResult->meta;
  // 回收记录可指示上次尝试已登记目标组或存在其他待清理工作。
  auto &gcInfo = crResult->gcInfo;

  // Precondition: a missing or non-EC blob has nothing to migrate.
  // 缺失对象和 CR 对象都没有可搬移的 EC 组。
  if (!meta || meta->storageType != StorageType::EC) {
    // 返回正常跳过且不附元数据，事务层无需为此重试。
    co_return KvMigrateRsp{KvMigrateRsp::Outcome::kSkippedNotEc, std::nullopt};
  }

  // Retry detection: our own previous attempt may have already committed (response lost). newEtag is a
  // fresh Uuid stable across this migrate()'s transaction retries, so a blob carrying it was committed
  // by us — it is already at the target group. Return success idempotently. (A pre-existing blob's etag
  // can never equal our freshly minted newEtag.)
  // 若可见版本已经是本请求的新版本，说明前次提交已生效。
  if (meta->etag == newEtag) {
    // 直接返回已发布版本，既不重复写片，也不在这条路径重做旧组清理或累加完成计数。
    co_return KvMigrateRsp{KvMigrateRsp::Outcome::kMigrated, std::move(meta)};
  }

  // 默认需要新建回收记录，只有识别出自己的在途版本才改为续写。
  bool resumeWrite = false;
  // 有回收记录时优先核实归属，避免覆盖其他写者或待清理组。
  if (gcInfo) {
    // Resume only if the in-progress GcChunk is OUR own write in the EXACT shape we target: per-blob →
    // a pendingGroup tagged newEtag matching our persisted group's chain batch; implicit → the implicit
    // slot tagged newEtag. etag uniqueness makes a wrong-shape/wrong-group match impossible, so
    // writeInProgressBy DFATALs and returns false on it → we skip rather than resume on a bad GcChunk.
    // 先前已选组时带上组描述，用于校验同版本的显式待写组。
    const KvCacheEcGroup *expectedGroup = writeCtx.ecDecision ? &writeCtx.ecDecision->group : nullptr;
    // 隐式目标核对未开始清理的槽位，显式目标核对待写组的版本和链组。
    if (gcInfo->writeInProgressBy(newEtag, targetUsePerBlob, expectedGroup)) {
      // Our own previous attempt's in-progress GcChunk (newEtag is stable across this migrate()'s
      // transaction retries). Resume: reuse its gcEtag, skip the Step 2 create, re-write fragments
      // idempotently (writeECFragments treats "already exists with our etag" as success). The prior
      // attempt must have persisted its decision into writeCtx.
      // 续写仍要重新读取和编码旧数据，只省去创建回收记录的步骤。
      resumeWrite = true;
      // 正常续写应已有选组结果，否则不能证明重试仍会写到原目标。
      XLOGF_IF(DFATAL, !writeCtx.ecDecision, "migrate resume without a persisted ecDecision, key={}", key);
    } else {
      // A foreign writer/migration is active, or a cleanup-pending residual is present. Don't migrate
      // now (keeps the flow simple); GC settles it and a later round retries this key. A leftover
      // in-progress GcChunk from a crashed prior migrate() call (different newEtag) lands here too —
      // its fragments are reclaimed by GC, then a later round re-migrates from a clean state.
      // 即使只剩待清理旧组也按活动写者跳过，这个结果不能证明仍有写者运行。
      num_pbmigrate_skipped_active_writer.addSample(1, context.ioTagCache.opTagSet);
      // 不在此处抢占或等待清理，调用方可在后续批次重新提交该键。
      co_return KvMigrateRsp{KvMigrateRsp::Outcome::kSkippedActiveWriter, std::nullopt};
    }
  }

  // 保存读到的源版本，后面即使编码耗时很长也只能替换这一版。
  const ETag oldEtag = meta->etag;

  // Resolve the current chains (C_old) for the disjointness check (handles implicit & per-blob meta).
  // 隐式布局从映射还原，若有多个显式组，只随机选一个供链交集和缓冲区预检使用。
  auto oldGroupResult = resolveReadEcGroup(crChainId, *meta);
  // 无法还原旧组时不能证明搬移不会覆盖源分片。
  CO_RETURN_ON_ERROR(oldGroupResult);
  // 保持解析结果存活，后面按链号比较实际位置。
  auto &oldChains = oldGroupResult->chains;

  // Allocate the target group ONCE, persisted across retries (same as writeEC's ecDecision). per-blob
  // target → allocate from the per_blob_ec_group config; implicit target → synthesize from the live
  // CrEcMapping (k/encoding from the mapping, ecOffset from the seed), exactly like a fresh implicit
  // write (decideEcWrite).
  // 首次分配成功就保存目标组，即使本轮尚未登记，重试也沿用该组。
  if (!writeCtx.ecDecision) {
    // 逐对象模式用逻辑键和 CR 链下标选组，种子决定组内轮转。
    auto groupResult = targetUsePerBlob ? allocatePerBlobEcGroup(config, key.key, crChainIdx, writeCtx.ecOffsetSeed)
                                        // 隐式模式按当前映射生成新布局，不沿用旧元数据的编码参数。
                                        : buildImplicitEcGroup(crChainId, /*meta=*/nullptr, writeCtx.ecOffsetSeed);
    // 目标表、组号或映射不可用时，在登记迁移前返回。
    CO_RETURN_ON_ERROR(groupResult);
    // 保存布局模式和完整组描述，重试不重新抽取偏移。
    writeCtx.ecDecision = EcWriteDecision{targetUsePerBlob, std::move(*groupResult)};
  }
  // 此后编码、分片选链与提交元数据均引用同一目标组。
  const auto &newGroup = writeCtx.ecDecision->group;
  // 按组内记录的表版本和组号重新解析实际目标链。
  auto newChainsResult = resolveEcGroupChains(newGroup);
  // 本轮无法解析目标链时不向其他链改投分片。
  CO_RETURN_ON_ERROR(newChainsResult);
  // 链视图按分片序号排列，写入时继续使用这一顺序。
  auto &newChains = *newChainsResult;

  // Consistency / disjointness check — compares the blob's CURRENT chains against the EXPECTED target
  // group's chains (this is how "is the blob already on the right group?" is answered, covering both
  // implicit↔per-blob direction changes AND per-blob→per-blob relocations to a re-configured group):
  //   identical set → already on the expected group, nothing to do (kSkippedIdentical);
  //   any overlap   → can't safely relocate in place, skip (counted);
  //   disjoint      → relocate. Set comparison ignores ecOffset (it only rotates fragment order within
  //   the same chains), so a differing offset on the same group is correctly treated as identical.
  // 将旧链号建成集合，忽略组内轮转带来的顺序差异。
  std::unordered_set<flat::ChainId> oldSet;
  // 纳入选中旧组的全部数据链和校验链。
  for (size_t i = 0; i < oldChains.size(); i++) oldSet.insert(oldChains[i]);
  // 用命中次数区分完全相同、部分重叠和完全分离。
  size_t intersection = 0;
  // 逐条检查新组会写到的链，包括校验分片所在链。
  for (size_t i = 0; i < newChains.size(); i++) {
    // 以物理链号判断复用，即使链表版本不同也能识别相交。
    if (oldSet.count(newChains[i])) intersection++;
  }
  // 两组等长且每条新链都命中就跳过，即使布局模式或轮转偏移不同也不改写元数据。
  if (intersection == newChains.size() && newChains.size() == oldChains.size()) {
    // 不改元数据，向调用方附上当前可见版本。
    co_return KvMigrateRsp{KvMigrateRsp::Outcome::kSkippedIdentical, std::move(meta)};
  }
  // 仍有任一共享链时，原地写新分片可能破坏旧版本的读取。
  if (intersection > 0) {
    // 单独记录因链重叠无法搬移的请求。
    num_pbmigrate_skipped_overlap.addSample(1, context.ioTagCache.opTagSet);
    // 返回旧元数据，本轮不登记也不写片。
    co_return KvMigrateRsp{KvMigrateRsp::Outcome::kSkippedOverlap, std::move(meta)};
  }

  // Fail-fast: ensure the target chains are available before doing read/encode work.
  // 目标链不可用数超过容忍值时，省去源数据读取和编码。
  CO_RETURN_ON_ERROR(checkEcChainsAvailable(context, newChains, crChainId, key));

  // The caller's single buffer serves BOTH the EC read of the current fragments AND the in-place
  // re-encode into the new layout, so it must hold the larger of the two fragment layouts. readEC
  // needs oldFragmentLen*(oldK+oldM); the new encode needs newFragmentLen*(newK+newM). We do NOT
  // allocate here — an undersized buffer is the caller's error.
  // 旧组的数据片数决定恢复原文时每片的跨度。
  auto oldK = oldGroupResult->group.ecDataFragments;
  // 旧组校验片也占用降级读取所需的工作空间。
  auto oldM = oldGroupResult->group.ecParityFragments;
  // 由原始字节数和旧数据片数计算含补齐的单片长度。
  auto oldFragmentLen = meta->fragmentLength(oldK);
  // 取目标组的编码算法和片数，允许迁移前后编码布局变化。
  auto newEncodingArgs = newGroup.encodingArgs();
  // 新数据片数用于重新切分同一段原文。
  auto newK = newGroup.ecDataFragments;
  // 为新编码生成的校验片预留尾部空间。
  auto newM = newGroup.ecParityFragments;
  // 原文长度按新数据片数向上补齐，再等分为整字节片。
  auto newFragmentLen = (uint32_t)(ALIGN_UPPER(meta->length, newK) / newK);
  // 用宽整数计算旧组全量恢复所需字节数。
  uint64_t readNeed = (uint64_t)oldFragmentLen * (oldK + oldM);
  // 目标编码区需容纳补齐后的原文和全部新校验片。
  uint64_t writeNeed = (uint64_t)newFragmentLen * (newK + newM);
  // 读旧片与重编码顺序复用缓冲区，按这两组所需字节数的较大值预检。
  uint64_t needed = std::max(readNeed, writeNeed);
  // 空缓冲区或容量不足都无法完成这次原地转换。
  if (!buffer || buffer.size() < needed) {
    // 返回该键的参数错误并报告实际与所需字节数。
    co_return makeError(
        StorageClientCode::kInvalidArg,
        fmt::format("migrate buffer too small for key {}: {} < {}", key, buffer ? buffer.size() : 0, needed));
  }

  // Step 0 (cont.): read + decode the original data via the existing EC read path. readEC lays the
  // decoded data out contiguously at buffer.ptr()[0, meta->length).
  // readEC 会重新选组并检查容量，多个显式组时可能读到与预检不同的组。
  // 读路径按分片标签筛选并按需解码，只有开启 enable_checksum_on_read 才核对原文校验和。
  CO_RETURN_ON_ERROR(co_await readEC(context, crChainId, blobId, key, *meta, buffer));

  // Step 1: re-encode the original data for the new group, IN PLACE in the same buffer — the decoded
  // data already sits at buffer.ptr()[0, meta->length), exactly where ecEncode expects it, so no copy
  // is needed. ecEncode zeroes the padding tail of the last data fragment.
  // 从缓冲区开头的原文重新编码，尾部被复用为填充区和新校验片。
  auto fragments = ecEncode(meta->length, newEncodingArgs, buffer);
  // 编码失败时尚未为本轮新建回收记录。
  CO_RETURN_ON_ERROR(fragments);

  // Step 2: record the in-progress migration in a GcChunk BEFORE writing any fragment. GC only scans
  // GcChunks, so an untracked fragment leaks forever — this GcChunk is what makes the new group
  // reclaimable if we abort/crash before commit. Unlike writeEC we do NOT delete the MetaChunk: the
  // blob stays readable on its live group (E_old) throughout, so the GcChunk tracks ONLY the new group
  // (E_old is added to the residual at commit — see Step 3). The tracking shape mirrors the target
  // (per-blob → pendingGroups; implicit → implicit slot started=false) and, on takeover/abort, is
  // promoted to a removingGroup / implicit-cleanable and cleaned (never touching E_old).
  // 保存此次迁移对目标分片的登记，提交时还要校验其独立版本号。
  KvCacheGcInfo inProgressGc;
  // 续写沿用上次创建的记录，避免重复创建触发已存在错误。
  if (resumeWrite) {
    // Our own prior Step 2 already created it (sanity-checked at the resume decision in Step 0) — adopt
    // the on-disk GcChunk as-is (its gcEtag is the live one we CAS against) and skip the create.
    // 复制读回的时间戳和回收版本，后续提交仍受原登记约束。
    inProgressGc = *gcInfo;
  } else {
    // 创建只跟踪新组的记录，旧组仍由可见元数据引用。
    inProgressGc = KvCacheGcInfo::forMigrationInProgress(newEtag, newGroup, targetUsePerBlob);
    // 登记只要求回收块不存在，不锁定源版本，提交时才用旧标签约束元数据更新。
    auto gcOp = context.createInlineWrite(crChainId,
                                          blobId,
                                          KvGcChunk,
                                          inProgressGc,
                                          UpdateFlags::FailIfExists,
                                          "",
                                          inProgressGc.gcEtag);
    // 回收记录序列化后超出块大小等错误会阻止分片写入。
    CO_RETURN_ON_ERROR(gcOp);
    // 将操作移到协程局部变量，等待期间单元素视图仍指向有效对象。
    auto op = std::move(*gcOp);
    // 等待 CR 链上的登记操作完成，不启用链不可用时快速失败。
    co_await context.multiUpdate({&op, 1}, false, context.ioTagCache.migrate_start);
    // 只有登记回执成功才开始写片，之后仍可能被并发覆盖或删除接管。
    if (!op.status()) {
      // FailIfExists failed → a concurrent writer/migration created a GcChunk between our Step 0 read
      // and now. Return the error; the transaction retry re-reads and skips/resumes accordingly.
      // 记录本次登记失败，即使外层稍后可能重试。
      num_pbmigrate_failed.addSample(1, context.ioTagCache.opTagSet);
      // 透传错误，块已存在时事务层可重读并区分续写与跳过。
      co_return makeError(op.status());
    }
  }

  // Step 2 (cont.): write the new group's fragments to the (fresh, disjoint) target chains with
  // FailIfExists. ownGcEtag ties the rare round-2 ownership check to our in-progress GcChunk.
  // 若新链已有异版片，复查只要读到元数据就返回 kChunkETagMismatch，即使读到的仍是迁移源版本。
  auto writeResult = co_await writeECFragments(context,
                                               crChainId,
                                               blobId,
                                               newEtag,
                                               std::move(*fragments),
                                               newChains,
                                               // 目标链与旧组分离，首轮按仅创建写入，已带本次版本的分片算成功。
                                               /*expectedTags=*/{},  // C_new disjoint from C_old → all fresh
                                               inProgressGc.gcEtag,
                                               key);
  // 写片失败时本轮不切换元数据，也不主动撤销新组登记。
  if (!writeResult) {
    // 统计分片阶段失败，便于与正常跳过区分。
    num_pbmigrate_failed.addSample(1, context.ioTagCache.opTagSet);
    // 将错误交给事务层，若不再续写则由后续回收处理已写的新片。
    co_return makeError(writeResult.error());
  }

  // Step 3: atomic commit — flip MetaChunk from E_old to the new layout / E_new (CAS on E_old) and CAS
  // the in-progress GcChunk into a residual that now marks the OLD fragments (E_old, just made stale)
  // for cleanup. forCleanup reads the OLD meta's layout, so it records the correct residual for either
  // direction (old implicit → implicit-cleanable slot; old per-blob → removingGroups). The residual has
  // no active writer, so it legally coexists with the committed Meta(EC). The new group's in-progress
  // tracking is dropped — it is now live in the committed meta.
  // 以旧元数据为副本，保留原始长度、校验和、树关系和用户属性。
  KvCacheBlobMeta newMeta = *meta;  // preserve length/checksum/parentKey/userAttrs/root/depth
  // 逐对象布局让读端直接从元数据取得新组描述。
  if (targetUsePerBlob) {
    // Leave the committed group's etag empty: reads fall back to meta.etag (= newEtag after commit),
    // which is exactly the etag the new fragments were written under. The per-group etag is reserved
    // for future divergence (see KvCacheEcGroup::etag).
    // 以目标组替换原显式组列表，分片版本回退到提交后的元数据版本。
    newMeta.ec_groups = {newGroup};
  } else {
    // Reverse: an implicit blob. Clear ec_groups and mirror the new implicit group's layout into the
    // implicit fields so reads can synthesize it from the CrEcMapping (see buildImplicitEcGroup(meta)).
    // 清空显式组列表，使读端重新走 CR 到 EC 的隐式映射。
    newMeta.ec_groups.clear();
    // 记录此次重编码实际采用的算法。
    newMeta.implicitEncoding = newGroup.ecEncoding;
    // 保存新数据片数，读端据此计算分片长度。
    newMeta.implicitDataFragments = newGroup.ecDataFragments;
    // 保留本次轮转偏移，读取时才能把新链对应到正确片号。
    newMeta.implicitEcOffset = newGroup.ecOffset;
  }

  // forCleanup on the OLD meta → old implicit blob: create(E_old, started=true); old per-blob blob:
  // removingGroups(old groups). Either way a legal Meta(EC)+GcChunk residual with no active writer.
  // 旧隐式版本记入可清理槽，旧显式组全部进入待删列表，提交时一并替换新组的在途登记。
  KvCacheGcInfo commitGc = KvCacheGcInfo::forCleanup(*meta, std::nullopt);

  {
    // 把可见版本切换和回收对象切换放在同一个 CR 链原子批中。
    std::vector<UpdateOp> updates;
    // 仅在源版本仍等于读到的旧版本时发布新布局，防止覆盖并发更新。
    auto metaOp = context.createInlineWrite(crChainId, blobId, KvMetaChunk, newMeta, UpdateFlags{}, oldEtag, newEtag);
    // 元数据内联写构造失败时不发送任何提交操作。
    CO_RETURN_ON_ERROR(metaOp);
    // 暂存元数据更新，等待配齐回收块的条件更新。
    updates.push_back(std::move(*metaOp));

    // 用在途回收版本作比较条件，若已被接管则整批不能提交。
    auto gcOp = context.createInlineWrite(crChainId,
                                          blobId,
                                          KvGcChunk,
                                          commitGc,
                                          UpdateFlags{},
                                          inProgressGc.gcEtag,
                                          commitGc.gcEtag);
    // 清理记录无法编码时也不能单独发布新元数据。
    CO_RETURN_ON_ERROR(gcOp);
    // 将指向旧分片的清理记录与元数据更新一起交付。
    updates.push_back(std::move(*gcOp));

    // 服务端按块号顺序独占元数据块和回收块，两个版本条件都满足才能一起切换。
    co_await context.multiUpdate({updates.begin(), updates.end()}, false, context.ioTagCache.migrate_commit);
    // 优先提取版本冲突等直接错误，避免同批另一项的取消状态掩盖重试依据。
    auto commitErr = migrateBatchRootError({updates.begin(), updates.end()});
    // 提交未获确认时不能依据本地构造的清理记录删除旧片。
    if (!commitErr) {
      // Preempted by a concurrent overwrite/remove/migration (MetaChunk CAS or GcChunk CAS failed).
      // The multiUpdate is atomic, so our in-progress GcChunk (pendingGroup = new group) survives —
      // the new fragments stay tracked and are reclaimed by the GC scan after the grace period, OR
      // were already promoted to removingGroups by whoever preempted us. No orphan leak either way.
      // 记录本次提交失败，后续尝试仍需重新读当前版本。
      num_pbmigrate_failed.addSample(1, context.ioTagCache.opTagSet);
      // 返回原始错误，让事务重试有机会识别已提交或被抢占的状态。
      co_return makeError(commitErr.error());
    }
  }

  // Step 4: best-effort cleanup of the old fragments. Disjoint chains guarantee this never touches the
  // new group; failure leaves the residual GcChunk for the background GC scan.
  // 等待一次旧组清理尝试，失败或被接管都不改变已提交的迁移结果。
  IGNORE_RESULT(co_await cleanupGcChunk(context, crChainId, blobId, commitGc));

  // 计入走完本次提交和清理路径的迁移数。
  num_pbmigrate_done.addSample(1, context.ioTagCache.opTagSet);
  // 本地副本只补上新标签，创建时间等读回字段仍来自旧版本，未重新读取提交后的块。
  newMeta.etag = newEtag;
  // 返回迁移成功以及读端可使用的新布局。
  co_return KvMigrateRsp{KvMigrateRsp::Outcome::kMigrated, std::move(newMeta)};
}

}  // namespace hf3fs::kvcache
