#include <folly/logging/xlog.h>
#include <optional>
#include <vector>

#include "client/kvcache/KvCacheBlobMeta.h"
#include "client/kvcache/KvCacheClient.h"
#include "client/kvcache/KvCacheKey.h"
#include "client/kvcache/Metrics.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "common/utils/Uuid.h"
#include "fbs/storage/Common.h"

namespace hf3fs::kvcache {

// ============================================================================
// remove(span<KvBlobKey>) — batch force remove entry point
// ============================================================================

// 按键批量强删，每个键在独立事务内读取当前状态并按所见版本尝试删除。
CoTask<std::vector<Result<KvRemoveRsp>>> KvCacheClient::remove(const std::string &table,
                                                               std::span<KvBlobKey> keys,
                                                               std::optional<uint64_t> timeout_us) {
  // 强删必须借助已配置表的映射器定位键。
  auto configResult = validateAndGetConfig(table);
  // 表名或配置无效时整批都无法定位。
  if (!configResult) {
    // 为每个输入键保留一个相同的配置错误，便于调用方按位置配对。
    std::vector<Result<KvRemoveRsp>> results(keys.size(), makeError(configResult.error()));
    // 不启动任何删除事务，直接交回整批错误。
    co_return results;
  }
  // 配置持有者跨越全部按键事务及其重试。
  auto &config = **configResult;

  // 将强删与基于扫描快照的条件删除分开统计。
  const auto &tableTagSet = config.ioTagCaches[static_cast<size_t>(KvApiType::kRemoveForce)].opTagSet;
  // 计时覆盖读当前状态、提交删除和等待尽力清理的全过程。
  monitor::ScopedLatencyWriter overallLat(overall_latency, tableTagSet);
  // 一次批量入口只计一次操作。
  num_ops.addSample(1, tableTagSet);
  // 以输入键数记录批大小，同一键多次重试不增加该值。
  batch_size.addSample(keys.size(), tableTagSet);

  // 每键创建独立事务，传入的微秒超时用于限制重试时间。
  auto results = co_await startTransactions<KvBlobKey, KvRemoveRsp>(
      keys,
      // 事务回调借用本次表名和对应键，批量等待结束后才释放这些引用。
      [this, &table](KvExecutionContextWrapper &context, KvBlobKey &key) -> CoTask<Result<KvRemoveRsp>> {
        // 版本竞争引起重试时再次读取当前状态，避免反复使用第一次的旧版本。
        co_return co_await removeForceImpl(context, table, key);
      },
      // 用逻辑键标识事务，便于从失败日志定位请求。
      [](const KvBlobKey &k) { return fmt::format("removeForce {}", k); },
      config,
      KvApiType::kRemoveForce,
      timeout_us);
  // 以输入数统计对象，包含已不存在的键。
  num_blobs.addSample(keys.size(), tableTagSet);
  // 批量事务已结束，按原下标检查每个键的最终结果。
  for (size_t i = 0; i < results.size(); i++) {
    // 幂等成功但没有 removedMeta 的结果不属于这里的失败。
    if (!results[i]) {
      // 按最终错误码记录失败，重试期间的中间错误由事务框架统计。
      num_failed_blobs.addSample(1, errorTagSet(tableTagSet, results[i].error().code()));
    }
  }
  // 库接口把成功但没有 removedMeta 的项转为 kChunkNotFound，即使本次协助清理了残留分片。
  co_return results;
}

// ============================================================================
// remove(span<KvBlobInfo>) — batch conditional remove entry point
// ============================================================================

// 按调用方提供的版本和访问上限批量条件删除，允许清理已从配置移除的物理表。
CoTask<std::vector<Result<KvRemoveRsp>>> KvCacheClient::remove(const std::string &table,
                                                               std::span<KvBlobInfo> targets,
                                                               std::optional<uint64_t> timeout_us) {
  // 在区分已知表与未知表前先验证表名长度和冒号分隔规则。
  auto validTable = validateTableName(table);
  // 非法表名不能进入未知表维护路径。
  if (!validTable) {
    // 保持与目标数组等长，逐项返回表名错误。
    co_return std::vector<Result<KvRemoveRsp>>(targets.size(), makeError(validTable.error()));
  }
  // 维护路径也需要可用的事务客户端才能提交同链更新。
  if (!txnClient_) {
    // 客户端尚未启动时不尝试访问路由或写入。
    co_return std::vector<Result<KvRemoveRsp>>(targets.size(), makeError(StorageClientCode::kNotInitialized));
  }
  // Classify the table and resolve maintenance defaults from one accepted snapshot.
  // 用同一生效快照判断表是否存在，并取得未知表所需的维护参数。
  auto snapshot = getEffectiveConfig();
  // 没有配置快照与快照中找不到某个表是两种不同状态。
  if (!snapshot) {
    // 缺少快照时无法确定维护身份，整批返回未初始化。
    co_return std::vector<Result<KvRemoveRsp>>(targets.size(), makeError(StorageClientCode::kNotInitialized));
  }
  // 按传入的物理表名精确查找配置。
  auto tableIt = snapshot->tables.find(table);
  // 查无此表时只能依赖目标自带的链号与布局。
  const bool isUnknownTable = tableIt == snapshot->tables.end();
  // 在协程帧内保存临时配置，保证下方引用跨事务等待有效。
  std::optional<ResolvedTableConfig> fallbackConfig;
  // 只有未知表需要构造不含键映射器的维护配置。
  if (isUnknownTable) {
    // 从快照取得用户身份和维护默认值，并为该物理表生成条件删除标签。
    fallbackConfig.emplace(maintenanceConfig(*snapshot, table, KvApiType::kRemoveCond));
  }
  // 已配置表沿用自身参数，未知表使用本次构造的维护配置。
  const auto &config = isUnknownTable ? *fallbackConfig : *tableIt->second;
  // 按条件删除接口和物理表归集结果。
  const auto &tags = config.ioTagCaches[static_cast<size_t>(KvApiType::kRemoveCond)].opTagSet;
  // 记录整批耗时，包括可能执行的 EC 清理。
  monitor::ScopedLatencyWriter overallLat(overall_latency, tags);
  // 入口计数与每个目标的事务计数分开。
  num_ops.addSample(1, tags);
  // 批大小取扫描方提交的目标数。
  batch_size.addSample(targets.size(), tags);

  // 每个目标单独执行，个别无效记录不会阻止同批其他对象被删除。
  auto results = co_await startTransactions<KvBlobInfo, KvRemoveRsp>(
      targets,
      // 将表分类按值带入回调，所有重试都使用同一分类。
      [this, &table, isUnknownTable](KvExecutionContextWrapper &context,
                                     KvBlobInfo &target) -> CoTask<Result<KvRemoveRsp>> {
        // 未知表没有可回退的键映射，提交前需检查目标能否独立定位。
        if (isUnknownTable) {
          // 要求明确的非零物理链和非空元数据版本，缺一就无法按扫描快照安全删除。
          if (!target.chainId || *target.chainId == flat::ChainId(0) || target.meta.etag.empty()) {
            // 返回参数错误，避免拿未配置的映射器推算目标链。
            co_return makeError(StorageClientCode::kInvalidArg,
                                "conditional removal of an unknown table requires an explicit chain and metadata etag");
          }
          // 只接受 CR 或 EC 布局，CR 元数据不能同时携带显式 EC 组。
          if ((target.meta.storageType != StorageType::CR && target.meta.storageType != StorageType::EC) ||
              (target.meta.storageType == StorageType::CR && !target.meta.ec_groups.empty())) {
            // 布局矛盾时拒绝该目标，避免选错清理路径。
            co_return makeError(StorageClientCode::kInvalidArg,
                                "conditional removal has inconsistent storage metadata");
          }
          // 对每个显式组核对片数与偏移，空列表仍可表示隐式 EC 布局。
          for (const auto &group : target.meta.ec_groups) {
            // 数据片数不能为零，轮转偏移必须小于数据片与校验片总数。
            if (group.ecDataFragments == 0 || group.ecOffset >= group.totalFragments()) {
              // 拒绝无法索引的组，防止删掉元数据后才发现分片布局无效。
              co_return makeError(StorageClientCode::kInvalidArg, "conditional removal has an invalid EC group");
            }
          }
        }
        // 校验通过后直接用目标元数据构造删除，不额外读取当前版本。
        co_return co_await removeConditionalImpl(context, table, target);
      },
      // 以目标键区分不同的条件删除事务。
      [](const KvBlobInfo &target) { return fmt::format("removeCond {}", target.key); },
      config,
      KvApiType::kRemoveCond,
      // 将调用方给定的微秒超时传给事务重试策略。
      timeout_us,
      // 只有未知表跳过 CR 链表预解析，已配置表即使每项都带链号也要先查到链表。
      !isUnknownTable /*resolveCrChains*/);
  // 统计本批目标总数，包含参数被拒绝的条目。
  num_blobs.addSample(targets.size(), tags);
  // 逐项统计最终错误，调用方仍能逐个查看成功与失败。
  for (const auto &result : results) {
    // 区分过期版本、访问时间冲突及其他拒绝原因。
    if (!result) num_failed_blobs.addSample(1, errorTagSet(tags, result.error().code()));
  }
  // GC 工作线程按输入顺序将成功项计为驱逐，失败项计为跳过。
  co_return results;
}

// ============================================================================
// removeConditionalImpl — conditional delete (caller provides metadata)
// ============================================================================

// 用扫描方给出的元数据限定同链删除，版本或访问条件变化时保留当前对象。
CoTask<Result<KvRemoveRsp>> KvCacheClient::removeConditionalImpl(KvExecutionContextWrapper &context,
                                                                 const std::string &table,
                                                                 KvBlobInfo &target) {
  // 未携带链号的已配置表需要使用事务绑定的选链配置。
  const auto &config = context.config;
  // 此处 validate 只检查键的一致性，不会重新查询目标版本。
  CO_RETURN_ON_ERROR(target.validate());

  // 物理键包含表名前缀，删除操作与写入使用同一命名空间。
  auto physicalKey = makePhysicalKey(table, target.key.key);

  // 两种定位方式最终都需要同一条 CR 链提交原子更新。
  flat::ChainId crChainId;
  // 扫描所得目标优先沿用实际发现对象的链。
  if (target.chainId) {
    // 显式链号使未知表也能在没有映射器的情况下删除。
    crChainId = *target.chainId;
  } else {
    // 无显式链号时根据表配置、键及事务持有的链表重新定位。
    auto crChainResult = getCRChain(table, target.key, config, *context.crChains);
    // 选链失败时没有任何块被提交删除。
    CO_RETURN_ON_ERROR(crChainResult);
    // 后续各操作必须使用同一个链号，才能放入同链原子批。
    crChainId = crChainResult->chainId;
  }
  // 生成统一对象号，元数据、数据和回收记录只在类型前缀上不同。
  auto blobId = blobKeyToChunkId(physicalKey);

  // 重试仍沿用调用方的版本和访问上限，成功时才把这份快照移入响应。
  auto &meta = target.meta;

  // Record secondary access time age for observability.
  {
    // flushEvictBatch 把主次时间都设为扫描起始秒，此时下方采样的是扫描至今的时长。
    auto secondaryTs = meta.accessTimestamp.secondaryTs();
    // 零值没有可计算的次访问年龄。
    if (secondaryTs != 0) {
      // 取当前 UTC 时间作为年龄计算基准。
      auto now = UtcClock::now();
      // 将秒换算为微秒后再相减，保留负值以识别未来时间。
      auto ageUs = now.toMicroseconds() - static_cast<int64_t>(secondaryTs) * 1'000'000;
      // 快照时间在未来时跳过观测，不因此中止删除。
      if (ageUs >= 0) {
        // 将非负微秒差包装成指标使用的时长。
        auto age = Duration(std::chrono::microseconds(ageUs));
        // 按表记录条件删除所见的次访问年龄。
        remove_secondary_age.addSample(age, context.ioTagCache.opTagSet);

        // 获取近期访问日志的年龄范围，不改变存储端删除条件。
        auto threshold = kvConfig_.remove_log_recent_secondary_age();
        // 根键选普通概率与根专用概率的较大值，其他深度沿用普通概率。
        auto prob = meta.depth == 0 ? std::max(kvConfig_.remove_log_recent_secondary_prob(),
                                               kvConfig_.remove_log_recent_secondary_prob_root())
                                    : kvConfig_.remove_log_recent_secondary_prob();
        // 只有启用时间窗口、年龄落在窗口内且抽样命中时才记日志。
        if (threshold.count() > 0 && age < threshold && folly::Random::randDouble01() < prob) {
          XLOGF(INFO,
                "removeCond key={} chainId={} size={} secondaryTs age={}",
                target.key,
                crChainId,
                meta.length,
                age);
        }
      }
    }
  }

  // CR 布局的数据块与元数据同链，可在一个原子批中删除。
  if (meta.storageType == StorageType::CR) {
    // 记录进入 CR 删除分支的次数，最终成功与否另由结果确定。
    num_remove_cr.addSample(1, context.ioTagCache.opTagSet);
    // removeCR: atomic delete Meta + Data. A zero-length blob has no DataChunk, but removing a
    // non-existent chunk is a successful no-op in the storage engine, so the unconditional DataChunk
    // delete below is correct for both empty and non-empty blobs.
    // 将两个操作保留到同链更新完成，以便分别核对状态。
    std::vector<UpdateOp> updates;
    // 固定首项为元数据删除，次项为数据删除。
    updates.reserve(2);
    // 非空版本要求匹配，非零访问上限按主次分量分别比较，GC 扫描起点同秒的访问不会因时间被拒绝。
    updates.push_back(
        context.createRemoveUpdate(crChainId, blobId, KvMetaChunk, meta.etag, meta.accessTimestamp.raw()));
    // 数据块不另设版本条件，依靠同批元数据校验保护，空对象也可提交此项。
    updates.push_back(context.createRemoveUpdate(crChainId, blobId, KvDataChunk, ""));

    // 等待同链原子更新完成，队列模式下调度器先写回操作结果，再通过 Baton 唤醒本协程。
    co_await context.multiUpdate({updates.begin(), updates.end()}, false, context.ioTagCache.removeCond_CR);

    // Meta operation is authoritative — if meta succeeds, data must also succeed (multiUpdate atomicity).
    // 首项失败表示本批未能按快照删除，不能返回已删元数据。
    if (!updates[0].status()) {
      XLOGF(WARN,
            "Conditional removeCR key={} chain={} meta remove failed: {}",
            target.key,
            crChainId,
            updates[0].status());
      // 版本已变时继续用同一快照重试没有意义。
      if (updates[0].statusCode() == StorageClientCode::kChunkETagMismatch) {
        // 将已失效的删除目标单独计数。
        num_remove_stale.addSample(1, context.ioTagCache.opTagSet);
        // 转为永久的过期版本错误，避免事务框架按普通版本冲突重试。
        co_return makeError(StorageClientCode::kStaleVersion, "conditional delete: version mismatch");
      }
      // 存储更新时发现元数据已不存在，当前请求没有删到快照所指对象。
      if (updates[0].statusCode() == StorageClientCode::kUpdateChunkNotFound) {
        // 对条件删除明确报告未找到，便于扫描方跳过计数。
        co_return makeError(StorageClientCode::kChunkNotFound, "conditional delete: meta chunk already removed");
      }
      // 访问时间超限等其他错误按原状态返回。
      co_return makeError(updates[0].status());
    }
    // 元数据成功但同批数据删除失败违反原子更新约定，触发致命检查。
    XLOGF_IF(FATAL,
             !updates[1].status(),
             "Conditional removeCR key={} chain={} meta succeeded but data failed: {}",
             target.key,
             crChainId,
             updates[1].status());
    // No GcChunk cleanup for conditional delete (we don't know existingGc).
    // 返回调用方快照，未读取也未接管任何可能共存的回收记录。
    co_return KvRemoveRsp{.removedMeta = std::move(meta), .gcInfo = std::nullopt};
  }

  // storageType == EC
  // removeEC: atomic delete Meta + create GcChunk. ec_groups non-empty → record explicit
  // removingGroups (ec_etag=""); implicit → record implicit etag (started=true).
  //
  // GcChunk uses FailIfExists (conditional delete never readCRs, so it cannot take over an existing
  // GcChunk). This is what makes conditional delete SAFE against an in-progress migration / cleanup
  // residual: it can never promote+clean a live writer's pendingGroup, so it cannot orphan-leak the
  // way force remove could (see removeForceImpl's grace guard). If ANY GcChunk coexists with the blob,
  // the FailIfExists conflicts and the atomic batch aborts — if meta.etag changed it reports
  // kStaleVersion; if the GcChunk already existed the batch returns kChunkAlreadyExists on the GcChunk
  // op, which we convert to kTxnPermanentError (not a transient retry — the caller must retry later or
  // use force remove).
  // EC 分片分布在多条链上，先在 CR 链记录清理任务。
  num_remove_ec.addSample(1, context.ioTagCache.opTagSet);
  // 只从本次快照生成待清理布局，显式组缺少独立版本时沿用对象版本。
  KvCacheGcInfo gcInfo = KvCacheGcInfo::forCleanup(meta, std::nullopt);
  {
    // 将元数据删除和回收记录创建放入同一原子批。
    std::vector<UpdateOp> updates;
    // 操作次序决定下面如何区分元数据冲突和回收记录冲突。
    updates.reserve(2);
    // 以目标版本和调用方提供的访问上限保护可见元数据。
    updates.push_back(
        context.createRemoveUpdate(crChainId, blobId, KvMetaChunk, meta.etag, meta.accessTimestamp.raw()));
    // 仅允许新建内联回收记录，不覆盖未读取过的迁移或写入状态。
    auto gcOp =
        context
            .createInlineWrite(crChainId, blobId, KvGcChunk, gcInfo, UpdateFlags::FailIfExists, ETag(), gcInfo.gcEtag);
    // 回收记录编码失败时整批尚未提交，元数据仍未由本请求删除。
    CO_RETURN_ON_ERROR(gcOp);
    // 将持有内联数据的操作移入第二个槽，等待时保持内容有效。
    updates.push_back(std::move(*gcOp));

    // 同链提交使移除可见版本和留下分片回收依据一起生效。
    co_await context.multiUpdate({updates.begin(), updates.end()}, false, context.ioTagCache.removeCond_EC);

    // Meta operation is authoritative — if meta succeeds, GcChunk must also succeed (multiUpdate atomicity).
    // 元数据项失败时还要检查第二项，识别因同批冲突而中止的情况。
    if (!updates[0].status()) {
      XLOGF(WARN,
            "Conditional removeEC key={} chain={} meta remove failed: {}",
            target.key,
            crChainId,
            updates[0].status());
      // 元数据版本与扫描时不同，优先报告目标过期。
      if (updates[0].statusCode() == StorageClientCode::kChunkETagMismatch) {
        // 按条件删除标签统计已失效的 EC 快照。
        num_remove_stale.addSample(1, context.ioTagCache.opTagSet);
        // 终止对旧快照的自动重试，不触碰新版本分片。
        co_return makeError(StorageClientCode::kStaleVersion, "conditional delete: version mismatch");
      }
      // 元数据已被移除时本次条件删除不能据旧布局继续清理。
      if (updates[0].statusCode() == StorageClientCode::kUpdateChunkNotFound) {
        // 将更新路径缺块转为调用方可识别的未找到。
        co_return makeError(StorageClientCode::kChunkNotFound, "conditional delete: meta chunk already removed");
      }
      // GcChunk FailIfExists conflict: a GcChunk (migration in progress / writeEC /
      // EC→CR overwrite residual) already coexists with this blob. Conditional delete
      // never does readCR, so it cannot safely take over (promote+merge) an existing
      // GcChunk. Fail permanently instead of returning kAbortedByBatch, which would
      // cause the transaction framework to retry indefinitely until GC clears the
      // residual. The caller should retry after GC settles, or use force remove.
      // 若回收记录已存在，首项可能只显示整批中止，真正冲突在第二项。
      if (!updates[1].status() && updates[1].statusCode() == StorageClientCode::kChunkAlreadyExists) {
        // 将创建冲突改为永久错误，默认不重跑事务，flushEvictBatch 会把该目标计为跳过。
        co_return makeError(StorageClientCode::kTxnPermanentError,
                            "conditional delete: GcChunk already exists, retry later or use force remove");
      }
      // 其余失败保留元数据项状态，包括超过扫描访问上限。
      co_return makeError(updates[0].status());
    }
    // 成功删除元数据却没有写入回收依据违反同链原子性。
    XLOGF_IF(FATAL,
             !updates[1].status(),
             "Conditional removeEC key={} chain={} meta succeeded but GcChunk failed: {}",
             target.key,
             crChainId,
             updates[1].status());
  }

  // Best-effort cleanup of EC fragments (implicit + explicit groups) + GcChunk.
  // 元数据删除已成功，再尝试清理分片并按版本删除回收记录。
  auto cleaned = co_await cleanupGcChunk(context, crChainId, blobId, gcInfo);
  // 分片清理报错或失去清理权只告警，不撤销已经提交的逻辑删除。
  if (!cleaned || !*cleaned) {
    XLOGF(WARN, "removeEC key={} chain={}: cleanup incomplete, keeping GcChunk for later GC", target.key, crChainId);
  }
  // 将移除的快照和本次清理计划交回，gcInfo 有值不表示记录仍在存储上。
  co_return KvRemoveRsp{.removedMeta = std::move(meta), .gcInfo = std::move(gcInfo)};
}

// ============================================================================
// removeForceImpl — force delete (read current state, then delete)
// ============================================================================

// 按键强删先读当前元数据和回收状态，发生可重试冲突时由事务框架重新执行。
CoTask<Result<KvRemoveRsp>> KvCacheClient::removeForceImpl(KvExecutionContextWrapper &context,
                                                           const std::string &table,
                                                           KvBlobKey &key) {
  // 沿用本次事务的表映射、写入接管宽限期和访问保护设置。
  const auto &config = context.config;
  // 无效的键或根键关系在任何存储访问前被拒绝。
  CO_RETURN_ON_ERROR(key.validate());

  // 拼接物理表名和逻辑键，确保不同表同名键互不影响。
  auto physicalKey = makePhysicalKey(table, key.key);

  // 强删没有扫描链号，必须通过表映射定位 CR 链。
  auto crChainResult = getCRChain(table, key, config, *context.crChains);
  // 选链错误上交给事务框架，不能按对象缺失处理。
  CO_RETURN_ON_ERROR(crChainResult);
  // 固定本次尝试读取和条件更新的链号。
  auto crChainId = crChainResult->chainId;
  // 构造对象号，供后续按类型定位三个 CR 块及 EC 分片。
  auto blobId = blobKeyToChunkId(physicalKey);

  // Read current state, dispatch based on status.
  // 同链读取元数据和回收记录，不读取数据内容，按二者组合决定删除动作。
  auto crResult = co_await readCR(context, crChainId, blobId, key, kReadMeta | kReadGc);
  // 读取或反序列化失败时无可靠版本可用，停止本次尝试。
  CO_RETURN_ON_ERROR(crResult);

  // MetaChunk not found — blob is not visible.
  // 元数据缺失说明对象当前不可见，仍可能留下回收记录或尚未提交的写。
  if (!crResult->meta) {
    // 有回收记录时根据写入状态决定是否协助清理。
    if (crResult->gcInfo) {
      // 借用刚读到的回收状态，特别是接管时需要比较的 gcEtag。
      auto &gc = *crResult->gcInfo;
      // 没有在写隐式版本和待提交组时可以直接帮助完成残留清理。
      if (!gc.hasActiveWriterSuspect()) {
        // Cleanable GcChunk (implicit started and/or explicit removingGroups) — help clean up.
        XLOGF(DBG1, "Force remove key={} chain={}: already in deletion, helping cleanup", key, crChainId);
        // 等待尽力清理并忽略其结果，对象在进入该分支前已不可见。
        IGNORE_RESULT(co_await cleanupGcChunk(context, crChainId, blobId, gc));  // best-effort
        // 返回协助处理的记录，空 removedMeta 表示本次没有删除可见版本。
        co_return KvRemoveRsp{.removedMeta = std::nullopt, .gcInfo = gc};
      }
      // Active-writer suspect (implicit not started, or pendingGroups). If the GcChunk is older
      // than the takeover threshold the writer is likely dead — take over and clean up.
      // Force remove always uses the conservative preempt_inprogress_write_after, NOT the small
      // overwrite_in_progress_after: that small window is justified only for an in-place OVERWRITE
      // (it CAS-overwrites the old fragments, so winning the race leaves no garbage). Force remove
      // writes no new data, so it gets no such benefit — preempting any in-progress writer too early
      // is purely destructive and racy (out-of-place writer → orphan leak; in-place writer → it may
      // still commit afterwards and the blob reappears). So wait until the writer is almost surely dead.
      // 对可能在写的记录按当前 UTC 时间估算其存续时长。
      auto now = UtcClock::now();
      // 使用记录时间计算有符号微秒差，避免未来时间被当作超时。
      int64_t age = now.toMicroseconds() - gc.timestamp.toMicroseconds();
      // 强删使用独立的接管宽限期，不套用原地覆盖的等待时间。
      auto threshold = config.preempt_inprogress_write_after;
      // 无可见元数据时必须阈值为正且已到期才尝试接管，零值不接管。
      if (threshold.count() > 0 && age >= threshold.asUs().count()) {
        XLOGF(DBG1,
              "Force remove key={} chain={}: stale in-progress GcChunk (age={}us), taking over",
              key,
              crChainId,
              age);
        // 将待提交组移入待删组，更新隐式状态、时间和回收版本。
        auto promoted = gc.promotedForCleanup();
        // 仅当旧回收版本仍匹配才允许写入新清理状态。
        auto casOpResult =
            context
                .createInlineWrite(crChainId, blobId, KvGcChunk, promoted, UpdateFlags{}, gc.gcEtag, promoted.gcEtag);
        // 编码失败直接返回错误，此时还没有发起条件写。
        CO_RETURN_ON_ERROR(casOpResult);
        // 将持有内联数据的写操作保留到异步提交结束。
        auto casOp = std::move(*casOpResult);
        // 等待同链比较更新，确认接管成功后才能动分片。
        co_await context.multiUpdate({&casOp, 1}, false, context.ioTagCache.removeForce_startGC);
        // 只有操作状态成功时本地生成的新版本才可用于清理。
        if (casOp.status()) {
          // 使用接管后的版本清理，失败不会改变当前对象不可见的结论。
          IGNORE_RESULT(co_await cleanupGcChunk(context, crChainId, blobId, promoted));  // best-effort
          // 将新回收记录交回调用方，仍然没有实际移除的元数据。
          co_return KvRemoveRsp{.removedMeta = std::nullopt, .gcInfo = promoted};
        }
        // CAS failure means someone else took over — fine, treat as success.
      }
    }

    // No GcChunk → blob doesn't exist.
    // GcChunk handled above (cleanable or stale taken over).
    // Active-writer suspect, recent → active writer, blob not visible → treat as not existing.
    // All cases: return OK (idempotent delete).
    // 无记录、未达到接管条件或接管写返回任何失败状态都计为缺失，后者不会触发外层事务重试。
    num_remove_not_found.addSample(1, context.ioTagCache.opTagSet);
    // 客户端内部按幂等成功返回空响应，库接口据此报告未找到。
    co_return KvRemoveRsp{};
  }

  // MetaChunk exists — dispatch based on storage type.
  // 可见对象以本轮读回的元数据版本为删除条件，避免误删并发覆盖后的对象。
  auto &meta = *crResult->meta;

  // A LIVE blob coexisting with an active-writer-suspect GcChunk means a foreign OUT-OF-PLACE write is
  // in progress on disjoint chains while the blob stays readable — only migration does this
  // (live Meta(implicit,E_old) + GcChunk{pendingGroups=[{G_new,E_new}]}). The EC removal
  // below would forCleanup, promoting that pendingGroup into removingGroups and
  // cleaning the (not-yet-fully-written) C_new fragments + dropping the GcChunk — but the migration
  // writer does not learn it was preempted until its commit CAS fails, so it keeps writing C_new
  // fragments afterward that nothing references → permanent orphan leak (GC only scans GcChunks).
  // Honor the same grace window writeImpl applies before preempting an out-of-place writer; after it
  // the writer is almost surely dead/aborted (or migration committed → blob is per-blob on retry) and
  // takeover is safe. Mirrors the !meta branch's preempt_inprogress_write_after gate.
  // 可见版本与疑似在写记录共存时，迁移可能仍在向其他链写入新片。
  if (crResult->gcInfo && crResult->gcInfo->hasActiveWriterSuspect()) {
    // 在准备合并清理记录前检查这次写入是否仍处于宽限期。
    auto now = UtcClock::now();
    // 用回收记录时间判断写入年龄，而非可见对象的创建时间。
    int64_t age = now.toMicroseconds() - crResult->gcInfo->timestamp.toMicroseconds();
    // 采用强删接管阈值，保护可能仍在生成分片的迁移。
    auto threshold = config.preempt_inprogress_write_after;
    // 有元数据时仅正阈值且未到期才阻止强删，零阈值会继续向下执行。
    if (threshold.count() > 0 && age < threshold.asUs().count()) {
      // 记录因正在写入而拒绝的删除请求。
      num_remove_skipped_in_progress.addSample(1, context.ioTagCache.opTagSet);
      // 返回永久写冲突，避免清掉迁移记录后又有迟到的分片写入。
      co_return makeError(StorageClientCode::kWriteConflict,
                          "in-progress out-of-place write (migration) too recent to force-remove");
    }
  }

  // Record secondary access time age for observability.
  {
    // 从本轮读回的元数据取次访问时间，与后面的删除保护条件分开观测。
    auto secondaryTs = meta.accessTimestamp.secondaryTs();
    // 未记录次访问时间时跳过年龄采样。
    if (secondaryTs != 0) {
      // 获取计算已访问时长所需的 UTC 时间。
      auto now = UtcClock::now();
      // 将次访问秒数转为微秒再求差，避免混用单位。
      auto ageUs = now.toMicroseconds() - static_cast<int64_t>(secondaryTs) * 1'000'000;
      // 不将未来访问时间作为负时长上报。
      if (ageUs >= 0) {
        // 以微秒精度构造可与日志窗口比较的时长。
        auto age = Duration(std::chrono::microseconds(ageUs));
        // 记录按键强删观察到的次访问年龄。
        remove_secondary_age.addSample(age, context.ioTagCache.opTagSet);

        // 读取近期访问日志阈值，实际拒绝条件由表的最小访问年龄决定。
        auto threshold = kvConfig_.remove_log_recent_secondary_age();
        // 根节点采用两种配置中较高的采样概率，便于观察根键被删除的情况。
        auto prob = meta.depth == 0 ? std::max(kvConfig_.remove_log_recent_secondary_prob(),
                                               kvConfig_.remove_log_recent_secondary_prob_root())
                                    : kvConfig_.remove_log_recent_secondary_prob();
        // 仅在正时间窗口内按概率打印，未命中采样也继续检查删除条件。
        if (threshold.count() > 0 && age < threshold && folly::Random::randDouble01() < prob) {
          XLOGF(INFO, "removeForce key={} chainId={} size={} secondaryTs age={}", key, crChainId, meta.length, age);
        }
      }
    }
  }

  // Compute maxAccessTimestamp for force remove access time protection.
  // 默认传零使块引擎跳过访问时间校验，版本比较仍然保留。
  uint64_t forceRemoveMaxAccessTs = 0;
  // 表配置了正的最小访问年龄时才计算允许删除的最晚访问秒数。
  if (config.force_remove_min_access_age.count() > 0) {
    // 以本轮当前时间为基准，事务重试会重新计算截止秒。
    auto now = UtcClock::now();
    // 从当前秒数减去保护期并将负数截到零，防止无符号转换绕回。
    auto cutoffSec = static_cast<uint32_t>(
        std::max<int64_t>(0, now.toSeconds() - config.force_remove_min_access_age.asSec().count()));
    // 高低各 32 位填入同一截止秒，若截到零则块引擎跳过时间校验，下方本地预检仍执行。
    forceRemoveMaxAccessTs = (static_cast<uint64_t>(cutoffSec) << 32) | cutoffSec;

    // Client-side early rejection: skip the multiUpdate round trip if the locally-read
    // access timestamp already exceeds the cutoff.
    // 取元数据中记录的主访问秒数，提前识别近期数据读取。
    auto primaryTs = meta.accessTimestamp.primaryTs();
    // 次访问时间也可能因只读元数据的检查请求而推进。
    auto secondaryTs = meta.accessTimestamp.secondaryTs();
    // 任一分量严格晚于截止秒即拒绝，等于边界仍允许提交。
    if (primaryTs > cutoffSec || secondaryTs > cutoffSec) {
      // 将本地提前拦截计入强删访问保护指标。
      num_remove_force_access_protected.addSample(1, context.ioTagCache.opTagSet);
      // 返回与存储端检查相同的时间冲突码，省去一次更新往返。
      co_return MAKE_ERROR_F(StorageClientCode::kChunkAccessTimestampMismatch,
                             "force remove rejected: blob accessed too recently, key={}",
                             key);
    }
  }

  // CR 对象可在元数据所在链同时移除数据块。
  if (meta.storageType == StorageType::CR) {
    // 记录进入强删 CR 路径的尝试。
    num_remove_cr.addSample(1, context.ioTagCache.opTagSet);
    // removeCR: atomic delete Meta + Data. A zero-length blob has no DataChunk, but removing a
    // non-existent chunk is a successful no-op in the storage engine, so the unconditional DataChunk
    // delete below is correct for both empty and non-empty blobs.
    // 保存同链两个删除操作，等批量结果返回后再检查。
    std::vector<UpdateOp> updates;
    // 固定下标零为带保护条件的元数据项。
    updates.reserve(2);
    // 同时提交本轮所读版本和访问上限，覆盖读后到提交前的并发变化。
    updates.push_back(context.createRemoveUpdate(crChainId, blobId, KvMetaChunk, meta.etag, forceRemoveMaxAccessTs));
    // 数据块跟随元数据原子删除，空版本表示不额外校验数据版本。
    updates.push_back(context.createRemoveUpdate(crChainId, blobId, KvDataChunk, ""));

    // 等待同链批次完成，操作状态由事务执行上下文写回。
    co_await context.multiUpdate({updates.begin(), updates.end()}, false, context.ioTagCache.removeForce_CR);

    // 更新时才发现元数据已消失，说明无需继续按键重试。
    if (updates[0].statusCode() == StorageClientCode::kUpdateChunkNotFound) {
      // Meta already removed by concurrent delete — blob is gone, no need to retry.
      // 幂等返回空响应，不声称移除了本轮曾读到的版本。
      co_return KvRemoveRsp{};
    }
    // 本地预检通过后仍可能有新访问，存储端会再次检查非零上限。
    if (updates[0].statusCode() == StorageClientCode::kChunkAccessTimestampMismatch) {
      // 将存储端拦截也计入同一个保护指标。
      num_remove_force_access_protected.addSample(1, context.ioTagCache.opTagSet);
      // 明确返回访问时间冲突，防止按普通版本竞争继续强删。
      co_return MAKE_ERROR_F(StorageClientCode::kChunkAccessTimestampMismatch,
                             "force remove rejected: blob accessed too recently, key={}",
                             key);
    }
    // 检查两项结果，确保整批成功后才开始协助回收旧分片。
    for (auto &update : updates) {
      // 任一操作失败就停止本次删除尝试。
      if (!update.status()) {
        // CAS failed — force delete retries via transaction framework.
        // 版本不匹配会由事务包装层转换为等待重试，下一轮重新读当前状态。
        co_return makeError(update.status());
      }
    }

    // Best-effort GcChunk cleanup (EC→CR transition residual: implicit and/or explicit groups).
    // The GcChunk must have no active writer suspect — cleanupGcChunk enforces this with DFATAL.
    // Unlike the EC path below, the CR path has no takeover (forCleanup with existingGc) logic, because
    // Meta(CR) + GcChunk(hasActiveWriterSuspect) should not coexist in normal operation. The
    // upstream guard at L364 would return kWriteConflict for recent active-writer GcChunks, but
    // when preempt_inprogress_write_after is zero (default) or age exceeds the threshold, the
    // guard falls through. Skip cleanup rather than DFATAL — GC will handle it eventually.
    // CR 路径只帮助清理无在写迹象的旧 EC 残留，其他记录留给扫描接管。
    if (crResult->gcInfo && !crResult->gcInfo->hasActiveWriterSuspect()) {
      // 等待残留清理结束，但不让其结果覆盖已成功的 CR 删除。
      IGNORE_RESULT(co_await cleanupGcChunk(context, crChainId, blobId, *crResult->gcInfo));  // best-effort
    }
    // 返回本轮删除的元数据和观察到的回收状态，即使本轮跳过了清理。
    co_return KvRemoveRsp{.removedMeta = std::move(meta), .gcInfo = std::move(crResult->gcInfo)};
  }

  // storageType == EC
  // Meta(EC) + GcChunk same-chain coexistence is only diagnosed (logged) by readCR, never enforced;
  // the real safety net is the fragment-delete Meta-reference check.
  // 记录读取时是否已有 GcChunk，决定随后按旧版本更新还是仅允许新建。
  bool hadExistingGc = crResult->gcInfo.has_value();
  // 统计本次按键强删进入 EC 分支。
  num_remove_ec.addSample(1, context.ioTagCache.opTagSet);

  // Build the GcChunk recording everything to clean: this meta's own EC location, plus any
  // residual (removingGroups / implicit slot) from a prior overwrite (merged in).
  // 合并当前布局和旧记录的待删、待提交组，当前无隐式组时接入旧隐式版本。
  KvCacheGcInfo gcInfo = KvCacheGcInfo::forCleanup(meta, crResult->gcInfo);
  {
    // 同链提交元数据删除与合并后的清理计划，跨链删片留到提交之后。
    std::vector<UpdateOp> updates;
    // 预留两个固定位置以分别判断元数据与回收记录的状态。
    updates.reserve(2);
    // 提交本轮读到的版本，非零访问上限还可拦截预读后推进到截止秒之后的访问。
    updates.push_back(context.createRemoveUpdate(crChainId, blobId, KvMetaChunk, meta.etag, forceRemoveMaxAccessTs));
    // GcChunk: CAS-update if one already exists (relaxed coexistence), else FailIfExists create.
    // 创建内联回收写操作，写入新 gcEtag 供后续复查及收尾使用。
    auto gcOp2 = context.createInlineWrite(crChainId,
                                           blobId,
                                           KvGcChunk,
                                           gcInfo,
                                           // 先前没有记录时要求创建时仍不存在，防止覆盖并发写入的新记录。
                                           hadExistingGc ? UpdateFlags{} : UpdateFlags::FailIfExists,
                                           // 先前已有记录时必须匹配读回的回收版本，防止接管过期状态。
                                           hadExistingGc ? crResult->gcInfo->gcEtag : ETag(),
                                           gcInfo.gcEtag);
    // 无法序列化清理计划时不提交元数据删除。
    CO_RETURN_ON_ERROR(gcOp2);
    // 将清理计划连同内联缓冲区交给同一个更新批次。
    updates.push_back(std::move(*gcOp2));

    // 等待同链原子更新返回，随后依据两个操作的实际状态决定是否继续删片。
    co_await context.multiUpdate({updates.begin(), updates.end()}, false, context.ioTagCache.removeForce_EC);

    // 元数据已被并发删除时仍需查看本次回收写是否成功。
    if (updates[0].statusCode() == StorageClientCode::kUpdateChunkNotFound) {
      // Meta already removed by concurrent delete.
      // 回收写也失败时没有本次成功写入的版本可用于清理。
      if (!updates[1].status()) {
        // GcChunk write also failed — another remover handles cleanup.
        // 视为对象已经消失，返回幂等成功并跳过分片删除。
        co_return KvRemoveRsp{};
      }
      // GcChunk was created/updated by us — fall through to best-effort cleanup below.
    // 存储端发现主或次访问时间超限时保留对象，拒绝本次强删。
    } else if (updates[0].statusCode() == StorageClientCode::kChunkAccessTimestampMismatch) {
      // 记录在 EC 提交阶段触发的访问保护。
      num_remove_force_access_protected.addSample(1, context.ioTagCache.opTagSet);
      // 将访问冲突明确交回调用方，避免按版本竞争重试。
      co_return MAKE_ERROR_F(StorageClientCode::kChunkAccessTimestampMismatch,
                             "force remove rejected: blob accessed too recently, key={}",
                             key);
    } else {
      // 常规路径逐项确认元数据删除及回收写都成功。
      for (auto &update : updates) {
        // 任何一项失败都不能凭本地生成的计划启动删片。
        if (!update.status()) {
          // CAS/FailIfExists failed — force delete retries via transaction framework.
          // 版本或创建冲突可触发事务重试，重新读取并合并最新回收状态。
          co_return makeError(update.status());
        }
      }
    }
  }

  // Best-effort cleanup of EC fragments (implicit + explicit groups) + GcChunk.
  // 回收写已成功，即使元数据项报告更新时缺块，也会按合并后的记录尝试删片。
  auto cleaned = co_await cleanupGcChunk(context, crChainId, blobId, gcInfo);
  // 清理出错或遇到竞争只记录告警，后续扫描可重新处理仍存在的记录。
  if (!cleaned || !*cleaned) {
    XLOGF(WARN, "Force removeEC key={} chain={}: cleanup incomplete, keeping GcChunk for later GC", key, crChainId);
  }
  // removedMeta 取自本轮预读，库接口据此报告成功，不要求逐片确认物理删除。
  co_return KvRemoveRsp{.removedMeta = std::move(meta), .gcInfo = std::move(gcInfo)};
}

}  // namespace hf3fs::kvcache
