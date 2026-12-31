#include <algorithm>
#include <folly/experimental/coro/Collect.h>
#include <folly/logging/xlog.h>
#include <unordered_map>
#include <vector>

#include "client/kvcache/KvCacheBlobMeta.h"
#include "client/kvcache/KvCacheClient.h"
#include "client/kvcache/KvCacheKey.h"
#include "client/kvcache/Metrics.h"
#include "common/serde/Serde.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "fbs/storage/Common.h"

namespace hf3fs::kvcache {

// ============================================================================
// listBlobs — public list entry point
//
// Supports multi-target listing: when targetIds has multiple elements,
// lists from each target in parallel and merges results by key,
// taking max access timestamp per blob.
// ============================================================================

// 在指定链上列举已配置表的一页对象，可合并多个副本观测到的时间。
CoTryTask<KvBlobList> KvCacheClient::listBlobs(const std::string &table,
                                               flat::ChainId chainId,
                                               std::optional<ListCursor> cursor,
                                               uint32_t maxResults,
                                               std::vector<flat::TargetId> targetIds,
                                               std::optional<uint64_t> timeout_us) {
  // 先检查表名并取得本次操作持有的共享表配置。
  auto configResult = validateAndGetConfig(table);
  // 名称非法或找不到配置时无需创建列举事务。
  CO_RETURN_ON_ERROR(configResult);
  // 共享指针留在父协程中，所有子任务结束前配置引用一直有效。
  auto &config = **configResult;

  // 按表取列举接口的标签，多个副本共用同一次外层调用统计。
  const auto &ioTagCache = config.ioTagCaches[static_cast<size_t>(KvApiType::kListBlobs)];
  // 计时范围包含等待各个副本和本地合并。
  monitor::ScopedLatencyWriter overallLat(overall_latency, ioTagCache.opTagSet);
  // 按入口调用计数，副本数量不放大请求数。
  num_ops.addSample(1, ioTagCache.opTagSet);

  // Shared request type and listing lambda
  // 每个目标持有自己的分页参数，事务重试可以重用同一次请求。
  struct ListReq {
    // 链由调用方指定，无需用某个对象的键重新映射。
    flat::ChainId chainId;
    // 首次为空，续页时保存上页给出的元数据块排他上界。
    std::optional<ListCursor> cursor;
    // 单个目标最多请求的块数，损坏记录可能使对象数更少。
    uint32_t maxResults;
    // 留空时由存储客户端选副本，指定时只接受该服务目标。
    std::optional<flat::TargetId> targetId;
  };

  // 请求按值进入子协程，表名和配置借用到父协程收齐结果为止。
  auto listOneTarget = [this, &table, &config, timeout_us](ListReq req) -> CoTask<Result<KvBlobList>> {
    // 每个目标单独启动事务，底层读重试和整页事务重试各有预算。
    auto results = co_await startTransactions<ListReq, KvBlobList>(
        // 用单元素视图把协程内的请求交给批量事务框架。
        std::span<ListReq>{&req, 1},
        // 每次尝试使用框架提供的上下文，保留原页边界供重试。
        [this, &table](KvExecutionContextWrapper &context, ListReq &r) -> CoTask<Result<KvBlobList>> {
          // 等待本次列举完成，错误由事务框架决定是否重试。
          co_return co_await listBlobsImpl(context, table, r.chainId, r.cursor, r.maxResults, r.targetId);
        },
        // 失败日志以链号标识这次扫描。
        [](const ListReq &r) { return fmt::format("list chain={}", r.chainId); },
        // 使用入口取得的配置确定用户身份和事务参数。
        config,
        // 列举已指定链，事务策略跳过按键解析 CR 链表。
        KvApiType::kListBlobs,
        // 正值按微秒收紧各层重试时限，零或未指定时沿用配置。
        timeout_us);
    // 单请求对应唯一结果，保留最后一次尝试的错误或整页对象。
    co_return std::move(results[0]);
  };

  // --- Single target (0 or 1 targetIds) ---
  // 无指定副本或只指定一个时，无需建立并行任务或合并时间。
  if (targetIds.size() <= 1) {
    // GC 首轮列举不指定目标，存储客户端默认选链头，补查访问时间时则逐次指定一个副本。
    auto targetId = targetIds.empty() ? std::nullopt : std::optional(targetIds[0]);
    // 此分支只有一个消费者，可以移交原游标。
    auto r = co_await listOneTarget(ListReq{chainId, std::move(cursor), maxResults, targetId});
    // 单目标失败时直接保留具体错误码。
    CO_RETURN_ON_ERROR(r);
    // 成功页连同其原始续扫位置一起返回。
    co_return std::move(*r);
  }

  // --- Multi-target: parallel list + merge ---
  // 取得当前执行器，让各个副本查询可并发等待。
  auto executor = co_await folly::coro::co_current_executor;
  // 各任务返回独立结果，汇合前不共享可写的对象页。
  std::vector<folly::coro::TaskWithExecutor<Result<KvBlobList>>> tasks;
  // 按传入的目标数预留任务位置。
  tasks.reserve(targetIds.size());

  // 按输入顺序安排每个目标，结果下标也用于关联失败日志。
  for (auto tid : targetIds) {
    // 闭包各自复制游标，某个任务移走自己的副本不会影响其他目标。
    tasks.push_back(folly::coro::co_invoke([listOneTarget, chainId, cursor, maxResults, tid]() mutable
                                           -> CoTask<Result<KvBlobList>> {
                      // 每个副本从相同边界请求相同数量的块。
                      co_return co_await listOneTarget(
                          ListReq{chainId, std::move(cursor), maxResults, std::optional(tid)});
                    // 将子任务绑定到当前执行器，随后统一等待。
                    }).scheduleOn(executor));
  }

  // 等所有目标完成后才读取各页，合并阶段无需给结果向量加锁。
  auto results = co_await folly::coro::collectAllRange(std::move(tasks));

  // Find the primary result: the target with the largest cursor scanned the
  // smallest range, so its blob list is the most conservative (all blobs are
  // above its cursor). Use it as the base. Targets without a cursor completed
  // the full scan — any can serve as primary if no target has a cursor.
  // 越界下标表示尚未选到成功页，区别于成功但没有对象的空页。
  size_t primaryIdx = results.size();  // invalid sentinel
  // 暂无续页边界，所有成功目标都扫完时保持为空。
  std::optional<ListCursor> maxCursor;

  // 第一遍只选基准页和共同续扫位置，不拼接不同副本的键集。
  for (size_t ti = 0; ti < results.size(); ti++) {
    // 单个目标失败只告警，仍可由其他成功目标提供结果。
    if (!results[ti]) {
      XLOGF(WARN,
            "listBlobs multi-target: target {} on chain {} failed: {}",
            targetIds[ti],
            chainId,
            results[ti].error());
      // 失败项没有可比较的页边界。
      continue;
    }
    // 借用成功页，稍后还需读取其中的对象时间。
    auto &blobList = *results[ti];
    // 只比较实际返回的游标，缺少游标也可能是整页都未能解码。
    if (blobList.nextCursor) {
      // 按原始块号取最大值，相等时保留输入靠前的目标，与各任务完成先后无关。
      if (!maxCursor || blobList.nextCursor->chunkIdEnd > maxCursor->chunkIdEnd) {
        // 若一个边界是另一个的前缀，较长的块号更大，但短键在存储扫描中反而先出现。
        maxCursor = blobList.nextCursor;
        // 基准键集合始终来自提供该边界的同一页。
        primaryIdx = ti;
      }
    // 暂以首个无游标的成功页为基准，即使该页为空也不按对象数另选。
    } else if (primaryIdx == results.size()) {
      // No cursor (full scan completed) — use as fallback primary
      // 后面若出现带游标的成功页，仍会替换这一候选。
      primaryIdx = ti;
    }
  }

  // 遍历后仍无基准说明所有目标都失败了。
  if (primaryIdx == results.size()) {
    // 多目标全败统一报服务端错误，逐目标原因留在前面的日志中。
    co_return MAKE_ERROR_F(StorageClientCode::kServerError,
                           "listBlobs: all {} targets on chain {} failed",
                           targetIds.size(),
                           chainId);
  }

  // Build timestamp lookup from all non-primary targets.
  // key → (max primaryTs, max secondaryTs, max createTime)
  // 分开保存两个访问时间分量和创建时间，三者可能来自不同副本。
  struct MergedTs {
    // 高三十二位记录读操作的 UTC 纪元秒数，零表示没有记录该时间。
    uint32_t primaryTs = 0;
    // 低三十二位记录检查操作的 UTC 纪元秒数，可来自另一个副本。
    uint32_t secondaryTs = 0;
    // 记录同键对象在其他成功页上的最晚创建时间。
    UtcTime createTime;
  };
  // 一次调用只涉及一张表和一条链，按逻辑键聚合，不区分版本标签。
  std::unordered_map<std::string, MergedTs> tsMap;

  // 第二遍从其余成功页收集时间，基准页留到最后处理。
  for (size_t ti = 0; ti < results.size(); ti++) {
    // 跳过基准和失败项，避免读取错误结果。
    if (ti == primaryIdx || !results[ti]) continue;
    // 逐个汇集该副本实际返回的对象。
    for (auto &blob : results[ti]->blobs) {
      // 首次遇到这个二进制键时创建独立的时间累积项。
      auto &ts = tsMap[blob.key.key];
      // 只比较主访问秒数，不能直接比较整个打包值。
      ts.primaryTs = std::max(ts.primaryTs, blob.meta.accessTimestamp.primaryTs());
      // 次访问时间可能在另一副本更新，单独保留最大值。
      ts.secondaryTs = std::max(ts.secondaryTs, blob.meta.accessTimestamp.secondaryTs());
      // 创建时间也只向较新值推进。
      if (blob.meta.createTime > ts.createTime) {
        // 留下最新观测，稍后还要与基准页比较。
        ts.createTime = blob.meta.createTime;
      }
    }
  }

  // Use primary's blob list as base, merge timestamps from other targets.
  // 结果的键、顺序和非时间字段都以选定的基准页为准。
  KvBlobList merged;
  // 所有成功目标都没有游标时，合并结果也不再续扫。
  merged.nextCursor = maxCursor;  // largest cursor = most conservative
  // 直接修改基准页里的时间，随后逐项移交给输出。
  auto &primaryBlobs = results[primaryIdx]->blobs;
  // 只在其他副本出现的键不会扩充结果。
  merged.blobs.reserve(primaryBlobs.size());

  // 按基准页顺序输出，即使其他副本上的同键创建时间更晚也不替换基准版本。
  for (auto &blob : primaryBlobs) {
    // 查找同键在其他副本上的时间观测。
    auto it = tsMap.find(blob.key.key);
    // 只有其他成功页也包含此键时才更新三个时间字段。
    if (it != tsMap.end()) {
      // 取出其他副本分别累积的三个最大值。
      auto &ts = it->second;
      // 把基准副本也纳入主访问时间比较。
      auto mergedPrimary = std::max(blob.meta.accessTimestamp.primaryTs(), ts.primaryTs);
      // 独立补齐次访问时间，供条件删除检查访问状态。
      auto mergedSecondary = std::max(blob.meta.accessTimestamp.secondaryTs(), ts.secondaryTs);
      // 先扩宽再左移，将主秒数放在高位、次秒数放在低位。
      blob.meta.accessTimestamp = AccessTimestamp((static_cast<uint64_t>(mergedPrimary) << 32) | mergedSecondary);
      // 仅在其他副本创建时间更晚时替换基准值。
      if (ts.createTime > blob.meta.createTime) {
        // 只改创建时间，版本标签和访问次数仍来自基准页。
        blob.meta.createTime = ts.createTime;
      }
    }
    // 每个基准对象只移入一次，其他副本不单独输出。
    merged.blobs.push_back(std::move(blob));
  }

  // 向调用者交付合并页，部分失败不会附加在成功结果中。
  co_return std::move(merged);
}

// ============================================================================
// listBlobsImpl — list MetaChunks on a chain
//
// The underlying listChunks scans [begin, end) from back to front (largest →
// smallest).  On first call (cursor == nullopt), we scan the full MetaChunk
// range [0x11, 0x12).  On subsequent calls, the cursor carries the exclusive
// upper bound from the previous page so we continue where we left off.
//
// Results are returned in natural descending order (largest key first).
// ============================================================================

// 在单次事务尝试内查询本表元数据块，并将可解码记录转成对象页。
CoTryTask<KvBlobList> KvCacheClient::listBlobsImpl(KvExecutionContextWrapper &context,
                                                   const std::string &table,
                                                   flat::ChainId chainId,
                                                   std::optional<ListCursor> cursor,
                                                   uint32_t maxResults,
                                                   std::optional<flat::TargetId> targetId) {
  // Build table-scoped scan range for MetaChunks.
  // MetaChunk ID = 0x11 + physicalKey = 0x11 + table + ':' + logicalKey
  // Scan range: [0x11 + table + ':', 0x11 + table + ';')
  // ';' is the character after ':', so this covers all keys with this table prefix.
  // 构造本表物理键共有的最短元数据标识。
  std::string beginStr;
  // 用元数据类型过滤掉数据、回收和纠删码分片块。
  beginStr.push_back(static_cast<char>(KvMetaChunk));
  // 表名已由入口校验，不会内含分隔符。
  beginStr.append(table);
  // 追加冒号，避免把表名以本表名开头的其他表也纳入。
  beginStr.push_back(':');
  // 下界在后续各页保持不变。
  ChunkId metaBegin(beginStr);

  // 上界与下界共享类型和表名，只改变最后的分隔字节。
  std::string endStr;
  // 上界仍在元数据命名空间内。
  endStr.push_back(static_cast<char>(KvMetaChunk));
  // 限定同一张表，避免首次请求扫到其他表。
  endStr.append(table);
  // 分号紧跟冒号，作为排他端点可覆盖任意逻辑键后缀。
  endStr.push_back(';');  // ':' + 1
  // 保存完整上界供首扫和游标校验共用。
  ChunkId metaEnd(endStr);

  // Validate cursor: chunkIdEnd must be within the table-scoped MetaChunk range.
  // 此入口忽略 inclusive，不能借用未知表扫描返回的包含式游标。
  if (cursor) {
    // 游标必须高于下界且不得超过本表的初始上界。
    if (cursor->chunkIdEnd <= metaBegin || cursor->chunkIdEnd > metaEnd) {
      // 拒绝空区间或越表续扫，不发起存储查询。
      co_return makeError(StorageClientCode::kInvalidArg, "cursor chunkIdEnd out of table MetaChunk range");
    }
  }

  // 首次从表末端下扫，后续从上页留下的边界继续。
  ChunkId chunkIdEnd = cursor ? cursor->chunkIdEnd : metaEnd;

  // 页长限制的是原始块数，传零会被存储客户端的范围校验拒绝。
  auto op = context.createListChunksOp(chainId, metaBegin, chunkIdEnd, maxResults);
  // 显式目标若不在服务副本中，存储路由会返回错误。
  op.preferredTargetId = targetId;
  // 包装器通过事务上下文等待整批结束，批调用本身失败会触发致命检查。
  co_await context.listChunks({&op, 1});

  // 等待结束还需判断这一项是否查询成功。
  if (!op.result.statusCode) {
    // 将单项错误传回事务框架，不能把失败解释为空页。
    co_return makeError(op.result.statusCode.error());
  }

  // 每次尝试单独构造输出，重试不会累加上次的对象。
  KvBlobList blobList;
  // 原始块数是成功解码对象数的上限。
  blobList.blobs.reserve(op.result.chunkMetaVec.size());

  // 旧格式块号逐字节取反后排序，首个不同字节较大的先返回，短键则排在它的扩展键之前。
  for (auto &chunkMeta : op.result.chunkMetaVec) {
    // Extract blobId from the MetaChunk's chunkId (replace 0x11 prefix with 0x10).
    // 保留物理键后缀，仅将类型字节换成对象数据标识。
    auto blobId = getKvBlobId(chunkMeta.chunkId);

    // 每条记录用新的元数据对象接收内联字段和版本信息。
    KvCacheBlobMeta meta;
    // 列举路径在客户端重算内联校验值，再解码树信息。
    auto deserResult = meta.deserializeFromChunkMeta(chainId, chunkMeta);
    // 解码器返回错误时记录具体链和块，其余记录仍可交付。
    if (!deserResult) {
      XLOGF(WARN,
            "listBlobs: failed to deserialize MetaChunk {}@{}: {}",
            chunkMeta.chunkId,
            chainId,
            deserResult.error());
      // 此页不会为损坏项额外补查一条。
      continue;  // Skip corrupted entries.
    }

    // Validate: blobId must have KvDataChunk prefix and key must not be empty.
    // 转换后必须具备数据块前缀，否则触发致命检查。
    XLOGF_IF(FATAL, !isKvBlobId(blobId), "BUG: blobId {} has invalid prefix", blobId);
    // 只有类型字节时没有物理键，无法还原对象身份。
    XLOGF_IF(FATAL, blobId.data().size() <= 1, "BUG: blobId {} has empty key", blobId);

    // Extract key from blobId (strip the 1-byte KvDataChunk prefix to get physical key,
    // then strip the table prefix to get logical key).
    // 去掉类型字节，余下部分仍含表名前缀。
    auto physicalKey = blobId.data().substr(1);
    // 扫描范围已限定表名，按已知前缀长度取回逻辑键。
    auto logicalKey = parsePhysicalKey(physicalKey, table);
    // 从元数据恢复根和深度，版本标签保留在元数据内。
    KvBlobKey key(std::move(logicalKey), meta.root, meta.depth);
    // 带上实际链号，条件删除可直接使用该链。
    blobList.blobs.push_back(KvBlobInfo{std::move(key), std::move(meta), chainId});
  }

  // listChunks returns results from back to front (largest → smallest).
  // Return in natural descending order — no reverse.

  // Pagination: if more chunks exist, set cursor for the next call.
  // back() is the smallest blobId — use its MetaChunkId as the exclusive
  // upper bound for the next scan (listChunks scans downward from chunkIdEnd).
  // 只有服务端提示还有块且本页有有效对象时才续页，整页损坏会失去游标。
  if (op.result.moreChunksInRange && !blobList.blobs.empty()) {
    // 以最后成功解码的对象重建物理键，尾部跳过的坏记录可能再次被扫到。
    auto smallestPhysicalKey = makePhysicalKey(table, blobList.blobs.back().key.key);
    // 恢复带数据类型字节的对象标识。
    auto smallestBlobId = blobKeyToChunkId(smallestPhysicalKey);
    // 换回元数据类型，确保续扫上界与查询区间一致。
    auto smallestMetaChunkId = getKvChunkId(smallestBlobId, KvMetaChunk);
    // 例如页尾为 a 时，排他上界会跳过排在 a 之后的 ab，已配置表没有预读补偿。
    blobList.nextCursor = ListCursor{std::move(smallestMetaChunkId)};
  }

  // 返回当前尝试的对象页及可选游标。
  co_return std::move(blobList);
}

}  // namespace hf3fs::kvcache
