#include <atomic>
#include <fmt/format.h>
#include <folly/logging/xlog.h>
#include <map>
#include <type_traits>
#include <vector>

#include "client/kvcache/KvCacheBlobMeta.h"
#include "client/kvcache/KvCacheClient.h"
#include "client/kvcache/KvCacheKey.h"
#include "client/kvcache/Metrics.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "fmt/core.h"

namespace hf3fs::kvcache {

// 沿用存储客户端的永久错误分类，决定哪些检查项退出外层重试。
using hf3fs::storage::client::isPermanentError;

namespace {

// 从零递增的进程内批次号用于关联同一次检查的多轮读及首尾请求。
std::atomic<uint64_t> nextCheckId{0};

/// Run func(i) for each i in [0, count), collecting results into a vector.
/// When batchSize == 0: serial in the current coroutine (zero overhead).
/// When batchSize > 0: split into sub-batches, run via collectAllRange.
///
/// NOTE: std::vector<bool> is bit-packed; concurrent writes to different indices race.
/// We map bool -> uint8_t to give each element its own byte.
// 按输入下标执行同步回调，调用方等待全部子批完成后按原顺序取值。
template <typename Func>
CoTask<std::vector<std::conditional_t<std::is_same_v<std::invoke_result_t<Func, size_t>, bool>,
                                      uint8_t,
                                      std::invoke_result_t<Func, size_t>>>>
runInBatches(size_t count, uint32_t batchSize, Func &&func) {
  // 依据回调接受下标时的返回类型确定每项需要保存的内容。
  using RawOutput = std::invoke_result_t<Func, size_t>;
  // 布尔重试标记独占一个字节，避免不同任务改写同一个压缩存储单元。
  using Output = std::conditional_t<std::is_same_v<RawOutput, bool>, uint8_t, RawOutput>;
  // 预先固定输出长度，各任务只写自己的区间，无需加锁扩容。
  std::vector<Output> outputs(count);

  // 输入为空时不用获取执行器或创建任务。
  if (count == 0) {
    // 空结果与零个输入保持一一对应。
    co_return outputs;
  }
  // 批大小为零表示当前协程串行执行全部回调。
  if (batchSize == 0) {
    // 顺序访问每个请求或待读项，不产生子协程。
    for (size_t i = 0; i < count; i++) {
      // 直接把本项解析结果放入同下标的输出槽。
      outputs[i] = func(i);
    }
    // 串行路径已完成全部写入，可立即交回结果。
    co_return outputs;
  }

  // 持有当前执行器，所有子批都绑定到这个执行器上。
  const folly::Executor::KeepAlive<> executor = co_await folly::coro::co_current_executor;

  // 向上取整，使不足一个批次的尾部也有任务负责。
  auto numBatches = (count + batchSize - 1) / batchSize;
  // 收集已绑定执行器的协程，稍后统一等待。
  std::vector<folly::coro::TaskWithExecutor<void>> tasks;
  // 每个子批恰有一个任务，预留对应的句柄空间。
  tasks.reserve(numBatches);
  // 逐批划分不相交的下标区间，批内仍顺序执行。
  for (size_t b = 0; b < numBatches; b++) {
    // 由批号确定本批第一个下标。
    auto start = b * batchSize;
    // 将右开边界截到实际输入长度，防止尾批越界。
    auto end = std::min(start + (size_t)batchSize, count);
    // 按值捕获批边界，借用的输出和回调由外层协程等待至全部任务结束。
    tasks.push_back(folly::coro::co_invoke([&outputs, &func, start, end]() -> CoTask<void> {
                      // 只访问本批区间，其他任务可同时写各自的输出槽。
                      for (size_t i = start; i < end; i++) {
                        // 将回调返回值按原下标保存，完成顺序不影响结果排列。
                        outputs[i] = func(i);
                      }
                      // 本批不额外返回数据，结果已经写入共享向量。
                      co_return;
                    }).scheduleOn(executor));
  }
  // 等待所有子批结束后才能移动输出或释放回调引用。
  co_await folly::coro::collectAllRange(std::move(tasks));
  // 交回与输入等长的结果供调用方压缩或筛选。
  co_return outputs;
}

/// Deserialize a successful ReadIO into result. Returns true on success.
// 消费一次成功读取的元数据，把解码结果写回原请求并报告是否可结束检查。
bool deserializeMetaInto(Result<std::optional<KvBlobReadRsp>> &result,
                         ReadIO &io,
                         flat::ChainId chainId,
                         const ChunkId &blobId) {
  // 每个读操作独立构造元数据，避免重试沿用旧内容。
  KvCacheBlobMeta meta;
  // 转移读结果中的缓冲区和版本信息，链号与对象号用于定位解码错误。
  auto deserResult = meta.deserialize(chainId, blobId, std::move(io.result));
  // 读成功仍可能遇到无法解析的元数据。
  if (!deserResult) {
    // 保存具体解码错误，重试耗尽时仍可向上报告原因。
    result = makeError(deserResult.error());
    // 通知调用方将本项纳入下一轮候选。
    return false;
  }
  // 响应中的正文读取量为零，库接口仍从 meta.length 取得对象的逻辑字节数。
  result = KvBlobReadRsp{std::move(meta), 0};
  // 解码成功后由上层决定回滚期间是否隐藏该对象。
  return true;
}

}  // namespace

// ============================================================================
// Check fast-path helpers
// ============================================================================

// 为指定 CR 链追加一项只读元数据的操作，实际发送由整批检查统一完成。
void KvCacheClient::appendMetaReadIO(std::vector<ReadIO> &ios,
                                     flat::ChainId chainId,
                                     const ChunkId &blobId,
                                     uint32_t maxMetaSize,
                                     ReadFlags readFlags) {
  // 替换对象号首字节，定位同一物理键的 MetaChunk。
  auto metaChunkId = getKvChunkId(blobId, KvMetaChunk);
  // 从偏移零读取至配置的元数据大小上限，不借用用户的数据缓冲区。
  auto readIO = txnClient_->createReadIO(chainId, metaChunkId, 0, maxMetaSize, nullptr, nullptr);
  // 保留调用方对次访问时间更新的选择。
  readIO.readFlags = readFlags;
  // 按追加顺序保存操作，供回包时按位置找回请求。
  ios.push_back(std::move(readIO));
}

// 每轮只为仍待处理的条目重建读操作，避免复用已经移走的读结果。
std::vector<ReadIO> KvCacheClient::buildPrimaryReadIOs(const CheckBatchContext &ctx,
                                                       const std::vector<size_t> &pendingIndices) {
  // 本轮操作按待处理列表紧凑存放，位置可能不同于原请求下标。
  std::vector<ReadIO> readIOs;
  // 每个待处理项只需要一个元数据读。
  readIOs.reserve(pendingIndices.size());
  // 遍历的是有效条目下标，已在参数校验阶段失败的键不会出现。
  for (auto entryIdx : pendingIndices) {
    // 取出首次解析得到的链号与对象号，重试不重新计算键映射。
    auto &entry = ctx.entries[entryIdx];
    // 复用批上下文中的大小上限和访问标志，为当前条目追加操作。
    appendMetaReadIO(readIOs, entry.chainId, entry.blobId, ctx.config.max_meta_chunk_size, ctx.metaReadFlags);
  }
  // 返回顺序与 pendingIndices 一致，后续按同一位置配对。
  return readIOs;
}

// 将一轮元数据读归并到原请求槽，返回仍需重读的有效条目下标。
CoTask<std::vector<size_t>> KvCacheClient::processPrimaryResults(
    const CheckBatchContext &ctx,
    const std::vector<size_t> &pendingIndices,
    std::vector<ReadIO> &readIOs,
    std::vector<Result<std::optional<KvBlobReadRsp>>> &results,
    bool skipResolved) {
  // 解码子批大小独立于选链批大小，零值关闭此阶段的并行拆分。
  auto batchSize = kvConfig_.check_fast_path_deser_batch_size();

  // Returns true if the entry needs outer retry (transient error).
  // Thread safety: each entry has a unique reqIdx, so concurrent batches never write the same results[] slot.
  // 每个回调只写本请求的结果并返回重试标记，等待完成后再统一收集下标。
  auto shouldRetry = co_await runInBatches(pendingIndices.size(), batchSize, [&](size_t pi) -> bool {
    // 先从本轮位置找到有效条目，再用条目中的 reqIdx 回到原请求。
    auto &entry = ctx.entries[pendingIndices[pi]];

    // 用尾端结果补救时才需要检查首端是否已经给出终态。
    if (skipResolved) {
      // 读取首端写入的原始结果槽，成功但无值也属于已决结果。
      auto &r = results[entry.reqIdx];
      // 即使尾端命中，也不覆盖首端的正常未命中、回滚隐藏或永久错误。
      if (r || isPermanentError(r.error().code())) {
        // 跳过尾端解码，也不再把该项加入下一轮。
        return false;
      }
    }

    // 读向量与本轮待处理列表同序，不能用原请求下标直接索引。
    auto &primaryIO = readIOs[pi];
    // Check the status code before materializing a Status: OpBase::status() deep-copies the error
    // Status (heap-allocated rep + message), which is hot since cache misses are errors.
    // 先看状态码，让常见的缺块路径免去复制完整错误消息。
    auto statusCode = primaryIO.statusCode();

    // 成功取得块后才消费读缓冲区。
    if (statusCode == StatusCode::kOK) {
      // 解码失败已经把错误写入结果槽，不能将其当成缓存未命中。
      if (!deserializeMetaInto(results[entry.reqIdx], primaryIO, entry.chainId, entry.blobId)) {
        // 允许尾端结果或外层重读替换解码错误。
        return true;
      }
      // During rollback, report per-blob EC data as missing.
      // 取回刚写入的响应，依据实际布局应用回滚策略。
      auto &r = results[entry.reqIdx];
      // 回滚开关开启时，仅隐藏元数据中带有显式 EC 组的对象。
      if (ctx.config.per_blob_ec_rollback && r && r->has_value() && (*r)->meta.isPerBlobEc()) {
        // 对上层表现为正常未命中，不删除存储上的对象。
        r = std::optional<KvBlobReadRsp>(std::nullopt);
      }
      // 可见与被回滚策略隐藏的对象都已完成本次检查。
      return false;
    }
    // 元数据块缺失表示此键当前不可见，即使还有 GC 记录也不追读。
    if (statusCode == StorageClientCode::kChunkNotFound) {
      // 用成功的空可选值区分未命中与读失败。
      results[entry.reqIdx] = std::optional<KvBlobReadRsp>(std::nullopt);
      // 不因正常未命中重复访问存储。
      return false;
    }
    // Copy the full Status only when it must be stored in the result.
    // 其余失败保留完整状态，供调用方诊断最后一次错误。
    results[entry.reqIdx] = makeError(primaryIO.status());
    // 只有存储客户端未判为永久错误的状态才保留重试资格。
    return !isPermanentError(statusCode);
  });

  // 子批已结束，下面由当前协程独自追加下一轮下标。
  std::vector<size_t> retryIndices;
  // 依次检查每个本轮位置对应的重试标记。
  for (size_t i = 0; i < shouldRetry.size(); i++) {
    // 过滤已经取得终态的请求，缩小下一轮读集合。
    if (shouldRetry[i]) {
      // 保存有效条目索引，不能把压缩后的批内位置当作条目号。
      retryIndices.push_back(pendingIndices[i]);
    }
  }
  // 空向量通知外层无需再读。
  co_return retryIndices;
}

// 为一个请求校验键并确定 CR 位置，失败时原位记录原因并排除该项。
std::optional<CheckEntry> KvCacheClient::resolveCheckEntry(size_t reqIdx,
                                                           KvBlobReadReq &req,
                                                           const std::string &table,
                                                           const ResolvedTableConfig &config,
                                                           const std::vector<flat::ChainId> &crChains,
                                                           std::vector<Result<std::optional<KvBlobReadRsp>>> &results) {
  // 检查键及根键关系，纯元数据检查无需用户提供数据缓冲区。
  auto validateResult = req.validate();
  // 无效请求不参与选链，也不影响同批其他键。
  if (!validateResult) {
    // 按输入下标保留具体参数错误。
    results[reqIdx] = makeError(validateResult.error());
    // 返回空条目让调用方在组批时过滤。
    return std::nullopt;
  }

  // 将表名与逻辑键组合，隔离不同表中的同名对象。
  auto physicalKey = makePhysicalKey(table, req.key.key);
  // 用表映射器和本批共享的 CR 链列表选择目标链。
  auto crChainResult = getCRChain(table, req.key, config, crChains);
  // 无法定位链时本项不会进入后续存储读重试。
  if (!crChainResult) {
    // 保留映射失败原因，与元数据不存在区分开。
    results[reqIdx] = makeError(crChainResult.error());
    // 排除未解析出目标的条目，避免构造无效读操作。
    return std::nullopt;
  }

  // 为通过校验的键保存跨轮不变的位置。
  CheckEntry entry;
  // 记录原始下标，过滤无效输入后仍能把响应写回正确槽位。
  entry.reqIdx = reqIdx;
  // 只保存选中的链号，后续无需再次访问映射器。
  entry.chainId = crChainResult->chainId;
  // 将物理键转为带数据块前缀的对象号，构造读时再换成元数据前缀。
  entry.blobId = blobKeyToChunkId(physicalKey);
  // 前缀错误意味着内部对象号构造违反约定，触发致命检查。
  XLOGF_IF(FATAL, !isKvBlobId(entry.blobId), "BUG: blobId has invalid prefix, key={}", req.key);

  // 交给批量解析阶段按输入顺序收集。
  return entry;
}

// ============================================================================
// checkFastPath — fast-path check bypassing transaction framework
// ============================================================================

// read 在只查元数据且表启用快速路径时进入这里，直接批读并自行管理外层重试。
CoTask<std::vector<Result<std::optional<KvBlobReadRsp>>>> KvCacheClient::checkFastPath(
    const std::string &table,
    std::span<KvBlobReadReq> reqs,
    std::optional<uint64_t> timeout_us,
    bool skipUpdateAccessTs) {
  // 在快速路径入口重新取得已校验的表配置。
  auto configResult = validateAndGetConfig(table);
  // 表级错误影响所有请求，无法逐键选链。
  if (!configResult) {
    // 按请求数量复制同一配置错误，保留批量接口的下标契约。
    std::vector<Result<std::optional<KvBlobReadRsp>>> results(reqs.size(), makeError(configResult.error()));
    // 配置不可用时不再访问路由。
    co_return results;
  }
  // 让配置持有者跨越后续选链、读操作和退避等待。
  auto &config = **configResult;

  // Resolve CR chains once at entry point — avoids repeated getCurrentRoutingInfo() calls.
  // 同批键共用一个路由快照，保证下方链列表引用在并行解析期间有效。
  auto routing = txnClient_->getCurrentRoutingInfo();
  // 用配置的 CR 链表编号和版本定位映射输入。
  auto chainTable = routing->raw()->getChainTable(config.cr_chain_table_id, config.cr_chain_table_version);
  // 路由缺少该版本时整批都无法生成有效条目。
  if (!chainTable) {
    // 将缺失的编号和版本填入各请求的路由错误。
    std::vector<Result<std::optional<KvBlobReadRsp>>> results(
        reqs.size(),
        MAKE_ERROR_F(StorageClientCode::kRoutingError,
                     "CR chain table not found, tableId={} version={}",
                     config.cr_chain_table_id,
                     config.cr_chain_table_version));
    // 直接报告路由问题，不把它计为键未命中。
    co_return results;
  }
  // 借用链号数组，避免每次选链都复制整张表。
  const auto &crChains = chainTable->chains;

  // 采用当前表的检查接口标签，区分完整数据读。
  const auto &tableTagSet = config.ioTagCaches[static_cast<size_t>(KvApiType::kCheck)].opTagSet;
  // 作用域计时覆盖键解析、批读及退避等待。
  monitor::ScopedLatencyWriter overallLat(overall_latency, tableTagSet);
  // 一次外层调用只计一次操作，内部重读另计。
  num_ops.addSample(1, tableTagSet);
  // 批大小包含之后可能因无效键而被过滤的请求。
  batch_size.addSample(reqs.size(), tableTagSet);

  // 默认不主动要求更新访问时间。
  auto metaReadFlags = ReadFlags{};
  // 未跳过时请求更新次访问时间，后续条件删除会核对这个分量。
  if (!skipUpdateAccessTs) {
    // 标志随元数据读传到块引擎，指定更新次访问时间。
    metaReadFlags = ReadFlags::UPDATE_ACCESS_TS_SECONDARY;
  }
  // 快速路径绕过事务框架，需自行取得本表的请求身份。
  auto userInfo = effectiveUserInfo(config);

  // --- Phase 1: Resolve chains and create entries ---
  // 用未初始化错误标记尚未产生结果的槽，区分正常未命中。
  std::vector<Result<std::optional<KvBlobReadRsp>>> results(reqs.size(), makeError(StorageClientCode::kNotInitialized));
  // 仅收纳已成功定位到 CR 链的键。
  std::vector<CheckEntry> entries;
  // 有效条目最多与请求数相同。
  entries.reserve(reqs.size());

  // 等待所有请求完成校验和映射，再构造紧凑的待处理列表。
  auto resolveResults = co_await runInBatches(reqs.size(),
                                              // 选链阶段按自己的批大小决定串行或分批执行。
                                              kvConfig_.check_fast_path_resolve_batch_size(),
                                              [&](size_t i) -> std::optional<CheckEntry> {
                                                // 各回调只在失败时写入自己负责的原请求槽。
                                                return resolveCheckEntry(i, reqs[i], table, config, crChains, results);
                                              });
  // 按输入顺序检查可选条目，保留成功项之间的相对次序。
  for (auto &r : resolveResults) {
    // 跳过已记录错误的键，移动有效条目及其物理对象号。
    if (r) entries.push_back(std::move(*r));
  }

  // 空输入或全部解析失败时没有存储请求可发。
  if (entries.empty()) {
    // 原结果向量已包含所有解析错误，无须进入重试流程。
    co_return results;
  }

  // --- Phase 2: Outer retry loop ---
  // 合并检查专用读重试与校验和设置，正的微秒超时会限制读重试时间。
  auto readOptions = buildCheckReadOptions(config.enable_checksum_on_read, timeout_us);
  // 允许更新时间且开启全副本选项时并发发起两批读，首尾偏好不保证遍历所有副本。
  bool updateAllReplicas = !skipUpdateAccessTs && config.check_update_all_replicas_access_ts;
  // 批号只用于关联日志，原子递增无需同步其他请求的数据。
  auto checkId = nextCheckId.fetch_add(1, std::memory_order_relaxed);
  // 固定各轮共享的请求身份、读策略与条目引用。
  CheckBatchContext ctx{config, entries, userInfo, readOptions, metaReadFlags, updateAllReplicas, checkId};

  // 该列表始终索引 entries，与原请求下标通过 reqIdx 关联。
  std::vector<size_t> pendingIndices;
  // 首轮覆盖所有有效条目，之后只保留失败子集。
  pendingIndices.reserve(entries.size());
  // 按有效条目顺序初始化首轮读集合。
  for (size_t i = 0; i < entries.size(); i++) {
    // 压入条目位置，避免重试时复制对象号。
    pendingIndices.push_back(i);
  }

  // 选链后才启动外层计时，退避器按毫秒计算总预算，取值不会低于单轮等待上限。
  auto backoffRetry = buildCheckOuterRetry(timeout_us);

  // 每轮只读上一轮尚未解决的条目，全部完成即退出。
  while (!pendingIndices.empty()) {
    // 在发读前取得本轮失败后可等待的毫秒数。
    auto waitBudget = backoffRetry.getWaitTime();
    // 退避器返回零表示本轮不再发请求。
    if (waitBudget.count() == 0) {
      // 保留剩余下标，以便下方补齐尚无结果的超时项。
      break;  // Timed out
    }

    // 等待本轮归并完成后再替换列表，避免覆盖正在使用的下标。
    pendingIndices = co_await checkBatchRead(ctx, pendingIndices, results);

    // 仍有失败项才计重试和让出协程。
    if (!pendingIndices.empty()) {
      // 此处统计待重读的键数，休眠后若预算耗尽，这些键不会再发读。
      num_txn_retries.addSample(pendingIndices.size(), tableTagSet);
      // 完整等待发读前取出的间隔，不扣除本轮读耗时，醒来后才重新检查预算。
      co_await folly::coro::sleep(waitBudget);
    }
  }

  // Remaining pending entries -> timeout (preserve last transient error if any)
  // 预算耗尽时只检查尚未解决的条目。
  if (!pendingIndices.empty()) {
    // 按有效条目号逐个找到原请求结果。
    for (auto idx : pendingIndices) {
      // 经 reqIdx 映射，避免误改前面校验失败的请求。
      auto &r = results[entries[idx].reqIdx];
      // 已成功的项仍在重试列表中意味着归并逻辑异常。
      XLOGF_IF(DFATAL, r, "already successed but still in pending indices");
      // 仅替换未初始化占位错误，保留已收到的具体暂时性错误。
      if (!r && r.error().code() == StorageClientCode::kNotInitialized) {
        // 没有更具体原因时才向调用方报告重试耗尽。
        r = makeError(StorageClientCode::kTimeout, "check retry exhausted");
      }
    }
  }

  // --- Phase 3: Metrics ---
  // 以原请求数统计本批对象，包括解析失败的键。
  num_blobs.addSample(reqs.size(), tableTagSet);
  // 正常未命中单独计数，避免混入存储故障。
  int64_t notFoundCount = 0;
  // 按最终状态码汇总失败数，同一键的多轮错误只计最后一次。
  std::map<status_code_t, int64_t> errorCounts;
  // 遍历完整结果而非只看最后一轮的待处理项。
  for (auto &r : results) {
    // 外层 Result 失败表示参数、路由、读或解码错误。
    if (!r) {
      // 按错误码累计，供分项指标和批次告警复用。
      errorCounts[r.error().code()]++;
    // 成功但无元数据包括正常缺块和回滚隐藏两种情况。
    } else if (!r->has_value()) {
      // 累加未命中，命中的键无需额外处理。
      notFoundCount++;
    }
  }
  // 每类失败只上报一次汇总值。
  for (auto &[code, cnt] : errorCounts) {
    // 在表标签上附加错误码，区分不同失败原因。
    num_failed_blobs.addSample(cnt, errorTagSet(tableTagSet, code));
  }
  // 有未命中时才提交本批缺失数。
  if (notFoundCount > 0) {
    // 将正常缺失与上方失败指标分开记录。
    num_blob_not_found.addSample(notFoundCount, tableTagSet);
  }
  // 只有最终仍有错误才构造批次告警，纯未命中不会触发。
  if (!errorCounts.empty()) {
    std::vector<std::string> frags;
    frags.reserve(errorCounts.size());
    // 按状态码汇总输出名称、数值和数量，便于关联同批重试。
    for (auto &[code, cnt] : errorCounts) {
      frags.push_back(fmt::format("{}({})={}", StatusCode::toString(code), code, cnt));
    }
    XLOGF(WARN,
          "checkFastPath: errors after retries, checkId={}, table={}, batchSize={}, errors=[{}], pendingIndices={}, "
          "userTimeout={}us, outerRetry=[{}], elapsed={}ms",
          checkId,
          table,
          reqs.size(),
          fmt::join(frags, ", "),
          pendingIndices.size(),
          timeout_us.has_value() ? fmt::format("{}", *timeout_us) : "none",
          backoffRetry.describe(),
          backoffRetry.getElapsedTime().count());
  }
  // 按输入顺序交回结果，库接口会把成功的空值转为未找到状态。
  co_return results;
}

// ============================================================================
// checkBatchRead — single batchRead round
// ============================================================================

// 执行一轮检查，依据访问时间策略选择默认读或并发首尾读。
CoTask<std::vector<size_t>> KvCacheClient::checkBatchRead(const CheckBatchContext &ctx,
                                                          const std::vector<size_t> &pendingIndices,
                                                          std::vector<Result<std::optional<KvBlobReadRsp>>> &results) {
  // 为本轮待处理项重新构造读操作，首尾模式下这组操作用于首端。
  auto readIOs = buildPrimaryReadIOs(ctx, pendingIndices);
  // 没有操作时无需调用存储客户端。
  if (readIOs.empty()) {
    // 空重试集合使外层循环结束。
    co_return std::vector<size_t>{};
  }

  // 不要求首尾同时更新时只执行一次默认选点的批读。
  if (!ctx.updateAllReplicasAccessTs) {
    // 用共享批号区分默认选点与双端请求。
    auto callerInfo = fmt::format("check#{}:default", ctx.checkId);
    // 给每个读操作附上同一来源，便于追踪分散到不同链的请求。
    for (auto &io : readIOs) {
      io.callerInfo = callerInfo;
    }
    // 等待批读填充各项状态，成功与否由下方逐项判断。
    co_await txnClient_->batchRead(readIOs, ctx.userInfo, ctx.readOptions);
    // 默认路径直接返回解码和错误分类后的待重试集合。
    co_return co_await processPrimaryResults(ctx, pendingIndices, readIOs, results);
  }

  // Dual-target mode: send batchRead to both head and tail to update timestamps on all replicas.
  // 尾端使用独立操作和结果缓冲区，避免并行读互相覆盖。
  auto tailReadIOs = buildPrimaryReadIOs(ctx, pendingIndices);

  // 同一批号附加首尾标记，区分两组请求的来源。
  auto headCallerInfo = fmt::format("check#{}:head", ctx.checkId);
  auto tailCallerInfo = fmt::format("check#{}:tail", ctx.checkId);
  // callerInfo 只标识请求来源，实际选点偏好在下方的读选项中设置。
  for (auto &io : readIOs) {
    io.callerInfo = headCallerInfo;
  }
  // 第二组保留相同条目顺序，但使用尾端标记。
  for (auto &io : tailReadIOs) {
    io.callerInfo = tailCallerInfo;
  }

  // 复制共享选项，避免首端偏好影响尾端和后续轮次。
  auto headOptions = ctx.readOptions;
  // 请求优先读链首，实际选点仍由存储客户端决定。
  headOptions.targetSelection().set_mode(storage::client::TargetSelectionMode::PreferHead);
  // 尾端沿用同样的校验和与读重试策略。
  auto tailOptions = ctx.readOptions;
  // 指定链尾优先，使访问时间更新也有机会到达尾端。
  tailOptions.targetSelection().set_mode(storage::client::TargetSelectionMode::PreferTail);

  // 同时发出两批请求并等待双方完成，即便首端命中也不会提前释放尾端操作。
  co_await folly::coro::collectAll(txnClient_->batchRead(readIOs, ctx.userInfo, headOptions),
                                   txnClient_->batchRead(tailReadIOs, ctx.userInfo, tailOptions));

  // Process head results; entries with transient errors get a second chance from tail.
  // 先按首端读结果确定命中、未命中和需要补救的项。
  auto headRetryIndices = co_await processPrimaryResults(ctx, pendingIndices, readIOs, results);
  // 首端已经为全部条目给出终态时无需解码尾端响应。
  if (headRetryIndices.empty()) {
    // 返回空集合，结束外层重试。
    co_return headRetryIndices;
  }
  // 尾端响应没有压缩，仍用原批次下标配对，只有首端未决的槽才会被尾端结果改写。
  co_return co_await processPrimaryResults(ctx, pendingIndices, tailReadIOs, results, /*skipResolved=*/true);
}

}  // namespace hf3fs::kvcache
