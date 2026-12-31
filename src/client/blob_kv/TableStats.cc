#include <algorithm>
#include <folly/experimental/coro/Collect.h>
#include <limits>

#include "client/blob_kv/BlobKVClient.h"
#include "client/blob_kv/TableCatalog.h"
#include "common/utils/Int128.h"

namespace hf3fs::blob_kv {
namespace {

// 单次取页最多分配三十秒预算，避免一页占用整个长扫描时限。
constexpr uint64_t kScanRpcTimeoutUs = 30'000'000;

// 每页开始时从调用总预算中重新计算本页期限，并检查外部停止请求。
Result<Deadline> nextDeadline(Deadline deadline, const std::atomic<bool> &stopRequested) {
  // 此处只读取停止标志，不依赖它发布其他共享数据。
  if (stopRequested.load(std::memory_order_relaxed)) {
    // 停止请求以中断返回，区别于等待超时。
    return makeError(StatusCode::kInterrupted, "Table scan stopped");
  }
  // 总期限已过时不再为下一页创建新预算。
  if (deadline.expired()) return makeError(deadlineExceeded("table scan"));
  // 有限期限取剩余时长，无限期限仍受单页上限约束。
  const auto remaining = deadline.remaining();
  // 把较短的微秒预算转换为本页列举和补读共用的截止点。
  return Deadline::fromTimeout(remaining ? std::min(kScanRpcTimeoutUs, static_cast<uint64_t>(remaining->asUs().count()))
                                         : kScanRpcTimeoutUs);
}

// 同一套逐项累加用于成功页并入范围以及完整范围并入全表。
void addStats(TableStats &out, const TableStats &part) {
  // 元数据字节包含墓碑，活键和墓碑数量则分开累计。
  out.metaBytes += part.metaBytes;
  out.liveKeys += part.liveKeys;
  out.tombstones += part.tombstones;
  // 将活键逻辑用量与维护记录的编码长度分开。
  out.logicalBytes += part.logicalBytes;
  // 待处理记录按条数和总字节分别汇总。
  out.pendingRecords += part.pendingRecords;
  out.pendingBytes += part.pendingBytes;
  // HDD 容量在调用处检查过溢出后才并入。
  out.hddBlobs += part.hddBlobs;
  out.hddCapacityBytes += part.hddCapacityBytes;
  // 候选队列独立计量，不能与待处理记录混算。
  out.candidateRecords += part.candidateRecords;
  out.candidateBytes += part.candidateBytes;
  // 空值和内联值都是活键子集，只更新各自的细分计数。
  out.emptyValues += part.emptyValues;
  out.inlineKeys += part.inlineKeys;
  out.inlineBytes += part.inlineBytes;
}

// A sample read one SSD key chain in sampleEvery: multiply the SSD counts by (all key chains / key chains read).
// 所有范围汇总后才放大 SSD 样本，避免在每页分别取整。
void scaleSample(TableStats &stats, const TableStatsScan &progress) {
  // 捕获本轮步长，用相同的抽样比例换算各项。
  const auto scale = [&](uint64_t &value, size_t chains) {
    // 从下标零开始抽样，例如五条链步长为二时抽中三条，倍率为 5/3。
    const size_t sampled = (chains + progress.sampleEvery - 1) / progress.sampleEvery;
    // 先扩宽乘积再整除，避免中间乘法在 64 位中回绕。
    value = static_cast<uint64_t>(static_cast<uint128_t>(value) * chains / sampled);
  };
  // 只遍历依赖 SSD 样本的计数，HDD 链已全扫。
  for (auto *value : {&stats.metaBytes,
                      &stats.liveKeys,
                      &stats.tombstones,
                      &stats.logicalBytes,
                      &stats.pendingRecords,
                      &stats.pendingBytes,
                      &stats.candidateRecords,
                      &stats.candidateBytes,
                      &stats.emptyValues,
                      &stats.inlineKeys,
                      &stats.inlineBytes}) {
    // 使用初始化时的总链数，避免后续路由变化影响倍率。
    scale(*value, progress.keyChains);
  }
}

}  // namespace

// 一次性接口在协程内持有进度，只向调用者交付完整统计。
CoTryTask<TableStats> Client::scanTableStats(Uuid table,
                                             const TableConfig &config,
                                             TableScanOptions options,
                                             const std::atomic<bool> &stopRequested) {
  // 返回后局部进度即销毁，不能接受需要跨调用续扫的页数限制。
  if (options.pagesPerChain) co_return makeError(StatusCode::kInvalidArg, "Stats slices require scan progress");
  // 默认步长为一，临时进度覆盖全部 SSD 链。
  TableStatsScan progress;
  // 复用可续扫实现，传入相同配置、停止信号和预算。
  auto result = co_await scanTableStats(table, config, options, stopRequested, progress);
  // 扫描错误直接传出，不把局部累计值当作结果。
  CO_RETURN_ON_ERROR(result);
  // 全扫成功却仍需续扫违反接口约定，按内部错误报告。
  if (!result->has_value()) co_return makeError(StatusCode::kFoundBug, "Incomplete full stats scan");
  // 移出已确认存在的统计对象。
  co_return std::move(**result);
}

// 可续扫接口将断点写回调用方，成功但无值表示本轮尚未完成。
CoTryTask<std::optional<TableStats>> Client::scanTableStats(Uuid table,
                                                            const TableConfig &config,
                                                            TableScanOptions options,
                                                            const std::atomic<bool> &stopRequested,
                                                            TableStatsScan &progress) {
  // 检查表 UUID 后才能构造各类键前缀。
  CO_RETURN_ON_ERROR(validateTableId(table));
  // 解码键记录和选择 HDD 链表都依赖合法的表配置。
  CO_RETURN_ON_ERROR(validateTableConfig(config));
  // 分配任务前拒绝无效的页大小、并发窗口或超时。
  CO_RETURN_ON_ERROR(options.validate());
  // 本次调用共享一个总期限，下一分片会重新取预算。
  const auto deadline = Deadline::fromTimeout(options.timeoutUs);
  // 列举和补读使用同一客户端身份。
  const auto user = makeUserInfo();
  // 已中断或超时则不初始化范围，也不启动任务。
  CO_RETURN_ON_ERROR(nextDeadline(deadline, stopRequested));

  // 用范围类型选择列举路径，同一条链可承载多种记录。
  using Kind = TableStatsScan::Kind;
  // 仅首次建立任务表，续扫不能重置已提交的页和累计值。
  if (progress.ranges.empty()) {
    // Freeze the HDD chains of all chain table versions for this sweep, across all slices.
    // 持有管理客户端返回的路由，在本次初始化期间读取其历史版本。
    const auto routing = chunkStore_->mgmtdClient().getRoutingInfo();
    // 合并指定链表各版本并去重，覆盖扩容前仍存放旧 Blob 的链。
    auto chains = ChunkStore::allVersionChains(routing ? routing->raw().get() : nullptr, config.chunk_chain_table_id());
    // 缺路由或没有可用链时不留下半初始化的范围。
    CO_RETURN_ON_ERROR(chains);
    // 零步长既无法推进循环，也无法计算采样比例。
    if (!progress.sampleEvery) co_return makeError(StatusCode::kInvalidArg, "Stats sample interval must be positive");
    // 后续恢复时用此 UUID 拦截跨表误用。
    progress.table = table;
    // 记录整轮起点，目录用它判断并发扫描结果的新旧。
    progress.startedAtUs = UtcTime::now().toMicroseconds();
    // Read SSD key chains 0, N, 2N, ... (N = sampleEvery; N = 1 reads all): keys are spread evenly over the fixed key
    // route by hash, so the chains read stand for the rest. HDD chains are always read in full: after the chain table
    // grows, older Blobs stay on the older versions' chains, so a fixed stride over all versions' chains is biased.
    // There are far fewer Blobs than keys.
    // 依照键存储的固定链顺序抽取样本。
    const auto &keyChains = keyStore_->chains();
    // 保存完整链数，最终放大时不能把样本数当作总数。
    progress.keyChains = keyChains.size();
    // 从首链开始按预选步长取样，每条样本链建立三个独立范围。
    for (size_t i = 0; i < keyChains.size(); i += progress.sampleEvery) {
      // 元数据范围解码活键、墓碑及逻辑值长度。
      progress.ranges.push_back({.chain = keyChains[i], .kind = Kind::kMeta});
      // 待处理范围只需要列表中的条数和长度。
      progress.ranges.push_back({.chain = keyChains[i], .kind = Kind::kPending});
      // 候选前缀独立推进，不能沿用同链其他类型的末键。
      progress.ranges.push_back({.chain = keyChains[i], .kind = Kind::kCandidate});
    }
    // 对去重后的每条 HDD 链建立任务，不应用 SSD 采样步长。
    for (auto chain : *chains) progress.ranges.push_back({.chain = chain, .kind = Kind::kHdd});
  // 已有范围时先核对所属表，防止把旧累计值带入新表。
  } else if (progress.table != table) {
    // 返回参数错误并保留原表的续扫状态。
    co_return makeError(StatusCode::kInvalidArg, "Stats progress belongs to another table");
  }

  // 完整扫描用原子标志通知同批任务在页间停止，具体错误由任务结果携带。
  std::atomic<bool> failed{false};
  // 每个协程独占一个范围，累计值和游标无需跨任务加锁。
  const auto scanRange = [&](TableStatsScan::Range &range) -> CoTryTask<void> {
    // 全扫持续取页至末页，分片达到单范围页数上限就让出执行机会。
    for (uint32_t pages = 0; !options.pagesPerChain || pages < options.pagesPerChain; ++pages) {
      // 全扫任务在页间看到失败标志才退出，已经发出的页仍可完成并计入进度。
      if (failed.load(std::memory_order_relaxed)) co_return Void{};
      // 每次取页前都重新检查停止信号和剩余时间。
      auto rpcDeadline = nextDeadline(deadline, stopRequested);
      // 无可用预算时保持上一成功页的位置。
      CO_RETURN_ON_ERROR(rpcDeadline);
      // 先在局部对象中累计，页内任何失败都会丢弃该页的部分计数。
      TableStats pageStats;
      // 复制排他上界，直到整页成功才更新共享进度中的断点。
      auto end = range.cursor.end;
      // 两条列举路径都以服务端是否还有条目决定完成状态。
      bool more;
      // HDD 用列表中的提交长度计量，无需读取 Blob 正文。
      if (range.kind == Kind::kHdd) {
        // 按表、链和当前断点取降序页，底层检查键范围及顺序。
        auto page = co_await chunkStore_->listTableBlobs(table, range.chain, end, options.pageSize, user, *rpcDeadline);
        // 列举失败时不使用返回的条数和末键。
        CO_RETURN_ON_ERROR(page);
        // 每条元数据代表一个已列出的 Blob。
        pageStats.hddBlobs = page->chunkMetaVec.size();
        // 对本页每个 Blob 累加完整长度，含填充与目录。
        for (const auto &blob : page->chunkMetaVec) {
          // 用剩余可表示容量判断本次相加是否会回绕。
          if (blob.length > std::numeric_limits<uint64_t>::max() - pageStats.hddCapacityBytes) [[unlikely]] {
            // 页内溢出视为数据损坏，整页不计入进度。
            co_return makeError(StatusCode::kDataCorruption, "HDD page capacity overflow");
          }
          // 使用实际提交的字节数，不能按配置的最大块长估算。
          pageStats.hddCapacityBytes += blob.length;
        }
        // 沿用本次列表返回的续页标志。
        more = page->moreChunksInRange;
        // 有后页时校验保证当前页非空，下一次排除本页末键。
        if (more) end = page->chunkMetaVec.back().chunkId;
      } else {
        // 根据范围类型区分待处理前缀和普通键元数据。
        const bool pending = range.kind == Kind::kPending;
        // 候选记录有独立的键空间及用量计数。
        const bool candidate = range.kind == Kind::kCandidate;
        // 默认构造本表 MetaChunk 的半开区间。
        auto bounds = metaChunkRangeForTable(table);
        // 待处理任务限定在本表 Pending 前缀内。
        if (pending) bounds = pendingChunkRangeForTable(table);
        // 候选任务切换到维护模块定义的键区间。
        if (candidate) bounds = maintenance::candidateChunkRangeForTable(table);
        // 固定下界，续扫只缩小上界。
        const auto &[begin, tableEnd] = bounds;
        // 每个任务只列自己负责的 SSD 链。
        KeyStore::ListOp op{.chainId = range.chain,
                            .chunkIdBegin = begin,
                            // 首次使用表范围终点，后续从上一成功页的末键向下列举。
                            .chunkIdEnd = end.value_or(tableEnd),
                            .maxResults = options.pageSize};
        // 在本页预算内等待列表返回，派发失败直接结束本页。
        CO_RETURN_ON_ERROR(co_await keyStore_->listChunks({&op, 1}, user, *rpcDeadline));
        // 批量调用完成后还要检查单链状态，其中也包含页序校验错误。
        if (!op.status) co_return makeError(std::move(op.status));
        // 列表正文和补读正文走同一套解码计数规则。
        const auto addKeyRecord = [&](const ChunkId &id, std::string_view value) -> Result<Void> {
          // 依据表配置验证记录并计算完整逻辑大小。
          auto decoded = decodeKeyRecord(value, config);
          // 解码失败附上键标识，让调用方能定位阻塞续扫的记录。
          RETURN_ON_ERROR_MSG_WRAP(decoded, "MetaChunk {}", id);
          // 以实际解码的字节计元数据用量，补读内容可能已经更新。
          pageStats.metaBytes += value.size();
          // 墓碑单独计数，不能作为零长度活键处理。
          if (decoded->record.tombstone) {
            // 仍保留墓碑所占的元数据字节。
            ++pageStats.tombstones;
          } else {
            // 所有非墓碑记录都贡献一个活键。
            ++pageStats.liveKeys;
            // 内联和外置值均计入逻辑字节。
            pageStats.logicalBytes += decoded->logicalSize;
            // 逻辑长度为零的活键归入空值子集。
            if (!decoded->logicalSize) {
              // 空值无需分配 Blob，只能通过扫描直接计数。
              ++pageStats.emptyValues;
            // 非空值按记录的内联标记分类，与列表是否附带正文无关。
            } else if (decoded->record.isInlineValue()) {
              // 单列直接存放在 SSD 记录里的值数量。
              ++pageStats.inlineKeys;
              // 内联字节已计入逻辑总量，这里只做细分。
              pageStats.inlineBytes += decoded->logicalSize;
            }
          }
          return Void{};
        };
        // 暂存本页缺少完整正文的元数据键，稍后一次补读。
        std::vector<ChunkId> external;  // KeyRecords above the inline threshold are not listed with their values.
        // 按当前范围类型消费列表中的每条元数据。
        for (const auto &meta : op.results) {
          // 待处理记录无需解码任务内容。
          if (pending) {
            // 列到的每条 Pending 都占一个队列位置。
            ++pageStats.pendingRecords;
            // 按列表长度计入 SSD 编码字节。
            pageStats.pendingBytes += meta.length;
          // 候选记录也只依据列表元数据计量。
          } else if (candidate) {
            // 每条候选单独计数，无需检查其回收条件。
            ++pageStats.candidateRecords;
            // 用候选正文长度衡量队列占用。
            pageStats.candidateBytes += meta.length;
          } else {
            // 先验证列表键能解析为 MetaChunk，坏键使整页失败。
            CO_RETURN_ON_ERROR(parseListedMetaChunkKey(meta.chunkId));
            // 正文为空或长度不符时不能直接交给解码器。
            if (meta.inlineData.empty() || meta.inlineData.size() != meta.length) {
              // 记录需要按表路由补读的键。
              external.push_back(meta.chunkId);
              // 跳过当前正文，避免后续补读重复计数。
              continue;
            }
            // 完整正文直接解码，任一坏记录都会阻止页提交。
            CO_RETURN_ON_ERROR(addKeyRecord(meta.chunkId, meta.inlineData));
          }
        }
        // 只有列表未提供全部正文时才额外访问 SSD。
        if (!external.empty()) {
          // 补读沿用列举的截止点，不能单独续期。
          auto reads = co_await keyStore_->batchRead(table, external, user, *rpcDeadline);
          // 整批读取出错则放弃本页已累计的内联部分。
          CO_RETURN_ON_ERROR(reads);
          // 按请求下标将补读结果和原始键对应起来。
          for (size_t i = 0; i < external.size(); ++i) {
            auto &read = (*reads)[i];
            // 没取到正文需区分并发删除和读取故障。
            if (!read.found) {
              // Removed after listing; the scan is an observation, not a snapshot.
              // 列举后已消失的键不计入此次观察。
              if (read.status.code() == StorageClientCode::kChunkNotFound) continue;
              // 其他错误不能当成缺键，保留断点等待重扫。
              co_return makeError(std::move(read.status));
            }
            // 在读取结果仍持有数据时解码实际返回的字节。
            CO_RETURN_ON_ERROR(
                addKeyRecord(external[i], {reinterpret_cast<const char *>(read.data.data()), read.data.size()}));
          }
        }
        // 全部补读结束后才能据列表判断本范围是否结束。
        more = op.moreChunksInRange;
        // 断点取原列表末键，即使该键在补读时已经消失。
        if (more) end = op.results.back().chunkId;
      }
      // A failed page contributes neither counts nor a cursor, so retry cannot
      // double-count its already decoded prefix.
      // 合入范围前再次检查跨页累加是否超出容量上限。
      if (pageStats.hddCapacityBytes > std::numeric_limits<uint64_t>::max() - range.stats.hddCapacityBytes)
          [[unlikely]] {
        // 拒绝本页增量并保留先前成功页。
        co_return makeError(StatusCode::kDataCorruption, "HDD range capacity overflow");
      }
      // 至此整页有效，才把局部计数并入范围。
      addStats(range.stats, pageStats);
      // 在同一任务内紧接着推进上界，中间没有协程挂起点。
      range.cursor.end = std::move(end);
      // 只有末页能让该范围退出后续调度。
      range.cursor.done = !more;
      // 按成功处理的页记录维护进展。
      recordMaintenanceProgress(table, "stats");
      // 当前范围已耗尽时提前退出，即使分片还有余量。
      if (!more) break;
    }
    // 达到分片上限也可成功返回，是否扫完要看游标。
    co_return Void{};
  };

  // 在范围任务外统一登记错误，并决定是否停止其他任务。
  const auto scan = [&](TableStatsScan::Range &range) -> CoTryTask<void> {
    // 等待该范围完成本次允许的页数或报告错误。
    auto result = co_await scanRange(range);
    // 之前成功的页已写入进度，失败页的局部计数和新上界一起丢弃。
    if (!result) {
      // 记录本表统计步骤的失败原因。
      recordMaintenanceIssue(table, "stats", result.error());
      // 让出近期窗口，后续分片从上次成功位置重试。
      range.cursor.retryLater();
      // 只有完整扫描需要让其他任务尽早停下，分片允许其余范围继续。
      if (!options.pagesPerChain) failed.store(true, std::memory_order_relaxed);
    }
    // 保留原错误并附上介质和链号。
    CO_RETURN_ON_ERROR_MSG_WRAP(result, "{} chain {}", range.kind == Kind::kHdd ? "HDD" : "SSD", range.chain);
    co_return result;
  };
  // 任务只借用进度中的范围，等待全部结束前不再改变范围数组。
  std::vector<CoTryTask<void>> tasks;
  // 选取未完成且退避已到期的范围，分片最多选一个并发窗口。
  for (size_t index : selectScanChains(progress.ranges, options, &TableStatsScan::Range::cursor)) {
    // 每个下标仅分派一次，避免多个协程并发推进同一游标。
    tasks.push_back(scan(progress.ranges[index]));
  }
  // 按窗口并发执行并等全部任务返回，之后才能读取各范围的累计值。
  auto parts = co_await folly::coro::collectAllWindowed(std::move(tasks), options.chainConcurrency);
  // 逐个区分任务成功与错误，分片失败保留待重试状态。
  for (const auto &part : parts) {
    // 成功任务已把页结果写进范围，无需再次计数。
    if (part) continue;
    // 全扫遇错直接返回，分片仅告警并让未完成范围留待下次。
    if (!options.pagesPerChain) co_return makeError(part.error());
    XLOGF(WARN, "Stats scan slice failed: table={} error={}", table, part.error());
  }
  // 收齐任务后再次响应停止请求，避免交出已被取消的结果。
  if (stopRequested.load(std::memory_order_relaxed)) co_return makeError(StatusCode::kInterrupted);
  // 全扫在汇总前复查总期限，分片可保留已完成的进度。
  if (!options.pagesPerChain) CO_RETURN_ON_ERROR(nextDeadline(deadline, stopRequested));
  // 即使本步所有剩余范围都在退避，也返回空值让 StatsScanner 保留本轮进度。
  if (!progress.complete()) co_return std::nullopt;
  // 每次从原始范围重新汇总，避免目录重试时重复放大样本。
  TableStats stats;
  // 遍历本轮冻结的所有范围，包括之前分片完成的部分。
  for (const auto &range : progress.ranges) {
    // 检查多条 HDD 链的合计容量能否用 64 位表示。
    if (range.stats.hddCapacityBytes > std::numeric_limits<uint64_t>::max() - stats.hddCapacityBytes) [[unlikely]] {
      // 全表溢出时拒绝返回失真的用量。
      co_return makeError(StatusCode::kDataCorruption, "HDD capacity overflow");
    }
    // 将每个范围的原始计数计入一次。
    addStats(stats, range.stats);
  }
  // 仅在抽样时换算 SSD 估值，保留 HDD 实测列表总量。
  if (progress.sampleEvery > 1) scaleSample(stats, progress);
  // 首次汇总成功才记完成时间，目录写入失败后重试只需重新汇总，两个时间戳都沿用原值。
  if (!progress.completedAtUs) progress.completedAtUs = UtcTime::now().toMicroseconds();
  // 返回完整观察值，后续写回由调用方负责。
  co_return stats;
}

}  // namespace hf3fs::blob_kv
