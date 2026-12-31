#include "GcScanner.h"

#include <folly/experimental/coro/Baton.h>
#include <folly/logging/xlog.h>

#include "GcChainLocator.h"
#include "GcChainProcessor.h"
#include "common/monitor/Recorder.h"
#include "common/utils/UtcTime.h"

namespace hf3fs::gc_worker::server {
namespace {
// 记录路由选出的本机负责链数，空间查询失败或认领冲突会使实际分派数更少。
monitor::ValueRecorder gcScanChainCount{"gc_worker.scan.chain_count"};
// 表用量在采集后仍保留，表消失时需要扫描器主动写零。
monitor::ValueRecorder gcTableUsedSize{"gc_worker.table_used_size", std::nullopt, /*resetWhenCollect=*/false};

/// Standalone coroutine for processing a single chain.
// 每条已认领的链由独立协程执行，正常返回和捕获标准异常后都要释放占用并递减计数。
CoTask<void> processChainTask(kvcache::KvCacheClient *kvCacheClient,
                              std::shared_ptr<std::vector<String>> tables,
                              flat::ChainId chainId,
                              uint64_t capacityLimit,
                              std::shared_ptr<const GcChainLocator> locator,
                              const GcWorkerConfig &config,
                              GcContext ctx,
                              std::function<void(flat::ChainId)> clearFn,
                              std::shared_ptr<std::atomic<uint64_t>> processedChains,
                              std::shared_ptr<std::atomic<uint64_t>> failedChains,
                              std::shared_ptr<std::atomic<uint64_t>> pendingTasks,
                              std::shared_ptr<folly::coro::Baton> doneBaton) {
  try {
    // 处理器借用客户端、表列表、定位器和配置，协程持有表与定位器的共享引用并移交本链上下文。
    GcChainProcessor processor(*kvCacheClient, *tables, *locator, config, std::move(ctx));
    // 以链编号限定列举范围，按传入的字节额度评估淘汰，等待处理器完成或提前退出。
    co_await processor.processChain(chainId, capacityLimit);
    // 列举失败或触发 abort_on_merge_failure 时，处理器也会发布 IDLE 并正常返回，计入 processed。
    (*processedChains)++;
  // 这里只捕获构造和处理期间的标准异常，后面的清理回调在捕获范围外。
  } catch (const std::exception &e) {
    XLOGF(ERR, "GcWorker: unexpected error processing chain {}: {}", chainId, e.what());
    // 此处只计异常，不把链摘要改回 IDLE，也不在本轮重新分派。
    (*failedChains)++;
  }

  // 先让操作器在写锁下移除本链的在途标记，再通知扫描器进度。
  clearFn(chainId);

  // 只有减前计数为一的任务才发信号，分派尚未结束时计数也可能暂时归零。
  if (pendingTasks->fetch_sub(1) == 1) {
    // 同一轮共用一个未重置的 Baton，首次通知后再加入的任务不会撤销该信号。
    doneBaton->post();
  }
}

}  // namespace

// 操作器定期调用此协程，从路由和磁盘信息生成任务，再按链摘要汇总本轮结果。
CoTask<void> GcScanner::scan() {
  XLOGF(INFO, "GcWorker: starting GC scan on node {} (hostname: {})", deps_.nodeId, deps_.hostname);

  // 停机标志只传达退出意图，不用它同步链摘要的读写。
  if (stopping_ && stopping_->load(std::memory_order_relaxed)) {
    // 尚未发起空间查询，直接保留操作器已有的磁盘快照。
    co_return;
  }

  // 持有管理客户端当前缓存的原始路由，使链表反查、归属判断和额度计算使用同一版本。
  auto routingInfo = deps_.mgmtdClient->getRoutingInfo()->raw();
  // 没有原始路由时无法区分链已迁走和路由尚未就绪。
  if (!routingInfo) {
    XLOGF(ERR, "GcWorker: failed to get routing info, will retry next round");
    // 留待下一轮重新取路由，避免把缺失的路由当成空链集清零。
    co_return;
  }

  // 基准列举每次取页前都用定位器重查负责节点的主机名，不再检查初选时的心跳状态。
  auto locator = std::make_shared<const GcChainLocator>(deps_.mgmtdClient,
                                                        // 定位器以主机名筛选本机存储节点，不能直接用工作节点编号代替。
                                                        deps_.hostname,
                                                        // 用已配置链表的最新版本覆盖遍历全部版本得到的链归属映射。
                                                        deps_.chainTableToTables,
                                                        // 传入同步盘缓存，供启用跳过策略的处理器检查目标所在磁盘。
                                                        deps_.syncingDiskTracker);

  // Build reverse map: ChainId → ChainTableId for table filtering per chain.
  // 反查包含历史链表版本，后续分配磁盘比例和选择物理表都使用这份映射。
  auto chainToTableMap = locator->buildChainToTableMap(*routingInfo);

  // 先剔除映射能解析出的 EC 链，再按目标号和节点号的组合哈希选出每条链的 GC 负责节点。
  auto localChains = locator->getLocalHeadChains(*routingInfo);
  // 有节点号的 UPTODATE 目标中哈希最大者决定归属，只有其节点在本机且心跳连通时才入选。
  robin_hood::unordered_set<flat::ChainId> localHeadChainSet(localChains.begin(), localChains.end());
  // 此处统计空间查询前的候选链，包含没有配置表的链。
  gcScanChainCount.set(localChains.size());
  XLOGF(INFO, "GcWorker: found {} chains with head target on this machine", localChains.size());

  // computeCapacityLimits now returns fully-populated GcDiskStatus objects
  // with skeleton GcChainSummary entries (chainId, isLocalHead, capacityLimit).
  // 逐个查询同机存储节点，失败的节点不贡献磁盘摘要，全部失败时返回空列表。
  auto diskStatuses = co_await locator->computeCapacityLimits(*routingInfo,
                                                              // 存储客户端的空间查询返回各盘容量和目标编号，供定位器按盘分摊。
                                                              *deps_.storageClient,
                                                              // 盘上也可能有外机负责的链，只有集合内的链才会标为本机负责。
                                                              localHeadChainSet,
                                                              // 定位器通过链编号反查链表，把同盘目标分到相应的容量配额组。
                                                              chainToTableMap,
                                                              // 未指定比例的目标均分剩余份额，扣除时也计入本盘没有目标的已配置比例。
                                                              config_.chain_table_capacity_ratio(),
                                                              // 仅用不超过盘容量的正字节数覆盖分摊基数，磁盘快照仍显示上报容量。
                                                              config_.disk_capacity_override());

  // 等待空间查询期间操作器可能已请求停止，发布快照前再次检查。
  if (stopping_ && stopping_->load(std::memory_order_relaxed)) {
    // 丢弃本次查询结果，不替换磁盘快照也不分派链任务。
    co_return;
  }

  // Publish an initial disk status snapshot immediately so that getDiskStatus
  // returns meaningful data while chain tasks are still running.
  // 只有提供快照接收方时才需要复制磁盘列表。
  if (cb_.diskStatusCb) {
    // 操作器在写锁下整批替换快照，即便空间查询全部失败也会用空列表覆盖旧快照。
    cb_.diskStatusCb(diskStatuses);
  }

  // Group local-head chains by disk for fair interleaving, reading capacity
  // directly from the GcChainSummary entries in diskStatuses.
  //
  // A chain whose targets are spread over several local disks appears once per
  // disk in diskStatuses.  Schedule each chain only once: GC works per chain,
  // and scheduling the extra entries always trips tryMarkInProgress, wasting a
  // pool slot and counting as skipped.
  // 分派项只保存链标识和额度，避免把每块盘的完整摘要带进协程池。
  struct ChainTask {
    // 同一条链跨盘出现时以链编号判重，后续也按此编号认领。
    flat::ChainId chainId;
    // 只取首次入选的摘要额度（字节），定位器已在分摊时处理 EC 折算，跨盘副本的额度不相加。
    uint64_t capacityLimit;
  };
  // 外层按有任务的磁盘分组，内层保留各盘摘要中的链顺序。
  std::vector<std::vector<ChainTask>> chainsByDisk;
  // 此集合只在本轮分组时使用，跨任务的占用检查由操作器另行完成。
  robin_hood::unordered_set<flat::ChainId> scheduledChains;
  // 按空间查询得到的磁盘顺序决定跨盘重复链归入哪组。
  for (const auto &ds : diskStatuses) {
    // 每块盘单独收集尚未分派且由本机负责的链。
    std::vector<ChainTask> diskChains;
    // 盘上列出了受管的 CR 链，包含本机只存放副本却不负责回收的链。
    for (const auto &summary : ds.chains) {
      // 先检查本机归属，再用插入结果筛掉已在其他盘入选的链。
      if (summary.isLocalHead && scheduledChains.insert(summary.chainId).second) {
        // 固定本轮采用的容量上限，后续轮转只改变提交顺序。
        diskChains.push_back(ChainTask{summary.chainId, summary.capacityLimit});
      }
    }
    // 没有新入选链的磁盘无需参与轮转。
    if (!diskChains.empty()) {
      // 将整组移入轮转列表，保留同盘各链的先后次序。
      chainsByDisk.push_back(std::move(diskChains));
    }
  }

  // Round-robin interleave chains across disks.
  // 先生成跨盘交错的提交序列，避免某一块盘的长队列排在其他盘所有任务之前。
  std::vector<ChainTask> interleavedChains;
  {
    // 无盘入选时轮数保持为零，仍会执行后面的指标清理。
    size_t maxChainsPerDisk = 0;
    // 每轮每盘至多贡献一条链，因此需要找出最长的一组。
    for (const auto &dc : chainsByDisk) {
      maxChainsPerDisk = std::max(maxChainsPerDisk, dc.size());
    }
    // 用路由候选数预留空间，实际长度由成功取得的磁盘摘要决定。
    interleavedChains.reserve(localChains.size());
    // 每轮固定盘内下标，从所有磁盘取完这个位置再进入下一轮。
    for (size_t slot = 0; slot < maxChainsPerDisk; slot++) {
      // 依次访问非空磁盘组，轮转约束的是提交顺序，完成顺序由各任务决定。
      for (const auto &dc : chainsByDisk) {
        // 该盘的链已取完时跳过，继续访问同一轮的其他盘。
        if (slot < dc.size()) {
          // 复制链编号和对应额度，使分派循环无需再查盘或重新分摊。
          interleavedChains.push_back(dc[slot]);
        }
      }
    }
  }

  // Shared counters across concurrent chain tasks.
  // 正常返回数由多个池内协程递增，扫描器在收尾日志中读取。
  auto processedChains = std::make_shared<std::atomic<uint64_t>>(0);
  // 仅累计任务捕获的标准异常，单个对象删除失败由链处理器另行统计。
  auto failedChains = std::make_shared<std::atomic<uint64_t>>(0);
  // 分派方逐条增加待完成数，已运行的任务可在分派下一条之前将它减回零。
  auto pendingTasks = std::make_shared<std::atomic<uint64_t>>(0);
  // 每轮只创建一个完成信号，任务可在扫描器开始等待前发出通知。
  auto doneBaton = std::make_shared<folly::coro::Baton>();

  // 分派协程独自记录已认领数量，用来判断是否有任务能发送完成通知。
  uint64_t enqueuedCount = 0;
  // 只统计遍历提交序列时因停机或已被占用而跳过的链。
  uint64_t skippedChains = 0;
  // 保留每条已认领链的共享摘要，汇总时无需重新查询操作器的状态映射。
  std::vector<ChainStatusPtr> enqueuedChainStatuses;

  // Pre-build shared_ptr<vector<String>> per chain table ID so the hot loop
  // below reuses the same allocation for all chains in the same table.
  // 空列表只跳过配置表，基准列举成功后还会独立查找未知表的 GcChunk，即使没列出任何对象。
  auto noConfiguredTables = std::make_shared<std::vector<String>>();
  // 以链表编号索引共享表名列表，避免为每条链各复制一次。
  robin_hood::unordered_map<flat::ChainTableId, std::shared_ptr<std::vector<String>>> tablesPtrCache;
  // 只遍历本轮生效配置中关联非零 CR 链表的分组。
  for (const auto &[ctId, tableNames] : deps_.chainTableToTables) {
    // 每组复制一次表名，任务持有对应共享指针以跨越排队和分页等待。
    tablesPtrCache[ctId] = std::make_shared<std::vector<String>>(tableNames);
  }

  // 扫描器收集逐链日志指针，各处理器只写自己的向量。
  std::vector<std::shared_ptr<std::vector<BlobChangeLog>>> blobChangeLogs;

  // 按轮转顺序逐链认领，前面的任务可能已在池中运行。
  for (const auto &ct : interleavedChains) {
    // Abort enqueuing new tasks if stop has been requested.
    // 每次认领前检查停机请求，已入池任务另通过上下文观察该标志。
    if (stopping_ && stopping_->load(std::memory_order_relaxed)) {
      // 停机后仍逐条统计剩余候选，以区分未分派和执行异常。
      skippedChains++;
      // 跳过认领及登记，循环结束后仍走本轮收尾路径。
      continue;
    }

    // Skip chains that are still being processed from a previous scan cycle.
    // 操作器在集合写锁内检查并插入链编号，插入失败表示已有任务占用该链。
    if (!cb_.tryMarkInProgress(ct.chainId)) {
      // 占用冲突只计为跳过，本轮不等待持有方释放后重试。
      skippedChains++;
      // 未取得占用权，不能清除其他任务的标记或把其摘要计入本轮。
      continue;
    }

    // 先登记待完成数再交给池，避免快速返回的任务先行递减。
    (*pendingTasks)++;
    // 此时只完成了认领，后面的入队等待若被取消，这里没有回滚计数或占用标记。
    enqueuedCount++;

    // Determine which tables to scan for this chain based on its chain table ID.
    // Unconfigured chains still run the processor's unknown-table scan.
    // 这里按轮次快照选择配置表，未知表的键范围由客户端在每次补集查询时另取生效配置确定。
    std::shared_ptr<std::vector<String>> chainTables = noConfiguredTables;
    // 整轮没有配置链表时省去路由反查。
    if (!tablesPtrCache.empty()) {
      auto ctIt = chainToTableMap.find(ct.chainId);
      // 路由未把该链归入任何链表时保留空列表。
      if (ctIt != chainToTableMap.end()) {
        // 路由中存在的链表未必有对应的物理表配置。
        auto cacheIt = tablesPtrCache.find(ctIt->second);
        // 只有本轮配置覆盖该链表时才启用逐表列举。
        if (cacheIt != tablesPtrCache.end()) {
          chainTables = cacheIt->second;
        }
      }
    }

    // Obtain (or create) the per-chain shared status object.
    // 操作器在映射写锁内创建或复用逐链摘要，回调返回时锁已释放。
    auto chainStatus = cb_.getChainStatus(ct.chainId);
    // 先为用量汇总保留一份引用，再把局部引用移入任务上下文。
    enqueuedChainStatuses.push_back(chainStatus);

    // Leave the sink absent when logging is disabled so processors do not
    // retain a second copy of every newly added or evicted blob's key.
    // 默认留空，处理器据此跳过新增对象和淘汰候选的键复制。
    std::shared_ptr<std::vector<BlobChangeLog>> blobChangeLog;
    // 输出目录非空才分配向量，若处理器在进入淘汰阶段前返回，新增记录也不会生成。
    if (!config_.blob_change_log_dir_path().empty()) {
      // 每条链独占一个写入向量，链间无需争用同一把追加锁。
      blobChangeLog = std::make_shared<std::vector<BlobChangeLog>>();
      // 保留交给操作器的引用，避免任务返回时记录随上下文销毁。
      blobChangeLogs.push_back(blobChangeLog);
    }

    // 任务只借用裸指针，服务端在操作器停池后才停止并释放自己持有的客户端。
    auto task = processChainTask(deps_.kvCacheClient.get(),
                                 // 把表列表的共享引用移入协程，保证处理器借用期间列表有效。
                                 std::move(chainTables),
                                 // 用认领时的链编号限定列举和最终释放占用的范围。
                                 ct.chainId,
                                 // 处理器按规则比例从链额度计算保留预算，每轮每链的删除字节上限另行配置。
                                 ct.capacityLimit,
                                 // 任务保留定位器引用，便于处理期间复查路由和同步盘状态。
                                 locator,
                                 // 处理器借用工作配置读取合并失败策略、淘汰开关和规则。
                                 config_,
                                 // 每个任务有独立上下文，删除事件带上执行扫描的工作节点编号。
                                 GcContext{.nodeId = deps_.nodeId,
                                           // 仅为 remove 返回成功的条目发事件，跳过删除失败的候选。
                                           .traceLogCb = cb_.traceLogCb,
                                           // 处理器在阶段切换时持本链写锁发布摘要，其他链可独立更新。
                                           .chainStatus = std::move(chainStatus),
                                           // 停机标志供处理器在分页或批次之间提前退出。
                                           .stopping = stopping_,
                                           // 各链共用新增日志窗口，排队时间不会推迟起点。
                                           .lastWorkerGcTime = lastWorkerGcTime_,
                                           // 新增日志排除本轮起点及以后创建的对象，条件删除另用每条链开工时的秒级时间戳。
                                           .currentWorkerGcTime = currentWorkerGcTime_,
                                           // 淘汰候选在条件删除结果返回前就能写入日志，不能据此认定已删除。
                                           .blobChangeLog = blobChangeLog},
                                 // 把释放占用的回调交给执行者，入队返回时链仍可能在运行。
                                 cb_.clearInProgress,
                                 // 各任务共享本轮的正常返回和异常计数器。
                                 processedChains,
                                 failedChains,
                                 // 任务持有待完成数和通知对象，收尾时按递减前的值决定是否通知。
                                 pendingTasks,
                                 doneBaton);

    // Apply backpressure instead of dropping the chain when the bounded pool
    // queue is full: wait for a free slot so that every local-head chain is
    // dispatched exactly once per scan cycle.  The wait is cancellation-aware,
    // so shutdown still unwinds promptly.
    // 队满时挂起分派协程等待空位，入队返回不代表链已处理完，取消异常也未在此捕获。
    co_await pool_.coEnqueue(std::move(task));
  }

  // Wait for all enqueued tasks to complete.
  // 没有认领任何链时无人发送通知，直接进入统计和旧指标清理。
  if (enqueuedCount > 0) {
    // 若首条链在第二条登记前已发信号，此处不会再等第二条，汇总时可能读到它的旧摘要。
    co_await *doneBaton;
  }

  // Report per-table used capacity aggregated across all processed head chains.
  // Each table tag gets the sum of totalSize from all chains that have blobs in
  // that table.  Tables not seen in any chain are set to 0 so that monitoring
  // reflects the drop when all blobs of a table are evicted or the chain moves away.
  {
    // 按统计表名合并各链的字节数，同一张表在本轮只发布一个总值。
    robin_hood::unordered_map<std::string, int64_t> tableUsedSize;
    // Unknown tables and removed chains must also overwrite their previous metric values.
    // 遍历历史摘要中的表名，包括已从当前路由消失的链。
    for (const auto &[_, previousTables] : deps_.previousTablesByChain) {
      // 旧表可能既不在当前配置中也不再有对象，仍需覆盖上次留存的用量。
      for (const auto &table : previousTables) {
        // 先给旧标签设置零基值，稍后再累加逐链统计。
        tableUsedSize[table] = 0;
      }
    }
    // Initialize all configured tables to 0 so that tables with no blobs still
    // get reported (and former non-zero values are overwritten to 0).
    // 生效配置中首次出现且尚无对象的表也应报告零用量。
    for (const auto &table : deps_.tables) {
      // 这里只初始化汇总表，尚未向记录器发布中间值。
      tableUsedSize[table] = 0;
    }
    // 虚拟表名也可作为统计键，需要和物理表一起初始化。
    for (const auto &tableMapping : config_.virtual_table_mappings()) {
      // 空映射名不产生独立的用量标签。
      if (!tableMapping.virtual_table_name().empty()) {
        // 让本轮未匹配任何对象的虚拟表也能覆盖历史值。
        tableUsedSize[tableMapping.virtual_table_name()] = 0;
      }
    }
    // 只汇总本轮认领的链，缺少磁盘摘要或认领冲突的链不贡献用量，列举失败的链却可能沿用上轮统计。
    for (const auto &chainStatus : enqueuedChainStatuses) {
      // 回调未提供共享摘要时没有可读取的逐表数据。
      if (!chainStatus) {
        // 略过该链，保留其他链对相同表名的贡献。
        continue;
      }
      // 单链读锁与处理器替换摘要的写锁配对，遍历期间表统计容器不会被换掉。
      chainStatus->withRLock([&](const auto &summary) {
        // 按处理器发布的有效表名遍历，虚拟表和未知表都可独立贡献用量。
        for (const auto &ts : summary.tableStats) {
          // 按对象元数据中的长度累加逻辑字节，淘汰后只扣除确认删除的对象，不反映 EC 分片实际释放量。
          tableUsedSize[ts.table] += static_cast<int64_t>(ts.totalSize);
        }
      });
    }
    // 释放各链读锁后再逐表发布汇总结果。
    for (const auto &[table, size] : tableUsedSize) {
      // 以表名作标签覆盖留存值，避免把不同轮次的用量相加。
      gcTableUsedSize.set(size, monitor::TagSet{{monitor::TagKey::kTag, table}});
    }
  }

  // Clear metrics for chains that were previously processed but are no longer
  // head targets on this node.  This zeroes the persistent oldest_access_time
  // ValueRecorder so monitoring reflects the drop immediately.
  // 复制当前物理表名作为各条迁出链共用的清理范围。
  auto tablesToClear = deps_.tables;
  // 逐项补充映射规则可能产生的虚拟表标签。
  for (const auto &tableMapping : config_.virtual_table_mappings()) {
    // 未指定虚拟表名的映射无需生成清理项。
    if (!tableMapping.virtual_table_name().empty()) {
      // 把非空映射名加入公共列表，覆盖仍在配置中的虚拟表。
      tablesToClear.push_back(tableMapping.virtual_table_name());
    }
  }
  // 以历史链编号逐项核对本轮路由，链完全消失时也能找到旧标签。
  for (const auto &[chainId, previousTables] : deps_.previousTablesByChain) {
    // 仅在本机已不负责该链时清零，空间查询失败或本轮跳过不等于归属改变。
    if (!localHeadChainSet.count(chainId)) {
      // 每条迁出链独立扩展清理列表，避免把其旧表名带给其他链。
      auto chainTablesToClear = tablesToClear;
      // 补入配置已删除的表名以及此前扫描发现的未知表名。
      chainTablesToClear.insert(chainTablesToClear.end(), previousTables.begin(), previousTables.end());
      // 清零链用量千分比和各表距最早访问的秒数，操作器中的共享摘要仍保留。
      GcChainProcessor::clearMetrics(chainId, chainTablesToClear);
    }
  }

  // Publish a final disk status snapshot after all chain tasks have completed.
  // 接收方存在时再次发布本轮磁盘信息，此处没有重新查询磁盘。
  if (cb_.diskStatusCb) {
    // 传回的仍是原有磁盘摘要，查询端按链编号合入实时状态并保留归属和额度。
    cb_.diskStatusCb(diskStatuses);
  }

  // 即使本轮日志列表为空，操作器仍可检查之前缓冲的记录是否到期。
  if (cb_.processBlobChangeLog) {
    // 操作器会读取各向量的长度，若完成信号提前到达，这里没有再等后续任务写完向量。
    cb_.processBlobChangeLog(blobChangeLogs);
  }

  XLOGF(INFO,
        "GcWorker: GC scan completed: total={}, enqueued={}, processed={}, skipped={}, failed={}",
        localChains.size(),
        enqueuedCount,
        processedChains->load(),
        skippedChains,
        failedChains->load());
}

}  // namespace hf3fs::gc_worker::server
