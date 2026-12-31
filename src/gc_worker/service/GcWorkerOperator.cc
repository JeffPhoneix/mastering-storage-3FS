#include "GcWorkerOperator.h"

#include <folly/functional/Partial.h>
#include <folly/logging/xlog.h>

#include "GcScanner.h"
#include "GcWorkerServer.h"
#include "common/monitor/Recorder.h"
#include "common/utils/SemaphoreGuard.h"

namespace hf3fs::gc_worker::server {
namespace {
monitor::ValueRecorder gcChainGcDuration{"gc_worker.chain_gc_duration", std::nullopt, /*resetWhenCollect=*/false};
monitor::OperationRecorder gcDumpBlobChangeLog{"gc_worker.dump_blob_change_log"};
}  // namespace

// 服务器创建管理对象时先准备按链执行的资源，再注册周期任务。
GcWorkerOperator::GcWorkerOperator(GcWorkerServer &server, const GcWorkerConfig &config)
    // 保留服务器引用以便各轮读取客户端和节点身份。
    : server_(server),
      // 共享服务配置，后台回调可读取最新开关。
      config_(config),
      // 所有链共用一个初始为假的协作停止标志。
      stopping_(std::make_shared<std::atomic<bool>>(false)),
      // 首轮新增对象记录从管理对象创建时起算。
      lastWorkerGcTime_(UtcTime::now()),
      // 首次日志超时判断也从启动时开始计时。
      lastDumpBlobChangeLogTime_(UtcTime::now()),
      // 周期回调由服务器后台线程池执行。
      backgroundRunner_(server_.tpg().bgThreadPool()),
      // 将耗时的链处理交给按配置限流的专用协程池。
      gcPool_(config.gc_pool(), "GcPool"),
      // 按事件配置初始化成功删除的跟踪输出。
      eventTrace_(config.event_trace_log()) {
  // 在扫描器可能提交链任务前启动工作池。
  auto res = gcPool_.start();
  // 工作池无法启动时按致命错误处理，避免扫描等待无人消费的队列。
  XLOGF_IF(FATAL, res.hasError(), "Failed to start GC coroutine pool: {}", res.error());
  // 注册后即可执行第一轮，后续间隔由运行器在每轮结束时读取。
  backgroundRunner_.start("GcScan",
                          // 回调借用当前对象，因此销毁前需等待运行器退出。
                          folly::partial(&GcWorkerOperator::runScanCycle, this),
                          // 间隔为零时运行器会在本轮结束后退出循环。
                          config_.gc_scan_interval_getter());
  // 单独调度链耗时采样，使长扫描进行时也能读取状态。
  backgroundRunner_.start("ChainStatusReport", folly::partial(&GcWorkerOperator::reportChainGcDuration, this), [] {
    // 以一秒为采样周期，运行器会扣除本轮耗时。
    return 1_s;
  });
  // 同步盘刷新独立于回收开关，避免每条链重复遍历全部路由。
  backgroundRunner_.start(
      "SyncingDiskRefresh",
      [this]() -> CoTask<void> {
        // 从共享管理客户端读取路由，版本未变则复用原集合。
        syncingDiskTracker_.refresh(server_.getMgmtdClient());
        co_return;
      },
      // 每秒检查一次，查询到的同步盘集合可能滞后于最新路由。
      [] { return 1_s; });
}

// 默认析构释放成员，服务器在此之前显式调用停止协程。
GcWorkerOperator::~GcWorkerOperator() = default;

// 关闭顺序让仍在等待链任务的扫描协程有机会收尾。
auto GcWorkerOperator::stop() -> CoTask<void> {
  // Signal in-progress chain processors to abort early (after their current
  // RPC completes) before we wait for BackgroundRunner to finish.
  // 只发布停止意图，不中断已经发出的存储请求。
  stopping_->store(true, std::memory_order_relaxed);
  // 运行器拒绝新任务并请求取消，等待登记的回调释放捕获对象。
  co_await backgroundRunner_.stopAll();
  // 扫描回调退出后再停链任务池，这里没有向服务器传递停池的返回状态。
  gcPool_.stopAndJoin();
}

// 为扫描器返回可跨协程持有的链状态，保留已有轮次的统计。
ChainStatusPtr GcWorkerOperator::getOrCreateChainStatus(flat::ChainId chainId) {
  // 查找与首次创建都在映射写锁内，防止同链分配出两个状态对象。
  return chainStatusMap_.withWLock([&](auto &map) -> ChainStatusPtr {
    // 首次访问会为该链插入一个空指针槽位。
    auto &ptr = map[chainId];
    // 已有状态直接复用，避免覆盖处理器正在更新的摘要。
    if (!ptr) {
      // 每条链独立加锁，其他链写入时无需等待此链的查询。
      ptr = std::make_shared<folly::Synchronized<GcChainSummary>>();
    }
    // 复制共享指针返回，离开映射锁后仍可访问该摘要。
    return ptr;
  });
}

// 从盘快照和各链独立发布的状态拼出响应，两者取样时刻可能不同。
GetDiskStatusRsp GcWorkerOperator::getDiskStatus(const GetDiskStatusReq &req) const {
  // 空快照或过滤无匹配时返回空磁盘列表。
  GetDiskStatusRsp rsp;

  // Step 1: Copy the disk snapshot under a short-held read lock, then filter outside the lock.
  // 用局部副本承担后续筛选和摘要替换。
  std::vector<GcDiskStatus> disksCopy;
  // 读锁只覆盖复制，释放后扫描器即可发布下一份盘快照。
  diskStatusSnapshot_.withRLock([&](const auto &disks) { disksCopy = disks; });

  // 空节点列表表示查询该回收进程已发布的全部磁盘。
  if (req.nodeIds.empty()) {
    // 直接转移副本，省去逐盘筛选。
    rsp.disks = std::move(disksCopy);
  } else {
    // 按存储节点编号建立集合，重复请求项不会复制磁盘。
    robin_hood::unordered_set<flat::NodeId> filter(req.nodeIds.begin(), req.nodeIds.end());
    // 保留快照中的磁盘顺序逐项匹配。
    for (auto &d : disksCopy) {
      // 匹配盘所属的存储节点，而非接收请求的回收节点。
      if (filter.count(d.nodeId)) {
        // 仅将命中记录从局部副本移入响应。
        rsp.disks.push_back(std::move(d));
      }
    }
  }

  // Step 2: Merge live GC processing status into skeleton summaries.
  // Full struct copy preserves all GC status fields and automatically picks
  // up new fields added to GcChainSummary.  Identity fields (chainId,
  // isLocalHead, capacityLimit) come from the skeleton and are restored
  // after the copy so they always reflect the latest routing state.
  // 暂存跨锁可用的共享指针，避免同时持有映射锁和链锁。
  robin_hood::unordered_map<flat::ChainId, ChainStatusPtr> statusPtrs;
  // 在映射读锁内复制索引，之后新建的链状态留待下次查询读取。
  chainStatusMap_.withRLock([&](const auto &map) { statusPtrs = map; });

  // 只对通过节点筛选的磁盘补充运行状态。
  for (auto &disk : rsp.disks) {
    // 即使本机已不负责某链，仍按链号合并此前留下的摘要。
    for (auto &summary : disk.chains) {
      // 用磁盘条目携带的链号关联实时摘要。
      auto it = statusPtrs.find(summary.chainId);
      // 以复制索引时可见的指针为准，本轮尚未派发的链也可能有上轮摘要。
      if (it == statusPtrs.end() || !it->second) {
        // 保留本轮路由生成的默认摘要。
        continue;
      }
      // 单链读锁与处理器整份发布摘要的写锁互斥，避免混读一次写入的部分字段。
      it->second->withRLock([&](const auto &live) {
        // 先保存路由中的链号，实时摘要可能尚未初始化。
        auto chainId = summary.chainId;
        // 归属以盘快照为准，避免旧轮次的状态改变本机负责标志。
        auto isLocalHead = summary.isLocalHead;
        // 同链跨盘只派发一次，任务采用的首条配额可能与当前盘条目不同。
        auto capacityLimit = summary.capacityLimit;
        // 一次复制该链最近发布的阶段、错误和统计字段。
        summary = live;
        // 恢复用于关联本盘记录的链号。
        summary.chainId = chainId;
        // 恢复扫描器按当轮路由判定的归属。
        summary.isLocalHead = isLocalHead;
        // 恢复当前磁盘条目的配额，结束本链合并。
        summary.capacityLimit = capacityLimit;
      });
    }
  }

  // 返回局部构造的响应，序列化期间无需占用任何状态锁。
  return rsp;
}

// 接收扫描前后的盘列表，调用者交出该副本的所有权。
void GcWorkerOperator::updateDiskStatus(std::vector<GcDiskStatus> disks) {
  // 写锁内整体替换，查询只会复制替换前或替换后的完整列表。
  diskStatusSnapshot_.withWLock([&](auto &snapshot) { snapshot = std::move(disks); });
}

// 在任务入队前尝试独占当前进程内的链号。
bool GcWorkerOperator::tryMarkInProgress(flat::ChainId chainId) {
  // 将查重和登记合为一次加锁插入，失败者不再派发任务。
  return inProgressChains_.withWLock([&](auto &set) { return set.insert(chainId).second; });
}

// 链处理正常返回或任务捕获 std::exception 后撤销登记，不改写最后发布的阶段。
void GcWorkerOperator::clearInProgress(flat::ChainId chainId) {
  // 与登记使用同一写锁，移除后后续轮次才能重新认领。
  inProgressChains_.withWLock([&](auto &set) { set.erase(chainId); });
}

// ---------------------------------------------------------------------------
// Background scan cycle
// ---------------------------------------------------------------------------

// 为本轮扫描组装配置快照、历史统计索引和回调。
CoTask<void> GcWorkerOperator::runScanCycle() {
  // 每轮入口检查热更新开关，关闭时不刷新盘状态。
  if (!config_.enable_gc()) {
    // 结束本次调用，运行器仍按配置决定是否进入下一轮。
    co_return;
  }

  // Use the same accepted table snapshot as KvCache reads/writes and unknown-table scans.
  // 全部生效表名用于扫描结束时初始化统计值。
  std::vector<String> tables;
  // 复制链表编号映射到需要在该组链上列举的物理表。
  robin_hood::unordered_map<flat::ChainTableId, std::vector<String>> chainTableToTables;
  // 本轮配置表清单取自这份快照，客户端扫描未知表时还会逐页重读生效配置。
  auto tableConfigs = server_.getKvCacheClient()->getEffectiveConfig();
  // 未初始化与已初始化但没有配置表不同，后者仍能发现未知表。
  if (!tableConfigs) {
    XLOG(WARN, "Skipping GC scan: KvCache effective table snapshot is not initialized");
    // 等待后续周期重新取配置，本次不推进新增对象时间边界。
    co_return;
  }
  // 逐个读取生效表定义，同时构造全量名称和定向列举索引。
  for (const auto &[name, tc] : tableConfigs->tables) {
    // 即使没有有效链表编号，也保留表名供统计清零。
    tables.push_back(name);
    // 零号不作为明确的复制链表分配。
    if (tc->cr_chain_table_id != flat::ChainTableId(0)) {
      // 同一链表可对应多个物理表，需保留全部名称。
      chainTableToTables[tc->cr_chain_table_id].push_back(name);
    }
  }

  // Keep previously discovered names available for metric cleanup even after a
  // table disappears or its chain is removed from the current routing snapshot.
  // 先复制共享引用，随后读取历史表名时不占用外层索引锁。
  robin_hood::unordered_map<flat::ChainId, ChainStatusPtr> statusPtrs;
  // 映射读锁阻止并发插入破坏遍历，链内状态仍可单独更新。
  chainStatusMap_.withRLock([&](const auto &map) { statusPtrs = map; });
  // 按链保存上次发布的表名，覆盖已从配置消失的表。
  robin_hood::unordered_map<flat::ChainId, std::vector<String>> previousTablesByChain;
  // 检查所有已有链状态，包括当前路由可能已移走的链。
  for (const auto &[chainId, status] : statusPtrs) {
    // 空指针没有可恢复的历史统计。
    if (!status) continue;
    // 为当前链保留独立列表，空列表也能标识曾处理的链。
    auto &previousTables = previousTablesByChain[chainId];
    // 持有单链读锁，防止处理器替换表统计数组。
    status->withRLock([&](const auto &summary) {
      // 遍历最近发布的各表统计，包含先前发现的未知表。
      for (const auto &ts : summary.tableStats) {
        // 只复制后续清理所需的名字，不携带整份统计。
        previousTables.push_back(ts.table);
      }
    });
  }

  // 新增记录包含上次推进边界的时刻，首轮从管理对象构造时算起。
  auto lastWorkerGcTime = lastWorkerGcTime_;
  // 本轮取时作为不含上界，所有链共享同一区间。
  auto currentWorkerGcTime = UtcTime::now();
  // 扫描前即推进边界，后续早退或单链失败不会自动回滚。
  lastWorkerGcTime_ = currentWorkerGcTime;

  // 扫描器保存在本轮协程中，跨等待点持有依赖和回调。
  GcScanner scanner(config_,
                    // 把服务端资源和本轮计算出的索引一起交给扫描器。
                    GcScanner::Dependencies{
                        // 管理客户端用于初始路由和分页时的归属复查。
                        .mgmtdClient = server_.getMgmtdClient(),
                        // 空间查询客户端负责取得各节点磁盘和目标列表。
                        .storageClient = server_.getStorageClient(),
                        // 对象客户端负责列举、残留清理和条件删除。
                        .kvCacheClient = server_.getKvCacheClient(),
                        // 移交全量表名用于统计初始化。
                        .tables = std::move(tables),
                        // 按链表复用表名列表，无匹配时仍可进行未知表扫描。
                        .chainTableToTables = std::move(chainTableToTables),
                        // 成功删除事件使用回收节点编号标明来源。
                        .nodeId = server_.appInfo().nodeId,
                        // 用主机名关联同机的存储节点。
                        .hostname = server_.appInfo().hostname,
                        // 借用跨轮更新的同步盘缓存，避免每轮重新预热。
                        .syncingDiskTracker = &syncingDiskTracker_,
                        // 移交历史名称，供失去归属的链清理旧统计。
                        .previousTablesByChain = std::move(previousTablesByChain),
                    },
                    // 工作池由管理对象持有，跨扫描轮次复用。
                    gcPool_,
                    // 扫描器和各链处理器都能观察同一停止请求。
                    stopping_,
                    // 传递创建时间区间的左端点。
                    lastWorkerGcTime,
                    // 传递本轮统一的右端点。
                    currentWorkerGcTime,
                    // 回调捕获管理对象，跨轮状态的锁和所有权留在此处。
                    GcScanner::Callbacks{
                        // 仅在逐项删除成功后追加结构化事件。
                        .traceLogCb = [this](const GcWorkerEventTrace &trace) { appendTraceLog(trace); },
                        // 为待派发链取得可由状态查询并发读取的摘要。
                        .getChainStatus = [this](flat::ChainId chainId) { return getOrCreateChainStatus(chainId); },
                        // 入队前检查本进程是否已有该链在途。
                        .tryMarkInProgress = [this](flat::ChainId chainId) { return tryMarkInProgress(chainId); },
                        // 链任务收尾时先撤销登记，再更新待完成计数。
                        .clearInProgress = [this](flat::ChainId chainId) { clearInProgress(chainId); },
                        // 派发前后发布的是同一份磁盘列表，链进度由查询另行合并。
                        .diskStatusCb = [this](std::vector<GcDiskStatus> disks) { updateDiskStatus(std::move(disks)); },
                        // 扫描器通过此回调交回按链收集的变更向量。
                        .processBlobChangeLog =
                            [this](std::vector<std::shared_ptr<std::vector<BlobChangeLog>>> logs) {
                              // 转交缓冲区按数量和时间决定是否写文件。
                              processBlobChangeLog(std::move(logs));
                            }});

  // 准备依赖期间也可能收到停止请求，派发前再检查一次。
  if (stopping_->load(std::memory_order_relaxed)) {
    // 放弃本轮，局部扫描器及所持快照随协程退出释放。
    co_return;
  }
  // 扫描器逐链入队前才递增计数，早先任务可能在派发结束前就把计数减到零并发出完成信号。
  // 此处只等扫描协程返回，不能据此断定最后入队的链也已退出。
  co_await scanner.scan();
}

// 周期读取各链状态，报告当前轮自扫描开始经过的整秒数。
CoTask<void> GcWorkerOperator::reportChainGcDuration() {
  // 所有链共用采样时间，后读取的摘要可能刚开始新一轮。
  auto now = UtcClock::now();

  // Snapshot the chain status pointers under a short-held read lock.
  // 在局部保存指针，使逐链采样不阻塞新链登记。
  robin_hood::unordered_map<flat::ChainId, ChainStatusPtr> statusPtrs;
  // 只在复制映射期间持有外层读锁。
  chainStatusMap_.withRLock([&](const auto &map) { statusPtrs = map; });

  // 逐链读取独立状态，采样无需等待整轮结束。
  for (const auto &[chainId, statusPtr] : statusPtrs) {
    // 空槽位没有有效的阶段或开始时间。
    if (!statusPtr) {
      // 继续采样其他链。
      continue;
    }
    // 将链号转换为本项指标使用的字符串。
    auto chainStr = fmt::to_string(uint32_t(chainId));
    // 此处实例维度按链号区分各自的耗时。
    auto tagSet = monitor::TagSet{{monitor::TagKey::kInstance, chainStr}};

    // 在同一读锁内取阶段和起点，避免跨阶段拼接。
    statusPtr->withRLock([&](const auto &summary) {
      // 空闲状态表示当前没有正在计时的扫描。
      if (summary.state == gc_worker::GcChainState::IDLE) {
        // 覆盖上次非零值，避免已完成的链继续显示运行时间。
        gcChainGcDuration.set(0, tagSet);
      } else {
        // 采样时间早于新起点时钳到零，避免报告负时长。
        auto elapsed = (now > summary.scanStartTime) ? (now - summary.scanStartTime) : Duration{};
        // 按整秒记录自本轮扫描开始的累计时间。
        gcChainGcDuration.set(std::chrono::duration_cast<std::chrono::seconds>(elapsed).count(), tagSet);
      }
    });
  }
  co_return;
}

// 将一批链日志按向量顺序写入指定文件，返回结束尾部行组后的写入状态。
bool GcWorkerOperator::dumpBlobChangeLog(const Path &filePath,
                                         const std::vector<std::shared_ptr<std::vector<BlobChangeLog>>> &logs) {
  // 创建对应变更记录结构的列式写入器。
  auto openRes = analytics::SerdeObjectWriter<BlobChangeLog>::open(filePath);
  // 文件打开失败直接报告失败，调用者只告警。
  if (!openRes) return false;

  // 接管写入器，离开函数时释放其文件资源。
  auto serdeWriter = std::move(*openRes);
  // 统计上次结束行组后提交的记录数。
  uint64_t cnt = 0;

  // 每个共享向量对应一条链收集的变更。
  for (const auto &logVecPtr : logs) {
    // 逐条写出该链的新增和候选驱逐记录。
    for (const auto &log : *logVecPtr) {
      // 按结构字段序列化当前变更。
      serdeWriter << log;
      // 计数以记录为单位，跨链继续累计。
      cnt += 1;
      // 计数超过 1,048,576 条时才主动结束当前行组。
      if (cnt > (1 << 20)) {
        // 为下一个行组重新计数。
        cnt = 0;
        // 提交当前行组以限制持续累积的记录量。
        serdeWriter.endRowGroup();
      }
      // 写入器失效时仅跳出当前向量的内层循环。
      if (!serdeWriter) break;
    }
  }

  // 提交不足分组门槛的尾部记录。
  serdeWriter.endRowGroup();

  // 此处先取状态，析构关闭文件时写入页脚的失败无法反映在返回值中。
  return serdeWriter.ok();
}

// 合并各轮变更，达到门槛后在后台串行写出取走的批次。
void GcWorkerOperator::processBlobChangeLog(std::vector<std::shared_ptr<std::vector<BlobChangeLog>>> logs) {
  // 目录为空时丢弃本次输入，已缓冲的批次留在原处，停机时没有强制写出步骤。
  if (config_.blob_change_log_dir_path().empty()) return;

  // 局部批次承接移出的共享向量，使文件操作无需持有缓冲区锁。
  std::vector<std::shared_ptr<std::vector<BlobChangeLog>>> dumpLogs;
  // 本次回调时间同时用于超时判断和文件区间终点。
  auto currentTime = UtcTime::now();
  // 暂存上批取出时间，稍后作为本批文件名的区间起点。
  UtcTime lastDumpBlobChangeLogTime;
  // 用同一写锁保护批次追加、门槛判断和取批时间推进。
  blobChangeLogBuffer_.withWLock([&](auto &buffer) {
    // insert into buffer
    // 移动各链共享指针，避免复制每条对象记录。
    buffer.insert(buffer.end(), std::make_move_iterator(logs.begin()), std::make_move_iterator(logs.end()));

    // check if it reaches capacity or reaches time
    // 容量按记录总条数判断，不能用链向量个数代替。
    uint64_t entry_num = 0;
    // 检查所有尚未写出的链批次。
    for (const auto &vec : buffer) {
      // 累加当前向量的实际记录数。
      entry_num += vec->size();
    }
    // 条数达到上限或间隔严格超出阈值时整批移出，时间条件仅在回调时检查。
    if (entry_num >= config_.blob_change_log_buffer_capacity() ||
        currentTime - lastDumpBlobChangeLogTime_ > config_.blob_change_log_time_interval()) {
      // 转移整个缓冲区，后续回调可另行累积。
      dumpLogs = std::move(buffer);
      // 保存旧边界用于标识该批次。
      lastDumpBlobChangeLogTime = lastDumpBlobChangeLogTime_;
      // 在排队前推进时间，写入失败也不会重新放回原批次。
      lastDumpBlobChangeLogTime_ = currentTime;
    }
  });

  // write to parquet
  // 未取出任何向量时不创建目录或提交任务。
  if (!dumpLogs.empty()) {
    // 锁外重新读取可热更新的目录设置。
    auto dir_path = config_.blob_change_log_dir_path();
    // 取批后目录可能已被关闭。
    if (dir_path.empty()) {
      // 已移出的批次随本次调用释放，不重新入缓冲区。
      return;
    }
    // 按日期分目录，文件名包含主机名和两次取批的秒级时间。
    auto path = Path(dir_path) / fmt::format("{:%Y-%m-%d}", currentTime) /
                fmt::format("{}-GC-{:%Y%m%d-%H%M%S}--{:%Y%m%d-%H%M%S}.parquet",
                            server_.appInfo().hostname,
                            lastDumpBlobChangeLogTime,
                            currentTime);
    // 使用错误码接收建目录失败信息。
    boost::system::error_code ec;
    // 在扫描回调中尝试创建日期目录，实际文件写入另行排队。
    boost::filesystem::create_directories(path.parent_path(), ec);
    // 创建失败仅告警，下面仍会尝试打开文件。
    if (UNLIKELY(ec.failed())) {
      XLOGF(WARN,
            "GcWorkerOperator: failed to create directories for blob change log at {}, error: {}",
            path.parent_path(),
            ec.message());
    }
    // 提交一次性任务后即可返回，运行器停机拒绝提交时这里未检查返回值。
    backgroundRunner_.startOnce("BlobChangeLogDump",
                                // 将路径和向量移入闭包，使扫描返回后仍保留写入数据。
                                [this, dumpLogs = std::move(dumpLogs), path = std::move(path)]() -> CoTask<void> {
                                  // 用作用域守卫管理唯一写入许可，退出时自动归还。
                                  SemaphoreGuard guard(blobChangeLogDump_);
                                  // 等待其他批次写完，等待期间不占用缓冲区写锁。
                                  co_await guard.coWait();
                                  // 取得许可后才开始记录本次写文件操作。
                                  auto recordGuard = gcDumpBlobChangeLog.record();
                                  // 在后台任务内同步写出整批并检查写入器状态。
                                  bool ok = dumpBlobChangeLog(path, dumpLogs);
                                  // 按写入函数返回值区分成功和告警，不单独核验文件关闭结果。
                                  if (ok) {
                                    // 记录成功结果，失败分支只告警且不重试。
                                    recordGuard.succ();
                                  } else {
                                    XLOGF(WARN, "GcWorkerOperator: blob change log write to {} failed", path);
                                  }
                                  // 协程退出释放许可，运行器随后可释放闭包持有的批次。
                                  co_return;
                                });
  }
}

}  // namespace hf3fs::gc_worker::server
