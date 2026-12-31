#pragma once

#include <atomic>
#include <folly/Synchronized.h>
#include <memory>

#include "analytics/StructuredTraceLog.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/DynamicCoroutinesPool.h"
#include "fbs/gc_worker/SerdeService.h"
#include "gc_worker/protocol/EventLog.h"
#include "gc_worker/service/GcWorkerConfig.h"
#include "gc_worker/service/GcWorkerTypes.h"
#include "gc_worker/service/SyncingDiskTracker.h"

namespace hf3fs::gc_worker::server {

// 管理对象借用服务器读取节点身份、线程池和客户端。
class GcWorkerServer;

/**
 * @brief Core GC worker operator.
 *
 * Manages the periodic GC scan loop via BackgroundRunner and
 * serves RPC queries for per-chain GC status.
 *
 * The actual GC scanning logic is delegated to GcScanner.
 */
// 统一管理周期扫描、跨轮链状态、同步盘快照及变更日志。
class GcWorkerOperator {
 public:
  // 构造时即启动后台任务，调用前需准备好服务端客户端。
  GcWorkerOperator(GcWorkerServer &server, const GcWorkerConfig &config);
  // 正常销毁前由服务器显式等待停止协程。
  ~GcWorkerOperator();

  /// Returns per-disk observability snapshots with enriched per-chain GC status.
  // 按存储节点过滤盘快照后逐链读取摘要，响应中的链状态可能来自不同轮次。
  GetDiskStatusRsp getDiskStatus(const GetDiskStatusReq &req) const;

  // 先通知链任务退出，再等待后台任务和专用协程池收尾。
  CoTask<void> stop();

 private:
  /// Returns (or creates) the shared status object for a chain.
  // 相同链号跨轮复用同一个带读写锁的摘要。
  ChainStatusPtr getOrCreateChainStatus(flat::ChainId chainId);

  /// Replaces the full disk status snapshot (called from GcScanner after each scan cycle).
  // 整体替换盘列表，空间查询失败的节点不会沿用上一轮的磁盘记录。
  void updateDiskStatus(std::vector<GcDiskStatus> disks);

  /// Appends a trace log event (called from GcScanner via callback).
  // 条件删除成功后把事件追加到结构化跟踪日志。
  void appendTraceLog(const GcWorkerEventTrace &trace) { eventTrace_.append(trace); }

  /**
   * @brief Wrapper called by BackgroundRunner. Handles the enable_gc guard,
   * then delegates to GcScanner::scan().
   */
  // 为一轮扫描准备生效配置、历史表名和链任务回调。
  CoTask<void> runScanCycle();

  /// Periodically reports per-chain GC duration to a ValueRecorder.
  // 从各链最近发布的状态计算进行中耗时，空闲链报告零。
  CoTask<void> reportChainGcDuration();

  /// Attempts to mark a chain as in-progress. Returns true if successful (not already in-progress).
  // 原子地检查并登记进程内在途链，重复登记返回假。
  bool tryMarkInProgress(flat::ChainId chainId);

  /// Removes a chain from the in-progress set.
  // 由链任务收尾路径撤销登记，允许后续扫描重新领取。
  void clearInProgress(flat::ChainId chainId);

  /// Dump blob change log to parquet file
  // 将已移出缓冲区的批次写到指定文件，以写入器状态报告结果。
  bool dumpBlobChangeLog(const Path &filePath, const std::vector<std::shared_ptr<std::vector<BlobChangeLog>>> &logs);

  /// process blob change log from GcScanner
  // 接管各链的变更向量，达到数量或时间门槛后异步写出。
  void processBlobChangeLog(std::vector<std::shared_ptr<std::vector<BlobChangeLog>>> logs);

  // 借用服务器取得节点信息及共享客户端，服务器须覆盖后台任务寿命。
  GcWorkerServer &server_;
  // 引用运行期配置，扫描开关和间隔可在各轮间变化。
  const GcWorkerConfig &config_;

  /// Shared flag set to true before BackgroundRunner::stopAll() is called so
  /// that in-progress GcChainProcessor tasks can detect the shutdown early and
  /// abort after their current RPC completes, rather than running to
  /// completion (which can take many minutes).
  // 管理对象发出停止信号，处理器共享读取，不能据此判定任务已完成。
  std::shared_ptr<std::atomic<bool>> stopping_;
  // 保存上次进入扫描准备阶段的时间，划分新增对象的记录区间。
  UtcTime lastWorkerGcTime_{};
  // 在变更缓冲区写锁内推进上次取批时间，写文件失败也不回退。
  UtcTime lastDumpBlobChangeLogTime_{};
  // 托管三项周期任务和按需提交的一次性写文件任务。
  BackgroundRunner backgroundRunner_;
  // 单独执行按链派发的工作，队列满时扫描器等待空位。
  DynamicCoroutinesPool gcPool_;
  // 持有成功删除事件的输出端，独立于候选变更批次。
  analytics::StructuredTraceLog<GcWorkerEventTrace> eventTrace_;
  // 跨轮持有同步盘集合，各定位器只借用其地址。
  SyncingDiskTracker syncingDiskTracker_;

  /// Per-chain GC status.  Each chain has its own Synchronized<GcChainSummary>
  /// shared with its GcChainProcessor via shared_ptr.  The outer map is only
  /// locked briefly to insert/lookup entries, never during chain processing.
  // 外层锁只保护链号到指针的映射，阶段写入和查询使用各链自己的锁。
  mutable folly::Synchronized<robin_hood::unordered_map<flat::ChainId, ChainStatusPtr>> chainStatusMap_;

  /// Per-disk observability snapshot, atomically replaced after each scan cycle.
  // 查询在读锁内复制整份盘列表，扫描器在写锁内替换它。
  mutable folly::Synchronized<std::vector<GcDiskStatus>> diskStatusSnapshot_;

  /// blob change logs of all chains, dumped to disk when it reaches capacity.
  // 写锁保护批次追加、计数和移出，不保护链处理器对各自向量内容的写入。
  folly::Synchronized<std::vector<std::shared_ptr<std::vector<BlobChangeLog>>>> blobChangeLogBuffer_;
  // 单个许可限制同时写文件的任务数，不限制已排队的批次。
  hf3fs::Semaphore blobChangeLogDump_{1};

  /// Tracks chains currently being processed to prevent duplicate concurrent GC on the same chain.
  // 集合写锁串行化认领与释放，只在当前进程内防止同链重入。
  folly::Synchronized<robin_hood::unordered_set<flat::ChainId>> inProgressChains_;
};

}  // namespace hf3fs::gc_worker::server
