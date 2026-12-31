#pragma once

#include <atomic>
#include <memory>

#include "GcChainLocator.h"
#include "GcWorkerConfig.h"
#include "GcWorkerTypes.h"
#include "SyncingDiskTracker.h"
#include "client/mgmtd/MgmtdClient.h"
#include "client/storage/StorageClient.h"
#include "common/utils/Coroutine.h"
#include "common/utils/DynamicCoroutinesPool.h"
#include "fbs/gc_worker/SerdeService.h"
#include "gc_worker/protocol/EventLog.h"

namespace hf3fs::gc_worker::server {

/**
 * @brief Executes a single GC scan cycle: discovers local chains, computes capacity
 * limits, and dispatches per-chain processing concurrently via a DynamicCoroutinesPool.
 */
// runScanCycle 在启用 GC 且取得生效表配置后创建本轮扫描器，各轮共用操作器的协程池。
class GcScanner {
 public:
  // 操作器按轮组装客户端、已生效的表配置和上次统计，供发现链和清理旧指标共用。
  struct Dependencies {
    // 扫描开始时读取路由快照，处理器分页时还可通过定位器重新核对归属。
    std::shared_ptr<::hf3fs::client::MgmtdClient> mgmtdClient;
    // 按本机存储节点查询磁盘容量及目标列表，供定位器分配链额度。
    std::shared_ptr<storage::client::StorageClient> storageClient;  // for spaceInfo queries
    // 链处理器借用客户端列举对象、清理遗留的 GcChunk，再按规则发起条件删除。
    std::shared_ptr<kvcache::KvCacheClient> kvCacheClient;          // for listing and removing blobs
    // 保留生效配置中的全部表名，未关联非零 CR 链表的表也要初始化用量。
    std::vector<String> tables;                                     // from the KvCacheClient effective snapshot
    /// Mapping from ChainTableId to the set of table names that belong to it.
    /// Used to choose configured tables per chain. Chain discovery and unknown-table
    /// scanning also cover chains with no configured tables.
    // 仅按非零 CR 链表编号归集物理表名，缺少映射时仍可列举未知表。
    robin_hood::unordered_map<flat::ChainTableId, std::vector<String>> chainTableToTables;
    // 删除事件记录的是 GC 工作节点编号，同机存储节点另由路由筛选。
    flat::NodeId nodeId;
    // 用主机名匹配同机且心跳连通的存储节点，一台机器可对应多个节点。
    String hostname;
    // 借用操作器定期刷新的同步盘集合，未提供跟踪器时定位器返回未命中。
    const SyncingDiskTracker *syncingDiskTracker = nullptr;
    /// Tables reported by previous scans, including chains no longer in routing.
    // 即使上次摘要没有表统计也保留链号，归属变化时仍需清零该链的用量比例。
    robin_hood::unordered_map<flat::ChainId, std::vector<String>> previousTablesByChain;
  };

  /// Grouped callbacks passed from GcWorkerOperator into the scanner.
  // 回调把跨轮状态留在操作器中，扫描器只持有本轮需要的访问入口。
  struct Callbacks {
    // 处理器为每个条件删除成功的对象回传 GC_DELETE，EC 对象此时仍可能留有待清理的分片。
    std::function<void(const GcWorkerEventTrace &)> traceLogCb;
    // 按链编号在映射写锁下取得或新建摘要，摘要内容另有逐链读写锁。
    std::function<ChainStatusPtr(flat::ChainId)> getChainStatus;
    // 在操作器的集合写锁内尝试插入链编号，返回假表示已有任务占用该链。
    std::function<bool(flat::ChainId)> tryMarkInProgress;
    // 任务收尾时从同一集合移除链编号，让后续扫描可以重新认领。
    std::function<void(flat::ChainId)> clearInProgress;
    // 可选回调按值接收整批磁盘快照，查询时再合入逐链实时状态。
    std::function<void(std::vector<GcDiskStatus>)> diskStatusCb;
    // 操作器缓冲各链的新增和淘汰候选记录，累计条数达到阈值或距上次转储超过间隔时安排异步写入。
    std::function<void(std::vector<std::shared_ptr<std::vector<BlobChangeLog>>>)> processBlobChangeLog;
  };

  // 调用方须让配置、协程池和回调引用的操作器在链任务使用期间保持有效。
  GcScanner(const GcWorkerConfig &config,
            Dependencies deps,
            DynamicCoroutinesPool &pool,
            std::shared_ptr<std::atomic<bool>> stopping,
            UtcTime lastWorkerGcTime,
            UtcTime currentWorkerGcTime,
            Callbacks callbacks)
      // 只借用工作配置，容量分配和逐链处理会分别读取所需选项。
      : config_(config),
        // 接管本轮依赖，避免异步查询期间引用调用方的局部表容器。
        deps_(std::move(deps)),
        // 复用操作器已启动的池，扫描器不负责停池。
        pool_(pool),
        // 与操作器共享停机信号，分派前和链处理期间都可检查退出请求。
        stopping_(std::move(stopping)),
        // 只在淘汰规则遍历中筛选新增日志，创建时间等于上次轮次起点的对象也入选。
        lastWorkerGcTime_(lastWorkerGcTime),
        // 本轮调度时间是排除的右端点，各链不以各自开工时间划分新增窗口。
        currentWorkerGcTime_(currentWorkerGcTime),
        // 保存回调集合，分派时再把链任务需要的回调复制进协程。
        cb_(std::move(callbacks)) {}

  /**
   * @brief Runs one full GC scan cycle.
   * Discovers local chains, dispatches per-chain GC work into the coroutine
   * pool for concurrent processing, and waits for all tasks to complete.
   */
  // 有任务时只等一次待完成数归零的通知，调用方不能据此断定最后提交的链也已完成。
  CoTask<void> scan();

 private:
  // 工作配置由操作器传入，与本轮复制的表名快照分开存放。
  const GcWorkerConfig &config_;
  // 本轮持有客户端和表名副本，同步盘跟踪器仍归操作器所有。
  Dependencies deps_;
  // 所有磁盘的任务共用这个有界池，队列满时分派协程需要等待。
  DynamicCoroutinesPool &pool_;
  // 空指针表示不检查停机标志，置位后已发出的请求仍需自行返回。
  std::shared_ptr<std::atomic<bool>> stopping_;
  // 首轮起点取操作器构造时间，后续取上次更新的轮次时间。
  UtcTime lastWorkerGcTime_;
  // 操作器在调用扫描前就将此值保存为下轮起点，本轮缺少路由时也不会补扫这段新增日志。
  UtcTime currentWorkerGcTime_;
  // 其中的回调捕获操作器指针，复制回调不延长操作器寿命。
  Callbacks cb_;
};

}  // namespace hf3fs::gc_worker::server
