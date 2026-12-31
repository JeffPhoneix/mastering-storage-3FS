#pragma once

#include <map>

#include "SyncingDiskTracker.h"
#include "client/mgmtd/MgmtdClient.h"
#include "client/storage/StorageClient.h"
#include "common/utils/Coroutine.h"
#include "fbs/gc_worker/SerdeService.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/mgmtd/RoutingInfo.h"
#include "fbs/storage/Common.h"

namespace hf3fs::gc_worker::server {

/**
 * @brief Handles chain-to-node GC ownership checks and per-target capacity computation.
 *
 * Responsible for:
 * - Finding chains whose GC owner resides on the local machine.
 *   The GC owner is determined by hashing each UPTODATE target's (targetId, nodeId)
 *   and picking the node with the highest hash, giving a uniform assignment.
 * - Checking whether a chain's GC owner is still local (for failover detection).
 * - Computing per-target capacity limits from disk space info.
 */
// 为每轮扫描定位本机负责的链，并把物理盘空间换算为链回收预算。
class GcChainLocator {
 public:
  /// @param chainTableToTables  Mapping from ChainTableId to table names.
  ///                            Preferred chain table assignments for configured-table scans.
  ///                            Discovery always includes all routed CR chains, even when empty.
  /// @param syncingDiskTracker  Optional tracker for syncing-chain disk cache.
  ///                            When provided, isTargetOnSyncingDisk() uses the cache
  ///                            for cheap O(1) lookups instead of full chain iteration.
  // 共享管理客户端，复制主机名并接管链表映射，同步盘缓存仅借用。
  GcChainLocator(std::shared_ptr<::hf3fs::client::MgmtdClient> mgmtdClient,
                 const String &hostname,
                 robin_hood::unordered_map<flat::ChainTableId, std::vector<String>> chainTableToTables = {},
                 const SyncingDiskTracker *syncingDiskTracker = nullptr)
      : mgmtdClient_(std::move(mgmtdClient)),
        hostname_(hostname),
        chainTableToTables_(std::move(chainTableToTables)),
        syncingDiskTracker_(syncingDiskTracker) {}

  /**
   * @brief Gets chain IDs whose GC owner resides on the same machine as this GC worker.
   * The GC owner is selected by hashing (targetId, nodeId) across all UPTODATE targets
   * and picking the node with the highest hash.
   * @param routingInfo Routing information containing chain/target/node mappings
   * @return Vector of chain IDs owned by this node for GC
   */
  // 从给定路由选出负责人落在同机在线存储节点上的链，名称中的头指回收归属。
  std::vector<flat::ChainId> getLocalHeadChains(const flat::RoutingInfo &routingInfo) const;

  /**
   * @brief Checks whether the GC owner of a chain is still on this machine.
   * Fetches a fresh routing info snapshot from mgmtd.
   * Used to detect ownership change mid-scan and abort processing the chain.
   * @param chainId The chain to check
   * @return true if GC owner is still local, false otherwise
   */
  // 按缓存重新选出节点后只比主机名，不复查初选要求的存储角色和心跳状态。
  bool isGcOwnerLocal(flat::ChainId chainId) const;

  /**
   * @brief Queries disk space info from local storage nodes and computes per-chain
   * capacity limits, returning fully populated GcDiskStatus objects.
   *
   * Each GcDiskStatus contains skeleton GcChainSummary entries with chainId,
   * isLocalHead, and capacityLimit already filled in.  The GcScanner later
   * associates each chain's live ChainStatusPtr with these entries.
   *
   * Capacity formula per target: disk_capacity * table_ratio / num_targets * k * R / (k + m)
   * where table_ratio comes from chainTableCapacityRatio (or equal division if empty).
   *
   * @param routingInfo Routing information for finding local storage nodes
   * @param storageClient Storage client for querying space info
   * @param localHeadChainSet Set of chain IDs owned by this GC worker
   * @param chainToTable Reverse map from ChainId to ChainTableId (from buildChainToTableMap)
   * @param chainTableCapacityRatio Optional per-chain-table disk capacity ratios
   * @param diskCapacityOverride Optional fixed disk capacity in bytes used for per-target
   *        capacity calculation across all disks; 0 uses each disk's reported capacity.
   *        Exceeding the reported capacity logs DFATAL and uses it in release builds.
   * @return Vector of GcDiskStatus, one per disk on local storage nodes
   */
  // 返回同机在线节点中查询成功的盘，链上限按目标份额折算为逻辑字节，盘容量仍为上报值。
  CoTask<std::vector<gc_worker::GcDiskStatus>> computeCapacityLimits(
      const flat::RoutingInfo &routingInfo,
      storage::client::StorageClient &storageClient,
      const robin_hood::unordered_set<flat::ChainId> &localHeadChainSet,
      const robin_hood::unordered_map<flat::ChainId, flat::ChainTableId> &chainToTable,
      const std::map<std::string, double> &chainTableCapacityRatio = {},
      uint64_t diskCapacityOverride = 0) const;

  /**
   * @brief Returns the TargetIds of all SERVING targets for a chain.
   * The head target is at index 0. Used by Phase 2 to query non-head targets.
   * Note: LASTSRV targets are excluded — they are being drained and should not
   * be queried for access timestamps.
   */
  // 只取公开状态为 SERVING 的目标，首项用于同步盘检查，其余项用于补充访问统计。
  std::vector<flat::TargetId> getServingTargetIds(flat::ChainId chainId) const;

  /**
   * @brief Checks whether a target is on a disk that hosts any target of a
   * chain currently in SYNCING state.  Uses the SyncingDiskTracker cache for
   * cheap O(1) lookups; falls back to full chain iteration if no tracker is
   * provided.
   * @return true if the target's disk has at least one syncing chain
   */
  // 实现仅查缓存，未传跟踪器或无法确定位置时直接返回假。
  bool isTargetOnSyncingDisk(flat::TargetId targetId) const;

  /// Build a reverse map from all routing chain tables, including historical versions.
  /// Configured chain tables take precedence, preserving configured-table scan assignments.
  /// Chains without a chain table remain eligible for discovery and default capacity allocation.
  // 为表名筛选和磁盘配额建立反向索引，优先采用已配置链表的最新版本。
  robin_hood::unordered_map<flat::ChainId, flat::ChainTableId> buildChainToTableMap(
      const flat::RoutingInfo &routingInfo) const;

 private:
  /**
   * @brief Collects NodeIds of local storage nodes matching our hostname.
   */
  // 只返回主机名相同且心跳连通的存储节点编号。
  std::vector<flat::NodeId> getLocalStorageNodeIds(const flat::RoutingInfo &routingInfo) const;

  /// Build the set of all routed chains except EC chains identified by crEcMappings.
  // 从全量路由链中扣除映射明确指向的纠删码链。
  robin_hood::unordered_set<flat::ChainId> buildGcChainSet(const flat::RoutingInfo &routingInfo) const;

  // 持有管理客户端，允许长时间扫描期间重新读取路由。
  std::shared_ptr<::hf3fs::client::MgmtdClient> mgmtdClient_;
  // 用节点上报的主机名判断是否同机，回收节点与存储节点可有不同编号。
  const String hostname_;
  // 键为复制链表编号，值为本轮生效物理表名列表，定位时使用键确定覆盖顺序。
  robin_hood::unordered_map<flat::ChainTableId, std::vector<String>> chainTableToTables_;
  // 指向管理对象维护的跨轮缓存，空指针表示无法据此跳过列举。
  const SyncingDiskTracker *syncingDiskTracker_ = nullptr;
};

}  // namespace hf3fs::gc_worker::server
