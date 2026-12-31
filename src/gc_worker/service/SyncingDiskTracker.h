#pragma once

#include <atomic>
#include <folly/concurrency/AtomicSharedPtr.h>
#include <memory>

#include "client/mgmtd/MgmtdClient.h"
#include "common/utils/RobinHood.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/mgmtd/RoutingInfo.h"

namespace hf3fs::gc_worker::server {

/**
 * @brief Tracks which disks (nodeId, diskIndex) host targets of chains that
 * are currently in SYNCING state.
 *
 * The syncing-disk set is expensive to compute (iteration over all chains and
 * targets), so the result is cached in a folly::atomic_shared_ptr.  The cache
 * is refreshed periodically by a background task in GcWorkerOperator, and
 * consumed by GcChainLocator::isTargetOnSyncingDisk() via a cheap load()+lookup.
 *
 * Lifecycle: owned by GcWorkerOperator (server lifetime).  A pointer is passed
 * through GcScanner::Dependencies → GcChainLocator.
 */
// 任一成员公开状态为 SYNCING 时，整条链上位置已知的成员都会使同盘其他链受到跳过策略影响。
class SyncingDiskTracker {
 public:
  // Disk key: upper 32 bits = nodeId.toUnderType(), lower 32 bits = diskIndex.
  // 节点号占高半部，避免不同存储节点的同号磁盘相互影响。
  using DiskKey = uint64_t;
  // 同一盘即使参与多条同步链，在快照中也只保留一个键。
  using SyncingDiskSet = robin_hood::unordered_set<DiskKey>;

  /**
   * @brief Recomputed the syncing-disk set from the latest routing info.
   * If the routing info version has not changed since the last refresh,
   * this is a no-op.
   */
  // 调用前须已发布路由对象，若其 raw() 为空则保留上次结果。
  void refresh(const std::shared_ptr<::hf3fs::client::MgmtdClient> &mgmtdClient);

  /// Atomically loads a shared_ptr to the current syncing-disk set.
  /// Returns nullptr if the cache has not yet been populated.
  // 读者持有不可变集合的共享引用，刷新替换指针后仍可查完旧集合。
  std::shared_ptr<const SyncingDiskSet> getSyncingDiskSet() const { return syncingDiskSet_.load(); }

 private:
  // 单次发布整份集合，链任务不会看到只填了一半的磁盘列表。
  folly::atomic_shared_ptr<const SyncingDiskSet> syncingDiskSet_;
  // 版本只用于刷新去重，初值为零时版本零也会跳过重算。
  std::atomic<uint64_t> lastRoutingVersion_{0};
};

}  // namespace hf3fs::gc_worker::server
