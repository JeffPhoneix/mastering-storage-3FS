#pragma once

#include "fbs/mgmtd/MgmtdLeaseInfo.h"

namespace hf3fs::mgmtd {
// 续租任务按首个匹配原因判断是否需要重新装载本机主节点数据。
enum class LeaseChangedReason : uint8_t {
  // 主节点与任期均未变且没有未完成的装载，可直接发布续期结果。
  NOT_CHANGED,
  // 本地没有上次租约，无法沿用先前的主节点判断。
  PREV_NO_LEASE,
  // 租约归属已经切换，后续按新的主节点编号分流。
  PRIMARY_ID_CHANGED,
  // 同一节点重新取得租约也要区分前后两次任期。
  LEASE_START_CHANGED,
  // 之前装载未完成，即使仍在同一任期也要重试。
  STILL_BOOTSTRAPPING,
};

// 续租任务将租约内容和本机装载状态作为一个不可变快照发布。
struct LeaseInfo {
  // 可记录其他主节点的租约，空值表示本机当前没有租约信息。
  std::optional<flat::MgmtdLeaseInfo> lease;
  // 租约变化且本机为主时先置位再等数据写锁，发布新快照并清空会话后才允许新的主节点检查通过。
  bool bootstrapping = false;

  /// Why `newLease` counts as a change against this (previous) lease state.
  // 对照刚从事务取得的租约，单纯延长结束时间不触发重载。
  LeaseChangedReason changedReason(const flat::MgmtdLeaseInfo &newLease) const {
    // 首次观察或本地清空后没有旧值可供比较。
    if (!lease.has_value()) return LeaseChangedReason::PREV_NO_LEASE;
    // 先检查归属，避免把换主误归类为同一节点重新取得租约。
    if (lease->primary.nodeId != newLease.primary.nodeId) return LeaseChangedReason::PRIMARY_ID_CHANGED;
    // 同一节点失去租约后重新接管也要重载，普通续租则保留原起点。
    if (lease->leaseStart != newLease.leaseStart) return LeaseChangedReason::LEASE_START_CHANGED;
    // 上轮失败会留下此标志，下一轮仍为主时再次执行装载。
    if (bootstrapping) return LeaseChangedReason::STILL_BOOTSTRAPPING;
    // 续租任务仍会发布新的结束时间，但跳过全量读取。
    return LeaseChangedReason::NOT_CHANGED;
  }
};
}  // namespace hf3fs::mgmtd
