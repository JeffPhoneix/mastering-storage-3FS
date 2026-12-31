#include "SyncingDiskTracker.h"

namespace hf3fs::gc_worker::server {
namespace {
// 给磁盘序号留出低三十二位，与定位器查询时的编码一致。
constexpr uint32_t kDiskKeyShift = 32;
}  // namespace

// 后台刷新任务按路由版本重建所有同步链涉及的磁盘集合。
void SyncingDiskTracker::refresh(const std::shared_ptr<::hf3fs::client::MgmtdClient> &mgmtdClient) {
  // 客户端不可用时不清空已发布的集合。
  if (!mgmtdClient) return;
  // 持有同一份原始路由，确保链成员和目标位置来自同一版本。
  auto ri = mgmtdClient->getRoutingInfo()->raw();
  // 缺失原始路由时等下次刷新，避免误发布空集合。
  if (!ri) return;

  // 提取整份路由的版本号作为本次重算标识。
  uint64_t currentVersion = ri->routingInfoVersion.toUnderType();
  // 只比较版本是否相等，初次读到版本零也会跳过，此时集合仍可能为空指针。
  if (currentVersion == lastRoutingVersion_.load(std::memory_order_acquire)) {
    // 继续复用上一份集合及其共享引用。
    return;
  }

  // 在未发布的新集合中累积，读者此时仍可查询旧集合。
  auto newSet = std::make_shared<SyncingDiskSet>();
  // 对每条链独立判定，某一副本同步就会影响整条链的磁盘。
  for (const auto &[cid, chainInfo] : ri->chains) {
    // 每条链从无同步成员开始检查，防止上一条链的结果沿用。
    bool hasSyncing = false;
    // 先只检查链成员的公开状态，尚不需要查目标位置。
    for (const auto &cti : chainInfo.targets) {
      // 仅公开状态为同步中的成员触发整链标记。
      if (cti.publicState == flat::PublicTargetState::SYNCING) {
        // 记录本链需要展开全部成员。
        hasSyncing = true;
        // 找到一个同步成员就足以作出决定。
        break;
      }
    }
    // 没有同步成员的链不会单独贡献磁盘键。
    if (!hasSyncing) continue;
    // 再遍历一次，把同步源等其他成员所在的盘也纳入。
    for (const auto &cti : chainInfo.targets) {
      // 从目标详情取得节点和磁盘位置。
      const auto *ti = ri->getTarget(cti.targetId);
      // 两个可选位置字段都存在才可编码，磁盘序号零也有效。
      if (ti && ti->nodeId && ti->diskIndex) {
        // 先扩成六十四位再左移，按节点和盘号组合去重。
        newSet->insert((static_cast<uint64_t>(ti->nodeId->toUnderType()) << kDiskKeyShift) | *ti->diskIndex);
      }
    }
  }

  // 原子替换缓存，即使新集合为空也要撤销旧的同步标记。
  syncingDiskSet_.store(std::move(newSet));
  // 版本只供下次刷新去重，定位器查盘时不会用它校验目标位置是否来自同一版路由。
  lastRoutingVersion_.store(currentVersion, std::memory_order_release);
}

}  // namespace hf3fs::gc_worker::server
