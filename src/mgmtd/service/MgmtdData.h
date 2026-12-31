#pragma once

#include <folly/Synchronized.h>

#include "ClientSession.h"
#include "RoutingInfo.h"
#include "common/utils/RobinHoodUtils.h"
#include "fbs/mgmtd/ConfigInfo.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/mgmtd/RoutingInfo.h"

namespace hf3fs::core {
// 版本校验借用当前请求上下文，使错误能关联到触发查询的操作。
struct ServiceOperation;
}

namespace hf3fs::mgmtd {
// 每种节点类型的配置按版本升序保存，反向首项即最新版本。
using VersionedConfigMap = std::map<flat::ConfigVersion, flat::ConfigInfo>;
// 不同节点类型分别推进配置版本，查询时先按类型隔离。
using ConfigMap = std::map<flat::NodeType, VersionedConfigMap>;
// 以客户端上报的 universalId 索引共享标签，供会话续期和查询引用。
using UniversalTagsMap = RHStringHashMap<std::vector<flat::TagPair>>;

// 构建响应时可额外读取心跳更新的字段。
struct HotData;
// 读取缓存策略与启动期长度时使用服务当前配置。
struct MgmtdConfig;

/// Caches for built flat::RoutingInfo responses. Lives outside MgmtdData (on MgmtdState)
/// to avoid being deep-copied on every rcuUpdateData().
// 多个路由请求共享已组装的协议对象，生命周期独立于单次数据快照。
struct RoutingInfoCaches {
  // 命中时在读锁下复制共享指针，未命中时先释放读锁，构建完成后再取写锁回填。
  folly::Synchronized<std::shared_ptr<const flat::RoutingInfo>> routingInfoCache;
};

// 主节点把同次发布的路由、配置和标签放入只读快照，写方在副本上更新。
struct MgmtdData {
  // 本机重载时的单调时间，用于启动期判断及后台任务跨重载复查。
  SteadyTime leaseStartTs;
  // leaseStart of the lease this data was loaded under. Primary writes are fenced on it, so a write
  // computed from this data can never commit under a later lease of the same node.
  // 取自持久租约的 UTC 起点，供基于此快照计算的写入校验任期。
  UtcTime leaseStart;
  // 内部路由还包含新链保护和孤立目标等不会直接下发的状态。
  RoutingInfo routingInfo;
  // 新任期为各节点类型预置零版本，再装入持久化历史。
  ConfigMap configMap;
  // 标签更新单独发布到此表，不随客户端路由版本递增。
  UniversalTagsMap universalTagsMap;

  // 在查询或心跳应答前排除缺表和超前版本，成功不保证精确版本存在。
  Result<Void> checkConfigVersion(core::ServiceOperation &ctx, flat::NodeType, flat::ConfigVersion version) const;
  // latest 为真时仅返回比请求更新的最新配置，否则精确查找指定版本。
  std::optional<flat::ConfigInfo> getConfig(flat::NodeType, flat::ConfigVersion version, bool latest) const;
  // 仅供已知类型且配置表非空的调用方读取版本上界。
  flat::ConfigVersion getLatestConfigVersion(flat::NodeType) const;

  // 路由查询须先拒绝比本快照更新的请求版本。
  Result<Void> checkRoutingInfoVersion(core::ServiceOperation &ctx, flat::RoutingInfoVersion version) const;
  // 同版返回空指针，旧版返回完整路由，版本零也能命中缓存，只有重建时才采样热表。
  std::shared_ptr<const flat::RoutingInfo> getRoutingInfo(flat::RoutingInfoVersion version,
                                                          const MgmtdConfig &config,
                                                          RoutingInfoCaches &caches,
                                                          const HotData *hotData = nullptr) const;

  // 将指定链需要持久化的新版本追加到调用方批次，不直接修改当前快照。
  void appendChangedChains(flat::ChainId chainId,
                           std::vector<flat::ChainInfo> &changedChains,
                           bool tryAdjustTargetOrder) const;

  // 新任期装载事务成功后接管各表，快照的发布由外层写方完成。
  void reset(UtcTime leaseStart,
             flat::RoutingInfoVersion routingInfoVersion,
             NodeMap allNodes,
             ConfigMap allConfigs,
             ChainTableMap allChainTables,
             ChainMap allChains,
             TargetMap allTargets,
             UniversalTagsMap allUniversalTags,
             CrEcMappingMap allCrEcMappings);

  // 按本机重载时刻判断响应是否仍需提示客户端集群处在启动期。
  bool bootstrapping(const MgmtdConfig &config) const;
};

}  // namespace hf3fs::mgmtd
