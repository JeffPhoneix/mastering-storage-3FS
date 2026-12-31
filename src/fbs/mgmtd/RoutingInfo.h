#pragma once

#include "ChainRef.h"
#include "ChainTable.h"
#include "CrEcMappingInfo.h"
#include "MgmtdTypes.h"
#include "NodeInfo.h"
#include "TargetInfo.h"
#include "common/utils/Duration.h"
#include "common/utils/RobinHoodUtils.h"

namespace hf3fs::flat {
// 查询不加锁，返回的指针借用快照内的记录，跨路由刷新使用时须保留原快照且避免修改对应容器。
struct RoutingInfo : public serde::SerdeHelper<RoutingInfo> {
  // return nullptr if not found
  // 按表号和版本取链表，省略版本或传零取该表的最高版本，指定版本缺失则返回空指针。
  const ChainTable *getChainTable(ChainTableId tableId, ChainTableVersion tableVersion = ChainTableVersion(0)) const;
  // 可写重载只开放命中版本的原记录，不创建新版本。
  ChainTable *getChainTable(ChainTableId tableId, ChainTableVersion tableVersion = ChainTableVersion(0));

  // return std::nullopt if not found
  // 表号和版本均为零时直接取链号，否则按从一开始的索引循环查表，两条路径都不检查链是否存在。
  std::optional<ChainId> getChainId(ChainRef ref) const;

  // return nullptr if not found
  // 按实际链号读取当前成员和版本，缺失时存储客户端报告路由错误。
  const ChainInfo *getChain(ChainId id) const;
  // 返回快照内可修改的链记录，调用方需自行协调并发访问。
  ChainInfo *getChain(ChainId id);

  // return nullptr if not found
  // 先解析引用再查成员，表位置无法解析或链记录不存在都会返回空指针。
  const ChainInfo *getChain(ChainRef ref) const;
  // 可写查询定位的是引用所指的链，多个表位置可能共用这份记录。
  ChainInfo *getChain(ChainRef ref);

  // return nullptr if not found
  // 按节点编号查应用和服务信息，存储客户端还需核对节点类型。
  const NodeInfo *getNode(NodeId id) const;
  // 允许访问现有节点记录，未登记的编号不会生成默认节点。
  NodeInfo *getNode(NodeId id);

  // return nullptr if not found
  // 按链成员编号取目标详情，命中时宿主节点仍可能未知。
  const TargetInfo *getTarget(TargetId id) const;
  // 可写重载只返回目标表里的记录，不联动修改链内的成员状态。
  TargetInfo *getTarget(TargetId id);

  // 按映射编号取两侧表版本和分组参数，未配置该映射时返回空指针。
  const CrEcMappingInfo *getCrEcMapping(CrEcMappingId id) const;
  // 提供映射记录的可写地址，修改本地副本不会提交管理服务的扩容事务。
  CrEcMappingInfo *getCrEcMapping(CrEcMappingId id);

  // 节点编号映射到节点详情，供目标的宿主编号继续解析到服务信息。
  using NodeMap = robin_hood::unordered_map<NodeId, NodeInfo>;
  // ordered
  // 同一表的版本按编号升序排列，末项对应快照中可查的最新版。
  using ChainTableVersionMap = std::map<ChainTableVersion, ChainTable>;
  // 外层按表号定位，内层保留该表各版本对应的完整链号序列。
  using ChainTableMap = robin_hood::unordered_map<ChainTableId, ChainTableVersionMap>;
  // 实际链号映射到当前链配置，链版本保存在值内。
  using ChainMap = robin_hood::unordered_map<ChainId, ChainInfo>;
  // 目标编号映射到位置和状态，避免每条链重复携带节点详情。
  using TargetMap = robin_hood::unordered_map<TargetId, TargetInfo>;
  // 映射编号关联一对复制链表与纠删码链表及其分组规则。
  using CrEcMappingMap = robin_hood::unordered_map<CrEcMappingId, CrEcMappingInfo>;

  // 客户端携带已有版本刷新，同版空响应只更新客户端刷新时间，不通知路由监听者。
  // 首次获取或强制刷新传零，GetRoutingInfo 即使允许从节点应答也只走主节点路径。
  SERDE_STRUCT_FIELD(routingInfoVersion, RoutingInfoVersion(0));
  // 建图时按管理数据重置后经过的时间判定引导期，与租约装载中的同名标志分开维护。
  // 引导期仍有节点处于 HEARTBEAT_CONNECTING 时，客户端可按配置丢弃新图，首份快照除外。
  SERDE_STRUCT_FIELD(bootstrapping, bool(false));
  // 管理服务复制节点记录时可从热数据补入最近一次心跳时间。
  SERDE_STRUCT_FIELD(nodes, NodeMap{});
  // 设置链表时管理服务持写锁串行更新，表和路由版本在同一事务提交后才发布到内存。
  SERDE_STRUCT_FIELD(chainTables, ChainTableMap{});
  // 从管理服务的链集合复制当前成员顺序，客户端按链号取出后选择服务目标。
  SERDE_STRUCT_FIELD(chains, ChainMap{});
  // 仅复制已登记的目标并补入可用的用量信息，孤立目标另由管理服务维护。
  SERDE_STRUCT_FIELD(targets, TargetMap{});
  // 随链表一同分发映射，重同步任务据此从分片链找回同组复制链。
  SERDE_STRUCT_FIELD(crEcMappings, CrEcMappingMap{});

 public:
  // Wall-clock-independent timestamp recording when this RoutingInfo snapshot was built on the mgmtd
  // side. Intentionally NOT a SERDE_STRUCT_FIELD: it is process-local cache metadata and must not be
  // serialized/sent over the wire. Used to bound the staleness of a cached snapshot served to
  // force-refresh (routingInfoVersion == 0) requests.
  // 缓存版本与主节点当前版本一致时，非零旧版本请求可直接复用，零版本还要求时限为正且缓存未超龄。
  RelativeTime cacheBuiltAt = RelativeTime::now();
};
}  // namespace hf3fs::flat
