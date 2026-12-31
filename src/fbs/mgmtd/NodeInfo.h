#pragma once

#include <boost/algorithm/string.hpp>
#include <span>

#include "MgmtdTypes.h"
#include "common/app/AppInfo.h"
#include "common/app/ConfigStatus.h"
#include "common/serde/SerdeHelper.h"
#include "common/utils/Selector.h"
#include "common/utils/UtcTimeSerde.h"

namespace hf3fs::flat {

// 路由快照中的节点视图，把进程上报的信息与管理端维护的状态和标签放在一起。
struct NodeInfo : public serde::SerdeHelper<NodeInfo> {
  // 按服务名取端点，省略地址类型仍会应用已启用的子网过滤，结果为空时元数据客户端跳过该节点选址。
  std::vector<net::Address> extractAddresses(const String &serviceName,
                                             std::optional<net::Address::Type> addressType = std::nullopt) const;

  // 列出各服务名对应的全部原始端点，供路由客户端逐项生成服务信息。
  std::map<String, std::vector<net::Address>> getAllServices() const;

  // 按序列化字段比较完整节点快照，判断是否需要持久化时另用精简记录。
  bool operator==(const NodeInfo &other) const { return serde::equals(*this, other); }

  // 心跳携带的进程资料，包含路由查找所需的节点编号和服务组。
  SERDE_STRUCT_FIELD(app, FbsAppInfo{});
  // 节点登记的角色，管理端会核对它与心跳载荷推导出的类型。
  SERDE_STRUCT_FIELD(type, NodeType(NodeType::MGMTD));
  // 新建节点默认等待心跳，活跃筛选只接受已连接节点和管理主节点。
  SERDE_STRUCT_FIELD(status, NodeStatus(NodeStatus::HEARTBEAT_CONNECTING));
  // 构造路由时从热表采样的心跳 UTC 时间，命中路由缓存时沿用旧值，超时检查另用单调时钟。
  SERDE_STRUCT_FIELD(lastHeartbeatTs, UtcTime{});
  // 管理端维护的节点标签，禁用和流量区域筛选分别读取不同的键。
  SERDE_STRUCT_FIELD(tags, std::vector<TagPair>{});
  // 记录节点上报的配置版本，即使本次心跳响应附带新配置，也要等节点后续上报才反映新版本。
  SERDE_STRUCT_FIELD(configVersion, ConfigVersion(0));
  // 已有节点即使配置版本未变，也能单独上报配置状态的变化。
  SERDE_STRUCT_FIELD(configStatus, ConfigStatus::NORMAL);
};

// 构造角色过滤条件，元数据客户端会将它与活跃条件组合后再选服务器。
inline auto selectNodeByType(flat::NodeType type) {
  // 按值保存目标角色，只比较节点类型，等待心跳的节点也可能匹配。
  auto p = [type](const flat::NodeInfo &node) { return node.type == type; };
  // 把谓词交给选择器，使调用者可以继续叠加其他筛选条件。
  return makeSelector<flat::NodeInfo>(std::move(p));
}

// 为路由查询筛出管理端当前视为活跃的节点。
inline auto selectActiveNode() {
  // 直接读取传入快照的状态，筛选时不重新探测网络。
  auto p = [](const flat::NodeInfo &node) {
    // 主管理节点跳过向自身发送心跳，因此它与心跳已连接的节点都应通过。
    return node.status == flat::NodeStatus::HEARTBEAT_CONNECTED || node.status == flat::NodeStatus::PRIMARY_MGMTD;
  };
  // 返回可供路由遍历逐个调用的活跃条件。
  return makeSelector<flat::NodeInfo>(std::move(p));
}

// 按节点编号筛选，调用者可另行限制节点角色或状态。
inline auto selectNodeById(flat::NodeId id) {
  // 从应用资料取编号与捕获的值比较，主机名相同也不会混淆不同编号。
  auto p = [id](const flat::NodeInfo &node) { return node.app.nodeId == id; };
  // 保留编号条件供后续遍历使用，无需持有调用者的编号变量。
  return makeSelector<flat::NodeInfo>(std::move(p));
}

// 构造只接受一个指定状态的条件，例如单独查找管理主节点。
inline auto selectNodeByStatus(flat::NodeStatus status) {
  // 精确匹配枚举值，不把其他活跃状态合并进来。
  auto p = [status](const flat::NodeInfo &node) { return node.status == status; };
  // 让路由查询可以复用同一状态条件检查多个节点。
  return makeSelector<flat::NodeInfo>(std::move(p));
}

// 存储客户端用此条件按目标所在节点的流量区域筛选服务中的副本。
inline auto selectNodeByTrafficZone(std::string_view zone) {
  // 只保存指向输入字符的视图，原字符串在选择器使用期间必须保持有效。
  std::vector<std::string_view> zones;
  // 空输入直接保留空列表，表示对区域没有限制。
  if (!zone.empty()) {
    // 先接收全部切分结果，连续分隔符可能产生空片段。
    std::vector<std::string_view> tmp;
    // 逗号和普通空格各自都能分隔区域名。
    boost::split(tmp, zone, boost::is_any_of(", "));
    // 丢弃空片段，只有分隔符的输入也会放行所有节点。
    std::copy_if(tmp.begin(), tmp.end(), std::back_inserter(zones), [](std::string_view s) { return !s.empty(); });
  }
  // 将视图列表移入谓词供每个候选节点复用，底层字符仍由调用方持有。
  auto p = [zones = std::move(zones)](const flat::NodeInfo &node) {
    // 未指定有效区域时立即放行，节点无需具备区域标签。
    if (zones.empty()) return true;  // select any node if zone is empty
    // 逐项检查节点标签，任意一个区域值命中即可结束查找。
    for (const auto &tp : node.tags) {
      // 标签键必须是流量区域键，值须完整匹配列表中的某个名称。
      if (tp.key == kTrafficZoneTagKey && std::find(zones.begin(), zones.end(), tp.value) != zones.end()) return true;
    }
    // 指定了区域却没有匹配标签时，存储客户端会跳过这个候选目标。
    return false;
  };
  // 返回准备好的筛选条件，避免为每个副本重新切分区域字符串。
  return makeSelector<flat::NodeInfo>(std::move(p));
}

}  // namespace hf3fs::flat
