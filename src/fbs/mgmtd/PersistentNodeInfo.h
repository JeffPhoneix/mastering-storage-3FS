#pragma once

#include "MgmtdTypes.h"
#include "common/app/AppInfo.h"
#include "common/serde/SerdeComparisons.h"
#include "common/serde/SerdeHelper.h"

namespace hf3fs::flat {
// 管理端写入节点表的长期信息，重新取得主租约时据此恢复节点列表。
struct PersistentNodeInfo : public serde::SerdeHelper<PersistentNodeInfo> {
  // 心跳路径比较新旧持久化字段，内容相同就无需重写节点记录。
  bool operator==(const PersistentNodeInfo &other) const { return serde::equals(*this, other); }

  // 节点表和路由表共用的标识，零是默认值，心跳入口会拒绝它。
  SERDE_STRUCT_FIELD(nodeId, NodeId(0));
  // 登记的节点角色，恢复后用它拒绝同一编号下类型不同的心跳。
  SERDE_STRUCT_FIELD(type, NodeType(NodeType::MIN));
  // 保存服务名到监听端点的分组关系，恢复节点时可直接重建地址信息。
  SERDE_STRUCT_FIELD(serviceGroups, std::vector<ServiceGroupInfo>{});
  // 禁用节点时写入值为空的禁用键，重新启用时移除该键，恢复时据此重建初始状态。
  SERDE_STRUCT_FIELD(tags, std::vector<TagPair>{});
  // 上报的主机名参与持久化比较，进程号则不跨重启保留。
  SERDE_STRUCT_FIELD(hostname, String{});
};
}  // namespace hf3fs::flat
