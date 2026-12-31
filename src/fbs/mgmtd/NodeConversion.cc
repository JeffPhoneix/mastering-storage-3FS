#include "NodeConversion.h"

namespace hf3fs::flat {
// 取得新租约后，管理端逐条把存储中的节点资料装入待发布的节点表。
NodeInfo toNode(const PersistentNodeInfo &pn) {
  // 只看禁用键是否存在，空值也表示禁用，装载方稍后会用本机主节点资料覆盖自身条目。
  auto status = findTag(pn.tags, kDisabledTagKey) == -1 ? NodeStatus::HEARTBEAT_CONNECTING : NodeStatus::DISABLED;
  // 沿用节点编号、主机名和服务组，旧记录没有可复用的进程号，故填零。
  return NodeInfo::create(FbsAppInfo::create(pn.nodeId, pn.hostname, 0u, pn.serviceGroups),
                          // 保留登记角色，后续心跳的载荷类型必须与它匹配。
                          pn.type,
                          // 把刚推导的等待或禁用状态写入路由节点。
                          status,
                          // 持久化记录不含心跳时间，重建路由响应时可能从热表读到上一任期的 UTC 时间。
                          UtcTime{},
                          // 带回全部节点标签，供流量区域筛选等路径继续使用。
                          pn.tags);
}

// 心跳和管理操作共用这一转换，避免把临时连接状态与配置进度写入节点表。
PersistentNodeInfo toPersistentNode(const NodeInfo &node) {
  // 只变更进程号时两份持久化记录仍相等，心跳仍需加写锁更新内存中的进程资料。
  return PersistentNodeInfo::create(node.app.nodeId, node.type, node.app.serviceGroups, node.tags, node.app.hostname);
}
}  // namespace hf3fs::flat
