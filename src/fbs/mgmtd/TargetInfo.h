#pragma once

#include "ChainTargetInfo.h"
#include "LocalTargetInfo.h"
#include "common/serde/SerdeComparisons.h"

namespace hf3fs::flat {
// 路由快照按目标汇集链成员状态、心跳位置和启停进度，供客户端从成员追到宿主节点。
struct TargetInfo : public serde::SerdeHelper<TargetInfo> {
  // 逐字段比较目标快照，位置、用量和持久化进度的变化也会影响结果。
  bool operator==(const TargetInfo &other) const { return serde::equals(*this, other); }

  // 与链内成员共享同一编号，存储客户端会复核查到的记录与请求编号一致。
  SERDE_STRUCT_FIELD(targetId, TargetId(0));
  // 管理服务更新链时同步成员的公开状态，存储客户端默认只接受 SERVING。
  SERDE_STRUCT_FIELD(publicState, PublicTargetState(PublicTargetState::INVALID));
  // 记录管理服务采纳的节点本地状态，重算链时与原有公开状态一起使用。
  SERDE_STRUCT_FIELD(localState, LocalTargetState(LocalTargetState::INVALID));
  // 标识目标归属的复制链，接收迁移后的非零链号时可更新此归属。
  SERDE_STRUCT_FIELD(chainId, ChainId(0));
  // 宿主节点尚未确定时为空，存储客户端无法继续查找服务地址并返回路由错误。
  SERDE_STRUCT_FIELD(nodeId, std::optional<NodeId>{});
  // 与节点编号一起标识目标位置，后台持久化时分别跟踪两项是否发生变化。
  SERDE_STRUCT_FIELD(diskIndex, std::optional<uint32_t>{});
  // 构建快照时可从心跳热数据补入已用字节数，同一路由版本的用量也可能改变。
  SERDE_STRUCT_FIELD(usedSize, uint64_t{});
  // 表示当前禁用决定，是否已经写入持久存储还需比较下面两个时间戳。
  SERDE_STRUCT_FIELD(disabled, false);
  // 记录当前启停状态对应的时间，管理端禁用和更新的节点心跳都能推进它。
  SERDE_STRUCT_FIELD(disabledTimestamp, UtcTime{});
  // 记录已持久化的启停时间，后台提交后复核租约和链版本再回填，启用流程等待两者相等。
  SERDE_STRUCT_FIELD(disabledPersistTimestamp, UtcTime{});
};
}  // namespace hf3fs::flat
