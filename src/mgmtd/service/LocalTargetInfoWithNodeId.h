#pragma once

#include "fbs/mgmtd/LocalTargetInfo.h"

namespace hf3fs::mgmtd {
// 只保留目标、上报节点和本地状态，缺少按链版本过滤心跳所需的字段。
struct LocalTargetInfoWithNodeId {
  // 目标号用于关联链成员，默认构造时尚未指定。
  flat::TargetId targetId{0};
  // 节点号标识报告这份状态的存储节点，初值为零。
  flat::NodeId nodeId{0};
  // 未提供观测值时保留 INVALID，不能据此判定目标已离线。
  flat::LocalTargetState localState{flat::LocalTargetState::INVALID};

  // 默认值不代表一次有效上报。
  LocalTargetInfoWithNodeId() = default;
  // 节点号须另传，单条 LocalTargetInfo 只为这里提供目标号和状态。
  LocalTargetInfoWithNodeId(flat::NodeId nodeId, flat::LocalTargetInfo info)
      : targetId(info.targetId),
        nodeId(nodeId),
        localState(info.localState) {}
  // 已拆出字段时依次传入目标号、节点号和本地状态，无需构造完整心跳项。
  LocalTargetInfoWithNodeId(flat::TargetId i, flat::NodeId ni, flat::LocalTargetState state)
      : targetId(i),
        nodeId(ni),
        localState(state) {}
};
}  // namespace hf3fs::mgmtd
