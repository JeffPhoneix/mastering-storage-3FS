#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 接收服务节点心跳，按变化范围选择只刷新热数据或发布新路由快照。
struct HeartbeatOperation : core::ServiceOperationWithMetric<"MgmtdService", "Heartbeat", "op"> {
  // 请求把发送时刻与节点信息分开，重发时可单独更新时间戳。
  HeartbeatReq req;

  // 操作对象持有角色对应的载荷，存储节点的目标列表在等待写锁期间仍有效。
  explicit HeartbeatOperation(HeartbeatReq r)
      : req(std::move(r)) {}

  // 从应用信息和心跳载荷取出编号、主机名与角色来定位上报者。
  String toStringImpl() const final {
    return fmt::format("Heartbeat from {}@{} type {}",
                       req.info.app.nodeId,
                       req.info.app.hostname,
                       magic_enum::enum_name(req.info.type()));
  }

  // 成功时可随应答下发较新配置，kHeartbeatVersionStale 的消息只含服务端心跳序号。
  CoTryTask<HeartbeatRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
