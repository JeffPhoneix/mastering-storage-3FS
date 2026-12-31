#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 启用操作解除管理禁用，节点仍须通过心跳证明在线。
struct EnableNodeOperation : core::ServiceOperationWithMetric<"MgmtdService", "EnableNode", "op"> {
  // 请求携带集群、目标节点和用于管理员校验的用户信息。
  EnableNodeReq req;

  // 接管分派层传入的请求，供鉴权和等待写锁期间使用。
  explicit EnableNodeOperation(EnableNodeReq r)
      : req(std::move(r)) {}

  // 用节点号区分并发执行的启用请求。
  String toStringImpl() const final { return fmt::format("EnableNode {}", req.nodeId); }

  // 在主节点上按当前状态决定是否需要写入，重复启用也返回成功。
  CoTryTask<EnableNodeRsp> handle(MgmtdState &state);
};

// 禁用操作让后续心跳校验拒绝该节点，并保留成员记录。
struct DisableNodeOperation : core::ServiceOperationWithMetric<"MgmtdService", "DisableNode", "op"> {
  // 禁用目标取自请求，不能用发起管理调用的对端地址推断。
  DisableNodeReq req;

  // 从分派层移入请求，保留后续异步鉴权所需的令牌。
  explicit DisableNodeOperation(DisableNodeReq &&r)
      : req(std::move(r)) {}

  // 日志中的节点号指向将被禁止发送有效心跳的成员。
  String toStringImpl() const final { return fmt::format("disableNode {}", req.nodeId); }

  // 主节点完成禁用或确认已禁用后返回空应答。
  CoTryTask<DisableNodeRsp> handle(MgmtdState &state);
};

}  // namespace hf3fs::mgmtd
