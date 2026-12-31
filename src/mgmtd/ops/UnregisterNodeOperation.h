#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 注销已禁用或心跳失败且满足引用约束的成员。
struct UnregisterNodeOperation : core::ServiceOperationWithMetric<"MgmtdService", "UnregisterNode", "op"> {
  // 请求以节点号指定待移除的持久化记录和路由条目。
  UnregisterNodeReq req;

  // 保存分派层移交的请求，供鉴权后继续检查成员状态。
  explicit UnregisterNodeOperation(UnregisterNodeReq r)
      : req(std::move(r)) {}

  // 将被注销的节点号带入操作日志，便于定位残留引用。
  String toStringImpl() const final { return fmt::format("UnregisterNode {}", req.nodeId); }

  // 检查失败时保留成员，删除成功后只返回完成信号。
  CoTryTask<UnregisterNodeRsp> handle(MgmtdState &state);
};

}  // namespace hf3fs::mgmtd
