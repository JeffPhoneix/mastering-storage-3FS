#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {

// 允许客户端向任一管理副本探测主节点及其连接地址。
struct GetPrimaryMgmtdOperation : core::ServiceOperationWithMetric<"MgmtdService", "GetPrimaryMgmtd", "op"> {
  // 保留探测所属的集群，避免跨集群引导客户端连接。
  GetPrimaryMgmtdReq req;

  // 接收分发层移交的探测请求，生命周期覆盖可能的事务等待。
  explicit GetPrimaryMgmtdOperation(GetPrimaryMgmtdReq r)
      : req(std::move(r)) {}

  // 用固定摘要标记探测，实际主节点由查询结果给出。
  String toStringImpl() const final { return "GetPrimaryMgmtd"; }

  // 返回可选的主节点信息，读取租约失败通过错误通道报告。
  CoTryTask<GetPrimaryMgmtdRsp> handle(MgmtdState &state) const;
};
}  // namespace hf3fs::mgmtd
