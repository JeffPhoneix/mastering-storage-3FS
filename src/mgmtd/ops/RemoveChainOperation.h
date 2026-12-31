#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 管理端须先用 UpdateChain 移走全部成员，删链不会级联修改链表。
struct RemoveChainOperation : core::ServiceOperationWithMetric<"MgmtdService", "RemoveChain", "op"> {
  // 集群和用户用于鉴权，链号指定待删除的记录。
  RemoveChainReq req;

  // 接管服务入口转交的请求，供协程等待写锁后继续读取。
  explicit RemoveChainOperation(RemoveChainReq r)
      : req(std::move(r)) {}

  // 在操作日志中标出要删除的链号。
  String toStringImpl() const final { return fmt::format("RemoveChain {}", req.chainId); }

  // 在主节点检查链是否为空，成功时仅返回完成状态。
  CoTryTask<RemoveChainRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
