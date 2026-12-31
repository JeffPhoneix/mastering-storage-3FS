#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 为管理命令和 EC 恢复提供单个链成员的增删操作。
struct UpdateChainOperation : core::ServiceOperationWithMetric<"MgmtdService", "UpdateChain", "op"> {
  // mode 区分普通增删和复用或保留目标记录的强制增删。
  UpdateChainReq req;

  // 将链号、目标号和操作模式随请求保存到协程处理结束。
  explicit UpdateChainOperation(UpdateChainReq r)
      : req(std::move(r)) {}

  // 日志以链号关联该链上不同目标的连续变更。
  String toStringImpl() const final { return fmt::format("UpdateChain {}", req.chainId); }

  // 成功时返回完整链，强制增删若已满足成员要求可直接返回原版本。
  CoTryTask<UpdateChainRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
