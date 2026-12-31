#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 每次最多移走一个占位成员，首选目标可能要经过多轮才到位。
struct RotateAsPreferredOrderOperation
    : core::ServiceOperationWithMetric<"MgmtdService", "RotateAsPreferredOrder", "op"> {
  // 请求指定链和调用身份，偏好顺序从服务端快照读取。
  RotateAsPreferredOrderReq req;

  // 保存移入的请求，使链号在异步鉴权后仍可用。
  explicit RotateAsPreferredOrderOperation(RotateAsPreferredOrderReq r)
      : req(std::move(r)) {}

  // 用链号区分不同链的手动调整日志。
  String toStringImpl() const final { return fmt::format("RotateAsPreferredOrder {}", req.chainId); }

  // 返回本轮结束时的链信息，成功也可能保持原顺序。
  CoTryTask<RotateAsPreferredOrderRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
