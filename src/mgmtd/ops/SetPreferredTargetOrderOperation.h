#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 修改链的偏好，实际调序由手动轮换或后台更新另行执行。
struct SetPreferredTargetOrderOperation
    : core::ServiceOperationWithMetric<"MgmtdService", "SetPreferredTargetOrder", "op"> {
  // 按优先次序列出部分或全部成员，不能用空列表清除偏好。
  SetPreferredTargetOrderReq req;

  // 移入请求以保留原始排列，去重检查另用集合。
  explicit SetPreferredTargetOrderOperation(SetPreferredTargetOrderReq r)
      : req(std::move(r)) {}

  // 按链号标识偏好变更，便于与后续轮换对应。
  String toStringImpl() const final { return fmt::format("SetPreferredTargetOrder {}", req.chainId); }

  // 响应直接携带已确认的偏好，单独修改偏好不递增链版本或路由版本。
  CoTryTask<SetPreferredTargetOrderRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
