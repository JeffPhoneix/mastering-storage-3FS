#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 改选 LASTSRV 恢复起点可能丢失仅原成员持有的数据。
struct RotateLastSrvOperation : core::ServiceOperationWithMetric<"MgmtdService", "RotateLastSrv", "op"> {
  // first 可指定接替者，缺省时尝试将 LASTSRV 链头移到末尾。
  RotateLastSrvReq req;

  // 保存调用者传来的可选目标，避免跨协程等待借用入参。
  explicit RotateLastSrvOperation(RotateLastSrvReq r)
      : req(std::move(r)) {}

  // 日志按链号标识轮换，成员变化由处理函数记录。
  String toStringImpl() const final { return fmt::format("RotateLastSrv {}", req.chainId); }

  // 返回轮换后的公开状态，缺省轮换条件不满足时也可成功返回原链。
  CoTryTask<RotateLastSrvRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
