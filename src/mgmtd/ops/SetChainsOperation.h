#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 批量登记新链，已有链按目标号核对成员，重传顺序和偏好开关都不会改写旧链。
struct SetChainsOperation : core::ServiceOperationWithMetric<"MgmtdService", "SetChains", "op"> {
  // 持有整批配置，校验时可直接借用其中的连续序列。
  SetChainsReq req;

  // 接收服务入口移交的请求，避免为异步处理再复制整批配置。
  explicit SetChainsOperation(SetChainsReq r)
      : req(std::move(r)) {}

  // 批量操作只显示方法名，新增链明细在提交后单独记录。
  String toStringImpl() const final { return "SetChains"; }

  // 等待整批校验和必要的写入完成，响应不逐链返回结果。
  CoTryTask<SetChainsRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
