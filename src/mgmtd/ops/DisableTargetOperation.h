#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 接受管理端禁用请求，将禁用意图登记到主节点的目标状态中。
struct DisableTargetOperation : core::ServiceOperationWithMetric<"MgmtdService", "DisableTarget", "op"> {
  // 目标编号定位正式记录，时间戳是自 Unix 纪元起的微秒数，零值由服务端补时。
  DisableTargetReq req;

  // 保存本次 RPC 的参数，异步鉴权期间无需借用调用者的请求。
  explicit DisableTargetOperation(DisableTargetReq r)
      : req(std::move(r)) {}

  // 以目标编号标识操作，便于对照后台持久化日志。
  String toStringImpl() const final { return fmt::format("DisableTarget {}", req.targetId); }

  // 成功只确认主节点接受禁用，持久化和离线由客户端另行确认。
  CoTryTask<DisableTargetRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
