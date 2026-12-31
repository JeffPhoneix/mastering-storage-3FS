#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 按编号解除 CR 与 EC 链表的关联，保留链表及各自版本。
struct RemoveCrEcMappingOperation : core::ServiceOperationWithMetric<"MgmtdService", "RegisterNode", "op"> {
  // 请求只用 mappingId 指定删除对象，不携带预期的表版本。
  RemoveCrEcMappingReq req;

  // 将请求移入操作对象，异步清除存储键和内存记录时沿用同一编号。
  explicit RemoveCrEcMappingOperation(RemoveCrEcMappingReq r)
      : req(std::move(r)) {}

  // 用映射编号关联删除日志，无需再查询链表。
  String toStringImpl() const final { return fmt::format("RemoveCrEcMapping {}", req.mappingId); }

  // 删除成功返回空响应，同一编号未重新登记时再次删除会返回 kInvalidArg。
  CoTryTask<RemoveCrEcMappingRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
