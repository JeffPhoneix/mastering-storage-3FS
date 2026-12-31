#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 按编号解除 CR 与 EC 链表的关联，保留链表及各自版本。
struct RemoveCrEcMappingOperation : core::ServiceOperationWithMetric<"MgmtdService", "RegisterNode", "op"> {
  // 集群和用户用于检查操作权限，mappingId 指定删除键。
  RemoveCrEcMappingReq req;

  // 将请求移入操作对象，异步清除存储键和内存记录时沿用同一编号。
  explicit RemoveCrEcMappingOperation(RemoveCrEcMappingReq r)
      : req(std::move(r)) {}

  // 用映射编号关联删除日志，无需再查询链表。
  String toStringImpl() const final { return fmt::format("RemoveCrEcMapping {}", req.mappingId); }

  // 只有现存映射才能删除，成功响应不携带原记录。
  CoTryTask<RemoveCrEcMappingRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
