#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 将现有映射切换到保留原有链顺序且向后扩展的两张表。
struct UpdateCrEcMappingOperation : core::ServiceOperationWithMetric<"MgmtdService", "RegisterNode", "op"> {
  // 请求指定映射编号和两个目标版本，表编号与编码参数沿用旧值。
  UpdateCrEcMappingReq req;

  // 保存分发层移交的请求，等待写锁后仍可读取两端版本。
  explicit UpdateCrEcMappingOperation(UpdateCrEcMappingReq r)
      : req(std::move(r)) {}

  // 日志箭头两端分别表示请求的 CR 和 EC 版本，并非同一张表的新旧版本。
  String toStringImpl() const final {
    return fmt::format("UpdateCrEcMapping {}, CR version {} -> EC version {}",
                       req.mappingId.toUnderType(),
                       req.crChainTableVersion.toUnderType(),
                       req.ecChainTableVersion.toUnderType());
  }

  // 两端链数都须严格增加，成功后重发相同版本会因等长而返回 kInvalidChainTable。
  CoTryTask<UpdateCrEcMappingRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
