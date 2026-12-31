#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 将一对指定版本的 CR、EC 链表登记为按组对应的路由映射。
struct AddCrEcMappingOperation : core::ServiceOperationWithMetric<"MgmtdService", "RegisterNode", "op"> {
  // 请求携带集群、用户和完整映射，校验与写入共享这些参数。
  AddCrEcMappingReq req;

  // 接管分发层传来的请求，鉴权挂起后仍能读取映射。
  explicit AddCrEcMappingOperation(AddCrEcMappingReq r)
      : req(std::move(r)) {}

  // 日志按映射编号列出两端表版本、每组 CR 链数及 EC 数据片和校验片数。
  String toStringImpl() const final {
    return fmt::format("AddCrEcMapping {}, CR table {}/{} (group size: {}) -> EC table {}/{} ({} + {})",
                       req.crEcMapping.crEcMappingId.toUnderType(),
                       req.crEcMapping.crChainTableId.toUnderType(),
                       req.crEcMapping.crChainTableVersion.toUnderType(),
                       req.crEcMapping.crGroupSize,
                       req.crEcMapping.ecChainTableId.toUnderType(),
                       req.crEcMapping.ecChainTableVersion.toUnderType(),
                       req.crEcMapping.encodingArgs.dataFragments,
                       req.crEcMapping.encodingArgs.parityFragments);
  }

  // 成功只确认映射已提交并在本机发布，Blob 客户端还要用刷新后的路由构建链索引。
  CoTryTask<AddCrEcMappingRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
