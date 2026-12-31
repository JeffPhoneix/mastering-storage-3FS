#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 管理端通过此操作给指定类型追加一版配置，版本由主节点分配。
struct SetConfigOperation : core::ServiceOperationWithMetric<"MgmtdService", "SetConfig", "op"> {
  // 请求携带目标类型、配置正文、变更说明和写入者身份。
  SetConfigReq req;

  // 接管请求内容，避免异步鉴权和事务重试依赖分发层的临时对象。
  explicit SetConfigOperation(SetConfigReq r)
      : req(std::move(r)) {}

  // 日志摘要只标识目标类型，配置正文不参与格式化。
  String toStringImpl() const final { return fmt::format("SetConfig {}", magic_enum::enum_name(req.nodeType)); }

  // 成功返回已发布的配置版本，各节点实际应用进度需另行核对。
  CoTryTask<SetConfigRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
