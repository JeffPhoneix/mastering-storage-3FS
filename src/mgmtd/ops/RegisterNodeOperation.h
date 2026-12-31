#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 为尚未发送心跳的节点预先登记编号和角色。
struct RegisterNodeOperation : core::ServiceOperationWithMetric<"MgmtdService", "RegisterNode", "op"> {
  // 注册参数还包括限定集群和管理员身份的字段。
  RegisterNodeReq req;

  // 将请求移入操作对象，等待事务时仍可引用注册参数。
  explicit RegisterNodeOperation(RegisterNodeReq r)
      : req(std::move(r)) {}

  // 同时打印编号和预期类型，便于核对后续心跳的类型冲突。
  String toStringImpl() const final {
    return fmt::format("RegisterNode {} as {}", req.nodeId, magic_enum::enum_name(req.type));
  }

  // 注册成功只确认成员已写入路由，在线状态由后续心跳决定。
  CoTryTask<RegisterNodeRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
