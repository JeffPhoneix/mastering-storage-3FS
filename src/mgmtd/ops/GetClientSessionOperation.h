#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 查询一个客户端的会话副本和该会话引用的通用标签。
struct GetClientSessionOperation : core::ServiceOperationWithMetric<"MgmtdService", "GetClientSession", "op"> {
  // 请求中的客户端标识同时决定分片和片内查找键。
  GetClientSessionReq req;

  // 保存查询请求，等待共享锁期间保持查找键有效。
  explicit GetClientSessionOperation(GetClientSessionReq r)
      : req(std::move(r)) {}

  // 日志使用客户端标识关联单次查询与续期记录。
  String toStringImpl() const final { return fmt::format("GetClientSession {}", req.clientId); }

  // 查询成功也可能没有会话，调用方还可查看主节点是否处于启动窗口。
  CoTryTask<GetClientSessionRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
