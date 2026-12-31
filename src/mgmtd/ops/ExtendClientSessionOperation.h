#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 客户端用同一接口创建会话并周期续期，同时获取配置和标签。
struct ExtendClientSessionOperation : core::ServiceOperationWithMetric<"MgmtdService", "ExtendClientSession", "op"> {
  // clientId 决定会话归属，data 中的 universalId 用于查找共享标签。
  ExtendClientSessionReq req;

  // 移入完整请求，让跨越分片锁等待的引用仍指向本操作拥有的数据。
  explicit ExtendClientSessionOperation(ExtendClientSessionReq r)
      : req(std::move(r)) {}

  // 日志并列显示会话键和用于共享标签的标识。
  String toStringImpl() const final {
    return fmt::format("ExtendClientSession {}@{}", req.clientId, req.data.universalId);
  }

  // 成功只更新主节点的内存会话，新任期装载清表后需靠客户端再次上报。
  CoTryTask<ExtendClientSessionRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
