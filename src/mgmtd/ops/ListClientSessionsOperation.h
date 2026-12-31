#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 提供面向存活检查的精简列表和面向管理查询的完整列表。
struct ListClientSessionsOperation : core::ServiceOperationWithMetric<"MgmtdService", "ListClientSessions", "op"> {
  // 请求中的 onlyHeartbeats 默认关闭，开启时仅填充标识和续期时间。
  ListClientSessionsReq req;

  // 保存本次枚举的模式，供主节点选择读取范围。
  explicit ListClientSessionsOperation(ListClientSessionsReq r)
      : req(std::move(r)) {}

  // 两种枚举模式共用同一操作日志名称。
  String toStringImpl() const final { return fmt::format("ListClientSessions"); }

  // 按分片依次复制会话，调用方不能假定所有记录取自同一时刻。
  CoTryTask<ListClientSessionsRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
