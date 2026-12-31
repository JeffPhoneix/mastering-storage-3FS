#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 将有序链号列表登记为链表版本，供布局按表号和版本定位。
struct SetChainTableOperation : core::ServiceOperationWithMetric<"MgmtdService", "SetChainTable", "op"> {
  // 请求携带表号、链号序列、描述及写入身份。
  SetChainTableReq req;

  // 取得请求所有权，后续可将列表和描述移入候选版本。
  explicit SetChainTableOperation(SetChainTableReq r)
      : req(std::move(r)) {}

  // 用表号关联同一张表的多次上传日志。
  String toStringImpl() const final { return fmt::format("SetChainTable {}", req.chainTableId); }

  // 空描述沿用旧值，链号序列和最终描述均与最新版一致时返回原版本。
  CoTryTask<SetChainTableRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
