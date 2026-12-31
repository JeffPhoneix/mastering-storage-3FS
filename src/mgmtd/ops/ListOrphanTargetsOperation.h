#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 查询存储节点上报但主节点正式目标索引中没有的目标。
struct ListOrphanTargetsOperation : core::ServiceOperationWithMetric<"MgmtdService", "ListOrphanTargets", "op"> {
  // 协议保留用户字段，此查询只读取集群标识。
  ListOrphanTargetsReq req;

  // 接收分发层移交的查询参数，由操作对象持有到应答。
  explicit ListOrphanTargetsOperation(ListOrphanTargetsReq r)
      : req(std::move(r)) {}

  // 查询没有目标筛选条件，日志只标识全量列举操作。
  String toStringImpl() const final { return fmt::format("ListOrphanTargets"); }

  // 返回主节点临时索引的快照，空列表不能证明各存储节点都没有孤立目标。
  CoTryTask<ListOrphanTargetsRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
