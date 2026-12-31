#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 为管理端批量比较各类节点的配置进度提供版本摘要。
struct GetConfigVersionsOperation : core::ServiceOperationWithMetric<"MgmtdService", "GetConfigVersions", "op"> {
  // 请求按集群限定范围，无需逐个指定节点类型。
  GetConfigVersionsReq req;

  // 将请求移入操作对象，供异步执行时核对集群。
  explicit GetConfigVersionsOperation(GetConfigVersionsReq r)
      : req(std::move(r)) {}

  // 查询覆盖所有类型，日志以固定操作名标识这次批量读取。
  String toStringImpl() const final { return "GetConfigVersions"; }

  // 返回以节点类型字符串为键的最新版本表，不携带配置正文。
  CoTryTask<GetConfigVersionsRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
