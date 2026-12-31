#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 启动时拉取最新配置和按版本查询历史配置共用此入口。
struct GetConfigOperation : core::ServiceOperationWithMetric<"MgmtdService", "GetConfig", "op"> {
  // 请求中的版本既可表示调用方已有的版本，也可指定要读取的历史版本。
  GetConfigReq req;

  // 接管分发层传入的请求，等待主节点检查期间仍可读取查询条件。
  explicit GetConfigOperation(GetConfigReq r)
      : req(std::move(r)) {}

  // 将节点类型和请求版本写入操作摘要，便于定位超前的版本号。
  String toStringImpl() const final {
    return fmt::format("GetConfig {}@{}", magic_enum::enum_name(req.nodeType), req.configVersion);
  }

  // 从本机主节点快照查询，成功响应中的配置允许为空。
  CoTryTask<GetConfigRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
