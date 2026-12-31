#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/core/service/Rpc.h"

namespace hf3fs::core {

// CoreService 为每次回显创建一个操作，按 Echo 标签统计调用耗时和结果。
struct EchoOperation : ServiceOperationWithMetric<"CoreService", "Echo", "op"> {
  // 请求和响应共用 EchoMessage，保存整条消息即可原样回传其中的 str。
  EchoMessage req;

  // CoreService::echo 从只读请求复制消息，再将副本移入操作，原请求保持不变。
  explicit EchoOperation(EchoMessage r)
      : req(std::move(r)) {}

  // 基类将此名称与请求编号拼入日志，日志标识中不展开回显内容。
  String toStringImpl() const final { return "Echo"; }

  // 直接把请求作为成功响应交回服务协程，无需访问应用配置。
  CoTryTask<EchoMessage> handle() { co_return req; }
};

}  // namespace hf3fs::core
