#pragma once

#include "IMgmtdServiceStub.h"

namespace hf3fs::mgmtd {
// 由上下文类型选择发送路径，管理协议的方法名和请求类型在两种实例中一致。
template <typename Ctx>
class MgmtdServiceStub : public IMgmtdServiceStub {
 public:
  // 构造参数与成员使用相同的上下文类型，保留具体 call 模板供发送时分派。
  using ContextType = Ctx;
  // 工厂先用目标地址列表创建上下文，再将它交给桩供后续请求复用。
  explicit MgmtdServiceStub(ContextType ctx)
      : ctx_(std::move(ctx)) {}

// 普通入口逐次接收调用方的超时断连开关，其余网络选项沿用上下文配置。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(svc, name, Name, id, reqtype, rsptype) \
  CoTryTask<rsptype> name(const reqtype &req, bool closeTransportOnTimeout) override;

// 用与接口相同的协议清单声明覆盖方法，保证每个请求对应正确的响应类型。
#include "fbs/mgmtd/MgmtdServiceDef.h"

  // 将当前候选端点可用的剩余鉴权时间分给取连接和等应答两个阶段。
  CoTryTask<ValidateStorageAdminRsp> validateStorageAdmin(const ValidateStorageAdminReq &req,
                                                          Duration timeout) override;
  // 客户端查询沿用方法 5，调用方可独立设置本次超时和超时后是否断连。
  CoTryTask<GetRoutingInfoRsp> getRoutingInfoWithTimeout(const GetRoutingInfoReq &req,
                                                         Duration timeout,
                                                         bool closeTransportOnTimeout) override;
  // 中继确认使用方法 33，只由主节点回答，避免从节点之间再次转发。
  CoTryTask<GetRoutingInfoRsp> getRoutingInfoForRelayWithTimeout(const GetRoutingInfoReq &req,
                                                                 Duration timeout,
                                                                 bool closeTransportOnTimeout) override;

 private:
  // 桩按值持有上下文，每次调用的超时选项则留在各自的协程中。
  ContextType ctx_;
};
}  // namespace hf3fs::mgmtd
