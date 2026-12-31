#pragma once

#include "IMgmtdServiceStub.h"

namespace hf3fs::mgmtd {
// 由上下文类型选择发送路径，管理协议的方法名和请求类型在两种实例中一致。
template <typename Ctx>
class MgmtdServiceStub : public IMgmtdServiceStub {
 public:
  // 发送时由具体上下文的 call 模板接收协议方法号和请求、响应类型。
  using ContextType = Ctx;
  // 工厂创建桩时只绑定候选地址，真实网络调用到 ClientContext::call 才获取连接。
  explicit MgmtdServiceStub(ContextType ctx)
      : ctx_(std::move(ctx)) {}

// 普通入口逐次接收调用方的超时断连开关，其余网络选项沿用上下文配置。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(svc, name, Name, id, reqtype, rsptype) \
  CoTryTask<rsptype> name(const reqtype &req, bool closeTransportOnTimeout) override;

// 清单中的 validateStorageAdmin 接收断连开关，与下方接收 Duration 的限时重载共用方法号。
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
  // 桩按值持有上下文，真实上下文借用的 IOWorker 和默认选项仍由外部保活。
  ContextType ctx_;
};
}  // namespace hf3fs::mgmtd
