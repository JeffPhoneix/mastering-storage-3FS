#pragma once

#include "common/utils/Duration.h"
#include "fbs/mgmtd/Rpc.h"

namespace hf3fs::mgmtd {

// 管理客户端和从节点的路由中继选好管理端点后，都通过此接口发起协程调用。
class IMgmtdServiceStub {
 public:
  // 具体桩继承此别名，RealStubFactory 据此确定 create 返回的指针类型。
  using InterfaceType = IMgmtdServiceStub;

  // 工厂交回接口的独占指针，释放时还要析构具体桩持有的调用上下文。
  virtual ~IMgmtdServiceStub() = default;

  // closeTransportOnTimeout: whether a timeout on this RPC tears down the underlying transport
  // (IB QP). All mgmtd RPCs are pure two-sided message RPCs, so callers should pass false (the
  // safe default) to keep the connection and avoid IBConnect reconnect storms against a busy
  // mgmtd; dead QPs are still detected via checkConnections() on every timeout. Callers pass the
  // value read from their own config at call time (MgmtdClient::Config::close_transport_on_timeout
  // / MgmtdConfig::close_transport_on_timeout). The flag is ignored by mock stubs.
// 每个协议方法都借用请求并返回响应或错误，调用方须让请求和桩存活到等待结束。
// 布尔参数决定等待应答超时时是否主动关闭传输，传入 false 仍会收到超时错误。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(svc, name, Name, id, reqtype, rsptype) \
  virtual CoTryTask<rsptype> name(const reqtype &req, bool closeTransportOnTimeout) = 0;
// 按服务清单展开纯虚方法，其中鉴权的布尔重载与下方接收剩余时长的重载并存。
#include "fbs/mgmtd/MgmtdServiceDef.h"

  // A separate bounded path for storage authorization, independent of the
  // shared mgmtd client's heartbeat actor. Old/custom stubs must fail closed.
  // 存储鉴权传入集群和用户凭据以及剩余预算，调用方只接受期限内返回的管理员身份。
  virtual CoTryTask<ValidateStorageAdminRsp> validateStorageAdmin(const ValidateStorageAdminReq &, Duration) {
    // 旧桩无法执行限时校验时直接拒绝，避免退回使用网络默认超时的普通重载。
    co_return makeError(StatusCode::kNotImplemented, "Bounded storage admin validation is not implemented");
  }

  // getRoutingInfo with its own timeout instead of the net client's default. Not a separate RPC: the
  // real stub sends the same request, and stubs that do not override it (mocks) ignore the timeout.
  // 客户端试探从节点时可单独指定等待时长，请求中的 allowFollower 决定是否允许从节点作答。
  virtual CoTryTask<GetRoutingInfoRsp> getRoutingInfoWithTimeout(const GetRoutingInfoReq &req,
                                                                 Duration /*timeout*/,
                                                                 bool closeTransportOnTimeout) {
    // 未覆盖此入口的桩忽略指定时长，仍把版本提示和超时断连策略传给普通查询。
    co_return co_await getRoutingInfo(req, closeTransportOnTimeout);
  }

  // getRoutingInfoForRelay with its own timeout, the same way.
  // 从节点按本轮预算向主节点确认中继快照，返回空快照表示版本未变。
  virtual CoTryTask<GetRoutingInfoRsp> getRoutingInfoForRelayWithTimeout(const GetRoutingInfoReq &req,
                                                                         Duration /*timeout*/,
                                                                         bool closeTransportOnTimeout) {
    // 即便忽略自定义时长也保留中继方法和断连策略，避免把确认请求当作客户端查询。
    co_return co_await getRoutingInfoForRelay(req, closeTransportOnTimeout);
  }
};
}  // namespace hf3fs::mgmtd
