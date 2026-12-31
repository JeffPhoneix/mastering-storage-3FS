#include "MgmtdServiceStub.h"

#include "common/net/RequestOptions.h"
#include "common/serde/ClientContext.h"
#include "common/serde/ClientMockContext.h"
#include "fbs/mgmtd/MgmtdServiceClient.h"

namespace hf3fs::mgmtd {
// All mgmtd RPCs are pure two-sided message RPCs (no one-sided RDMA), so by default a request
// timeout does not close the transport. Keeping the connection avoids IBConnect reconnect storms
// against a busy mgmtd, which would otherwise amplify the overload. The behavior is controlled by
// the closeTransportOnTimeout parameter, which callers pass from their own config at call time
// (MgmtdClient::Config::close_transport_on_timeout / MgmtdConfig::close_transport_on_timeout).
// 普通调用只设置断连开关，显式传入 false 可阻止网络层因应答超时而主动关闭连接。
// send 按方法名和请求类型查出协议编号，等待调用结束后原样交回应答或错误。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(svc, name, Name, id, reqtype, rsptype)                      \
  template <typename Ctx>                                                                            \
  CoTryTask<rsptype> svc##ServiceStub<Ctx>::name(const reqtype &req, bool closeTransportOnTimeout) { \
    net::UserRequestOptions options;                                                                 \
    options.closeTransportOnTimeout = closeTransportOnTimeout;                                       \
    co_return co_await svc##ServiceClient<>::send<#name>(ctx_, req, &options);                       \
  }
// 展开包括心跳、路由查询和鉴权在内的普通入口，下方三个限时入口复用已有方法号。
#include "fbs/mgmtd/MgmtdServiceDef.h"

// 对一个候选管理端点执行鉴权，是否还有时间换端点重试由 MgmtdClient 判断。
template <typename Ctx>
CoTryTask<ValidateStorageAdminRsp> MgmtdServiceStub<Ctx>::validateStorageAdmin(const ValidateStorageAdminReq &req,
                                                                               Duration timeout) {
  // ClientContext budgets connection acquisition and response waiting separately.
  // Split the remaining budget between them; the caller also rejects responses
  // received after its total deadline, including scheduling delays.
  // 剩余时间不足以给两个阶段各分一纳秒时直接报超时，凭据还未发出。
  if (timeout <= 1_ns) co_return makeError(RPCCode::kTimeout, "Storage admin validation deadline expired");
  // 选项由当前协程持有，传给异步调用的指针在等待期间仍然有效。
  net::UserRequestOptions options;
  // 取连接和等应答各用一次此值，按纳秒向下取半以免两段预算相加超过剩余时间。
  options.timeout = Duration(std::chrono::nanoseconds(timeout.count() / 2));
  // 鉴权只交换消息，等应答超时后保留连接，网络层仍会检查连接是否存活。
  options.closeTransportOnTimeout = false;
  // 方法 32 返回令牌所属管理员的 UID 或校验错误，上层还会排除取消和逾期的成功响应。
  co_return co_await MgmtdServiceClient<>::send<"validateStorageAdmin">(ctx_, req, &options);
}

// 客户端先向从节点询问已有版本是否仍有效，失败后由刷新流程回到主节点查询。
template <typename Ctx>
CoTryTask<GetRoutingInfoRsp> MgmtdServiceStub<Ctx>::getRoutingInfoWithTimeout(const GetRoutingInfoReq &req,
                                                                              Duration timeout,
                                                                              bool closeTransportOnTimeout) {
  // 仅对本次试探覆盖选项，后续普通查询仍可使用网络默认时长。
  net::UserRequestOptions options;
  // 获取连接和等待应答分别使用完整时长，不能将它视为整次刷新的截止时间。
  options.timeout = timeout;
  // 沿用客户端本次读取的开关，关闭主动断连时仍把超时交给刷新流程。
  options.closeTransportOnTimeout = closeTransportOnTimeout;
  // 方法 5 保留请求中的版本和从节点许可，客户端只接受空快照或版本更高的快照。
  co_return co_await MgmtdServiceClient<>::send<"getRoutingInfo">(ctx_, req, &options);
}

// RoutingInfoRelay 在协程互斥锁内发起本轮确认，等待者能否复用结果由到达时的轮次决定。
template <typename Ctx>
CoTryTask<GetRoutingInfoRsp> MgmtdServiceStub<Ctx>::getRoutingInfoForRelayWithTimeout(const GetRoutingInfoReq &req,
                                                                                      Duration timeout,
                                                                                      bool closeTransportOnTimeout) {
  // 从节点向主节点另发请求，发送选项与触发本轮确认的客户端请求相互独立。
  net::UserRequestOptions options;
  // 用中继配置的上游时长分别限制取连接和等应答，等待同一轮的请求也要等此次调用结束。
  options.timeout = timeout;
  // 由从节点的管理服务配置决定应答超时后是否主动断开到主节点的连接。
  options.closeTransportOnTimeout = closeTransportOnTimeout;
  // 方法 33 绕过普通路由查询池，空快照只能确认中继已有的版本，错误则使本轮确认失败。
  co_return co_await MgmtdServiceClient<>::send<"getRoutingInfoForRelay">(ctx_, req, &options);
}

// 为真实工厂实例化网络调用，发送后由 Waiter 按请求编号匹配应答或错误并唤醒等待协程。
template class MgmtdServiceStub<serde::ClientContext>;
// 模拟上下文也会把选项转交给连接模拟服务的 ClientContext，仍执行上述限时实现。
template class MgmtdServiceStub<serde::ClientMockContext>;
}  // namespace hf3fs::mgmtd
