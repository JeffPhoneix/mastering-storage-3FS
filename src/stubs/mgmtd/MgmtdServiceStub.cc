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
// 普通调用只覆盖断连开关，ClientContext 每次从共享配置读取超时时长和发送重试次数。
// 传入 false 时，应答超时仍触发连接检查，但跳过主动关闭 IB 连接和标记地址失败。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(svc, name, Name, id, reqtype, rsptype)                      \
  template <typename Ctx>                                                                            \
  CoTryTask<rsptype> svc##ServiceStub<Ctx>::name(const reqtype &req, bool closeTransportOnTimeout) { \
    net::UserRequestOptions options;                                                                 \
    options.closeTransportOnTimeout = closeTransportOnTimeout;                                       \
    co_return co_await svc##ServiceClient<>::send<#name>(ctx_, req, &options);                       \
  }
// 展开包括心跳、路由查询和鉴权在内的普通入口，下方三个限时入口复用已有方法号。
#include "fbs/mgmtd/MgmtdServiceDef.h"

// MgmtdClient 在剩余预算内可因超时等错误换端点重试，权限拒绝则直接返回。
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
  // 方法 32 成功后，StorageOperator::validateAdmin 还要复查取消、原请求期限和鉴权预算才采纳 UID。
  co_return co_await MgmtdServiceClient<>::send<"validateStorageAdmin">(ctx_, req, &options);
}

// 非强制刷新选中从节点后只试探一次，失败时由 refreshRoutingInfoImpl 通过 withRetry 查询主节点。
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
  // 方法 5 携带客户端版本，refreshViaFollower 收到空指针时复用旧图，收到同版或更旧的完整快照则判为失败。
  co_return co_await MgmtdServiceClient<>::send<"getRoutingInfo">(ctx_, req, &options);
}

// RoutingInfoRelay::confirm 持锁等待本轮结束，只有完成轮次大于排队前读到的轮次时，等待者才复用结果。
template <typename Ctx>
CoTryTask<GetRoutingInfoRsp> MgmtdServiceStub<Ctx>::getRoutingInfoForRelayWithTimeout(const GetRoutingInfoReq &req,
                                                                                      Duration timeout,
                                                                                      bool closeTransportOnTimeout) {
  // runRound 用从节点缓存的版本向主节点确认，该版本可能领先于触发查询的客户端。
  net::UserRequestOptions options;
  // 上游超时分别用于取连接和等应答，不含此前等待中继锁和查找主节点的时间。
  options.timeout = timeout;
  // 由从节点的管理服务配置决定应答超时后是否主动断开到主节点的连接。
  options.closeTransportOnTimeout = closeTransportOnTimeout;
  // 方法 33 绕过普通路由查询池，返回空指针时 runRound 复用已有快照，无缓存则本轮确认失败。
  co_return co_await MgmtdServiceClient<>::send<"getRoutingInfoForRelay">(ctx_, req, &options);
}

// 为真实工厂实例化网络调用，发送后由 Waiter 按请求编号匹配应答或错误并唤醒等待协程。
template class MgmtdServiceStub<serde::ClientContext>;
// 模拟上下文也会把选项转交给连接模拟服务的 ClientContext，仍执行上述限时实现。
template class MgmtdServiceStub<serde::ClientMockContext>;
}  // namespace hf3fs::mgmtd
