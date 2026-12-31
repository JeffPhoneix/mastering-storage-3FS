#include "common/serde/CallContext.h"

#include "common/monitor/Recorder.h"
#include "common/serde/ClientContext.h"

namespace hf3fs::serde {
namespace {

// 统计服务端无法按目标请求类型解码的次数，普通分发和预解码共用。
monitor::CountRecorder deserilizeFails{"common.rpc.deserilize.fails"};
// Requests refused because the client-side timeout elapsed before the method was invoked.
// 单独累计业务执行前被拒绝的过期请求。
monitor::CountRecorder expiredCount{"common.rpc.expired"};
// 记录从发起反向额度请求到控制协程返回的耗时。
monitor::OperationRecorder applyRDMATransmission{"common.apply_rdma_transmission"};
// 此计数器名称含超时，但下方对所有申请错误都计数。
monitor::CountRecorder applyRDMATransmissionTimeout{"common.apply_rdma_transmission.timeout"};

}  // namespace

// 存储读路径回写前可借原连接向客户端申请本批传输额度。
CoTask<void> CallContext::RDMATransmission::applyTransmission(Duration timeout) {
  // 计时范围只覆盖控制请求，实际 RDMA 提交另行等待。
  auto recordGuard = applyRDMATransmission.record();
  // 为反向 RPC 单独指定等待预算，由 StorageOperator 传入。
  net::UserRequestOptions options{timeout};
  // 携带原始请求的等待项编号和批次字节数，便于对端把许可挂到对应等待项。
  net::RDMATransmissionReq req{ctx_.packet().uuid, batch_.totalBytes()};
  // 借用原传输发起反向调用，外层上下文在等待期间保持连接引用。
  serde::ClientContext clientCtx(ctx_.transport());
  // 等待对端执行额度申请，原等待项已消失时对端也可能正常应答。
  auto applyResult = co_await net::RDMAControl<>::apply(clientCtx, req, &options);
  // 申请错误仅在此记录，调用方仍会按自身流程等待信号量并复查过期。
  if (UNLIKELY(!applyResult)) {
    XLOGF(DBG, "apply transmission error: {}", applyResult.error());
    // 对失败的控制调用累计一次，不在这里重试。
    applyRDMATransmissionTimeout.addSample(1);
  }
  // 无论申请结果如何都按控制流程结束记账，不能据此判断数据已传完。
  recordGuard.succ();
}

// 两种解码入口共用同一条校验失败回包路径。
void CallContext::onDeserializeFailed() {
  // 打印包信息前移除无效载荷视图，保留定位请求的头字段。
  packet_.payload = std::string_view{};
  XLOGF(ERR, "deserialize request failed: {}, peer: {}", packet_, peer());
  // 每次解码拒绝只在这里计数。
  deserilizeFails.addSample(1);
  // 统一映射为请求校验失败，再交服务错误钩子生成响应。
  onError(makeError(RPCCode::kVerifyRequestFailed));
}

// 由分发前的预算检查或队列过期回调调用，此时包内已有超时字段。
void CallContext::onExpired() {
  // 拒绝次数独立于下方限频日志，过载时仍逐笔记录。
  expiredCount.addSample(1);
  // 将方法标识、服务端已用时间、客户端微秒预算和对端写进错误详情。
  auto msg = fmt::format("Request {}:{} expired before processing: elapsed {} >= timeout {}, peer: {}",
                         packet_.serviceId,
                         packet_.methodId,
                         elapsedSinceReceived(),
                         Duration(std::chrono::microseconds(packet_.timestamp->timeout)),
                         peer());
  // Rate-limited: when a server is overloaded this fires for a large fraction of incoming
  // requests and logging becomes a hot path.
  XLOGF_EVERY_MS(WARN, 1000, "{}", msg);
  // 返回服务端明确拒绝执行的状态，区别于客户端等待超时。
  onError(makeError(RPCCode::kRequestExpired, std::move(msg)));
}

}  // namespace hf3fs::serde
