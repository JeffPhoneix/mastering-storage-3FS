#include "MgmtdOperator.h"

#include <folly/experimental/coro/BlockingWait.h>

#include "core/utils/runOp.h"
#include "mgmtd/ops/Include.h"

// Per-RPC "start execution"/"succeeded" traces are logged at DEBUG to avoid
// flooding the mgmtd log (GetRoutingInfo alone dominates the log volume).
// Failures are still logged at ERROR via CO_INVOKE_OP (XLOG_OP_ERR).
// 按方法名选取 Operation 并移入请求，每次调用的局部操作对象一直保留到 handle 完成。
// 调用宏用 peer.str 记录来源，只调用一次 op.handle(state_)，按返回的错误码或 kOK 结束计时。
// 例如 SetConfig 在写锁内分配新版本号，事务重试沿用该版本，提交最终失败就跳过快照发布。
// 操作结果交回服务层后才开始应答编码，这段耗时不计入操作延迟。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(svc, method, Method, Id, Req, Rsp)  \
  CoTryTask<Rsp> svc##Operator::method(Req req, const net::PeerInfo &peer) { \
    Method##Operation op(std::move(req));                                    \
    CO_INVOKE_OP_DBG(op, peer.str, state_);                                  \
  }

namespace hf3fs::mgmtd {

// MgmtdServer 在注册服务前构造操作层，此时只准备任务对象，尚未调度周期任务。
MgmtdOperator::MgmtdOperator(std::shared_ptr<core::ServerEnv> env,
                             const MgmtdConfig &config,
                             SerdeCtxCreator ctxCreator)
    // 状态从环境取得 KV 引擎和本机信息，保留配置引用供后续操作读取。
    : state_(env, config),
      // 运行器按环境中是否有后台执行器决定是否创建任务，心跳器接收移入的上下文工厂。
      backgroundRunner_(state_, std::move(ctxCreator)) {}

// 首轮续租返回业务错误也会发出完成信号，等满两个续租间隔仍未收到信号就继续启动其余任务。
void MgmtdOperator::start() { backgroundRunner_.start(); }

// 底层 stopAll 在锁内禁止新增任务并请求取消，释放锁后等任务计数归零，无执行器时直接完成。
CoTask<void> MgmtdOperator::stop() { co_await backgroundRunner_.stop(); }

// 服务器在 afterStop 中重置操作层，必须在成员析构前同步等完仍可能访问 state_ 的回调。
MgmtdOperator::~MgmtdOperator() { folly::coro::blockingWait(stop()); }

// 各管理副本都可按连接来源查询控制存储中的节点登记，避免用旧任期的内存路由授权。
CoTryTask<core::ConfigAdminAuth::Identity> MgmtdOperator::authorizeConfigUpdate(uint32_t peerIP,
                                                                                const flat::UserInfo &user,
                                                                                Duration budget) {
  // 地址不可用、未匹配或查询失败时，未取消的请求只能用剩余预算另开事务验令牌。
  // Core 等待此任务后先复查取消、请求过期和鉴权超时，再采纳身份或返回校验错误。
  return mgmtd::authorizeConfigUpdate(state_, peerIP, user, budget);
}

// 普通查询须允许从节点应答、携带非零版本且上游超时配置非零，才可能走中继。
// 专用确认请求只由主节点应答，避免从节点之间递归中继。
#include "fbs/mgmtd/MgmtdServiceDef.h"
}  // namespace hf3fs::mgmtd
