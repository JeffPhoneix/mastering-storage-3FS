#include "MgmtdOperator.h"

#include <folly/experimental/coro/BlockingWait.h>

#include "core/utils/runOp.h"
#include "mgmtd/ops/Include.h"

// Per-RPC "start execution"/"succeeded" traces are logged at DEBUG to avoid
// flooding the mgmtd log (GetRoutingInfo alone dominates the log volume).
// Failures are still logged at ERROR via CO_INVOKE_OP (XLOG_OP_ERR).
// 按方法名选取 Operation 并移入请求，每次调用的局部操作对象一直保留到 handle 完成。
// 调用宏用 peer.str 记录来源，启动计时后等待 op.handle(state_)，具体操作负责校验和访问共享状态。
// 例如 SetConfig 在写锁内等配置事务成功后才发布新快照，事务报错会在发布前返回。
// 失败时按错误码结束计时并向服务层传回错误，成功时记录 kOK 并返回操作生成的响应。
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

// 首轮续租最多等待两个续租间隔，超时仍会继续启动心跳、链更新和目标信息持久化等任务。
void MgmtdOperator::start() { backgroundRunner_.start(); }

// 底层 stopAll 在锁内禁止新增任务并请求取消，释放锁后等任务计数归零，无执行器时直接完成。
CoTask<void> MgmtdOperator::stop() { co_await backgroundRunner_.stop(); }

// 服务器在 afterStop 中重置操作层，必须在成员析构前同步等完仍可能访问 state_ 的回调。
MgmtdOperator::~MgmtdOperator() { folly::coro::blockingWait(stop()); }

// 将 Core 提供的套接字对端 IP、请求用户和鉴权时限交给本地校验逻辑，副本也能读取控制记录。
CoTryTask<core::ConfigAdminAuth::Identity> MgmtdOperator::authorizeConfigUpdate(uint32_t peerIP,
                                                                                const flat::UserInfo &user,
                                                                                Duration budget) {
  // 地址未匹配或查询失败时，若未取消且仍有时间，可另开事务验令牌，缺少令牌则鉴权失败。
  // 直接返回校验任务，Core 等待结果后还会复查请求期限。
  return mgmtd::authorizeConfigUpdate(state_, peerIP, user, budget);
}

// 展开后普通路由查询和副本确认分别进入各自的操作，后者只能由主节点回答。
#include "fbs/mgmtd/MgmtdServiceDef.h"
}  // namespace hf3fs::mgmtd
