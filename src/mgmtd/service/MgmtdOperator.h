#pragma once

#include "MgmtdState.h"
#include "common/net/PeerInfo.h"
#include "core/service/ConfigAdminAuth.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/background/MgmtdBackgroundRunner.h"

namespace hf3fs::mgmtd {
namespace testing {
class MgmtdTestHelper;
}

// 管理请求和后台任务共用同一份状态，禁止移动对象以保持服务和任务所持引用有效。
class MgmtdOperator : public folly::NonCopyableNonMovable {
 public:
  // 后台心跳器用租约中远端主节点的候选地址创建出站 RPC 上下文。
  using SerdeCtxCreator = MgmtdBackgroundRunner::SerdeCtxCreator;
  // 共享服务器环境并借用长期有效的服务配置，需要发送心跳时由服务器提供上下文工厂。
  MgmtdOperator(std::shared_ptr<core::ServerEnv> env, const MgmtdConfig &config, SerdeCtxCreator ctxCreator = {});

  // 即使调用方没有显式等待 stop，析构也会等后台任务退出。
  ~MgmtdOperator();

  // start/stop background tasks
  // 有后台执行器时先启动续租，首轮等待有时限，返回时本机未必是主节点。
  void start();
  // 请求取消并等待后台循环退出，前台心跳池和路由池由 MgmtdServer 另行停止。
  CoTask<void> stop();

  // Core 热更新按登记端点确认节点 ID，未确认时要求可写管理员令牌，返回令牌持有者的 UID。
  CoTryTask<core::ConfigAdminAuth::Identity> authorizeConfigUpdate(uint32_t peerIP,
                                                                   const flat::UserInfo &user,
                                                                   Duration budget);

// 操作层按值接收请求以便转交给具体操作，调用方需让借用的对端信息活到协程返回。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(Service, method, Method, Id, Req, Rsp) \
  CoTryTask<Rsp> method(Req req, const net::PeerInfo &peer);

// 按协议列出的请求和响应类型展开声明，允许不同方法共用同一组消息类型。
#include "fbs/mgmtd/MgmtdServiceDef.h"

 private:
  // 操作原子读取管理数据快照，写者持有 writerMu_ 发布新快照，租约和心跳热数据另行维护。
  MgmtdState state_;
  // 运行器借用上面的状态，成员逆序析构时先销毁持有状态引用的各个任务。
  MgmtdBackgroundRunner backgroundRunner_;

  friend class testing::MgmtdTestHelper;
};
}  // namespace hf3fs::mgmtd
