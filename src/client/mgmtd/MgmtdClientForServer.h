#pragma once

#include "CommonMgmtdClient.h"
#include "IMgmtdClientForServer.h"

namespace hf3fs::client {
// 让服务组件通过同一管理客户端发送心跳、获取路由和校验管理请求。
class MgmtdClientForServer : public CommonMgmtdClient<IMgmtdClientForServer> {
 public:
  // 服务节点默认同时维护路由快照和心跳，两者使用各自的后台周期。
  struct Config : MgmtdClient::Config {
    // 在公共配置基础上选择服务进程需要启动的周期任务。
    Config() {
      // 允许周期刷新路由，使节点能在没有业务请求触发时发现拓扑变化。
      set_enable_auto_refresh(true);
      // 启用定时心跳，启动后台任务前应先准备节点身份和载荷。
      set_enable_auto_heartbeat(true);
      // 服务节点靠心跳上报存活，无需周期续期客户端会话。
      set_enable_auto_extend_client_session(false);
    }
  };

  // 包装已有管理客户端时沿用其队列、路由和心跳状态。
  explicit MgmtdClientForServer(std::shared_ptr<MgmtdClient> client)
      // 把共享引用转给公共基类，其他持有者仍可使用原实例。
      : CommonMgmtdClient(std::move(client)) {}

  // 按集群创建新的管理客户端，外部配置须覆盖底层实例的整个使用期。
  MgmtdClientForServer(String clusterId,
                       std::unique_ptr<MgmtdClient::MgmtdStubFactory> stubFactory,
                       const Config &config)
      // 底层接管集群标识和桩工厂，后台执行器在随后调用 start 时绑定。
      : CommonMgmtdClient(std::make_shared<MgmtdClient>(std::move(clusterId), std::move(stubFactory), config)) {}

  // 心跳序号过旧时校正后最多重组一次心跳，每次组装的请求遇到 RPC 类错误或 kNotPrimary 还可重发一次。
  CoTryTask<mgmtd::HeartbeatRsp> heartbeat() final { return client_->heartbeat(); }

  // 队列项只记录发送意图，处理时才读取载荷，因此排队期间发布的新状态也可能随本次心跳上报。
  Result<Void> triggerHeartbeat() final { return client_->triggerHeartbeat(); }

  // 存储操作发现链版本落后时可请求条件刷新，无需在请求路径上等待管理节点应答。
  Result<Void> triggerRoutingInfoRefresh(std::string_view reason) final {
    // 锁忙时直接返回成功，拿到锁后若尚未启动或正在停机则返回 kExit，已有异步刷新在途时不重复调度。
    return client_->triggerRoutingInfoRefresh(reason);
  }

  // 首次组装时缺少应用信息会报参数错误，一旦据此创建心跳对象，即使缺少载荷导致发送失败也会复用该身份。
  void setAppInfoForHeartbeat(flat::AppInfo info) final { client_->setAppInfoForHeartbeat(std::move(info)); }

  // 原子替换服务端监听器，正在处理应答的代码可持有原回调直到调用结束。
  void setConfigListener(ConfigListener listener) final { client_->setServerConfigListener(std::move(listener)); }

  // 允许服务组件提供自己的配置状态，随心跳一并报告。
  void setConfigStatusGetter(ConfigStatusGetter getter) final {
    // 底层持写锁替换函数，避免与组装请求时持读锁执行该函数交错。
    client_->setServerConfigStatusGetter(std::move(getter));
  }

  // 存储组件可在连续心跳失败导致进程退出前同步上报事件。
  void setHeartbeatFailureCallback(HeartbeatFailureCallback callback) final {
    // 监视器在锁内保存回调，首次超限时取出共享引用并在锁外调用，心跳成功后重新允许报告。
    client_->setHeartbeatFailureCallback(std::move(callback));
  }

  // 原子发布载荷并不触发发送，存储端另行比较目标列表，有变化时由巡检合并触发额外心跳。
  void updateHeartbeatPayload(HeartbeatPayload payload) final { client_->updateHeartbeatPayload(std::move(payload)); }

  // 所有候选节点共用一份时间预算，仅指定的通信类错误允许换节点，收到应答后还要复查取消和超时。
  CoTryTask<mgmtd::ValidateStorageAdminRsp> validateStorageAdmin(const flat::UserInfo &userInfo,
                                                                 Duration timeout) final {
    // 底层复制用户信息并用独立的桩访问候选节点，绕开串行心跳队列，停机时等待在途校验结束。
    return client_->validateStorageAdmin(userInfo, timeout);
  }
};
}  // namespace hf3fs::client
