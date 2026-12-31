#pragma once

#include "CommonMgmtdClient.h"
#include "IMgmtdClientForClient.h"

namespace hf3fs::client {
// 将挂载进程的会话操作和公共路由查询交给同一个管理客户端。
class MgmtdClientForClient : public CommonMgmtdClient<IMgmtdClientForClient> {
 public:
  // 客户端角色通过周期续期接收配置，另行刷新供存储访问使用的路由。
  struct Config : MgmtdClient::Config {
    // 以 startBackground=false 启动时只运行工作队列，之后可用 startBackgroundTasks 按这些开关启动周期任务。
    Config() {
      // 定时按当前版本查询路由变化，让后续请求能读到新快照。
      set_enable_auto_refresh(true);
      // 客户端没有服务节点的心跳载荷，关闭自动节点心跳。
      set_enable_auto_heartbeat(false);
      // 自动续期和手动续期共用同一请求及序号，FUSE 在启动后台任务前就设置会话载荷。
      set_enable_auto_extend_client_session(true);
    }
  };

  // 复用已有实例的后台任务和会话状态，保留该实例原来的配置。
  explicit MgmtdClientForClient(std::shared_ptr<MgmtdClient> client)
      // 将共享引用交给基类持有，公共接口和续期接口由此访问同一实例。
      : CommonMgmtdClient(std::move(client)) {}

  // 为指定集群创建独立客户端，调用方须让配置对象在底层实例存续期间保持有效。
  MgmtdClientForClient(String clusterId,
                       std::unique_ptr<MgmtdClient::MgmtdStubFactory> stubFactory,
                       const Config &config)
      // 移交集群标识和桩工厂的所有权，构造完成后仍需调用 start 启动工作队列。
      : CommonMgmtdClient(std::make_shared<MgmtdClient>(std::move(clusterId), std::move(stubFactory), config)) {}

  // 续期出队后若缺少载荷则返回参数错误，FUSE 启动时由 establishClientSession 最多调用 40 次。
  CoTryTask<void> extendClientSession() final { return client_->extendClientSession(); }

  // 原子发布载荷，工作队列串行处理续期，仅在尚无请求或 clientId、data 变化时用快照重建请求。
  void setClientSessionPayload(ClientSessionPayload payload) { client_->setClientSessionPayload(std::move(payload)); }

  // 续期应答带配置时才读取此回调，与同一实例处理服务心跳的配置回调分开保存。
  void setConfigListener(ConfigListener listener) final { client_->setClientConfigListener(std::move(listener)); }
};
}  // namespace hf3fs::client
