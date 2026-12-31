#pragma once

#include "LauncherUtils.h"
#include "client/mgmtd/MgmtdClient.h"
#include "common/net/Client.h"

namespace hf3fs::core::launcher {
// 普通服务和 FUSE 各自在启动期按需创建客户端，查标签和取模板共用同一实例。
struct MgmtdClientFetcher {
  // 接管集群名并借用两份配置，调用者须让配置存活到客户端销毁。
  MgmtdClientFetcher(String clusterId,
                     const net::Client::Config &clientCfg,
                     const client::MgmtdClient::Config &mgmtdClientCfg);

  // 允许不同启动配置类型按相同的三个访问接口构造获取器。
  template <typename ConfigT>
  MgmtdClientFetcher(const ConfigT &cfg)
      // 从同一份启动配置取得请求所属集群、网络参数和管理服务参数。
      : MgmtdClientFetcher(cfg.cluster_id(), cfg.client(), cfg.mgmtd_client()) {}

  // 启动器释放获取器时先收尾管理请求，再停止其依赖的网络线程。
  virtual ~MgmtdClientFetcher() { stopClient(); }

  // 以版本零查询指定类型的最新模板，成功但无更新时返回空正文，查询错误原样传回。
  Result<flat::ConfigInfo> loadConfigTemplate(flat::NodeType nodeType);
  // 由启动线程串行调用，成功表示首次刷新调用已通过，使用路由前仍须检查快照内容。
  Result<Void> ensureClientInited();
  // 显式停止已配对的客户端，仅创建网络层时由成员析构负责回收。
  void stopClient();

  // 在原对象上补充渲染所需的标签，服务按节点号查询，FUSE 按物理机名查询。
  virtual Result<Void> completeAppInfo(flat::AppInfo &appInfo) = 0;

  // 保留集群名副本，创建管理客户端时用它标识请求所属集群。
  const String clusterId_;
  // 借用网络配置，网络客户端的配置回调也依赖其存活。
  const net::Client::Config &clientCfg_;
  // 借用管理端地址和重试配置，首次路由刷新失败后可用于重建客户端。
  const client::MgmtdClient::Config &mgmtdClientCfg_;
  // 独占网络层，其执行器和请求上下文必须比管理客户端活得更久。
  std::unique_ptr<net::Client> client_;
  // 仅在启动及首次刷新成功后持有管理客户端，后续标签和配置查询共享该实例。
  std::shared_ptr<client::MgmtdClient> mgmtdClient_;
};
}  // namespace hf3fs::core::launcher
