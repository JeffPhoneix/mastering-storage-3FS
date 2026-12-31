#pragma once

#include <memory>

#include "GcWorkerConfig.h"
#include "GcWorkerOperator.h"
#include "client/mgmtd/MgmtdClientForServer.h"
#include "client/storage/StorageClient.h"
#include "common/logging/LogConfig.h"
#include "common/net/Client.h"
#include "common/net/Server.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/ConfigBase.h"
#include "core/app/ServerAppConfig.h"
#include "core/app/ServerLauncher.h"
#include "core/app/ServerLauncherConfig.h"
#include "core/app/ServerMgmtdClientFetcher.h"
#include "core/new_service/NewCoreService.h"

namespace hf3fs::gc_worker::server {

// 连接网络服务生命周期、管理端路由和回收任务，统一持有扫描所需的客户端。
class GcWorkerServer : public net::Server {
 public:
  // 两阶段应用以此名称初始化日志等公共组件。
  static constexpr auto kName = "GcWorker";
  // 启动器以 GC_WORKER 身份加载节点信息，扫描时另按主机名查找 STORAGE 节点。
  static constexpr auto kNodeType = flat::NodeType::GC_WORKER;

  // 在通用应用配置上提供回收进程的默认日志设置。
  struct CommonConfig : public ApplicationBase::Config {
    // 配置加载前先建立默认分类和输出通道。
    CommonConfig() {
      using logging::LogConfig;
      // 同时启用根分类和独立的事件分类。
      log().set_categories({LogConfig::makeRootCategoryConfig(), LogConfig::makeEventCategoryConfig()});
      // 将普通、错误、致命和事件输出分别交给对应处理器。
      log().set_handlers({LogConfig::makeNormalHandlerConfig(),
                          LogConfig::makeErrHandlerConfig(),
                          LogConfig::makeFatalHandlerConfig(),
                          LogConfig::makeEventHandlerConfig()});
    }
  };

  // 使用服务端通用配置加载节点身份。
  using AppConfig = core::ServerAppConfig;
  // 启动阶段的管理连接用于取得运行所需的信息。
  struct LauncherConfig : public core::ServerLauncherConfig {
    // 启动器使用服务端管理客户端的默认参数。
    LauncherConfig() { mgmtd_client() = hf3fs::client::MgmtdClientForServer::Config{}; }
  };
  // 由管理端配置获取器为两阶段启动提供远端配置。
  using RemoteConfigFetcher = core::launcher::ServerMgmtdClientFetcher;
  // 将通用启动流程绑定到本服务的配置类型和启动钩子。
  using Launcher = core::ServerLauncher<GcWorkerServer>;

  // 区分网络监听配置和扫描业务配置。
  struct Config : public ConfigBase<Config> {
    // 两个服务组按服务名分别接收回收查询和核心管理请求。
    CONFIG_OBJ(base, net::Server::Config, [](net::Server::Config &c) {
      // 为业务和管理入口各分配一组监听设置。
      c.set_groups_length(2);
      // 管理命令通过回收服务地址访问默认端口 8030。
      c.groups(0).listener().set_listen_port(8030);
      // 名称必须匹配严格注册的回收协议服务。
      c.groups(0).set_services({"GcWorkerSerde"});

      // 核心管理接口显式使用 TCP。
      c.groups(1).set_network_type(net::Address::TCP);
      // 核心服务的配置管理请求默认经端口 9030 进入。
      c.groups(1).listener().set_listen_port(9030);
      // 管理组独立使用线程池，隔离业务组的调度负载。
      c.groups(1).set_use_independent_thread_pool(true);
      // 把核心配置管理调用路由到第二组。
      c.groups(1).set_services({"Core"});
    });
    // 运行期管理客户端持续维护节点和路由状态。
    CONFIG_OBJ(service, GcWorkerConfig, [](GcWorkerConfig &c) {
      // 自动刷新使后续扫描可以读取更新后的目标归属。
      c.mgmtd_client().set_enable_auto_refresh(true);
      // 自动心跳携带本节点身份及配置状态。
      c.mgmtd_client().set_enable_auto_heartbeat(true);
      // 回收进程按服务节点运行，默认关闭客户端会话自动续期。
      c.mgmtd_client().set_enable_auto_extend_client_session(false);
    });
  };

  // 引用应用持有的配置，供启动钩子创建各个客户端。
  GcWorkerServer(const Config &config);
  // 析构时释放成员，正常停止流程由网络框架调用以下钩子。
  ~GcWorkerServer() override;

  // 在监听组启动前准备客户端、后台扫描和协议服务。
  Result<Void> beforeStart() final;
  // 在网络组停止前等待回收任务退出。
  Result<Void> beforeStop() final;
  // 在网络组退出后按依赖顺序关闭出站客户端。
  Result<Void> afterStop() final;

  // 扫描和同步盘刷新通过此共享引用读取管理端路由。
  std::shared_ptr<::hf3fs::client::MgmtdClient> getMgmtdClient() { return mgmtdClient_; }
  // 返回空间查询和对象访问共用的管理客户端适配器。
  std::shared_ptr<::hf3fs::client::MgmtdClientForServer> getMgmtdClientForServer() { return mgmtdClientForServer_; }
  // 定位器借此向同机存储节点请求磁盘容量。
  std::shared_ptr<storage::client::StorageClient> getStorageClient() { return storageClient_; }
  // 扫描器通过此客户端读取生效表配置、列举和条件删除对象。
  std::shared_ptr<kvcache::KvCacheClient> getKvCacheClient() { return kvCacheClient_; }

 private:
  // 配置归应用所有，后台任务也会读取其中的热更新项。
  const Config &config_;

  // 独占管理端桩使用的网络客户端，最后停止其线程。
  std::unique_ptr<net::Client> backgroundClient_;
  // 维护路由缓存、节点心跳以及配置更新回调。
  std::shared_ptr<::hf3fs::client::MgmtdClient> mgmtdClient_;
  // 包装同一个管理客户端，供两个数据访问客户端共用。
  std::shared_ptr<::hf3fs::client::MgmtdClientForServer> mgmtdClientForServer_;
  // 独立的空间查询客户端由服务器负责停止。
  std::shared_ptr<storage::client::StorageClient> storageClient_;  // for spaceInfo queries
  // 负责对象操作，停止时还要注销配置回调。
  std::shared_ptr<kvcache::KvCacheClient> kvCacheClient_;          // for blob listing and removal
  // 保留核心服务的强引用，管理端回调只捕获弱引用。
  std::shared_ptr<core::NewCoreService> coreService_;

  // 独占后台任务和查询状态，协议包装器仅借用该对象。
  std::unique_ptr<GcWorkerOperator> operator_;
};

}  // namespace hf3fs::gc_worker::server
