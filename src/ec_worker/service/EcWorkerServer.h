#pragma once

#include <memory>

#include "EcWorkerConfig.h"
#include "EcWorkerOperator.h"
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

namespace hf3fs::ec_worker::server {

// 两阶段应用创建此服务器，由网络框架在服务组启停前后调用钩子管理后台纠删任务。
class EcWorkerServer : public net::Server {
 public:
  // 公共组件初始化和日志配置更新使用此进程名。
  static constexpr auto kName = "EcWorker";
  // 启动器按该节点类型向管理服务请求纠删节点的配置模板。
  static constexpr auto kNodeType = flat::NodeType::EC_WORKER;

  // 在应用公共配置上补齐纠删进程的默认日志分类与输出。
  struct CommonConfig : public ApplicationBase::Config {
    // 构造公共配置时先提供默认日志设置，供应用加载配置时使用。
    CommonConfig() {
      using logging::LogConfig;
      // 同时注册根分类和事件分类，使事件日志可单独分流。
      log().set_categories({LogConfig::makeRootCategoryConfig(), LogConfig::makeEventCategoryConfig()});
      // 为常规、错误、致命和事件日志分别配置输出处理器。
      log().set_handlers({LogConfig::makeNormalHandlerConfig(),
                          LogConfig::makeErrHandlerConfig(),
                          LogConfig::makeFatalHandlerConfig(),
                          LogConfig::makeEventHandlerConfig()});
    }
  };

  // 启动器从应用配置中取得节点编号以构造 AppInfo。
  using AppConfig = core::ServerAppConfig;
  // 第一阶段使用独立的启动配置，运行期客户端随后按 service 子树创建。
  struct LauncherConfig : public core::ServerLauncherConfig {
    // 将启动器中的通用管理客户端配置初始化为服务端默认值。
    LauncherConfig() { mgmtd_client() = hf3fs::client::MgmtdClientForServer::Config{}; }
  };
  // 启动时通过管理端补齐节点信息，只有未指定配置文件且未选用本地默认配置时才向它取模板。
  using RemoteConfigFetcher = core::launcher::ServerMgmtdClientFetcher;
  // 将本节点类型、配置获取器和实际服务器绑定到通用启动流程。
  using Launcher = core::ServerLauncher<EcWorkerServer>;

  // 两阶段应用持有的服务器配置，分别描述入站服务组和后台业务依赖。
  struct Config : public ConfigBase<Config> {
    // 网络基类按此配置创建服务组并为每组选择线程池。
    CONFIG_OBJ(base, net::Server::Config, [](net::Server::Config &c) {
      // 默认将纠删接口和通用管理接口分到两个监听组。
      c.set_groups_length(2);
      // 索引为 0 的组沿用服务组默认的 RDMA 网络，在 8020 端口监听。
      c.groups(0).listener().set_listen_port(8020);
      // 严格注册按此名称查找纠删服务所属组。
      c.groups(0).set_services({"EcWorkerSerde"});

      // 索引为 1 的组显式选择 TCP 承载 Core 管理请求。
      c.groups(1).set_network_type(net::Address::TCP);
      // 为管理接口单独分配默认监听端口 9020。
      c.groups(1).listener().set_listen_port(9020);
      // 让 Core 请求使用独立线程池，与纠删接口分开调度。
      c.groups(1).set_use_independent_thread_pool(true);
      // 注册 NewCoreService 时按 Core 名称匹配此组。
      c.groups(1).set_services({"Core"});
    });
    // 为运行期客户端设置服务节点所需的后台任务开关。
    CONFIG_OBJ(service, EcWorkerConfig, [](EcWorkerConfig &c) {
      // 允许客户端周期更新扫描和重建所依赖的路由快照。
      c.mgmtd_client().set_enable_auto_refresh(true);
      // 允许自动上报节点心跳并接收管理端返回的配置。
      c.mgmtd_client().set_enable_auto_heartbeat(true);
      // 该进程以服务器身份发送心跳，默认关闭客户端会话续期。
      c.mgmtd_client().set_enable_auto_extend_client_session(false);
    });
  };

  // 借用应用持有的配置，客户端和操作器延迟到 beforeStart 创建。
  EcWorkerServer(const Config &config);
  // 正常退出由应用先调用 stopAndJoin，再销毁服务器对象。
  ~EcWorkerServer() override;

  // 服务组已完成 setup，先刷新路由并启动后台任务，再注册 RPC，返回成功后各组才开始接收请求。
  Result<Void> beforeStart() final;
  // 正常停机时操作器已构造，服务组尚未停止，借处理线程池等待后台任务退出。
  Result<Void> beforeStop() final;
  // 各组停止后按依赖顺序关闭存储、管理和出站网络客户端。
  Result<Void> afterStop() final;

  // 供操作器读取路由及协调器调用管理接口，返回共享引用。
  std::shared_ptr<::hf3fs::client::MgmtdClient> getMgmtdClient() { return mgmtdClient_; }
  // 向需要服务端接口的调用者提供同一管理客户端的适配器。
  std::shared_ptr<::hf3fs::client::MgmtdClientForServer> getMgmtdClientForServer() { return mgmtdClientForServer_; }
  // 供后台任务共享创建并启动好的存储客户端。
  std::shared_ptr<storage::client::StorageClient> getStorageClient() { return storageClient_; }

 private:
  // 引用两阶段应用的服务器配置，运行期间各组件可读取热更新项。
  const Config &config_;

  // 独占管理 RPC 使用的出站网络资源，需保留到管理客户端停止后。
  std::unique_ptr<net::Client> backgroundClient_;
  // 持有运行期路由和心跳状态，服务端适配器也持有该客户端。
  std::shared_ptr<::hf3fs::client::MgmtdClient> mgmtdClient_;
  // 为存储客户端提供管理接口，其生命周期覆盖存储客户端的使用期。
  std::shared_ptr<::hf3fs::client::MgmtdClientForServer> mgmtdClientForServer_;
  // 为转换、回收、校验和重建提供存储操作，停机时先停止使用它的任务。
  std::shared_ptr<storage::client::StorageClient> storageClient_;
  // 与服务组共享 Core 实例，管理客户端的配置回调只保留弱引用。
  std::shared_ptr<core::NewCoreService> coreService_;

  // 独占后台任务入口，停机钩子等待其停止协程完成后释放。
  [[maybe_unused]] std::unique_ptr<EcWorkerOperator> operator_;
};

}  // namespace hf3fs::ec_worker::server
