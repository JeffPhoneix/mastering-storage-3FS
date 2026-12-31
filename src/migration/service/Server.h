#pragma once

#include <memory>

#include "client/mgmtd/MgmtdClientForClient.h"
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

namespace hf3fs::migration::server {

// 对外承载迁移和 Core 两组 RPC，对管理端则以客户端身份维护会话。
class MigrationServer : public net::Server {
 public:
  // 单阶段应用用此名称生成日志配置，迁移 RPC 的注册名另由协议指定。
  static constexpr auto kName = "Migration";
  // 声明进程的节点角色，启动时构造会话载荷也显式指定 CLIENT。
  static constexpr auto kNodeType = flat::NodeType::CLIENT;

  // 这里定义服务自己的公共配置，当前入口的 OnePhaseApplication 使用其模板内部的 CommonConfig。
  struct CommonConfig : public ApplicationBase::Config {
    // 为直接构造此配置的调用方预设日志分类和输出方式。
    CommonConfig() {
      using logging::LogConfig;
      // 将事件日志与根类别分开，允许事件使用专用输出。
      log().set_categories({LogConfig::makeRootCategoryConfig(), LogConfig::makeEventCategoryConfig()});
      // 为普通、错误、致命和事件日志分别配置处理器。
      log().set_handlers({LogConfig::makeNormalHandlerConfig(),
                          LogConfig::makeErrHandlerConfig(),
                          LogConfig::makeFatalHandlerConfig(),
                          LogConfig::makeEventHandlerConfig()});
    }
  };

  // 应用配置的 server 子树同时提供入站监听参数和访问集群所需的客户端参数。
  struct Config : public ConfigBase<Config> {
    // 基类按这里的组配置建立监听器，再按服务名把实现分配给对应组。
    CONFIG_OBJ(base, net::Server::Config, [](net::Server::Config &c) {
      // 先分配两个组，后续分别按下标设置迁移和管理入口。
      c.set_groups_length(2);
      // 第 0 组沿用服务组默认的 RDMA 传输，默认监听 8000 端口。
      c.groups(0).listener().set_listen_port(8000);
      // 名称须匹配协议，启动时严格注册迁移服务会拒绝所有组均未声明该名称的配置。
      c.groups(0).set_services({"MigrationSerde"});

      // 第 1 组通过 TCP 提供配置查询、热更新和停机等管理接口。
      c.groups(1).set_network_type(net::Address::TCP);
      // 管理请求默认经 9000 端口进入。
      c.groups(1).listener().set_listen_port(9000);
      // 让基类为该组选用独立线程池，避免与默认迁移组共用处理线程。
      c.groups(1).set_use_independent_thread_pool(true);
      // 用 CoreServiceBase 声明的协议名匹配管理服务。
      c.groups(1).set_services({"Core"});
    });
    // 配置出站 RPC 的网络工作线程和供后台协程使用的执行器。
    CONFIG_OBJ(background_client, net::Client::Config);
    // 客户端角色默认自动刷新路由和续期会话，关闭服务节点的自动心跳。
    CONFIG_OBJ(mgmtd_client, ::hf3fs::client::MgmtdClientForClient::Config);
    // 存储工厂按这里的实现类型选择并启动相应客户端。
    CONFIG_OBJ(storage_client, storage::client::StorageClient::Config);
  };

  // 构造时借用应用配置，调用方须使其在服务存活期间持续有效。
  MigrationServer(const Config &config);
  // 正常停服由应用先调用 stopAndJoin，派生类析构时只记录销毁事件。
  ~MigrationServer() override;

  // 各监听组启动前注册服务并准备客户端，返回错误会中止 Server::start。
  Result<Void> beforeStart() final;

  // 各组停止后收回管理客户端及其依赖的后台网络资源。
  Result<Void> afterStop() final;

 private:
  // 引用单阶段应用持有的 server 配置，启动钩子从中取得三个客户端的配置。
  const Config &config_;
  // 每个服务实例生成一次，管理会话和存储客户端共用这一身份。
  const ClientId clientId_;

  // 独占出站网络客户端，管理端存根和后台任务仍在使用它时不能销毁。
  std::unique_ptr<net::Client> backgroundClient_;
  // 保存已启动的客户端会话接口，Core 鉴权另持有底层管理客户端的共享引用。
  std::shared_ptr<::hf3fs::client::IMgmtdClientForClient> mgmtdClient_;
};

}  // namespace hf3fs::migration::server
