#pragma once

#include <folly/CancellationToken.h>

#include "client/mgmtd/IMgmtdClientForServer.h"
#include "client/mgmtd/MgmtdClientForServer.h"
#include "common/logging/LogConfig.h"
#include "common/net/Server.h"
#include "core/app/ServerAppConfig.h"
#include "core/app/ServerLauncher.h"
#include "core/app/ServerLauncherConfig.h"
#include "core/app/ServerMgmtdClientFetcher.h"
#include "storage/service/Components.h"
#include "storage/service/ReliableForwarding.h"
#include "storage/service/ReliableUpdate.h"
#include "storage/service/StorageOperator.h"

namespace hf3fs::test {
// 前置声明可访问服务私有组件的测试辅助类型，生产头文件无需引入其实现。
struct StorageServerHelper;
}

namespace hf3fs::storage {

// 把存储组件的装配和收尾接入网络服务的四个生命周期钩子。
class StorageServer : public net::Server {
 public:
  // 向通用应用框架提供存储服务的名称。
  static constexpr auto kName = "Storage";
  // 启动器按存储节点类型向管理端请求配置模板。
  static constexpr auto kNodeType = flat::NodeType::STORAGE;

  // 使用通用服务进程的应用配置读取节点标识等启动参数。
  using AppConfig = core::ServerAppConfig;
  // 在引导阶段为获取远端配置提供管理客户端参数。
  struct LauncherConfig : public core::ServerLauncherConfig {
    // 用服务端管理客户端的配置默认值初始化启动器对应子项。
    LauncherConfig() { mgmtd_client() = hf3fs::client::MgmtdClientForServer::Config{}; }
  };
  // 由管理端获取器补全节点信息并读取配置模板。
  using RemoteConfigFetcher = core::launcher::ServerMgmtdClientFetcher;
  // 将当前服务类型绑定到两阶段应用使用的通用启动器。
  using Launcher = core::ServerLauncher<StorageServer>;

  // 为应用级日志设置默认类别和重要事件处理器。
  struct CommonConfig : public ApplicationBase::Config {
    // 在加载外部配置前建立普通日志与事件日志的默认分流。
    CommonConfig() {
      using logging::LogConfig;
      // 允许存储重要事件进入日志系统。
      log().set_enable_important_events(true);
      // 从公共根类别配置继承默认日志级别等设置。
      auto rootCategory = LogConfig::makeRootCategoryConfig();
      // 让根类别的致命日志既能写入日志文件又能触发事件回调。
      rootCategory.set_handlers({"normal", "err", "fatal", "fatal_event"});
      // 单独注册事件类别以承接结构化事件。
      log().set_categories({std::move(rootCategory), LogConfig::makeEventCategoryConfig()});
      // 为类别引用的处理器名称配置实际输出方式。
      log().set_handlers({LogConfig::makeNormalHandlerConfig(),
                          LogConfig::makeErrHandlerConfig(),
                          LogConfig::makeFatalHandlerConfig(),
                          LogConfig::makeFatalEventHandlerConfig(),
                          LogConfig::makeEventHandlerConfig()});
    }
  };
  // 服务运行期配置由组件集合定义，包含网络基类所需的子配置。
  using Config = Components::Config;
  // 构造时借用配置，调用方需保证配置在服务使用期间有效。
  StorageServer(const Components::Config &config);
  // 在派生类成员销毁前执行停机钩子。
  ~StorageServer() override;

  // set up storage server.
  // 在各组开始接收请求前完成服务注册、协程池选择和初始路由装载。
  Result<Void> beforeStart() final;

  // after server start.
  // 所有服务组启动后为当前线程设置带节点号的名称。
  Result<Void> afterStart() final;

  // before server stop.
  // 各组停机前先关闭按 UID 排队的准入，通知在途操作收尾并尝试上报离线。
  Result<Void> beforeStop() final;

  // tear down storage server.
  // 各组停止后借助仍存活的处理线程池回收组件资源。
  Result<Void> afterStop() final;

  // 存储启动器调用这个单参数入口，运行期客户端由组件另行创建。
  using net::Server::start;
  // 注入时网络客户端应已启动，管理客户端仍由组件调用 start 并在停机时停止。
  hf3fs::Result<Void> start(const flat::AppInfo &info,
                            std::unique_ptr<::hf3fs::net::Client> client,
                            std::shared_ptr<::hf3fs::client::IMgmtdClientForServer> mgmtdClient);

 private:
  // 允许测试辅助类型检查内部组件状态。
  friend struct test::StorageServerHelper;
  // 记录服务对象构造和析构边界，便于对照组件的存活期。
  ConstructLog<"storage::StorageServer"> constructLog_;
  // 服务持有整套组件，注册到网络层的存储处理器借用其中的操作器。
  Components components_;
};

}  // namespace hf3fs::storage
