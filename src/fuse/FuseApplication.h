#pragma once

#ifdef ENABLE_FUSE_APPLICATION

#include "FuseAppConfig.h"
#include "FuseConfig.h"
#include "FuseConfigFetcher.h"
#include "FuseLauncherConfig.h"
#include "common/app/ApplicationBase.h"
#include "core/app/ServerLauncher.h"

namespace hf3fs::fuse {
// 将挂载进程接入通用应用框架，以 libfuse 会话替代基类的等待循环。
class FuseApplication : public ApplicationBase {
 public:
  // 公共组件初始化和日志配置回调都使用这个应用名。
  static constexpr auto kName = "Fuse";
  // 启动器按 FUSE 节点类型向管理服务索取配置模板。
  static constexpr auto kNodeType = flat::NodeType::FUSE;

  // 应用配置为启动器提供节点身份，当前挂载客户端的节点号固定为零。
  using AppConfig = FuseAppConfig;
  // 启动配置包含集群、挂载路径、令牌文件及建立管理连接所需的参数。
  using LauncherConfig = FuseLauncherConfig;
  // 配置获取器按物理主机名补全标签，供配置模板渲染使用。
  using RemoteConfigFetcher = FuseConfigFetcher;
  // 启动器从本类取得上述类型，负责运行配置生效前的引导阶段。
  using Launcher = core::ServerLauncher<FuseApplication>;

  // 挂载期间由客户端持续引用这份运行配置。
  using Config = FuseConfig;

  // 构造时分配启动状态，实际连接在框架调用初始化钩子时建立。
  FuseApplication();
  // 在实现类型完整的地方析构，连同配置回调守卫一起释放。
  ~FuseApplication();

 private:
  // 解析启动和运行配置的命令行覆盖项，失败交给基类终止启动。
  Result<Void> parseFlags(int *argc, char ***argv) final;

  // 成功后基类置位 initialized_，此时客户端和请求池已就绪，尚未向内核挂载。
  Result<Void> initApplication() final;

  // 基类在主循环返回后调用此钩子收回客户端和公共资源。
  void stop() final;

  // 将挂载或会话的退出状态交回应用框架。
  int mainLoop() final;

  // 提供可原地更新的运行配置，所有权留在应用内。
  config::IConfig *getConfig() final;

  // 为配置渲染提供与本次启动对应的集群及主机标签。
  const flat::AppInfo *info() const final;

  // 仅在使用远端模板时允许管理客户端推送，基类的局部热更新入口不检查此开关。
  bool configPushable() const final;

  // 配置管理器成功应用更新后才触发此钩子。
  void onConfigUpdated() final;

 private:
  // 当前入口在 Impl::initFuseClients 中初始化客户端，未调用 initServer。
  Result<Void> initServer();

  // 挂载由 mainLoop 驱动，当前入口未调用 startServer。
  Result<Void> startServer();

  // 将启动期对象和跨越整个会话的状态集中在实现类型中。
  struct Impl;
  // 应用独占实现对象，使配置在主循环返回及客户端停机期间仍然有效。
  std::unique_ptr<Impl> impl_;
};
}  // namespace hf3fs::fuse

#endif
