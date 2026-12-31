#pragma once

#include <fmt/format.h>

#include "Utils.h"
#include "common/app/ApplicationBase.h"
#include "common/utils/LogCommands.h"

// 显式服务文件优先于默认值和远端模板。
DECLARE_string(cfg);
// 在启动器初始化前导出服务默认值。
DECLARE_bool(dump_default_cfg);
// 在模板渲染与覆盖完成后导出实际配置。
DECLARE_bool(dump_cfg);
// 即使未指定文件也能选择本地默认值并关闭推送。
DECLARE_bool(use_local_cfg);
// 测试环境跳过公共组件启动及日志回调注册。
DECLARE_bool(in_unittest_env);

namespace hf3fs {
// 存储、元数据等服务通过模板参数提供各自的启动器与配置。
template <typename Server>
// 先取得节点信息和配置，再把已准备好的服务交给启动器启动。
class TwoPhaseApplication : public ApplicationBase {
  // 启动器封装节点信息补全、模板获取及服务特有的资源交接。
  using Launcher = typename Server::Launcher;
  // 服务专属配置在公共配置之外单独传给服务器。
  using ServerConfig = typename Server::Config;

 public:
  // 构造时即创建启动器，以便在 Folly 初始化前解析启动参数。
  TwoPhaseApplication()
      // 启动期间由应用独占，正常启动结束即可释放。
      : launcher_(std::make_unique<Launcher>()) {}

  // 静态配置接口借用本实例保存的节点信息进行模板渲染。
  const flat::AppInfo *info() const final { return &appInfo_; }

 private:
  // 将公共设置与具体服务设置合成一个可整体更新的运行配置。
  struct Config : public ConfigBase<Config> {
    // 允许服务扩展基础日志、监控和内存设置。
    CONFIG_OBJ(common, typename Server::CommonConfig);
    // 具体服务的构造函数只接收此节。
    CONFIG_OBJ(server, ServerConfig);
  };

  // 按启动阶段拆分命令行选项，先处理获取配置所需的参数。
  Result<Void> parseFlags(int *argc, char ***argv) final {
    // 常规启动器取走节点和引导配置选项，失败直接返回给基类。
    RETURN_ON_ERROR(launcher_->parseFlags(argc, argv));

    // 剩余的服务配置覆盖统一使用此键前缀。
    static constexpr std::string_view dynamicConfigPrefix = "--config.";
    // 保存运行配置覆盖，等模板和环境变量处理完再应用。
    return ApplicationBase::parseFlags(dynamicConfigPrefix, argc, argv, configFlags_);
  }

  // 先完成引导和配置合并，再初始化公共组件与具体服务器。
  Result<Void> initApplication() final {
    // 只要默认值时尚未初始化启动器，无需访问管理服务。
    if (FLAGS_dump_default_cfg) {
      fmt::print("{}\n", config_.toString());
      // 输出配置初值后直接退出进程。
      exit(0);
    }

    // 常规启动器加载节点和引导配置，启动 IB 并创建配置获取器。
    auto firstInitRes = launcher_->init();
    // 引导失败直接终止，后面的加载重试不涵盖此步骤。
    XLOGF_IF(FATAL, !firstInitRes, "Failed to init launcher: {}", firstInitRes.error());

    // 即使选用本地模板也先取得节点信息，供模板读取节点属性。
    app_detail::loadAppInfo([this] { return launcher_->loadAppInfo(); }, appInfo_);
    // 存储服务据此选择绑定当前应用的 NewCoreService，启动后还会核对该指针。
    appInfo_.app = this;
    // 仅在配置来源选中远端时调用取模板回调，再渲染并覆盖配置。
    app_detail::initConfig(config_, configFlags_, appInfo_, [this] { return launcher_->loadConfigTemplate(); });
    // 导出实际值时启动器已持有资源，但服务器还未构造。
    if (FLAGS_dump_cfg) {
      // The launcher is live: leave through run() and main instead of exit(),
      // so that it and what main owns, like the FDB network, are released.
      // 输出已叠加环境和命令行覆盖的配置。
      fmt::print("{}\n", config_.toString());
      // 提前置位停止标志，默认循环首次检查谓词即可退出。
      stop_app();
      // 让 run 执行正常清理并返回 main，保留外层资源的析构顺序。
      return Void{};
    }
    XLOGF(INFO, "Server config inited");

    // 非测试入口才接管公共日志和监控初始化。
    if (!FLAGS_in_unittest_env) {
      // 使用节点编号标识监控实例，以具体服务名配置日志。
      app_detail::initCommonComponents(config_.common(), Server::kName, appInfo_.nodeId);
      // 保存注册凭据，使后续日志节更新能重新应用日志规则。
      onLogConfigUpdated_ = app_detail::makeLogConfigUpdateCallback(config_.common().log(), Server::kName);
    }
    // 内存配置回调独立注册，以主机名区分采样输出。
    onMemConfigUpdated_ = app_detail::makeMemConfigUpdateCallback(config_.common().memory(), appInfo_.hostname);

    XLOGF(INFO, "Full Config:\n{}", config_.toString());
    // 根据前缀选择是否保存启动快照，写入报错不会阻止创建服务器。
    app_detail::persistConfig(config_);

    XLOGF(INFO, "Start to init server");
    // 按最终配置构造服务器并逐组准备监听器。
    auto initRes = initServer();
    // 准备失败按致命错误处理，不进入启动阶段。
    XLOGF_IF(FATAL, !initRes, "Init server failed: {}", initRes.error());
    XLOGF(INFO, "Init server finished");

    XLOGF(INFO, "Start to start server");
    // 启动器此时仍存活，可把引导期间获得的资源交给服务器。
    auto startRes = startServer();
    // 启动阶段返回失败时不允许进入主循环。
    XLOGF_IF(FATAL, !startRes, "Start server failed: {}", startRes.error());
    XLOGF(INFO, "Start server finished");

    // 服务已接管所需资源，释放仅供启动期使用的对象。
    launcher_.reset();

    // 通知基类初始化完成，随后进入默认主循环。
    return Void{};
  }

  // 同时覆盖正常停服和仅导出配置后退出两条清理路径。
  void stop() final {
    XLOGF(INFO, "Stop TwoPhaseApplication...");
    // 提前导出时启动器仍存在，正常启动已将其释放。
    if (launcher_) {
      // 在关闭进程公共组件前释放尚存的引导资源。
      launcher_.reset();
    }
    // 服务器可为空，存在时先等待服务组和线程池收尾。
    stopAndJoin(server_.get());
    // 等待结束后销毁服务器，成员配置此时仍有效。
    server_.reset();
    XLOGF(INFO, "Stop TwoPhaseApplication finished");
  }

  // 向管理接口提供包含公共节和服务节的运行配置。
  config::IConfig *getConfig() final { return &config_; }

  // 仅远端模板模式接受推送，指定文件或选择本地默认值都会拒绝。
  bool configPushable() const final { return FLAGS_cfg.empty() && !FLAGS_use_local_cfg; }

  // 成功更新后按需保存完整快照，调用方不接收文件写入状态。
  void onConfigUpdated() final { app_detail::persistConfig(config_); }

 private:
  // 构造并准备服务组，暂不启动处理器和监听循环。
  Result<Void> initServer() {
    // 应用独占服务器，服务配置的生存期覆盖服务器。
    server_ = std::make_unique<Server>(config_.server());
    // 任一服务组准备监听器失败就将错误传回初始化入口。
    RETURN_ON_ERROR(server_->setup());
    XLOGF(INFO, "{}", server_->describe());
    // 此时已能描述监听地址，仍需下一阶段启动服务。
    return Void{};
  }

  // 通过启动器执行服务专属启动，再同步服务器补全的节点信息。
  Result<Void> startServer() {
    // 普通路径调用服务器启动，管理服务还可在此接收引导阶段的 KV 引擎。
    auto startResult = launcher_->startServer(*server_, appInfo_);
    // 只有启动成功才允许读取服务器最终保存的节点信息。
    XLOGF_IF(FATAL, !startResult, "Start server failed: {}", startResult.error());
    // 取回含服务组地址的节点信息，供后续配置渲染等操作使用。
    appInfo_ = server_->appInfo();
    // 若应用指针在交接中丢失或被替换，立即终止启动。
    XLOGF_IF(FATAL, appInfo_.app != this, "invalid appInfo.app ptr! {} != {}", fmt::ptr(appInfo_.app), fmt::ptr(this));
    // 节点信息校验通过后上层才能释放启动器。
    return Void{};
  }

  // 保存最后一层命令行覆盖，远端推送时不会在此重放。
  ConfigFlags configFlags_;

  // 运行配置先于回调凭据构造，因而晚于它们析构。
  Config config_;
  // 起初由启动器填充，启动成功后以服务器保存的内容更新。
  flat::AppInfo appInfo_;
  // 引导资源的所有者，启动完成或提前退出时释放。
  std::unique_ptr<Launcher> launcher_;
  // 导出配置路径上保持为空，正常停服时等待结束再释放。
  std::unique_ptr<Server> server_;
  // 持有日志回调的注册凭据，析构时从配置节注销。
  std::unique_ptr<ConfigCallbackGuard> onLogConfigUpdated_;
  // 内存回调同样随凭据析构而注销，避免配置销毁后继续引用。
  std::unique_ptr<ConfigCallbackGuard> onMemConfigUpdated_;
};
}  // namespace hf3fs
