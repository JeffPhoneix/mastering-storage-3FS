#pragma once

#include <fmt/format.h>
#include <iostream>

#include "AppInfo.h"
#include "ApplicationBase.h"
#include "Utils.h"
#include "common/logging/LogInit.h"
#include "common/net/Server.h"
#include "common/net/ib/IBDevice.h"
#include "common/utils/LogCommands.h"
#include "common/utils/SysResource.h"

// 节点身份配置路径，与服务配置文件分开读取。
DECLARE_string(app_cfg);
// 优先导出节点默认值，跳过后续文件加载。
DECLARE_bool(dump_default_app_cfg);

// 公共组件和具体服务共用此配置路径。
DECLARE_string(cfg);
// 加载文件及对应覆盖后打印当前服务配置。
DECLARE_bool(dump_cfg);
// 加载前导出服务默认配置，不初始化网络设备。
DECLARE_bool(dump_default_cfg);

namespace hf3fs {
// 迁移服务等直接从本地配置构造服务器，无需额外的远端启动器。
template <class T>
  // 先在编译期检查模板所需的配置类型和名称表达式。
  requires requires {
    // 具体服务器提供嵌入服务配置节的类型。
    typename T::Config;
    // 名称必须能作为字符串视图使用，日志初始化也会用到它。
    std::string_view(T::kName);
  }
// 将本地配置、节点身份和网络服务器接入基类运行流程。
class OnePhaseApplication : public ApplicationBase {
 public:
  // 单阶段应用将集群信息和基础组件设置放在同一节。
  class CommonConfig : public ConfigBase<CommonConfig> {
    // 默认空集群标识，启动前写入节点信息。
    CONFIG_ITEM(cluster_id, "");
    // 结合服务名生成进程日志规则。
    CONFIG_OBJ(log, logging::LogConfig);
    // 启动监控时使用本节设置。
    CONFIG_OBJ(monitor, monitor::Monitor::Config);
    // 仅在未选择纯 TCP 时交给 IB 管理器。
    CONFIG_OBJ(ib_devices, net::IBDevice::Config);
  };

  // 运行配置由公共节与服务器专属节组合，供管理接口整体访问。
  class Config : public ConfigBase<Config> {
   public:
    // 服务启动前先用公共节初始化基础组件。
    CONFIG_OBJ(common, CommonConfig);
    // 仅把具体类型要求的配置传给服务器构造函数。
    CONFIG_OBJ(server, typename T::Config);
  };

  // 节点身份单独加载，不随运行配置一起导出或热更新。
  struct AppConfig : public ConfigBase<AppConfig> {
    // 零表示没有指定节点编号，是否可用由下一项决定。
    CONFIG_ITEM(node_id, 0);
    // 默认接受零编号，关闭此项后启动时强制检查。
    CONFIG_ITEM(allow_empty_node_id, true);
  };

  // 借用两组配置，调用方需让它们覆盖应用及服务器的使用期。
  OnePhaseApplication(AppConfig &appConfig, Config &config)
      // 节点配置引用供编号校验和组装身份使用。
      : appConfig_(appConfig),
        // 运行配置引用同时供组件和管理接口访问。
        config_(config) {}

  // 按服务器类型提供进程内共享实例，入口可在运行前设置网络模式。
  static OnePhaseApplication &instance() {
    // 先构造节点配置，保证其晚于应用析构。
    static AppConfig appConfig;
    // 运行配置同样拥有静态存储期，服务器可持续引用其子节。
    static Config config;
    // 首次调用时把两份长期存活的配置交给同一个应用。
    static OnePhaseApplication app(appConfig, config);
    // 后续调用复用应用和配置，不重置停止标志。
    return app;
  }

  // 分两次取走配置选项，剩余参数交回通用启动流程。
  Result<Void> parseFlags(int *argc, char ***argv) final {
    // 节点编号和允许空编号的选项使用独立前缀。
    static constexpr std::string_view appConfigPrefix = "--app_config.";
    // 公共组件及服务字段使用运行配置前缀。
    static constexpr std::string_view configPrefix = "--config.";

    // 先提取节点覆盖，缺值时不再解析服务选项。
    RETURN_ON_ERROR(ApplicationBase::parseFlags(appConfigPrefix, argc, argv, appConfigFlags_));
    // 从压紧后的参数数组中提取服务覆盖，错误交给 run。
    RETURN_ON_ERROR(ApplicationBase::parseFlags(configPrefix, argc, argv, configFlags_));
    // 两组值已保存，是否应用仍取决于各自文件路径。
    return Void{};
  }

  // 从本地文件建立节点身份和运行配置，再启动服务组。
  Result<Void> initApplication() final {
    // 同时请求两种默认值时，节点默认配置优先。
    if (FLAGS_dump_default_app_cfg) {
      fmt::print("{}\n", appConfig_.toString());
      // 打印后结束进程，不读取任一配置文件。
      exit(0);
    }
    // 服务默认值也在加载任何节点参数前导出。
    if (FLAGS_dump_default_cfg) {
      fmt::print("{}\n", config_.toString());
      // 此时尚未创建服务，无需走停服流程。
      exit(0);
    }

    // 未指定节点文件时连同该组命令行覆盖一起跳过。
    if (!FLAGS_app_cfg.empty()) {
      // 先渲染节点文件，再叠加节点参数，导出逻辑已在上方完成。
      app_detail::initConfigFromFile(appConfig_, FLAGS_app_cfg, false, appConfigFlags_);
    }
    // 只有显式禁止空编号且实际编号为零才终止启动。
    XLOGF_IF(FATAL, !appConfig_.allow_empty_node_id() && appConfig_.node_id() == 0, "node_id is not allowed to be 0");

    // 未指定服务文件时保留原配置，也不会单独应用服务参数。
    if (!FLAGS_cfg.empty()) {
      // 在同一运行配置上先应用文件，再应用服务参数。
      app_detail::initConfigFromFile(config_, FLAGS_cfg, false, configFlags_);
    }

    // 此时导出的是加载后的公共节和服务节。
    if (FLAGS_dump_cfg) {
      std::cout << config_.toString() << std::endl;
      // 打印后退出，不启动 IB、监控或服务。
      exit(0);
    }

    // init basic components
    // 纯 TCP 应用无须初始化 IB 设备。
    if (!onlyUseTcp()) {
      // 用本地公共配置选择和启动 IB 设备。
      auto ibResult = net::IBManager::start(config_.common().ib_devices());
      // 设备无法启动时直接终止，不自动切换传输方式。
      XLOGF_IF(FATAL, !ibResult, "Failed to start IBManager: {}", ibResult.error());
    }

    // 结合具体服务名称和日志节生成日志配置字符串。
    auto logConfigStr = logging::generateLogConfig(config_.common().log(), String(T::kName));
    XLOGF(INFO, "LogConfig: {}", logConfigStr);
    // 正式启用日志规则，失败由初始化函数终止进程。
    logging::initOrDie(logConfigStr);
    XLOGF(INFO, "{}", VersionInfo::full());
    XLOGF(INFO, "Full AppConfig:\n{}", config_.toString());
    XLOGF(INFO, "Full Config:\n{}", config_.toString());

    // 日志表达式求值时会访问网络等待器单例。
    XLOGF(INFO, "Init waiter singleton {}", fmt::ptr(&net::Waiter::instance()));

    // 在创建服务器前启动监控，此路径未另传节点名称。
    auto monitorResult = monitor::Monitor::start(config_.common().monitor());
    // 判断依据是监控启动结果，失败时不会创建服务器。
    XLOGF_IF(FATAL, !monitorResult, "Parse config file from flags failed: {}", monitorResult.error());

    // init server and node info.
    // 应用独占具体服务器，服务器按服务节创建线程池和服务组。
    server_ = std::make_unique<T>(config_.server());
    // 逐组准备监听器，使后面组装节点信息时能取得监听地址。
    auto setupResult = server_->setup();
    // 任一组准备失败即终止，不能继续发布不完整的地址。
    XLOGF_IF(FATAL, !setupResult, "Setup server failed: {}", setupResult.error());

    // 查询物理主机名时优先读取 NODE_NAME。
    auto hostnameResult = SysResource::hostname(/*physicalMachineName=*/true);
    // 无法取得主机名时不继续组装节点信息。
    XLOGF_IF(FATAL, !hostnameResult, "Get hostname failed: {}", hostnameResult.error());

    // 查询容器名时跳过 NODE_NAME，优先使用 HOSTNAME。
    auto podnameResult = SysResource::hostname(/*physicalMachineName=*/false);
    // 容器名查询失败同样会终止启动。
    XLOGF_IF(FATAL, !podnameResult, "Get podname failed: {}", podnameResult.error());

    // 将已校验的编号包装为节点标识。
    info_.nodeId = flat::NodeId(appConfig_.node_id());
    // 从运行配置取得节点所属集群。
    info_.clusterId = config_.common().cluster_id();
    // 保留物理主机名供节点信息和模板读取。
    info_.hostname = *hostnameResult;
    // 单独记录容器名，允许同一主机上区分不同实例。
    info_.podname = *podnameResult;
    // 记录当前进程号，随本次启动的节点信息传递。
    info_.pid = SysResource::pid();
    // 将构建信息转成节点对外使用的版本结构。
    info_.releaseVersion = flat::ReleaseVersion::fromVersionInfo();
    // 遍历已完成准备的服务组，逐组汇总服务与地址的对应关系。
    for (auto &group : server_->groups()) {
      // 同组服务名和监听地址保存在同一条记录中。
      info_.serviceGroups.emplace_back(group->serviceNameList(), group->addressList());
    }
    XLOGF(INFO, "{}", server_->describe());

    // 5. start server.
    // 把节点信息交给服务器，依次执行启动前钩子、各服务组启动和启动后钩子。
    auto startResult = server_->start(info_);
    // 启动中途报错按致命错误处理，此处没有逐组回滚。
    XLOGF_IF(FATAL, !startResult, "Start server failed: {}", startResult.error());

    // 返回成功后基类才会发布初始化完成标志。
    return Void{};
  }

  // 管理接口借用运行配置，节点专属配置不在其中。
  config::IConfig *getConfig() final { return &config_; }

  // 模板渲染读取启动时汇总的节点和服务组信息。
  const flat::AppInfo *info() const final { return &info_; }

  // 停止并等待服务器，实例仍持有服务器对象直至析构。
  void stop() final { stopAndJoin(server_.get()); }

 private:
  // 两个引用成员需要外部配置，单例实际使用带参构造。
  OnePhaseApplication() = default;

  // 暂存节点文件加载后要覆盖的键值。
  ConfigFlags appConfigFlags_;
  // 暂存服务文件加载后要覆盖的键值。
  ConfigFlags configFlags_;

  // 借用调用方的节点身份设置。
  AppConfig &appConfig_;
  // 借用包含公共组件和具体服务器设置的运行配置。
  Config &config_;
  // 由应用持有节点信息，服务器启动时另存一份。
  flat::AppInfo info_;
  // 通过网络基类独占具体服务器，初始化前为空。
  std::unique_ptr<net::Server> server_;
};

}  // namespace hf3fs
