#pragma once

#include "LauncherUtils.h"
#include "common/app/ApplicationBase.h"
#include "common/utils/ConstructLog.h"
#include "fbs/mgmtd/ConfigInfo.h"

// 指定本地节点身份配置文件，空路径允许直接使用默认值和覆盖项。
DECLARE_string(app_cfg);
// 请求输出默认应用配置并在读取文件前退出。
DECLARE_bool(dump_default_app_cfg);

// 指定准备设备和配置获取器所用的启动文件。
DECLARE_string(launcher_cfg);
// 请求导出启动配置默认值，应用配置初始化仍先执行。
DECLARE_bool(dump_default_launcher_cfg);

namespace hf3fs::core {
// 集中保存两阶段应用在读取配置文件前分离出的两组命令行参数。
class ServerLauncherBase {
 public:
  // 按前缀提取覆盖项并原地保留其他参数，解析失败交给应用入口处理。
  Result<Void> parseFlags(int *argc, char ***argv);

 protected:
  // 仅供应用配置初始化使用，包含去掉应用前缀的键值对。
  ApplicationBase::ConfigFlags appConfigFlags_;
  // 独立保存启动配置覆盖项，避免同名键写入应用配置。
  ApplicationBase::ConfigFlags launcherConfigFlags_;
};

// 由具体服务指定身份配置、模板来源和启动方式，供两阶段应用统一调用。
template <typename Server>
class ServerLauncher : public ServerLauncherBase {
 public:
  // 服务从应用配置取得节点号，FUSE 固定返回零并另按主机名查标签。
  using AppConfig = typename Server::AppConfig;
  // 启动配置随服务类型变化，管理服务还需提供 KV 引擎参数。
  using LauncherConfig = typename Server::LauncherConfig;
  // 由服务选择通过管理客户端或直接从 KV 获取模板的实现。
  using RemoteConfigFetcher = typename Server::RemoteConfigFetcher;
  // 按服务声明的节点类型选择配置版本表，同类型节点共享模板。
  static constexpr auto kNodeType = Server::kNodeType;

  // 构造阶段只准备配置对象，解析参数后才创建获取器。
  ServerLauncher() = default;

  // 完成启动所需的本地配置与设备准备，服务动态配置随后单独加载。
  Result<Void> init() {
    // 先合并节点身份配置，导出默认应用配置时流程到此结束。
    appConfig_.init(FLAGS_app_cfg, FLAGS_dump_default_app_cfg, appConfigFlags_);
    // 再加载启动文件和对应覆盖项，确定后续设备与客户端参数。
    launcherConfig_.init(FLAGS_launcher_cfg, FLAGS_dump_default_launcher_cfg, launcherConfigFlags_);

    XLOGF(INFO, "Full AppConfig:\n{}", appConfig_.toString());
    XLOGF(INFO, "Full LauncherConfig:\n{}", launcherConfig_.toString());

    // 在构造配置获取器前按启动配置初始化 IB 设备管理器。
    auto ibResult = net::IBManager::start(launcherConfig_.ib_devices());
    // 设备初始化失败直接终止，无法进入后续远程加载重试。
    XLOGF_IF(FATAL, !ibResult, "Failed to start IBManager: {}", ibResult.error());
    XLOGF(INFO, "IBDevice inited");

    // 普通服务的获取器只保存连接参数，管理服务的获取器在构造时就准备 KV 引擎。
    fetcher_ = std::make_unique<RemoteConfigFetcher>(launcherConfig_);
    // 此时可以加载节点信息，服务本身尚未启动。
    return Void{};
  }

  // 仅在未指定本地文件且未选用本地默认配置时由应用请求模板。
  Result<std::pair<String, String>> loadConfigTemplate() {
    // 按编译期节点类型取配置，具体获取器决定读取管理服务还是 KV。
    auto res = fetcher_->loadConfigTemplate(kNodeType);
    // 外层独立尝试取模板至多二十次，取回正文后的渲染或校验失败不在重试范围内。
    RETURN_ON_ERROR(res);
    // 正文交给模板渲染器，版本和描述拼成的字符串供加载日志记录。
    return std::make_pair(res->content, res->genUpdateDesc());
  }

  // 在选择服务模板来源之前补齐身份，指定 --cfg 或 --use_local_cfg 也不会跳过标签查询。
  Result<flat::AppInfo> loadAppInfo() {
    // 将本地节点号与启动配置的集群名合并到本次尝试独有的身份对象。
    auto appInfo = launcher::buildBasicAppInfo(appConfig_.getNodeId(), launcherConfig_.cluster_id());
    // 返回错误时外层复用获取器、重建身份，含首次共尝试至多二十次，等待从 10 毫秒翻倍至最多 1 秒。
    RETURN_ON_ERROR(fetcher_->completeAppInfo(appInfo));
    // 两阶段应用接收完整身份后再填入应用指针并渲染配置。
    return appInfo;
  }

  // 服务完成 setup 后接收应用身份，启动结果交回两阶段应用检查。
  Result<Void> startServer(Server &server, const flat::AppInfo &appInfo) {
    // 编译期检查获取器是否提供了携带额外启动资源的入口。
    if constexpr (requires { fetcher_->startServer(server, appInfo); }) {
      // 管理服务在调用 start 时就移走获取器的 KV 引擎引用，启动失败也不会交还。
      return fetcher_->startServer(server, appInfo);
    } else {
      // 这里只传递身份，存储服务会另建管理客户端来发送心跳和刷新运行期路由。
      return server.start(appInfo);
    }
  }

  // 调用者只能在启动器存活期间借用已加载的节点配置。
  const auto &appConfig() const { return appConfig_; }

  // FUSE 在释放启动器前从这里复制挂载点、集群名和附加参数。
  const auto &launcherConfig() const { return launcherConfig_; }

 private:
  // 持有应用配置，供多次加载身份时复用同一节点号。
  AppConfig appConfig_;
  // 持有获取器借用的配置子对象，析构顺序保证其晚于获取器释放。
  LauncherConfig launcherConfig_;

  // 两阶段应用正常启动后释放启动器，若仅导出实际配置则在 stop 中释放。
  std::unique_ptr<RemoteConfigFetcher> fetcher_;
};
}  // namespace hf3fs::core
