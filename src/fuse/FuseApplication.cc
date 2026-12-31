#ifdef ENABLE_FUSE_APPLICATION

#include "FuseApplication.h"

#include "FuseBuildInfo.h"
#include "FuseMainLoop.h"
#include "FuseOps.h"
#include "common/app/Utils.h"

// 指定配置文件会优先使用文件内容并禁止远端配置推送。
DECLARE_string(cfg);
DECLARE_bool(dump_default_cfg);
DECLARE_bool(dump_cfg);
// 未指定文件时可选择本地默认模板，此模式同样拒绝推送。
DECLARE_bool(use_local_cfg);

namespace hf3fs::fuse {

// 客户端就绪后即可释放启动器，挂载所需的参数由实现对象另行保存。
struct FuseApplication::Impl {
  // 收集分属启动器和运行配置的覆盖项并保存程序名。
  Result<Void> parseFlags(int *argc, char ***argv);
  // 按应用身份渲染运行配置，再准备接收内核请求所需的组件。
  Result<Void> initApplication();
  // 从启动配置复制挂载选项并建立异步请求依赖的客户端。
  Result<Void> initFuseClients();
  // 在会话退出后按依赖顺序关闭请求处理及网络资源。
  void stop();
  // 用启动时保留的参数进入两种构建模式共用的挂载入口。
  int mainLoop();

  // 客户端保存此对象的地址，热更新也作用于同一对象。
  Config hf3fsConfig;
  // 保存启动器补全的应用身份，配置渲染和客户端初始化共用它。
  flat::AppInfo appInfo;
  // 独占引导阶段的配置获取器及其依赖，完成客户端初始化后提前释放。
  std::unique_ptr<Launcher> launcher_ = std::make_unique<Launcher>();

  // 守卫存续期间，日志配置变动可重新初始化日志。
  std::unique_ptr<ConfigCallbackGuard> onLogConfigUpdated_;
  // 持有内存配置回调的注册凭据，使回调先于被引用的配置销毁。
  std::unique_ptr<ConfigCallbackGuard> onMemConfigUpdated_;

  // 暂存命令行键值，待模板和环境变量生效后再覆盖。
  ConfigFlags configFlags_;
  // 复制命令行首项作为 libfuse 参数数组的程序名。
  String programName;
  // 初值关闭跨用户访问，初始化时从启动配置读取实际开关。
  bool allowOther = false;
  // 持有挂载路径副本，避免启动器释放后继续引用其字符串。
  String configMountpoint;
  // 初始化时用单个缓冲区的字节上限替换零值，供挂载选项 max_read 使用。
  size_t configMaxBufSize = 0;
  // 集群标识用于构造挂载源名称，区分不同集群的挂载。
  String configClusterId;
  // 按原顺序保存附加选项，稍后逐项配上 libfuse 的选项前缀。
  std::vector<String> extraArgs;
};

// 提前构造启动器，使基类进入参数解析阶段时即可使用它。
FuseApplication::FuseApplication()
    : impl_(std::make_unique<Impl>()) {}

// 默认析构释放实现对象，正常停机由基类在返回退出码前显式调用。
FuseApplication::~FuseApplication() = default;

// 分开解析引导参数和运行参数，避免把两者应用到同一配置对象。
Result<Void> FuseApplication::Impl::parseFlags(int *argc, char ***argv) {
  // 先提取应用和启动器各自的覆盖项，任一解析失败就向基类返回错误。
  RETURN_ON_ERROR(launcher_->parseFlags(argc, argv));

  // 该前缀只选择最终 FuseConfig 的命令行覆盖项。
  static constexpr std::string_view dynamicConfigPrefix = "--config.";
  // 将解析出的键值保留到配置渲染完成，非法参数阻止后续初始化。
  RETURN_ON_ERROR(ApplicationBase::parseFlags(dynamicConfigPrefix, argc, argv, configFlags_));

  // 在基类继续处理命令行之前复制程序名，挂载时会重建参数数组。
  programName = (*argv)[0];
  return Void{};
}

// 将解析结果原样交给基类，失败时不会进入应用初始化。
Result<Void> FuseApplication::parseFlags(int *argc, char ***argv) { return impl_->parseFlags(argc, argv); }

// 准备挂载所需的运行环境，此时还没有创建内核会话。
Result<Void> FuseApplication::Impl::initApplication() {
  if (FLAGS_dump_default_cfg) {
    fmt::print("{}\n", hf3fsConfig.toString());
    exit(0);
  }

  // 启动器加载两组引导配置、启动 IB 设备并构造远端配置获取器。
  auto firstInitRes = launcher_->init();
  // 引导失败按致命错误处理，后续不能依赖未就绪的配置获取器。
  XLOGF_IF(FATAL, !firstInitRes, "Failed to init launcher: {}", firstInitRes.error());

  // 按主机名向管理服务查询标签以补全身份，加载失败最多尝试二十次。
  app_detail::loadAppInfo([this] { return launcher_->loadAppInfo(); }, appInfo);
  // 按文件、本地默认或远端来源选取模板，渲染后依次应用环境变量和命令行覆盖。
  app_detail::initConfig(hf3fsConfig, configFlags_, appInfo, [this] { return launcher_->loadConfigTemplate(); });
  if (FLAGS_dump_cfg) {
    fmt::print("{}\n", hf3fsConfig.toString());
    exit(0);
  }
  XLOGF(INFO, "Server config inited");

  // 用最终公共配置初始化日志、网络等待器和监控，供随后创建的客户端使用。
  app_detail::initCommonComponents(hf3fsConfig.common(), kName, appInfo.nodeId);
  XLOGF(INFO, "FUSE build mode: {}", fuseBuildMode());

  // 保留注册守卫，使热更新能够按同一个应用名重设日志。
  onLogConfigUpdated_ = app_detail::makeLogConfigUpdateCallback(hf3fsConfig.common().log(), kName);
  // 内存配置回调使用启动时的主机名构造分析文件前缀。
  onMemConfigUpdated_ = app_detail::makeMemConfigUpdateCallback(hf3fsConfig.common().memory(), appInfo.hostname);

  XLOGF(INFO, "Full Config:\n{}", hf3fsConfig.toString());
  // 配置了持久化路径前缀时保存本次启动使用的配置快照。
  app_detail::persistConfig(hf3fsConfig);

  XLOGF(INFO, "Start to init fuse clients");
  // 启动器仍持有挂载参数，必须在释放它之前完成客户端初始化。
  auto initRes = initFuseClients();
  // 客户端初始化返回错误时终止进程，不进入挂载循环。
  XLOGF_IF(FATAL, !initRes, "Init fuse clients failed: {}", initRes.error());
  XLOGF(INFO, "Init fuse clients finished");

  // 客户端已建立且挂载参数已复制，释放引导阶段的配置获取器。
  launcher_.reset();

  return Void{};
}

// 将短期启动配置转换为会话参数，并让客户端先于请求协程池就绪。
Result<Void> FuseApplication::Impl::initFuseClients() {
  // 此引用借用启动器内部对象，只在启动器重置前使用。
  const auto &launcherConfig = launcher_->launcherConfig();
  // 开启跨用户访问时，主循环会同时要求内核执行权限检查。
  allowOther = launcherConfig.allow_other();
  // 为稍后的挂载保留路径，客户端还会单独规范化自己的路径副本。
  configMountpoint = launcherConfig.mountpoint();
  // 从运行配置读取缓冲区容量，限制内核单次读请求的字节数。
  configMaxBufSize = hf3fsConfig.io_bufs().max_buf_size();
  // 保存启动配置中的集群名，供主循环拼接挂载源。
  configClusterId = launcherConfig.cluster_id();
  // 复制附加挂载选项，权限检查模式也会从这些选项中识别。
  extraArgs = launcherConfig.extra_args();

  // 取得异步处理器内嵌的客户端集合，后续回调访问同一份状态。
  auto &d = AsyncFuse::getFuseClientsInstance();
  // 初始化时优先读取环境令牌，否则读取令牌文件，失败直接返回且不启动请求池。
  RETURN_ON_ERROR(d.init(appInfo, launcherConfig.mountpoint(), launcherConfig.token_file(), hf3fsConfig));
  // 客户端可用后启动协程池，用于执行低层回调提交的任务。
  AsyncFuse::getInstance().init(hf3fsConfig);
  return Void{};
}

// 基类通过这个入口完成挂载前准备并检查返回状态。
Result<Void> FuseApplication::initApplication() { return impl_->initApplication(); }

// 主循环已返回，按请求处理器、客户端、公共组件的顺序收尾。
void FuseApplication::Impl::stop() {
  // 会话销毁时可能已经停过请求池，内部只执行一次停机流程。
  AsyncFuse::getInstance().stop();
  // 停止并等待客户端的监视线程及工作协程，再拆除底层连接。
  AsyncFuse::getFuseClientsInstance().stop();
  // 空指针跳过网络服务端停机，正常运行环境仍会停止监控和 IB 管理器。
  hf3fs::stopAndJoin(nullptr);
}

// 将基类的停机通知转交给持有运行状态的实现对象。
void FuseApplication::stop() { impl_->stop(); }

// 基类更新配置时持有应用互斥锁，通过此指针修改客户端引用的配置。
config::IConfig *FuseApplication::getConfig() { return &impl_->hf3fsConfig; }

// 让后续推送与首次配置渲染使用相同的应用身份。
const flat::AppInfo *FuseApplication::info() const { return &impl_->appInfo; }

// 管理客户端的配置监听器经基类调用此处，指定文件或选择本地默认配置都会拒绝推送。
bool FuseApplication::configPushable() const { return FLAGS_cfg.empty() && !FLAGS_use_local_cfg; }

// 基类在应用锁内确认更新成功后调用此处，按持久化前缀设置保存快照。
void FuseApplication::onConfigUpdated() { app_detail::persistConfig(impl_->hf3fsConfig); }

// 启动器已释放，进入主循环只依赖保留的参数和已初始化的客户端。
int FuseApplication::Impl::mainLoop() {
  // 原样传回挂载或会话的退出码，供基类完成停机后返回给进程入口。
  return fuseMainLoop(programName, allowOther, configMountpoint, configMaxBufSize, configClusterId, extraArgs);
}

// 覆盖基类等待循环，让 libfuse 驱动请求分发及退出。
int FuseApplication::mainLoop() { return impl_->mainLoop(); }

}  // namespace hf3fs::fuse

#endif
