#include "client/blob_kv/internal/Runtime.h"

#include <cerrno>
#include <folly/FileUtil.h>
#include <folly/ScopeGuard.h>
#include <folly/String.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/init/Init.h>
#include <folly/init/Phase.h>
#include <folly/logging/LogConfigParser.h>
#include <stdexcept>

#include "client/blob_kv/internal/ClientSession.h"
#include "common/logging/LogInit.h"
#include "common/net/Waiter.h"
#include "common/utils/RenderConfig.h"
#include "common/utils/SysResource.h"
#include "fbs/mgmtd/ClientSessionData.h"
#include "stubs/common/RealStubFactory.h"
#include "stubs/mgmtd/MgmtdServiceStub.h"

namespace hf3fs::blob_kv::internal {
namespace {

// 仅为启用上报的实例建立进程级监控，运行时关闭不会单独停止它。
void ensureMonitorInited(const monitor::Monitor::Config &config) {
  // 未配置上报器就直接返回，把首次初始化机会留给后续实例。
  if (config.reporters_length() == 0) return;
  // 用局部静态对象把监控配置和停止时机绑定到进程生命周期。
  struct ProcessMonitor {
    // 首个启用上报的运行时提供启动参数。
    explicit ProcessMonitor(const monitor::Monitor::Config &input)
        // 克隆配置以免首个运行时销毁后监控仍引用其成员。
        : config(input.clone()) {
      // 用独立副本启动全局采集和上报。
      auto result = monitor::Monitor::start(config);
      // 启动失败只告警，静态对象仍构造完成，后续调用不会再次启动。
      if (!result) {
        XLOGF(WARN, "BlobKvLib: Monitor start failed: {}, continuing without monitoring", result.error());
      }
    }
    // 静态对象析构时停止上报，此时先初始化的网络等待器仍可使用。
    // Constructed after Monitor and its collector, so stop before either is destroyed.
    ~ProcessMonitor() { monitor::Monitor::stop(); }
    // 保留首次启动所用的配置，供后续实例比较。
    const monitor::Monitor::Config config;
  };
  // 并发首次调用由局部静态初始化串行化，只有一个实例执行构造。
  static const ProcessMonitor processMonitor(config);
  // 后来的上报配置不同只提示重启，避免改变其他使用者的监控设置。
  if (processMonitor.config.toToml() != config.toToml()) {
    XLOG(WARN, "BlobKvLib: Monitor configuration differs from the first SDK client; restart the process to change it");
  }
}

// 启动时尽量解析符号链接，让后续重载持续读取当时选中的文件。
// Like KvCacheLib, pin reloads to the real config path resolved at startup.
Path findRealPath(const Path &path) {
  // 用错误码接收解析失败，以便仍可尝试读取原路径。
  boost::system::error_code ec;
  // 将存在的文件解析为消除相对分量和符号链接的绝对路径。
  auto real = boost::filesystem::canonical(path, ec);
  // 无法解析时保留调用者给出的路径，实际读取再决定能否启动。
  if (ec) {
    XLOGF(WARN, "BlobKvLib: failed to resolve real path for {}: {}", path, ec.message());
    // 回退路径没有固定符号链接目标的保证。
    return path;
  }
  // 仅当解析改变了路径时记录原路径与实际读取位置。
  if (real != path) XLOGF(INFO, "BlobKvLib: resolved config path: {} -> {}", path, real);
  // 将解析结果交给运行时保存，重载直接复用。
  return real;
}

// 按单个文件依次读取原文、渲染模板并校验更新，初载和重载共用此路径。
// Like KvCacheLib, render the file as a template before parsing it.
Result<Void> updateConfigFile(const Path &path,
                              const flat::AppInfo &appInfo,
                              config::IConfig &config,
                              std::string &lastContent,
                              bool isHotUpdate) {
  // 先读入临时字符串，读取失败不会覆盖上次缓存。
  std::string content;
  // 每轮都读取文件内容，判断变化无需依赖修改时间。
  if (!folly::readFile(path.c_str(), content)) {
    // 把路径和系统错误交给调用方，初载会中止，后台则可下轮重读。
    return makeError(StatusCode::kIOError, fmt::format("Read config {} failed: {}", path, folly::errnoStr(errno)));
  }
  // 只有重载才跳过相同原文，初载即便是空文件也进入解析。
  if (isHotUpdate && content == lastContent) return Void{};
  // 缓存早于渲染和校验，后两步失败后相同原文不会再次尝试。
  lastContent = std::move(content);
  // 以启动时保存的主机、进程和版本信息展开模板。
  auto renderRes = renderConfig(lastContent, &appInfo);
  // 渲染失败直接返回，当前配置对象尚未更新。
  RETURN_ON_ERROR(renderRes);
  // 先在副本上试更新再应用到原对象，热更新标记决定哪些配置项允许改变。
  RETURN_ON_ERROR(config.atomicallyUpdate(std::string_view(*renderRes), isHotUpdate));
  if (isHotUpdate) XLOGF(INFO, "BlobKvLib: config hot-reloaded successfully: {}", path);
  // 返回成功只表示这一个文件的处理完成。
  return Void{};
}

// 启动时禁止在集群文件设置不会被新表继承的两个逐表参数。
// `cluster.toml` reuses `TableConfig` under `[blob_kv]`, but `max_inline_meta_chunk_size` and `max_key_len` are
// per-table (not inherited by `Runtime::makeTableRecord`). Reject non-default values explicitly so editing
// `cluster.toml` never becomes a silent no-op; if cluster-wide defaults are desired later, wire this check and
// `makeTableRecord` together.
Result<Void> validateClusterTableDefaults(const TableConfig &defaults) {
  // 非零内联预算会让使用者误以为所有新表都自动启用内联。
  if (defaults.max_inline_meta_chunk_size() != 0) {
    // 拒绝启动并提示改用建表选项或维护操作启用。
    return makeError(StatusCode::kConfigInvalidValue,
                     "cluster_config [blob_kv].max_inline_meta_chunk_size is not inherited by new tables and must be "
                     "0; enable SSD inline values per table via createTable or blob_kv_maintenance");
  }
  // 集群键长必须保留默认值，扩展长度需要跟表记录一起保存。
  if (defaults.max_key_len() != kMaxKeyLen) {
    // 返回配置错误，防止调用方按未写入表目录的长度构造键。
    return makeError(StatusCode::kConfigInvalidValue,
                     fmt::format("cluster_config [blob_kv].max_key_len is not inherited by new tables and must be {}; "
                                 "configure longer keys per table via createTable or blob_kv_maintenance",
                                 kMaxKeyLen));
  }
  // 两项保持默认后仍需执行布局与客户端预算的联合校验。
  return Void{};
}

// 首次创建运行时时检查宿主的 Folly 初始化阶段。
void ensureFollyInited() {
  // 函数内静态初始化只在成功完成一次后跳过后续检查。
  [[maybe_unused]] static bool inited = [] {
    // 读取进程阶段，避免宿主已初始化时重复接管全局设施。
    const auto phase = folly::get_process_phase();
    // 只有仍处于初始阶段才由库执行初始化。
    if (phase == folly::ProcessPhase::Init) {
      // 不解析宿主的命令行参数，也不为致命信号安装处理器。
      folly::init(nullptr, nullptr, folly::InitOptions().removeFlags(false).useGFlags(false).fatalSignals(0));
    // 首次进入时若进程已在退出，不能再启动依赖全局资源的客户端。
    } else if (phase == folly::ProcessPhase::Exit) {
      // 通过构造异常把退出阶段的错误交给调用者。
      throw std::runtime_error("Cannot initialize BlobKvLib while the process is exiting");
    }
    // 宿主已完成初始化时也在此记下检查成功。
    return true;
  }();
}

// 为模板和会话取得主机标识，失败时用传入的名称区分查询用途。
std::string hostnameOrThrow(bool physicalMachineName, std::string_view name) {
  // 物理机模式优先读取 NODE_NAME，两种模式都可回退到 HOSTNAME 和系统主机名。
  auto hostname = SysResource::hostname(physicalMachineName);
  // 查询失败时终止成员初始化，避免使用缺失的主机身份启动会话。
  if (!hostname) throw std::runtime_error(fmt::format("Get {} failed: {}", name, hostname.error()));
  // 将解析出的名称交给运行时长期保存。
  return std::move(*hostname);
}

// 将两份配置共用的模板输入固定在运行时构造时刻。
// Same template inputs as KvCacheLib: hostname, podname, pid and releaseVersion.
flat::AppInfo makeAppInfo(const std::string &hostname, const std::string &podname) {
  // 从默认应用信息开始，只填充本库提供的模板字段。
  flat::AppInfo appInfo;
  // 物理节点名用于区分不同机器上的进程。
  appInfo.hostname = hostname;
  // 单独保留容器名，允许同一节点的实例渲染不同路径。
  appInfo.podname = podname;
  // 进程号可用于区分同一容器中的多个日志文件。
  appInfo.pid = SysResource::pid();
  // 使用当前二进制的发布版本展开配置中的版本变量。
  appInfo.releaseVersion = flat::ReleaseVersion::fromVersionInfo();
  // 返回按值保存的输入，重载无需重复查询系统信息。
  return appInfo;
}

// 日志处理器打开文件前，按渲染后的实际路径准备父目录。
// File handlers do not create directories, and rendered paths (for example per
// task and pid) usually name new ones. Unparsable configs are left to initOrDie.
void ensureLogDirectories(const std::string &logConfig) {
  // 暂存解析后的处理器定义，供后面的目录遍历使用。
  folly::LogConfig parsed;
  try {
    // 预解析只为取路径，正式初始化仍使用原配置字符串。
    parsed = folly::parseLogConfig(logConfig);
  // 此处解析异常交由后续日志初始化处理。
  } catch (const std::exception &) {
    // 跳过目录准备，构造方仍会调用日志初始化入口。
    return;
  }
  // 逐个检查命名处理器，一份配置可能把日志分散到多个目录。
  for (const auto &[name, handler] : parsed.getHandlerConfigs()) {
    // 缺少类型或不属于文件和事件处理器时不推断磁盘路径。
    if (!handler.type || (*handler.type != "file" && *handler.type != "event")) continue;
    // 从当前处理器的选项中查找显式输出位置。
    auto path = handler.options.find("path");
    // 未指定路径时没有可提前创建的目录。
    if (path == handler.options.end()) continue;
    // 只提取父目录，日志文件由处理器自己打开。
    const auto directory = Path(path->second).parent_path();
    // 仅给出文件名时直接使用当前目录。
    if (directory.empty()) continue;
    // 用错误码保留创建失败的具体系统原因。
    boost::system::error_code ec;
    // 递归补齐缺失的目录层级，已有目录可以复用。
    boost::filesystem::create_directories(directory, ec);
    // 目录创建失败时中止启动，避免继续打开不可用的输出路径。
    if (ec) {
      // 错误中保留处理器名和目录，便于定位多路日志中的失败项。
      throw std::runtime_error(
          fmt::format("Create directory {} for log handler {} failed: {}", directory, name, ec.message()));
    }
  }
}

}  // namespace

// 依次准备配置、网络、两套会话和存储客户端，全部就绪后才启动配置检查。
Runtime::Runtime(const std::string &configPath)
    // 先确定服务文件位置，后续相对集群路径也以此为准。
    : configPath_(findRealPath(Path(configPath))),
      // 优先取节点名作为客户端身份和会话的机器标识。
      physicalHostname_(hostnameOrThrow(/*physicalMachineName=*/true, "physical hostname")),
      // 容器名不走节点名优先分支，用于区分同机的不同实例。
      podName_(hostnameOrThrow(/*physicalMachineName=*/false, "pod name")),
      // 两个名称均就绪后再生成启动和重载共用的模板输入。
      appInfo_(makeAppInfo(physicalHostname_, podName_)),
      // 为键侧生成随机身份，用于管理会话和事务存储客户端。
      keyClientId_(ClientId::random(physicalHostname_)),
      // 数据侧另生成身份，底层客户端启动时会检查两者不同。
      chunkClientId_(ClientId::random(physicalHostname_)) {
  // 构造函数体抛出异常时对象析构函数不会执行，由此守卫关闭已取得的资源。
  SCOPE_FAIL { close(); };
  // 首次执行静态初始化时按进程阶段决定是否调用 folly::init。
  ensureFollyInited();
  // 先联合校验两份配置，避免布局无效时仍启动网络资源。
  auto loaded = loadConfig();
  // 将配置路径和失败原因带给 SDK 或维护服务的构造调用方。
  if (!loaded) throw std::runtime_error(fmt::format("Load config from {} failed: {}", configPath, loaded.error()));
  // 仅在启用自动建目录时预处理已经展开模板的日志配置。
  if (serviceConfig_.create_log_directories()) ensureLogDirectories(serviceConfig_.log());
  // 注册日志处理器并按当前服务配置初始化进程日志。
  logging::initOrDie(serviceConfig_.log());
  // 取得 IB 共享凭据，直到网络线程全部停止后才释放。
  ibRuntime_.emplace(serviceConfig_.ib_devices());
  // 提前构造等待器，使进程退出时监控客户端先停止使用它。
  // Initialize Waiter before ProcessMonitor so LIFO exit teardown stops MonitorCollectorClient before ~Waiter().
  (void)net::Waiter::instance();
  // 有上报器时复用进程监控，监控启动失败不阻断存储访问。
  ensureMonitorInited(serviceConfig_.monitor());
  // 创建两套管理连接共用的网络客户端及其线程池。
  netClient_ = std::make_unique<net::Client>(serviceConfig_.net_client(), "BlobKvLib");
  // 启动请求处理、网络收发和连接探测，供后续管理 RPC 使用。
  auto netResult = netClient_->start("BlobKvLib");
  // 网络未启动成功时由失败守卫收回已构造的网络对象和设备凭据。
  if (!netResult) throw std::runtime_error(fmt::format("Start net client failed: {}", netResult.error()));

  // 先为键记录与目录准备路由，等待键侧会话建立后再处理数据侧。
  keyMgmtd_ = makeMgmtdClient(clusterConfig_.key_cluster_id(), clusterConfig_.key_mgmtd(), keyClientId_, "key");
  // 数据集群未指定或标识相同时，两侧使用同一套管理服务地址。
  const bool sameCluster =
      clusterConfig_.chunk_cluster_id().empty() || clusterConfig_.chunk_cluster_id() == clusterConfig_.key_cluster_id();
  // 无论地址是否相同，数据侧都要创建自己的管理客户端。
  chunkMgmtd_ =
      sameCluster
          // 同集群复用键侧配置，仍用数据侧身份单独续期。
          ? makeMgmtdClient(clusterConfig_.key_cluster_id(), clusterConfig_.key_mgmtd(), chunkClientId_, "chunk")
          // 跨集群时从数据集群独立刷新路由并注册会话。
          : makeMgmtdClient(clusterConfig_.chunk_cluster_id(), clusterConfig_.chunk_mgmtd(), chunkClientId_, "chunk");
  // 将两份身份与各自的存储配置、管理客户端配对，创建统一读写入口。
  client_ = std::make_unique<Client>(keyClientId_,
                                     chunkClientId_,
                                     // 集群配置提供链表版本和块布局，服务配置提供请求及资源预算。
                                     clusterConfig_.blob_kv(),
                                     serviceConfig_.blob_kv(),
                                     // 键侧事务客户端从键管理会话取得 SSD 路由。
                                     serviceConfig_.key_store(),
                                     *keyMgmtd_,
                                     // 数据侧 Blob 客户端使用数据管理会话提供的路由。
                                     serviceConfig_.chunk_store(),
                                     *chunkMgmtd_);
  // 两侧共用后台执行器，先键后数据，各自要求链表版本显式非零且能从路由中取到链列表。
  auto started = client_->start(&netClient_->tpg().bgThreadPool().randomPick());
  // 任一存储失败都不能对外提供完整读写能力。
  if (!started) {
    // 失败守卫会停止已启动的存储，再拆除管理连接。
    throw std::runtime_error(fmt::format("Start blob_kv client failed: {}", started.error()));
  }
  // 记录实际使用的两组链表标识和版本，便于核对部署布局。
  const auto &blobKvConfig = clusterConfig_.blob_kv();
  // 数据集群留空时，启动日志显示实际连接的键集群。
  const auto &chunkClusterId =
      clusterConfig_.chunk_cluster_id().empty() ? clusterConfig_.key_cluster_id() : clusterConfig_.chunk_cluster_id();
  XLOGF(
      INFO,
      "BlobKvLib initialized: release={} features={} service_config={} cluster_config={} key={}({}@{}) chunk={}({}@{})",
      appInfo_.releaseVersion,
      TableFeatures::supported(),
      configPath_,
      clusterConfigPath_,
      clusterConfig_.key_cluster_id(),
      blobKvConfig.key_chain_table_id(),
      blobKvConfig.key_chain_table_version(),
      chunkClusterId,
      blobKvConfig.chunk_chain_table_id(),
      blobKvConfig.chunk_chain_table_version());
  // 在网络后台线程池上建立重载任务管理器，关闭时可单独等待它退出。
  backgroundRunner_ = std::make_unique<BackgroundRunner>(netClient_->tpg().bgThreadPool());
  // 异步登记重载任务，构造返回不等待首轮检查，若先收到停止请求则可跳过首轮。
  backgroundRunner_->start(
      "ReloadConfig",
      // 回调借用当前实例，关闭路径必须在销毁配置前等它结束。
      [this] { return tryReloadConfig(); },
      // 检查耗时计入本轮周期，运行器只等待剩余时间，周期为零则退出。
      serviceConfig_.check_config_interval_getter());
}

// 即使上层未显式关闭，析构也会按依赖顺序回收资源。
Runtime::~Runtime() { close(); }

// 首次装载需要先从服务文件取得集群文件位置，再验证两者的约束。
Result<Void> Runtime::loadConfig() {
  // 按初载模式应用全部服务参数，并将服务原文放在第一份缓存中。
  RETURN_ON_ERROR(updateConfigFile(configPath_, appInfo_, serviceConfig_, lastConfig_.first, /*isHotUpdate=*/false));
  // 读取已经过模板展开和非空校验的集群文件名。
  clusterConfigPath_ = Path(serviceConfig_.cluster_config());
  // 相对路径以服务文件所在目录为基准，绝对路径直接使用。
  if (clusterConfigPath_.is_relative()) clusterConfigPath_ = configPath_.parent_path() / clusterConfigPath_;
  // 成功解析后固定集群文件目标，解析失败则继续使用原路径。
  clusterConfigPath_ = findRealPath(clusterConfigPath_);
  // 集群文件独立缓存原文，初载失败直接返回给构造方。
  RETURN_ON_ERROR(
      updateConfigFile(clusterConfigPath_, appInfo_, clusterConfig_, lastConfig_.second, /*isHotUpdate=*/false));
  // 固定启动监控配置，让后续服务配置校验能识别需要重启的变更。
  serviceConfig_.pinMonitorConfig();
  // 排除不会被建表流程继承的内联和键长设置。
  RETURN_ON_ERROR(validateClusterTableDefaults(clusterConfig_.blob_kv()));
  // 检查缓冲区至少能容纳一个块，批量读写上限能覆盖单值上限。
  return validateConfig(clusterConfig_.blob_kv(), serviceConfig_.blob_kv());
}

// 两份文件各自校验并应用，重载不再执行 loadConfig 中跨文件的预算检查。
CoTask<void> Runtime::tryReloadConfig() {
  // 周期为零时连首次调度也不读文件，随后运行器结束循环。
  if (serviceConfig_.check_config_interval() == 0_s) co_return;
  // 将每个路径与对应的配置对象和原文缓存绑定到本次调用。
  const auto reload = [this](const Path &path, config::IConfig &config, std::string &lastContent) {
    // 使用热更新模式，按配置项声明限制可在线修改的内容。
    auto result = updateConfigFile(path, appInfo_, config, lastContent, /*isHotUpdate=*/true);
    // 保留失败的文件名和原因，不把该错误传播为后台任务异常。
    if (!result) XLOGF(WARN, "BlobKvLib: hot update config failed for {}: {}", path, result.error());
  };
  // 先检查服务参数，成功应用的变更不会因集群文件失败而回滚。
  reload(configPath_, serviceConfig_, lastConfig_.first);
  // 即使服务文件更新失败，也按启动时固定的路径检查集群文件。
  reload(clusterConfigPath_, clusterConfig_, lastConfig_.second);
  // 本轮检查结束后由后台运行器决定等待多久。
  co_return;
}

// 为一个存储角色建立管理连接，等待路由刷新和会话请求都成功后再交给运行时。
std::shared_ptr<hf3fs::client::MgmtdClientForClient> Runtime::makeMgmtdClient(
    const std::string &clusterId,
    const hf3fs::client::MgmtdClientForClient::Config &config,
    const ClientId &clientId,
    std::string_view storeRole) {
  // 桩工厂按管理端地址列表创建通信上下文，捕获的运行时及其网络客户端必须仍有效。
  auto ctxCreator = [this](net::AddressList addresses) { return netClient_->serdeCtx(std::move(addresses)); };
  // 先由局部共享指针持有管理客户端，后续步骤失败时析构会停止其后台任务。
  auto mgmtd = std::make_shared<hf3fs::client::MgmtdClientForClient>(
      // 集群标识随管理请求发送，服务端会核对请求归属。
      clusterId,
      // 让实际管理服务桩通过上面的工厂使用本运行时的网络资源。
      std::make_unique<stubs::RealStubFactory<mgmtd::MgmtdServiceStub>>(std::move(ctxCreator)),
      // 所选角色的配置决定管理地址和自动刷新、续期策略。
      config);
  // 在启动后台任务前设置会话载荷，避免自动续期取到空身份。
  mgmtd->setClientSessionPayload(
      // 用存储客户端的十六进制 UUID 作为服务端查找和加锁的会话键。
      {clientId.uuid.toHexString(),
       // 声明客户端节点类型，供管理端检查会话类型并选择配置。
       flat::NodeType::CLIENT,
       // 首次登记的身份字段在后续续期时须与服务端记录一致。
       flat::ClientSessionData::create(
           // 以物理主机名作为管理端匹配通用标签的标识。
           physicalHostname_,
           // 把键或数据角色写入描述，同一进程中的两份会话也可区分。
           fmt::format("{}-{}: {} pid={}", serviceConfig_.client_name(), storeRole, podName_, SysResource::pid()),
           // 此客户端不向管理端登记对外服务组。
           std::vector<flat::ServiceGroupInfo>{},
           // 携带当前发布版本，后续续期沿用相同的版本信息。
           flat::ReleaseVersion::fromVersionInfo()),
       // 会话载荷使用默认用户信息，数据操作另行构造调用用户。
       flat::UserInfo{}});
  // 启动队列和后台任务，若启用自动续期，它就可能先于下方显式续期入队。
  folly::coro::blockingWait(mgmtd->start(&netClient_->tpg().bgThreadPool().randomPick()));
  // 非强制刷新可沿用已有路由快照，成功只允许继续建立会话，所需链表由存储启动时检查。
  auto refresh = folly::coro::blockingWait(mgmtd->refreshRoutingInfo(/*force=*/false, "blob_kv_lib_startup"));
  // 刷新失败时不再进入显式会话重试。
  if (!refresh)
    // 把失败集群和路由错误带回构造方，局部管理客户端随栈展开释放。
    throw std::runtime_error(fmt::format("Refresh routing info of cluster {} failed: {}", clusterId, refresh.error()));
  // 在构造线程等待有次数上限的会话建立流程，协程退避期间仍可调度后台任务。
  auto session = folly::coro::blockingWait(establishClientSession(*mgmtd));
  // 耗尽尝试仍失败时不能将此管理客户端交给存储层。
  if (!session)
    // 报告最后一次会话错误，外层失败守卫负责关闭此前已就绪的资源。
    throw std::runtime_error(
        fmt::format("Establish client session on cluster {} failed: {}", clusterId, session.error()));
  // 将已就绪的管理客户端交给对应角色的成员持有。
  return mgmtd;
}

// 为 SDK 和维护任务提供受关闭状态约束的客户端访问入口。
Client &Runtime::client() const {
  // 关闭已开始或客户端尚未建立时拒绝访问，避免解引用空指针。
  if (closed_ || !client_) throw std::runtime_error("BlobKV client runtime is closed");
  // 引用仍由运行时持有，使用者必须在关闭前结束请求。
  return *client_;
}

// 为同步等待的业务协程选取处理线程，后台重载使用另一组执行器。
folly::CPUThreadPoolExecutor &Runtime::requestExecutor() const {
  // 先检查运行时仍可用，关闭后的网络客户端可能已释放。
  client();
  // 从处理线程池组选取执行器，供调用方调度这一次任务。
  return netClient_->tpg().procThreadPool().randomPick();
}

// 从当前部署布局组装待创建的目录记录，实际写入由建表入口调用目录完成。
TableRecord Runtime::makeTableRecord(const Uuid &id, std::string_view name, uint64_t createdAtUs) const {
  // 只继承集群布局字段，内联预算和扩展键长留给逐表选项设置。
  const auto &config = clusterConfig_.blob_kv();
  // 保存调用方生成的表 UUID，后续数据按该身份区分同名表的不同世代。
  return {.id = id,
          // 复制名称使记录独立于调用方传入的字符串视图。
          .name = std::string(name),
          // 固化键记录所在集群，打开表时会核对当前部署。
          .keyCluster = clusterConfig_.key_cluster_id(),
          // 将空的数据集群配置展开为实际集群名，目录中不能留下空标识。
          .chunkCluster = clusterConfig_.chunk_cluster_id().empty() ? clusterConfig_.key_cluster_id()
                                                                    : clusterConfig_.chunk_cluster_id(),
          // 以目录字段使用的整数形式保存键侧链表编号。
          .keyChainTableId = config.key_chain_table_id().toUnderType(),
          // 同时固定键侧链表版本，避免扩容后按最新链表重新映射旧键。
          .keyChainTableVersion = config.key_chain_table_version().toUnderType(),
          // 记录数据块所在的链表编号，打开时须与部署一致。
          .chunkChainTableId = config.chunk_chain_table_id().toUnderType(),
          // 记录建表时的数据链表版本，读取外置值时另按键记录中的版本定位。
          .chunkChainTableVersion = config.chunk_chain_table_version().toUnderType(),
          // 记录键到存储链的映射方式，确保打开时能按原规则查键。
          .keyChainMapper = config.key_chain_mapper(),
          // 数据侧独立保存映射方式，读取已有位置时须保持一致。
          .chunkChainMapper = config.chunk_chain_mapper(),
          // 块大小限定打包目标和分片边界，目录按字节保存。
          .chunkSize = config.chunk_size(),
          // 尾部预留字节从块容量中扣除，用于存放尾记录。
          .footerReserved = config.footer_reserved(),
          // 单值逻辑大小上限随表保存，维护操作可按表提高它。
          .maxValueSize = config.max_value_size(),
          // 使用调用方给出的微秒时间戳，建表时也据此初始化统计日志。
          .createdAtUs = createdAtUs,
          // 新表默认带上当前支持的只读兼容位，逐表功能可再追加特性位。
          .features = TableFeatures::defaultForNewTable()};
}

// 将待建或已读取的目录记录还原为可供当前客户端使用的表配置。
Result<TableConfig> Runtime::tableConfig(const TableRecord &record) const {
  // 先排除缺失身份、无效布局以及逐表参数与特性位不一致的记录。
  RETURN_ON_ERROR(validateTableRecord(record));
  // 未知的不兼容特性阻止打开，归档状态和未知只读兼容位由表句柄另行判定是否禁写。
  RETURN_ON_ERROR(record.features.checkReadable(record.name));
  // 用与启动管理连接相同的缺省规则确定实际数据集群。
  const auto &chunkCluster =
      clusterConfig_.chunk_cluster_id().empty() ? clusterConfig_.key_cluster_id() : clusterConfig_.chunk_cluster_id();
  // 任一侧集群不符时，现有会话都无法按记录提供完整的双侧路由。
  if (record.keyCluster != clusterConfig_.key_cluster_id() || record.chunkCluster != chunkCluster) {
    // 将部署不匹配作为配置错误交回，避免继续用本地布局访问异地表。
    return makeError(StatusCode::kInvalidConfig, "Table placement differs from runtime configuration");
  }
  // 单独构造表配置，避免将某张表的限制写回集群默认值。
  TableConfig config;
  // 键侧单条元数据的读写预算来自整个部署，由所有表共享。
  config.set_key_max_meta_chunk_size(clusterConfig_.blob_kv().key_max_meta_chunk_size());
  // 将目录中的键侧编号恢复成路由接口使用的强类型。
  config.set_key_chain_table_id(flat::ChainTableId(record.keyChainTableId));
  // 键侧版本必须与启动时缓存的链列表对应。
  config.set_key_chain_table_version(flat::ChainTableVersion(record.keyChainTableVersion));
  // 用表记录指定的数据链表编号参与后续部署匹配。
  config.set_chunk_chain_table_id(flat::ChainTableId(record.chunkChainTableId));
  // 数据侧允许目录版本与当前写版本不同，读块时若缺少键记录指定的历史链表则报路由错误。
  config.set_chunk_chain_table_version(flat::ChainTableVersion(record.chunkChainTableVersion));
  // 恢复查找键记录所需的映射规则。
  config.set_key_chain_mapper(record.keyChainMapper);
  // 恢复数据块的映射规则，后续校验会拒绝映射方式变化。
  config.set_chunk_chain_mapper(record.chunkChainMapper);
  // 按字节恢复块大小，必须与运行时分配缓冲区时的块大小相符。
  config.set_chunk_size(Size(record.chunkSize));
  // 按表恢复尾部预算，以此计算每块可用的数据容量。
  config.set_footer_reserved(Size(record.footerReserved));
  // 使用表中已生效的单值上限，包括维护操作提高后的值。
  config.set_max_value_size(Size(record.maxValueSize));
  // 零表示关闭内联，非零限制键记录和值合计占用的元数据字节数。
  config.set_max_inline_meta_chunk_size(record.maxInlineMetaChunkSize);
  // 旧记录的零键长表示采用默认上限，不能直接当作零字节限制。
  config.set_max_key_len(effectiveMaxKeyLen(record));
  // 校验表内约束，再比对两侧链表编号、映射规则、键侧版本和块大小。
  RETURN_ON_ERROR(client().validateTableConfig(config));
  // 返回独立配置，表句柄可在后续读写期间持有它。
  return config;
}

// 调用方先排空前台请求，此处按依赖顺序停止资源，也兼容构造中途失败。
void Runtime::close() {
  // 析构可能紧随显式关闭，重复进入时不再触碰已释放的资源。
  if (closed_) return;
  // 提前标记关闭使后续访问检查失败，此标记无法等待并发中的请求。
  closed_ = true;
  // 只有启动走到配置检查阶段才有捕获当前实例的任务。
  if (backgroundRunner_) {
    // 请求取消并等待重载任务释放回调、递减计数至零，避免配置在重载期间被销毁。
    folly::coro::blockingWait(backgroundRunner_->stopAll());
    // 任务退出后释放运行器，此时网络后台线程池仍可用。
    backgroundRunner_.reset();
  }
  // 存储启动中途失败也可能已经构造客户端，需要进入清理路径。
  if (client_) {
    // 先停止键存储和数据存储，包括依赖数据客户端的空间采样。
    client_->stop();
    // 销毁借用管理客户端的存储对象，再停止两侧路由服务。
    client_.reset();
  }
  // 等待数据侧管理队列和后台任务结束，期间仍可使用网络上下文。
  if (chunkMgmtd_) folly::coro::blockingWait(chunkMgmtd_->stop());
  // 若数据侧构造失败，只有键侧管理客户端已交给运行时，仍须等待它退出。
  if (keyMgmtd_) folly::coro::blockingWait(keyMgmtd_->stop());
  // 先释放数据侧管理对象及其桩工厂。
  chunkMgmtd_.reset();
  // 再释放键侧对网络上下文创建回调的持有。
  keyMgmtd_.reset();
  // 配置或设备准备阶段失败时尚无网络对象可回收。
  if (netClient_) {
    // 等待连接探测、请求处理、收发线程和线程池结束后才允许释放设备。
    netClient_->stopAndJoin();
    // 销毁网络客户端，解除它对配置和设备的依赖。
    netClient_.reset();
  }
  // 交还本实例的 IB 凭据，只有本组自行启动且已无其他持有者时才停止设备。
  ibRuntime_.reset();
}

}  // namespace hf3fs::blob_kv::internal
