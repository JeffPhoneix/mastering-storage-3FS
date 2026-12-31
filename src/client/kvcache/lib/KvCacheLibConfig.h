#pragma once

#include <folly/Synchronized.h>

#include "client/kvcache/KvCacheClient.h"
#include "client/mgmtd/MgmtdClientForClient.h"
#include "client/storage/StorageClient.h"
#include "common/app/AppInfo.h"
#include "common/logging/LogConfig.h"
#include "common/monitor/Monitor.h"
#include "common/net/Client.h"
#include "common/net/ib/IBDevice.h"
#include "common/utils/CPUExecutorGroup.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Duration.h"

namespace hf3fs::kvcache::lib {

/// Config of KvCacheLibClient::create(), all sections in one local file.
/// A new top-level item or section must also be added to KvCacheLauncherConfig (needed to reach mgmtd)
/// and/or KvCacheRuntimeConfig (used by the long-lived components); a test checks this split.
// create 从同一份本地文件初始化全局资源和客户端，后续由 FileConfigReloader 检查内容变化。
class KvCacheLibConfig : public ConfigBase<KvCacheLibConfig> {
 public:
  /// cluster_id for mgmtd
  // 启动时写入 appInfo，管理客户端以此指定请求所属集群。
  CONFIG_ITEM(cluster_id, std::string(""));

  /// Interval for checking config file changes. 0 means disabled.
  // 后台任务先检查一次文件，再读取间隔决定是否继续，默认周期为 60 秒，零值停止后续轮询。
  CONFIG_HOT_UPDATED_ITEM(check_config_interval, 60_s);

  // IBManager 据此启动设备，初始化失败会中止客户端创建。
  CONFIG_OBJ(ib_devices, net::IBDevice::Config);

  // 为访问 mgmtd 的网络客户端配置线程池和传输参数。
  CONFIG_OBJ(client, net::Client::Config);

  // 管理客户端使用这里的地址和会话设置获取路由并维持会话。
  CONFIG_OBJ(mgmtd, client::MgmtdClientForClient::Config);

  // 提供表配置和读写策略，打开表时由 KvCacheClient 查找对应表名。
  CONFIG_OBJ(kvcache, hf3fs::kvcache::KvCacheClientConfig);

  // 随缓存配置传入 KvCacheClient，为底层存储请求提供独立网络配置。
  CONFIG_OBJ(storage, storage::client::StorageClient::Config);

  // 在启动 IB 设备前初始化库日志，供后续启动阶段记录错误。
  CONFIG_OBJ(log, logging::LogConfig);

  // 监控启动失败只记录警告，允许缓存客户端继续初始化。
  CONFIG_OBJ(monitor, monitor::Monitor::Config);

  /// NUMA executor configuration (threadCount, strategy per NUMA node).
  // 调用方传入 NumaConfig 时，每个活跃节点按此配置创建执行器组。
  CONFIG_OBJ(numa_executor, CPUExecutorGroup::Config);

  /// Bind KvNuma executor threads to NumaConfig::numa_cpu_cores instead of numa_run_on_node().
  // 开启且至少一个节点指定核心时跳过空节点，全部为空时退回按节点绑定。
  CONFIG_ITEM(bind_cpu_cores, false);
};

/// Local launcher file for KvCacheLibClient::createFromMgmtd(): everything needed to reach mgmtd.
/// Read once at startup. Its [client] and [mgmtd] build the bootstrap clients that fetch the runtime config, and
/// are the base of the same sections of KvCacheRuntimeConfig.
// createFromMgmtd 先读这份本地配置，借助临时客户端拉取首份运行配置。
class KvCacheLauncherConfig : public ConfigBase<KvCacheLauncherConfig> {
 public:
  // 在访问管理服务前确定集群，远端运行配置不含此项。
  CONFIG_ITEM(cluster_id, std::string(""));

  // 全局设备在拉取远端配置前启动，设备选择由本地文件决定。
  CONFIG_OBJ(ib_devices, net::IBDevice::Config);

  // 临时网络客户端直接使用此段，长期客户端以它为初值再接受远端覆盖。
  CONFIG_OBJ(client, net::Client::Config);

  // 提供首次连接的管理服务地址及会话参数，复制时连同默认值一起保留。
  CONFIG_OBJ(mgmtd, client::MgmtdClientForClient::Config);

  // 引导阶段就需要日志，运行配置更新不会重新提供这一段。
  CONFIG_OBJ(log, logging::LogConfig);

  // 由 startGlobals 尝试启动监控，启动结果决定关闭时是否需要停止它。
  CONFIG_OBJ(monitor, monitor::Monitor::Config);

 public:
  // Runtime config updates arrive through periodic client session renewals, and a client session must not
  // enable the server heartbeat watchdog.
  // 在建立临时连接前拒绝无法持续续租或启用服务端心跳机制的配置。
  hf3fs::Result<hf3fs::Void> overallValidate() const override;
};

/// Runtime config published in mgmtd (KVCACHE or VECACHE), used by KvCacheLibClient::createFromMgmtd(). Updates
/// are validated and applied by ConfigBase, like the local file of create(). Its consumers are created after the
/// initial config is applied, so that one may set cold fields; later updates are hot.
/// The top-level [app] table of a published config is not part of it, see splitRuntimeConfig().
///
/// Compared with KvCacheLibConfig of create(), it lacks cluster_id, ib_devices, log and monitor, which stay in the
/// launcher file, and check_config_interval, as there is no file to poll. [client] and [mgmtd] start from the
/// launcher's values (see RuntimeConfigUpdater), so a published config only sets what differs, and should not set
/// mgmtd.mgmtd_server_addresses.
// 管理服务按 KVCACHE 或 VECACHE 类型下发此配置，应用自用的 app 表另行交付。
class KvCacheRuntimeConfig : public ConfigBase<KvCacheRuntimeConfig> {
 public:
  /// net::Client of the long-lived MgmtdClient. The data path uses storage.net_client.
  // 供长期管理连接使用，存储读写走 storage 下的网络配置。
  CONFIG_OBJ(client, net::Client::Config);

  // 首版未指定的项沿用引导值，此后省略某项会保留上次生效值，直到重启。
  CONFIG_OBJ(mgmtd, client::MgmtdClientForClient::Config);

  // 首版生效后据此构造缓存客户端，后续版本只按热更新规则修改已有配置。
  CONFIG_OBJ(kvcache, hf3fs::kvcache::KvCacheClientConfig);

  // 为缓存客户端下层的存储访问提供连接与请求参数。
  CONFIG_OBJ(storage, storage::client::StorageClient::Config);

  /// NUMA executor configuration (threadCount, strategy per NUMA node).
  // startKvCache 留存此段的地址，稍后按调用方提供的节点列表创建线程组。
  CONFIG_OBJ(numa_executor, CPUExecutorGroup::Config);

  /// Bind KvNuma executor threads to NumaConfig::numa_cpu_cores instead of numa_run_on_node().
  // 创建执行器前读取一次，决定是否使用调用方给出的具体 CPU 核心列表。
  CONFIG_ITEM(bind_cpu_cores, false);

 public:
  // Same check as KvCacheLauncherConfig: a version that would stop session renewals, and with them all later
  // versions, is rejected.
  // 每次试更新都校验合并后的会话参数，防止接受会切断后续配置来源的版本。
  hf3fs::Result<hf3fs::Void> overallValidate() const override;
};

/// A rendered runtime config split into the KvCacheRuntimeConfig part and the top-level [app] table, which
/// belongs to the application and is passed through without being interpreted.
// 只有顶层 app 表交给应用自行解析，其余内容都要通过库的运行配置校验。
struct SplitRuntimeConfig {
  // 移除顶层 app 后交给 KvCacheRuntimeConfig 的 TOML 文本。
  std::string runtime;
  /// The [app] table as TOML, with its keys at the top level. Empty if there is no [app].
  // 应用可独立解析的 TOML 文档，缺少 app 时用空串替换旧内容。
  std::string app;
};

// 从渲染后的 TOML 提取应用表，语法错误和 app 类型错误分别返回不同状态。
hf3fs::Result<SplitRuntimeConfig> splitRuntimeConfig(std::string_view rendered);

/// createFromMgmtd(): KvCacheRuntimeConfig updated from the configs mgmtd returns with session renewals.
/// [client] and [mgmtd] start as copies of the launcher's. Like any key, one that a later version no longer sets
/// keeps its last value, not the launcher's, until restart.
/// The first config is applied with cold semantics because its consumers do not exist yet; later ones are hot.
/// apply() is not thread-safe: MgmtdClient runs it serially, and createFromMgmtd() calls config() and
/// checkApplied() only before MgmtdClient's background renewals start. appConfig() is thread-safe.
// 引导线程先应用首版，再由管理客户端串行处理续租更新，应用线程可并发读取已生效的应用表。
class RuntimeConfigUpdater {
 public:
  // 借用客户端的渲染上下文，并从本地引导配置复制两个共享段作为初值。
  RuntimeConfigUpdater(const flat::AppInfo &appInfo, const KvCacheLauncherConfig &launcher);

  // 启动阶段返回配置本体的引用，长期客户端依赖更新器比它们活得更久。
  const KvCacheRuntimeConfig &config() const { return config_; }

  /// The [app] table of the last applied config, see SplitRuntimeConfig::app.
  // 在读锁内复制完整字符串，返回的副本不受下一次写锁替换影响。
  std::string appConfig() const { return *appConfig_.rlock(); }

  /// Whether a config has been applied; otherwise the error of the last attempt, or "not published".
  // 首次拉取没有带回配置时，区分已有成功版本、上次失败和尚未发布。
  hf3fs::Result<hf3fs::Void> checkApplied() const;

  /// Config listener. Applied cold until one config succeeds, hot afterwards. [app] is replaced only together with
  /// a successful update of the rest. A failure keeps the previous config and, like FUSE, MgmtdClient does not
  /// acknowledge the version. Content identical to the applied one succeeds without being applied again, and
  /// content that already failed is not revalidated.
  // 按原始内容去重，desc 只用于日志，续租监听器依据返回状态决定是否确认版本。
  hf3fs::Result<hf3fs::Void> apply(const String &content, const String &desc);

 private:
  // 引用外层客户端的 appInfo，可读到构造更新器后才从 mgmtd 加载的主机标签。
  const flat::AppInfo &appInfo_;
  // 首版应用成功即置位，首次续租若带回新版，即使 KvCacheClient 尚未创建也按热更新处理。
  bool applied_ = false;
  // 保存最近成功的未渲染文本，供首次续租和同内容重发时直接比较。
  std::string lastAppliedContent_;
  // 下一次失败会覆盖这份原文，成功应用新内容会清空它，重复确认已生效内容则保留它。
  std::string lastFailedContent_;
  // 初始成功码表示没有缓存错误，是否已有可用版本另由 applied_ 判定。
  hf3fs::Status lastError_ = hf3fs::Status::OK;
  // 在同一个对象上逐次应用配置，后续版本省略的运行项保留上一次的值。
  KvCacheRuntimeConfig config_;
  // 此锁只保护供 app_config 复制的字符串，其余更新状态依赖外层串行调用。
  folly::Synchronized<std::string> appConfig_;
};

}  // namespace hf3fs::kvcache::lib
