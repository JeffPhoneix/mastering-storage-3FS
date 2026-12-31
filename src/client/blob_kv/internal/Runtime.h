#pragma once

#include <folly/executors/CPUThreadPoolExecutor.h>

#include "client/blob_kv/BlobKVClient.h"
#include "client/blob_kv/TableCatalog.h"
#include "client/blob_kv/internal/IbRuntime.h"
#include "client/blob_kv/maintenance/ServiceConfig.h"
#include "client/mgmtd/MgmtdClientForClient.h"
#include "common/app/AppInfo.h"
#include "common/monitor/Monitor.h"
#include "common/net/Client.h"
#include "common/utils/BackgroundRunner.h"

namespace hf3fs::blob_kv::internal {

// SDK 表句柄通过共享的客户端实现保留运行时，维护服务也可直接构造它。
// In-tree runtime shared by the SDK facade and maintenance; never installed.
// Its address is stable because clients and reload callbacks borrow its config.
class Runtime {
 public:
  // 从服务配置定位集群配置，完成两套管理会话和存储客户端的启动后才可使用。
  explicit Runtime(const std::string &configPath);
  // 析构复用显式关闭路径，释放尚未关闭的资源。
  ~Runtime();
  // 配置引用和后台回调指向本实例，禁止复制到另一个地址。
  Runtime(const Runtime &) = delete;
  // 禁止用另一个实例的状态覆盖正在被借用的配置与客户端。
  Runtime &operator=(const Runtime &) = delete;

  // 调用者须先结束在途请求，关闭后已有表句柄也不能再发起读写。
  void close();
  // 返回当前实例持有的客户端引用，关闭后访问会抛出异常。
  Client &client() const;
  // SDK 用这里的客户端策略解析请求超时和批量限制。
  const ClientConfig &config() const { return serviceConfig_.blob_kv(); }
  // 维护服务从同一份服务配置读取后台作业参数。
  const maintenance::ServiceConfig &maintenanceConfig() const { return serviceConfig_.maintenance(); }
  // 为新表生成待写入目录的记录，逐表选项由建表入口另行填入。
  TableRecord makeTableRecord(const Uuid &id, std::string_view name, uint64_t createdAtUs) const;
  // 建表写目录前和开表读目录后都要校验布局，可读性校验通过的表仍可能只读。
  Result<TableConfig> tableConfig(const TableRecord &record) const;

  // 让同步接口等待协程返回原类型的结果，包括由上层解释的逐项错误。
  template <typename T>
  T run(CoTask<T> task) {
    // 把任务移交给请求线程池，启动后阻塞调用线程直到结果就绪。
    return std::move(task).scheduleOn(&requestExecutor()).start().get();
  }

 private:
  // 集群文件决定两类存储的路由来源以及新表继承的布局。
  class ClusterConfig : public ConfigBase<ClusterConfig> {
   public:
    // 键记录和表目录使用的集群标识也作为数据集群的缺省值。
    CONFIG_ITEM(key_cluster_id, "");
    // 提供键侧管理服务地址，同集群部署时数据侧也用这份配置。
    CONFIG_OBJ(key_mgmtd, hf3fs::client::MgmtdClientForClient::Config);
    // 留空或与键侧相同都走键侧管理地址，但仍建立独立会话。
    CONFIG_ITEM(chunk_cluster_id, "");  // empty/equal uses key_mgmtd
    // 只有显式指定不同的数据集群时才用这套管理连接参数。
    CONFIG_OBJ(chunk_mgmtd, hf3fs::client::MgmtdClientForClient::Config);
    // 此处的同名配置段描述链表和块布局，逐表内联与键长须保留默认值。
    CONFIG_OBJ(blob_kv, TableConfig);
  };

  // 服务文件集中保存本进程的网络资源、客户端策略及维护参数。
  class ServiceConfig : public ConfigBase<ServiceConfig> {
   public:
    // 集群配置路径不能为空，相对路径以启动时解析出的服务文件目录为基准。
    CONFIG_ITEM(cluster_config, "cluster.toml", [](const auto &path) { return !path.empty(); });
    // 检查周期默认六十秒，启动时设为零会跳过读文件并结束循环，此项不支持热更新。
    CONFIG_ITEM(check_config_interval, 60_s, [](Duration interval) { return interval >= 0_s; });
    // 模板渲染后的日志配置同时供目录准备和日志初始化使用。
    CONFIG_ITEM(log, "INFO:normal; normal=file:path=blobkv_lib.log,async=true");
    // 默认补齐文件日志的父目录，关闭后由部署方提前创建。
    // Create parent directories of file log handlers at startup; false requires them to exist.
    CONFIG_ITEM(create_log_directories, true);
    // 会话描述还会拼入存储角色、容器名和进程号，便于区分同机客户端。
    CONFIG_ITEM(client_name, "blobkv-lib");
    // 首次启用上报时进程保留监控配置副本，单个运行时无法替换它。
    CONFIG_OBJ(monitor, monitor::Monitor::Config);
    // 仅在需要本组启动 IB 时应用设备参数，已有设备沿用原配置。
    CONFIG_OBJ(ib_devices, net::IBDevice::Config);
    // 管理请求的网络上下文和运行时使用的线程池由这份配置创建。
    CONFIG_OBJ(net_client, net::Client::Config);
    // 此处的客户端配置决定请求预算、缓冲区和读写行为。
    CONFIG_OBJ(blob_kv, ClientConfig);
    // 维护循环借用该子配置，生命周期跟随整个服务配置对象。
    CONFIG_OBJ(maintenance, maintenance::ServiceConfig);
    // 键侧默认使用事务存储实现，供目录和键记录等操作使用。
    CONFIG_OBJ(key_store, storage::client::StorageClient::Config, [](storage::client::StorageClient::Config &c) {
      c.set_implementation_type(storage::client::StorageClient::ImplementationType::Txn);
    });
    // 数据侧默认使用 Blob 存储实现，承载打包后的值。
    CONFIG_OBJ(chunk_store, storage::client::StorageClient::Config, [](storage::client::StorageClient::Config &c) {
      c.set_implementation_type(storage::client::StorageClient::ImplementationType::Blob);
    });

   public:
    // 首次加载完成后按 TOML 内容固定监控参数，供后续配置副本校验。
    void pinMonitorConfig() { startupMonitor_ = monitor().toToml(); }
    // 整体校验在配置更新时执行，首次加载尚无启动快照。
    Result<Void> overallValidate() const override {
      // 只有已固定快照且候选监控配置不同才拒绝此次更新。
      if (startupMonitor_ && monitor().toToml() != *startupMonitor_) {
        // 将重启要求作为配置错误传回，后台重载会记录告警。
        return makeError(StatusCode::kConfigInvalidValue, "Monitor configuration requires restarting the process");
      }
      // 未改变已固定的监控设置时允许继续应用服务配置。
      return Void{};
    }

   private:
    // 空值表示仍处于初次装载阶段，固定后按内容比较而非比较对象地址。
    std::optional<toml::table> startupMonitor_;
  };

  // 首次加载依次读两份文件并检查布局和客户端资源能否配合。
  Result<Void> loadConfig();
  // 后台逐文件尝试更新，一份文件失败不阻断另一份检查。
  CoTask<void> tryReloadConfig();
  // 为同步调用选取请求执行器，关闭后拒绝再从网络对象取线程池。
  folly::CPUThreadPoolExecutor &requestExecutor() const;
  // 按集群、管理配置和独立客户端身份启动会话，角色名用于标识会话来源。
  std::shared_ptr<hf3fs::client::MgmtdClientForClient> makeMgmtdClient(
      const std::string &clusterId,
      const hf3fs::client::MgmtdClientForClient::Config &config,
      const ClientId &clientId,
      std::string_view storeRole);

  // 启动到设备准备阶段才取得共享凭据，网络停止后显式释放。
  std::optional<IbRuntime> ibRuntime_;
  // 客户端和重载周期回调借用这里的配置，须晚于使用方销毁。
  ServiceConfig serviceConfig_;
  // 为管理客户端提供连接配置，也为创建和打开表提供布局依据。
  ClusterConfig clusterConfig_;
  // 服务文件位置在构造时确定，后台不再重新解析原始入口。
  const Path configPath_;
  // 首次读取服务文件后固定集群文件位置，后续轮次复用该路径。
  Path clusterConfigPath_;  // Resolved at startup; reload never changes either path.
  // 分别缓存最近读到的服务和集群原文，渲染或校验失败后须读到不同内容才会重试。
  std::pair<std::string, std::string> lastConfig_;
  // 物理主机名用于生成两份客户端身份并标识会话所在机器。
  const std::string physicalHostname_;
  // 容器主机名用于配置模板和会话描述，可能与物理主机名相同。
  const std::string podName_;
  // 固定启动时的模板变量，重载时仍用同一组输入。
  const flat::AppInfo appInfo_;  // Config template inputs.
  // 键存储客户端和对应管理会话使用同一个键侧身份。
  const ClientId keyClientId_;
  // 数据侧另取身份，即使两个存储位于同一集群也不能复用键侧身份。
  const ClientId chunkClientId_;
  // 两套管理连接借用此网络客户端，请求与后台任务也使用其线程池。
  std::unique_ptr<net::Client> netClient_;
  // 键侧存储借用该管理客户端提供的路由，停止存储后才能释放。
  std::shared_ptr<hf3fs::client::MgmtdClientForClient> keyMgmtd_;
  // 同集群时两侧共用管理配置，数据侧仍独立维护路由快照和会话版本。
  std::shared_ptr<hf3fs::client::MgmtdClientForClient> chunkMgmtd_;
  // 对外提供统一的键与数据操作，内部依赖两套管理客户端。
  std::unique_ptr<Client> client_;
  // 持有捕获当前实例的重载任务，关闭时需等待任务退出。
  std::unique_ptr<BackgroundRunner> backgroundRunner_;
  // 标记关闭流程已经开始，仅支持顺序重复关闭，不负责同步并发请求。
  bool closed_ = false;
};

}  // namespace hf3fs::blob_kv::internal
