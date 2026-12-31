#pragma once

#include <memory>
#include <utility>
#include <vector>

#include "FdbHealth.h"
#include "MetaCacheDirectoryConfig.h"
#include "MetaCacheDirectoryService.h"
#include "ShardLifecycle.h"
#include "common/app/ApplicationBase.h"
#include "common/net/Server.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/DynamicCoroutinesPool.h"
#include "core/app/ServerAppConfig.h"
#include "core/app/ServerLauncher.h"
#include "core/app/ServerLauncherConfig.h"
#include "core/app/ServerMgmtdClientFetcher.h"
#include "core/new_service/NewCoreService.h"
#include "fdb/HybridKvEngine.h"

namespace hf3fs::meta_cache_directory::server {

// Hosts the directory shards assigned to this node. Every shard has its own
// control record and lifecycle state machine (ShardLifecycle) over an RDMA
// table (DirectoryShard). The RPC service listens before any shard is
// installed. Planned shutdown asks each lifecycle to retire, joins its loop and
// registration cleanup, then drains sockets before releasing the MRs. Unconfirmed retirement keeps
// resources alive; forced termination is a crash.
// 在网络服务组的启停钩子内管理目录表、控制事务、读会话及管理连接。
class MetaCacheDirectoryServer : public net::Server {
 public:
  // 两阶段应用用该名称初始化进程公共组件。
  static constexpr auto kName = "MetaCacheDirectory";
  // 启动器以目录节点类型加载对应的身份和服务配置。
  static constexpr auto kNodeType = flat::NodeType::META_CACHE_DIRECTORY;

  // 复用应用层日志、内存等公共参数。
  using CommonConfig = ApplicationBase::Config;
  // 节点和集群信息采用通用服务器应用配置。
  using AppConfig = core::ServerAppConfig;
  // 第一阶段启动器需要先取得管理连接配置才能加载服务配置。
  struct LauncherConfig : core::ServerLauncherConfig {
    // 以服务端管理客户端的默认值初始化引导连接。
    LauncherConfig() { mgmtd_client() = hf3fs::client::MgmtdClientForServer::Config{}; }
  };

  // 启动阶段通过管理服务获取远程配置模板。
  using RemoteConfigFetcher = core::launcher::ServerMgmtdClientFetcher;
  // 将目录节点类型及配置接口交给通用启动器。
  using Launcher = core::ServerLauncher<MetaCacheDirectoryServer>;

  // 将网络组设置和目录业务参数组合为应用的服务器配置。
  struct Config : ConfigBase<Config> {
    // 网络基类据此创建线程池和两个默认服务组。
    CONFIG_OBJ(base, net::Server::Config, [](net::Server::Config &config) {
      // 默认由八个处理线程承担请求执行。
      config.thread_pool().set_num_proc_threads(8);
      // 配置四个网络输入输出线程供服务组使用。
      config.thread_pool().set_num_io_threads(4);
      // 预留四个后台线程承载管理客户端和分片任务。
      config.thread_pool().set_num_bg_threads(4);
      // 请求处理采用四路分组的受限后进先出调度。
      config.thread_pool().set_proc_thread_pool_stratetry(CPUExecutorGroup::ExecutorStrategy::GROUP_4_LIFO_THROTTLED);
      // 网络线程通过共享队列领取工作。
      config.thread_pool().set_io_thread_pool_stratetry(CPUExecutorGroup::ExecutorStrategy::SHARED_QUEUE);
      // 后台线程同样共享待执行任务。
      config.thread_pool().set_bg_thread_pool_stratetry(CPUExecutorGroup::ExecutorStrategy::SHARED_QUEUE);
      // 将目录数据访问和核心管理接口分到两个监听组。
      config.set_groups_length(2);
      // 目录组默认运行四个网络事件循环。
      config.groups(0).io_worker().set_num_event_loop(4);
      // 允许事件线程直接执行远程内存读写工作。
      config.groups(0).io_worker().set_read_write_rdma_in_event_thread(true);
      // 收到消息时在当前线程解包，再按方法选择执行路径。
      config.groups(0).processor().set_unpack_msg_in_current_thread(true);
      // 这里只设默认端口，分片描述符取自网络组准备完成后的实际地址列表。
      config.groups(0).listener().set_listen_port(8040);
      // 目录接口必须能为客户端提供远程读连接。
      config.groups(0).set_network_type(net::Address::RDMA);
      // 按序列化服务名绑定目录方法，启动阶段会核对唯一性。
      config.groups(0).set_services({"MetaCacheDirectorySerde"});
      // 客户端通过独立的 TCP 监听端口访问 Core 服务。
      config.groups(1).set_network_type(net::Address::TCP);
      // 管理服务使用独立的默认监听端口。
      config.groups(1).listener().set_listen_port(9040);
      // 让管理请求使用网络基类的另一套线程池。
      config.groups(1).set_use_independent_thread_pool(true);
      // 核心配置服务按此名称严格匹配管理组。
      config.groups(1).set_services({"Core"});
    });
    // 目录运行期管理客户端有别于加载初始配置的引导客户端。
    CONFIG_OBJ(service, MetaCacheDirectoryConfig, [](MetaCacheDirectoryConfig &config) {
      // 定期从管理服务更新路由视图。
      config.mgmtd_client().set_enable_auto_refresh(true);
      // 自动发送包含本节点信息的服务器心跳。
      config.mgmtd_client().set_enable_auto_heartbeat(true);
      // 本进程以服务器身份工作，关闭客户端会话自动续期。
      config.mgmtd_client().set_enable_auto_extend_client_session(false);
    });
  };

  // 构造时借用应用配置，配置对象需覆盖服务器运行期。
  explicit MetaCacheDirectoryServer(const Config &config);
  // 在派生成员仍存活时触发停止并等待收尾。
  ~MetaCacheDirectoryServer() override;

  // 服务组启动前验证拓扑、分配物理表并完成服务注册。
  Result<Void> beforeStart() override;
  // 全部监听就绪后才允许后台任务向控制库发布分片。
  Result<Void> afterStart() override;
  // 网络组停机前等待已尝试安装的候选确认退役，并等待所有扫描任务退出。
  Result<Void> beforeStop() override;
  // 网络组停止后依次收回执行池和外部连接。
  Result<Void> afterStop() override;

 private:
  // 保存配置引用，探测和后台循环可读取最新热更新值。
  const Config &config_;
  // 提供管理客户端所用的出站网络上下文。
  std::unique_ptr<net::Client> backgroundClient_;
  // 负责运行期心跳、路由刷新及服务器配置通知。
  std::shared_ptr<hf3fs::client::MgmtdClient> mgmtdClient_;
  // 持有应用配置更新入口，管理客户端回调通过弱引用访问。
  std::shared_ptr<core::NewCoreService> coreService_;
  // Owns the safe control database borrowed by control_; afterStop destroys
  // shard lifecycles and ControlStore before releasing this engine.
  // 持有安全控制数据库，须晚于引用它的控制存储释放。
  std::shared_ptr<kv::HybridKvEngine> kvEngine_;
  // 全节点复用事务工厂，各分片按自己的控制键读写。
  std::unique_ptr<ControlStore> control_;
  // One shared timestamp for all shards, independent of their table/state.
  // 各片读成功都可刷新此快照，批量探测每次只读一次。
  FdbHealth fdbHealth_;
  // One lifecycle per logical shard; several may share one DirectoryShard
  // (one table and registration state machine) when shards_per_table > 1.
  // 每项对应一个逻辑分片，生命周期对象借用本服务器的控制和健康状态。
  std::vector<std::unique_ptr<ShardLifecycle>> shards_;
  // Read sessions of every owned shard; shared with the RPC service.
  // 会话按逻辑分片维护，即便版本字所在物理表被共用。
  std::shared_ptr<ReadSessionStore> readSessions_;
  // Serves read-session RPCs away from the processor threads; outlives the RPC service.
  // 专供会话上报和查询使用，网络组停止后再等待池退出。
  std::unique_ptr<DynamicCoroutinesPool> readSessionPool_;
  // 统一等待分片控制循环、登记恢复和会话清扫结束。
  std::unique_ptr<BackgroundRunner> backgroundRunner_;
};

}  // namespace hf3fs::meta_cache_directory::server
