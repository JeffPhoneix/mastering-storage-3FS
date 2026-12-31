#pragma once

#include <atomic>
#include <memory>

#include "client/mgmtd/MgmtdClientForServer.h"
#include "client/storage/StorageClient.h"
#include "common/logging/LogConfig.h"
#include "common/net/Client.h"
#include "common/net/Server.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/ConfigBase.h"
#include "core/app/ServerAppConfig.h"
#include "core/app/ServerLauncher.h"
#include "core/app/ServerLauncherConfig.h"
#include "core/app/ServerMgmtdClientFetcher.h"
#include "core/new_service/NewCoreService.h"
#include "fdb/HybridKvEngineConfig.h"
#include "meta/base/Config.h"
#include "meta/components/MetaCache.h"
#include "meta/service/MetaOperator.h"
#include "meta_cache_directory/client/CacheClient.h"

namespace hf3fs::meta::server {

// 承接网络服务器的启动和停机钩子，把元数据操作器、管理面和缓存协议接入同一节点。
class MetaServer : public net::Server {
 public:
  // 两阶段应用用此名称标识元数据服务进程。
  static constexpr auto kName = "Meta";
  // 启动器按 META 节点类型向管理服务请求配置模板。
  static constexpr auto kNodeType = flat::NodeType::META;

  // 应用公共配置为普通日志和元数据操作事件分别设置输出。
  struct CommonConfig : public ApplicationBase::Config {
    // 在加载外部配置前建立事件日志所需的默认分类和处理器。
    CommonConfig() {
      using logging::LogConfig;
      log().set_categories({LogConfig::makeRootCategoryConfig(), LogConfig::makeEventCategoryConfig()});
      log().set_handlers({LogConfig::makeNormalHandlerConfig(),
                          LogConfig::makeErrHandlerConfig(),
                          LogConfig::makeFatalHandlerConfig(),
                          LogConfig::makeEventHandlerConfig()});
    }
  };

  // 启动阶段从应用配置取得节点编号，用于构造上报给管理服务的身份。
  using AppConfig = core::ServerAppConfig;
  // 启动器在服务配置可用前就需要客户端参数来联系管理节点。
  struct LauncherConfig : public core::ServerLauncherConfig {
    // 引导客户端沿用服务端默认配置，获取器启动时跳过周期任务，显式刷新路由以查找节点标签。
    LauncherConfig() { mgmtd_client() = hf3fs::client::MgmtdClientForServer::Config{}; }
  };
  // 通过管理服务获取配置模板，并从路由表补齐本节点标签。
  using RemoteConfigFetcher = core::launcher::ServerMgmtdClientFetcher;
  // 把本类的配置类型和启动入口交给通用服务启动器。
  using Launcher = core::ServerLauncher<MetaServer>;

  // 汇集监听组、元数据引擎及各出站客户端的参数，供服务器按阶段创建依赖。
  struct Config : public ConfigBase<Config> {
    // 顶层默认选 FDB，只有嵌套引擎配置未指定内存模式或集群文件时才使用此开关。
    CONFIG_ITEM(use_memkv, false);

    // 网络基类按这里的服务名把注册对象分配到对应监听组。
    CONFIG_OBJ(base, net::Server::Config, [](net::Server::Config &c) {
      // 分别建立元数据业务和核心控制服务的监听组。
      c.set_groups_length(2);
      // 第一个组沿用默认 RDMA 传输，在 8000 端口接收业务请求。
      c.groups(0).listener().set_listen_port(8000);
      // 严格注册 MetaSerde 时必须有监听组声明该名称。
      c.groups(0).set_services({"MetaSerde"});

      // 控制服务使用 TCP，连接不依赖业务组的 RDMA 传输。
      c.groups(1).set_network_type(net::Address::TCP);
      // 把控制请求分流到独立的 9000 端口。
      c.groups(1).listener().set_listen_port(9000);
      // 让控制请求使用独立线程池，减少业务组繁忙时的排队影响。
      c.groups(1).set_use_independent_thread_pool(true);
      // 将 Core 配置接口绑定到第二组。
      c.groups(1).set_services({"Core"});
    });
    // Reduce GRV latency by skipping the log-system liveness check. Under simultaneous faults and clock
    // anomalies, reads may observe an older committed version. Set false to require strict causal reads.
    // 顶层业务库默认允许跳过日志系统存活检查来缩短取读版本的等待，控制库另用安全选项。
    CONFIG_OBJ(fdb, kv::fdb::FDBConfig, [](kv::fdb::FDBConfig &cfg) { cfg.set_casual_read_risky(true); });
    // 操作器和接入层共用此配置中的认证、删除限制及缓存策略。
    CONFIG_OBJ(meta, meta::server::Config);
    // 供管理服务通信和跨 Meta 请求转发共用的出站网络配置。
    CONFIG_OBJ(background_client, net::Client::Config);
    // Dedicated Directory RPC/RDMA resources and background cache protocol work.
    // 为缓存目录单独分配连接和工作线程，隔离目录校验与普通转发流量。
    CONFIG_OBJ(cache_directory_client, net::Client::Config, [](net::Client::Config &cfg) {
      // 在收到消息的当前线程解包，省去把解包任务交给处理线程的排队。
      cfg.processor().set_unpack_msg_in_current_thread(true);
      // Keep client-side RDMA socket IO on the IO workers.
      // 事件线程只分派 RDMA 读写任务，由 I/O 工作线程执行。
      cfg.io_worker().set_read_write_rdma_in_event_thread(false);
      // 建立四个事件循环，分担目录连接的事件监听。
      cfg.io_worker().set_num_event_loop(4);
      // Bound failed cache QPs independently of the longer registration/probe RPC budget.
      // 将队列对的传输重试计数设为二，避免把整个 RPC 等待预算耗在失效连接上。
      cfg.io_worker().ibsocket().set_retry_cnt(2);
      // Directory reads are timed by meta_cache.validate_latency; skip the per-read RDMA distributions.
      // 目录校验已有耗时统计，关闭每次 RDMA 读写的额外延迟采样。
      cfg.io_worker().ibsocket().set_record_rdma_latency(false);
      // 每个目标地址的连接集合最多保留十六条连接。
      cfg.io_worker().transport_pool().set_max_connections(16);
      // 为套接字读写提供四个 I/O 工作线程。
      cfg.thread_pool().set_num_io_threads(4);
      // 另配两个处理线程承接目录客户端的消息处理任务。
      cfg.thread_pool().set_num_proc_threads(2);
    });
    // 独立 Meta 进程另建运行期管理客户端，默认自动发心跳、刷新路由，不续期普通客户端会话。
    CONFIG_OBJ(mgmtd_client, ::hf3fs::client::MgmtdClientForServer::Config);
    // 主存储客户端与可选的垃圾回收客户端共用以下重试默认值。
    CONFIG_OBJ(storage_client, storage::client::StorageClient::Config, [](storage::client::StorageClient::Config &cfg) {
      // 存储批量请求的首轮超时为两秒，重试前的等待会扣除本轮请求耗时。
      cfg.retry().set_init_wait_time(2_s);
      // 单轮预算按倍数增长，默认上限为五秒，还受剩余总预算限制。
      cfg.retry().set_max_wait_time(5_s);
      // 从首轮起共用五秒预算，连接超时且放大倍数大于一时可放宽一次。
      cfg.retry().set_max_retry_time(5_s);
      // 目标连续失败一次即达到进入冷却的阈值，后续选路可避开它。
      cfg.retry().set_max_failures_before_failover(1);
    });
    // Number of extra StorageClient instances dedicated to GC chunk removal (all built from the same
    // storage_client config). When > 0, GC round-robins chunk deletions across these clients while the
    // registered client keeps serving reads (sync/length queries, statFs, chain allocation), so deletion
    // bursts no longer starve reads of network resources. When 0 (default), GC shares the single
    // registered client and there is no behavior change.
    // 零表示删除块也用主客户端，正值指定额外创建多少个专用客户端供回收任务轮选。
    CONFIG_ITEM(num_gc_storage_clients, 0u);
    // Keep the same causal-read policy for either FDB configuration source.
    // 嵌套配置启用内存模式或给出 FDB 集群文件时整组优先，不与顶层参数拼接。
    CONFIG_OBJ(kv_engine, kv::HybridKvEngineConfig, [](kv::HybridKvEngineConfig &cfg) {
      // 两种配置来源默认采用相同的业务读版本策略。
      cfg.fdb().set_casual_read_risky(true);
    });
  };

  // 借用调用者的配置并初始化网络基类，依赖服务在启动阶段创建。
  MetaServer(const Config &config);
  // 在派生成员销毁前执行停机钩子，允许调用者已显式停机。
  ~MetaServer() override;

  // 两阶段应用完成 setup 后走此入口，所有服务组启动成功才返回成功，普通错误返回前先停机。
  Result<Void> start(const flat::AppInfo &info = {});
  // Injection supports HybridKvEngine or MemKVEngine so control reads cannot
  // silently inherit an unknown database's risky read-version policy.
  // 接收共享的底层引擎，缓存初始化会检查它能否提供安全的控制事务。
  Result<Void> start(const flat::AppInfo &info, std::shared_ptr<kv::IKVEngine> kvEngine);
  // 接管已启动的出站网络客户端，并把传入的管理客户端包装成服务端接口。
  Result<Void> start(const flat::AppInfo &info,
                     std::unique_ptr<net::Client> client,
                     std::shared_ptr<::hf3fs::client::MgmtdClient> mgmtdClient);

  // set up meta server.
  // 监听组开始处理请求前完成路由、缓存、操作器和 RPC 服务的装配。
  Result<Void> beforeStart() final;

  // tear down meta server.
  // 在网络组停止前通知操作器退出，并等待管理客户端停止后台活动。
  Result<Void> beforeStop() final;
  // 各服务组停妥后收尾后台任务，此时基类线程池仍可执行清理协程。
  Result<Void> afterStop() final;

  // For the exiting production process only: stopping leaks the retained
  // metadata cache to the OS instead of freeing a full cache entry by entry,
  // which takes minutes. Tests and embedded servers keep the ordinary release.
  // 只在进程即将退出的场景启用，后续停机保留缓存引用以跳过逐项释放。
  static void abandonCacheOnStop() { abandonCacheOnStop_.store(true, std::memory_order_relaxed); }

 private:
  friend class MetaServerTestHelper;
  friend class MetaCacheConfigTestHelper;
  // Binds control work to Hybrid's safe control engine (or the same injected
  // MemKV store), then wraps the business engine to register its write sets.
  // 为目录协议选定控制引擎，启动校验和写入组件后包装业务事务。
  CoTryTask<void> setupCache();
  // 订阅缓存热配置，并在指定执行器上启动重新开放缓存读所需的版本刷新任务。
  Result<Void> startCacheRefresh(CPUExecutorGroup &executor);

  // 进程内各实例共用这个单向开关，默认正常析构缓存，原子值只传递退出策略。
  static inline std::atomic<bool> abandonCacheOnStop_{false};

  // 配置由外层应用持有，热更新回调和各客户端都依赖其生命周期。
  const Config &config_;

  // afterStop stops workers without destroying borrowed dependencies. Reverse
  // member destruction releases the cache-aware engine and MetaCache before
  // CacheClient, then its network client and independently owned base engine,
  // which also owns the safe control database when using Hybrid/FDB.
  // 单独保留未包装的引擎，确保目录客户端借用的控制库在它销毁前一直有效。
  std::shared_ptr<kv::IKVEngine> baseKvEngine_;
  // 独占目录 RPC 和 RDMA 网络资源，其后台线程池还运行版本刷新任务。
  std::unique_ptr<net::Client> cacheDirectoryClient_;
  // 持有目录写入器、校验器和读会话接口，停机时先停任务再按成员逆序销毁对象。
  std::unique_ptr<meta_cache_directory::client::CacheClient> cacheClient_;
  // 本地缓存由操作器和刷新任务共享，内部借用目录校验器。
  std::shared_ptr<MetaCache> metaCache_;
  // 记录周期任务及取消状态，停机时用它等待刷新协程释放缓存引用。
  std::unique_ptr<BackgroundRunner> cacheRefreshRunner_;
  // 持有配置回调的注册凭据，重置时从配置树移除回调。
  std::unique_ptr<ConfigCallbackGuard> cacheConfigGuard_;
  // 启动初期接收原始引擎，缓存装配后改为跟踪写集的业务引擎。
  std::shared_ptr<kv::IKVEngine> kvEngine_;
  // 管理 RPC 和跨节点转发共用的网络客户端，须晚于这两类调用停止。
  std::unique_ptr<net::Client> backgroundClient_;
  // 维护节点心跳和路由快照，存储客户端和来源策略也会访问它。
  std::shared_ptr<::hf3fs::client::MgmtdClientForServer> mgmtdClient_;
  // 主客户端承担存储查询，未配置独立回收客户端时还负责删块。
  std::shared_ptr<::hf3fs::storage::client::StorageClient> storageClient_;
  // Extra clients dedicated to GC chunk removal (Config::num_gc_storage_clients). Empty by default.
  // 这里只保存额外创建的实例，停机遍历时不会重复停止共享的主客户端。
  std::vector<std::shared_ptr<::hf3fs::storage::client::StorageClient>> gcStorageClients_;
  // 独占业务操作器，注册到服务组的 MetaSerdeService 只保存它的引用。
  std::unique_ptr<MetaOperator> metaOperator_;
  // 新式 Core 服务由服务器与服务组共享，管理客户端的配置回调只捕获弱引用。
  std::shared_ptr<core::NewCoreService> coreService_;
};

}  // namespace hf3fs::meta::server
