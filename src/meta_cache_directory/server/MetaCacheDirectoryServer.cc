#include "MetaCacheDirectoryServer.h"

#include <algorithm>
#include <fmt/format.h>
#include <folly/experimental/coro/BlockingWait.h>

#include "MetaCacheDirectoryService.h"
#include "fbs/mgmtd/HeartbeatInfo.h"
#include "stubs/common/RealStubFactory.h"
#include "stubs/mgmtd/MgmtdServiceStub.h"

namespace hf3fs::meta_cache_directory::server {

// 两阶段应用创建服务器时先让网络基类按配置建立服务组。
MetaCacheDirectoryServer::MetaCacheDirectoryServer(const Config &config)
    // 基类只接收网络部分，负责后续监听和线程池启停。
    : net::Server(config.base()),
      // 保留整份配置引用，供业务任务持续读取热更新参数。
      config_(config) {}

// 显式停机和析构共用基类的幂等停止入口，避免重复退役。
MetaCacheDirectoryServer::~MetaCacheDirectoryServer() { stopAndJoin(); }

// 网络组已完成准备但尚未开始监听，此时装配请求依赖并注册服务。
Result<Void> MetaCacheDirectoryServer::beforeStart() {
  // This daemon consumes live remote configuration through NewCoreService.
  // It must be launched by TwoPhaseApplication, which supplies the application.
  // 远程配置需要应用对象提供运行中的配置入口。
  if (!appInfo().app) {
    // 缺少启动器注入的应用指针时拒绝继续装配。
    return makeError(StatusCode::kInvalidArg, "Meta Cache Directory requires an application launcher");
  }
  // 节点号既决定分片分配也用于管理心跳。
  if (!appInfo().nodeId) {
    // 无有效身份时无法确定本机归属。
    return makeError(StatusCode::kInvalidArg, "Meta Cache Directory requires a node ID");
  }
  // 后续分片规划和后台任务共用这一业务配置。
  const auto &service = config_.service();
  // 即使只想读取健康状态，分片安装和恢复仍需要可写控制库。
  if (service.fdb().clusterFile().empty() || service.fdb().readonly())
    // 这里只检查集群文件路径是否为空及只读标志，尚未验证文件或数据库是否可访问。
    return makeError(StatusCode::kInvalidArg, "directory requires writable FDB");

  // 统计声明目录服务的网络组数，用于排除缺失或重复绑定。
  size_t directoryGroups = 0;
  // 保存匹配组的下标，后续只为它设置会话任务分派器。
  size_t directoryGroup = 0;
  // 收集实际端点供每张表构造可发布的远程描述符。
  net::AddressList addresses;
  // 遍历配置中的所有组，允许目录组位于非默认位置。
  for (size_t index = 0; index < config_.base().groups_length(); ++index) {
    // 用相同下标关联配置和网络基类已准备的组对象。
    const auto &group = config_.base().groups(index);
    // 仅目录协议对应的组能成为表访问入口。
    if (group.services().contains("MetaCacheDirectorySerde")) {
      // 即使出现重复绑定也继续计数，遍历后统一拒绝歧义。
      ++directoryGroups;
      // 记录当前匹配位置，唯一性通过后才能使用。
      directoryGroup = index;
      // 客户端将通过描述符直接读取版本字，普通套接字组无法满足要求。
      if (group.network_type() != net::Address::RDMA)
        // 命中错误传输类型立即中断启动。
        return makeError(StatusCode::kInvalidConfig, "directory requires an RDMA service group");
      // 从已准备的网络组获取地址列表，避免只发布配置端口。
      addresses = net::AddressList::from(groups()[index]->addressList());
    }
  }

  // 要求目录组唯一且至少有一个可发布地址。
  if (directoryGroups != 1 || addresses.empty())
    // 缺少可明确定位的端点时禁止创建服务描述符。
    return makeError(StatusCode::kInvalidConfig, "directory requires a nonempty RDMA service endpoint list");
  // 轮转分配依赖全局一致的节点序列。
  if (service.cache_nodes().empty())
    // 空列表无法推导任何分片归属。
    return makeError(StatusCode::kInvalidConfig, "cache_nodes must list the directory node IDs");
  // 按启动器提供的节点号计算本机逻辑分片清单。
  const auto owned = service.ownedShards(appInfo().nodeId);
  // 未列入轮转或没有分到编号的节点都不启动目录。
  if (owned.empty())
    // 把无归属的节点号带回配置错误，便于核对节点列表。
    return makeError(StatusCode::kInvalidConfig, fmt::format("node {} does not own any cache shard", appInfo().nodeId));
  // 按共享参数分组，后续内存分配次数取决于组数。
  const auto tables = service.ownedShardTables(appInfo().nodeId);
  XLOGF(INFO,
        "Cache directory memory plan: node={} shards={} tables={} table_bytes={} total_table_bytes={}",
        appInfo().nodeId,
        owned.size(),
        tables.size(),
        Layout::shardBytes(),
        tables.size() * Layout::shardBytes());

  // 从集群配置创建混合引擎并由服务器持有底层数据库。
  kvEngine_ = kv::HybridKvEngine::fromFdb(service.fdb(), "meta_cache_directory");
  // Lifecycle observations and recovery bounds always use the safe control DB,
  // even if the service's business FDB configuration enables risky reads.
  // 单独选择安全控制引擎，为生命周期和令牌屏障取得新鲜读版本。
  control_ = std::make_unique<ControlStore>(kvEngine_->controlEngine());

  // 按逻辑分片数预留生命周期对象位置，共表不会减少控制循环数。
  shards_.reserve(owned.size());
  // Several logical shards may share one table and registration state machine;
  // each still runs its own lifecycle against its own control record.
  // 每组分配一份注册内存和一套受互斥锁保护的登记状态。
  for (const auto &table : tables) {
    // 传入同一组端点、所属编号以及整张表共享的两项准入限制。
    auto state = DirectoryShard::create(addresses, table, service.max_registrations(), service.max_clients());
    // 分配失败时记录第一片编号和整机预估内存以定位失败组。
    if (!state) {
      XLOGF(ERR,
            "Cache directory table allocation failed: node={} first_shard={} table_bytes={} total_table_bytes={} "
            "error={}",
            appInfo().nodeId,
            table.front(),
            Layout::shardBytes(),
            tables.size() * Layout::shardBytes(),
            state.error());
    }
    // 错误直接终止启动，尚未进入发布控制记录的阶段。
    RETURN_ON_ERROR(state);
    // 组内每个逻辑编号仍对应独立的控制键和候选身份状态。
    for (auto shardId : table)
      // 引用同一物理表及节点健康快照，分片循环由服务器持有。
      shards_.push_back(std::make_unique<ShardLifecycle>(*state, shardId, *control_, fdbHealth_, service));
  }

  // 为访问管理服务建立独立的出站网络客户端。
  backgroundClient_ = std::make_unique<net::Client>(config_.service().background_client());
  // 网络启动失败时不构造依赖它的管理连接。
  RETURN_ON_ERROR(backgroundClient_->start());
  // 每次创建管理存根上下文时把目标地址交给出站客户端。
  auto ctxCreator = [this](net::AddressList addrs) { return backgroundClient_->serdeCtx(std::move(addrs)); };
  // 以当前集群身份、真实存根工厂和运行期参数创建管理客户端。
  mgmtdClient_ = std::make_shared<hf3fs::client::MgmtdClient>(
      appInfo().clusterId,
      std::make_unique<stubs::RealStubFactory<mgmtd::MgmtdServiceStub>>(std::move(ctxCreator)),
      config_.service().mgmtd_client());
  // 先设置节点信息再启动自动心跳，避免首次上报缺失身份。
  mgmtdClient_->setAppInfoForHeartbeat(appInfo());
  // 核心服务通过应用更新配置，并借管理客户端校验配置管理权限。
  coreService_ = std::make_shared<core::NewCoreService>(appInfo().app, core::configAdminValidator(mgmtdClient_));
  // 通知回调仅捕获弱引用，避免通过管理客户端延长核心服务寿命。
  std::weak_ptr<core::NewCoreService> core = coreService_;
  // 管理端下发配置正文和说明后，由核心服务执行实际更新。
  mgmtdClient_->setServerConfigListener([core](const String &content, const String &description) -> Result<Void> {
    // 成功提升弱引用后，服务在本次调用期间保持存活。
    if (auto service = core.lock()) {
      // 把更新结果原样反馈给管理客户端。
      return service->updateConfig(content, description);
    }
    // 服务已经释放时明确报告更新失败。
    return makeError(StatusCode::kConfigUpdateFailed, "Meta Cache Directory core service stopped");
  });
  // 心跳读取配置状态时也通过弱引用访问核心服务。
  mgmtdClient_->setServerConfigStatusGetter([core] {
    // 仅为本次状态读取临时持有服务。
    auto service = core.lock();
    // 无服务可查时回报默认正常状态，此路径不执行配置写入。
    return service ? service->getConfigStatus() : ConfigStatus::NORMAL;
  });

  // 使用目录节点专属的心跳载荷标明服务类型。
  mgmtdClient_->updateHeartbeatPayload(flat::MetaCacheDirectoryHeartbeatInfo{});
  // 选取后台执行器启动管理任务，同步等待启动协程返回。
  folly::coro::blockingWait(mgmtdClient_->start(&tpg().bgThreadPool().randomPick()));
  // 等待一次非强制路由刷新，失败则停止后续服务注册。
  RETURN_ON_ERROR(folly::coro::blockingWait(mgmtdClient_->refreshRoutingInfo(false, "meta_cache_directory_startup")));

  // The RDMA group registers this service for both dispatch tables and the
  // listener owns IBConnect + IOWorker socket adoption. The service keeps every
  // shard's MR and state machine alive until sockets have drained.
  // 为全部本机逻辑分片初始化会话存储，保护时长在构造时确定。
  readSessions_ = std::make_shared<ReadSessionStore>(owned, service.read_session_ttl());
  // Groups of 8 threads, each with its own executor; never more groups than threads.
  // 上报和查询共用独立的协程池配置。
  const auto &poolConfig = service.read_session_pool();
  // 按初始线程数除以八向下取整，线程不足八个也分配一组。
  const auto executorGroups = std::max<uint32_t>(1, poolConfig.threads_num() / 8);
  // 固定执行组数，池内任务与目录登记请求分开调度。
  readSessionPool_ = std::make_unique<DynamicCoroutinesPool>(poolConfig, "ReadSession", executorGroups);
  // 确认池启动成功后才允许网络组取得其指针。
  RETURN_ON_ERROR(readSessionPool_->start());
  // 只给已验证的目录组安装按消息选择协程池的回调。
  groups()[directoryGroup]->setCoroutinesPoolGetter(
      // 由服务器持有池，回调返回借用指针直至网络组停止。
      [this](const serde::MessagePacket<> &packet) -> DynamicCoroutinesPool * {
        // 同时匹配服务号和方法号，只有会话上报及查询进入该池。
        return MetaCacheDirectoryService::usesReadSessionPool(packet.serviceId, packet.methodId)
                   ? readSessionPool_.get()
                   : nullptr;
      });
  // 构造请求分派所需的逻辑编号到表对象的映射。
  MetaCacheDirectoryService::ShardMap contexts;
  // 为每个生命周期保留一个路由位置。
  contexts.reserve(shards_.size());
  // 复制表的共享引用，使服务不依赖生命周期对象本身处理请求。
  for (const auto &shard : shards_) contexts.emplace(shard->shard(), shard->table());
  // 严格按服务名注册目录接口，匹配失败时不回落到其他组。
  RETURN_ON_ERROR(addSerdeService(std::make_unique<MetaCacheDirectoryService>(
                                      std::move(contexts),
                                      [this] {
                                        // 每批按当前配置检查本机时间戳，探测本身不发起 FDB 事务。
                                        return fdbHealth_.check(config_.service().health_timeout(),
                                                                config_.service().control_check_interval());
                                      },
                                      readSessions_),
                                  true));
  // 同样严格绑定核心配置接口，注册失败由网络启动流程接收。
  RETURN_ON_ERROR(addSerdeService(coreService_, true));
  // 依赖已就绪，返回后由网络基类逐组开始监听。
  return Void{};
}

// 全部服务组已启动，允许分片控制循环发布可访问的地址。
Result<Void> MetaCacheDirectoryServer::afterStart() {
  // The RPC service must listen before the lifecycle loop may install WRITE_ONLY.
  // Initial standby, activation and all later recoveries use this same loop.
  // 在任何分片开始安装前统一建立节点健康宽限期。
  fdbHealth_.start(config_.service().control_check_interval());
  // 复用服务器后台线程池调度各片任务和会话清扫。
  backgroundRunner_ = std::make_unique<BackgroundRunner>(tpg().bgThreadPool());
  // 每个逻辑分片独立安排控制与登记恢复。
  for (auto &shard : shards_) {
    // 启动成功只表示任务已安排，分片仍需经过控制库确认。
    const auto started = shard->startBackground(*backgroundRunner_);
    // 任一片无法安排完整后台任务时按致命启动错误处理。
    XLOGF_IF(FATAL, !started, "Failed to start directory background tasks for shard {}", shard->shard());
  }
  // 另起一个周期任务清扫本机所有分片的读会话表。
  const auto started = backgroundRunner_->start(
      "ReadSessionSweep",
      // 捕获存储的共享引用，使一次清扫期间数据始终有效。
      [store = readSessions_]() -> CoTask<void> {
        // 以本轮启动时钟时间回收过期条目，查询无需等待清扫。
        store->sweep(BootClock::now());
        co_return;
      },
      // 每轮完成后由执行器读取最新清扫间隔。
      config_.service().read_session_sweep_interval_getter());
  // 清扫任务未能注册时终止启动。
  XLOGF_IF(FATAL, !started, "Failed to start the read-session sweep");
  // 此时后台工作已安排，尚不要求所有分片均已激活。
  return Void{};
}

// 基类停止网络组之前先让控制循环自行处理可能已经提交的操作。
Result<Void> MetaCacheDirectoryServer::beforeStop() {
  // Each lifecycle finishes its own retirement before returning. Keep the RPC
  // service, tables and FDB alive while stopAll joins all control and cleanup
  // work, including unknown control submissions. No separate shutdown driver
  // competes with the lifecycle loop.
  // 先通知所有分片再统一等待，避免逐片串行等待安全窗口。
  for (auto &shard : shards_) shard->stopping();
  // 启动未走到创建执行器时无需等待后台任务。
  if (backgroundRunner_) {
    // stopAll 取消周期等待，控制循环仍会重试未确认的退役，等待期间网络组尚未停止。
    folly::coro::blockingWait(backgroundRunner_->stopAll());
    // 所有后台任务退出后释放调度器，网络组随后才会停止。
    backgroundRunner_.reset();
  }
  // 返回给基类，由它逐组停止网络服务。
  return Void{};
}

// 各网络组已停止，此时可以拆除控制循环借用的依赖。
Result<Void> MetaCacheDirectoryServer::afterStop() {
  // 清除生命周期与配置回调，表的最终释放仍取决于共享引用。
  shards_.clear();
  // The RPC service has stopped; drain any read-session request still queued or running.
  // 兼容在会话池创建前就退出的启动流程。
  if (readSessionPool_) {
    // 请求会话池停止并等待工作协程退出，此处未向网络基类传播池的返回状态。
    readSessionPool_->stopAndJoin();
    // 此后网络组不会再通过回调取得池指针。
    readSessionPool_.reset();
  }
  // 释放服务器持有的会话存储引用。
  readSessions_.reset();
  // 先销毁借用数据库的控制事务工厂。
  control_.reset();
  // 再释放混合引擎持有的数据库资源。
  kvEngine_.reset();
  // 只有创建过管理客户端才需要停止自动任务。
  if (mgmtdClient_) {
    // 等待心跳和路由任务退出，此时出站网络仍可用。
    folly::coro::blockingWait(mgmtdClient_->stop());
    // 解除服务器对管理客户端的持有。
    mgmtdClient_.reset();
  }
  // 处理只完成部分启动时可能尚未创建出站客户端的情形。
  if (backgroundClient_) {
    // 停止出站连接并等待客户端线程退出。
    backgroundClient_->stopAndJoin();
    // 最后释放提供管理存根上下文的网络对象。
    backgroundClient_.reset();
  }
  // 基类接下来可以停止服务器线程池。
  return Void{};
}

}  // namespace hf3fs::meta_cache_directory::server
