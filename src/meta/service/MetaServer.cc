#include "meta/service/MetaServer.h"

#include <folly/experimental/coro/BlockingWait.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "client/mgmtd/RoutingInfo.h"
#include "common/app/AppInfo.h"
#include "common/app/ApplicationBase.h"
#include "common/kv/mem/MemKVEngine.h"
#include "common/utils/Result.h"
#include "core/service/CoreService.h"
#include "fbs/meta/Service.h"
#include "fbs/mgmtd/NodeInfo.h"
#include "fdb/HybridKvEngine.h"
#include "meta/components/ChainAllocator.h"
#include "meta/service/MetaOperator.h"
#include "meta/service/MetaSerdeService.h"
#include "stubs/common/RealStubFactory.h"
#include "stubs/mgmtd/MgmtdServiceStub.h"

namespace hf3fs::meta::server {
namespace {

// The root access policy trusts the Meta hosts themselves. Loopback can only
// originate on this host; the rest comes from the MetaSerde listener addresses
// this process advertises plus every active Meta node in mgmtd routing info.
// 为 root 删除策略汇总可信的 Meta 地址，策略开关决定是否把这批地址并入白名单。
std::vector<std::string> collectRootAccessMetaIps(const std::vector<flat::ServiceGroupInfo> &serviceGroups,
                                                  const std::shared_ptr<client::ICommonMgmtdClient> &mgmtd) {
  // 先纳入整个 IPv4 回环网段，集合同时消除多端口或多来源带来的重复地址。
  std::set<std::string> ips{"127.0.0.0/8"};
  // 本机监听地址和路由表端点共用同一套地址筛选规则。
  auto add = [&](const net::Address &addr) {
    // 跳过没有 IP 的本地套接字和未指定地址，避免把通配监听值当成对端身份。
    if (addr.type != net::Address::UNIX && addr.ip != 0) {
      // 只保存 IP 文本，连接端口不参与网段匹配。
      ips.insert(addr.ipStr());
    }
  };
  // 遍历本机公布的所有 MetaSerde 端点，不限传输类型，也不按远端连接子网过滤。
  for (const auto &addr : flat::extractAddresses(serviceGroups,
                                                 MetaSerde<>::kServiceName,
                                                 std::nullopt,
                                                 /*applyRemoteFilter=*/false)) {
    // 即使路由尚未收录本节点，也能识别它已经公布的地址。
    add(addr);
  }
  // 没有管理客户端时只返回回环网段和本机地址。
  if (mgmtd) {
    // 本轮持有同一份路由快照，快照尚不可用时跳过集群地址补充。
    if (auto routing = mgmtd->getRoutingInfo()) {
      // 从路由中同时按节点状态和服务名称筛选，避免信任其他服务的监听地址。
      auto services = routing->getServiceBy(
          // 依据快照中的节点类型和心跳状态筛选，不在重载时探测对端。
          flat::selectNodeByType(flat::NodeType::META) && flat::selectActiveNode(),
          // 一个节点还可能提供 Core 服务，这里只取元数据 RPC 的端点。
          [](const client::ServiceInfo &service) { return service.name == MetaSerde<>::kServiceName; });
      // 逐个处理匹配到的服务实例，合并不同节点的地址。
      for (const auto &service : services) {
        // 同一服务可能在多块网卡上监听，逐个检查端点。
        for (const auto &addr : service.endpoints) {
          // 将通过筛选的集群地址并入本机地址集合。
          add(addr);
        }
      }
    }
  }
  // 按集合顺序返回去重列表，便于策略重载时比较两次结果。
  return {ips.begin(), ips.end()};
}

}  // namespace

// 先按监听配置构造网络基类，再保留外部配置引用供启动和热更新使用。
MetaServer::MetaServer(const MetaServer::Config &config)
    : net::Server(config.base()),
      config_(config) {}

// 在派生对象仍完整时兜底停机，避免基类析构时已无法调用元数据清理钩子。
MetaServer::~MetaServer() {
  XLOGF(INFO, "Destructor MetaServer");
  // The base destructor runs after these members are gone and can no longer
  // dispatch to our shutdown hooks.
  // 基类只让首个调用者执行清理，重复调用直接返回，不等待其他线程完成停机。
  stopAndJoin();
}

// 统一处理各启动入口返回的错误，回收在失败点之前已启动的组件。
Result<Void> MetaServer::start(const flat::AppInfo &info) {
  // 基类先填入实际监听组信息，再调用 beforeStart，成功后才依次启动服务组。
  auto result = net::Server::start(info);
  // Startup may have launched cache workers before a later component failed.
  // Stop them while their engine, clients and executors are still available.
  // 即便只有部分服务组启动成功，也要趁执行器仍在运行时停止缓存等后台任务。
  if (!result) stopAndJoin();
  // 原样返回启动结果，两阶段应用收到错误后会触发致命日志。
  return result;
}

// 在开始接收 RPC 前依次准备管理连接、事务引擎、存储访问和元数据操作器。
Result<Void> MetaServer::beforeStart() {
  // 注入的网络客户端由调用方预先启动，只有未注入时才在此创建。
  if (!backgroundClient_) {
    // 独立进程的引导客户端留在启动器中，这里另建运行期管理 RPC 和跨节点转发共用的网络。
    backgroundClient_ = std::make_unique<net::Client>(config_.background_client());
    // 网络启动失败就返回，后续桩对象还不能创建可用的调用上下文。
    RETURN_ON_ERROR(backgroundClient_->start());
  }
  // 已有管理客户端时保留其连接和路由状态，跳过默认构造。
  if (!mgmtdClient_) {
    // 桩工厂按目标地址向后台客户端取得调用上下文，捕获的服务器必须活到调用结束。
    auto ctxCreator = [this](net::AddressList addr) { return backgroundClient_->serdeCtx(std::move(addr)); };
    // 把集群标识、真实 RPC 桩工厂和运行期配置交给服务端管理客户端。
    mgmtdClient_ = std::make_shared<::hf3fs::client::MgmtdClientForServer>(
        appInfo().clusterId,
        // 将上下文创建函数移入工厂，供后续管理请求按目标建立调用。
        std::make_unique<stubs::RealStubFactory<mgmtd::MgmtdServiceStub>>(std::move(ctxCreator)),
        config_.mgmtd_client());
  }

  // 在首次心跳前传入节点身份及网络基类刚收集的监听端点。
  mgmtdClient_->setAppInfoForHeartbeat(appInfo());
  // 应用对象可用时通过它管理配置，否则沿用静态配置接口。
  if (appInfo().app) {
    // 新 Core 服务借助管理客户端校验配置管理权限，并把配置更新交给当前应用。
    coreService_ = std::make_shared<core::NewCoreService>(appInfo().app, core::configAdminValidator(mgmtdClient_));
    // 回调只保留弱引用，避免管理客户端与持有校验器的 Core 服务相互保活。
    std::weak_ptr<core::NewCoreService> weakCoreService = coreService_;
    // 注册管理端下发配置的处理函数，把应用更新结果传回管理客户端。
    mgmtdClient_->setConfigListener(
        [weakCoreService](const String &configContent, const String &configDesc) -> Result<Void> {
          // 临时取得强引用覆盖整个更新调用，避免检查之后服务被销毁。
          if (auto coreService = weakCoreService.lock()) {
            // 把配置正文和描述一起交给应用侧更新，原样返回校验或应用错误。
            return coreService->updateConfig(configContent, configDesc);
          } else {
            // 弱引用已失效时明确报告更新失败，避免误报新配置已经生效。
            return makeError(StatusCode::kConfigUpdateFailed, "core service is dead!");
          }
        });
    // 另行提供配置状态查询，供管理客户端填充上报状态。
    mgmtdClient_->setConfigStatusGetter([weakCoreService]() -> ConfigStatus {
      // 仅在本次查询能取得服务强引用时读取实际状态。
      if (auto coreService = weakCoreService.lock()) {
        // 把应用维护的配置状态返回给心跳调用方。
        return coreService->getConfigStatus();
      } else {
        // 服务已销毁时状态查询回退为正常值，此分支不代表配置更新成功。
        return ConfigStatus::NORMAL;
      }
    });
    // Core 按名称注册到首个匹配组，未列出该名称时回退到第一组。
    RETURN_ON_ERROR(addSerdeService(coreService_));
  } else {
    // 没有应用实例时由全局应用接口接收管理端配置推送。
    mgmtdClient_->setConfigListener(ApplicationBase::updateConfig);
    // 旧版 Core 同样使用管理权限校验器，注册后由服务组持有。
    RETURN_ON_ERROR(addSerdeService(std::make_unique<core::CoreService>(core::configAdminValidator(mgmtdClient_))));
  }
  // 在启动心跳任务前选定元数据节点专用的负载类型。
  mgmtdClient_->updateHeartbeatPayload(flat::MetaHeartbeatInfo{});
  // 启动运行期管理客户端的后台任务，此处不以收到首个心跳应答为前提。
  folly::coro::blockingWait(mgmtdClient_->start(&tpg().bgThreadPool().randomPick()));
  // 同步等待一次非强制路由刷新，让依赖路由的存储客户端随后再启动。
  auto mgmtdClientRefreshRes =
      folly::coro::blockingWait(mgmtdClient_->refreshRoutingInfo(/*force=*/false, "meta_server_startup"));
  // 初始路由刷新失败会触发致命日志，无法走普通错误返回路径。
  XLOGF_IF(FATAL, !mgmtdClientRefreshRes, "Failed to refresh initial routing info!");

  // init service groups.
  // 仅在调用方没有提供底层引擎时按配置创建。
  if (!kvEngine_) {
    // 由混合引擎统一选择嵌套或顶层配置，并据此建立内存库或 FDB 连接。
    kvEngine_ = kv::HybridKvEngine::from(config_.kv_engine(), config_.use_memkv(), config_.fdb(), "meta");
  }

  // The cache protocol's write side is not optional: once this binary runs on
  // every meta node, directory shards may be brought up at any time. MemKV
  // supports the same control records and fences, so the cache runs there too.
  // 是否传入根目录布局按配置来源判定，即使注入引擎也不会从其动态类型推断。
  const bool useMemKV =
      kv::HybridKvEngine::selectConfig(config_.kv_engine(), config_.use_memkv(), config_.fdb()).useMemKV;
  // 即使关闭缓存读也要建立写集登记机制，装配失败则禁止启动业务服务。
  RETURN_ON_ERROR(folly::coro::blockingWait(setupCache()));

  // 用主机名生成独立客户端标识，工厂根据配置选择实现并在返回前启动。
  storageClient_ = storage::client::StorageClient::create(ClientId::random(appInfo().hostname),
                                                          config_.storage_client(),
                                                          *mgmtdClient_,
                                                          &tpg().bgThreadPool().randomPick());
  // 工厂无法构造或启动主客户端时返回空指针，这里按致命错误处理。
  XLOGF_IF(FATAL, !storageClient_, "Failed to create storage client!");

  // Optionally create extra clients dedicated to GC chunk removal so deletion bursts don't starve
  // reads. When none are configured, GC shares the registered client (gcStorageClients pool below).
  // 按配置逐个创建删块专用客户端，数量为零时整个循环跳过。
  for (auto i = 0u; i < config_.num_gc_storage_clients(); i++) {
    // 把序号加入客户端标识前缀，使各实例能独立注册路由监听器。
    auto gcClient =
        storage::client::StorageClient::create(ClientId::random(fmt::format("{}-gc-{}", appInfo().hostname, i)),
                                               config_.storage_client(),
                                               *mgmtdClient_,
                                               &tpg().bgThreadPool().randomPick());
    // 任一专用客户端创建失败都会终止进程，不会缩减客户端池继续启动。
    XLOGF_IF(FATAL, !gcClient, "Failed to create GC storage client {}!", i);
    // 服务器保留各专用实例的所有权，便于回收任务停止后逐一关闭。
    gcStorageClients_.push_back(std::move(gcClient));
  }
  // 没有专用实例时给回收器一份主客户端引用，否则复制专用池供操作器接管。
  auto gcStorageClients = gcStorageClients_.empty() ? std::vector{storageClient_} : gcStorageClients_;

  // 取用基类补齐的节点信息，后续转发和来源判定都以此为准。
  auto &appInfo = this->appInfo();
  // 节点编号无效时无法判断请求归属，构造操作器前即触发致命错误。
  XLOGF_IF(FATAL, !appInfo.nodeId, "Invalid nodeId {}", appInfo.nodeId);
  // 把请求执行、后台回收和跨节点转发所需的依赖集中交给操作器。
  metaOperator_ = std::make_unique<MetaOperator>(
      config_.meta(),
      appInfo.nodeId,
      // 业务操作统一通过包装后的引擎创建事务，写入才能参与目录一致性协议。
      kvEngine_,
      mgmtdClient_,
      storageClient_,
      // 将回收用客户端列表移交给操作器，服务器仍持有各实例的共享引用。
      std::move(gcStorageClients),
      // 转发器用本节点编号识别自身，并借助管理路由和后台网络联系其他 Meta 节点。
      std::make_unique<Forward>(config_.meta().forward(), appInfo.nodeId, *backgroundClient_, mgmtdClient_),
      // 让操作器与事务包装层共享同一份本地元数据缓存。
      metaCache_,
      // 读会话管理器借用目录客户端提供的接口，供挂载端上报及垃圾回收前查询。
      &cacheClient_->readSessions());
  // 包装层先借用已构造的操作器，注册后仍要完成操作器初始化才能启动服务组。
  auto metaService =
      // 回调复制本机监听组并共享管理客户端，使重载线程无需借用栈上的节点信息。
      std::make_unique<MetaSerdeService>(*metaOperator_, [serviceGroups = appInfo.serviceGroups, mgmtd = mgmtdClient_] {
        // 每次重载重新获取集群路由，使活跃节点变化能反映到允许列表。
        return collectRootAccessMetaIps(serviceGroups, mgmtd);
      });
  // 先加载 root 来源策略，首次加载失败则不向服务组交付 RPC 对象。
  RETURN_ON_ERROR(metaService->startRootAccess());
  // 只注册到首个列出 MetaSerde 的组，找不到匹配组时返回 kInvalidServiceName。
  RETURN_ON_ERROR(addSerdeService(std::move(metaService), true));

  // init MetaOperator.
  // 默认不传根布局，操作器会跳过文件系统初始化步骤。
  std::optional<Layout> rootLayout;
  // 只有配置选择内存库时才为本次启动提供初始根布局。
  if (useMemKV) {
    // 根布局选用编号为 1 的存储链表，每块 512 KiB，条带宽度为 1。
    rootLayout = Layout::newEmpty(ChainTableId(1), 512 << 10, 1);
  }
  // 等待可选的文件系统初始化、事件跟踪日志打开及回收管理器初始化完成。
  auto result = folly::coro::blockingWait(metaOperator_->init(rootLayout));
  // 初始化失败时跳过 start，若根目录事务已经提交，停机清理不会撤销它。
  if (UNLIKELY(!result)) {
    XLOGF(ERR, "Init MetaOperator failed with {}", result.error().describe());
    // 把失败交还外层启动入口，由它统一停止已启动的依赖。
    RETURN_ON_ERROR(result);
  }

  // 在服务组开始接收请求前启动分发器、会话管理、垃圾回收及链分配等任务。
  metaOperator_->start(tpg().bgThreadPool());

  // 依赖已就绪，基类可以继续启动各组的处理器和监听器。
  return Void{};
}

// 分离控制事务和业务事务，先建立目录协议，再让业务引擎跟踪缓存相关写入。
CoTryTask<void> MetaServer::setupCache() {
  // 借用同一份缓存配置来构造目录客户端、本地缓存和刷新任务。
  const auto &config = config_.meta().meta_cache();
  XLOGF(INFO,
        "Starting meta cache client: {} bytes in {} shards, {} bytes in {} shards for listing pages, cached reads {}",
        config.capacity_bytes(),
        config.shards(),
        config.list_capacity_bytes(),
        config.list_shards(),
        config.enable_read() ? "enabled" : "disabled");

  // Hybrid owns the business databases and a separate safe control database.
  // Direct MemKV injection shares its existing store; a new one would split
  // the lifecycle fences from the business transactions they must protect.
  // 替换业务引擎之前保留原引擎，确保借出的控制库不会随指针替换而失效。
  baseKvEngine_ = kvEngine_;
  // 这里只借用控制引擎，实际对象的生命周期由原引擎维持。
  kv::IKVEngine *controlEngine = nullptr;
  // 混合引擎知道实际后端，可为控制事务选择安全的读版本来源。
  if (auto *hybrid = dynamic_cast<kv::HybridKvEngine *>(baseKvEngine_.get())) {
    // FDB 后端按需创建独立控制库并跳过风险读选项，内存后端复用原库。
    controlEngine = &hybrid->controlEngine();
  // 直接注入的内存库无需另建控制连接。
  } else if (auto *mem = dynamic_cast<kv::MemKVEngine *>(baseKvEngine_.get())) {
    // 让控制记录与业务写入落在同一内存库，避免两套状态彼此不可见。
    controlEngine = mem;
  } else {
    // 其余引擎无法在这里确认控制读的新鲜度，启动时明确返回配置错误。
    co_return makeError(StatusCode::kInvalidConfig,
                        "Meta cache control transactions require HybridKvEngine or MemKVEngine");
  }

  // 单独创建目录网络客户端，使目录校验与业务转发使用不同的连接和线程池。
  cacheDirectoryClient_ = std::make_unique<net::Client>(config_.cache_directory_client(), "CacheDir");
  // 必须先启动网络资源，失败时直接结束协程，不再启动目录任务。
  CO_RETURN_ON_ERROR(cacheDirectoryClient_->start("CacheDir"));

  // 目录客户端借用控制引擎和专用网络，统一持有写入、校验与读会话组件。
  cacheClient_ = std::make_unique<meta_cache_directory::client::CacheClient>(*controlEngine,
                                                                             *cacheDirectoryClient_,
                                                                             config.client());
  // 等待首次控制视图刷新并启动后台控制任务，失败时不向业务层暴露写入器。
  CO_RETURN_ON_ERROR(co_await cacheClient_->start(cacheDirectoryClient_->tpg().bgThreadPool()));

  // The control engine serves only the re-enable floor refresh; audits use
  // the request transactions.
  // 本地缓存借用目录校验器，用安全控制事务取得重新启用读取时的版本下限。
  metaCache_ = std::make_shared<MetaCache>(cacheClient_->validator(), config, controlEngine);
  // 在目录客户端的后台池启动刷新任务，注册失败则让整个缓存装配失败。
  CO_RETURN_ON_ERROR(startCacheRefresh(cacheDirectoryClient_->tpg().bgThreadPool()));
  XLOGF_IF(
      WARN,
      config.unsafe_skip_validation_for_benchmark(),
      "UNSAFE BENCHMARK: serving local metadata cache hits without Directory validation; stale reads are possible");
  // Every business transaction now registers its write set before committing
  // and drops the local copies of what it wrote once committed.
  // 有缓存依赖时先由写入器准备，许可过期则放弃登记并返回可重试错误，尚未发起底层提交。
  // 底层提交成功才淘汰本地旧副本，成功和失败结果都交给写入器收尾。
  kvEngine_ = std::make_shared<CacheAwareKVEngine>(baseKvEngine_, cacheClient_->writer(), *metaCache_);
  // 后续操作器拿到的是参与缓存协议的引擎，原引擎仍供控制路径使用。
  co_return Void{};
}

// 把即时配置更新和需要等待数据库的读版本刷新分开执行。
Result<Void> MetaServer::startCacheRefresh(CPUExecutorGroup &executor) {
  // 回调要反复读取当前值，因此保留配置对象的引用。
  const auto &config = config_.meta().meta_cache();
  // The initial call below is outside ConfigBase's update mutex. Serialize
  // it with hot-update callbacks before reading their configuration values,
  // so a delayed initial callback cannot apply an older enable state last.
  // 先注册再手动应用初值，使这两个步骤之间发生的热更新也能触发回调。
  cacheConfigGuard_ = config.addCallbackGuard(
      // 回调副本共享互斥量和配置地址，只弱持有缓存，避免注册关系延长缓存寿命。
      [cache = std::weak_ptr(metaCache_), config = &config, mutex = std::make_shared<std::mutex>()] {
        // 首次调用不持有配置树更新锁，先取同一把互斥锁再读配置，防止旧值最后覆盖新值。
        std::lock_guard lock(*mutex);
        // 临时持有缓存直到本轮更新结束，缓存已释放时跳过整轮设置。
        if (auto current = cache.lock()) {
          // 读开关发生变化时关闭命中并递增代次，重新开启后仍须等待版本刷新。
          current->setReadEnabled(config->enable_read());
          // 独立控制读取结果和提交结果是否可以填入缓存。
          current->setFillOptions(config->fill_on_read(), config->fill_on_commit());
          // 同步更新校验抽样比例和同时在途的审计数量上限。
          current->setAuditOptions(config->audit_sample_rate(), config->audit_max_concurrency());
          // 把淘汰策略参数应用到键值缓存。
          current->setS3Fifo(config->eviction().s3fifo());
        }
      });
  // 缓存初始允许读且版本下限为零，首次配置为关闭时，这次调用会在服务接流量前禁读。
  cacheConfigGuard_->callCallback();
  // Config callbacks never wait for FDB or walk the caches. Re-enabling reads
  // leaves them bypassed until this worker publishes a fresh version floor.
  // 用目录后台执行器承载周期任务，停机时需在该执行器退出前等待任务结束。
  cacheRefreshRunner_ = std::make_unique<BackgroundRunner>(executor);
  // 启动只等待任务登记，若从关闭切回开启，刷新成功前请求仍绕过缓存。
  if (!cacheRefreshRunner_->start(
          "MetaCacheReadRefresh",
          // 任务强持有缓存直到后台循环结束，等待数据库期间无需持有配置回调的互斥锁。
          [cache = metaCache_]() -> CoTask<void> {
            // 仅在已启用且缺少下限时取读版本，等待后复查代次，丢弃跨越开关切换的结果。
            auto result = co_await cache->refreshReadVersion();
            // 刷新失败时保持绕过缓存，限频告警后留给下一轮重试。
            if (!result) {
              XLOGF_EVERY_MS(WARN,
                             5000,
                             "Meta cache reads remain bypassed: version refresh failed: {}",
                             result.error());
            }
          },
          // 从每轮开始计时一秒，刷新耗时超过一秒时直接进入下一轮。
          [] { return 1_s; })) {
    // 运行器拒绝接收任务时返回配置错误，避免留下无法恢复读取的缓存。
    return makeError(StatusCode::kInvalidConfig, "meta cache read refresh worker refused to start");
  }
  // 配置回调已生效且刷新任务已排入执行器。
  return Void{};
}

// 服务组停止之前先通知业务层停机，并收尾管理客户端的后台工作。
Result<Void> MetaServer::beforeStop() {
  // 启动失败时操作器可能尚未构造，存在时设置停止标志并等待分发器退出。
  if (metaOperator_) metaOperator_->beforeStop();
  // 管理客户端可能比操作器更早启动，需要单独判断和清理。
  if (mgmtdClient_) {
    // 同步等待心跳和路由刷新任务停止，保留客户端对象供依赖方后续解绑。
    folly::coro::blockingWait(mgmtdClient_->stop());
  }
  // 交还基类逐组停止监听、请求处理和网络读写。
  return Void{};
}

// 服务组已停止，按照后台任务对缓存、存储和网络的依赖顺序收尾。
Result<Void> MetaServer::afterStop() {
  // 先注销配置回调，停止过程中不再接受新的缓存开关更新。
  cacheConfigGuard_.reset();
  // 只有初始化已创建运行器时才需要等待版本刷新任务。
  if (cacheRefreshRunner_) {
    // 请求取消并等待所有任务退出，确保没有刷新协程还在访问控制引擎。
    folly::coro::blockingWait(cacheRefreshRunner_->stopAll());
    // 任务已释放捕获的缓存引用，可以销毁运行器。
    cacheRefreshRunner_.reset();
  }
  // 停止会话、回收和链分配等后台写入来源，再关闭目录写入器。
  if (metaOperator_) metaOperator_->afterStop();
  // All writers are drained with the operator; the cache may stop last.
  // 目录客户端可能在操作器初始化前就已启动，失败回收也要检查它。
  if (cacheClient_) {
    // 先等已接收的写入收尾，再停控制器和视图刷新，仍保留被借用的接口对象。
    folly::coro::blockingWait(cacheClient_->stop());
    // Keep borrowed Writer/Validator references valid until their owners are destroyed.
  }
  // 只有已创建缓存且进程显式选择退出时保留缓存，宽松原子读只查询这个开关。
  if (metaCache_ && abandonCacheOnStop_.load(std::memory_order_relaxed)) {
    // Intentionally leaked: the process exits right after stopping.
    // 故意留下一个不释放的共享引用，避免进程退出前遍历并析构全部缓存项。
    new std::shared_ptr<MetaCache>(metaCache_);
    XLOGF(INFO,
          "Abandoned meta cache on stop: {} bytes, {} bytes for listing pages",
          metaCache_->bytes(),
          metaCache_->listBytes());
  }
  // 即使目录协议未能启动成功，也可能已有独立网络资源需要回收。
  if (cacheDirectoryClient_) {
    // 目录任务停止后再等待其专用网络和线程池退出。
    cacheDirectoryClient_->stopAndJoin();
  }
  // 遍历服务器持有的专用客户端，回退到主客户端时此列表为空。
  for (auto &gcClient : gcStorageClients_) {
    // 只对仍持有实例的槽位发出停止请求。
    if (gcClient) {
      // 逐个停止删块客户端，RPC 实现会移除路由监听并等待通信线程结束。
      gcClient->stop();
    }
  }
  // 主客户端单独关闭，兼作回收客户端时也只执行一次。
  if (storageClient_) {
    // 此时操作器已经停止发起存储查询和删块请求。
    storageClient_->stop();
  }
  // 无论后台网络来自注入还是自行创建，只要已接管就负责关闭。
  if (backgroundClient_) {
    // 管理请求和跨节点转发都已停止，最后回收它们共用的网络线程。
    backgroundClient_->stopAndJoin();
  }
  // 派生层清理结束，基类随后关闭服务器自身的线程池。
  return Void{};
}

// 允许调用方指定共享底层引擎，仍由统一启动流程检查控制事务能力。
Result<Void> MetaServer::start(const flat::AppInfo &info, std::shared_ptr<kv::IKVEngine> kvEngine) {
  // 保留注入的引擎引用，让启动钩子跳过默认引擎创建。
  kvEngine_ = std::move(kvEngine);
  // 复用正常启动和失败回收路径，注入不会跳过缓存协议。
  return start(info);
}

// 复用调用方准备的网络和管理客户端，接入同一套服务端启动流程。
Result<Void> MetaServer::start(const flat::AppInfo &info,
                               std::unique_ptr<net::Client> client,
                               std::shared_ptr<::hf3fs::client::MgmtdClient> mgmtdClient) {
  // 接管已启动网络客户端的独占所有权，停机时由本服务器等待其退出。
  backgroundClient_ = std::move(client);
  // 包装已有管理客户端，使服务器可通过统一接口设置心跳和配置回调。
  mgmtdClient_ = std::make_shared<::hf3fs::client::MgmtdClientForServer>(std::move(mgmtdClient));
  // 复用常规启动路径，返回错误前的停机会一并停止共享的管理客户端。
  return start(info);
}
}  // namespace hf3fs::meta::server
