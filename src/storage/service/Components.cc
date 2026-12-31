#include "storage/service/Components.h"

#include <folly/experimental/coro/BlockingWait.h>
#include <folly/logging/xlog.h>

#include "client/storage/StorageClient.h"
#include "common/app/ApplicationBase.h"
#include "common/monitor/Recorder.h"
#include "common/utils/LogCommands.h"
#include "core/new_service/NewCoreService.h"
#include "fmt/format.h"
#include "storage/event/Event.h"
#include "storage/service/RemoteChunkReader.h"
#include "stubs/common/RealStubFactory.h"
#include "stubs/mgmtd/MgmtdServiceStub.h"

namespace hf3fs::storage {
namespace {

// 用固定名称登记和移除同一个路由监听器，重名注册会失败。
constexpr std::string_view kRoutingInfoListenerName = "Components";
// 逐目标记录本机状态枚举值，便于与上报给管理端的状态对照。
monitor::ValueRecorder targetStateRecorder{"storage.target_state", std::nullopt, false};

}  // namespace

// 构造各池的执行器并接好组件间的引用，启动阶段再装载目标和启动工作循环。
Components::Components(const Config &config)
    // 保留外部配置引用，后续回调读取同一份热更新配置。
    : config(config),
      // 先绑定缓冲区规格，实际注册内存在启动阶段分配。
      rdmabufPool(config.buffer_pool()),
      // 将本机目标的加载和移除接到同一个快照发布入口。
      storageTargets(config.targets(), targetMap),
      // 为读路径建立按链和块统计的访问热度记录。
      topChunks(config.top_chunks()),
      // 让热块缓存独立响应配置变化，退出时先于底层引擎释放引用。
      hotChunkCache(config.hot_chunk_cache()),
      // 异步读执行器使用独立的读作业配置。
      aioReadWorker(config.aio_read_worker()),
      // 读响应和同步元数据传输共用拉取发送端。
      rdmaPullSender(config.rdma_pull()),
      // 转发通信器在每次调用时读取超时后是否保留传输连接的最新策略。
      messenger(config.forward_client(), [&config] { return config.keep_transport_on_non_rdma_timeout(); }),
      // 同步通信器独立管理连接，同样按引用访问长期存活的配置。
      syncMessenger(config.forward_client(), [&config] { return config.keep_transport_on_non_rdma_timeout(); }),
      // 重新同步任务通过组件集合访问目标快照和同步通信器。
      resyncWorker(config.sync_worker(), *this),
      // 校验任务同时需要本地块信息和对端查询能力。
      verifyWorker(config.verify_worker(), *this),
      // 巡检任务借用组件集合以重载目标并触发心跳。
      checkWorker(config.check_worker(), *this),
      // 元数据导出任务在运行时从目标表选取可用目标。
      dumpWorker(config.dump_worker(), *this),
      // 空间维护任务通过组件访问各磁盘对应的引擎。
      allocateWorker(config.allocate_worker(), *this),
      // 后台刷新任务按引擎跟踪元数据写回结果。
      syncMetaKvWorker(config.sync_meta_kv_worker(), *this),
      // 转发器在后继版本较新时可回调本组件跟进路由。
      reliableForwarding(config.reliable_forwarding(), *this),
      // 读池与写池分别配置队列容量，批量读排队不占写池名额。
      readPool(config.coroutines_pool_read(), "ReadPool"),
      // 两类更新入口在同一个写池中竞争执行额度。
      writePool(config.coroutines_pool_update(), "WritePool"),
      // 为同步元数据请求建立单独的调度队列。
      syncPool(config.coroutines_pool_sync(), "SyncPool"),
      // Keep a slot for internal RPCs without a scheduling UID.
      // 默认池只有一个分片且不绑定 NUMA，启用 UID 调度且容量至少为二时才为无键请求预留一个名额。
      defaultPool(config.coroutines_pool_default(), "DefaultPool", 1, false, 1),
      // 操作器借用整个组件集合，供网络请求访问目标和执行器。
      storageOperator(config.storage(), *this),
      // 将去重缓存与操作器连接，未命中时可回调实际更新逻辑。
      reliableUpdate(config.reliable_update(), *this),
      // 远程读对象仅保存组件引用，专用客户端在启动阶段才创建。
      remoteReader(*this) {
  // 查链发现请求版本领先时安排刷新，避免在查询路径同步等待管理端。
  targetMap.setOnStaleRoutingInfo([this] { triggerRoutingInfoRefresh("chain_version_stale"); });
}

// 逐项启动组件，受检步骤失败即返回错误，这里不回滚已启动的组件。
Result<Void> Components::start(const flat::AppInfo &appInfo, net::ThreadPoolGroup &tpg) {
  // 保存基类补全后的节点信息，供后台任务和请求处理跨调用读取。
  this->appInfo = appInfo;

  // 借处理线程并行分配注册缓冲并等待完成，分配失败时不再启动请求池。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Start rdmabufPool", rdmabufPool.init(tpg.procThreadPool()));

  // 启用接收批量读的协程池。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Start readPool", readPool.start());
  // 为写入和副本更新准备共享执行容量。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Start writePool", writePool.start());
  // 启用同步阶段大批量元数据请求的专用池。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Start syncPool", syncPool.start());
  // 在注册完所有调度入口后启动兜底池。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Start defaultPool", defaultPool.start());

  // 建立转发和校验所用的出站通信能力。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Start messenger", messenger.start());
  // 单独启动同步通信器，并用独立名称区分其线程。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Start syncMessenger", syncMessenger.start("SyncMsgr"));
  // 调用可靠转发的初始化钩子，当前实现直接成功。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Start reliableForwarding", reliableForwarding.init());
  // 使用处理线程装载磁盘引擎和目标，后续任务依赖装载出的路径与磁盘信息。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Start storageTargets", storageTargets.load(tpg.procThreadPool()));
  // 在后台同步和前台读取可能提交作业之前启动异步读线程。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Start aioReadWorker", aioReadWorker.start());
  // 将节点号交给元数据导出任务以标识数据来源。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Start dumpWorker", dumpWorker.start(appInfo.nodeId));
  // 启动针对已装载引擎的空间预留和整理任务。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Start allocateWorker", allocateWorker.start());
  // 启动按磁盘引擎刷新的元数据后台任务。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Start syncMetaKvWorker", syncMetaKvWorker.start());

  // 从后台池选执行器，等待管理路由解除本机目标旧的活跃状态。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Start mgmtdClient", startMgmtdClient(appInfo, tpg.bgThreadPool().randomPick()));

  // 离线检查通过后就投递重同步循环，此时正式目标表还未装入首份管理路由。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Start resyncWorker", resyncWorker.start());
  // 启动本地与对端副本间的校验任务。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Start verifyWorker", verifyWorker.start());
  // 巡检同时需要数据目录、磁盘属性和元数据库路径。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO,
                              "Start checkWorker",
                              checkWorker.start(storageTargets.targetPaths(),
                                                storageTargets.diskInfos(),
                                                config.targets().meta_rocksdb_path()));

  // 给远端源块读取分配独立客户端标识，复用已装配的管理客户端获取路由。
  remoteClient = client::StorageClient::create(ClientId::random(),
                                               config.remote_storage_client(),
                                               *mgmtdClient.load(),
                                               // 将远端客户端的后台工作交给服务线程池中的一个执行器。
                                               &tpg.bgThreadPool().randomPick());
  // 在专用客户端可用后调用读取器初始化钩子，当前实现直接成功。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Start remoteReader", remoteReader.init());

  // 用目标路径数确定磁盘数量，初始化跟踪日志、用户限流和更新线程。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Start storageOperator", storageOperator.init(storageTargets.targetPaths().size()));

  // 在允许网络组接收请求前应用初始路由并登记后续变更监听。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Start waitRoutingInfo", waitRoutingInfo(appInfo));
  // 启动成功表示初始化步骤通过，不保证每个目标都已对外服务。
  return Void{};
}

// 建立管理端回调并用离线心跳协调重启前后的目标状态。
Result<Void> Components::startMgmtdClient(const flat::AppInfo &appInfo, folly::CPUThreadPoolExecutor &executor) {
  // 1. init mgdtd client.
  // 外部已移交网络客户端时沿用它，跳过本地构造和启动。
  if (!netClient) {
    // 由组件独占新建的出站网络客户端。
    netClient = std::make_unique<net::Client>(config.client());
    // 网络层未能启动时立即返回，避免在失效连接上建立管理会话。
    RETURN_AND_LOG_ON_ERROR(netClient->start());
  }
  // 没有共享管理客户端时才创建真实的管理服务代理。
  if (mgmtdClient.load() == nullptr) {
    // 工厂按管理节点地址构造代理，延后到具体调用时创建通信上下文。
    auto stubFactory =
        std::make_unique<hf3fs::stubs::RealStubFactory<mgmtd::MgmtdServiceStub>>(hf3fs::stubs::ClientContextCreator{
            // 回调通过当前组件访问网络客户端，因此停机要先停管理端再释放网络层。
            [&](net::AddressList addr) { return netClient->serdeCtx(std::move(addr)); }});
    // 用本机集群标识限定管理请求，并将代理工厂的所有权交给客户端。
    mgmtdClient = std::make_shared<hf3fs::client::MgmtdClientForServer>(appInfo.clusterId,
                                                                        std::move(stubFactory),
                                                                        config.mgmtd());
  }
  // 复制集群标识，避免异步故障回调引用启动参数的存储空间。
  auto clusterId = std::string(appInfo.clusterId);
  // 保存节点号数值供故障事件定位具体节点。
  auto nodeId = appInfo.nodeId.toUnderType();
  // 在启动心跳前安装持续失败回调，捕获的标识随回调存活。
  mgmtdClient.load()->setHeartbeatFailureCallback(
      [clusterId = std::move(clusterId), nodeId](Duration elapsed, Duration threshold) {
        // 生成管理端心跳失败事件并携带集群与节点信息。
        ImportantEvent(ImportantEvent::Type::HeartbeatFailure, "mgmtd_client")
            .addField("cluster_id", clusterId)
            .addField("node_id", nodeId)
            // 统一按毫秒记录已持续的时间和触发阈值。
            .addField("elapsed_ms", elapsed.asMs().count())
            .addField("threshold_ms", threshold.asMs().count())
            // 为心跳故障指标附加固定维度，节点细节留在事件字段。
            .addMetricTag(monitor::TagKey::kTag, "heartbeat")
            // 在致命退出路径执行前尝试上报故障。
            .reportBeforeFatal();
      });
  // 让后续心跳携带基类准备好的节点身份和服务地址。
  mgmtdClient.load()->setAppInfoForHeartbeat(appInfo);
  // 两阶段应用走新版核心服务分支，同时注册配置更新和状态查询回调。
  if (this->coreService) {
    // 使用弱引用避免管理回调延长核心服务的生命周期。
    std::weak_ptr<core::NewCoreService> weakCoreService = this->coreService;
    // 管理端下发配置时把正文和变化说明一起交给核心服务。
    mgmtdClient.load()->setConfigListener(
        [weakCoreService](const String &configContent, const String &configDesc) -> Result<Void> {
          // 临时提升为强引用，确保更新执行到返回期间服务仍在。
          if (auto coreService = weakCoreService.lock()) {
            // 将应用配置的实际结果反馈给管理客户端。
            return coreService->updateConfig(configContent, configDesc);
          } else {
            // 服务已经释放时明确报告更新失败，不能把未应用的配置算作成功。
            return makeError(StatusCode::kConfigUpdateFailed, "core service is dead!");
          }
        });
    // 另装状态读取回调，供管理客户端查询当前配置状态。
    mgmtdClient.load()->setConfigStatusGetter([weakCoreService]() -> ConfigStatus {
      // 读取状态也要独立验证弱引用，因为两次回调间服务可能已释放。
      if (auto coreService = weakCoreService.lock()) {
        // 将核心服务当前状态作为管理端看到的配置状态。
        return coreService->getConfigStatus();
      } else {
        // 无法取得服务时状态查询回落到正常值，与更新失败分支不同。
        return ConfigStatus::NORMAL;
      }
    });
  } else {
    // 旧版入口直接由应用基类接收管理端配置更新。
    mgmtdClient.load()->setConfigListener(ApplicationBase::updateConfig);
  }

  // 2. wait target offline.
  // 保留本轮启动装载的目标快照，重试时始终从它复制。
  auto currentMap = targetMap.snapshot();
  // 先将心跳内容强制设为离线，避免重启节点过早以旧状态重新加入链。
  updateHeartbeatPayload(*currentMap, true);
  // 等待管理客户端登记后台任务，start 不返回业务状态，也不等待首份路由到达。
  folly::coro::blockingWait(mgmtdClient.load()->start(&executor));
  // 首轮立即检查，之后反复发送心跳和读取路由，循环没有固定重试次数。
  for (auto sleep = 0;; ++sleep) {
    // 从第二轮起才告警并延迟，避免管理端尚未收敛时连续轮询。
    if (sleep) {
      XLOGF(WARNING, "Waiting for target offline in routing info...");
      // 每次重试前阻塞当前启动线程一秒。
      std::this_thread::sleep_for(1000_ms);
    }

    // 即使心跳返回错误也继续刷新路由，本轮能否放行取决于试装结果。
    folly::coro::blockingWait(mgmtdClient.load()->heartbeat());
    // 在副本上模拟应用路由，不把过渡状态发布给正式目标表。
    auto copy = currentMap->clone();
    // 非强制刷新携带缓存版本，管理端未返回新数据时仍可用原缓存试装。
    auto refreshResult =
        folly::coro::blockingWait(mgmtdClient.load()->refreshRoutingInfo(false, "storage_server_startup"));
    // 刷新失败时无法判断旧状态是否已退出，保留原快照继续等待。
    if (UNLIKELY(!refreshResult)) {
      XLOGF(ERR, "refresh routing info error {}", refreshResult.error());
      // 下一轮重新发心跳并拉取路由。
      continue;
    }
    // 把缓存路由装进副本，第二个参数只关闭链首、链尾角色变化的告警。
    auto result = copy->updateRouting(mgmtdClient.load()->getRoutingInfo(), false);
    // 缓存无法解析或应用时也不能据此判定目标已离线。
    if (UNLIKELY(!result)) {
      XLOGF(ERR, "get and parse routing info error {}", result.error());
      // 丢弃本轮副本，下轮从启动快照重新检查。
      continue;
    }
    // 每轮重新判断，只要还有一个目标处于指定状态就要等待。
    bool needWaiting = false;
    // 遍历临时表中本机各目标，检查管理端公布的状态。
    for (auto &[targetId, target] : copy->getTargets()) {
      // 服务中、同步中或等待中的任一状态都会阻止本轮启动放行。
      if (target.publicState == flat::PublicTargetState::SERVING ||
          target.publicState == flat::PublicTargetState::SYNCING ||
          target.publicState == flat::PublicTargetState::WAITING) {
        XLOGF(WARNING, "waiting for chain {} target {}", targetId, serde::toJsonString(target));
        // 记下需要重新轮询，避免跳出内层循环后误判完成。
        needWaiting = true;
        // 已找到阻塞目标，无需继续检查本轮其余目标。
        break;
      }
    }
    // 只排除上述三种公开状态，空表或仅有 LASTSRV 目标也能通过。
    if (!needWaiting) {
      // 退出外层循环后才能继续启动同步和巡检任务。
      break;
    }
  }
  // 此时通过的是旧状态检查，正式路由还要由后续步骤发布。
  return Void{};
}

// 建立目标变化到心跳、管理路由变化到目标表的双向通知。
Result<Void> Components::waitRoutingInfo(const flat::AppInfo &appInfo) {
  // 3. set listener.
  // 在首次正式更新前装入回调，目标表发布快照后仍持有更新互斥锁并同步重建心跳内容。
  targetMap.setUpdateCallback([this](const TargetMap &map) { updateHeartbeatPayload(map); });
  // 重新读取管理客户端的当前缓存并正式发布，失败直接返回，不再回到试装循环。
  RETURN_AND_LOG_ON_ERROR(refreshRoutingInfo());
  // 尝试立即发送按真实本地状态构造的心跳，不以发送结果决定监听注册。
  folly::coro::blockingWait(mgmtdClient.load()->heartbeat());
  XLOGF(INFO, "Initial target map: {}", serde::toJsonString(targetMap.snapshot()->getTargets()));
  // 同名监听器会使注册失败，注册成功也不会补发首次应用路由到注册之间的通知。
  bool succ = mgmtdClient.load()->addRoutingInfoListener(std::string{kRoutingInfoListenerName},
                                                         // 回调忽略通知参数，重新获取最新缓存，后续更新错误不从此回调返回。
                                                         [this](auto) { refreshRoutingInfo(); });
  // 无法持续接收路由变化时即使首轮成功也不能完成初始化。
  if (UNLIKELY(!succ)) {
    auto msg = fmt::format("node {} addRoutingInfoListener failed!", appInfo.nodeId);
    XLOG(ERR, msg);
    // 把监听安装失败连同节点信息返回给服务启动入口。
    return makeError(StorageCode::kStorageInitFailed, std::move(msg));
  }
  // 目标变更回调与路由监听均已装配。
  return Void{};
}

// 读取管理客户端缓存并让目标表在副本上应用后发布，此处不发起网络刷新。
Result<Void> Components::refreshRoutingInfo() { return targetMap.updateRouting(mgmtdClient.load()->getRoutingInfo()); }

// 网络组停止后依次拆除后台任务、管理通知和请求资源。
Result<Void> Components::stopAndJoin(CPUExecutorGroup &executor) {
  // 远程读取器的收尾钩子当前直接返回，停止标志已由服务提前设置。
  LOG_COMMAND(INFO, "Stop remoteReader", remoteReader.stopAndJoin());
  // 启动中途失败时可能还没有创建远端存储客户端。
  if (remoteClient) {
    // 停止复制源块所用客户端，保留成员引用到后续析构。
    LOG_COMMAND(INFO, "Stop remoteClient", remoteClient->stop());
  }
  // 注销配置回调并清空热点条目，释放缓存字节和用于核对块身份的弱引用。
  LOG_COMMAND(INFO, "Stop hotChunkCache", hotChunkCache.stopAndJoin());
  // 停止周期性元数据刷新，避免引擎退出时还有后台写回。
  LOG_COMMAND(INFO, "Stop syncMetaKvWorker", syncMetaKvWorker.stopAndJoin());
  // 等待空间管理任务退出，结束对磁盘分组的维护。
  LOG_COMMAND(INFO, "Stop allocateWorker", allocateWorker.stopAndJoin());
  // 停止读取目标元数据的导出任务。
  LOG_COMMAND(INFO, "Stop dumpWorker", dumpWorker.stopAndJoin());
  // 停止巡检，后续不再由它重载目标或触发周期性刷新。
  LOG_COMMAND(INFO, "Stop checkWorker", checkWorker.stopAndJoin());
  // 等待校验任务退出后才能关闭其使用的通信器。
  LOG_COMMAND(INFO, "Stop verifyWorker", verifyWorker.stopAndJoin());
  // 等待重新同步任务结束，此时本地异步读仍可用。
  LOG_COMMAND(INFO, "Stop resyncWorker", resyncWorker.stopAndJoin());
  // 清除读均值回调，停止更新线程并关闭事件跟踪日志。
  LOG_COMMAND(INFO, "Stop storageOperator", storageOperator.stopAndJoin());
  // 转发重试由先前的停止标志控制，此收尾钩子本身不等待任务。
  LOG_COMMAND(INFO, "Stop reliableForwarding", reliableForwarding.stopAndJoin());
  // In-flight resync/forwarding tasks can still enqueue local reads while draining.
  // 确认可能提交本地读的上游任务已收尾后再停异步读执行器。
  LOG_COMMAND(INFO, "Stop aioReadWorker", aioReadWorker.stopAndJoin());
  // 关闭普通转发和校验使用的通信器。
  LOG_COMMAND(INFO, "Stop messenger", messenger.stopAndJoin());
  // 同步工作已结束，可以关闭独立的同步通信器。
  LOG_COMMAND(INFO, "Stop syncMessenger", syncMessenger.stopAndJoin());
  // 在目标表互斥锁下换成空回调，防止普通状态更新覆盖最终离线载荷。
  targetMap.setUpdateCallback([](auto) {});
  XLOGF(INFO, "Send offline state");
  // 只有管理客户端已装配时才能撤销监听和发送最后一次心跳。
  if (auto mgmtd = mgmtdClient.load()) {
    // 注销要等持读锁的路由通知结束，找不到同名监听器也继续清理。
    mgmtd->removeRoutingInfoListener(kRoutingInfoListenerName);
    // 基于最新快照重建离线载荷，不依赖先前那次停机心跳的发送结果。
    updateHeartbeatPayload(*targetMap.snapshot(), true);
    // 等待本次发送尝试结束，无论成功与否都继续停止客户端。
    folly::coro::blockingWait(mgmtd->heartbeat());
  }
  // 先结束管理活动，再回收其出站网络资源。
  LOG_COMMAND(INFO, "Stop routingStore", stopMgmtdClient());

  // 在按键准入已关闭后停止读协程池。
  LOG_COMMAND(INFO, "Stop readPool", readPool.stopAndJoin());
  // 收尾客户端写和链上更新共用的调度资源。
  LOG_COMMAND(INFO, "Stop writePool", writePool.stopAndJoin());
  // 停止负责元数据同步请求的池。
  LOG_COMMAND(INFO, "Stop syncPool", syncPool.stopAndJoin());
  // 最后关闭承载通用请求的默认池。
  LOG_COMMAND(INFO, "Stop defaultPool", defaultPool.stopAndJoin());

  // 清空原子快照入口，其他持有者已有的共享引用仍按自身生命周期释放。
  LOG_COMMAND(INFO, "Reset target map", targetMap.release());
  // 将底层缓冲移交处理线程释放并等待全部完成，线程池此时必须仍可用。
  LOG_COMMAND(INFO, "Clear rdmabufPool", rdmabufPool.clear(executor));
  // 快速退出依赖进程结束回收内存，关闭该选项时保留正常析构路径。
  if (config.speed_up_quit()) {
    // 将非空去重缓存移出分片并有意保留到进程退出。
    LOG_COMMAND(INFO, "Skip reliableUpdate cache destruction", reliableUpdate.speedUpQuit());
    // 为每个磁盘引擎分别开启跳过大型结构析构的路径。
    for (auto &engine : storageTargets.engines()) {
      // 引擎额外保留元数据缓存与写入列表的强引用，交给进程退出回收。
      engine->speed_up_quit();
    }
  }
  // 上述清理顺序执行完毕，此处不汇总各次心跳和清理的错误。
  return Void{};
}

// 依次停止依赖网络代理的管理客户端及其底层连接。
Result<Void> Components::stopMgmtdClient() {
  // 兼容管理客户端尚未创建的部分启动状态。
  if (mgmtdClient.load()) {
    // 阻塞等待管理客户端停止，成员仍保留共享引用。
    folly::coro::blockingWait(mgmtdClient.load()->stop());
  }
  // mgmtdClient.store(nullptr);
  // 网络客户端可能单独创建成功，也需要独立检查和收尾。
  if (netClient) {
    // 等待网络工作退出后再释放客户端对象。
    netClient->stopAndJoin();
  }
  // 清空唯一所有者，后续不能再经该对象创建通信上下文。
  netClient.reset();
  // 完成停止流程后向组件清理入口返回成功。
  return Void{};
}

// 为巡检清理可靠更新记录提供当前活跃客户端的去重集合。
Result<robin_hood::unordered_set<std::string>> Components::getActiveClientsList() {
  // 只请求带心跳的客户端会话，阻塞等待管理端返回列表。
  auto result = folly::coro::blockingWait(mgmtdClient.load()->listClientSessions(/*onlyHeartbeats=*/true));
  // 查询失败直接传回，巡检本轮不会据空列表清除去重记录。
  RETURN_AND_LOG_ON_ERROR(result);
  // 管理端引导期间会话列表可能不完整，暂时禁止据此清理。
  if (result->bootstrapping) {
    auto msg = fmt::format("mgmtd is bootstrapping, skip");
    XLOG(WARNING, msg);
    // 使用巡检可识别的路由错误表示本次应跳过。
    return makeError(StorageClientCode::kRoutingError, std::move(msg));
  }

  // 只保留客户端标识，便于按去重缓存的键检查是否仍活跃。
  robin_hood::unordered_set<std::string> activeClients;
  // 逐一收集会话，相同客户端的多条记录合并为一个键。
  for (auto &client : result->sessions) {
    // 直接移走响应中的标识字符串，后续无需保留会话内容。
    activeClients.emplace(std::move(client.clientId));
  }
  // 巡检把成功结果交给可靠更新层，空集合不能证明所有客户端都已失活，因此跳过清理。
  return Result<robin_hood::unordered_set<std::string>>(std::move(activeClients));
}

// 巡检周期到达时分别合并两类通知，避免每次状态变化都发送请求。
void Components::triggerHeartbeatIfNeed() {
  // 原子取走累计心跳标志并清零，交换之后的新变化留到下次巡检。
  if (triggerHeartbeatFlag.exchange(0)) {
    // 只尝试入队，不等待应答，入队失败也不恢复已清零的标志。
    mgmtdClient.load()->triggerHeartbeat();
  }
  // 独立消费转发器累积的刷新标志，心跳触发与否不影响此判断。
  if (refreshRoutingInfoFlag.exchange(0)) {
    // 把多次转发失败合并成一次刷新请求，失败本身不能证明路由已过期。
    triggerRoutingInfoRefresh("reliable_forward_stale");
  }
}

// 只向管理客户端提交刷新意图，实际路由由后续监听回调应用。
void Components::triggerRoutingInfoRefresh(std::string_view reason) {
  // 原子取得客户端并在调用期间保活，尚未装配时直接跳过。
  if (auto client = mgmtdClient.load()) {
    // 管理客户端遇到调度锁忙或已有刷新在途时也返回成功，不会再排一个任务。
    auto result = client->triggerRoutingInfoRefresh(reason);
    // 调度失败仅记录告警，此处不循环重试也不回填标志。
    if (result.hasError()) {
      XLOGF(WARN, "failed to schedule routing info refresh ({}): {}", reason, result.error());
    }
  }
}

// 收到前驱随请求或后继随错误携带的单链信息时尝试跟进。
void Components::followChainRouting(const ChainRouting &routing, std::string_view refreshReason) {
  // 从同一时刻的目标快照读取本机已知链版本。
  auto known = targetMap.snapshot()->getChainVersion(routing.vChainId.chainId);
  // 本机不认识该链或版本已追平时，不据此请求刷新或改表。
  if (!known || *known >= routing.vChainId.chainVer) {
    // 提前结束以避免重复安装或回退到旧版路由。
    return;
  }
  // Other chains have probably changed as well: only a snapshot catches up on those.
  // 无论是否允许跟随单链，都先尝试刷新全局路由，以便发现其他链的变化。
  triggerRoutingInfoRefresh(refreshReason);
  // 热更新开关决定是否允许直接采用对端携带的链信息。
  if (config.storage().follow_peer_chain_routing()) {
    // 目标表在锁内复查版本和本地位置，安装错误不改变此前的刷新安排。
    IGNORE_RESULT(targetMap.updateChainRouting(routing));
  }
}

// 将本机目标表投影成心跳内容，并仅在列表变化时标记额外发送需求。
void Components::updateHeartbeatPayload(const TargetMap &targetMap, bool offline /* = false */) {
  // 每次重建完整列表，使已移除的目标自然从载荷中消失。
  flat::StorageHeartbeatInfo heartbeat;
  // 按当前快照的遍历顺序为每个目标构造一条上报记录。
  for (auto &[targetId, target] : targetMap.getTargets()) {
    // 离线记录的用量和链版本保留零值，仍会携带链号和禁用决定。
    flat::LocalTargetInfo targetInfo;
    // 以目标表的键标识这条状态所属的目标。
    targetInfo.targetId = targetId;
    // 强制离线只改变本次上报值，不修改传入的本地快照。
    targetInfo.localState = offline ? flat::LocalTargetState::OFFLINE : target.localState;
    // 携带目标所在磁盘的索引，关联同盘目标。
    targetInfo.diskIndex = target.diskIndex;
    // 同步空间紧张标志，离线记录也保留该信息。
    targetInfo.lowSpace = target.lowSpace;
    // 分开传递禁用标志和在线状态，二者可独立变化。
    targetInfo.disabled = target.disabled;
    // 保留禁用状态对应的时间戳用于区分不同变更。
    targetInfo.disabledTimestamp = target.disabledTimestamp;
    // 用目标号作为实例标签，隔离不同目标的状态样本。
    auto tag = monitor::instanceTagSet(fmt::format("{}", targetId));
    // 指标反映真实本地状态，即使本次心跳强制报告离线也不改写。
    targetStateRecorder.set(uint32_t(target.localState), tag);
    // 仅非离线记录访问底层目标，避免解引用可能已经释放的存储对象。
    if (targetInfo.localState != flat::LocalTargetState::OFFLINE) {
      // 按目标前缀读取引擎已分配的块字节数，计数键缺失或查询失败也会得到零。
      targetInfo.usedSize = target.storageTarget->usedSize();
      // 报告本地实际采用的链版本，供管理端对照路由进度。
      targetInfo.chainVersion = target.vChainId.chainVer;
    }
    // 即便未报告链版本也保留目标关联的链号。
    targetInfo.chainId = target.chainId;
    // 收集本轮目标记录，列表顺序也会影响后续向量比较。
    heartbeat.targets.push_back(targetInfo);
  }
  // 先更新管理客户端保存的载荷，是否额外触发发送由下方比较决定。
  mgmtdClient.load()->updateHeartbeatPayload(heartbeat);

  // Only trigger an extra heartbeat if the payload has actually changed.
  // This avoids heartbeat storms when routing info version bumps frequently
  // (e.g., during EC completion) but this node's target states are unchanged.
  // 将比较结果带出临界区，避免持锁处理后续通知。
  bool changed = false;
  {
    // 仅保护历史列表的读取和替换，防止并发重建时两个调用都以同一旧值为基准。
    auto lock = std::lock_guard(lastHeartbeatPayloadMu_);
    // 逐项比较完整列表，目标数量、顺序或序列化字段变化都会触发更新。
    if (heartbeat.targets != lastHeartbeatPayload_) {
      // 将本次列表移入历史缓存，作为下次比较基准。
      lastHeartbeatPayload_ = std::move(heartbeat.targets);
      // 记下变化，离开作用域释放历史列表锁。
      changed = true;
    }
  }
  // 相同载荷沿用正常心跳周期，不再累加额外请求。
  if (changed) {
    // 原子累加供巡检交换取走，多次变化可合并成一次心跳。
    ++triggerHeartbeatFlag;
  }
}

}  // namespace hf3fs::storage
