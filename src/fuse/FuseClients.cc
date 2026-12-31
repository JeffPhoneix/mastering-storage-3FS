#include "FuseClients.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <folly/Random.h>
#include <folly/ScopeGuard.h>
#include <folly/executors/IOThreadPoolExecutor.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/ViaIfAsync.h>
#include <folly/functional/Partial.h>
#include <folly/logging/xlog.h>
#include <folly/system/ThreadName.h>
#include <memory>
#include <shared_mutex>
#include <thread>
#include <utility>

#include "common/app/ApplicationBase.h"
#include "common/monitor/Recorder.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/FileUtils.h"
#include "common/utils/IsolatedCancellation.h"
#include "common/utils/SysResource.h"
#include "fbs/meta/Common.h"
#include "fbs/mgmtd/Rpc.h"
#include "fuse/FuseNotify.h"
#include "fuse/virt/BlobDeleteNode.h"
#include "fuse/virt/BlobPutDirNode.h"
#include "fuse/virt/VirtTree.h"
#include "fuse_lowlevel.h"
#include "stubs/MetaService/MetaServiceStub.h"
#include "stubs/common/RealStubFactory.h"
#include "stubs/mgmtd/MgmtdServiceStub.h"

namespace hf3fs::fuse {
namespace {
// 记录周期扫描取走本轮任务前的脏节点总数。
monitor::ValueRecorder dirtyInodesCnt("fuse.dirty_inodes");
// The implementation is fixed at startup; keep reporting it on every collection.
// 按启动时实际选择的存储实现标记挂载点，后续采集保留该值。
monitor::ValueRecorder storageClientType("fuse.storage_client_type", std::nullopt, false);

// 在挂载启动阶段同步等待管理服务确认客户端会话。
Result<Void> establishClientSession(client::IMgmtdClientForClient &mgmtdClient) {
  // 让重试和退避在协程内进行，调用线程等到取得最终结果才继续装配。
  return folly::coro::blockingWait([&]() -> CoTryTask<void> {
    // 首次失败后等待十毫秒再尝试。
    auto retryInterval = std::chrono::milliseconds(10);
    // 单轮等待最多一秒，限制连续失败时的退避增长。
    constexpr auto maxRetryInterval = std::chrono::milliseconds(1000);
    // 保存最近一次续期结果，耗尽次数后要把原错误交给启动方。
    Result<Void> res = Void{};
    // 最多调用四十次续期接口，每次调用内部还可能重试远端请求。
    for (int i = 0; i < 40; ++i) {
      // 管理客户端遇到会话版本过旧会修正下次请求的版本，本轮仍返回错误。
      res = co_await mgmtdClient.extendClientSession();
      // 收到成功确认就结束循环，不再等待下一轮。
      if (res) break;
      XLOGF(CRITICAL, "Try to establish client session failed: {}\nretryCount: {}", res.error(), i);
      // 每次失败后都异步等待，包括最后一次失败。
      co_await folly::coro::sleep(retryInterval);
      // 将下一轮间隔翻倍，达到上限后保持一秒。
      retryInterval = std::min(2 * retryInterval, maxRetryInterval);
    }
    // 返回首次成功或最后一次失败，供初始化路径决定是否继续。
    co_return res;
  }());
}
}  // namespace

// 创建挂载点级对象名称表，目录存活缓存容量为六万五千五百三十六项。
FuseClients::FuseClients()
    // 名称观察结果变化时，表在解锁后通过此回调使内核节点属性失效。
    : blobTable(64 * 1024, notify_inval_inode) {}

// 析构复用显式停机顺序，已释放的成员由各阶段检查跳过。
FuseClients::~FuseClients() { stop(); }

// 在应用进入内核会话循环前装配共享客户端、队列和后台任务。
Result<Void> FuseClients::init(const flat::AppInfo &appInfo,
                               const String &mountPoint,
                               const String &tokenFile,
                               FuseConfig &fuseConfig) {
  // 借用应用持有的配置，后续回调与协程按需读取热更新值。
  config = &fuseConfig;
  // 解析根用户映射，指定目标用户却缺少有效主组等错误会中止启动。
  RETURN_ON_ERROR(rootUserMapping.init());
  // 只在启动配置启用时为元数据请求建立观测状态。
  if (fuseConfig.metadata_observer().enable()) {
    // 按每个分片内每个时间桶的键数上限限制观测规模。
    metadataRequestObserver.emplace(fuseConfig.metadata_observer().max_keys_per_shard_bucket());
  // 未启用时不保留观测器。
  } else {
    // 清空可选对象，后面也不会注册过期任务。
    metadataRequestObserver.reset();
  }

  // 挂载信息查询向用户态返回集群标识作为挂载名。
  fuseMount = appInfo.clusterId;
  // 名称达到三十二字节就触发致命检查，固定长度返回区还需容纳结尾零字节。
  XLOGF_IF(FATAL,
           fuseMount.size() >= 32,
           "FUSE only support mount name shorter than 32 characters, but {} got.",
           fuseMount);

  // 只按路径语法归一化挂载点，不要求路径已经挂载。
  fuseMountpoint = Path(mountPoint).lexically_normal();

  // 仅在配置提供重挂载前缀时覆盖对外使用的路径标识。
  if (fuseConfig.remount_prefix()) {
    // 前缀和实际挂载路径使用相同的规范化规则。
    fuseRemountPref = Path(*fuseConfig.remount_prefix()).lexically_normal();
  }

  // 环境变量存在就优先采用，即使内容为空也不再读取文件。
  if (const char *env_p = std::getenv("HF3FS_FUSE_TOKEN")) {
    XLOGF(INFO, "Use token from env var");
    // 复制环境中的原始字符串，不执行文件分支的空白裁剪。
    fuseToken = std::string(env_p);
  // 未设置环境变量时才使用启动参数指定的令牌文件。
  } else {
    XLOGF(INFO, "Use token from config");
    // 在创建远端客户端前读取挂载凭据。
    auto tokenRes = loadFile(tokenFile);
    // 文件读取失败直接向启动方返回错误。
    RETURN_ON_ERROR(tokenRes);
    // 去除文件首尾空白，避免把末尾换行作为凭据的一部分。
    fuseToken = folly::trimWhitespace(*tokenRes);
  }
  // attrTimeout = fuseConfig.attr_timeout();
  // entryTimeout = fuseConfig.entry_timeout();
  // negativeTimeout = fuseConfig.negative_timeout();
  // symlinkTimeout = fuseConfig.symlink_timeout();
  //  enableReadCache = fuseConfig.enable_read_cache();
  // 记录初始化时请求的写回缓存策略，实际能力待内核协商。
  enableWritebackCache = fuseConfig.enable_writeback_cache();
  // 保存目录操作是否可并行的协商偏好。
  enableParallelDirops = fuseConfig.enable_parallel_dirops();
  // 保留未指定、强制开启和强制关闭三种原子截断配置。
  enableAtomicOTrunc = fuseConfig.enable_atomic_o_trunc();
  //  readonly = fuseConfig.readonly();
  // 为首批读请求设置是否预先清零缓冲区。
  memsetBeforeRead = fuseConfig.memset_before_read();
  // 供主循环设置空闲工作线程上限。
  maxIdleThreads = fuseConfig.max_idle_threads();
  // 由主循环按此选项决定是否为线程克隆会话描述符。
  cloneFd = fuseConfig.clone_fd();
  // 查询可用逻辑处理器数量，用于约束会话线程数。
  int logicalCores = std::thread::hardware_concurrency();
  // 返回非零才使用硬件并发度计算限制。
  if (logicalCores != 0) {
    // 取配置上限与逻辑处理器数一半向上取整后的较小值。
    maxThreads = std::min(fuseConfig.max_threads(), (logicalCores + 1) / 2);
  // 无法确定处理器数量时不再施加硬件上限。
  } else {
    // 直接采用配置的最大线程数。
    maxThreads = fuseConfig.max_threads();
  }
  // 读请求和对象提交共用此池，直写的堆副本也要在 registeredPayload 中转入此池。
  bufPool = net::RDMABufPool::create(fuseConfig.io_bufs().max_buf_size(), fuseConfig.sharedPoolSize());
  // 为排队的大块写入单独分配缓冲池，避免挤占读缓冲。
  writeBufPool = net::RDMABufPool::create(fuseConfig.io_bufs().max_buf_size(), fuseConfig.io_bufs().write_pool_size());
  // 等待名额按线程上限的一半向下取整，只有一个线程时写池耗尽就直接回退到堆。
  writePoolWaitLimit = std::make_unique<folly::fibers::Semaphore>(maxThreads / 2);

  // 以重挂载前缀或实际挂载路径初始化共享内存登记表并限制槽位数。
  iovs.init(fuseRemountPref.value_or(fuseMountpoint), fuseConfig.iov_limit());
  // 按同一容量建立环槽位和进程间提交信号量。
  iors.init(fuseConfig.iov_limit());
  // 建立用户配置表并注册全局配置变更时重算用户策略的回调。
  userConfig.init(fuseConfig);

  // 已有网络客户端时沿用其执行器和通信上下文。
  if (!client) {
    // 按异步请求执行器分片配置创建挂载点的网络客户端。
    client = std::make_unique<net::Client>(fuseConfig.client(), "Cli", fuseConfig.async_fuse_executor_shards(), true);
    // 网络启动失败时停止装配，避免后续桩使用未启动的客户端。
    RETURN_ON_ERROR(client->start());
  }
  // 桩工厂按目标地址创建序列化上下文，捕获的挂载对象必须活到工厂停用。
  auto ctxCreator = [this](net::AddressList addr) { return client->serdeCtx(std::move(addr)); };
  // 只有尚无管理客户端时才创建连接目标集群的实例。
  if (!mgmtdClient) {
    // 管理客户端持有服务桩工厂，为后续路由刷新和会话续期提供入口。
    mgmtdClient = std::make_shared<client::MgmtdClientForClient>(
        appInfo.clusterId,
        // 每个管理服务桩通过刚才的网络客户端取得通信上下文。
        std::make_unique<stubs::RealStubFactory<mgmtd::MgmtdServiceStub>>(ctxCreator),
        fuseConfig.mgmtd());
  }

  // 读取物理主机名，作为客户端身份和会话机器标识的输入。
  auto physicalHostnameRes = SysResource::hostname(/*physicalMachineName=*/true);
  // 物理机标识获取失败则无法按此规则构造会话。
  RETURN_ON_ERROR(physicalHostnameRes);

  // 另取容器内主机名，供管理端区分同机的挂载实例。
  auto containerHostnameRes = SysResource::hostname(/*physicalMachineName=*/false);
  // 容器主机名读取失败同样返回给启动方。
  RETURN_ON_ERROR(containerHostnameRes);

  // 生成本次启动独有的客户端标识，管理、存储和元数据调用沿用它。
  auto clientId = ClientId::random(*physicalHostnameRes);

  // 在发起首次续期前登记会话载荷，以十六进制标识本次客户端实例。
  mgmtdClient->setClientSessionPayload({clientId.uuid.toHexString(),
                                        // 声明会话属于文件系统挂载客户端。
                                        flat::NodeType::FUSE,
                                        // 把机器身份、实例描述、服务组和发布版本一起交给管理端。
                                        flat::ClientSessionData::create(
                                            /*universalId=*/*physicalHostnameRes,
                                            /*description=*/fmt::format("fuse: {}", *containerHostnameRes),
                                            appInfo.serviceGroups,
                                            appInfo.releaseVersion),
                                        // TODO: use real user info
                                        // 会话载荷当前使用默认用户信息，具体文件请求另取调用者身份。
                                        flat::UserInfo{}});

  // 管理端续期回包携带配置时转交应用更新，需在启动后台任务前注册。
  mgmtdClient->setConfigListener(ApplicationBase::updateConfig);

  // 在网络后台执行器上启动管理客户端，等待启动协程结束。
  folly::coro::blockingWait(mgmtdClient->start(&client->tpg().bgThreadPool().randomPick()));
  // 等待非强制路由刷新，刷新返回错误也继续尝试建立会话。
  folly::coro::blockingWait(mgmtdClient->refreshRoutingInfo(/*force=*/false, "fuse_startup"));
  // 会话建立重试耗尽则返回错误，不再继续创建存储客户端。
  RETURN_ON_ERROR(establishClientSession(*mgmtdClient));

  // 工厂按配置创建并启动存储实现，共用管理路由和后台执行器。
  storageClient = storage::client::StorageClient::create(clientId,
                                                         fuseConfig.storage(),
                                                         *mgmtdClient,
                                                         &client->tpg().bgThreadPool().randomPick());

  // 工厂失败可返回空指针，此分支只控制指标登记，未在这里中止初始化。
  if (storageClient) {
    // 将实现类型作为标签记录，便于区分不同挂载所用的存储路径。
    storageClientType.set(
        1,
        monitor::TagSet{
            {monitor::TagKey::kTag, std::string(magic_enum::enum_name(fuseConfig.storage().implementation_type()))}});
  }

  // bufPool funds put commit staging.
  // 对象目录复用存储客户端和共享暂存池，删除与列举分别设置批量上限。
  blobDir = std::make_shared<blobdir::BlobDirectory>(storageClient,
                                                     bufPool,
                                                     fuseConfig.blob_dir().remove_chunks_batch_size(),
                                                     fuseConfig.blob_dir().list_batch_size());

  // 元数据工厂另启通信客户端和后台任务，并共享前面建立的管理与存储实例。
  auto metaClientResult =
      meta::client::MetaClientImpl::create(clientId,
                                           fuseConfig.meta(),
                                           mgmtdClient,
                                           storageClient,
                                           // 允许元数据客户端参与动态条带扩展。
                                           true /* dynStripe */,
                                           // 每次检查都按请求用户读取当前只读策略，回调借用挂载对象。
                                           [this](const flat::UserInfo &user) { return userConfig.readonly(user); });
  // 元数据客户端创建失败则返回原错误，尚不启动环形队列工作协程。
  RETURN_ON_ERROR(metaClientResult);
  // 将结果中的共享引用移入挂载状态，供前台和后台调用。
  metaClient = std::move(*metaClientResult);

  // 创建有界任务队列，监听线程在队列满时等待消费者腾出位置。
  iojq = std::make_unique<BoundedQueue<IoRingJob>>(fuseConfig.io_jobq_size());

  // 以配置的等待时长初始化信号量超时参数。
  jitter = fuseConfig.submit_wait_jitter();
  //  maxJobs = fuseConfig.max_jobs_per_ioring();

  // 环形队列和同步任务复用网络客户端的后台执行器组。
  auto &tp = client->tpg().bgThreadPool();
  // 读取批量处理协程数，与监听线程数分开控制。
  auto coros = fuseConfig.batch_io_coros();
  // 为每个工作协程保留一个停机时可等待的完成凭据。
  ioWorkerFutures.reserve(coros);
  XLOGF(INFO,
        "Starting {} IO ring workers on {} client BG executors ({} threads)",
        coros,
        tp.size(),
        tp.getPoolStats().threadCount);
  // 逐个启动长期消费任务，共同从有界队列取作业。
  for (int i = 0; i < coros; ++i) {
    // 按编号轮转分配执行器，协程数可多于执行器数。
    auto exec = &tp.get(i % tp.size());
    // 保留启动返回的完成凭据，停机时逐一等待。
    ioWorkerFutures.push_back(
        // 各协程用独立取消源连接到统一令牌，子任务不直接争用同一取消状态。
        co_withCancellation(cancelIos.getToken(), withIsolatedCancellation(ioRingWorker(i))).scheduleOn(exec).start());
  }

  // 管道监听初始化失败会直接返回，已启动的工作协程留给 stop 取消并等待。
  RETURN_ON_ERROR(doorbells.init());
  // 启动等待共享提交信号量的线程。
  ioWatches.emplace_back(folly::partial(&FuseClients::watch, this));
  // 另起线程处理按文件描述符注册的环发出的管道通知。
  ioWatches.emplace_back(folly::partial(&FuseClients::watchDoorbells, this));

  // 创建按节点编号排队的同步协程池，独立限制实际同步并发量。
  periodicSyncWorker = std::make_unique<CoroutinesPool<InodeId>>(config->periodic_sync().worker());
  // 先绑定单节点同步处理函数，再让定时扫描向池中投递任务。
  periodicSyncWorker->start(folly::partial(&FuseClients::periodicSync, this), tp);

  // 选取后台执行器承载周期任务，停机时通过同一个调度器等待它们退出。
  periodicSyncRunner = std::make_unique<BackgroundRunner>(&tp.pickNextFree());
  // 调度器先执行首轮扫描，后续从本轮开始时刻算起，只等待扣除扫描耗时后的剩余间隔。
  periodicSyncRunner->start("PeriodSync", folly::partial(&FuseClients::periodicSyncScan, this), [&]() {
    // 在配置间隔的 0.7 到 1.3 倍之间随机取值，错开多个挂载点的扫描。
    return config->periodic_sync().interval() * folly::Random::randDouble(0.7, 1.3);
  });
  // 读会话上报独立调度，不依赖普通周期同步开关。
  periodicSyncRunner->start("ReadSessions", folly::partial(&FuseClients::reportReadSessions, this), [this]() {
    // Capped so the longest gap at the largest interval stays within the protection budget.
    // 两分钟只限制抖动后的目标周期，本轮分批上报和重试本身可能耗时更久。
    return std::min<Duration>(config->read_sessions().report_interval() * folly::Random::randDouble(0.7, 1.3), 2_min);
  });

  // 只有已构造观测器才可运行直接解引用它的过期任务。
  if (metadataRequestObserver) {
    // 每秒清理一次过期观测桶，即使没有新请求也能回收空间。
    periodicSyncRunner->start("MetadataObserverExpire",
                              folly::partial(&FuseClients::expireMetadataObservation, this),
                              [] { return 1_s; });
  }

  // 封装首次装载和后续配置变更共用的文件名后缀更新步骤。
  auto updateSuffixes = [this, &fuseConfig] {
    // 独占后缀索引，避免文件名匹配方读到替换中的状态。
    auto index = sessionlessSuffixes.wlock();
    // 用当前配置重建整份索引，使已删除的后缀不再命中。
    *index = SessionlessSuffixes(fuseConfig.sessionless_write().suffixes());
  };
  // 保存回调注册凭据，停机时注销对配置和挂载对象的借用。
  onFuseConfigUpdated = fuseConfig.addCallbackGuard([&fuseConfig = fuseConfig, this, updateSuffixes] {
    // 重建索引不改已有节点的标记，后续按名称查找、创建或重命名时才有机会重新匹配。
    updateSuffixes();
    // attrTimeout = fuseConfig.attr_timeout();
    // entryTimeout = fuseConfig.entry_timeout();
    // negativeTimeout = fuseConfig.negative_timeout();
    // symlinkTimeout = fuseConfig.symlink_timeout();
    //    readonly = fuseConfig.readonly();
    //    enableReadCache = fuseConfig.enable_read_cache();
    // 让后续读请求看到新的缓冲清零策略。
    memsetBeforeRead = fuseConfig.memset_before_read();
    // 统一转换为纳秒，监听线程用它计算下一次绝对截止时间。
    jitter = std::chrono::duration_cast<std::chrono::nanoseconds>(fuseConfig.submit_wait_jitter());
    // 刷新对象删除和列举的批量上限，复用现有存储客户端。
    blobDir->setBatchSizes(fuseConfig.blob_dir().remove_chunks_batch_size(), fuseConfig.blob_dir().list_batch_size());
    // 配置变更后按本次挂载已协商的能力检查对象目录是否可用。
    warnIfBlobDirInactive();
    //    maxJobs = fuseConfig.max_jobs_per_ioring();
  });

  // 注册回调后主动装载当前后缀，首次请求无需等待配置变化。
  updateSuffixes();
  // 启动失效通知执行器，内核会话由主循环创建后再关联。
  notifier.start(fuseConfig.notify_inval_threads());

  // 客户端和后台任务已装配完成，内核挂载及能力协商仍由后续主循环执行。
  return Void{};
}

// 在内核会话销毁前先停通知生产者，再等待已排队的通知结束。
void FuseClients::stopFuseNotifications() {
  // 兼顾初始化未完成和异步请求池已触发过停机的情况。
  if (periodicSyncRunner) {
    // 等待定时任务停止，避免继续向同步协程池投递节点。
    folly::coro::blockingWait(periodicSyncRunner->stopAll());
    // 释放调度器，使重复停机跳过本阶段。
    periodicSyncRunner.reset();
  }
  // 同步池可能已启动而定时任务尚未建立。
  if (periodicSyncWorker) {
    // 取消取件并等待正在处理的同步返回，期间仍可发通知，队列中剩余编号不保证逐个同步。
    periodicSyncWorker->stopAndJoin();
    // 释放已停止的协程池及其队列。
    periodicSyncWorker.reset();
  }
  // 等待通知队列处理完毕，再独占会话锁断开内核会话引用。
  notifier.close();
}

// 按后台任务、共享内存、远端客户端和底层执行器的顺序停止挂载服务。
void FuseClients::stop() {
  // 复用异步请求池退出时的通知收尾逻辑，重复调用也可安全跳过已停部分。
  stopFuseNotifications();
  // 若配置回调已经注册，须在释放其访问的对象前注销。
  if (onFuseConfigUpdated) {
    // 销毁注册凭据，撤销后缀和对象批量配置的更新回调。
    onFuseConfigUpdated.reset();
  }
  // 单独撤销用户配置表订阅的全局更新回调。
  userConfig.stop();

  XLOGF(INFO, "Stopping {} IO watcher threads", ioWatches.size());
  // 先向全部监听线程发出停止信号，再等待任一线程退出。
  for (auto &t : ioWatches) {
    // 触发线程的停止令牌，管道监听还会通过回调唤醒阻塞等待。
    t.request_stop();
  }

  XLOGF(INFO, "Joining IO watcher threads");
  // 逐一等待提交扫描结束，此时工作协程仍能消费满队列中的任务。
  for (size_t i = 0; i < ioWatches.size(); ++i) {
    // 仅对仍关联执行线程的对象执行等待。
    if (ioWatches[i].joinable()) {
      XLOGF(INFO, "Joining IO watcher thread #{}", i);
      // 等待当前监听线程不再访问环表或向队列提交作业。
      ioWatches[i].join();
    }
  }

  // 释放已退出的监听线程对象。
  ioWatches.clear();
  XLOGF(INFO, "IO watcher threads stopped");

  XLOGF(INFO, "Requesting cancellation for IO workers");
  // 没有监听线程继续投递后，通知所有环形队列工作协程取消。
  cancelIos.requestCancellation();
  // 逐个等待工作协程返回，取消请求本身并不表示共享内存已可释放。
  for (size_t i = 0; i < ioWorkerFutures.size(); ++i) {
    XLOGF(INFO, "Waiting for IO worker #{}", i);
    // 只等待该协程结束，不在这里提取其返回值。
    std::move(ioWorkerFutures[i]).wait();
  }

  // 等待的是消费者退出，不能据此认定排队作业都已发布完成项。
  ioWorkerFutures.clear();
  XLOGF(INFO, "IO workers stopped");

  // Clear all IOV and IoRing entries before tearing down clients.
  // The ShmBuf custom deleters reference function-local static monitor recorders
  // in IovTable::addIov(). If we let these tables be destroyed implicitly during
  // exit-time static destruction, those recorders may already be destroyed, causing
  // use-after-free. By clearing here, deleters run while recorders are still alive.
  // IoRings also hold shared_ptr<ShmBuf> (via IoRing::shm_), so they must be
  // cleared too.
  // 仅在环表已分配时清理，因为环本身也持有共享内存引用。
  if (iors.ioRings) {
    // 读取已分配槽位的上界，其中可能存在已移除的空槽。
    auto n = iors.ioRings->slots.nextAvail.load();
    // 遍历上界以内的每个环槽位，不能按当前活跃数量截断。
    for (int i = 0; i < n; ++i) {
      // 对仍存在的环关闭轮询通知，再移除表中的引用。
      iors.rmIoRing(i);
    }
  }
  // 共享缓冲表也可能因启动提前失败而不存在。
  if (iovs.iovs) {
    // 取共享缓冲表自己的槽位上界，不能沿用环表范围。
    auto n = iovs.iovs->slots.nextAvail.load();
    // 逐槽释放表持有的共享内存引用。
    for (int i = 0; i < n; ++i) {
      // 原子置空后由最后一个持有者触发删除器，减少退出时访问已析构记录器的风险。
      iovs.iovs->table[i].store(std::shared_ptr<lib::ShmBuf>());
    }
  }

  // 先释放对象协议封装持有的存储客户端引用。
  blobDir.reset();  // before the storage client it wraps

  // 元数据客户端存在时须在其依赖的存储和管理客户端之前停止。
  if (metaClient) {
    // 停止元数据后台任务及其自有通信客户端。
    metaClient->stop();
    // 释放挂载点持有的元数据客户端引用。
    metaClient.reset();
  }
  // 工厂未成功创建存储客户端时跳过此阶段。
  if (storageClient) {
    // 在管理路由和后台执行器仍有效时停止存储客户端。
    storageClient->stop();
    // 解除挂载点对存储实例的共享持有。
    storageClient.reset();
  }
  // 管理客户端可能在会话建立失败之前就已启动。
  if (mgmtdClient) {
    // 等待管理客户端的后台活动停止后再拆除公共网络资源。
    folly::coro::blockingWait(mgmtdClient->stop());
    // 释放管理客户端及其持有的桩工厂引用。
    mgmtdClient.reset();
  }
  // 只有网络客户端已经构造才需要回收执行器。
  if (client) {
    // 等待底层网络线程退出，至此上层任务已不再依赖它们。
    client->stopAndJoin();
    // 清空独占指针，后续析构不会再次关闭这一实例。
    client.reset();
  }
}

// 持续消费环形队列作业，并在完成后尝试认领同一环的剩余提交。
CoTask<void> FuseClients::ioRingWorker(int i) {
  XLOGF(DBG, "io worker #{} started", i);

  // 每个工作协程独享可复用的批处理状态，单次处理结束时清空其中的引用。
  IoRingProcessState processState;

  // 正常完成后继续取下一批，收到取消异常才退出工作循环。
  while (true) {
    // 将本轮等待和处理抛出的异常收进结果，统一区分取消与意外失败。
    auto res = co_await folly::coro::co_awaitTry([this, &processState]() -> CoTask<void> {
      // 异步等待一个已认领的作业，取走后向生产者归还队列容量。
      auto job = co_await iojq->co_dequeue();

      XLOGF(DBG, "got io job {} spt {} to proc {}", (void *)job.ior.get(), job.sqeProcTail, job.size());

      // 同一处理入口共用排队延迟记录器。
      static monitor::LatencyRecorder ioJobQueueLatency("fuse_io.job_queue_latency");
      // 从作业创建算到出队，尚不包含本次存储执行时间。
      ioJobQueueLatency.addSample(SteadyClock::now() - job.createTime);

      // for (int i = 0; i < 4; ++i) {
      //   XLOGF(DBG, "sqe #{} {}", i, ior->sqeSection[i]);
      // }

      // 若后续作业已认领却无法重新入队，就在当前协程接着处理。
      while (true) {
        // 只有非严格且 ioDepth 为零的环能扩充最后认领的作业，还受完成槽、条数和可选字节上限约束。
        job.ior->startJob(job, config->io_job_extend_cap(), config->io_job_extend_max_bytes());
        // 开启积压合并且环上仍有未认领项时，监听方此前可能为本作业暂缓了认领。
        if (config->io_job_merge_min_backlog() > 0 && job.ior->hasUnclaimedSqes()) {
          // the watcher may have held this ring while the job was queued, claim what wasn't folded in
          // 重新唤醒信号量监听线程，让未能并入本批的提交也有处理机会。
          sem_post(iors.sem.get());
        }
        XLOGF(DBG, "to do io job {} spt {} to proc {}", (void *)job.ior.get(), job.sqeProcTail, job.size());
        // 提供批量节点查询回调，输出位置必须与提交项逐一对应。
        auto lookupFiles = [this](std::vector<std::shared_ptr<RcInode>> &ins,
                                  const IoArgs *args,
                                  const IoSqe *sqes,
                                  int sqec) -> CoTask<void> {
          // 仅在本批内记住上一项的文件编号，首项总是查表。
          auto lastIid = 0ull;

          // 整批查找期间持节点表共享锁，阻止遗忘路径移除表项，返回后靠共享引用保活。
          auto lock = co_await inodesMutex.co_scoped_lock_shared();
          // 按作业内的提交顺序解析每个文件，保留重复项和缺失项的位置。
          for (int i = 0; i < sqec; ++i) {
            // 提交项保存的是参数槽下标，实际文件编号要从对应槽读取。
            auto idn = args[sqes[i].index].fileIid;
            // 除首项外，相邻请求指向同一文件时复用上次查找结果。
            if (i && idn == lastIid) {
              // 复制上一份共享引用，即使上次未找到也保留空占位。
              ins.emplace_back(ins.back());
              // 本项已生成结果，不再重复访问节点表。
              continue;
            }

            // 更新相邻项比较基准，下一项可复用本次结果。
            lastIid = idn;
            // 将环上传入的数值转换为节点表使用的强类型键。
            auto iid = meta::InodeId(idn);
            // 只查已有节点，环形队列请求不会因此增加内核查找引用。
            auto it = inodes.find(iid);
            // 缺失时保留空指针，普通文件由处理方逐项报错，对象控制文件另行分派。
            ins.push_back(it == inodes.end() ? (std::shared_ptr<RcInode>()) : it->second);
          }
        };
        // 提供共享缓冲查询回调，逐项返回持有映射的视图或参数错误。
        auto lookupBufs =
            [this](std::vector<Result<lib::ShmBufForIO>> &bufs, const IoArgs *args, const IoSqe *sqe, int sqec) {
              XLOGF(DBG, "bufs size {} args {} sqec {}", bufs.size(), (void *)args, sqec);

              // 初始化上次成功查找的缓冲标识，首项由下标条件排除复用。
              auto lastId = Uuid::zero();
              // 缓存共享引用，避免连续访问同一注册缓冲时反复查表。
              std::shared_ptr<lib::ShmBuf> lastShm;

              // 读锁保护标识到槽位的映射，阻止整批查找期间注册或移除改写索引。
              std::shared_lock lock(iovs.shmLock);
              // 逐个提交项产生一个结果，单项失败不取消后面的请求。
              for (int i = 0; i < sqec; ++i) {
                // 按提交项的下标取本次缓冲偏移和读写长度。
                auto &arg = args[sqe[i].index];
                // 使用独立标识对象承接共享参数中的原始字节。
                Uuid id;
                // 按固定宽度复制缓冲标识，供注册表精确匹配。
                memcpy(id.data, arg.bufId, sizeof(id.data));

                // 这一项的局部共享引用稍后移交给读写视图。
                std::shared_ptr<lib::ShmBuf> shm;
                // 后续项命中缓存标识时走复用路径，不进入下方重新查表和范围比较分支。
                if (i && id == lastId) {
                  // 复制缓存引用，当前项仍使用自己的字节偏移。
                  shm = lastShm;
                  XLOGF(DBG,
                        "i {} id {} last id {} last shm {}",
                        i,
                        id.toHexString(),
                        lastId.toHexString(),
                        (void *)lastShm.get(),
                        (void *)shm.get());
                // 首项或缓存未命中时按标识解析注册槽位。
                } else {
                  // 查询缓冲标识对应的描述符，不能把标识直接当数组下标。
                  auto it = iovs.shmsById.find(id);
                  // 未登记或已移除的缓冲没有有效槽位。
                  if (it == iovs.shmsById.end()) {
                    // 保存此项的非法参数错误，后续按原提交位置返回。
                    bufs.emplace_back(makeError(StatusCode::kInvalidArg, "buf id not found"));
                    XLOGF(DBG, "buf id not found");
                    // 跳过当前项，不用失败结果替换上次成功缓存。
                    continue;
                  }

                  // 取出索引中的槽位号，再从原子表加载实际映射。
                  auto iovd = it->second;
                  // 持有映射的共享引用，使后续异步处理不依赖表项继续存在。
                  shm = iovs.iovs->table[iovd].load();
                  XLOGF(DBG, "id {} iovd {} shm ptr {}", id.toHexString(), iovd, (void *)shm.get());
                  // 标识仍有索引但槽位为空时也无法构造缓冲视图。
                  if (!shm) {
                    // 向当前提交项报告缓冲不可用。
                    bufs.emplace_back(makeError(StatusCode::kInvalidArg, "buf id not found"));
                    XLOGF(DBG, "buf id not found");
                    // 不解引用空映射，继续解析下一项。
                    continue;
                  // 新查到映射时比较请求末端与缓冲字节数，末端恰等于容量合法。
                  } else if (shm->size < arg.bufOff + arg.getIoLen()) {
                    // 记录偏移和长度组合超出映射的错误。
                    bufs.emplace_back(makeError(StatusCode::kInvalidArg, "invalid buf off and/or io len"));
                    XLOGF(DBG, "invalid buf off and/or io len");
                    // 不为越界项创建读写视图。
                    continue;
                  }

                  // 只有成功取到映射并通过本次范围比较才更新缓存键。
                  lastId = id;
                  // 保留与缓存键配对的共享引用，供后续命中时复制。
                  lastShm = shm;

                  XLOGF(DBG, "last id {} last shm {}", lastId.toHexString(), (void *)lastShm.get());
                }

                XLOGF(DBG, "shm buf #{} ptr {} buf off {}", i, (void *)shm.get(), arg.bufOff);
                // 把映射和本项起始偏移交给处理方，后续还需核验用户并取得注册内存句柄。
                bufs.emplace_back(lib::ShmBufForIO(std::move(shm), arg.bufOff));
              }
            };

        // 普通写先结清在途计数，混合批次还要等对象分支结束，随后发布带原请求下标的完成项并通知轮询者。
        co_await job.ior->process(job,
                                  processState,
                                  *storageClient,
                                  // 使用挂载点的存储操作选项，具体用户限制由处理方另查。
                                  config->storage_io(),
                                  userConfig,
                                  // 移交节点查找回调，处理方等待其返回后才使用整批引用。
                                  std::move(lookupFiles),
                                  // 缓冲查找在处理协程内同步执行，回调返回时已释放索引读锁。
                                  std::move(lookupBufs));

        // 队列当前已满时不再由消费者预先认领后续作业。
        if (iojq->full()) {
          // 通知监听方重新扫描，避免消费者阻塞在自己负责腾空的队列上。
          sem_post(iors.sem.get());  // wake the watcher
        // 队列尚有空间且同一环还有待认领项时尝试接续。
        } else if (job.ior->hasUnclaimedSqes()) {
          // 最多取一个作业，取消监听端的在途数与最小批量限制，仍按积压判断合并。
          auto jobs = job.ior->jobsToProc(1, 0, 0, shouldMergeJobs());
          // 即使先前看到了提交，其他线程抢先认领、批次未凑齐或完成槽不足都可能使结果为空。
          if (!jobs.empty()) {
            // 将下一批已认领的提交移入当前局部变量。
            job = std::move(jobs.front());
            // 非阻塞入队若抢不到空位会在移动作业前返回失败。
            if (!iojq->try_enqueue(std::move(job))) {
              XLOGF(DBG,
                    "failed to enqueue, loop again with job {} spt {} to proc {}",
                    (void *)job.ior.get(),
                    job.sqeProcTail,
                    job.size());
              // 当前协程直接处理仍持有的作业，避免丢失已经认领的提交。
              continue;
            }
          }
        }

        // 本轮无需就地接续，返回外层循环等待队列分配。
        break;
      }
    }());
    // 逐项业务错误已通过完成队列返回，这里只区分协程异常。
    if (UNLIKELY(res.hasException())) {
      // 取消是工作协程响应停机请求的正常出口。
      if (res.hasException<OperationCancelled>()) {
        XLOGF(INFO, "io worker #{} cancelled", i);
        // 退出外层循环，使停机方等待的完成凭据就绪。
        break;
      // 其他异常无法按正常逐项结果收尾。
      } else {
        // 当前实现将意外的工作协程异常视为致命错误。
        XLOGF(FATAL, "got exception in io worker #{}", i);
      }
    }
  }
}

// 扫描所有已分配环槽位，持续认领直至整轮没有新作业。
bool FuseClients::scanIoRings() {
  // 跨轮保存是否至少投递过一个作业，供监听方更新活跃时间。
  auto found = false;
  // 当前轮是否取到作业单独记录，用来判定何时停止扫描。
  auto gotJobs = false;
  // 每次唤醒至少遍历一次环表。
  do {
    // 清除上一轮的进展标记，不影响本次调用的累计结果。
    gotJobs = false;

    // 每轮重新读取已分配槽位上界，以便后续轮次看到新注册的环。
    auto n = iors.ioRings->slots.nextAvail.load();
    // 按槽位顺序给每个环一次认领机会。
    for (int i = 0; i < n; ++i) {
      // 原子取得共享引用，即使并发注销也能完成本次访问。
      auto ior = iors.ioRings->table[i].load();

      // 跳过空槽和提交头尾相同的环，实际可取数量仍由环内判断。
      if (ior && ior->hasUnclaimedSqes()) {
        // 按单环作业上限认领提交，并为完成项预留空间。
        auto jobs = ior->jobsToProc(config->max_jobs_per_ioring(),
                                    // 自适应批量模式下限制繁忙环已认领但尚未完成的作业数。
                                    config->io_ring_max_outstanding_jobs(),
                                    // 繁忙环可暂留过小批次，空闲环无需等到该阈值。
                                    config->io_ring_min_claim_ios(),
                                    // 队列积压时允许已排队的作业在出队时吸收新提交。
                                    shouldMergeJobs());
        // 逐个转移本环已认领的作业，空结果不会令扫描继续空转。
        for (auto &&job : jobs) {
          XLOGF(DBG, "got io job {} spt {} to proc {}, enqueuing", (void *)ior.get(), job.sqeProcTail, job.size());
          // 只要实际得到一个作业，本轮结束后就再扫一次。
          gotJobs = true;
          // 队列满时监听线程等待空位，入队只代表交给工作协程处理。
          iojq->enqueue(std::move(job));
        }
      }
    }
    // 累计之前轮次的进展，最后一次空扫描不会覆盖成功记录。
    found |= gotJobs;
  // 一轮完全没有取到作业才结束，包括暂时受批量条件限制的情况。
  } while (gotJobs);  // loop till we found no more jobs and then block in the next iter
  // 告知调用者本次是否曾投递作业，不代表存储请求已经完成。
  return found;
}

// A second watcher for rings registered by fd, which ring their pipes instead
// of the submit semaphore; jobsToProc() already runs concurrently from the IO
// workers. A ring of a doorbell is worth what a post of the semaphore is, one
// scan round. Clients that ring faster than the rounds run thus keep this thread
// scanning, as they keep the semaphore watcher: with one round per wakeup it
// drained every doorbell before each round and slept whenever it found them
// silent, and the IOs submitted meanwhile waited for it. The rounds owed after
// a wakeup are capped so that a burst cannot keep the thread spinning long
// after it, as a backlog of semaphore posts does.
// 监听以管道通知提交的环，收到通知后与信号量线程共用扫描逻辑。
void FuseClients::watchDoorbells(std::stop_token stop) {
  // 每次唤醒最多调用 scanIoRings 1024 次，每次调用内部仍会扫到整轮没有新作业为止。
  static constexpr size_t kMaxRoundsPerWakeup = 1024;

  folly::setThreadName("IoDoorbell");
  // 停止回调写入唤醒描述符，使无限期等待也能响应线程退出。
  std::stop_callback onStop(stop, [this] { doorbells.wake(); });
  // 每次阻塞前检查停机令牌。
  while (!stop.stop_requested()) {
    // 等待并读尽就绪管道，按收到的通知字节数计算有上限的扫描轮数。
    auto rounds = std::min(doorbells.wait(-1), kMaxRoundsPerWakeup);
    // 每消耗一次通知执行一轮，批次中途收到停机请求也会退出。
    for (; rounds > 0 && !stop.stop_requested(); --rounds) {
      // 扫描整张环表，由环内认领逻辑协调其他监听线程和工作协程。
      scanIoRings();
    }
  }
}

// 监听共享提交信号量，短时间连续有作业时可改用轮询。
void FuseClients::watch(std::stop_token stop) {
  folly::setThreadName("IoWatch");
  XLOGF(DBG, "io watch thread started");

  // 统计轮询阶段实际找到作业的扫描次数。
  static monitor::CountRecorder spinGotJobs("fuse_io.spin_got_jobs");
  // 以线程启动时刻作为初始活跃时间，允许启动后直接进入短时轮询。
  auto lastActive = std::chrono::steady_clock::now();
  // 每次重新等待或轮询前检查是否需要停止。
  while (!stop.stop_requested()) {
    // 按轮读取热更新的轮询窗口，单位为微秒。
    auto spinUs = config->io_watch_spin_us();
    // 只有窗口为正且距最近活跃时间未超限才继续忙轮询。
    auto spinning = spinUs > 0 && std::chrono::steady_clock::now() - lastActive <= std::chrono::microseconds(spinUs);
    // 退出轮询窗口后使用有截止时间的信号量等待。
    if (!spinning) {
      // 准备信号量接口要求的绝对截止时间。
      struct timespec ts;
      // 获取实时时钟失败时不能使用尚未初始化的时间值。
      if (clock_gettime(CLOCK_REALTIME, &ts) < 0) {
        // 回到循环起点复查停机信号并重新取时。
        continue;
      }

      // 将配置的相对等待纳秒数加到当前时刻。
      auto nsec = ts.tv_nsec + jitter.load().count();
      // 不足一秒的余数放回纳秒字段。
      ts.tv_nsec = nsec % 1000000000;
      // 把跨过的整秒进位到秒字段。
      ts.tv_sec += nsec / 1000000000;
      // 仅明确超时时跳过扫描，取得信号或其他等待错误都继续向下执行。
      if (sem_timedwait(iors.sem.get(), &ts) < 0 && errno == ETIMEDOUT) {
        // 超时只让线程复查停机和轮询条件，本次不扫描环表。
        continue;
      }
    }

    XLOGF(DBG, "to look for io jobs");

    // 无论因信号唤醒还是主动轮询，都尝试取尽当前可认领的作业。
    auto found = scanIoRings();

    // 主动扫描没有消耗提交方同时发出的信号，需要单独清理。
    if (spinning) {
      // sqes found by polling are announced via the semaphore as usual; drain it so
      // the posts don't accumulate and cause redundant scan rounds once we go back
      // to blocking. a post consumed just before its sqe is visible only delays the
      // scan to the next poll round or, at worst, the submit_wait_jitter timeout.
      // 非阻塞地逐个消耗积压信号，避免回到阻塞模式后反复被旧通知唤醒。
      while (sem_trywait(iors.sem.get()) == 0) {
      }
      // 仅当主动扫描实际投递过作业时计为一次命中。
      if (found) {
        // 每次命中加一，与扫描取出的作业数量无关。
        spinGotJobs.addSample(1);
      }
    }
    // 信号唤醒和主动轮询找到作业都能延长活跃窗口。
    if (found) {
      // 从本次扫描结束重新计时，空扫描不会延长轮询。
      lastActive = std::chrono::steady_clock::now();
    }
  }
}

// 定时清理不再处于观测窗口的元数据请求记录。
CoTask<void> FuseClients::expireMetadataObservation() {
  // 观测器逐分片移出过期桶并在锁外释放，返回剩余哈希表占用字节数。
  metadataObserverMemoryBytes.set(metadataRequestObserver->expire());
  co_return;
}

// 按挂载点汇总仍打开的文件，向元数据服务上报持续打开的读会话。
CoTask<void> FuseClients::reportReadSessions() {
  // 首次调用时固定指标使用的挂载路径，优先采用重挂载前缀。
  static const auto mountName = fuseRemountPref.value_or(fuseMountpoint).native();
  // 只统计打开或创建时登记了读会话的节点，同一节点的多个句柄只计一次。
  static monitor::ValueRecorder readSessionInodes("fuse.read_session_inodes",
                                                  monitor::TagSet{{monitor::TagKey::kMountName, mountName}},
                                                  false,
                                                  true);
  // 另记注册表存续期间的峰值，包含两轮扫描之间已关闭的文件。
  static monitor::ValueRecorder readSessionPeakInodes("fuse.read_session_peak_inodes",
                                                      monitor::TagSet{{monitor::TagKey::kMountName, mountName}},
                                                      false,
                                                      true);
  // 先取登记节点总数，随后筛选候选时才应用最短打开时长。
  readSessionInodes.set(readSessions.openInodes());
  // 在注册表锁内筛出持续打开足够久的节点，返回独立列表供异步发送。
  auto inodes = readSessions.snapshot(config->read_sessions().min_open_age());
  // 读取注册时累计的峰值，避免周期采样漏掉短时高峰。
  readSessionPeakInodes.set(readSessions.peakInodes());
  // 禁用上报时仍完成本地统计和快照清理，随后跳过远端请求。
  if (!config->read_sessions().enable()) co_return;

  // Recheck each batch against live handles after earlier batches have finished.
  // MetaClient keeps this new observation time unchanged throughout its retries.
  // 元数据客户端按批重试，某批 RPC 失败后仍可发送后续批次，遍历结束时返回首个错误。
  auto result = co_await metaClient->reportReadSessions(std::move(inodes),
                                                        // 复查只看节点是否仍有登记，关闭后重开的节点不再核对时长，同批重试沿用采样时间。
                                                        [this](auto &batch) { return readSessions.resample(batch); });
  // 上报失败只限频记录，下一轮重新采样当前句柄。
  if (result.hasError()) {
    XLOGF_EVERY_MS(WARN, 5000, "Failed to report FUSE read sessions: {}", result.error());
  }
}

// 为同步协程池选取本轮节点，单独保留关闭失败后的提交责任。
CoTask<void> FuseClients::periodicSyncScan() {
  // Failed closes are retried even with periodic sync disabled. In read-only mode, the worker
  // drops pending ownership without flushing data, so forgotten inodes can still be released.
  // 在锁内复制待提交集合，复制后立即解锁，不跨入队等待持锁。
  auto pending = *co_await pendingCommits.coLock();
  // 只读或关闭普通周期同步时仍需处理之前接管的关闭失败。
  if (config->readonly() || !config->periodic_sync().enable()) {
    // 工作协程会重查待提交标记，若记录的写入者已只读，则放弃补交并尝试释放节点。
    for (auto inode : pending) {
      // 异步等候队列容量，仅投递节点编号，不在扫描协程里访问存储。
      co_await periodicSyncWorker->enqueue(inode);
    }
    // 保留普通脏集合原状，结束本轮扫描。
    co_return;
  }

  XLOGF(INFO, "periodicSyncScan run");
  // 本地有序集合接收本轮取出的脏节点，稍后与待提交节点去重。
  std::set<InodeId> dirty;
  {
    // 独占脏集合直到本轮选取结束，避免与写完成重新登记相互覆盖。
    auto guard = co_await dirtyInodes.coLock();
    // 限额只约束普通脏节点，关闭失败的待提交节点随后另行合入。
    auto limit = config->periodic_sync().limit();
    // 记录本次取走之前的积压量。
    dirtyInodesCnt.set(guard->size());
    // 未超过限额时可以一次接走整个集合。
    if (guard->size() <= limit) {
      // 用空集合替换共享集合，新完成的写可在解锁后重新登记。
      dirty = std::exchange(*guard, {});
    // 超限时仅从共享集合移出本轮可处理的部分。
    } else {
      XLOGF(WARN, "dirty inodes {} > limit {}", guard->size(), limit);
      // 从上次限量取出的编号本身找起，若它未重新入集合就从最小编号开始，不会直接找后继。
      auto iter = guard->find(lastSynced);
      // 持续取到本轮限额，限额为零时不移出普通脏项。
      while (dirty.size() < limit) {
        // 未命中起点或已经走到末尾时回到集合开头。
        if (iter == guard->end()) {
          // 从当前最小的剩余节点编号继续选取。
          iter = guard->begin();
          // 进入超限分支且尚未取满时集合应非空，否则触发致命检查。
          XLOGF_IF(FATAL, iter == guard->end(), "iter == guard->end() shouldn't happen");
        // 迭代器指向有效元素时才执行移交。
        } else {
          // 在擦除前复制节点编号，避免使用失效的迭代器。
          auto inode = *iter;
          // 保存最近取出的编号，供下次超限扫描尝试定位。
          lastSynced = inode;
          // 擦除本项并接收后继位置，未选中的节点仍留在共享集合。
          iter = guard->erase(iter);
          // 将编号交给本地批次，后续入队无需继续持有集合锁。
          dirty.insert(inode);
        }
      }
    }
  }

  // 合入全部待提交节点，同一编号在本轮只入队一次。
  dirty.insert(pending.begin(), pending.end());
  // 在两个集合锁都已释放后遍历本地批次。
  for (auto inode : dirty) {
    // 队列满时挂起扫描协程，单个节点的同步成败由工作协程处理。
    co_await periodicSyncWorker->enqueue(inode);
  }

  co_return;
}

// 只在内核能力已确定后诊断对象目录开关为何未生效。
void FuseClients::warnIfBlobDirInactive() const {
  // 尚无配置、未请求启用或协商还没完成时都不报告能力冲突。
  if (!config || !config->blob_dir().enable() || !fuseCapabilitiesNegotiated.load(std::memory_order_acquire)) {
    // 避免把挂载初始化之前的默认值误判为内核拒绝。
    return;
  }
  // 缺少原子截断时打开请求无法可靠识别替换意图，需要重新协商挂载能力。
  XLOGF_IF(WARN,
           !atomicOTruncEnabled.load(std::memory_order_relaxed),
           "blob_dir.enable is on but ATOMIC_O_TRUNC is unavailable; blob directory support stays off; "
           "remount with ATOMIC_O_TRUNC enabled");
  // 写回缓存与对象提交所需的刷新语义不兼容，独立检查以便同时报告两项冲突。
  XLOGF_IF(WARN,
           writebackCacheEnabled.load(std::memory_order_relaxed),
           "blob_dir.enable is incompatible with negotiated writeback cache; blob directory support stays off; "
           "remount with enable_writeback_cache=false");
}

// 用真实对象目录的权限更新仍被内核引用的虚拟操作入口。
void FuseClients::updateBlobDirAcl(const meta::Inode &dir, SteadyTime requestedAt) {
  // 非对象目录没有对应的对象写入和删除入口需要刷新。
  if (!dir.isBlobDir()) {
    // 跳过虚拟树访问。
    return;
  }
  // Attr-only invalidation (offset=-1) takes no directory i_rwsem in Linux
  // 5.15. Private sessions keep their CREATE-time attributes and authority.
  // 从共享虚拟树取得两个入口节点，既有私有会话仍使用创建时权限。
  auto &tree = virtTree();
  // 分别检查原子写入和删除入口，两者各自维护已保留的目录状态。
  for (auto *node : {tree.blobAtomicPut.get(), tree.blobDelete.get()}) {
    // 通过两个入口共有的目录节点类型访问权限表和虚拟编号。
    auto *portal = static_cast<BlobPortalDirNode *>(node);
    // 仅在入口仍存在、查询未过时且权限实际变化时请求属性失效。
    if (portal->updateAcl(dir, requestedAt)) {
      // 权限表解锁后按入口自己的虚拟编号通知内核重新取属性。
      notify_inval_inode(portal->vino(dir.id));
    }
  }
}

// 为首次读取和属性查询共用一次按目录、布局与名称定位的对象查询。
CoTryTask<std::optional<blobdir::BlobDirectory::BlobAttr>> FuseClients::statBlobAttrs(const flat::UserInfo &ui,
                                                                                      const BlobNameEntry &entry) {
  // 在异步查询前记录名称表修订序号，用于识别等待期间发生的本地变更。
  const auto before = blobTable.observation();
  // 通过对象存储协议查询，成功但属性为空表示名称不存在。
  auto attr = co_await blobDir->statBlob(ui, entry.dirId, entry.layout, entry.name);
  // 通信或存储错误不能作为删除证据，直接返回且不更新名称缓存。
  CO_RETURN_ON_ERROR(attr);
  // 按修订序号合并观察值，遇到较新且冲突的状态时标记待刷新，解锁后再通知。
  blobTable.observe(entry.dirId, entry.name, *attr, before);
  // 把本次实际观察结果交给调用方，缓存是否接受它另由名称表决定。
  co_return attr;
}

// 按对象发布状态和调用者的重验要求取得当前可见属性。
CoTryTask<BlobAttrs> FuseClients::getBlobAttrs(const BlobInode &inode, const flat::UserInfo &ui, bool revalidate) {
  // 先在名称表锁内取得属性副本，后续远端查询不持该锁。
  auto attrs = blobTable.attrs(inode);
  // GETATTR relies on the kernel TTL. Open may reuse a positive hint, but an
  // absent hint must be checked again: another mount may have recreated the name
  // while the kernel still holds this vino, regardless of dentry notifications.
  // 仅普通已发布对象在强制重验、缓存失效或无正缓存时查询存储。
  if (attrs.publication == BlobInode::Publication::Normal && (revalidate || attrs.needsRefresh || !attrs.attr)) {
    // 按节点绑定的名称重新查询，允许发现其他挂载点重建的同名对象。
    auto observed = co_await statBlobAttrs(ui, *inode.entry);
    // 查询失败原样返回，不能把错误降为名称不存在。
    CO_RETURN_ON_ERROR(observed);
    // 查询成功但未发现对象时向内核路径报告名称已删除。
    if (!*observed) co_return makeError(MetaCode::kNotFound, "blob name deleted");
    // 再读发布状态，若普通对象仍待刷新则可用本次观察值构造应答。
    attrs = blobTable.attrs(inode, *observed);
  }
  // 最终仍无属性时统一报告不存在，覆盖已删除名称和被撤销的私有写入。
  if (!attrs.attr) co_return makeError(MetaCode::kNotFound, "blob name deleted or private write revoked");
  // 返回与当前发布状态配套的属性。
  co_return attrs;
}

// 在绕过元数据服务的对象操作前，按需验证父目录仍然有效。
CoTryTask<void> FuseClients::ensureBlobDirAlive(meta::InodeId dir, const flat::UserInfo &ui) {
  // Count checks that confirm a dead directory, not distinct directories.
  // 只累计确认目录失效的检查次数，同一目录可重复计入。
  static monitor::CountRecorder dirDead("fuse.blob.dir_dead");

  // directory liveness, on demand: puts bypass meta, so a put session
  // starts and commits within a fresh confirmation window. A miss
  // re-stats by inode id: this checks existence, not the open-time ACL.
  // Errors only fail this operation; no session registry or broadcast.
  // 读取本次允许复用的目录存活确认时长。
  const auto maxAge = config->blob_dir().revalidate_interval();
  // 仅正时长且最近确认尚未过期时命中，零时长每次都查元数据。
  if (blobTable.dirFresh(dir, maxAge)) {
    // 在有效窗口内复用存在性证据，不重新检查打开时权限。
    co_return Void{};
  }
  // 以包含系统休眠的启动时钟记录查询起点，远端等待也消耗有效期。
  const auto requestedAt = boottimeNow();
  // 另取与虚拟入口权限表一致的单调时钟时间，供乱序回包比较。
  const auto aclRequestedAt = SteadyClock::now();
  // 按目录编号直接查询，不提供相对路径也不跟随末尾符号链接。
  auto res = co_await metaClient->stat(ui, dir, std::nullopt, false);
  // 区分目录已不存在和无法完成本次验证的其他错误。
  if (res.hasError()) {
    // 只有明确返回不存在才能据此撤销旧的存活确认。
    if (res.error().code() == MetaCode::kNotFound) {
      // 删除该目录的正缓存，防止后续操作继续复用。
      blobTable.invalidateDir(dir);
      // 本次检查确认目录已经删除。
      dirDead.addSample(1);
      // 将目录不存在返回给当前操作，不广播撤销其他会话。
      co_return makeError(MetaCode::kNotFound, "blob directory deleted");
    }
    // 其他错误保留原状态码，不把暂时查询失败当成删除。
    co_return makeError(res.error());
  }
  // 用查询发起时间更新已保留的虚拟入口权限，防止旧响应覆盖新值。
  updateBlobDirAcl(*res, aclRequestedAt);
  // 即使查询成功也要排除零链接墓碑和已非对象目录的节点，失败时表内会撤销确认。
  if (!blobTable.confirmDir(*res, requestedAt)) {
    // 将返回无效节点的成功查询也计为目录失效。
    dirDead.addSample(1);
    // 向当前操作报告目录已不可用，阻止继续提交。
    co_return makeError(MetaCode::kNotFound, "blob directory deleted or no longer a blob directory");
  }
  // A delayed success must not authorize a put with an already expired
  // observation. A zero interval disables cache reuse and forces each stat.
  // 正有效期内还要检查本次查询耗时，零间隔只禁止复用而不限制单次查询时长。
  if (maxAge > 0_s && boottimeNow() - requestedAt > maxAge) {
    // 回包到达时证据已经过期，返回操作超时而非目录已删除。
    co_return makeError(MetaCode::kOperationTimeout, "blob directory stat exceeded revalidation interval");
  }
  // 确认目录类型、链接和时效均符合要求，调用方可以继续当前操作。
  co_return Void{};
}

}  // namespace hf3fs::fuse
