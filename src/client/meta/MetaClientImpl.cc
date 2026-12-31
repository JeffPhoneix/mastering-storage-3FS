#include "MetaClientImpl.h"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <fcntl.h>
#include <fmt/format.h>
#include <folly/Math.h>
#include <folly/Random.h>
#include <folly/ScopeGuard.h>
#include <folly/String.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/CurrentExecutor.h>
#include <folly/experimental/coro/Invoke.h>
#include <folly/experimental/coro/Mutex.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/functional/Partial.h>
#include <folly/futures/Future.h>
#include <folly/io/async/Request.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "ServerSelectionStrategy.h"
#include "common/monitor/Recorder.h"
#include "common/monitor/Sample.h"
#include "common/serde/MessagePacket.h"
#include "common/serde/Service.h"
#include "common/utils/Address.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/RequestInfo.h"
#include "common/utils/Result.h"
#include "common/utils/SemaphoreGuard.h"
#include "common/utils/Status.h"
#include "common/utils/StatusCode.h"
#include "common/utils/SysResource.h"
#include "common/utils/UtcTime.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/FileOperation.h"
#include "fbs/meta/Schema.h"
#include "fbs/meta/Service.h"
#include "fbs/meta/Utils.h"
#include "fbs/mgmtd/RoutingInfo.h"
#include "fmt/core.h"
#include "stubs/MetaService/IMetaServiceStub.h"

// 旧接口按是否发生读写决定是否采集当前 UTC 时间。
#define OPTIONAL_TIME(opt) ((opt) ? std::optional(UtcClock::now()) : std::nullopt)
// 有会话号才与客户端身份组成远端会话键。
#define OPTIONAL_SESSION(sessionId) \
  ((sessionId).has_value() ? std::optional(meta::SessionInfo(clientId_, *sessionId)) : std::nullopt)

// 在成功分支丢弃应答内容，保留 Result 中的错误。
#define RETURN_VOID [](auto &) { return Void{}; }
// 把成功应答的指定成员移交给调用方，避免复制整个属性对象。
#define EXTRACT(name) [](auto &rsp) { return std::move(rsp.name); }

// 发包前调用协议自身的校验，失败直接结束当前协程。
#define CHECK_REQUEST(varName)                                          \
  do {                                                                  \
    if (auto result = varName.valid(); UNLIKELY(result.hasError())) {   \
      auto rpcName = MetaSerde<>::getRpcName(varName);                  \
      XLOGF(WARN, "{} invalid req, error {}", rpcName, result.error()); \
      CO_RETURN_ERROR(result);                                          \
    }                                                                   \
  } while (0)

// 有只读回调且当前用户受限时，在本地返回只读错误。
#define CHECK_READONLY()                                                                \
  do {                                                                                  \
    if (UNLIKELY(readonlyChecker_ && readonlyChecker_(userInfo))) {                     \
      co_return makeError(StatusCode::kReadOnlyMode, "MetaClient is in readonly mode"); \
    }                                                                                   \
  } while (0)

// 用作用域守卫覆盖正常返回和错误早退的耗时。
#define RECORD_LATENCY(latency)                                                                                       \
  auto FB_ANONYMOUS_VARIABLE(guard) = folly::makeGuard([lat = &(latency), begin = std::chrono::steady_clock::now()] { \
    lat->addSample(std::chrono::steady_clock::now() - begin);                                                         \
  })

// 仅成功或非 RPC 错误才从时间戳拆分在途、服务端和网络耗时。
#define RECORD_TIMESATAMP(name, result, timestamp)                                                             \
  do {                                                                                                         \
    auto &&r = result;                                                                                         \
    if (r || hf3fs::StatusCode::typeOf(r.error().code()) != hf3fs::StatusCodeType::RPC) {                      \
      inflightTime.addSample(timestamp.inflightLatency(), {{monitor::TagKey::kInstance, std::string(name)}});  \
      serverLatency.addSample(timestamp.serverLatency(), {{monitor::TagKey::kInstance, std::string(name)}});   \
      networkLatency.addSample(timestamp.networkLatency(), {{monitor::TagKey::kInstance, std::string(name)}}); \
    }                                                                                                          \
  } while (0)

// 后台任务不应继承某个前台请求的上下文。
#define ASSERT_NO_REQUEST_CONTEXT()                                            \
  do {                                                                         \
    auto ctx = folly::RequestContext::try_get();                               \
    XLOGF_IF(FATAL, ctx != nullptr, "RequestContext {} != NULL", (void *)ctx); \
  } while (0)

namespace hf3fs::meta::client {

using namespace stubs;

namespace {
monitor::CountRecorder serverError("meta_client.server_error");
monitor::CountRecorder reqRejected("meta_client.req_rejected");
monitor::LatencyRecorder getServerLatency("meta_client.get_server");
monitor::DistributionRecorder truncateIters("meta_client.truncate_iters");

monitor::LatencyRecorder inflightTime{"meta_client.inflight_time"};
monitor::LatencyRecorder serverLatency{"meta_client.server_latency"};
monitor::LatencyRecorder networkLatency{"meta_client.network_latency"};

// atime collector metrics
monitor::CountRecorder atimeReceived("meta_client.atime_received");
monitor::CountRecorder atimeDedupFiltered("meta_client.atime_dedup_filtered");
monitor::CountRecorder atimeBufferDropped("meta_client.atime_buffer_dropped");
monitor::CountRecorder atimeFlushTotal("meta_client.atime_flush_total");
monitor::CountRecorder atimeFlushedInodes("meta_client.atime_flushed_inodes");
monitor::CountRecorder atimeFlushFailed("meta_client.atime_flush_failed");
monitor::LatencyRecorder atimeFlushLatency("meta_client.atime_flush_latency");
monitor::ValueRecorder atimeBufferSize("meta_client.atime_buffer_size");
monitor::ValueRecorder atimeDedupSize("meta_client.atime_dedup_size");

// 尾块查询、范围删除与截断共用文件操作统计。
FileOperation::Recorder recorder("meta_client");
monitor::OperationRecorder lazyEofResolve("meta_client.lazy_eof.resolve", std::nullopt, true);

// 将本机打开标志换成 Meta 协议使用的 x86 位值。
unsigned int oflags_to_x86(unsigned int flags) {
#if defined(__arm__) || defined(__aarch64__)
  // 清除 ARM 上与目标编码冲突的位，保留其余标志。
  unsigned int x86_flags = flags & ~(O_DIRECTORY | O_NOFOLLOW | O_DIRECT | O_LARGEFILE);

  // 从原始标志恢复仅打开目录的要求。
  if (flags & 0040000) x86_flags |= 0200000;  // O_DIRECTORY
  // 将禁止跟随末级链接映射到目标位。
  if (flags & 0100000) x86_flags |= 0400000;  // O_NOFOLLOW
  // 重编码直接读写标志，下面的大文件位映射未启用。
  if (flags & 0200000) x86_flags |= 0040000;  // O_DIRECT
  // if (flags & 0400000) x86_flags |= 0100000;  // O_LARGEFILE

  // 返回转换后的组合，后续重试沿用该值。
  return x86_flags;
#else
  // 其他平台须在编译期确认三个关键标志与协议一致。
  static_assert(O_DIRECTORY == 0200000);
  static_assert(O_NOFOLLOW == 0400000);
  static_assert(O_DIRECT == 0040000);
  // static_assert(O_LARGEFILE == 0100000);
  // 位值匹配时可直接发送调用者的标志。
  return flags;
#endif
}

}  // namespace

// 为 FUSE 等调用方创建自带传输和后台执行器的客户端。
Result<std::shared_ptr<MetaClientImpl>> MetaClientImpl::create(ClientId clientId,
                                                               const Config &config,
                                                               std::shared_ptr<ICommonMgmtdClient> mgmtd,
                                                               std::shared_ptr<storage::client::StorageClient> storage,
                                                               bool dynStripe,
                                                               ReadonlyChecker readonlyChecker) {
  // 使用独立网络配置构造 Meta 传输，暂由局部指针持有。
  auto netClient = std::make_unique<net::Client>(config.net_client(), "MetaCli");
  // 网络启动失败立即返回，避免发布不可用的客户端。
  RETURN_ON_ERROR(netClient->start("MetaCli"));
  // 代理工厂按选点给出的地址列表创建序列化上下文。
  auto factory = std::make_unique<StubFactory>(
      // 回调只借用网络对象，其生命周期由稍后接管它的客户端维持。
      [client = netClient.get()](net::AddressList addresses) { return client->serdeCtx(std::move(addresses)); });
  // 将身份、外部依赖、条带能力和只读判断一并交给实现对象。
  auto client = std::make_shared<MetaClientImpl>(clientId,
                                                 config,
                                                 std::move(factory),
                                                 std::move(mgmtd),
                                                 std::move(storage),
                                                 dynStripe,
                                                 std::move(readonlyChecker));
  // 转移传输所有权时底层对象地址保持不变。
  client->netClient_ = std::move(netClient);
  // 用自有网络线程组的后台池运行扫描和关闭任务。
  client->startBackgroundTasks(client->netClient_->tpg().bgThreadPool());
  // 启动完成后才交出共享客户端。
  return client;
}

// 析构时同步等待后台任务退出，避免其继续访问成员。
MetaClientImpl::~MetaClientImpl() { stop(); }

// 注入工厂和自建传输两条路径共用初始化与热更新注册。
MetaClientImpl::MetaClientImpl(ClientId clientId,
                               const Config &config,
                               std::unique_ptr<StubFactory> factory,
                               std::shared_ptr<ICommonMgmtdClient> mgmtd,
                               std::shared_ptr<storage::client::StorageClient> storage,
                               bool dynStripe,
                               ReadonlyChecker readonlyChecker)
    // 保存会话和请求共用的客户端标识副本。
    : clientId_(clientId),
      // 配置按引用保存，调用方须保证其生命周期。
      config_(config),
      // 固定调用方是否具备动态条带能力。
      dynStripe_(dynStripe),
      // 接管按用户判断是否只读的可选回调。
      readonlyChecker_(std::move(readonlyChecker)),
      // 代理工厂归该客户端独占。
      factory_(std::move(factory)),
      // 保留管理客户端供选点与链表版本检查使用。
      mgmtd_(std::move(mgmtd)),
      // 持有可选存储客户端，纯元数据请求可以不访问它。
      storage_(std::move(storage)),
      serverSelection_(),
      onConfigUpdated_(),
      // 以当前并发上限初始化前台请求许可。
      concurrentReqSemaphore_(config_.max_concurrent_requests()),
      // 副本容量、分片数和淘汰策略只在构造时确定。
      statVersionCache_(config_.stat_version_cache_size(),
                        config_.stat_version_cache_shards(),
                        config_.stat_version_cache_eviction().policy()) {
  // 初始化 S3FIFO 参数，后续配置回调可直接更新这些值。
  statVersionCache_.setS3Fifo(config_.stat_version_cache_eviction().s3fifo());
  // 获取容器所见的主机名作为客户端位置的一部分。
  auto podName = SysResource::hostname(false);
  // 优先取 NODE_NAME，未设置时沿用与容器名相同的查询顺序。
  auto hostName = SysResource::hostname(true);
  XLOGF_IF(ERR, podName.hasError(), "Failed to get pod name, error {}", podName.error());
  XLOGF_IF(ERR, hostName.hasError(), "Failed to get host name, error {}", hostName.error());
  // 两次查询都成功才覆盖传入身份中的主机名。
  if (podName.hasValue() && hostName.hasValue()) {
    // 容器名与宿主机名不同时保留两者。
    if (*podName != *hostName) {
      // 将实例与宿主机组合进随请求发送的身份。
      clientId_.hostname = fmt::format("{}@{}", *podName, *hostName);
    } else {
      // 两个名字相同时只记录一次。
      clientId_.hostname = *podName;
    }
  }

  // 常规构造要求管理客户端和代理工厂均已提供。
  assert(mgmtd_);
  assert(factory_);
  // 按当前策略与网络类型建立跟踪管理路由的选择器。
  serverSelection_ = ServerSelectionStrategy::create(config.selection_mode(), mgmtd_, config.network_type());
  // 用守卫持有热更新注册，回调将修改当前对象的共享状态。
  onConfigUpdated_ = config_.addCallbackGuard([this]() {
    // 持有当前策略快照，比较期间不会因替换而销毁。
    auto strategy = serverSelection_.load();
    // 只有选点模式或地址类型改变才需重建节点选择器。
    if (strategy->mode() != config_.selection_mode() || strategy->addrType() != config_.network_type()) {
      XLOGF(INFO,
            "MetaClient turn to server selection mode {}, network {}",
            magic_enum::enum_name(config_.selection_mode()),
            magic_enum::enum_name(config_.network_type()));
      // 原子发布新策略，已持有旧策略的调用可以继续使用旧实例。
      serverSelection_ = ServerSelectionStrategy::create(config_.selection_mode(), mgmtd_, config_.network_type());
    }
    // 比较许可总额度，避免把正在使用的许可误作配置变化。
    if (config_.max_concurrent_requests() != concurrentReqSemaphore_.getUsableTokens()) {
      // 在原信号量上调节额度，保留已有等待者。
      concurrentReqSemaphore_.changeUsableTokens(config_.max_concurrent_requests());
    }
    // 更新淘汰参数而不重建已经装有副本的缓存。
    statVersionCache_.setS3Fifo(config_.stat_version_cache_eviction().s3fifo());
  });
}

// 向注入传输的实例提供后台执行器组。
void MetaClientImpl::start(CPUExecutorGroup &exec) {
  // 自建网络路径在工厂中已经启动，不能再绑定外部线程池。
  if (netClient_) {
    XLOG(ERR, "MetaClient owns its transport and background executors; external start is not supported");
    // 拒绝重复的外部启动请求，已有任务保持不变。
    return;
  }
  // 由外部执行器承载当前实例的后台工作。
  startBackgroundTasks(exec);
}

// 先准备关闭任务的消费者，再启动可能向其投递的扫描器。
void MetaClientImpl::startBackgroundTasks(CPUExecutorGroup &exec) {
  // 已有定时任务时避免重复创建消费者。
  if (bgRunner_) return;
  // 从关闭配置读取协程数与队列容量。
  bgCloser_ = std::make_unique<CoroutinesPool<CloseTask>>(config_.background_closer().coroutine_pool());
  // 将每个出队任务交给当前客户端的 runCloseTask。
  bgCloser_->start(folly::partial(&MetaClientImpl::runCloseTask, this), exec);

  // 选定周期任务使用的执行器，回调均借用当前对象。
  bgRunner_ = std::make_unique<BackgroundRunner>(&exec.pickNext());
  // 周期取走已到期任务，同时检查未满的会话批次。
  bgRunner_->start("ScanCloseTask",
                   folly::partial(&MetaClientImpl::scanCloseTask, this),
                   config_.background_closer().task_scan_getter());
  // 定期检查前台标记异常的节点能否恢复。
  bgRunner_->start("CheckServer",
                   folly::partial(&MetaClientImpl::checkServers, this),
                   config_.check_server_interval_getter());
  // 即使暂时关闭收集也保留定时器，回调会复查热开关。
  bgRunner_->start("FlushAtime", folly::partial(&MetaClientImpl::flushAtime, this), [this]() {
    // 每次在基准周期的 70% 到 130% 之间随机取值。
    return config_.atime_collector().check_interval() * folly::Random::randDouble(0.7, 1.3);
  });
  // 只有构造时分配过副本容量才需要安排回收。
  if (statVersionCache_.enabled())
    // 周期检查运行时开关，关闭后逐批释放缓存。
    bgRunner_->start("ReleaseStatCopies", folly::partial(&MetaClientImpl::releaseStatCopies, this), []() {
      // 每秒检查一次是否需要回收。
      return Duration(1_s);
    });
  XLOGF(INFO, "MetaClient started");
}

// 同步停机依赖网络仍能发送最后的元数据请求。
void MetaClientImpl::stop() {
  // 仅启动过定时任务的实例需要进行最终刷新。
  if (bgRunner_) {
    // 等待周期回调退出，避免两个刷新协程同时提取缓冲。
    folly::coro::blockingWait(bgRunner_->stopAll());

    try {
      // 网络关闭前尽力发送剩余访问记录。
      folly::coro::blockingWait(finalFlushAtime());
    // 最终刷新抛出的异常只记录，继续释放后续资源。
    } catch (const std::exception &e) {
      XLOGF(WARN, "MetaClient final atime flush failed: {}", e.what());
    }

    // 释放已停止的定时器及其回调。
    bgRunner_.reset();
  }
  // 没有启动关闭池的实例跳过消费者停机。
  if (bgCloser_) {
    // 等待工作协程退出，停机不会强制发送尚未成批的会话号或仍在定时表中的任务。
    bgCloser_->stopAndJoin();
    // 工作协程结束后再释放任务池。
    bgCloser_.reset();
  }

  // 注入模式的网络生命周期仍由外部管理。
  if (netClient_) {
    // 在使用网络的后台任务退出后停止并等待自有传输。
    netClient_->stopAndJoin();
  }

  {
    // 与取用和撤销凭据的路径共用同一把表锁。
    std::lock_guard lock(exclusiveWritesMutex_);
    // 丢弃本实例记住的所有独占凭据。
    exclusiveWrites_.clear();
  }
  XLOGF(INFO, "MetaClient stopped");
}

// 将关闭或清理请求按最早可执行时刻放入定时队列。
void MetaClientImpl::enqueueCloseTask(CloseTask task, std::optional<Duration> initialDelay) {
  XLOGF(INFO, "MetaClient enqueue close task {}.", task.describe());
  // 以单调时钟为基准，避免系统校时改变相对等待。
  auto now = SteadyClock::now();
  // 清理批次可单独指定首次延迟，重排时使用任务退避值。
  auto deadline = now + initialDelay.value_or(task.backoff);
  // 持锁插入允许同一截止时间的有序表，任务所有权随之转移。
  bgCloseTasks_.lock()->emplace(deadline, std::move(task));
}

// 周期扫描先封口清理批次，再移交本轮已到期的任务。
CoTask<void> MetaClientImpl::scanCloseTask() {
  // 确认本轮扫描未携带前台请求上下文。
  ASSERT_NO_REQUEST_CONTEXT();
  XLOGF(DBG, "MetaClient scan background close tasks, count {}.", bgCloseTasks_.lock()->size());
  // 固定本轮判断到期的时间，入队等待期间新到期的任务留待后续扫描。
  auto now = SteadyClock::now();

  // handle prune session batches
  // 在批次锁内同时检查容量与等待时间，与前台追加互斥。
  auto sessions = batchPrune_.lock()->take(config_.background_closer().prune_session_batch_count(),
                                           config_.background_closer().prune_session_batch_interval());
  // 只有实际取出会话号才建立清理请求。
  if (!sessions.empty()) {
    // 把本客户端身份和整批会话号装入任务，另存失败退避基数。
    CloseTask task{PruneSessionReq(clientId_, std::move(sessions)), config_.background_closer().retry_first_wait()};
    // 从封口时再等清理延迟，避免立刻发送。
    enqueueCloseTask(std::move(task), config_.background_closer().prune_session_delay());
  }

  // handle retry tasks
  // 每轮只拿一个任务，允许其他线程在两次取出之间插入。
  while (true) {
    // 锁住定时表直至最早任务完成移除或本轮退出。
    auto guard = bgCloseTasks_.lock();
    // 队列为空时结束扫描，作用域退出自动解锁。
    if (guard->empty()) {
      break;
    }
    // 有序表首项决定是否还需继续检查。
    auto iter = guard->begin();
    // 复制截止时间以便与扫描快照比较。
    auto deadline = iter->first;
    // 最早一项也未到期，后面各项都可留在队列。
    if (deadline > now) {
      break;
    }
    XLOGF(INFO, "MetaClient find background close task");
    // 从表中接管请求及其累计退避值。
    auto task = std::move(iter->second);
    // 入池前删除定时记录，避免重复派发。
    guard->erase(iter);
    // 有界队列可能等待空位，先解锁让失败任务可以重新排队。
    guard.unlock();

    // 等到任务进入协程池即可继续扫描，执行结果由消费者处理。
    co_await bgCloser_->enqueue(std::move(task));
  }
}

// 处理一次后台尝试，把需要再试的请求交回定时表。
CoTask<void> MetaClientImpl::runCloseTask(CloseTask task) {
  // 后台重发独立于最初发起关闭的请求上下文。
  ASSERT_NO_REQUEST_CONTEXT();
  XLOGF(INFO, "MetaClient run close task {}", task.describe());

  // 默认不重排，只有具体调用路径明确设置才会重试。
  bool needRetry = false;
  // 统一为无负载结果，后续只按成功或失败调度。
  Result<Void> result = Void{};
  // 任务必须持有有效请求才能分派。
  XLOGF_IF(FATAL, task.req.valueless_by_exception(), "Req is valueless");
  // 单次关闭与批量清理采用不同的重试条件。
  if (std::holds_alternative<CloseReq>(task.req)) {
    // 将关闭请求复制给本次尝试，保留任务中的原请求供重排。
    result = (co_await tryClose(std::get<CloseReq>(task.req), needRetry)).then(RETURN_VOID);
  // 清理任务的所有会话共享一次 RPC 结果。
  } else if (std::holds_alternative<PruneSessionReq>(task.req)) {
    // 借用任务内的批量请求直到应答或失败。
    result = (co_await tryPrune(std::get<PruneSessionReq>(task.req), needRetry)).then(RETURN_VOID);
  }

  // 一次尝试失败并不必然意味着继续重试。
  if (result.hasError()) {
    XLOGF(ERR, "MetaClient failed to run close task {}, retry {}", task.describe(), needRetry);
    // 只有被调用方设置了重试标记才保留任务。
    if (needRetry) {
      // 每轮重新读取最长间隔，允许热配置影响下一次排队。
      auto max = config_.background_closer().retry_max_wait();
      // 在上次退避基础上翻倍，首次清理延迟不参与倍增。
      auto next = Duration(task.backoff * 2);
      // 将下一轮等待截到配置上限。
      task.backoff = std::min(next, max);
      // 重新按时间排队，释放当前消费协程去执行其他任务。
      enqueueCloseTask(std::move(task));
    }
  } else {
    // 成功任务不能同时要求再次执行。
    assert(!needRetry);
    XLOGF(DBG, "MetaClient finished close task {}", task.describe());
  }

  // 未重新入队的任务随本次协程结束释放。
  co_return;
}

// 将扩展请求交给 Meta 解释，在接收端再次核对响应容量。
CoTryTask<JsonRsp> MetaClientImpl::jsonRequest(const UserInfo &user,
                                               std::string payload,
                                               bool readonly,
                                               uint64_t maxResponseSize,
                                               std::optional<InodeId> inode) {
  // 转移负载并传递用户和只读声明，由服务端识别操作。
  JsonReq req(user, std::move(payload), readonly);
  // 把调用通道容许的最大字节数告知对端。
  req.maxResponseSize = maxResponseSize;
  // 可选编号同时供请求处理和客户端选点使用。
  req.inode = inode;
  // 可重试错误会沿用同一请求重发，旧节点不认识方法号时则直接返回不支持。
  auto result = co_await retry(&IMetaServiceStub::jsonRequest, req);
  // 失败时没有可检查的响应负载。
  CO_RETURN_ON_ERROR(result);
  // 即使对端未实施限制也不向调用者交付超大内容。
  if (result->payload.size() > maxResponseSize) {
    // 此时对端已返回成功，响应超限不能说明扩展操作没有生效。
    co_return makeError(MetaCode::kFileTooLarge, "JSON response exceeds channel limit");
  }
  // 通过大小检查后移交完整应答。
  co_return std::move(*result);
}

// 合并本请求要避让的节点和全局故障记录，再创建目标代理。
CoTryTask<MetaClientImpl::ServerNode> MetaClientImpl::getServerNode(std::optional<InodeId> inode,
                                                                    std::set<flat::NodeId> skipNodes) {
  // 选点耗时覆盖获取故障快照与生成代理。
  RECORD_LATENCY(getServerLatency);
  // 缺少管理客户端时此分支使用占位节点。
  if (!mgmtd_) {
    co_return MetaClientImpl::ServerNode({flat::NodeId(0), net::Address(), "mock"}, factory_->create(net::Address()));
  } else {
    {
      // 读锁只覆盖复制过程，选点期间允许探测协程更新集合。
      auto errors = errNodes_.rlock();
      // 合并到按值传入的集合，避免污染其他请求的局部避让记录。
      skipNodes.insert(errors->begin(), errors->end());
    }
    // 允许按编号预测归属，候选全被排除时策略仍可回退到完整列表。
    auto node = serverSelection_.load()->select(skipNodes, config_.inode_routing() ? inode : std::nullopt);
    // 无法找到可用节点时将错误交给上层决定是否退避。
    CO_RETURN_ON_ERROR(node);
    // 以选中节点的地址集、节点号和主机名构造调用代理。
    auto stub = factory_->create(node->addresses, node->nodeId, node->hostname);
    // 返回绑定节点的代理，新一轮失败计数从零开始。
    co_return MetaClientImpl::ServerNode(std::move(*node), std::move(stub));
  }
}

// 定期并发探测曾失败的节点，恢复后解除避让。
CoTask<void> MetaClientImpl::checkServers() {
  // 探测由周期执行器驱动，不应继承前台用户上下文。
  ASSERT_NO_REQUEST_CONTEXT();

  // 按值持有节点信息，使探测不依赖故障表迭代器。
  auto check = [&](ServerSelectionStrategy::NodeInfo node) -> CoTask<void> {
    // 直接为待测节点建代理，避免普通选点绕开它。
    auto stub = factory_->create(node.addresses, node.nodeId, node.hostname);
    // 探测单独配置网络调用选项。
    auto options = net::UserRequestOptions();
    // 使用默认单次超时限制探测等待。
    options.timeout = config_.retry_default().rpc_timeout();
    // 把探测的发送重试次数传给网络层。
    options.sendRetryTimes = config_.retry_default().retry_send();
    // 为本次探测单独接收耗时信息。
    auto timestamp = serde::Timestamp();
    // 空探测请求无需真实文件参数。
    TestRpcReq req;
    // 向指定节点直接发送探测并等待返回。
    auto result = co_await (stub)->testRpc(req, options, &timestamp);
    RECORD_TIMESATAMP("testRpc", result, timestamp);
    // 探测失败保留原故障记录，下一轮仍可检查。
    if (result.hasError()) {
      XLOGF(WARN, "MetaClient check node {} failed, error {}", node.nodeId, result);
    } else {
      XLOGF(INFO, "MetaClient check node {} success.", node.nodeId);
      // 与前台故障登记互斥地移除已响应节点。
      errNodes_.wlock()->erase(node.nodeId);
    }
  };

  // 保存每个已启动探测的完成句柄，供本轮统一等待。
  std::vector<folly::SemiFuture<Void>> tasks;
  // 遍历中可能删除已下线节点，因此使用写锁。
  auto guard = errNodes_.wlock();
  // 从首个待恢复节点开始检查当前路由。
  auto iter = guard->begin();
  // 每轮移除失效编号或启动一个独立探测。
  while (iter != guard->end()) {
    // 复制节点号供当前策略查询。
    auto nodeId = *iter;
    // 从当前策略获取最新可用地址，避免重用失败请求的旧地址。
    auto node = serverSelection_.load()->get(nodeId);
    // 当前节点列表已无该编号时无需继续探测。
    if (!node.has_value()) {
      XLOGF(INFO, "Node {} not found", nodeId);
      // 删除后使用返回的下一位置，避免递增失效迭代器。
      iter = guard->erase(iter);
    } else {
      // 将探测调度到当前执行器并记录完成句柄。
      tasks.push_back(
          folly::coro::co_invoke(check, *node).scheduleOn(co_await folly::coro::co_current_executor).start());
      // 已启动的节点暂留集合，由探测成功路径移除。
      iter++;
    }
  }
  // 等待前释放写锁，否则成功探测无法写回恢复结果。
  guard.unlock();

  // 收齐所有探测结果后才允许本轮局部回调退出。
  co_await folly::coro::collectAllRange(std::move(tasks));
}

// 为错误日志生成请求摘要，按编译期类型选择字段。
template <typename Req>
static std::string reqDescribe(const Req &req) {
  // 属性查询和打开只展示路径及访问标志。
  if constexpr (std::is_same_v<Req, StatReq> || std::is_same_v<Req, OpenReq>) {
    // 用十六进制保留各标志位的组合。
    return fmt::format("{{'path':{}, flags:'0x{:x}'}}", req.path, req.flags.toUnderType());
  } else {
    // 其他请求沿用协议对象的格式化输出。
    return fmt::format("{}", req);
  }
}

// 为预期错误日志选择需要保留的状态信息。
static std::string rspDescribe(const Status &status) {
  // 按错误码区分常见查无此项和其他诊断。
  switch (status.code()) {
    case MetaCode::kNotFound:
      // 仅输出未找到的标准状态，省略原错误的附加文本。
      return fmt::format("{}", Status(MetaCode::kNotFound));
    default:
      // 其他错误保留服务端返回的具体上下文。
      return fmt::format("{}", status);
  }
}

// 收到成功应答后，等待客户端能解释其中引用的链表版本。
template <typename Rsp>
CoTryTask<Void> MetaClientImpl::waitRoutingInfo(const Rsp &rsp, const RetryConfig &retryConfig) {
  // 路由等待从收到应答后另行计时。
  auto begin = SteadyClock::now();
  // 等待额度取配置总时长的一半，不扣除已用的重试时间。
  auto waitTime = retryConfig.retry_total_time() / 2;
  // 逐轮重取管理客户端正在维护的路由快照。
  while (true) {
    // 取原始路由供协议检查器查找指定版本的链表。
    auto routingInfo = mgmtd_->getRoutingInfo()->raw();
    // 检查应答中实际携带的文件布局，条件读稍后从本地副本恢复的属性不在本轮检查内。
    if (RoutingInfoChecker::checkRoutingInfo(rsp, *routingInfo)) {
      // 所需路由已可见，允许向上层交付应答。
      co_return Void{};
    }

    // 只有本轮仍缺路由时才判断是否超时。
    if (begin + waitTime < SteadyClock::now()) {
      XLOGF(ERR, "routing info not ready, rsp {}", rsp);
      // 远端已成功，本地超时直接返回，不重发请求，也不触发 openCreate 的错误回调。
      co_return makeError(MgmtdClientCode::kRoutingInfoNotReady);
    }

    XLOGF(WARN, "wait new routing Info, rsp {}", rsp);
    // 挂起一秒后重新观察路由，实际等待可能跨过预算边界。
    co_await folly::coro::sleep(std::chrono::seconds(1));
  }
}

// 包装一次完整的重试过程，统一检查结果和维护写操作返回的副本。
template <typename Func, typename Req>
auto MetaClientImpl::retry(Func &&func, Req &&req, RetryConfig retryConfig, std::function<void(const Status &)> onError)
    -> std::invoke_result_t<Func, Stub::IStub, Req &&, const net::UserRequestOptions &, serde::Timestamp *> {
  // 请求、配置和错误回调在整个内层协程期间保持有效。
  auto result = co_await retryImpl(func, req, retryConfig, onError);
  // 错误分支携带成功码违反结果约定。
  if (result.hasError() && result.error().code() == StatusCode::kOK) {
    XLOGF(DFATAL, "Has error but error code is kOK, {}, {}", reqDescribe(req), rspDescribe(result.error()));
    // 改用内部错误码，避免上层将矛盾状态解释为成功。
    result = makeError(MetaCode::kFoundBug);
  }
  // 从代理返回值推导具体应答类型。
  using Rsp = std::decay_t<decltype(result.value())>;
  // 只为这三种应答统一保存属性，打开和创建另需目录项信息。
  if constexpr (std::is_same_v<Rsp, SyncRsp> || std::is_same_v<Rsp, CloseRsp> || std::is_same_v<Rsp, SetAttrRsp>) {
    // 仅在成功后保存服务端原始快照，早于客户端解析尾块。
    if (result.hasValue()) keepLabeledCopies(result->stat, result->version);
  }
  // 原样传回最终应答或已归一化的错误。
  co_return result;
}

// 驱动一次逻辑请求的校验、选点、并发限制和失败恢复。
template <typename Func, typename Req>
auto MetaClientImpl::retryImpl(Func &func,
                               Req &req,
                               RetryConfig &retryConfig,
                               std::function<void(const Status &)> &onError)
    -> std::invoke_result_t<Func, Stub::IStub, Req &&, const net::UserRequestOptions &, serde::Timestamp *> {
  // 写入当前客户端身份，后续尝试沿用同一请求。
  req.client = clientId_;
  // 在协议校验前声明客户端支持的特性，包括延迟文件长度。
  req.clientFeatures = kSupportedClientFeatures;
  // 请求组合非法时在占用网络许可前返回。
  CHECK_REQUEST(req);

  // auto reqInfo = RequestInfo::get();
  // 从协议获取方法名，串联各轮尝试的操作记录。
  auto opName = MetaSerde<>::getRpcName(req);
  // 选点和 RPC 共用毫秒级退避状态，等待间隔逐次倍增。
  ExponentialBackoffRetry backoff(retryConfig.retry_init_wait().asMs(),
                                  retryConfig.retry_max_wait().asMs(),
                                  retryConfig.retry_total_time().asMs());
  // 为本次逻辑请求建立跨重试复用的网络选项。
  auto options = net::UserRequestOptions();
  // 此路径仅覆盖单次超时，发送次数沿用网络选项默认值。
  options.timeout = retryConfig.rpc_timeout();

  // 同一用户的一次逻辑操作只创建一个统计守卫。
  OperationRecorder::Guard record(OperationRecorder::client(), opName, req.user.uid);
  // 保留当前代理及失败计数，只有需要换点时才清空。
  std::optional<ServerNode> server;
  // 读会话暂未就绪的节点仅对当前上报避让。
  std::set<flat::NodeId> unreadyNodes;

  // 需要选点时才构造路由提示，失败可先等待再让外层重选。
  auto getServer = [&]() -> CoTryTask<void> {
    // 已有节点意味着上一轮没有要求切换。
    if (server.has_value()) {
      // 继续使用该代理和累计失败次数。
      co_return Void{};
    }
    // 仅下列请求提供归属提示，按编号打开的 OpenReq 也走无提示选点。
    std::optional<InodeId> inode;
    // 同步、关闭及 JSON 请求直接提供目标编号字段。
    if constexpr (std::is_same_v<Req, SyncReq> || std::is_same_v<Req, CloseReq> || std::is_same_v<Req, JsonReq>) {
      // 保留 JSON 请求可能未指定目标的情况。
      inode = req.inode;
    // 从属性变更、创建或查询请求的路径中提取候选键。
    } else if constexpr (std::is_same_v<Req, SetAttrReq> || std::is_same_v<Req, CreateReq> ||
                         std::is_same_v<Req, StatReq> || std::is_same_v<Req, ListReq>) {
      // By the inode, or the parent of a single name: what the server cache keys
      // on. A longer path would send every such request to the root's owner.
      // 区分受读路由开关控制的两类请求。
      constexpr bool read = std::is_same_v<Req, StatReq> || std::is_same_v<Req, ListReq>;
      // 只有直接按编号或单层名字查找时，起点才适合预测归属。
      if ((!read || config_.inode_routing_reads()) && (!req.path.path || !req.path.path->has_parent_path())) {
        // 无路径时取对象本身，单层名字时取父目录编号。
        inode = req.path.parent;
      }
    }
    // 合并局部未就绪记录和全局故障记录进行选点。
    auto result = co_await getServerNode(inode, unreadyNodes);
    // 成功时将节点保留到外层调用及后续同点重试。
    if (!result.hasError()) {
      // 接管选点返回的地址信息和代理。
      server.emplace(std::move(*result));
      // 通知外层此次已有节点可用。
      co_return Void{};
    }
    // 选点失败与 RPC 共用退避序列，但不增加下方的 RPC 重试计数。
    auto waitTime = backoff.getWaitTime();
    XLOGF(ERR,
          "Op {} get server failed, req {}, error {}, retried {}, wait {}",
          opName,
          req,
          result.error(),
          record.retry(),
          waitTime);
    // 退避器返回零表示不再为选点安排下一轮。
    if (waitTime.count() == 0) {
      // 把最后一次选点错误交给前台。
      CO_RETURN_ERROR(result);
    }
    // 未取得代理时在许可范围外等待。
    co_await folly::coro::sleep(waitTime);
    // 返回成功但保留空节点，外层据此继续选点。
    co_return Void{};
  };

  // 只对拥有 flags 成员的请求检查其具体类型。
  if constexpr (requires { req.flags; }) {
    // 路径访问等其他标志不应用打开标志的位转换。
    if constexpr (std::is_same_v<decltype(req.flags), OpenFlags>) {
      // 在重试循环外一次性转换，避免重发时再次映射。
      req.flags = oflags_to_x86(req.flags);
    }
  }

  // 每轮要么等待重选，要么完成一次受限的远端尝试。
  while (true) {
    // 换点时若耗尽选点重试预算，返回最后的选点错误，先前的 RPC 错误不再向上传递。
    CO_RETURN_ON_ERROR(co_await getServer());
    // 已退避但仍未选到节点时不能访问代理。
    if (!server.has_value()) {
      // 回到循环起点重取候选节点。
      continue;
    }

    // 在许可作用域外持有错误，供释放许可后的回调和重试判断使用。
    Status error(MetaCode::kFoundBug);
    {
      // 守卫在正常返回或离开本次尝试时自动归还许可。
      SemaphoreGuard concurrentReq(concurrentReqSemaphore_);
      // 没有空余许可时挂起协程，此时节点已经选定。
      co_await concurrentReq.coWait();

      // if (reqInfo && reqInfo->canceled()) {
      //   XLOGF(WARN, "Op {}{} canceled by client {}", opName, req, reqInfo->describe());
      //   record.finish(Status(MetaCode::kRequestCanceled));
      //   co_return makeError(MetaCode::kRequestCanceled, "req canceled");
      // }

      // 分别采集本次尝试的网络与服务端时延。
      serde::Timestamp timestamp;
      // 在所选代理上调用传入的具体方法，等待响应或网络错误。
      auto result = co_await (server->stub.get()->*func)(std::forward<Req>(req), options, &timestamp);
      // 仅有可解释的时间戳时才拆分本次耗时。
      RECORD_TIMESATAMP(opName, result, timestamp);
      // 仅为这两种扩展请求提供旧节点兼容映射。
      if constexpr (std::is_same_v<Req, JsonReq> || std::is_same_v<Req, ReportReadSessionsReq>) {
        // Older Meta servers lack this extension; that is not a node failure.
        // 对端不认识方法号表示协议能力不足。
        if (result.hasError() && result.error().code() == RPCCode::kInvalidMethodID) {
          // 转成预期的不支持错误，避免按 RPC 故障隔离节点。
          result = makeError(StatusCode::kNotSupported, fmt::format("meta server does not support {}", opName));
        }
      }
      // 成功值和未找到、无权限等预期错误都结束重试。
      if (ErrorHandling::success(result)) {
        // success
        // 先结束远端操作记录，后面的本地路由等待另行判断。
        record.finish(result);
        // 节点能返回正常业务结果，持写锁清除其故障标记。
        errNodes_.wlock()->erase(server->node.nodeId);
        // 只有开启配置的预期错误才提升日志级别。
        if (result.hasError() && config_.log_expected_errors()) {
          XLOGF(INFO, "Op {}{}, result {}", opName, reqDescribe(req), rspDescribe(result.error()));
        } else {
          XLOGF(DBG, "Op {}{}, result {}", opName, req, result);
        }

        // 预期错误没有需要检查布局的应答对象。
        if (result.hasValue()) {
          // 仍占用本轮许可等待路由，超时直接返回本地错误。
          CO_RETURN_ON_ERROR(co_await waitRoutingInfo(*result, retryConfig));
        }

        // 交还成功值或原业务错误，离开作用域时归还许可。
        co_return result;
      }
      // 非预期路径必须存在可供分类的错误。
      XLOGF_IF(FATAL, !result.hasError(), "Result is ok");
      // 移出错误后结束许可作用域，退避期间其他请求可进入。
      error = std::move(result.error());
    }
    // 打开和创建可逐次观察不确定结果，即使最终重试成功。
    if (onError) {
      // 在决定是否还要重试前记录本次错误。
      onError(error);
    }

    // retry
    // 先推进普通指数退避序列，再按错误类别调整本轮等待。
    auto waitTime = backoff.getWaitTime();
    // 区分应快速重试的拒绝、发送失败和繁忙状态。
    switch (error.code()) {
      // retry fast
      // 对端明确拒收时额外统计拒绝次数。
      case RPCCode::kRequestRefused:
        // 记录拒绝节点后继续使用下方的快速等待分支。
        reqRejected.addSample(1, {{monitor::TagKey::kTag, fmt::format("{}", server->node.nodeId.toUnderType())}});
      // 网络发送失败沿用拒收时的短等待策略。
      case RPCCode::kSendFailed:
      // Meta 繁忙也缩短等待，但不计入 RPC 节点故障。
      case MetaCode::kBusy:
        // 取初始与快速间隔中的较小值，覆盖本轮退避结果。
        waitTime = std::min(retryConfig.retry_init_wait(), retryConfig.retry_fast());
        break;
      // retry default
      default:
        // 其他错误保持退避器给出的等待时间。
        break;
    }
    // 是否允许重发与是否要换节点分别判断。
    auto retryable = ErrorHandling::retryable(error);
    // 先复制原节点信息，后续即使释放代理也能记录避让编号。
    auto serverNode = server->node;
    // 默认继续使用当前节点。
    bool failover = false;
    // RPC 错误和事务网络错误会计入节点故障。
    if (ErrorHandling::serverError(error)) {
      serverError.addSample(1, {{monitor::TagKey::kTag, fmt::format("{}", server->node.nodeId.toUnderType())}});
      // 先累计本节点失败次数，达到阈值时触发切换。
      failover = (++server->failure) >= retryConfig.max_failures_before_failover();
    }
    XLOGF(ERR,
          "Op {} failed on {}, req {}, error {}, retryable {}, failover {}, retried {}, elapsed {}",
          opName,
          server->node,
          req,
          error,
          retryable,
          failover,
          record.retry(),
          backoff.getElapsedTime());
    // 节点故障达到阈值时同时影响后续请求的候选集。
    if (failover) {
      // 持写锁登记故障，后台探测或成功调用可解除。
      errNodes_.wlock()->insert(server->node.nodeId);
      // 清空当前代理，下轮重新选点并重新计数。
      server = std::nullopt;
    }
    // 读会话上报有独立的服务就绪条件。
    if constexpr (std::is_same_v<Req, ReportReadSessionsReq>) {
      // 专用服务未就绪时无需让普通元数据请求绕开此节点。
      if (error.code() == MetaCode::kReadSessionNotReady) {
        // Try another report destination without changing ordinary metadata routing.
        // 把原节点加入本次上报的局部避让集合。
        unreadyNodes.insert(serverNode.nodeId);
        // 即使未达到全局故障阈值也要求重新选点。
        server.reset();
      }
    }
    // 不允许重试的错误无需等待退避。
    if (!retryable) {
      // can't retry
      // 以本次错误结束操作统计。
      record.finish(error);
      // 将原始状态移交调用者，保留具体错误码。
      co_return makeError(std::move(error));
    }
    // 快速等待可覆盖零间隔，另查累计耗时，预算不会中断已开始的许可等待或 RPC。
    if (waitTime.count() == 0 || backoff.getElapsedTime() > retryConfig.retry_total_time().asMs()) {
      XLOGF(CRITICAL, "Op {}{} failed {}, retry timeout", opName, req, error);
      // 预算耗尽时记录最后一次远端错误。
      record.finish(error);
      // 保留最后的具体失败原因供上层判断是否后台清理。
      co_return makeError(std::move(error));
    }

    // 不持有并发许可地等待下一轮尝试。
    co_await folly::coro::sleep(waitTime);
    // 仅在实际完成 RPC 失败退避后累计重试次数。
    record.retry()++;
  }
}

// 根据可写打开返回的文件状态更新本地独占凭据表。
void MetaClientImpl::rememberWriteOpen(const Inode &inode, SessionId session) {
  // 开关关闭或对象没有文件数据时跳过登记。
  if (!config_.enable_exclusive_token() || !inode.isFile()) return;
  // After a writable open, a credential in the returned inode belongs to its session.
  // 从文件属性取凭据，普通写打开也可能带回这个字段。
  const auto &token = inode.asFile().exclusiveWriteToken;
  // 与同步取值、关闭撤销共用表锁，使会话和凭据成对更新。
  std::lock_guard lock(exclusiveWritesMutex_);
  // 有凭据表示这次打开可登记对应写会话。
  if (token) {
    // 替换同一文件先前记住的会话和令牌。
    exclusiveWrites_.insert_or_assign(inode.id, ExclusiveWriteState{session, *token});
  } else {
    // 新应答未授予独占权时移除该文件的旧记录。
    exclusiveWrites_.erase(inode.id);
  }
}

// 为没有显式凭据的请求查找本客户端记住的写授权。
void MetaClientImpl::attachExclusiveWrite(InodeId inode, std::optional<Uuid> &token) {
  // 热关闭立即停止自动附加，调用方提供的值始终优先。
  if (!config_.enable_exclusive_token() || token) return;
  // 持表锁查找并复制，避免与撤销或替换交错访问条目。
  std::lock_guard lock(exclusiveWritesMutex_);
  // 找不到记录就让请求继续保持无凭据状态。
  if (auto it = exclusiveWrites_.find(inode); it != exclusiveWrites_.end()) {
    // 只复制令牌，离开锁后其有效性由服务端重新判断。
    token = it->second.token;
  }
}

// 在关闭或延迟清理时撤销属于该会话的本地授权。
void MetaClientImpl::forgetExclusiveWrite(SessionId session) {
  // 扫描期间阻止写打开替换表项。
  std::lock_guard lock(exclusiveWritesMutex_);
  // 按会话匹配删除，保留同一文件上后来登记的其他会话。
  std::erase_if(exclusiveWrites_, [&](const auto &entry) { return entry.second.session == session; });
}

// 从存储尾块恢复当前返回快照的准确文件长度。
CoTryTask<void> MetaClientImpl::resolveLazyEof(const UserInfo &user, Inode &inode) {
  // 普通文件长度或零锚点已经可用，无需存储访问。
  if (!lazyEofPending(inode)) co_return Void{};
  // 只为实际需要探测的文件记录一次操作。
  auto record = lazyEofResolve.record();
  // 统一为各个失败出口记录原锚点和具体错误。
  auto failed = [&](const Status &error) {
    // 失败探测按实际状态码结束统计。
    record.reportWithCode(error.code());
    XLOGF(WARN,
          "MetaClient lazy EOF resolution failed for inode {}, anchor {}: {}",
          inode.id,
          inode.asFile().length,
          error);
    // 保留失败原因供单项或整批调用方决定如何返回。
    return makeError(error);
  };
  // 探测需要管理路由和存储读取能力同时可用。
  if (!storage_ || !mgmtd_) {
    // 纯元数据客户端无法用锚点冒充准确长度。
    co_return failed(Status(StatusCode::kNotSupported, "lazy EOF requires a storage-enabled metadata client"));
  }
  // 持有本次定位尾块所用的路由快照。
  auto routing = mgmtd_->getRoutingInfo();
  // 路由包装或底层信息缺失时无法将链引用解析为链号。
  if (!routing || !routing->raw()) {
    // 返回尚未就绪，保留文件原有长度。
    co_return failed(Status(MgmtdClientCode::kRoutingInfoNotReady));
  }
  // 保持原始路由存活直到存储读取完成。
  auto rawRouting = routing->raw();
  // 用当前用户、文件布局和路由绑定一次文件操作。
  FileOperation op(*storage_, *rawRouting, user, inode, recorder);
  // 对锚点定位的尾块发起零字节读，取返回的已提交块长。
  auto length = co_await op.queryTailChunkLength();
  // 除尾块不存在已转为空值外，探测错误直接向上传递。
  if (!length) co_return failed(length.error());
  // 长度信息通过底层检查后完成探测统计。
  record.reportWithCode(StatusCode::kOK);
  // 只修改调用者提供的这份文件快照。
  auto &file = inode.asFile();
  // 尾块起始字节偏移加块内长度即为文件末尾，缺块按零字节计算。
  file.length = file.layout.tailChunk(file.length) * file.layout.chunkSize.u64() + length->value_or(0);
  // 调用方此时可以使用解析后的长度。
  co_return Void{};
}

// 限制批量查询尾块的并发度，同时保留逐项结果。
CoTask<std::vector<Result<Void>>> MetaClientImpl::resolveLazyEof(const UserInfo &user,
                                                                 const std::vector<Inode *> &inodes) {
  // 任务借用用户和各属性对象，外层应答须存活到汇合。
  std::vector<CoTryTask<void>> tasks;
  // 按待探测数量预留任务槽。
  tasks.reserve(inodes.size());
  // 按输入顺序为每个待解析对象绑定一次原地更新。
  for (auto *inode : inodes) tasks.push_back(resolveLazyEof(user, *inode));
  // 同时运行至多六十四个探测，完成结果仍与输入顺序对应。
  co_return co_await folly::coro::collectAllWindowed(std::move(tasks), 64);
}

// 在创建文件或目录前为链列表补齐缺失的链表版本。
CoTryTask<void> MetaClientImpl::updateLayout(Layout &layout) {
  // 只有非空、显式列链、指定表号且尚未固定版本的布局需要补全。
  if (layout.empty() || !std::holds_alternative<Layout::ChainList>(layout.chains) || layout.tableId == 0 ||
      layout.tableVersion != 0) {
    XLOGF(INFO, "Don't need update layout {}", layout);
    // 已定版本或不需要推断版本的布局保持原样。
    co_return Void{};
  }

  // 使用管理客户端当前路由选择版本。
  auto routing = mgmtd_->getRoutingInfo();
  // 尚无路由快照时无法判断表号是否有效。
  if (!routing) {
    XLOGF(ERR, "Routing info not ready");
    // 让上层区分路由未准备好和布局本身无效。
    co_return makeError(MgmtdClientCode::kRoutingInfoNotReady);
  }
  // 按未指定版本的表号读取当前链表。
  auto table = routing->raw()->getChainTable(layout.tableId);
  // 已有路由却找不到目标表，不能构造有效引用。
  if (!table) {
    XLOGF(ERR, "Can't find chain table {}", layout.tableId);
    // 作为文件布局错误返回，阻止发送创建请求。
    co_return makeError(MetaCode::kInvalidFileLayout);
  }
  // 固定本次布局引用的版本，避免后续按不同版本解释链下标。
  layout.tableVersion = table->chainTableVersion;
  XLOGF(INFO, "Update layout {}", layout);

  // 对补全后的布局执行创建场景的校验。
  if (auto valid = layout.valid(true); valid.hasError()) {
    XLOGF(ERR, "Layout is not valid {}, error {}", layout, valid.error());
    // 校验失败直接返回具体布局错误。
    CO_RETURN_ERROR(valid);
  }

  // 调用方可继续使用已补全的布局副本。
  co_return Void{};
}

// 用用户提供的身份信息向 Meta 请求认证。
CoTryTask<UserInfo> MetaClientImpl::authenticate(const UserInfo &userInfo) {
  // 封装待认证用户，后续由重试层补入客户端信息。
  auto req = AuthReq(userInfo);
  // 成功时取出服务端确认的用户信息，失败保留认证错误。
  co_return (co_await retry(&IMetaServiceStub::authenticate, req)).then(EXTRACT(user));
}

// 将按编号取属性与从父目录查名字统一为一次 stat。
CoTryTask<Inode> MetaClientImpl::stat(const flat::UserInfo &userInfo,
                                      meta::InodeId inodeId,
                                      const std::optional<Path> &path,
                                      bool followLastSymlink) {
  // 用户身份参与服务端权限检查，也参与本地合并键。
  auto req = StatReq(userInfo,
                     // 路径缺省时起点就是待查对象。
                     PathAt(inodeId, path),
                     // 明确区分查询链接自身和跟随末级链接查询目标。
                     followLastSymlink ? AtFlags(AT_SYMLINK_FOLLOW) : AtFlags(AT_SYMLINK_NOFOLLOW));
  // 在途查询已封批，第二个同键调用要另发查询，等待期间再到的调用才可与它合并。
  if (config_.coalesce_stat()) {
    // Ordinary callback, not a coroutine lambda: the member coroutine owns its request.
    // 转交请求所有权，批次执行者在写好结果并解锁后唤醒等待者。
    co_return co_await statCoalescer_.stat(std::move(req),
                                           // 发起者把请求移入成员协程，重试期间无需借用回调局部对象。
                                           [this](StatReq &request) { return statUncoalesced(std::move(request)); });
  }
  // 关闭合并时每次调用独立发起条件查询。
  co_return co_await statUncoalesced(std::move(req));
}

namespace {
// Conditional stat items while the version cache is enabled: the copy sent was
// current ("hit"), the copy sent was replaced ("stale"), or no copy was held
// ("none"). Paths and symlink-following lookups are not counted.
monitor::CountRecorder copyHit("meta_client.stat_version_cache", monitor::TagSet{{monitor::TagKey::kTag, "hit"}});
monitor::CountRecorder copyStale("meta_client.stat_version_cache", monitor::TagSet{{monitor::TagKey::kTag, "stale"}});
monitor::CountRecorder copyNone("meta_client.stat_version_cache", monitor::TagSet{{monitor::TagKey::kTag, "none"}});

void recordCopies(size_t hit, size_t stale, size_t none) {
  if (hit) copyHit.addSample(hit);
  if (stale) copyStale.addSample(stale);
  if (none) copyNone.addSample(none);
}

// The single ordinary name `path` addresses under its parent, if any: the
// only form whose directory entry a client copy can describe.
// 判断路径是否能用父目录和一个普通名字唯一标识目录项。
std::optional<std::string_view> singleName(const PathAt &path) {
  // 直接按编号取属性没有可供缓存的目录项。
  if (!path.path) return std::nullopt;
  // 借用请求路径的底层字符串，视图不能超过请求寿命。
  std::string_view name = path.path->native();
  // 排除空名、特殊目录引用和包含分隔符的路径。
  if (name.empty() || name == "." || name == ".." || name.find('/') != std::string_view::npos) return std::nullopt;
  // 将单个名字交给目录项缓存组成键。
  return name;
}

// The single name of a lookup that Meta can answer conditionally, if any.
// 只允许能由目录项及其直接指向的属性共同验证的查询。
std::optional<std::string_view> lookupName(const StatReq &request) {
  // 跟随链接时最终属性可能属于另一个编号，不能套用该目录项副本。
  if (request.flags.followLastSymlink()) return std::nullopt;
  // 其余请求仍需通过单名检查。
  return singleName(request.path);
}
}  // namespace

// 为一次实际查询附带版本，按应答恢复属性或刷新副本。
CoTryTask<Inode> MetaClientImpl::statUncoalesced(StatReq request) {
  // 统一使用当前客户端持有的版本缓存。
  auto &cache = statVersionCache_;
  // 构造容量与运行时开关都允许时才参与条件读。
  const bool useCopies = cache.enabled() && config_.stat_version_cache_enable();
  // 未开启新增时，仍可替换本次提供给服务端的旧副本。
  const bool fill = useCopies && config_.stat_version_cache_fill_stat();
  // Meta labels only a getattr or a single-name lookup, never following a symlink.
  // 只有符合条件的单名请求才需查目录项。
  const auto name = useCopies ? lookupName(request) : std::nullopt;
  // 无路径且不跟随链接时可直接以编号验证属性。
  const bool getattr = useCopies && !request.path.path && !request.flags.followLastSymlink();
  // 持有发送版本对应的副本直到应答，避免并发淘汰后取错版本。
  ValueCache::Handle copy;
  // 目录项副本同时记录目标编号与名字映射的版本。
  std::optional<StatVersionCache::Entry> entry;
  // 按编号查询省去目录项这一级。
  if (getattr) {
    // 从起点编号取得对应的属性副本。
    copy = cache.inode(request.path.parent);
    // 命中才声明本地版本，缺失时请求完整属性。
    if (copy) request.cachedVersion = copy->readVersion();
  // 单名查询需要先知道名字当前缓存的目标。
  } else if (name) {
    // 按父编号和名字一起定位，区分不同目录中的同名项。
    entry = cache.entry(request.path.parent, *name);
    // 用目录项记录的编号查第二份属性副本。
    if (entry) copy = cache.inode(entry->id);
    // 两份副本齐全才能处理服务端省略属性的应答。
    if (copy) {
      // 声明名字到目标的映射版本。
      request.cachedEntryVersion = entry->version;
      // 声明该目标的属性版本。
      request.cachedVersion = copy->readVersion();
      // 让服务端知道第二个版本对应哪个索引节点。
      request.cachedInodeId = entry->id;
    }
  }

  // 即使持有副本也要请求 Meta 判定版本是否仍然有效。
  auto rsp = co_await retry(&IMetaServiceStub::stat, request);
  // 明确未找到时才按查询形态删除旧记录。
  if (rsp.hasError() && rsp.error().code() == MetaCode::kNotFound) {
    // 名字消失仅能否定该映射，原文件仍可能有其他硬链接。
    if (name) cache.eraseEntry(request.path.parent, *name);
    // 按编号未找到时删除该编号的属性副本。
    if (getattr) cache.eraseInode(request.path.parent);
  }
  // 其他失败不改变缓存，直接向调用者返回。
  CO_RETURN_ON_ERROR(rsp);
  // A copy is used only when the reply echoes every version the request sent.
  // 单项查询用特殊编号表示属性未变，批量按编号查询则用空位配合版本回显。
  const bool unchanged = rsp->stat.id == InodeId::unchanged();
  // 缺少本地副本或任一回显版本不符时无法重建可信结果。
  if (unchanged && (!copy || rsp->version != request.cachedVersion || rsp->entryVersion != request.cachedEntryVersion))
    // 将矛盾的未修改应答报告为数据损坏。
    co_return makeError(StatusCode::kDataCorruption, "unexpected not-modified stat reply");
  // Only the shapes Meta labels update copies: an unlabeled reply to another
  // shape says nothing about a copy and must not drop it.
  // 仅允许直接查编号或单名查询维护对应的版本副本。
  const bool labeledShape = getattr || name;
  // 将本次查询归入已确认、需替换或没有副本三类。
  if (labeledShape) recordCopies(unchanged, copy && !unchanged, !copy);
  // 服务端确认未变时使用发包前固定的副本。
  if (unchanged) {
    // 序列化内容不含编号，按目录项目标或直接查询编号补回。
    auto decoded = StatVersionCache::decode(entry ? entry->id : request.path.parent, *copy);
    // 反序列化失败不能把协议占位编号交给调用方。
    CO_RETURN_ON_ERROR(decoded);
    // 用解码出的完整属性替换占位对象。
    rsp->stat = std::move(*decoded);
  // 禁止新增时仅替换本次持有且编号未变的属性，避免为改指的新目标建副本。
  } else if (labeledShape && (fill || (copy && rsp->stat.id == (entry ? entry->id : request.path.parent)))) {
    // 完整应答带零版本时缓存实现会删除旧值。
    cache.putInode(rsp->stat, rsp->version);  // without fill, only replace the copy sent
  }
  // 后续只在返回对象上解析精确长度。
  auto &inode = rsp->stat;
  // "Not modified" confirms both copies as they are: nothing to store.
  // 允许新增或已有映射时更新名字指向，零目录项版本使旧映射失效。
  if (name && !unchanged && (fill || entry)) cache.putEntry(request.path.parent, *name, inode.id, rsp->entryVersion);
  // 先缓存原锚点再读尾块，版本未变也不能跳过这次探测。
  if (lazyEofPending(inode)) CO_RETURN_ON_ERROR(co_await resolveLazyEof(request.user, inode));
  // 移交独立属性快照，供 FUSE 等调用者合并本地状态。
  co_return std::move(inode);
}

// While stat_version_cache_enable is off, frees the copies off the request
// path: small batches, yielding between them, until the cache is empty or the
// switch is turned back on.
// 在热关闭期间将缓存释放工作分摊到多次执行。
CoTask<void> MetaClientImpl::releaseStatCopies() {
  // 每次最多请求释放一千零二十四项。
  constexpr size_t kBatch = 1024;
  // 每轮重读开关，重新启用或无须继续释放时退出。
  while (!config_.stat_version_cache_enable() && statVersionCache_.release(kBatch))
    // 批次间主动让出当前执行器，避免长时间占用后台线程。
    co_await folly::coro::co_reschedule_on_current_executor;
}

// 从写请求的成功应答吸收带版本的属性和单名映射。
void MetaClientImpl::keepLabeledCopies(const Inode &inode,
                                       uint64_t version,
                                       const PathAt *path,
                                       uint64_t entryVersion) {
  // 运行时关闭后不再从这些应答增加副本。
  if (!config_.stat_version_cache_enable()) return;
  // 缺少版本时保留原副本，下一次查询再由 Meta 判定。
  if (version) statVersionCache_.putInode(inode, version);
  // A multi-component path names no entry a lookup could ask about, whatever
  // Meta labeled.
  // 只有同时提供路径和映射版本时才尝试提取单名。
  auto name = path && entryVersion ? singleName(*path) : std::nullopt;
  // 将父目录、名字、目标编号和映射版本一并存入缓存。
  if (name) statVersionCache_.putEntry(path->parent, *name, inode.id, entryVersion);
}

// 按编号批量查询，沿输入下标恢复服务端省略的属性。
CoTryTask<std::vector<std::optional<Inode>>> MetaClientImpl::batchStat(const UserInfo &userInfo,
                                                                       std::vector<InodeId> inodeIds) {
  // 移入全部编号，兼容回退仍从请求中按原顺序读取。
  auto req = BatchStatReq(userInfo, std::move(inodeIds));
  // 固定期望项数，用于对齐请求版本和响应数组。
  const auto count = req.inodeIds.size();
  // 与单项查询共用属性缓存。
  auto &cache = statVersionCache_;
  // 缓存没有容量或开关关闭时完全跳过副本查找。
  const bool useCopies = cache.enabled() && config_.stat_version_cache_enable();
  // 批量扫描有单独的新增开关，默认只维护已有项。
  const bool fill = useCopies && config_.stat_version_cache_fill_batch_stat();
  // 启用时为每个位置保留副本句柄，禁用时循环自然跳过。
  std::vector<ValueCache::Handle> copies(useCopies ? count : 0);
  // 逐个编号收集能验证的版本。
  for (size_t i = 0; i < copies.size(); ++i) {
    // 固定该位置发送时使用的副本。
    copies[i] = cache.inode(req.inodeIds[i]);
    // 未命中让对应版本保持零。
    if (!copies[i]) continue;
    // 首次命中才分配等长版本数组，全未命中时省去整个字段内容。
    if (req.cachedVersions.empty()) req.cachedVersions.resize(count, 0);
    // 把读版本写入同编号对应的位置。
    req.cachedVersions[i] = copies[i]->readVersion();
  }
  // 一次请求提交整组编号及可选版本数组。
  auto full = co_await retry(&IMetaServiceStub::batchStat, req);
  // 只有返回数量完整时才能安全按位置恢复与更新缓存。
  if (full && full->inodes.size() == count) {
    // 原地填充应答容器，保留未找到项的空位。
    auto &inodes = full->inodes;
    // 只有每个位置都有版本槽才按带版本应答解释。
    const bool labeled = full->versions.size() == count;
    // 分开统计确认复用和旧副本失效的项数。
    size_t hit = 0, stale = 0;
    // 按输入下标分别判断确认、替换或缺失。
    for (size_t i = 0; i < count; ++i) {
      // A copy is current when its inode is left out and its version echoed;
      // a request names a version only for a copy it holds.
      // 空属性只有同时回显所发非零版本才表示未修改。
      if (labeled && !inodes[i] && req.cachedVersions.size() == count && req.cachedVersions[i] &&
          full->versions[i] == req.cachedVersions[i]) {
        // 使用发送时保留的对应句柄重建该编号的属性。
        auto decoded = StatVersionCache::decode(req.inodeIds[i], *copies[i]);
        // 解码错误无法用空位表示，整批返回错误。
        CO_RETURN_ON_ERROR(decoded);
        // 将还原后的属性填回原空位。
        inodes[i] = std::move(*decoded);
        // 统计服务端确认仍然有效的副本。
        ++hit;
        // 已确认项不需要再次写缓存。
        continue;
      }
      // 兼容关闭缓存时长度为零的句柄数组。
      const bool held = i < copies.size() && copies[i];
      // 发送过副本却未获确认的项计为过期。
      stale += held;
      // 仅有完整属性且允许新增或已持有副本时才更新。
      if (inodes[i] && (fill || held))
        // 缺少版本数组时以零版本清掉无法继续验证的旧值。
        cache.putInode(*inodes[i], labeled ? full->versions[i] : 0);
      // 原有副本对应的属性缺失时不能继续保留它。
      else if (held)
        // 清除已不存在或对当前请求不可见的属性。
        cache.eraseInode(req.inodeIds[i]);  // missing or hidden, as kNotFound for a stat
    }
    // 从总数扣除命中和过期项得到无副本数量。
    if (!copies.empty()) recordCopies(hit, stale, count - hit - stale);
  }
  // 缓存判定完成后仅向外层传递可空属性数组。
  auto rsp = std::move(full).then(EXTRACT(inodes));
  // 成功应答还需把文件长度恢复到可见值。
  if (!rsp.hasError()) {
    // 检查批量结果能否与原编号数组一一对应。
    XLOGF_IF(DFATAL, rsp->size() != req.inodeIds.size(), "{} != {}", rsp->size(), req.inodeIds.size());
    // 只收集需要存储读取的属性地址。
    std::vector<Inode *> lazy;
    // 遍历应答原位对象，避免另建一份属性副本。
    for (auto &inode : *rsp) {
      // 跳过未找到项以及已有准确长度的对象。
      if (inode && lazyEofPending(*inode)) lazy.push_back(&*inode);
    }
    // 无待解析文件时无需启动并发窗口。
    if (!lazy.empty()) {
      // No per-entry error channel: an unverified length must not be returned.
      // 等全部探测汇合后检查各项，任一失败都不能交付整批。
      for (auto &resolved : co_await resolveLazyEof(userInfo, lazy)) CO_RETURN_ON_ERROR(resolved);
    }
    // 保留输入顺序及缺失位置返回。
    co_return rsp;
  }
  // 只有旧服务缺失此方法时才允许改走逐项查询。
  if (rsp.error().code() != RPCCode::kInvalidMethodID) {
    // 其余错误原样返回，避免扩大失败时的请求量。
    co_return rsp;
  }
  XLOGF(ERR, "batchStat get kInvalidMethodID, need update Meta Server.");
  // 兼容路径重新组织与批量接口相同的可空结果。
  std::vector<std::optional<Inode>> inodes;
  // 为每个输入编号预留一个位置。
  inodes.reserve(req.inodeIds.size());
  // 顺序查询所有编号，遇到不可表示的错误才中止。
  for (auto &inodeId : req.inodeIds) {
    // 直接按编号取属性，不跟随末级链接。
    auto rsp = co_await stat(userInfo, inodeId, std::nullopt, false);
    // 单项未找到对应批量接口中的空位。
    if (rsp.hasError() && rsp.error().code() == MetaCode::kNotFound) {
      // 补入空位以保持后续下标不变。
      inodes.push_back(std::nullopt);
      // 继续查询下一个编号。
      continue;
    }
    // 权限或网络等其他错误无法放入可空属性中。
    CO_RETURN_ON_ERROR(rsp);
    // 成功位置接管单项查询已经解析的属性。
    inodes.push_back(std::move(*rsp));
  }
  // 返回与原批量请求顺序一致的结果。
  co_return inodes;
}

// 按路径批量查属性，保留每条路径各自的结果或错误。
CoTryTask<std::vector<Result<Inode>>> MetaClientImpl::batchStatByPath(const UserInfo &userInfo,
                                                                      std::vector<PathAt> paths,
                                                                      bool followLastSymlink) {
  // 将路径数组和共同的末级链接策略封装到同一请求。
  auto req = BatchStatByPathReq(userInfo,
                                std::move(paths),
                                followLastSymlink ? AtFlags(AT_SYMLINK_FOLLOW) : AtFlags(AT_SYMLINK_NOFOLLOW));
  // 成功时提取逐项 Result 数组，保留整批调用错误。
  auto rsp = (co_await retry(&IMetaServiceStub::batchStatByPath, req)).then(EXTRACT(inodes));
  // 整批调用成功后仍可能有部分路径失败。
  if (!rsp.hasError()) {
    // 检查返回项数能否与原路径数组对应。
    XLOGF_IF(DFATAL, rsp->size() != req.paths.size(), "{} != {}", rsp->size(), req.paths.size());
    // 紧凑保存需要解析长度的属性指针。
    std::vector<Inode *> lazy;
    // 另存原始位置，便于把探测错误放回对应路径。
    std::vector<size_t> entries;
    // 按返回顺序检查每条路径的结果。
    for (size_t i = 0; i < rsp->size(); ++i) {
      // 借用原位置的结果以便直接更新长度。
      auto &inode = (*rsp)[i];
      // 查询本身成功且保留非零锚点时才探测。
      if (inode && lazyEofPending(*inode)) {
        // 记录需要就地更新的对象。
        lazy.push_back(&*inode);
        // 同步保存该对象对应的原始数组下标。
        entries.push_back(i);
      }
    }
    // 有待探测对象才调度存储读取。
    if (!lazy.empty()) {
      // 等待并发探测完成，成功项已经原地更新。
      auto resolved = co_await resolveLazyEof(userInfo, lazy);
      // 遍历紧凑探测数组而非全部输入路径。
      for (size_t i = 0; i < resolved.size(); ++i) {
        // 只覆盖探测失败的路径，其他属性和原有错误不变。
        if (resolved[i].hasError()) (*rsp)[entries[i]] = makeError(std::move(resolved[i].error()));
      }
    }
    // 返回允许部分失败的路径结果。
    co_return rsp;
  }
  // 非方法缺失错误不能通过兼容查询规避。
  if (rsp.error().code() != RPCCode::kInvalidMethodID) {
    // 将整批失败交给调用者。
    co_return rsp;
  }
  XLOGF(ERR, "batchStatByPath get kInvalidMethodID, need update Meta Server.");
  // 旧服务路径逐项收集属性或预期业务错误。
  std::vector<Result<Inode>> inodes;
  // 按原请求路径数预分配结果空间。
  inodes.reserve(req.paths.size());
  // 逐个恢复各自的查询起点与路径。
  for (auto &path : req.paths) {
    // 复用同一末级链接策略调用单次查询。
    auto rsp = co_await stat(userInfo, path.parent, path.path, followLastSymlink);
    // 区分可作为单项结果的预期错误与非预期失败。
    if (!ErrorHandling::success(rsp)) {
      // 非预期失败终止整批兼容查询。
      CO_RETURN_ERROR(rsp);
    }
    // 包括未找到在内的预期结果按原顺序入列。
    inodes.push_back(std::move(rsp));
  }
  // 交付逐路径结果数组。
  co_return inodes;
}

// 为文件系统容量查询保留完整统计应答。
CoTryTask<StatFsRsp> MetaClientImpl::statFs(const UserInfo &userInfo) {
  // 携带调用者身份构造文件系统级请求。
  auto req = StatFsReq(userInfo);
  // 交给通用重试并把统计字段完整返回。
  co_return co_await retry(&IMetaServiceStub::statFs, req);
}

// 请求服务端从给定起点解析真实路径。
CoTryTask<Path> MetaClientImpl::getRealPath(const UserInfo &userInfo,
                                            InodeId parent,
                                            const std::optional<Path> &path,
                                            bool absolute) {
  // 组合父编号、可选路径和是否要求绝对路径的标志。
  auto req = GetRealPathReq(userInfo, PathAt(parent, path), absolute);
  // 成功时只取解析出的路径，保留路径解析错误。
  co_return (co_await retry(&IMetaServiceStub::getRealPath, req)).then(EXTRACT(path));
}

// 统一处理打开与创建应答，将清零工作留给指定调用方或在此完成。
CoTryTask<Inode> MetaClientImpl::openCreate(auto func,
                                            auto req,
                                            bool *dataMayHaveChanged,
                                            std::optional<InodeId> *possiblyModifiedInode,
                                            bool ownsSession,
                                            OpenResult *deferredOpen,
                                            bool *sessionNeedsPrune,
                                            bool resolveEof) {
  // 发包前再检查动态条带开关，不能扩大调用方原有能力。
  req.dynStripe &= config_.dynamic_stripe();
  // 未提供变化标志的调用方仍需在失败清理时知道数据风险。
  bool localChanged = false;
  // 有输出指针时直接记录在调用方变量中，否则使用局部标志。
  auto &changed = dataMayHaveChanged ? *dataMayHaveChanged : localChanged;
  // 初始尚未向存储提交删除。
  changed = false;

  // 累积任一尝试可能已建立会话的证据。
  bool needPrune = false;
  // 给共享租约路径初始化本次打开的清理标记。
  if (sessionNeedsPrune) *sessionNeedsPrune = false;
  // 每次非预期 RPC 失败都可能影响最终的会话清理责任。
  auto onError = [&](const Status &error) {
    // 例如 kMaybeCommitted 可能已写入会话，单独的 kSendFailed 则不会触发清理。
    if (ErrorHandling::needPruneSession(error)) {
      // 即使后续尝试返回不同错误，也保留先前的不确定性。
      needPrune = true;
      // 先写入本次调用的局部标志，openV2 在组锁内合并，createV2 在发布新组前保存。
      if (sessionNeedsPrune) *sessionNeedsPrune = true;
    }
  };
  // 固定整个打开过程使用的默认重试配置。
  auto retryConfig = config_.retry_default().clone();
  // 按调用者指定的打开或创建方法发包，逐次通知错误回调。
  auto result = co_await retry(func, req, retryConfig, onError);
  // 最终失败时只为自有会话排清理，单独的路由等待超时不会置位 needPrune。
  if (result.hasError() && needPrune && ownsSession && req.session.has_value()) {
    // 将会话号加入延迟清理批次，复用会话由最后一个引用处理。
    co_await pruneSession(req.session->session);
  }
  // 请求失败时不读取属性或执行截断。
  CO_RETURN_ON_ERROR(result);
  // Kept before any client-side change (lazy EOF resolution, O_TRUNC).
  // 在修改文件长度前保存能与服务端版本对应的属性及目录项。
  keepLabeledCopies(result->stat, result->version, &req.path, result->entryVersion);
  // 仅带会话的非只读打开可以更新本地写授权。
  if (req.session && req.flags.accessType() != AccessType::READ) {
    // 把文件中返回的独占凭据绑定到此次写会话。
    rememberWriteOpen(result->stat, req.session->session);
  }
  // O_TRUNC operates on chunk ranges and needs no old EOF, and openV2 callers do not
  // use the returned length. Other opens must publish a precise client length. If
  // probing fails, release the session owned by this call.
  // 只在调用者需要准确长度、无需清零且仍有锚点时读取尾块。
  if (resolveEof && !result->needTruncate && lazyEofPending(result->stat)) {
    // 用打开请求的用户身份探测将交付的文件。
    auto resolved = co_await resolveLazyEof(req.user, result->stat);
    // 此时远端打开已成功，探测失败仍须考虑释放会话。
    if (resolved.hasError()) {
      // 仅清理由本次调用独立拥有的会话。
      if (ownsSession && req.session) {
        // 不附加读写时间或更新长度，只请求结束会话。
        auto closed = co_await close(req.user, result->stat.id, req.session->session, false, false);
        // 关闭失败需要区分后台是否已经接手。
        if (closed.hasError()) {
          XLOGF(WARN, "Failed to close {} after EOF resolution failed: {}", result->stat.id, closed.error());
          // Retryable failures are already owned by the background closer.
          // 对不能由后台重试的关闭另行登记延迟清理。
          if (!ErrorHandling::retryable(closed.error())) co_await pruneSession(req.session->session);
        }
      }
      // 清理结果不覆盖最初阻止交付属性的探测错误。
      CO_RETURN_ERROR(resolved);
    }
  }

  // New files need no truncate. Existing-file O_TRUNC is completed by the client
  // when the open/create response requests it.
  // 服务端要求清零必须有调用者的截断授权。
  if (result->needTruncate && !req.flags.contains(O_TRUNC)) {
    XLOGF(DFATAL, "req {}, O_TRUNC not set", req);
    // 协议不一致时拒绝执行破坏性数据操作。
    co_return makeError(MetaCode::kFoundBug, "O_TRUNC not set, but need truncate");
  }
  // 提供延后结果表明上层会在自己的写入互斥范围内完成清零。
  if (deferredOpen) {
    // 保留服务端是否要求清零的决定，新建文件可跳过。
    deferredOpen->needTruncate = result->needTruncate;
    // 将本次打开携带的清零凭据交给后续截断。
    deferredOpen->exclusiveWriteToken = result->exclusiveWriteToken;
    // 此处交出截断前的属性，尚未修改存储。
    co_return std::move(result->stat);
  }
  // 旧接口在返回打开结果之前完成指定的清零。
  if (result->needTruncate) {
    XLOGF(INFO, "truncate {} because O_TRUNC", result->stat.id);
    // 使用已返回布局直接截到零，并记录是否已进入可能改动数据的阶段。
    auto truncateResult = co_await truncateImpl(req.user, result->stat, 0, &changed, result->exclusiveWriteToken);
    // 后续失败不能假定先前的块删除已回滚。
    if (truncateResult.hasError()) {
      // 按名称创建时，调用者可能还不知道发生变更的文件编号。
      if (possiblyModifiedInode && changed) {
        // A cleanup close can succeed without advancing truncateVer. The caller
        // must still discard hints for the inode whose data may have changed.
        // 指出应废弃旧写入提示的具体文件。
        *possiblyModifiedInode = result->stat.id;
      }
      // 只有拥有会话清理责任的路径才在此关闭。
      if (ownsSession) {
        // 按数据是否可能已变决定是否请求更新长度和修改时间。
        co_await close(req.user,
                       result->stat.id,
                       req.session.has_value() ? std::optional(req.session->session) : std::nullopt,
                       false,
                       changed);
      }
      // 关闭仅用于收尾，对外仍报告原截断错误。
      CO_RETURN_ERROR(truncateResult);
    }
    // 成功时交付截断后同步得到的新属性。
    co_return std::move(truncateResult);
  }
  // 不需要清零时移交打开或创建返回的属性。
  co_return std::move(result->stat);
}

// The coroutine mutex protects session/reference changes and the first open RPC.
// Reused opens reserve a reference before releasing it; all close/sync RPCs run unlocked.
// The table mutex only protects lookup/removal; it is never held across a suspension.
// 将同一文件的共享写会话、句柄引用和进行中的组操作分开跟踪。
struct SharedWriteLeaseState {
  // 创建时固定文件编号与是否免建会话，其余状态等待首次成功打开。
  explicit SharedWriteLeaseState(InodeId id, bool sessionless = false)
      : inode(id),
        sessionless(sessionless) {}
  // 即使组不在共享表中，关闭仍能从租约取得目标编号。
  InodeId inode;
  // A sessionless open's own state: never shared, never in sharedLeases_, no session.
  // 无会话租约独立存在，释放时跳过共享引用计数。
  const bool sessionless;
  // 组内协程锁串行化首开及会话切换，可跨首次 RPC 持有。
  folly::coro::Mutex mutex;
  // 空值表示组内还没有可复用的远端会话。
  std::optional<SessionId> session{};
  // 任一尝试命中清理条件就保留标志，末次释放时除正常关闭外还要登记清理。
  bool needPrune = false;  // protected by mutex; retained across successful retries
  // 包括已交付的租约和复用打开在发包前预留的引用。
  size_t references = 0;   // protected by mutex, includes in-flight reused opens
  // 表锁下统计已进入组操作的调用，包括尚未取得组锁的等待者。
  size_t operations = 0;   // protected by sharedLeasesMutex_, includes mutex waiters
};

// 在共享表中为一次按编号打开固定所属组。
std::shared_ptr<SharedWriteLeaseState> MetaClientImpl::sharedLeaseState(InodeId inode) {
  // 同一表锁下查找、创建并登记操作，避免空组被并发移除。
  std::lock_guard lock(sharedLeasesMutex_);
  // 以文件编号查找后续写打开应复用的组。
  auto &state = sharedLeases_[inode];
  // 首次访问建立尚无远端会话的组。
  if (!state) state = std::make_shared<SharedWriteLeaseState>(inode);
  // 在放开表锁前登记等待者，防止等待组锁时丢失表项。
  ++state->operations;
  // 交出共享指针，调用方离开表锁后再异步等待组锁。
  return state;
}

// 在组锁仍有效时结束一次操作，必要时移除不再使用的组。
void MetaClientImpl::releaseSharedLeaseState(const std::shared_ptr<SharedWriteLeaseState> &state) {
  // The caller still holds state->mutex, including when inspecting references below.
  // 再取表锁以串行化操作计数变化，查表路径不会持表锁等待组锁。
  std::lock_guard lock(sharedLeasesMutex_);
  // 每次释放必须对应一次已登记操作。
  assert(state->operations);
  // 最后一个操作退出且没有句柄或预留引用时才可回收。
  if (--state->operations == 0 && state->references == 0) {
    // 按编号复查当前登记的组，独立创建的组可能从未入表。
    auto it = sharedLeases_.find(state->inode);
    // Independent and older groups must not erase a different group's entry.
    // 比较对象身份，避免旧组退出时删掉后来登记的新组。
    if (it != sharedLeases_.end() && it->second == state) sharedLeases_.erase(it);
  }
}

// 为无会话写打开生成仅属于该句柄的租约。
std::unique_ptr<WriteLease> MetaClientImpl::sessionlessLease(InodeId inode) {
  // 租约记住当前客户端和独立状态，关闭时无需向共享表归还引用。
  return std::unique_ptr<WriteLease>(new WriteLease(this, std::make_shared<SharedWriteLeaseState>(inode, true)));
}

// 为 FUSE 写打开取得独立或共享租约，返回延后清零所需信息。
CoTryTask<OpenResult> MetaClientImpl::openV2(const UserInfo &userInfo, InodeId inodeId, int flags, bool sessionless) {
  // 本入口只接受写打开，先执行用户只读策略。
  CHECK_READONLY();
  // 掩去其他标志后只接受只写和读写两种访问模式。
  if ((flags & O_ACCMODE) != O_WRONLY && (flags & O_ACCMODE) != O_RDWR) {
    // 只读打开不应取得写租约。
    co_return makeError(StatusCode::kInvalidArg, "openV2 requires write access");
  }
  // 免建会话时仍需执行远端打开检查。
  if (sessionless) {
    // 接收可能需要调用方执行的截断及其凭据。
    OpenResult opened;
    // 按编号发起无会话请求，动态条带同时受能力和配置限制。
    auto req = OpenReq(userInfo, PathAt(inodeId), std::nullopt, flags, dynStripe_ && config_.dynamic_stripe());
    // 不承担会话清理，不解析旧文件长度，并把清零决定留给 FUSE。
    auto result = co_await openCreate(&IMetaServiceStub::open, req, nullptr, nullptr, false, &opened, nullptr, false);
    // 远端打开失败时不创建本地租约。
    CO_RETURN_ON_ERROR(result);
    // 返回打开快照及服务端给出的后续动作。
    co_return OpenResult{std::move(*result),
                         // 独立租约让关闭路径能够识别无会话写。
                         sessionlessLease(inodeId),
                         opened.needTruncate,
                         opened.exclusiveWriteToken};
  }

  // 取得文件共享组并登记操作，等待期间该组不会被当作空组回收。
  auto state = sharedLeaseState(inodeId);
  // 由本次请求独立接收截断信息，不与其他租约共用。
  OpenResult opened;
  // 跟踪当前打开是否曾出现提交结果不明的错误。
  bool needPrune = false;
  // 首开与复用共用请求构造，区别在于能否独立清理会话。
  auto requestOpen = [&](SessionId session, bool ownsSession) {
    // 每次打开都要让服务端根据当前用户和标志检查请求。
    auto req = OpenReq(userInfo,
                       PathAt(inodeId),
                       // 将客户端身份和选定的组会话号一起发送。
                       SessionInfo(clientId_, session),
                       flags,
                       dynStripe_ && config_.dynamic_stripe());
    // 延后清零并跳过旧长度探测，错误回调可设置本次清理标记。
    return openCreate(&IMetaServiceStub::open, req, nullptr, nullptr, ownsSession, &opened, &needPrune, false);
  };
  // 将选定的会话号保留到释放组锁之后。
  SessionId session;
  // 待打开成功才把本地租约交给调用方。
  std::unique_ptr<WriteLease> lease;
  {
    // 与同文件的首开、释放和失败回滚串行决定是否复用。
    auto lock = co_await state->mutex.co_scoped_lock();
    // 所有退出路径都先归还操作计数再析构组锁。
    SCOPE_EXIT { releaseSharedLeaseState(state); };
    // 为当前打开构造一份不可复制的租约，暂不计作成功句柄。
    lease.reset(new WriteLease(this, state));
    // 无有效会话时由持锁者负责首开，其他打开等待结果。
    if (!state->session) {
      // 每一代新会话使用独立随机编号。
      session = SessionId::random();
      // 持组锁等待首开及其重试，最终失败且曾触发清理标志时由 openCreate 登记会话号。
      auto result = co_await requestOpen(session, true);
      // 失败退出不发布会话，后续等待者仍可发起首开。
      CO_RETURN_ON_ERROR(result);
      // 只有成功后组内其他调用才可复用该编号。
      state->session = session;
      // 保留重试成功前积累的清理需要。
      state->needPrune = needPrune;
      // 登记首个成功句柄的引用。
      ++state->references;
      // 把租约和延后截断信息一并交付，退出时释放组锁。
      co_return OpenResult{std::move(*result), std::move(lease), opened.needTruncate, opened.exclusiveWriteToken};
    }
    // 在锁内复制这一代会话号供后续无锁发包使用。
    session = *state->session;
    // Keep the session alive until this RPC either returns a handle or rolls back.
    // 先占一份引用，避免其他句柄关闭时提前结束远端会话。
    ++state->references;
  }

  // 此时已归还 operations，靠预留的 references 保住会话，多个复用请求可并发发包。
  auto result = co_await requestOpen(session, false);
  // 即使最终打开成功，也要合并曾经出现的不确定结果。
  if (needPrune) {
    // Our reservation keeps this UUID live until its uncertain outcome is recorded.
    // 预留引用保证重新取得组锁时本代会话仍未结束。
    auto lock = co_await state->mutex.co_scoped_lock();
    // 只置位不清除，保留并发打开积累的清理责任。
    state->needPrune = true;
  }
  // 本次打开失败时撤销之前为它保留的引用。
  if (result.hasError()) {
    // 丢弃未交付的租约对象，组引用需在下方显式归还。
    lease.reset();
    // 归还预留引用并检查是否已成为最后一个持有者。
    auto closing = co_await releaseSharedLeaseReference(state);
    // 若其他句柄和在途预留都已释放，这次失败回滚就要代替最后一个句柄关闭会话。
    if (closing) {
      // All other handles have closed. Preserve the open error while releasing
      // the last reservation, using the normal close/background-retry path.
      // 使用常规关闭路径，使可重试的关闭错误能移交后台。
      auto closed = co_await close(userInfo, state->inode, closing, false, false);
      // 收尾失败只记日志，不替换本次打开的错误。
      if (closed.hasError()) {
        XLOGF(WARN, "Failed to close {} after reused open failed: {}", state->inode, closed.error());
      }
    }
  }
  // 失败回滚完成后再向调用者报告打开错误。
  CO_RETURN_ON_ERROR(result);
  // 成功时预留引用成为句柄引用，无需再递增。
  co_return OpenResult{std::move(*result), std::move(lease), opened.needTruncate, opened.exclusiveWriteToken};
}

// 按路径创建时目标编号尚未确定，成功后才尝试登记共享组。
CoTryTask<OpenResult> MetaClientImpl::createV2(const UserInfo &userInfo,
                                               InodeId parent,
                                               const Path &path,
                                               Permission perm,
                                               int flags,
                                               std::optional<UtcTime> clientTime,
                                               bool sessionless) {
  // 从访问模式区分只读创建与需要写租约的创建。
  const bool rdonly = (flags & O_ACCMODE) == O_RDONLY;
  // 只读或无会话创建省去会话号，其他创建使用新的随机号。
  auto session = rdonly || sessionless ? std::optional<SessionId>() : SessionId::random();
  // 接收创建已存在文件时可能需要的延后清零信息。
  OpenResult opened;
  // 记录创建重试是否留下待清理风险。
  bool needPrune = false;
  // 复用通用创建入口，使用默认布局并传递客户端时间和延后结果。
  auto result = co_await createImpl(userInfo,
                                    parent,
                                    path,
                                    session,
                                    perm,
                                    flags,
                                    std::nullopt,
                                    nullptr,
                                    &opened,
                                    &needPrune,
                                    clientTime);
  // 未得到目标属性时不能建立或发布本地组。
  CO_RETURN_ON_ERROR(result);
  // 无会话号可能对应只读创建或免建会话的写创建。
  if (!session) {
    // 只读创建没有写租约，无会话写仍须能走 closeV2。
    auto lease = rdonly ? nullptr : sessionlessLease(result->id);
    // 连同服务端截断决定返回，不向共享表登记。
    co_return OpenResult{std::move(*result), std::move(lease), opened.needTruncate, opened.exclusiveWriteToken};
  }
  // 用实际返回的文件编号构造本次创建独有的初始状态。
  auto state = std::make_shared<SharedWriteLeaseState>(result->id);
  // 关联本次请求已使用的远端会话号。
  state->session = session;
  // 将不确定提交标志保留到最后一次释放。
  state->needPrune = needPrune;
  // 先计入即将交付的句柄，再允许其他打开看见该组。
  state->references = 1;
  {
    // 发布组时与按编号查表及移除互斥。
    std::lock_guard tableLock(sharedLeasesMutex_);
    // Seed later inode opens, but never replace or close another session.
    // 已有同编号组时保留原组，本次组仍由返回的租约独立持有。
    sharedLeases_.try_emplace(result->id, state);
  }
  // 返回本次实际创建的组，不能改用表中可能存在的另一个会话。
  co_return OpenResult{std::move(*result),
                       // 租约保留组的共享指针和负责关闭的客户端身份。
                       std::unique_ptr<WriteLease>(new WriteLease(this, state)),
                       opened.needTruncate,
                       opened.exclusiveWriteToken};
}

// 直接使用打开时的属性快照，省去再次按编号获取布局。
CoTryTask<Inode> MetaClientImpl::truncate(const UserInfo &userInfo,
                                          const Inode &inode,
                                          uint64_t length,
                                          std::optional<Uuid> exclusiveWriteToken,
                                          bool *dataMayHaveChanged,
                                          std::optional<UtcTime> mtime) {
  // 在检查凭据或操作存储之前拒绝受限用户。
  CHECK_READONLY();
  // 校验失败时告知调用者尚未触及数据。
  if (dataMayHaveChanged) *dataMayHaveChanged = false;
  // 在任何存储修改前核对显式凭据与目标长度是否匹配。
  CO_RETURN_ON_ERROR(checkExplicitToken(exclusiveWriteToken, length));
  // 将目标字节数、修改时间和输出标志传给统一截断过程。
  co_return co_await truncateImpl(userInfo, inode, length, dataMayHaveChanged, exclusiveWriteToken, mtime);
}

// A real credential only completes the open's zero-length truncate; the zero UUID,
// the caller's claim to be the only writer, may come with any target.
// 区分显式传入的独占凭据和调用者用全零值作出的独写声明。
Result<Void> MetaClientImpl::checkExplicitToken(const std::optional<Uuid> &token, uint64_t length) {
  // 非零显式凭据只用于完成打开要求的清零。
  if (token && *token != Uuid::zero() && length != 0) {
    // 目标非零时提前拒绝此种组合，避免先改块再发现请求非法。
    return makeError(StatusCode::kInvalidArg, "an explicit exclusiveWriteToken requires zero-length truncation");
  }
  // 其余组合通过本地检查，能否采信仍由 Meta 判断。
  return Void{};
}

// 释放一次共享引用，仅最后释放者带走应关闭的会话号。
CoTask<std::optional<SessionId>> MetaClientImpl::releaseSharedLeaseReference(
    const std::shared_ptr<SharedWriteLeaseState> &state) {
  {
    // 进入等待组锁的阶段前先受表锁保护登记。
    std::lock_guard lock(sharedLeasesMutex_);
    // 使其他退出操作看得见这个尚未完成的释放者。
    ++state->operations;
  }
  // 空返回值表示还有其他引用，不应发送该会话的关闭。
  std::optional<SessionId> session;
  // 临时保存退出组锁后才会使用的清理决定。
  bool needPrune = false;
  {
    // 释放表锁后等待组锁，与并发打开预留引用互斥。
    auto lock = co_await state->mutex.co_scoped_lock();
    // 包括非最后引用早退在内，都在组锁内归还操作计数。
    SCOPE_EXIT { releaseSharedLeaseState(state); };
    // 只有带有效会话的已登记引用才可从此处释放。
    assert(state->references && state->session);
    // 递减后仍有引用时保留会话，当前关闭只需处理自己的属性。
    if (--state->references) co_return std::nullopt;
    // Retire the UUID and its uncertainty together before allowing a new open.
    // 最后一个引用在锁内摘下会话号，新打开无法再复用它。
    session = std::exchange(state->session, std::nullopt);
    // 同时取走并清空该代会话的清理标志。
    needPrune = std::exchange(state->needPrune, false);
  }
  // 锁外为旧会话登记延迟清理，新一代首开无需等待旧会话的关闭应答。
  if (needPrune) co_await pruneSession(*session);
  // 将正常关闭旧会话的责任交给最后释放者。
  co_return session;
}

// 按租约类型和剩余引用数选择结束会话、仅确认或同步属性。
CoTryTask<Inode> MetaClientImpl::closeV2(const UserInfo &userInfo,
                                         std::unique_ptr<WriteLease> lease,
                                         bool updateLength,
                                         std::optional<UtcTime> atime,
                                         std::optional<UtcTime> mtime,
                                         std::optional<VersionedLength> hint,
                                         bool timeNeutral) {
  // 拒绝空租约或其他客户端签发的租约，避免操作错误的共享表。
  if (!lease || lease->owner_ != this) co_return makeError(StatusCode::kInvalidArg, "invalid write lease");
  // 移出组状态，使后续挂起期间仍能访问文件和会话。
  auto state = std::move(lease->state_);
  // 消费唯一租约对象，业务引用由下方单独释放。
  lease.reset();
  // 免建会话无需计数，其余只在释放最后引用时取得会话号。
  auto session = state->sessionless ? std::nullopt : co_await releaseSharedLeaseReference(state);
  // 最后引用或独立无会话写均走完整关闭请求。
  if (session || state->sessionless) {
    // 由 FUSE 接管需补交的写属性，免会话写没有可交给后台关闭的会话号。
    co_return co_await closeImpl(userInfo,
                                 state->inode,
                                 session,
                                 updateLength,
                                 atime,
                                 mtime,
                                 hint,
                                 timeNeutral,
                                 true,
                                 state->sessionless);
  }
  // A cleanup-only intermediate close needs the raw metadata acknowledgement;
  // do not turn it into an attribute read that can fail on unavailable storage.
  // 中间释放只需确认或上报访问时间时，发不带会话号的 close，避免为取得精确长度探测尾块。
  if (!updateLength && !mtime) {
    // 省去会话号以保留整个组，可同时带上访问时间。
    co_return co_await closeImpl(userInfo, state->inode, std::nullopt, false, atime, {}, {}, false, true);
  }
  // An intermediate release publishes writes while the group's session remains open.
  // 中间句柄有写入需要发布时用同步提交，其他租约继续持有会话。
  co_return co_await sync(userInfo, state->inode, updateLength, atime, mtime, hint, timeNeutral);
}

// 旧创建接口直接返回通用创建任务，由客户端自行完成清零。
CoTryTask<Inode> MetaClientImpl::create(const UserInfo &userInfo,
                                        InodeId parent,
                                        const Path &path,
                                        std::optional<SessionId> sessionId,
                                        Permission perm,
                                        int flags,
                                        std::optional<Layout> layout,
                                        std::optional<InodeId> *possiblyModifiedInode) {
  // 保留调用方指定的布局、会话和可能改动文件编号的输出位置。
  return createImpl(userInfo, parent, path, sessionId, perm, flags, std::move(layout), possiblyModifiedInode);
}

// 组装创建协议，统一处理布局、权限和两种截断交接方式。
CoTryTask<Inode> MetaClientImpl::createImpl(const UserInfo &userInfo,
                                            InodeId parent,
                                            const Path &path,
                                            std::optional<SessionId> sessionId,
                                            Permission perm,
                                            int flags,
                                            std::optional<Layout> layout,
                                            std::optional<InodeId> *possiblyModifiedInode,
                                            OpenResult *deferredOpen,
                                            bool *sessionNeedsPrune,
                                            std::optional<UtcTime> clientTime) {
  // 即使请求只读打开，创建目录项也受只读限制。
  CHECK_READONLY();
  // 先清空上次调用的受影响编号，只有后续清零风险才填写。
  if (possiblyModifiedInode) possiblyModifiedInode->reset();
  // 未指定布局时让服务端选择，无需本地查表。
  if (layout.has_value()) {
    // 在发包前补全并校验需要固定链表版本的布局。
    CO_RETURN_ON_ERROR(co_await updateLayout(*layout));
  }
  // 用调用者身份构造创建请求。
  auto req = CreateReq(userInfo,
                       // 由父编号和名称定位待建目录项。
                       PathAt(parent, path),
                       // 指定会话号时一并携带客户端身份。
                       OPTIONAL_SESSION(sessionId),
                       // 保留独占创建、访问模式和清零等打开语义。
                       flags,
                       // 屏蔽文件类型等非权限位。
                       meta::Permission(perm & ALLPERMS),
                       // 传入已处理的可选布局。
                       layout,
                       // 仅在客户端和配置都允许时请求动态条带。
                       dynStripe_ && config_.dynamic_stripe(),
                       // 携带调用方采集的创建时间。
                       clientTime);
  // 由共用打开逻辑执行创建，按是否提供延后结果决定清零责任。
  co_return co_await openCreate(&IMetaServiceStub::create,
                                req,
                                nullptr,
                                possiblyModifiedInode,
                                true,
                                deferredOpen,
                                sessionNeedsPrune);
}

// 旧打开接口支持按编号或路径打开并直接返回可用属性。
CoTryTask<Inode> MetaClientImpl::open(const UserInfo &userInfo,
                                      InodeId inodeId,
                                      const std::optional<Path> &path,
                                      std::optional<SessionId> sessionId,
                                      int flags,
                                      bool *dataMayHaveChanged) {
  // 写访问或创建、截断、追加意图都要经过只读检查。
  if (flags & (O_WRONLY | O_RDWR | O_CREAT | O_TRUNC | O_APPEND)) {
    // 受限时拒绝可能修改文件的打开。
    CHECK_READONLY();
  }
  // 只读访问不建立写会话，即使调用者提供了会话号。
  if ((flags & O_ACCMODE) == O_RDONLY) sessionId = std::nullopt;
  // 将用户、位置、可选会话和实际条带能力封装为打开请求。
  auto req = OpenReq(userInfo,
                     PathAt(inodeId, path),
                     OPTIONAL_SESSION(sessionId),
                     flags,
                     dynStripe_ && config_.dynamic_stripe());
  // 非延后模式在这里完成必要的清零，并向调用者报告数据风险。
  co_return co_await openCreate(&IMetaServiceStub::open, req, dataMayHaveChanged);
}

// 兼容只记录读写事实的关闭调用方。
CoTryTask<Inode> MetaClientImpl::close(const UserInfo &userInfo,
                                       InodeId inodeId,
                                       std::optional<SessionId> sessionId,
                                       bool read,
                                       bool written) {
  // 读过才采集访问时间，写过才采集修改时间并要求同步长度。
  co_return co_await close(userInfo, inodeId, sessionId, written, OPTIONAL_TIME(read), OPTIONAL_TIME(written));
}

// 按显式时间和长度提示提交传统关闭。
CoTryTask<Inode> MetaClientImpl::close(const UserInfo &userInfo,
                                       InodeId inodeId,
                                       std::optional<SessionId> sessionId,
                                       bool updateLength,
                                       const std::optional<UtcTime> atime,
                                       const std::optional<UtcTime> mtime,
                                       std::optional<VersionedLength> hint,
                                       bool timeNeutral) {
  // 最后一个假值表示调用方不接管重提，后台保留原属性请求。
  co_return co_await closeImpl(userInfo, inodeId, sessionId, updateLength, atime, mtime, hint, timeNeutral, false);
}

// 执行关闭并在可重试失败时划分会话清理和脏属性提交责任。
CoTryTask<Inode> MetaClientImpl::closeImpl(const UserInfo &userInfo,
                                           InodeId inodeId,
                                           std::optional<SessionId> sessionId,
                                           bool updateLength,
                                           std::optional<UtcTime> atime,
                                           std::optional<UtcTime> mtime,
                                           std::optional<VersionedLength> hint,
                                           bool timeNeutral,
                                           bool callerRecommits,
                                           bool sessionlessWrite) {
  // 仅结束会话或上报访问时间时允许在只读状态下继续。
  if (updateLength || mtime.has_value()) {
    // 更新长度或修改时间前执行本地写限制。
    CHECK_READONLY();
  }
  // 封装待关闭的文件、可选远端会话及时间样本。
  auto req = CloseReq(userInfo, inodeId, OPTIONAL_SESSION(sessionId), updateLength, atime, mtime);
  // 声明无会话写，使协议能区分它和缺失写会话的普通请求。
  req.sessionlessWrite = sessionlessWrite;
  // 传递与截断版本配对的长度提示。
  req.lengthHint = hint;
  // 告知服务端是否保留已由显式改时确定的修改时间。
  req.timeNeutral = timeNeutral;
  // Echo the credential before forgetting it: closing the session revokes it,
  // whatever the outcome. Meta does not use it on close yet.
  // 先复制凭据到请求，后续即使清表也可按原请求重发。
  attachExclusiveWrite(inodeId, req.exclusiveWriteToken);
  // 从此不再为该会话自动提供凭据，无需等远端确认。
  if (sessionId) forgetExclusiveWrite(*sessionId);

  // 等待前台重试结束，成功时取出关闭确认中的属性。
  auto result = (co_await retry(&IMetaServiceStub::close, req)).then(EXTRACT(stat));
  // 只有带远端会话且最终错误允许重试时才安排后台关闭。
  if (result.hasError() && req.session.has_value() && ErrorHandling::retryable(result.error())) {
    // 上层负责重提脏属性时，剥离可能与后来同步冲突的写入信息。
    if (callerRecommits && (req.updateLength || req.mtime || req.lengthHint || req.timeNeutral)) {
      // The caller's later sync commits the length and write time; a background close carrying them
      // could apply after that sync or after a utimens, and advance the time once more.
      // 后台关闭仍保留访问时间，长度和写时间留给挂载端后续同步。
      req.updateLength = false;
      // 避免延迟关闭覆盖后续显式修改时间。
      req.mtime.reset();
      // 不再携带可能过期的版本化写入提示。
      req.lengthHint.reset();
      // 去掉依赖更新长度的时间保持标志。
      req.timeNeutral = false;
      // 请求语义已改变，使用新标识区分前台重放记录。
      req.uuid = Uuid::random();
    }
    // 按调整后的请求内容和首次退避构造任务。
    CloseTask task{req, config_.background_closer().retry_first_wait()};
    // 移交给定时表等待扫描，不在此等待后台结果。
    enqueueCloseTask(std::move(task));
  }
  // Close acknowledges metadata/session work. In particular, releasing a session
  // must not depend on storage availability; precise attributes are obtained by stat.
  // 即使已排队也返回前台结果，成功确认不额外依赖存储探测。
  co_return result;
}

// 对结果不明的会话登记延迟清理，避免可能已提交的会话泄漏。
CoTask<void> MetaClientImpl::pruneSession(SessionId session) {
  // 开始清理后不再向新请求附加该会话的凭据。
  forgetExclusiveWrite(session);
  // file session may create on FoundationDB, prune session to avoid file session leak.
  XLOGF(INFO, "MetaClient add prune session task {}", session);
  // 将追加和满批取走放在同一锁内，与周期扫描互斥。
  auto sessions = batchPrune_.lock()->push(session, config_.background_closer().prune_session_batch_count());
  // 满批时由当前调用方负责排队，未满则继续积累。
  if (!sessions.empty()) {
    // 批量请求按客户端身份和会话号定位待标记的记录。
    CloseTask task{PruneSessionReq(clientId_, std::move(sessions)), config_.background_closer().retry_first_wait()};
    // 满批同样从封口后等待清理延迟再发送。
    enqueueCloseTask(std::move(task), config_.background_closer().prune_session_delay());
  }
  // 返回只代表已移交本地批次或队列。
  co_return;
}

// 为后台任务尝试一次关闭，按此次调用结果决定是否再次排队。
CoTryTask<Inode> MetaClientImpl::tryClose(CloseReq req, bool &needRetry) {
  // 排队期间可能进入只读模式，发送前按原请求用户重新判断。
  if ((req.updateLength || req.mtime.has_value()) && readonlyChecker_ && readonlyChecker_(req.user)) {
    XLOGF(INFO, "Downgrade background close {} because MetaClient entered readonly mode", req.inode);
    // 在本次请求副本上取消长度更新。
    req.updateLength = false;
    // 去掉写时间，仍允许提交访问时间和结束会话。
    req.mtime.reset();
    // 不再提供与写入相关的长度提示。
    req.lengthHint.reset();
    // 同步清除依赖长度更新的时间标志。
    req.timeNeutral = false;
    // 降级后的请求使用独立标识，任务中的原始副本不受影响。
    req.uuid = Uuid::random();
  }
  // 用当前路由重新选择文件归属节点。
  auto server = co_await getServerNode(req.inode);
  // 选点错误在设置重试标志前返回，执行池不会据此重排。
  CO_RETURN_ON_ERROR(server);
  // 单次后台尝试独立构造网络选项。
  auto options = net::UserRequestOptions();
  // 用独立时间戳接收此次关闭耗时。
  auto timestamp = serde::Timestamp();
  // 采用当前默认超时，外层任务控制后续退避。
  options.timeout = config_.retry_default().rpc_timeout();
  // 绕过前台重试循环，等待一次代理调用结束。
  auto rsp = co_await ((server->stub)->close(req, options, &timestamp));
  // 直调代理也要吸收成功应答携带的属性版本。
  if (rsp.hasValue()) keepLabeledCopies(rsp->stat, rsp->version);
  // 取出属性或保留关闭错误供执行池检查。
  auto result = std::move(rsp).then(EXTRACT(stat));
  RECORD_TIMESATAMP("close", result, timestamp);
  // 只有 RPC 已返回失败才在此计算重排条件。
  if (result.hasError()) {
    // 无会话可清理或错误不可重试时停止后台尝试。
    needRetry = req.session.has_value() && ErrorHandling::retryable(result.error());
    XLOGF(WARN, "MetaClient failed to close {}, error {}, needRetry {}", req, result.error(), needRetry);
  }
  // 返回本次结果，由外层统一计算下轮等待。
  co_return result;
}

// 向一个 Meta 节点提交整批会话清理标记。
CoTryTask<void> MetaClientImpl::tryPrune(const PruneSessionReq &req, bool &needRetry) {
  // 封口方只应为非空批次建任务。
  assert(!req.sessions.empty());
  // 批次可跨文件，选点不带单个文件的归属提示。
  auto server = co_await getServerNode();
  // 选点失败时 needRetry 仍为假，runCloseTask 不会重新排入这批会话。
  CO_RETURN_ON_ERROR(server);
  // 为本批直接调用建立独立网络参数。
  auto options = net::UserRequestOptions();
  // 保存本次清理 RPC 的时间信息。
  auto timestamp = serde::Timestamp();
  // 以默认单次超时约束本轮清理。
  options.timeout = config_.retry_default().rpc_timeout();
  // 服务端按会话写入清理标记，此处只消费批量应答状态。
  auto result = (co_await (server->stub->pruneSession(req, options, &timestamp))).then(RETURN_VOID);
  RECORD_TIMESATAMP("prune", result, timestamp);
  // 与关闭不同，这里对代理调用的所有错误都要求重排。
  if (result.hasError()) {
    // 将整批重试责任交回执行池。
    needRetry = true;
    XLOGF(WARN, "MetaClient failed to prune session {}, error {}, needRetry {}", req, result.error(), needRetry);
  } else {
    // 成功只确认清理标记已登记，实际会话由服务端 SessionManager 后续扫描处理。
    for (auto session : req.sessions) {
      XLOGF(INFO, "MetaClient prune session {} success.", session);
    }
  }
  // 把本次批量调用状态交给任务调度逻辑。
  co_return result;
}

// 一次提交调用方选中的属主、属组、权限及文件标志。
CoTryTask<Inode> MetaClientImpl::setPermission(const UserInfo &userInfo,
                                               InodeId parent,
                                               const std::optional<Path> &path,
                                               bool followLastSymlink,
                                               std::optional<Uid> uid,
                                               std::optional<Gid> gid,
                                               std::optional<Permission> perm,
                                               std::optional<IFlags> iflags) {
  // 修改访问控制属性前检查本地只读策略。
  CHECK_READONLY();
  // 未提供的可选字段不要求变更，目标按路径和链接选项解析。
  auto req = SetAttrReq::setPermission(userInfo,
                                       PathAt(parent, path),
                                       // 由调用者选择修改链接自身还是末级链接的目标。
                                       followLastSymlink ? AtFlags(AT_SYMLINK_FOLLOW) : AtFlags(AT_SYMLINK_NOFOLLOW),
                                       uid,
                                       gid,
                                       perm,
                                       iflags);
  // 通过统一属性接口取得变更后的文件快照。
  auto inode = (co_await retry(&IMetaServiceStub::setAttr, req)).then(EXTRACT(stat));
  // 属性修改已获确认后仍可能因尾块探测失败而无法交付精确属性。
  if (inode && lazyEofPending(*inode)) CO_RETURN_ON_ERROR(co_await resolveLazyEof(userInfo, *inode));
  // 返回解析后的属性或原属性请求错误。
  co_return inode;
}

// 按编号单独修改索引节点标志。
CoTryTask<Inode> MetaClientImpl::setIFlags(const UserInfo &userInfo, InodeId inode, IFlags iflags) {
  // 文件标志变更同样受本地写限制。
  CHECK_READONLY();
  // 用专用构造函数只填写标志相关的属性字段。
  auto req = SetAttrReq::setIFlags(userInfo, inode, iflags);
  // 返回服务端属性快照，此入口未额外探测尾块。
  co_return (co_await retry(&IMetaServiceStub::setAttr, req)).then(EXTRACT(stat));
}

// 将访问时间和修改时间更新合并到一次属性请求中。
CoTryTask<Inode> MetaClientImpl::utimes(const UserInfo &userInfo,
                                        InodeId inodeId,
                                        const std::optional<Path> &path,
                                        bool followLastSymlink,
                                        std::optional<UtcTime> atime,
                                        std::optional<UtcTime> mtime,
                                        std::optional<UtcTime> clientTime) {
  // 显式改时需要通过用户只读检查。
  CHECK_READONLY();
  // 传递可选时间样本和客户端时间基准，由 Meta 应用更新。
  auto req = SetAttrReq::utimes(userInfo,
                                PathAt(inodeId, path),
                                // 指定改时作用于链接本身还是目标。
                                followLastSymlink ? AtFlags(AT_SYMLINK_FOLLOW) : AtFlags(AT_SYMLINK_NOFOLLOW),
                                atime,
                                mtime,
                                clientTime);
  // 取出服务端应用时间变更后的属性。
  auto inode = (co_await retry(&IMetaServiceStub::setAttr, req)).then(EXTRACT(stat));
  // 若长度仍是锚点，交付属性前还需查询尾块。
  if (inode && lazyEofPending(*inode)) CO_RETURN_ON_ERROR(co_await resolveLazyEof(userInfo, *inode));
  // 返回已补齐长度的快照或属性调用错误。
  co_return inode;
}

// 创建目录，可要求服务端递归补齐缺失层级。
CoTryTask<Inode> MetaClientImpl::mkdirs(const UserInfo &userInfo,
                                        InodeId parent,
                                        const Path &path,
                                        Permission perm,
                                        bool recursive,
                                        std::optional<Layout> layout,
                                        bool blobDir) {
  // 建目录会改变父目录内容，先执行只读检查。
  CHECK_READONLY();
  // 仅显式指定目录布局时才考虑本地补全。
  if (layout.has_value()) {
    // 链表版本无法确定时停止创建。
    CO_RETURN_ON_ERROR(co_await updateLayout(*layout));
  }
  // 截取权限位，并传递递归选项、目录布局与 blob 目录标志。
  auto req = MkdirsReq(userInfo, PathAt(parent, path), meta::Permission(perm & ALLPERMS), recursive, layout, blobDir);
  // 返回目标目录的属性，供调用方建立目录项。
  co_return (co_await retry(&IMetaServiceStub::mkdirs, req)).then(EXTRACT(stat));
}

// 创建保存目标路径文本的符号链接。
CoTryTask<Inode> MetaClientImpl::symlink(const UserInfo &userInfo,
                                         InodeId parent,
                                         const Path &path,
                                         const Path &target) {
  // 在创建链接目录项前拒绝只读用户。
  CHECK_READONLY();
  // 分开传递新链接的位置与链接内容，客户端不解析目标路径。
  auto req = SymlinkReq(userInfo, PathAt(parent, path), target);
  // 取回新链接本身的属性。
  co_return (co_await retry(&IMetaServiceStub::symlink, req)).then(EXTRACT(stat));
}

// 为指定种类的特殊文件创建节点。
CoTryTask<Inode> MetaClientImpl::mknod(const UserInfo &userInfo,
                                       InodeId parent,
                                       const Path &path,
                                       Permission perm,
                                       Special::Kind kind) {
  // 特殊文件同样会新增目录项，须允许写入。
  CHECK_READONLY();
  // 将权限位与节点种类分别编码，避免把类型位当作权限。
  auto req = MknodReq(userInfo, PathAt(parent, path), Permission(perm & ALLPERMS), kind);
  // 将新节点属性交还创建者。
  co_return (co_await retry(&IMetaServiceStub::mknod, req)).then(EXTRACT(stat));
}

// 为不同删除入口统一执行递归目标核对和远端删除。
CoTryTask<void> MetaClientImpl::removeImpl(RemoveReq &req) {
  // 只有递归删除才在发包前额外确认目标身份。
  if (req.recursive) {
    // 不跟随末级链接，以当前名字实际指向的目录项为准。
    auto res = co_await stat(req.user, req.path.parent, req.path.path, false);
    // 无法读出目标时不继续删除。
    CO_RETURN_ON_ERROR(res);
    // 绑定查到的编号，服务端发现名字已经改指时会返回未找到。
    req.inodeId = res->id;
  }
  // 提交删除并只向调用方返回状态，具体类型检查由请求字段决定。
  co_return (co_await retry(&IMetaServiceStub::remove, req)).then(RETURN_VOID);
}

// 发起不区分文件和目录的通用删除。
CoTryTask<void> MetaClientImpl::remove(const UserInfo &userInfo,
                                       InodeId parent,
                                       const std::optional<Path> &path,
                                       bool recursive) {
  // 删除命名空间中的对象前检查用户只读限制。
  CHECK_READONLY();
  // 保留递归选择，最后一个假值关闭类型检查。
  auto req = RemoveReq(userInfo, PathAt(parent, path), AtFlags(0), recursive, false);
  // 递归模式由共用入口先取得目标编号。
  co_return co_await removeImpl(req);
}

// 按非目录项语义解除一个名字。
CoTryTask<void> MetaClientImpl::unlink(const UserInfo &userInfo, InodeId parent, const Path &path) {
  // 解除链接也属于元数据写操作。
  CHECK_READONLY();
  // 不设置删目录位，关闭递归并开启类型检查。
  auto req = RemoveReq(userInfo, PathAt(parent, path), AtFlags(0), false, true);
  // 直接提交非递归请求，目标为目录时由服务端拒绝。
  co_return co_await removeImpl(req);
}

// 发起带目录类型要求的删除请求。
CoTryTask<void> MetaClientImpl::rmdir(const UserInfo &userInfo,
                                      InodeId parent,
                                      const std::optional<Path> &path,
                                      bool recursive) {
  // 移除目录前检查用户写入限制。
  CHECK_READONLY();
  // 配合类型检查设置删目录位，递归参数独立传递。
  auto req = RemoveReq(userInfo, PathAt(parent, path), AtFlags(AT_REMOVEDIR), recursive, true);
  // 递归时同样防止误删被替换的同名对象。
  co_return co_await removeImpl(req);
}

// 移动或重命名目录项，尽量从同一次操作取得结果属性。
CoTryTask<Inode> MetaClientImpl::rename(const UserInfo &userInfo,
                                        InodeId srcParent,
                                        const Path &src,
                                        InodeId dstParent,
                                        const Path &dst,
                                        bool moveToTrash,
                                        uint8_t flags) {
  // 源和目标目录项都可能变化，先拒绝只读请求。
  CHECK_READONLY();
  // 分别保留两个路径的解析起点，以及是否按回收站语义处理。
  auto req = RenameReq(userInfo, PathAt(srcParent, src), PathAt(dstParent, dst), moveToTrash);
  // 未指定附加标志时保留协议默认值。
  if (flags) {
    // 透传调用者要求的重命名约束。
    req.flags = flags;
  }
  // 移入回收站时要防止预查与执行之间源名字被替换。
  if (moveToTrash) {
    // 查询源目录项自身，避免将链接目标当成待移动对象。
    auto res = co_await stat(req.user, srcParent, src, false);
    // 源属性查询失败时不再提交重命名。
    CO_RETURN_ON_ERROR(res);
    // 要求服务端在执行前校验源编号仍匹配。
    req.inodeId = res->id;
  }
  // 以同一对源和目标位置执行远端重命名。
  auto result = co_await retry(&IMetaServiceStub::rename, req);
  // 重命名本身失败时不能通过读取目标推断成功。
  CO_RETURN_ON_ERROR(result);
  // 新版应答可直接提供移动对象的属性。
  if (result->stat.has_value()) {
    // 直接返回随重命名取得的属性，避免再次按名称查找。
    co_return std::move(*result->stat);
  }
  // NOTE: for compatibility, this maybe not atomic
  XLOGF(WARN, "rename doesn't return inode, server maybe not updated, stat dst after rename!");
  // 旧服务成功后另查目标自身，期间并发替换或删除会影响返回值。
  co_return co_await stat(userInfo, dstParent, dst, false /* don't follow symlink */);
}

// 读取一页目录项，按需补齐随页返回的文件长度。
CoTryTask<ListRsp> MetaClientImpl::list(const UserInfo &userInfo,
                                        InodeId inodeId,
                                        const std::optional<Path> &path,
                                        std::string_view prev,
                                        int32_t limit,
                                        bool needStatus) {
  // 复制借用的翻页游标，并传递页大小和是否需要属性。
  auto req = ListReq(userInfo, PathAt(inodeId, path), std::string(prev), limit, needStatus);
  // 交给服务端按目录和游标查询，非正限制由服务端取默认值。
  auto rsp = co_await retry(&IMetaServiceStub::list, req);
  // 列目录失败时没有可供补齐的属性数组。
  CO_RETURN_ON_ERROR(rsp);
  // 保存页内待探测对象的地址，保留原目录项顺序。
  std::vector<Inode *> lazy;
  // 只检查应答实际附带的属性，未要求属性时可为空。
  for (auto &inode : rsp->inodes) {
    // 将有非零延迟锚点的文件加入探测列表。
    if (lazyEofPending(inode)) lazy.push_back(&inode);
  }
  // 没有延迟长度时直接交付目录页。
  if (!lazy.empty()) {
    // No per-entry error channel: an unverified length must not be returned.
    // 页内没有独立错误槽，任一尾块查询出错都使本页失败。
    for (auto &resolved : co_await resolveLazyEof(userInfo, lazy)) CO_RETURN_ON_ERROR(resolved);
  }
  // 连同目录项、属性和翻页信息返回完整应答。
  co_return rsp;
}

// 按编号或路径请求设置布局属性。
CoTryTask<Inode> MetaClientImpl::setLayout(const UserInfo &userInfo,
                                           InodeId inodeId,
                                           const std::optional<Path> &path,
                                           Layout layout) {
  // 改变布局前执行只读检查。
  CHECK_READONLY();
  // 直接传入调用方提供的布局，此入口没有创建时的补版本步骤。
  auto req = SetAttrReq::setLayout(userInfo, PathAt(inodeId, path), AtFlags(), layout);
  // 通过属性变更方法取回服务端确认的快照。
  co_return (co_await retry(&IMetaServiceStub::setAttr, req)).then(EXTRACT(stat));
}

// 文件级存储操作先拒绝非文件，再检查布局能否据以定位块。
#define CHECK_FILE(inode)                                                                                            \
  do {                                                                                                               \
    if (!inode.isFile()) {                                                                                           \
      co_return makeError(MetaCode::kNotFile, "Not file");                                                           \
    }                                                                                                                \
    if (auto valid = inode.asFile().layout.valid(false); valid.hasError()) {                                         \
      XLOGF(CRITICAL, "File {} has a invalid layout {}, error {}!", inode.id, inode.asFile().layout, valid.error()); \
      CO_RETURN_ERROR(valid);                                                                                        \
    }                                                                                                                \
  } while (0)

// 持有管理路由及其原始快照，缺少任一层时直接返回路由未就绪。
#define GET_RAW_ROUTING_INFO()                                  \
  auto routingInfo = mgmtd_->getRoutingInfo();                  \
  if (!routingInfo || !routingInfo->raw()) {                    \
    XLOGF(ERR, "RoutingInfo not ready");                        \
    co_return makeError(MgmtdClientCode::kRoutingInfoNotReady); \
  }                                                             \
  auto rawRoutingInfo = routingInfo->raw()

// 从存储链查询实际文件末尾，供调用者核对元数据长度。
CoTryTask<uint64_t> MetaClientImpl::queryLength(const UserInfo &userInfo, const Inode &inode) {
  // 未接入存储的客户端无法执行跨链查询。
  if (!storage_) {
    // 以不支持表示此实例缺少查询能力。
    co_return makeError(StatusCode::kNotSupported, "storage client is not set");
  }
  // 确保能从普通文件布局计算块号和条带。
  CHECK_FILE(inode);
  // 取得用于把链引用解析成链号的路由。
  GET_RAW_ROUTING_INFO();
  // 用当前用户和给定文件快照构造存储查询。
  FileOperation fop(*storage_, *rawRoutingInfo, userInfo, inode, recorder);
  // As truncate: query past dynStripe unless this client honors it.
  // 不统计总块数，仅在双方开关允许时按动态条带缩小查询范围。
  auto result = co_await fop.queryChunks(false, dynStripe_ && config_.dynamic_stripe());
  // 任一链查询失败都不能把其他链的最大长度当作完整结果。
  CO_RETURN_ON_ERROR(result);
  // 返回各链末尾位置中的最大逻辑字节长度。
  co_return result->length;
}

// 先修改存储块，再以带截断版本的同步请求向 Meta 发布结果。
CoTryTask<Inode> MetaClientImpl::truncateImpl(const UserInfo &userInfo,
                                              const Inode &inode,
                                              const size_t targetLength,
                                              bool *dataMayHaveChanged,
                                              std::optional<Uuid> exclusiveWriteToken,
                                              std::optional<UtcTime> mtime) {
  // 直接由打开路径进入时也要确认当前用户仍可写。
  CHECK_READONLY();
  // 在任何存储操作前初始化可能改动数据的输出标志。
  if (dataMayHaveChanged) *dataMayHaveChanged = false;
  // 取当前请求上下文，供多轮删除之间检查取消。
  auto reqInfo = RequestInfo::get();
  // 客户端负责实际截断，因此必须有存储客户端。
  if (!storage_) {
    XLOGF(DFATAL, "Storage client is not set!!!");
    // 依赖缺失时不能继续发送元数据同步。
    co_return makeError(MetaCode::kFoundBug, "Storage client is not set");
  }

  // 校验文件类型与布局，防止按无效块大小计算删除范围。
  CHECK_FILE(inode);
  // 用同一份原始路由定位各轮删除和最后一块。
  GET_RAW_ROUTING_INFO();
  // 文件操作借用该快照和调用用户直至存储阶段结束。
  FileOperation fop(*storage_, *rawRoutingInfo, userInfo, inode, recorder);

  // remove chunks
  // 从零开始统计尝试过的删除轮数。
  size_t iter = 0;
  // 提前取消或部分失败也会记录已执行轮数。
  SCOPE_EXIT { truncateIters.addSample(iter); };
  // 即使目标不小于快照长度也进入删除循环，存储上可能还有未上报的写入。
  bool more = true;
  // 跨轮累计各链成功应答的删除块数。
  uint64_t removed = 0;
  // 只要任一链报告范围内还有块就继续下一轮。
  while (more) {
    // 每轮开始前响应取消，先前轮次的删除不会自动撤销。
    if (reqInfo && reqInfo->canceled()) {
      XLOGF(WARN, "Request canceled by {}, stop truncate", reqInfo->describe());
      // 退出时保留可能已改动数据的标志供 FUSE 收尾。
      co_return makeError(MetaCode::kRequestCanceled, "request canceled, stop truncate");
    }

    // 计入即将发出的这一轮，下面的轮数限制目前未启用。
    iter++;
    // todo: it's better to set limit based on chunk cnt
    // if (config_.remove_chunks_max_iters() != 0 && iter > config_.remove_chunks_max_iters()) {
    //   auto msg = fmt::format("truncate {} to {}, current iter {} > max {}, removed {}",
    //                          inode.id,
    //                          targetLength,
    //                          iter,
    //                          config_.remove_chunks_max_iters(),
    //                          more);
    //   XLOG(ERR, msg);
    //   co_return makeError(MetaCode::kMoreChunksToRemove, msg);
    // }

    // A batch can partly succeed before returning even a deterministic error.
    // Keep this flag set through all later iterations and metadata operations.
    // 部分链可能已删除成功，因此调用前就置位，即便随后定位链失败、尚未发包也不清零。
    if (dataMayHaveChanged) *dataMayHaveChanged = true;
    // 从目标长度向上取整后的首个多余块开始，按布局向各链提交范围删除。
    auto remove = co_await fop.removeChunks(targetLength,
                                            // 每个条带槽的删除操作各自使用这个块数上限。
                                            config_.remove_chunks_batch_size(),
                                            // 仅在调用方支持且开关开启时按动态条带限制链范围。
                                            dynStripe_ && config_.dynamic_stripe(),
                                            // 存储删除使用默认重试选项。
                                            {});
    // 发生部分失败时停止推进，不提交截断完成提示。
    CO_RETURN_ON_ERROR(remove);
    // 累加本轮所有链返回的已删除数量。
    removed += remove->first;
    // 由各链剩余标志的汇总结果决定是否继续。
    more = remove->second;
    XLOGF(INFO, "truncate {} to {}, removed {}, more {}", inode.id, targetLength, removed, more);
    // 仍有剩余却未删除任何块意味着循环无法取得进展。
    if (remove->first == 0 && more) {
      auto msg =
          fmt::format("truncate {} to {}, removed 0 chunk in this iter, but has more to remove, total removed {}",
                      inode.id,
                      targetLength,
                      removed);
      XLOG(CRITICAL, msg);
      // 终止无进展的删除循环，避免无限重复同一范围。
      co_return makeError(MetaCode::kFoundBug, msg);
    }
  }

  // 根据目标末尾的字节偏移计算需要覆盖的条带范围。
  auto stripe = inode.asFile().layout.stripeForEndOffset(targetLength);
  // 零动态条带表示按完整布局操作，只有非零且不足时才扩展。
  if (inode.asFile().dynStripe && inode.asFile().dynStripe < stripe) {
    // 在调整新尾块前让 Meta 先扩大可使用范围，失败则不再继续。
    CO_RETURN_ON_ERROR(co_await extendStripe(userInfo, inode.id, stripe));
  }

  // truncate last chunk
  // 调整保留的最后一个块到目标块内长度，目标为零时无需尾块操作。
  CO_RETURN_ON_ERROR(co_await fop.truncateChunk(targetLength));

  // issue a sync request
  // 标为已截断并要求更新长度，同时传入可选修改时间。
  auto req = SyncReq(userInfo, inode.id, true, std::nullopt, mtime, true /* truncated */);
  // 目标字节数配对操作前观察到的截断版本，供 Meta 识别过期结果。
  req.truncateHint = VersionedLength{targetLength, inode.asFile().truncateVer};
  // 优先使用调用方传来的打开凭据或全零独写声明。
  req.exclusiveWriteToken = exclusiveWriteToken;
  // Holding the open's credential, the caller has no write in flight on this inode
  // and no other writer opened since, so Meta trusts the target without a query.
  // 自动补入的凭据也可用于非零目标，Meta 还要核对唯一写者、截断版本和同批写入范围。
  attachExclusiveWrite(req.inode, req.exclusiveWriteToken);
  // 用同步专用重试配置提交，失败时先前存储修改仍可能可见。
  co_return (co_await retry(&IMetaServiceStub::sync, req, config_.retry_sync().resolve(config_.retry_default())))
      // 仅把同步确认后的属性交给调用者更新本地快照。
      .then(EXTRACT(stat));
}

// 未提供文件快照时先按编号查询布局和截断版本。
CoTryTask<Inode> MetaClientImpl::truncate(const UserInfo &userInfo,
                                          InodeId inodeId,
                                          uint64_t length,
                                          bool *dataMayHaveChanged,
                                          std::optional<UtcTime> mtime,
                                          std::optional<Uuid> exclusiveWriteToken) {
  // 只读用户在属性查询前即被拒绝。
  CHECK_READONLY();
  // 让校验或查询失败的调用方知道尚未开始改块。
  if (dataMayHaveChanged) *dataMayHaveChanged = false;
  // 在读取属性前拒绝非零显式凭据与非零长度的组合。
  CO_RETURN_ON_ERROR(checkExplicitToken(exclusiveWriteToken, length));
  // 以跟随末级链接的语义按编号获取当前文件属性。
  auto inode = co_await stat(userInfo, inodeId, std::nullopt, true);
  // 无法取得属性时不能安全推断块范围。
  CO_RETURN_ON_ERROR(inode);
  // 将查询快照保持到整个截断协程结束。
  co_return co_await truncateImpl(userInfo, *inode, length, dataMayHaveChanged, exclusiveWriteToken, mtime);
}

// 从读写布尔值派生一次普通属性同步。
CoTryTask<Inode> MetaClientImpl::sync(const UserInfo &userInfo,
                                      InodeId inode,
                                      bool readded,
                                      bool written,
                                      std::optional<VersionedLength> hint) {
  // 写过才要求更新长度，读写时间分别按对应事实采样。
  co_return co_await sync(userInfo, inode, written, OPTIONAL_TIME(readded), OPTIONAL_TIME(written), hint);
}

// 将显式时间和长度选项转换为统一同步标志。
CoTryTask<Inode> MetaClientImpl::sync(const UserInfo &userInfo,
                                      InodeId inode,
                                      bool updateLength,
                                      const std::optional<UtcTime> atime,
                                      const std::optional<UtcTime> mtime,
                                      std::optional<VersionedLength> hint,
                                      bool timeNeutral) {
  // 独立表达是否需要重新确定文件长度。
  auto flags = updateLength ? SyncFlags::kUpdateLength : SyncFlags::kNone;
  // 请求保留由显式改时操作已经确定的修改时间。
  if (timeNeutral) flags |= SyncFlags::kTimeNeutral;
  // 复用完整同步逻辑，旧接口仅取应答中的属性。
  co_return (co_await sync(userInfo, inode, flags, atime, mtime, hint)).then(EXTRACT(stat));
}

// 按协议组合提交长度、时间和数据同步策略。
CoTryTask<SyncRsp> MetaClientImpl::sync(const UserInfo &userInfo,
                                        InodeId inode,
                                        SyncFlags flags,
                                        std::optional<UtcTime> atime,
                                        std::optional<UtcTime> mtime,
                                        std::optional<VersionedLength> hint) {
  // 拒绝无法编码到当前同步协议的标志位。
  if (!!(flags & ~SyncFlags::kAll)) co_return makeError(StatusCode::kInvalidArg, "unknown sync flag");
  // 改写长度或修改时间受写限制，仅上报访问时间不触发此检查。
  if (!!(flags & SyncFlags::kUpdateLength) || mtime) {
    // 用户受限时在请求发送前返回只读错误。
    CHECK_READONLY();
  }
  // 构造非截断同步请求，携带写入长度提示和两个可选时间。
  auto req = SyncReq(userInfo, inode, !!(flags & SyncFlags::kUpdateLength), atime, mtime, false, hint);
  // 保留修改时间的标志要求更新长度且不附加修改时间。
  req.timeNeutral = !!(flags & SyncFlags::kTimeNeutral);
  // 数据同步必须同时请求更新长度，否则 SyncReq::valid 会在选点前拒绝。
  req.dataSync = !!(flags & SyncFlags::kDataOnly);
  // 允许数据同步保留尾块锚点，实际是否采用由 Meta 决定。
  req.allowLazyEof = !!(flags & SyncFlags::kAllowLazyEof);
  // Meta uses the credential only for truncates so far, and ignores it here at no
  // cost. Echoing it on every sync lets a later use be a server-only change.
  // 开关允许时为该文件补入现有写凭据。
  attachExclusiveWrite(req.inode, req.exclusiveWriteToken);
  // 以当前默认值和同步覆盖项合并出的配置执行重试。
  auto result = co_await retry(&IMetaServiceStub::sync, req, config_.retry_sync().resolve(config_.retry_default()));
  // DataOnly returns a write acknowledgement. Ordinary sync exposes precise
  // attributes; any remaining lazy result has no write-time/session side effects.
  // 普通同步需交付准确属性，数据确认则可保留延迟长度。
  if (result && !req.dataSync && lazyEofPending(result->stat)) {
    // 在成功的元数据应答上补齐长度，探测错误仍对调用者可见。
    CO_RETURN_ON_ERROR(co_await resolveLazyEof(userInfo, result->stat));
  }
  // 返回完整同步应答或前台失败状态。
  co_return result;
}

// 为现有对象添加另一个目录项，并返回链接后的属性。
CoTryTask<Inode> MetaClientImpl::hardLink(const UserInfo &userInfo,
                                          InodeId oldParent,
                                          const std::optional<Path> &oldPath,
                                          InodeId newParent,
                                          const Path &newPath,
                                          bool followLastSymlink) {
  // 新增目录项会改变命名空间，先执行只读检查。
  CHECK_READONLY();
  // 分别编码已有对象位置与新链接位置。
  auto req = HardLinkReq(userInfo,
                         // 源路径为空时直接使用已有对象编号。
                         PathAt(oldParent, oldPath),
                         // 新链接必须给出目标父目录下的路径。
                         PathAt(newParent, newPath),
                         // 控制源路径末级符号链接是否解引用。
                         followLastSymlink ? AtFlags(AT_SYMLINK_FOLLOW) : AtFlags(AT_SYMLINK_NOFOLLOW));
  // 从硬链接应答取得共享对象的属性。
  auto inode = (co_await retry(&IMetaServiceStub::hardLink, req)).then(EXTRACT(stat));
  // 链接已建立后若还需精确长度，另查尾块并传播失败。
  if (inode && lazyEofPending(*inode)) CO_RETURN_ON_ERROR(co_await resolveLazyEof(userInfo, *inode));
  // 交付链接后的属性或原请求错误。
  co_return inode;
}

// 请求扩大指定文件的动态条带范围。
CoTryTask<Inode> MetaClientImpl::extendStripe(const UserInfo &userInfo, InodeId inodeId, uint32_t stripe) {
  // 条带扩展需要写权限，热切换只读后也可阻止该步骤。
  CHECK_READONLY();
  // 将目标条带范围编码为专用属性变更。
  auto req = SetAttrReq::extendStripe(userInfo, inodeId, stripe);
  // 成功后提供更新过的属性，截断路径据此确认可继续。
  co_return (co_await retry(&IMetaServiceStub::setAttr, req)).then(EXTRACT(stat));
}

CoTryTask<Void> MetaClientImpl::testRpc() {
  co_return (co_await retry(&IMetaServiceStub::testRpc, TestRpcReq{{}, PathAt("/test-rpc/path/dir1/dir2/file/file3")}))
      .then(RETURN_VOID);
}

// 将目录锁操作交给 Meta 执行，锁状态由服务端维护。
CoTryTask<void> MetaClientImpl::lockDirectory(const UserInfo &userInfo,
                                              InodeId inode,
                                              LockDirectoryReq::LockAction action) {
  // 修改目录锁状态前检查客户端写限制。
  CHECK_READONLY();
  // 发送目标目录和动作，调用方只需要操作状态。
  co_return (co_await retry(&IMetaServiceStub::lockDirectory, LockDirectoryReq{userInfo, inode, action}))
      .then(RETURN_VOID);
}

// 供复制任务在搬运数据前登记迁移目标。
CoTryTask<void> MetaClientImpl::startMigration(const UserInfo &userInfo, InodeId inode, Layout layout) {
  // 只读客户端不能开启布局迁移。
  CHECK_READONLY();
  // 应答只含状态，CopyTask 即使收到错误也会再查 inode，按副布局状态判断能否续拷。
  co_return (co_await retry(&IMetaServiceStub::startMigration, StartMigrationReq{userInfo, inode, layout}))
      .then(RETURN_VOID);
}

// 复制任务完成后请求将迁移布局切换为主布局。
CoTryTask<void> MetaClientImpl::completeMigration(const UserInfo &userInfo, InodeId inode) {
  // 布局切换也要经过用户级只读检查。
  CHECK_READONLY();
  // 服务端按文件编号核验迁移状态并将原主布局标为待清理。
  co_return (co_await retry(&IMetaServiceStub::completeMigration, CompleteMigrationReq{userInfo, inode}))
      .then(RETURN_VOID);
}

// 供迁移清理任务移除已失效的次布局记录。
CoTryTask<void> MetaClientImpl::removeSecondLayout(const UserInfo &userInfo, InodeId inode) {
  // 清除持久化布局信息需要允许元数据写入。
  CHECK_READONLY();
  // 此调用只请求清除旧布局属性，块清理由迁移流程另行负责。
  co_return (co_await retry(&IMetaServiceStub::removeSecondLayout, RemoveSecondLayoutReq{userInfo, inode}))
      .then(RETURN_VOID);
}

// 设置或撤销文件的物理大小属性。
CoTryTask<void> MetaClientImpl::setPhysicalSize(const UserInfo &userInfo,
                                                InodeId inode,
                                                std::optional<uint64_t> physicalSize) {
  // 变更物理大小记录前执行只读判断。
  CHECK_READONLY();
  // 可选值区分赋值和清除，调用方仅消费属性更新状态。
  co_return (co_await retry(&IMetaServiceStub::setAttr, SetAttrReq::setPhysicalSize(userInfo, inode, physicalSize)))
      .then(RETURN_VOID);
}

// 将已有采样时刻用于全部读会话批次。
CoTryTask<void> MetaClientImpl::reportReadSessions(std::vector<InodeId> inodes, UtcTime observedAt) {
  // 按值捕获观察时间，后续分批不重新取时。
  co_return co_await reportReadSessions(std::move(inodes), [observedAt](auto &) { return observedAt; });
}

// 对读会话快照逐批重新采样，并在部分上报失败后尽量继续。
CoTryTask<void> MetaClientImpl::reportReadSessions(std::vector<InodeId> inodes, ReadSessionSampler sampler) {
  // 先检查完整输入，含虚拟编号等越界项时避免发送任何批次。
  CO_RETURN_ON_ERROR(ReportReadSessionsReq::validInodes(inodes));
  // 缺少回调就无法确定观察时刻，直接返回参数错误。
  if (!sampler) co_return makeError(StatusCode::kInvalidArg, "missing read-session sampler");
  // 只在每批开始前检查取消，最后一批重试期间收到取消也会按实际调用结果收尾。
  const auto cancellation = co_await folly::coro::co_current_cancellation_token;
  // 记录第一个 RPC 失败，后续批次仍可上报。
  std::optional<Status> firstError;
  // 按原始快照的偏移推进，采样过滤不会改变下一批起点。
  for (size_t offset = 0; offset < inodes.size();) {
    // 取消优先于先前暂存的批次错误，尚未采样的编号不再发送。
    if (cancellation.isCancellationRequested()) co_return makeError(MetaCode::kRequestCanceled);
    // 按当前配置和剩余数量截取本批长度。
    const auto count = std::min<size_t>(config_.read_session_report_batch_size(), inodes.size() - offset);
    // 每批独立持有编号列表和采样时间。
    ReportReadSessionsReq req;
    // 复制当前区间，使回调可以移除不再打开的编号。
    req.inodes.assign(inodes.begin() + offset, inodes.begin() + offset + count);
    // 按过滤前的长度推进，避免重复采样已检查的文件。
    offset += count;
    // FUSE 在此复查活跃句柄，返回本批实际观察时刻。
    req.observedAt = sampler(req.inodes);
    // 全部已关闭时无需向 Meta 发空请求。
    if (req.inodes.empty()) continue;
    // 回调可修改列表，因此要重新验证最终发送的编号。
    CO_RETURN_ON_ERROR(req.valid());
    // Drain the bounded retry before releasing ClientContext's referenced waiter.
    // Keep the original sample time: these files may have closed since collection.
    // 屏蔽外层取消直到当前重试完成，避免提前释放网络等待对象。
    auto result = co_await co_withCancellation(CancellationToken{},
                                               // 同批重试复用同一份观察结果，不延长已关闭文件的观察时间。
                                               retry(&IMetaServiceStub::reportReadSessions,
                                                     req,
                                                     // 合并本批专用的较短重试预算。
                                                     config_.retry_read_sessions().resolve(config_.retry_default())));
    // 仅保留最早的调用失败，不中断其他批次。
    if (!result && !firstError) firstError = std::move(result.error());
  }
  // 完成全部批次后报告首个错误，先前成功的批次仍有效。
  if (firstError) co_return makeError(std::move(*firstError));
  // 所有实际发送的批次均成功或没有需要上报的文件。
  co_return Void{};
}

// 按数量拆分访问时间上报，单批失败不阻塞后续批次。
CoTryTask<Void> MetaClientImpl::batchUpdateAtime(const UserInfo &userInfo, std::vector<InodeId> inodes) {
  // 本轮固定每个请求最多携带的编号数。
  auto maxBatchSize = config_.max_atime_batch_size();

  // Any server can accept a batch. It groups inodes by owner, handles local
  // updates and forwards the rest to the corresponding servers.
  // 从待发数组头开始按批推进，允许末批不足上限。
  for (size_t i = 0; i < inodes.size(); i += maxBatchSize) {
    // 将右开区间末端限制在实际数组范围内。
    auto end = std::min(i + maxBatchSize, inodes.size());
    // 为本次 RPC 复制连续的一段编号。
    std::vector<InodeId> batch(inodes.begin() + i, inodes.begin() + end);
    // 将本批交给携带调用用户的访问时间请求。
    auto req = BatchUpdateAtimeReq(userInfo, std::move(batch));
    // 等待当前批次重试结束，服务端可按归属转发并交给跟踪器。
    auto rsp = co_await retry(&IMetaServiceStub::batchUpdateAtime, req);
    // 批次失败只记录，不把已取走的编号放回缓冲。
    if (!rsp) {
      XLOGF(WARN, "batchUpdateAtime failed: {}", rsp.error());
    }
  }

  // 即使个别批次失败也返回成功，外层无法据此确认逐项更新。
  co_return Void{};
}

// 将当前 UTC 时间换算成访问时间去重的时间段编号。
int64_t MetaClientImpl::atimeGetBucketId() const {
  // 取实际日期时间，桶边界会随系统校时改变。
  auto now = UtcClock::now();
  // 按纪元起算的完整秒数划分窗口。
  auto secs = std::chrono::duration_cast<std::chrono::seconds>(now.time_since_epoch()).count();
  // 配置时长也截到整数秒，不足一秒按零处理。
  auto interval = std::chrono::duration_cast<std::chrono::seconds>(config_.atime_collector().dedup_interval()).count();
  // 非正间隔固定使用零号桶，不会随时间推进而自动轮换。
  return interval > 0 ? secs / interval : 0;
}

// 为当前时间段取得去重桶，缺失时串行完成轮换。
MetaClientImpl::AtimeDedupBucket &MetaClientImpl::atimeGetCurrentBucket(int64_t curBucketId) {
  // 先遍历两个槽位，命中时无需取得轮换锁。
  for (auto &b : atimeDedupBuckets_) {
    // 以获取语义观察已发布的桶号和轮换前的初始化。
    if (b.bucketId.load(std::memory_order_acquire) == curBucketId) return b;
  }
  // 只让一个轮换者决定复用哪个槽，分片集合另有独立互斥锁。
  std::lock_guard lock(atimeDedupRotateMtx_);
  // 等锁期间其他线程可能已经建好目标桶，必须重新查找。
  for (auto &b : atimeDedupBuckets_) {
    // 已有当前桶就直接复用，避免再次清空其中的记录。
    if (b.bucketId.load(std::memory_order_acquire) == curBucketId) return b;
  }
  // 计算应保留的前一个时间段编号。
  auto prevId = curBucketId - 1;
  // 优先复用第一槽，若它仍是前一桶则改用第二槽。
  auto &victim = (atimeDedupBuckets_[0].bucketId.load(std::memory_order_relaxed) != prevId) ? atimeDedupBuckets_[0]
                                                                                            : atimeDedupBuckets_[1];
  // 在发布新编号前逐片清除旧编号集合并重置计数。
  victim.clear();
  // 以释放语义发布可复用的新时间段。
  victim.bucketId.store(curBucketId, std::memory_order_release);
  // 返回固定数组中的槽位引用，后续插入按编号加分片锁。
  return victim;
}

// 判断本次读取是否可由近期已取出的访问记录覆盖。
bool MetaClientImpl::atimeIsDedupRecent(InodeId id) {
  // 去重下界取上一时间段，覆盖跨桶边界的连续读取。
  auto minBucketId = atimeGetBucketId() - 1;
  // 检查两个槽，不能假定当前桶总在某一固定位置。
  for (auto &b : atimeDedupBuckets_) {
    // 先按桶号排除过期数据，再在对应分片锁内查找编号。
    if (b.bucketId.load(std::memory_order_acquire) >= minBucketId && b.contains(id)) return true;
  }
  // 没有近期记录时仍需尝试进入待发缓冲。
  return false;
}

// 在发包前为一批待上报编号建立近期去重记录。
void MetaClientImpl::atimeMarkDeduped(const std::vector<InodeId> &ids) {
  // 整批按取出时的同一个时间段登记。
  auto curBucketId = atimeGetBucketId();
  // 必要时先轮换并清理过期桶。
  auto &bucket = atimeGetCurrentBucket(curBucketId);
  // 读取本轮去重桶的容量限制。
  auto maxEntries = config_.atime_collector().max_dedup_entries();
  // 逐项登记实际取出的文件编号。
  for (auto id : ids) {
    // 重复或满桶时忽略插入失败，本批仍会照常发送。
    bucket.insert(id, maxEntries);
  }
}

// 供 FUSE 读路径快速登记访问，返回值决定是否撤回本地上报标记。
bool MetaClientImpl::reportAtime(InodeId id) {
  // 收集关闭时不接收新的访问记录。
  if (!config_.atime_collector().enable()) return false;
  // 统计开关开启后到达的所有上报，包括随后被去重的项。
  atimeReceived.addSample(1);
  // 近期已登记的文件不再占用待发容量。
  if (atimeIsDedupRecent(id)) {
    atimeDedupFiltered.addSample(1);
    // 告知读路径已覆盖本次访问，无需撤回标记。
    return true;
  }
  // 以整数除法平分总容量，热点分片不能借用其他分片的空位。
  auto maxPerShard = config_.atime_collector().max_buffer_entries() / kAtimeShards;
  // 在同一分片锁下完成查重、容量检查和写入，与刷新取走互斥。
  return atimeBuffer_.withLock(
      [&](folly::F14FastSet<InodeId> &set) {
        // Already queued is accepted even if this shard has reached its limit.
        // 已排队编号无需新增容量，即使已满也算接收成功。
        if (set.contains(id)) return true;
        // 只有新编号才受当前分片容量限制。
        if (set.size() >= maxPerShard) {
          atimeBufferDropped.addSample(1);
          // 让调用方撤回本次上报标记，后续读取仍可尝试。
          return false;
        }
        // 将新编号留给周期刷新协程。
        set.insert(id);
        // 成功仅表示本地已收下，尚未收到服务端确认。
        return true;
      },
      // 同一文件始终按编号分配到同一分片。
      id);
}

// 定时检查待发访问记录，在满足数量或延迟条件时集中发送。
CoTask<void> MetaClientImpl::flushAtime() {
  // 运行时关闭只跳过本轮，停机时另行处理残留。
  if (!config_.atime_collector().enable()) co_return;

  // 从零累计各分片的待发数量。
  size_t count = 0;
  // 逐片加锁计数，读线程仍可向已统计过的分片添加记录。
  atimeBuffer_.iterate([&](folly::F14FastSet<InodeId> &set) { count += set.size(); });

  // 使用当前 UTC 时间判断是否达到延迟阈值。
  auto now = UtcClock::now();
  // 从上次刷新结束的纪元微秒数还原时间点。
  auto lastFlush = UtcTime::fromMicroseconds(atimeLastFlushTimeUs_.load(std::memory_order_relaxed));
  // 积累达到数量阈值就立即允许刷新。
  bool shouldFlush = (count >= config_.atime_collector().flush_min_count()) ||
                     // 不足阈值时只有缓冲非空且等待够久才刷新。
                     (count > 0 && (now - lastFlush) >= config_.atime_collector().flush_max_delay());

  // 上报扫描时的估计值，随后取出的数量可能不同。
  atimeBufferSize.set(count);
  // 另行累计仍处于去重窗口内的记录数。
  size_t dedupSize = 0;
  // 统计窗口与读路径查重使用相同的桶号下界。
  auto minBucketId = atimeGetBucketId() - 1;
  // 依次读取两个时间槽的统计值。
  for (auto &b : atimeDedupBuckets_) {
    // 跳过过期桶，统计读取无需锁住具体编号集合。
    if (b.bucketId.load(std::memory_order_relaxed) >= minBucketId) dedupSize += b.count.load(std::memory_order_relaxed);
  }
  atimeDedupSize.set(dedupSize);

  // 尚未达到刷新条件时原缓冲保持不变。
  if (!shouldFlush) co_return;

  // 将本次待发编号汇集到协程持有的独立数组。
  std::vector<InodeId> inodes;
  // 逐片取得互斥锁，读线程可同时写其他分片。
  atimeBuffer_.iterate([&](folly::F14FastSet<InodeId> &set) {
    // 先把该片所有编号复制到本轮发送列表。
    inodes.insert(inodes.end(), set.begin(), set.end());
    // 在同一锁内清空，解锁后的新登记留待下轮。
    set.clear();
  });
  // 实际没有取出记录就不发送或更新刷新时间。
  if (inodes.empty()) co_return;

  atimeFlushTotal.addSample(1);
  atimeFlushedInodes.addSample(inodes.size());
  XLOGF(INFO, "MetaClient flushing {} atime inodes", inodes.size());
  // 发送失败不撤销已登记的去重记录，但清空分片到登记之间的并发读取仍可把同一编号再次入队。
  atimeMarkDeduped(inodes);
  // 用单调时钟统计整批发送耗时。
  auto begin = SteadyClock::now();
  // 以默认用户信息提交整组编号，等待内部各批依次结束。
  auto res = co_await batchUpdateAtime(flat::UserInfo{}, std::move(inodes));
  atimeFlushLatency.addSample(SteadyClock::now() - begin);
  // 这里只能观察整组返回值，当前实现对单批错误仅记日志。
  if (!res) {
    atimeFlushFailed.addSample(1);
    XLOGF(WARN, "MetaClient flushAtime failed: {}", res.error());
  }
  // 按本次结束时间更新微秒基准，供下一轮判断最长延迟。
  atimeLastFlushTimeUs_.store(UtcClock::now().toMicroseconds(), std::memory_order_relaxed);
}

// 停机阶段提取所有残留访问记录，省去常规退避与去重维护。
CoTask<void> MetaClientImpl::finalFlushAtime() {
  // 以停机时的配置决定是否还应发送此前积累的访问记录。
  if (!config_.atime_collector().enable()) {
    // 开关关闭时逐片加锁清空旧记录。
    atimeBuffer_.iterate([](folly::F14FastSet<InodeId> &set) { set.clear(); });
    // 无需再选点或访问网络。
    co_return;
  }
  // 单独保存停机前最后一批编号。
  std::vector<InodeId> inodes;
  // 周期任务已停止，仍按分片锁约定提取集合。
  atimeBuffer_.iterate([&](folly::F14FastSet<InodeId> &set) {
    // 把本片残留记录追加到最终发送数组。
    inodes.insert(inodes.end(), set.begin(), set.end());
    // 出锁前清空该片，不再保留失败重发副本。
    set.clear();
  });
  // 无剩余记录时省去选点。
  if (inodes.empty()) co_return;
  XLOGF(INFO, "MetaClient final flushing {} atime inodes", inodes.size());

  // Send a single best-effort RPC without retries.
  // 整个停机刷新只选一次节点，各分批共用其代理。
  auto serverResult = co_await getServerNode();
  // 当前无节点可用时放弃本次尽力刷新。
  if (!serverResult) {
    XLOGF(WARN, "MetaClient final atime flush: no server available");
    // 不等待路由恢复，让停机过程继续。
    co_return;
  }

  // 直接为停机调用准备网络选项。
  net::UserRequestOptions options;
  // 每批采用默认单次超时，不进入前台重试循环。
  options.timeout = config_.retry_default().rpc_timeout();

  // 最终发送也遵守单次请求的编号上限。
  auto maxBatchSize = config_.max_atime_batch_size();
  // 顺序发送剩余批次，每批只调用一次代理。
  for (size_t i = 0; i < inodes.size(); i += maxBatchSize) {
    // 截短末批以免越过数组尾部。
    auto end = std::min(i + maxBatchSize, inodes.size());
    // 拷出当前批次，后续批次仍从原数组读取。
    std::vector<InodeId> batch(inodes.begin() + i, inodes.begin() + end);
    // 沿用周期刷新使用的默认用户身份。
    auto req = BatchUpdateAtimeReq(flat::UserInfo{}, std::move(batch));
    // 绕过通用重试层后需要自行补入客户端身份。
    req.client = clientId_;
    // 同样显式声明当前支持的协议特性。
    req.clientFeatures = kSupportedClientFeatures;
    // 等待本批应答后才继续下一批，期间自有网络仍在运行。
    auto rsp = co_await serverResult->stub->batchUpdateAtime(req, options);
    // 单次失败只记录并继续发送余下编号。
    if (!rsp) {
      XLOGF(WARN, "MetaClient final atime flush batch failed: {}", rsp.error());
    }
  }
}

}  // namespace hf3fs::meta::client
