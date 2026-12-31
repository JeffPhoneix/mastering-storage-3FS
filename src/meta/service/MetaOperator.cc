#include "meta/service/MetaOperator.h"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <fcntl.h>
#include <fmt/core.h>
#include <folly/Conv.h>
#include <folly/Expected.h>
#include <folly/Overload.h>
#include <folly/Random.h>
#include <folly/ScopeGuard.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/Invoke.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/functional/Invoke.h>
#include <folly/functional/Partial.h>
#include <folly/logging/xlog.h>
#include <functional>
#include <memory>
#include <optional>
#include <type_traits>
#include <unistd.h>
#include <utility>
#include <vector>

#include "common/app/NodeId.h"
#include "common/kv/ITransaction.h"
#include "common/kv/WithTransaction.h"
#include "common/monitor/Recorder.h"
#include "common/serde/ClientContext.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/CPUExecutorGroup.h"
#include "common/utils/Coroutine.h"
#include "common/utils/CoroutinesPool.h"
#include "common/utils/Duration.h"
#include "common/utils/FaultInjection.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/Result.h"
#include "common/utils/RobinHood.h"
#include "common/utils/UtcTime.h"
#include "fbs/meta/Service.h"
#include "fbs/meta/Utils.h"
#include "fdb/FDBRetryStrategy.h"
#include "meta/components/BalancedChainAllocator.h"
#include "meta/components/ChainAllocator.h"
#include "meta/components/Distributor.h"
#include "meta/components/FileHelper.h"
#include "meta/components/Forward.h"
#include "meta/components/InodeIdAllocator.h"
#include "meta/components/MetaCache.h"
#include "meta/components/SessionManager.h"
#include "meta/service/JsonOperations.h"
#include "meta/store/Idempotent.h"
#include "meta/store/Inode.h"
#include "meta/store/MetaStore.h"
#include "meta/store/Operation.h"
#include "meta/store/PathResolve.h"
#include "meta/store/Utils.h"
#include "meta/store/ops/BatchOperation.h"

// 启用认证时就地核实请求身份，失败直接结束当前协程，关闭时跳过用户库查询。
#define AUTHENTICATE(user)                             \
  do {                                                 \
    if (config_.authenticate()) {                      \
      CO_RETURN_ON_ERROR(co_await authenticate(user)); \
    }                                                  \
  } while (0)

namespace hf3fs::meta::server {
using namespace std::chrono_literals;

namespace {
// GC reads must not evict what foreground requests cache.
// 为回收扫描构造不向前台读缓存填充数据的事务入口。
std::shared_ptr<kv::IKVEngine> withoutReadFill(std::shared_ptr<kv::IKVEngine> engine) {
  // 缓存感知引擎可共享底层存储和写入通知，仅关闭读取时的缓存填充。
  if (auto *cacheAware = dynamic_cast<CacheAwareKVEngine *>(engine.get())) return cacheAware->withoutReadFill();
  // 普通引擎没有这层填充策略，直接复用原有共享实例。
  return engine;
}
}  // namespace

// 将单个存储操作的参数校验、事务执行与响应兼容性检查串起来。
template <typename Func, typename Arg>
auto MetaOperator::runOp(Func &&func, Arg &&arg)
    -> CoTryTask<typename std::invoke_result_t<Func, MetaStore, Arg &&>::element_type::RspT> {
#ifndef NDEBUG
  auto fi = FaultInjection::clone();
#endif
  // 缺省不设截止时间，内部初始化参数也沿用这个默认值。
  auto deadline = std::optional<SteadyTime>();
  // 先读取服务端只读策略，后续只能叠加令牌限制。
  bool readonly = config_.readonly();
  // 仅协议请求携带用户和校验接口，初始化文件系统传入的是布局。
  if constexpr (std::is_base_of_v<ReqBase, std::remove_reference_t<Arg>>) {
    // 无效请求在创建事务和操作对象之前返回。
    CO_RETURN_ON_ERROR(arg.valid());
    // requests authenticated with a read-only token are restricted to read-only operations
    // 只读令牌即使访问可写服务，也不能执行被标为写入的操作。
    readonly |= arg.user.readonly;
    // 操作超时配置为零时不设置本层期限。
    if (config_.operation_timeout() != 0_s) {
      // 使用单调时钟给各次尝试共用一个截止点，驱动在每次尝试前检查。
      deadline = SteadyClock::now() + config_.operation_timeout();
    }
  }
  // 统一提供读写事务，驱动按具体操作的只读属性决定是否走提交路径。
  auto txn = kvEngine_->createReadWriteTransaction();
  // 调用指定的 MetaStore 工厂，返回的操作可在等待期间引用本次请求。
  auto op = ((*metaStore_).*func)(std::forward<Arg>(arg));
  // 各轮尝试复用同一操作对象，驱动在询问重试策略前先调用操作的 retry 钩子。
  auto driver = OperationDriver(*op, arg, deadline);
  // 移交事务所有权，由驱动检查只读限制、按策略重试并调用完成钩子。
  auto result = co_await driver.run(std::move(txn), createRetryConfig(), readonly);
  // 只有协议请求需要按客户端声明的特性调整返回值。
  if constexpr (std::is_base_of_v<ReqBase, std::remove_reference_t<Arg>>) {
    // 仅适配成功响应，适配失败会返回错误，即使写事务已经提交。
    if (result) CO_RETURN_ON_ERROR(arg.adaptResponseFeatures(*result));
  }
  // 将业务结果或驱动最终保留的错误交还给对应 RPC。
  co_return result;
}

// 取得同一 inode 的执行权后复查缓存，完成全批并交接后继。
CoTryTask<Inode> MetaOperator::runBatch(InodeId inodeId,
                                        std::unique_ptr<BatchedOp> op,
                                        std::optional<SteadyTime> deadline) {
#ifndef NDEBUG
  auto fi = FaultInjection::clone();
#endif
  // 只有持有批次所有权的首个请求能进入这里。
  assert(op);
  // 先保留超时错误占位，缓存或驱动路径都会写入最终结果。
  Result<Inode> result = makeError(MetaCode::kOperationTimeout);
  // 排队期间前一批可能刚发布结果，命中的同步和关闭项即使本批重试或失败也保留原应答。
  auto cached = op->replayCachedResults();
  // The driver's admission checks, which must also hold once the asynchronous
  // validation of a cached answer has finished.
  // 整批历史应答可直接回放，只有用缓存回答新的数据同步时才在验证前后检查可写性和期限。
  const auto admitted = [&] { return !config_.readonly() && (!deadline || SteadyClock::now() < *deadline); };
  // 整批未能回放且允许缓存同步时，才尝试证明无需改动持久字段。
  if (!cached && config_.meta_cache().cached_data_sync() && admitted()) {
    // 仅在读缓存已启用且就绪时借用缓存，缺失时仍可执行正常事务。
    if (auto *cache = metaStore_->readCache()) {
      // 仅限全批都是 DataSync，确认长度超出持久化锚点时还须核实本机仍负责该文件。
      cached = co_await op->tryCachedDataSync(*cache, *kvEngine_);
      // 异步验证期间若转为只读或超过期限，丢弃候选结果交由驱动裁决。
      if (!admitted()) cached.reset();
    }
  }
  // 全批回放或缓存验证成功都无需启动常规业务事务。
  if (cached) {
    // 全量回放只取首个命中的快照代表整批，各等待项仍返回自己的历史快照。
    result = std::move(*cached);
    // 缓存路径绕过驱动，必须显式完成各等待项并发出通知。
    op->finish(result);
  // 缓存不足以回答整批时，未回放的请求继续参与事务。
  } else {
    // 批次获得执行权后才创建事务，排队期间不持有它。
    auto txn = kvEngine_->createReadWriteTransaction();
    // 批次没有统一请求头，也不启用驱动的持久幂等记录，各项分别保留请求身份。
    auto driver = OperationDriver(*op, Void{}, deadline);
    // 驱动统一处理提交、可重试错误及最终失败，两种结果都会触发批次完成。
    result = co_await driver.run(std::move(txn), createRetryConfig(), config_.readonly());
  }
  // 只有成功时才能检查返回的 inode 与调度键是否一致。
  if (!result.hasError()) {
    // 返回其他编号意味着批次归属出现内部错误，不能当作正常响应。
    XLOGF_IF(FATAL, inodeId != result->id, "expected {}, get {}", inodeId, result->id);
  }

  // finish 已逐项通知，跟随者可能已返回，此时才取入队用的分片锁交接执行权。
  batches_.withLock(
      [&](auto &map) {
        // 即使本批执行失败也必须按原批次编号找到占位。
        auto iter = map.find(op->inodeId_);
        // 执行期间映射项必须存在，否则同一编号可能被重复调度。
        XLOGF_IF(FATAL, iter == map.end(), "shouldn't happen");
        // 有后继就唤醒其执行者并保持占位，没有才允许删除。
        if (!iter->second.wakeupNext()) {
          // 在释放分片锁前清除空闲项，使下一次到达可直接启动。
          map.erase(iter);
        }
      },
      op->inodeId_);
  // 交接完成后返回整批结果，各请求仍以自己的等待项为准。
  co_return result;
}

// 将单个请求放入按 inode 串行执行的批次，并返回该请求独立的结果。
template <typename Req, typename Rsp>
CoTryTask<Rsp> MetaOperator::runInBatch(InodeId inodeId, Req req) {
  // 先排除无效请求，避免它们命中旧结果或占用批次容量。
  CO_RETURN_ON_ERROR(req.valid());
  // 未配置超时时，批次执行者不向驱动传入截止点。
  auto deadline = std::optional<SteadyTime>();
  // 非零配置才为当前请求计算操作期限。
  if (config_.operation_timeout() != 0_s) {
    // 排队耗用首项的执行预算，跟随者的期限不参与整批判断，等待信号也没有独立超时。
    deadline = SteadyClock::now() + config_.operation_timeout();
  }
  // req.forward is set when another meta forwarded this request to its owner;
  // it is caller-supplied, so the split reflects the declared source.
  // 按请求自报的转发标记区分指标来源，不能用它证明对端身份。
  auto opName = fmt::format("{}_{}", MetaSerde<>::getRpcName(req), req.forward ? "forwarded" : "local");
  // 逐请求计时覆盖缓存查找、排队及响应适配，区别于整批驱动的指标。
  OperationRecorder::Guard guard(OperationRecorder::server(), opName, req.user.uid);
  // 只有同步和关闭请求可从这份进程内结果缓存直接返回。
  if constexpr (std::is_same_v<Req, SyncReq> || std::is_same_v<Req, CloseReq>) {
    // 将方法类型纳入键，防止同一请求标识跨同步与关闭复用。
    constexpr auto method = std::is_same_v<Req, SyncReq> ? ResultCache::Method::Sync : ResultCache::Method::Close;
    // A completed retry need not wait behind an unrelated operation on this inode. A timestamp
    // event also needs deduplication when no storage length query was required.
    // 更新长度或携带修改时间时查缓存，无会话写关闭也参与查找。
    if (BatchedOp::mayHaveCachedResult(req)) {
      // 时间提交标记默认置真，命中时由缓存还原原响应的实际状态。
      bool timesCommitted = true;
      // 五个字段须全部匹配，任一 UUID 为零、结果过期或已淘汰时转入排队流程。
      if (auto cached = metaStore_->getResultCache().get({req.client.uuid, req.uuid, method, req.inode, req.user.uid},
                                                         std::nullopt,
                                                         &timesCommitted)) {
        // 用缓存保存的 inode 快照恢复对应类型的响应，无需等待正在执行的批次。
        Result<Rsp> result = Rsp(std::move(*cached));
        // 恢复原同步的时间确认位，FUSE 收到 false 时仍保留脏标记以便后续完整同步。
        if constexpr (std::is_same_v<Req, SyncReq>) result->timesCommitted = timesCommitted;
        // A cache hit must obey the requesting client's capabilities as well.
        // 按当前请求的客户端特性适配旧快照。
        auto supported = req.adaptResponseFeatures(*result);
        // 不兼容时直接返回适配错误，不能为此重做已经执行的操作。
        if (!supported) result = makeError(supported.error());
        // 将此次请求标为回放，即使适配结果为失败也记录最终状态。
        guard.finish(result, true);
        // 命中后直接结束，不创建等待项或争用批次分片锁。
        co_return result;
      }
    }
  }
  // 协程帧持有请求、信号和结果，批次只登记该等待项的引用。
  BatchedOp::Waiter<Req, Rsp> waiter(std::move(req));
  // 在分片锁内决定当前请求是执行者、跟随者还是因容量不足被拒绝。
  auto op = addBatchReq(inodeId, waiter);
  // 执行者等待启动信号，跟随者等待结果，已拒绝的请求在入队时就收到通知。
  co_await waiter.baton;
  // 非空指针表示本协程负责执行，其他请求醒来时已经有各自结果。
  if (op) {
    // 等待整批完成及交接，单项可能有独立错误，不能用整批返回值替代。
    co_await runBatch(inodeId, std::move(op), deadline);
  }
  // 从本请求的等待项取回结果，覆盖正常执行、排队回放和拒绝三种来源。
  auto result = waiter.getResult();
  // 失败项保留原始状态，成功项再按各自客户端特性处理。
  if (result) {
    // 使用移入等待项的请求，避免混用同批其他客户端的能力。
    auto supported = waiter.req.adaptResponseFeatures(*result);
    // 将适配失败限制在本请求，不影响已完成的同批请求。
    if (!supported) result = makeError(supported.error());
  }
  // 创建也可能在事务中凭目录项识别重试，统计时以等待项最终的回放标记为准。
  guard.finish(result, waiter.replayed);
  // 返回单项结果后，本协程持有的等待项即可释放。
  co_return result;
}

// 组装前台操作与后台组件，让两者共享节点视图、会话及存储依赖。
MetaOperator::MetaOperator(const Config &cfg,
                           flat::NodeId nodeId,
                           std::shared_ptr<kv::IKVEngine> kvEngine,
                           std::shared_ptr<client::ICommonMgmtdClient> mgmtdClient,
                           std::shared_ptr<storage::client::StorageClient> storageClient,
                           std::vector<std::shared_ptr<storage::client::StorageClient>> gcStorageClients,
                           std::unique_ptr<Forward> forward,
                           std::shared_ptr<MetaCache> cache,
                           meta_cache_directory::client::ReadSessionClient *readSessions)
    // 保留配置引用，回调执行时仍可读取更新后的策略。
    : config_(cfg),
      // 保存服务端分配的节点编号，供后台任务判断本机职责。
      nodeId_(nodeId),
      // 按配置构造事件日志，实际打开推迟到初始化阶段。
      metaEventTraceLog_(config_.event_trace_log()),
      // 共享事务引擎，后续组件从同一存储创建各自事务。
      kvEngine_(kvEngine),
      // 保留管理客户端，周期任务通过它读取路由快照。
      mgmtd_(mgmtdClient),
      // 用本机编号和事务引擎建立分布组件，维护可参与分派的节点集合。
      distributor_(std::make_shared<Distributor>(cfg.distributor(), nodeId, kvEngine)),
      // 认证和属主转让共用带缓存及事务重试的用户查询入口。
      userStore_(std::make_shared<core::UserStoreEx>(*kvEngine_, config_.retry_transaction(), config_.user_cache())),
      // 基于同一元数据引擎分配新 inode 编号。
      inodeIdAlloc_(InodeIdAllocator::create(kvEngine)),
      // 结合管理路由和存储空间信息为新布局选择链。
      chainAlloc_(std::make_shared<BalancedChainAllocator>(mgmtdClient, storageClient, cfg.balanced_chain_allocator())),
      // 让长度探测和容量统计共用前台存储客户端。
      fileHelper_(std::make_shared<FileHelper>(cfg, mgmtdClient, storageClient)),
      // 会话扫描与关闭依赖节点身份、会话记录和统一事件日志。
      sessionManager_(
          std::make_shared<SessionManager>(cfg.session_manager(), nodeId, kvEngine_, mgmtdClient, metaEventTraceLog_)),
      // 回收组件共享元数据依赖，同时接管单独传入的回收存储客户端集合。
      gcManager_(std::make_shared<GcManager>(cfg,
                                             nodeId,
                                             metaEventTraceLog_,
                                             // 回收扫描仍需写入失效通知，但读取的数据无需填充前台缓存。
                                             withoutReadFill(kvEngine_),
                                             mgmtdClient,
                                             inodeIdAlloc_,
                                             fileHelper_,
                                             sessionManager_,
                                             userStore_,
                                             // 将这组客户端的持有权移交给回收组件。
                                             std::move(gcStorageClients))),
      // 由分派器独占转发入口，后续跨节点调用复用它的并发限制。
      forward_(std::move(forward)),
      // 即便没有目录客户端也构造管理器，由它向调用方报告未就绪。
      readSessions_(std::make_unique<ReadSessionManager>(cfg.read_sessions(), readSessions)),
      // 将已构造的依赖交给操作工厂，统一提供路径解析、事务操作和结果缓存。
      metaStore_(std::make_unique<MetaStore>(cfg,
                                             metaEventTraceLog_,
                                             distributor_,
                                             inodeIdAlloc_,
                                             chainAlloc_,
                                             fileHelper_,
                                             sessionManager_,
                                             gcManager_,
                                             // 可选元数据缓存随 MetaStore 保存，读取时还要检查是否就绪。
                                             std::move(cache))) {
  // 会话管理器保存借用本对象的关闭回调，停机时必须等关闭任务退出。
  sessionManager_->setCloseFunc(
      // 复用正常关闭的路由与合批逻辑，只丢弃成功响应中的属性并保留错误。
      [&](const auto &req) -> CoTryTask<void> { co_return (co_await close(req)).then([](auto &) { return Void{}; }); });
  // 会话处理时间戳时再读取当前精度，避免固定使用启动时的配置。
  sessionManager_->setTimeGranularity([this] { return config_.time_granularity(); });
  // 为回收队列安装读会话检查，未获得状态的受保护目标继续等待。
  gcManager_->setReadSessionCheck(
      // 将待查编号交给目录查询协程，结果按输入位置对应回收候选项。
      [this](std::vector<InodeId> inodes) { return readSessions_->check(std::move(inodes)); });
}

// 在启动工作协程前按需初始化根布局并准备日志及回收队列。
CoTryTask<void> MetaOperator::init(std::optional<Layout> layout) {
  XLOGF(INFO, "MetaOperator::init");
  // MetaServer 使用内存库时传入初始根布局，未传布局时不调用 initFs。
  if (layout.has_value()) {
    // 通过普通事务驱动执行根目录初始化，失败时不再启动后续组件。
    CO_RETURN_ON_ERROR(co_await runOp(&MetaStore::initFs, *layout));
  }

  // 尝试打开共享事件日志，此时之前的文件系统初始化可能已提交。
  if (!metaEventTraceLog_.open()) {
    XLOGF(CRITICAL, "Failed to open trace log in directory: {}", config_.event_trace_log().trace_file_dir());
    // 日志打开失败以 I/O 错误终止初始化。
    co_return makeError(StatusCode::kIOError);
  }

  // 校验回收所需目录并准备队列，失败直接传回 MetaServer。
  CO_RETURN_ON_ERROR(co_await gcManager_->init());
  XLOGF(INFO, "MetaOperator::init success.");
  // 组件准备完成后才允许服务端进入启动阶段。
  co_return Void{};
}

// 启动分布、会话和回收等后台工作，并登记周期维护任务。
void MetaOperator::start(CPUExecutorGroup &exec) {
  XLOGF(INFO,
        "MetaOperator::start, executor name={}, threads={}, strategy={}",
        exec.getName(),
        exec.size(),
        magic_enum::enum_name(exec.getStrategy()));

  // 启动节点视图更新，供后续请求选择归属节点。
  distributor_->start(exec);
  // 定期检查容量缓存是否过期并按需刷新。
  fileHelper_->start(exec);
  // 启动会话扫描、清理及执行关闭回调的工作协程。
  sessionManager_->start(exec);
  // 启动回收工作协程和队列扫描，使用回收组件自身的执行资源。
  gcManager_->start();
  // 周期查询目标空间，更新均衡选链使用的状态。
  chainAlloc_->start(exec);

  // 从服务端执行器组选择一个执行器承载本对象的周期任务。
  bgRunner_ = std::make_unique<BackgroundRunner>(&exec.randomPick());
  // 以内存结果缓存自身的过期策略清理同步和关闭回放项。
  bgRunner_->start(
      "sync_close_result_cache_clean",
      [&]() -> CoTask<void> {
        // 删除过期的进程内结果，与下方持久幂等记录分开维护。
        metaStore_->getResultCache().pruneExpired();
        co_return;
      },
      // 一分钟是清扫间隔，查找时也会检查到期时间，无需等到下一轮清扫。
      [] { return 1_min; });
  bgRunner_->start(
      "top_inodes",
      [&]() -> CoTask<void> {
        TopK::inodes().log(config_.top_inodes());
        TopK::entries().log(config_.top_inodes());
        co_return;
      },
      config_.top_inodes().interval_getter());

  // Always create the tracker so atime updates can be enabled at runtime.
  // 启动时即分配访问时间跟踪器，运行中开启上报时无需重建组件。
  atimeTracker_ = std::make_unique<AtimeTracker>(config_.atime(), kvEngine_);
  // 定时检查缓冲区并按刷新条件提交访问时间。
  atimeTracker_->start(exec);

  // 登记持久幂等记录清理任务，按页限制单次事务的工作量。
  bgRunner_->start(
      "idempotent_clean",
      [&]() -> CoTask<void> {
        // 每轮只按本机路由快照判断一次，缺少路由或本机不是最小编号的活跃 Meta 就跳过。
        if (!isFirstMeta(*mgmtd_, nodeId_)) co_return;

        // 首次从幂等键前缀开始，后续以已完成页的末键继续。
        auto prev = std::optional<std::string>();
        // 分别累计成功页扫描的记录数与清除的过期记录数。
        size_t total = 0, cleaned = 0;
        // 先允许读取第一页，后续由范围查询告知是否还有数据。
        auto more = true;
        // 每页之间检查停止标志，停机不会在这里强制中断进行中的事务。
        while (more && !stop_) {
          // 单页计数由清理函数重新填写，事务成功后才并入总数。
          size_t t = 0, c = 0;
          // 每页使用新的重试策略，上一页的失败次数不消耗本页额度。
          auto strategy = kv::FDBRetryStrategy(createRetryConfig());
          // 为当前页创建独立读写事务，避免一次事务覆盖整个记录区间。
          auto txn = kvEngine_->createReadWriteTransaction();
          // 由事务包装器在回调成功后提交，可重试错误会重新执行本页。
          auto result = co_await kv::WithTransaction(strategy).run(
              std::move(txn),
              [&](kv::IReadWriteTransaction &txn) -> CoTryTask<std::pair<std::string, bool>> {
                // 从上页末键之后最多读 2048 条，仅当记录时间加保留期严格早于本次扫描时刻才删除。
                co_return co_await Idempotent::clean(txn, prev, config_.idempotent_record_expire(), 2048, t, c);
              });
          // 读取、删除或提交最终失败时，不能使用本页的游标和统计量。
          if (!result) {
            XLOGF(ERR, "Clean idempotent record failed, {}", result.error());
            // 终止本轮扫描，下次定时触发时重新从前缀开始。
            break;
          }
          // 将成功页读取的条目数计入本轮总量。
          total += t;
          // 仅累计成功页中被判定过期并清除的条目。
          cleaned += c;
          // 用本页返回的末键更新下次范围查询起点。
          prev = result->first;
          // 没有后续记录时结束循环，避免重复读取最后一页。
          more = result->second;
        }
        XLOGF(INFO, "Clean idempotent record, total {}, cleaned {}", total, cleaned);
        co_return;
      },
      // 清理周期独立于幂等记录的保留期限。
      config_.idempotent_record_clean_getter());
}

// 在服务停止前先收缩节点分派范围并通知分页任务收尾。
void MetaOperator::beforeStop() {
  XLOGF(INFO, "MetaOperator::beforeStop");
  // 让正在扫描的幂等清理任务在页边界退出。
  stop_ = true;
  // 分布组件存在时才尝试停止刷新并更新节点表。
  if (distributor_) {
    // 等待刷新任务退出，再尝试发布停机状态，更新失败由组件记录。
    distributor_->stopAndJoin(true);
  }
  XLOGF(INFO, "MetaOperator::beforeStop finished");
}

// 在服务停止后依次等待后台回调退出，最后关闭共享日志。
void MetaOperator::afterStop() {
  XLOGF(INFO, "MetaOperator::afterStop");
  // 仅在已创建周期任务运行器时等待其结束。
  if (bgRunner_) {
    XLOGF(INFO, "MetaOperator stop bgRunner");
    // 同步等待清理任务退出，避免回调继续访问本对象的成员。
    folly::coro::blockingWait(bgRunner_->stopAll());
    // 所有周期回调结束后释放运行器。
    bgRunner_.reset();
  }
  // 启动阶段创建过跟踪器才需要处理剩余访问时间。
  if (atimeTracker_) {
    XLOGF(INFO, "MetaOperator stop atimeTracker");
    // 先等定时刷新退出，再尝试写出剩余缓冲，停机这轮不重试失败的事务。
    atimeTracker_->stopAndJoin();
    // 最后一次刷新尝试结束后释放缓冲和跟踪器。
    atimeTracker_.reset();
  }
  // 回收任务仍可能使用会话和文件辅助组件，先等待回收侧停止。
  if (gcManager_) {
    XLOGF(INFO, "MetaOperator stop gcManager");
    // 等待回收队列和工作协程退出。
    gcManager_->stopAndJoin();
  }
  // 会话组件存在时还需等待调用本对象的关闭任务结束。
  if (sessionManager_) {
    XLOGF(INFO, "MetaOperator stop sessionManager");
    // 停止扫描并等待关闭工作协程退出，再停文件辅助组件。
    sessionManager_->stopAndJoin();
  }
  // 文件辅助组件启动过的容量刷新任务需要收尾。
  if (fileHelper_) {
    XLOGF(INFO, "MetaOperator stop fileHelper");
    // 等待后台容量刷新退出，避免后续继续使用存储客户端。
    fileHelper_->stopAndJoin();
  }
  // 链分配组件存在时停止周期空间查询。
  if (chainAlloc_) {
    XLOGF(INFO, "MetaOperator stop chain allocator");
    // 等待选链状态更新任务结束。
    chainAlloc_->stopAndJoin();
  }
  XLOGF(INFO, "MetaOperator close event trace log");
  // 所有可能记录事件的后台组件退出后再关闭日志。
  metaEventTraceLog_.close();
  XLOGF(INFO, "MetaOperator::afterStop finished");
}

// 为事务读取当前重试参数，操作驱动可按具体操作覆盖提交结果不明时的策略。
kv::FDBRetryStrategy::Config MetaOperator::createRetryConfig() const {
  // 限制连续失败后的单次退避时长。
  return kv::FDBRetryStrategy::Config{config_.retry_transaction().max_backoff(),
                                      // 单独限制可重试次数，避免持续冲突时无限重试。
                                      config_.retry_transaction().max_retry_count(),
                                      // 默认允许重试提交结果未知的事务，普通操作由驱动再按自身语义决定。
                                      true};
}

// 调用用户库核实令牌，并只为未通过认证的请求累计失败次数。
CoTryTask<void> MetaOperator::authenticate(UserInfo &userInfo) {
  // 各次认证共用失败计数器，以用户号区分样本。
  static monitor::CountRecorder failed("meta_server.auth_failed");
  // 先登记退出回调，错误早退时自动记录当前用户号。
  auto guard = folly::makeGuard(
      [&]() { failed.addSample(1, {{monitor::TagKey::kUid, folly::to<std::string>(userInfo.uid.toUnderType())}}); });

  // 特权令牌可按配置沿用请求身份，普通令牌仍需匹配用户和组。
  auto ret = co_await userStore_->authenticate(userInfo, config_.authenticate_allow_any_uid());
  // 原样传出认证错误，保留退出回调以计入失败。
  CO_RETURN_ON_ERROR(ret);

  // 认证成功后撤销失败计数，身份字段已由用户库按策略更新。
  guard.dismiss();
  co_return Void{};
}

// 将按用户号查询的结果区分为已注册、未注册和查询失败。
CoTryTask<std::optional<flat::UserAttr>> MetaOperator::findUser(Uid uid) {
  // 通过认证所用的用户库查询注册属性。
  auto user = co_await userStore_->getUser(uid);
  // 找到记录时把属性移入可选结果，供转让检查读取。
  if (user) co_return std::move(*user);
  // The user store reports an unknown uid as an authentication failure; anything else is a real error.
  // 用户号不存在对应认证失败码，在此转换为成功的空结果。
  if (user.error().code() == StatusCode::kAuthenticationFail) co_return std::nullopt;
  // 其他存储错误必须上抛，不能误判为用户未注册。
  CO_RETURN_ERROR(user);
}

// 为非特权属主转让准备用户库凭据，目标文件的所有权由 SetAttr 再检查。
CoTryTask<void> MetaOperator::prepareTransfer(SetAttrReq &req) {
  // 发起者必须具有此能力，而接收方不能具有它。
  constexpr auto kChownTransfer = flat::UserCapabilities::kChownTransfer;
  // Only a non-root caller giving an inode away may transfer it, see SetAttr::chownTransfer.
  // 未要求换人、目标是本人或调用者为根用户时无需准备转让凭据。
  if (!req.uid || *req.uid == req.user.uid || req.user.isRoot()) co_return Void{};
  // 允许特权令牌指定任意身份时，常规认证可能没有加载实际用户的能力。
  if (config_.authenticate_allow_any_uid()) {
    // This mode trusts the identity a root token claims without loading the user, so load the capabilities here,
    // for this request only. The token could act as uid 0 anyway; a token of the caller itself loaded the same.
    // 按请求实际使用的用户号重新查库，不能继承令牌所有者的能力。
    auto caller = co_await findUser(req.user.uid);
    // 用户库不可用时终止请求，不能用缺失的能力信息继续判断。
    CO_RETURN_ON_ERROR(caller);
    // 仅用已注册调用者的属性补充能力，未注册时保留入口清空后的值。
    if (*caller) req.user.capabilities = (*caller)->capabilities;
  }
  // 没有转让能力或目标为零号用户时不生成接收方凭据，交给常规权限检查。
  if (!req.user.capabilities.has(kChownTransfer) || *req.uid == Uid(0)) co_return Void{};
  // 核实接收方是否已注册，并读取其角色与所属组。
  auto target = co_await findUser(*req.uid);
  // 目标查询失败与目标未注册分开处理，前者直接返回底层错误。
  CO_RETURN_ON_ERROR(target);
  // Excluding chown-transfer users keeps a transferred inode from being passed on again.
  // 仅普通注册用户可接收转让，排除根用户、管理员及可再次转让者。
  if (*target && !(*target)->root && !(*target)->admin && !(*target)->capabilities.has(kChownTransfer)) {
    // 保存可信的接收方用户号和组信息，供变更属组时核对成员关系。
    req.transferTarget = UserInfo((*target)->uid, (*target)->gid, (*target)->groups);
  }
  // 准备结束不代表已获准转让，仍需结合实际 inode 检查。
  co_return Void{};
}

// 管理连接可跳过动态准入，所有 JSON 请求在此仍须通过外层校验和配置要求的认证。
CoTryTask<JsonRsp> MetaOperator::jsonRequest(JsonReq req) {
  // 在查询用户库前检查载荷、响应容量和绑定 inode 的合法性。
  CO_RETURN_ON_ERROR(req.valid());
  // 按配置核实外层身份，使 JSON 写操作能看到令牌只读标记。
  AUTHENTICATE(req.user);
  // 借出分派器和当前请求直至处理结束，由注册表落实操作级限制。
  co_return co_await JsonOperations::execute(*this, req);
}

// 提供独立的身份认证入口，不创建文件系统操作。
CoTryTask<AuthRsp> MetaOperator::authenticate(AuthReq req) {
  // 认证开启时用用户库校验请求，关闭时保留传入身份。
  AUTHENTICATE(req.user);
  // 把本次处理后的用户信息移交给客户端。
  co_return AuthRsp(std::move(req.user));
}

// 将文件系统空间查询交给只读操作。
CoTryTask<StatFsRsp> MetaOperator::statFs(StatFsReq req) {
  // 按配置核实查询者，容量查询会沿用该身份。
  AUTHENTICATE(req.user);
  // FileHelper 按 statfs_cache_time 判断快照是否过期，后台运行中若无有效快照就返回资源忙。
  co_return co_await runOp(&MetaStore::statFs, req);
}

// 通过单项属性查询返回目标快照或条件查询结果。
CoTryTask<StatRsp> MetaOperator::stat(StatReq req) {
  // 先取得路径权限检查所需的用户身份。
  AUTHENTICATE(req.user);
  // 工厂按读缓存就绪状态选择查询实现，runOp 在驱动返回后适配客户端特性。
  co_return co_await runOp(&MetaStore::stat, req);
}

// 将多个编号作为一次属性读取提交，保持结果与输入位置对应。
CoTryTask<BatchStatRsp> MetaOperator::batchStat(BatchStatReq req) {
  // 这组编号共用同一请求身份，认证失败时整组提前返回。
  AUTHENTICATE(req.user);
  // 旧客户端无法表示的特殊文件会被置为空项，对应版本清零以免被当成缓存命中。
  co_return co_await runOp(&MetaStore::batchStat, req);
}

// 按路径查询多项目标，保留每条路径独立的解析错误。
CoTryTask<BatchStatByPathRsp> MetaOperator::batchStatByPath(BatchStatByPathReq req) {
  // 批内所有路径使用同一调用者的身份和组信息。
  AUTHENTICATE(req.user);
  // 驱动返回逐项结果，旧客户端遇到特殊文件时该项可报告不支持。
  co_return co_await runOp(&MetaStore::batchStatByPath, req);
}

// 处理跟随符号链接后的路径查询和目录绝对路径回溯。
CoTryTask<GetRealPathRsp> MetaOperator::getRealPath(GetRealPathReq req) {
  // 路径解析前按配置核实发起者。
  AUTHENTICATE(req.user);
  // 由只读操作按请求选择简化解析轨迹或沿父目录回溯。
  co_return co_await runOp(&MetaStore::getRealPath, req);
}

// 打开已有对象，不进入按父目录排队的创建流程。
CoTryTask<OpenRsp> MetaOperator::open(OpenReq req) {
  // 在打开目标并检查访问权限前核实调用者。
  AUTHENTICATE(req.user);
  // 仅无会话、不含 O_CREAT 和 O_TRUNC 的纯读打开能跳过写事务提交。
  co_return co_await runOp(&MetaStore::open, req);
}

// 保留旧截断接口用于明确通知客户端升级。
CoTryTask<TruncateRsp> MetaOperator::truncate(TruncateReq req) {
  // Compatibility endpoint only: method 13 must never be reused.
  XLOGF(WARN, "truncate is deprecated, update client {}", req.client.hostname);
  // 旧方法直接返回未实现，不修改数据块或 inode 长度。
  co_return makeError(StatusCode::kNotImplemented, "truncate is deprecated, update client");
}

// 把同步请求送到文件归属节点，按需合并长度和时间更新。
CoTryTask<SyncRsp> MetaOperator::sync(SyncReq req) {
  // NOTE: don't auth user for sync, except a truncate: it drops set-ID bits after a write permission check, which
  // needs the caller's groups from the user store. Like create, it runs in batch and bypasses runOp's readonly check.
  // 仅截断需要在此核实写权限所依赖的用户组，普通同步跳过用户认证。
  if (req.truncated) {
    // 按配置加载实际调用者的组信息，供截断权限检查使用。
    AUTHENTICATE(req.user);
    // 批处理不经过单请求驱动的令牌判断，因此在路由前检查只读标记。
    if (req.user.readonly) {
      // 拒绝只读令牌发起的截断，不把请求加入本地或远端批次。
      co_return makeError(StatusCode::kReadOnlyMode, "Rejected by read-only token");
    }
  }
  // 从当前活动节点视图选取负责该文件的元数据节点。
  auto node = distributor_->getServer(req.inode);
  // 选中本机时与同一 inode 的关闭和属性变更共享批次队列。
  if (node == distributor_->nodeId()) {
    // 先复制调度键，避免依赖移动后请求的内容。
    auto inodeId = req.inode;
    // 进入常规批次事务后还会按读版本复核归属，已失去归属时返回 kBusy 让客户端重试。
    co_return co_await runInBatch<SyncReq, SyncRsp>(inodeId, std::move(req));
  // 选中其他节点或尚无归属时交给转发器判断能否发送。
  } else {
    // 转发器拒绝未知节点和二次转发，失败交还调用端决定是否重试。
    co_return co_await forward_->forward<SyncReq, SyncRsp>(node, std::move(req));
  }
}

// 客户端关闭和会话后台清理共用文件归属及结果回放机制。
CoTryTask<CloseRsp> MetaOperator::close(CloseReq req) {
  // Note: don't auth user here
  // 关闭不在此重新认证，按文件编号选择与同步相同的归属节点。
  auto node = distributor_->getServer(req.inode);
  // 归属本机时将会话清除与该文件的其他更新串行调度。
  if (node == distributor_->nodeId()) {
    // 在移交关闭请求前保存文件编号作为队列键。
    auto inodeId = req.inode;
    // 等待本项关闭结果，符合条件的重试可直接回放既有快照。
    co_return co_await runInBatch<CloseReq, CloseRsp>(inodeId, std::move(req));
  // 非本机归属时不在入口节点重复清除会话。
  } else {
    // 转发排队超时和发出后的 RPC 错误都可返回 kForwardTimeout，后者无法断定远端未关闭。
    co_return co_await forward_->forward<CloseReq, CloseRsp>(node, std::move(req));
  }
}

// 先解决多级路径，再按最终父目录分派单个名称的创建请求。
CoTryTask<CreateRsp> MetaOperator::create(CreateReq req) {
  // 创建可能直接合批，进入路径解析前先按配置完成认证。
  AUTHENTICATE(req.user);
  // create may run in batch and bypass runOp's readonly check, so reject read-only tokens here
  // 在尝试打开或进入批次之前统一拒绝只读令牌。
  if (req.user.readonly) {
    // 只读错误直接返回，不因目标可能已经存在而绕过此检查。
    co_return makeError(StatusCode::kReadOnlyMode, "Rejected by read-only token");
  }
  // 校验创建路径后才能解引用可选路径并提取父级。
  CO_RETURN_ON_ERROR(req.valid());

  XLOGF(DBG, "create {}", req);

  // 多级路径尚不能直接用起点编号作为最终父目录的批次键。
  if (req.path.path->has_parent_path()) {
    // try open first.
    // 尝试打开已有目标，末项缺失时操作会把请求原地改为父目录编号和文件名。
    auto result = co_await runOp(&MetaStore::tryOpen, req);
    // 失败后靠路径是否已改写判断能否继续，仅凭 kNotFound 无法区分中间目录和末项缺失。
    if (result.hasValue() || req.path.path->has_parent_path()) {
      // 保留打开结果或原始解析错误，不对未解析路径盲目创建。
      co_return result;
    }
    // 只有改写后的单级请求才走到这里，再次检查创建所需约束。
    if (!req.valid()) {
      auto msg = fmt::format("req {} not valid after try open", req);
      XLOG(DFATAL, msg);
      // 内部改写产生非法请求时报告实现错误，避免将错误目标送入批次。
      co_return makeError(MetaCode::kFoundBug, std::move(msg));
    }

    XLOGF(DBG, "create {}", req);
  }

  // 按最终父目录选择归属，使同一目录下的创建可以合并。
  auto node = distributor_->getServer(req.path.parent);
  // 本机负责时用父目录编号占位，新文件尚无可用的 inode 编号。
  if (node == distributor_->nodeId()) {
    // 在移动请求前固定已解析的父目录编号。
    auto parentId = req.path.parent;
    // 将单个名称放入父目录批次，等待此名称对应的独立创建结果。
    co_return co_await runInBatch<CreateReq, CreateRsp>(parentId, std::move(req));
  // 其他节点负责时保留已解析的父目录与文件名。
  } else {
    // 将改写后的请求交给目标节点，避免再次从原始多级路径开始解析。
    co_return co_await forward_->forward<CreateReq, CreateRsp>(node, std::move(req));
  }
}

// 把目录层级创建作为单个元数据操作执行。
CoTryTask<MkdirsRsp> MetaOperator::mkdirs(MkdirsReq req) {
  // 按配置核实创建目录的用户身份和所属组。
  AUTHENTICATE(req.user);
  // 由目录操作解析已有层级并处理缺失目录，失败走统一事务路径。
  co_return co_await runOp(&MetaStore::mkdirs, req);
}

// 在指定目录创建符号链接并保存链接目标。
CoTryTask<SymlinkRsp> MetaOperator::symlink(SymlinkReq req) {
  // 先核实负责创建链接目录项的用户。
  AUTHENTICATE(req.user);
  // 链接内容和创建路径一同交给符号链接操作处理。
  co_return co_await runOp(&MetaStore::symlink, req);
}

// 创建协议允许的特殊文件，区别于普通文件的打开和创建。
CoTryTask<MknodRsp> MetaOperator::mknod(MknodReq req) {
  // 按配置确认创建者身份，后续检查父目录写权限。
  AUTHENTICATE(req.user);
  // 由统一入口校验名称及特殊文件类型，再执行目录项更新。
  co_return co_await runOp(&MetaStore::mknod, req);
}

// 入口服务完成适用的根用户来源检查后，在本节点执行删除。
CoTryTask<RemoveRsp> MetaOperator::remove(RemoveReq req) {
  // 连接来源检查之外仍按配置验证文件系统用户。
  AUTHENTICATE(req.user);
  // 将删除范围和递归标记交给存储操作，返回其事务结果。
  co_return co_await runOp(&MetaStore::remove, req);
}

// 在同一操作中处理源目录项和目标目录项的变更。
CoTryTask<RenameRsp> MetaOperator::rename(RenameReq req) {
  // 移入回收站可能已做来源检查，此处仍按配置认证用户。
  AUTHENTICATE(req.user);
  // 将两端路径和移动策略交给重命名操作，避免分开调度两次修改。
  co_return co_await runOp(&MetaStore::rename, req);
}

// 读取一页目录项，可按请求同时返回属性。
CoTryTask<ListRsp> MetaOperator::list(ListReq req) {
  // 核实请求身份，列目录操作还会检查目标目录的读取权限。
  AUTHENTICATE(req.user);
  // 由列表操作处理续读位置、页大小及旧客户端看不到的特殊文件。
  co_return co_await runOp(&MetaStore::list, req);
}

// 给现有目标增加一个名称，并在事务中维护链接计数。
CoTryTask<HardLinkRsp> MetaOperator::hardLink(HardLinkReq req) {
  // 使用同一调用者身份解析原目标并检查新父目录权限。
  AUTHENTICATE(req.user);
  // 已有目标目录项的非零 UUID 与请求相同时按重试处理，避免再次增加链接计数。
  co_return co_await runOp(&MetaStore::hardLink, req);
}

// 重建可信的转让信息，再按是否需要路径解析选择单项或批次执行。
CoTryTask<SetAttrRsp> MetaOperator::setAttr(SetAttrReq req) {
  // Only the user store grants capabilities, never the caller; see SetAttr::chownTransfer.
  // 清空报文携带的能力，避免直接采用调用者声称的转让权限。
  req.user.capabilities = {};
  // 丢弃传入的接收方资料，转发到新节点时也要重新核实。
  req.transferTarget.reset();
  // 按配置认证并加载实际身份，关闭认证时不会从这里授予转让能力。
  AUTHENTICATE(req.user);
  // setAttr without a path runs in batch and bypasses runOp's readonly check, so reject here
  // 无路径更新会绕过 runOp，因此两个入口共用此令牌检查。
  if (req.user.readonly) {
    // 在查询接收方或分派写操作之前拒绝只读令牌。
    co_return makeError(StatusCode::kReadOnlyMode, "Rejected by read-only token");
  }
  // 仅启用认证时才可能从用户库补齐转让凭据，查询错误直接上抛。
  if (config_.authenticate()) CO_RETURN_ON_ERROR(co_await prepareTransfer(req));
  // 指定路径时起点可能只是父目录，需要先解析才能知道真实目标。
  if (req.path.path) {
    // 由单项操作按路径标志定位目标，再检查 inode 权限并更新。
    co_return co_await runOp(&MetaStore::setAttr, req);
  }

  // 无路径时 parent 字段就是目标 inode，可直接选择归属节点。
  auto node = distributor_->getServer(req.path.parent);
  // 本机负责时与同一文件的同步、关闭共用批次调度。
  if (node == distributor_->nodeId()) {
    // 保存直接定位的 inode 编号，随后将请求移入等待项。
    auto parentId = req.path.parent;
    // 权限错误按项返回，成功项共享整批最终快照，可能看见同批后续修改。
    co_return co_await runInBatch<SetAttrReq, SetAttrRsp>(parentId, std::move(req));
  // 目标归属其他节点时不在本地改写属性。
  } else {
    // 转发完整请求，接收节点仍从本入口重新核实能力与转让目标。
    co_return co_await forward_->forward<SetAttrReq, SetAttrRsp>(node, std::move(req));
  }
}

// 处理持久化在目录元数据中的客户端锁。
CoTryTask<LockDirectoryRsp> MetaOperator::lockDirectory(LockDirectoryReq req) {
  // 认证用户用于检查目录写权限，锁的归属另按客户端标识判断。
  AUTHENTICATE(req.user);
  // 由事务操作核对持锁客户端并执行加锁、解锁等请求。
  co_return co_await runOp(&MetaStore::lockDirectory, req);
}

// 接收客户端生命周期清理请求，记录后续待处理的会话。
CoTryTask<PruneSessionRsp> MetaOperator::pruneSession(PruneSessionReq req) {
  // 此入口不调用用户认证，事务为列出的会话写入清理记录。
  co_return co_await runOp(&MetaStore::pruneSession, req);
}

CoTryTask<DropUserCacheRsp> MetaOperator::dropUserCache(DropUserCacheReq req) {
  if (req.dropAll) {
    userStore_->cache().clear();
  } else if (req.uid) {
    userStore_->cache().clear(*req.uid);
  }
  co_return DropUserCacheRsp{};
}

// 在元数据中登记迁移目标，不在此复制文件内容。
CoTryTask<StartMigrationRsp> MetaOperator::startMigration(StartMigrationReq req) {
  // 管理连接准入后仍需按配置核实文件操作身份。
  AUTHENTICATE(req.user);
  // 由存储操作检查文件状态和布局特性，将目标登记为迁移中的副布局。
  co_return co_await runOp(&MetaStore::startMigration, req);
}

// 完成迁移时切换文件的主副布局角色。
CoTryTask<CompleteMigrationRsp> MetaOperator::completeMigration(CompleteMigrationReq req) {
  // 按配置核实发起者，布局切换还要通过文件写权限检查。
  AUTHENTICATE(req.user);
  // 要求文件正在迁移并存在副布局，交换后将原主布局标为过期。
  co_return co_await runOp(&MetaStore::completeMigration, req);
}

// 清理迁移完成后保留的旧布局引用。
CoTryTask<RemoveSecondLayoutRsp> MetaOperator::removeSecondLayout(RemoveSecondLayoutReq req) {
  // 按配置核实调用者，不能仅凭管理连接准入跳过文件权限检查。
  AUTHENTICATE(req.user);
  // 仅过期副布局可清除，事务修改布局字段，不在此删除存储块。
  co_return co_await runOp(&MetaStore::removeSecondLayout, req);
}

// 将访问时间上报按归属节点拆分，远端失败的部分回到本机缓冲。
CoTryTask<BatchUpdateAtimeRsp> MetaOperator::batchUpdateAtime(BatchUpdateAtimeReq req) {
  // 功能关闭时直接确认收到，不缓存也不转发这些编号。
  if (!config_.atime().enable()) co_return BatchUpdateAtimeRsp{};

  // 只有开启转发且请求尚未经转发时才分流，避免节点间反复传递。
  bool shouldForward = atimeTracker_->enableForward() && !req.forward;

  // 本机列表收集本地归属或无需继续转发的编号。
  std::vector<InodeId> local;
  // 远端列表以节点编号分组，每个目标最多创建一个子请求。
  std::map<flat::NodeId, std::vector<InodeId>> remote;

  // 逐个判断本次上报的 inode 应由本机缓冲还是送到远端。
  for (auto id : req.inodes) {
    // 禁止继续转发时短路归属查询，否则只直接接收本机负责的编号。
    if (!shouldForward || distributor_->getServer(id) == distributor_->nodeId()) {
      // 将本地候选集中起来，交给跟踪器统一去重。
      local.push_back(id);
    // 其余编号按远端归属分组。
    } else {
      // 两次选点之间视图可能变化，若第二次选中本机，Forward::check 会触发禁止自转发的致命检查。
      remote[distributor_->getServer(id)].push_back(id);
    }
  }

  // 本地跟踪器按分片去重并限制容量，缓冲满时可丢弃新项。
  atimeTracker_->addInodes(local);

  // 没有远端分组即可应答，无需等待后台刷新。
  if (remote.empty()) co_return BatchUpdateAtimeRsp{};

  // 各组分别使用这个 RPC 超时，等待转发名额另受 queue_timeout 限制。
  auto fwdTimeout = atimeTracker_->forwardTimeout();
  // 收集待执行的协程，等所有节点分组构造完后统一等待。
  std::vector<CoTask<void>> tasks;
  // 每轮将一组编号移入对应节点的任务，避免异步引用循环变量。
  for (auto &[nodeId, inodes] : remote) {
    // 转发器和跟踪器由本对象持有，用户信息与编号列表按值进入协程帧。
    tasks.push_back([](Forward *fwd,
                       AtimeTracker *tracker,
                       flat::NodeId nodeId,
                       UserInfo user,
                       std::vector<InodeId> inodes,
                       Duration timeout) -> CoTask<void> {
      // 构造子请求时保留本组编号副本，以便转发失败后回退。
      auto subReq = BatchUpdateAtimeReq(std::move(user), inodes);
      // 等待指定节点应答，转发器会设置来源标记以阻止再次分流。
      auto result = co_await fwd->forward<BatchUpdateAtimeReq, BatchUpdateAtimeRsp>(nodeId, std::move(subReq), timeout);
      // 任何转发错误都只影响本组，不让其他分组随之失败。
      if (!result) {
        XLOGF(DBG, "atime forward to {} failed: {}, processing locally", nodeId, result.error());
        // 将原始编号交回本机跟踪器，远端超时并不证明对方未接收。
        tracker->addInodes(inodes);
      }
    // 将分组容器移入任务，外层仅保留用于等待完成的协程对象。
    }(forward_.get(), atimeTracker_.get(), nodeId, req.user, std::move(inodes), fwdTimeout));
  }

  // 并发等待各组转发或本地回退结束，期间被借用的组件仍需存活。
  co_await folly::coro::collectAllRange(std::move(tasks));

  // 应答表示分派流程结束，不承诺每个访问时间都已持久化。
  co_return BatchUpdateAtimeRsp{};
}

// 转交挂载端的读会话上报，连接准入不证明逐个文件实际被打开。
CoTryTask<ReportReadSessionsRsp> MetaOperator::reportReadSessions(ReportReadSessionsReq req) {
  // Like atime reports, this mount-wide lifecycle RPC relies on peer admission. It bypasses
  // runOp, so it records its own operation metrics, including the directory round trip.
  // 该路径绕过事务驱动，单独统计含目录服务往返的耗时。
  OperationRecorder::Guard guard(OperationRecorder::server(), MetaSerde<>::getRpcName(req), req.user.uid);
  // 采样早于允许窗口或领先服务端超过 5 秒时整批拒绝，保护期从目录接收时起算。
  auto result = co_await readSessions_->report(req);
  // 将目录未就绪、上报失败或成功记入同一操作指标。
  guard.finish(result);
  // 分片出错时将失败返回挂载端，其他分片已接收的续期不会撤销。
  co_return result;
}

// 将目录的持有或空闲状态转换成兼容旧调用方的剩余秒数。
CoTryTask<QueryReadSessionsRsp> MetaOperator::queryReadSessions(QueryReadSessionsReq req) {
  // 查询同样不走事务驱动，独立记录请求总耗时。
  OperationRecorder::Guard guard(OperationRecorder::server(), MetaSerde<>::getRpcName(req), req.user.uid);
  // 旧协议无法表示未知状态，任一分片失败即返回首个错误，本机 GC 则通过 check 保留可用项。
  auto result = co_await readSessions_->query(req);
  // 按查询最终状态完成计量，不将查询失败统计为空闲。
  guard.finish(result);
  // 原样返回按输入顺序排列的结果或目录错误。
  co_return result;
}

CoTryTask<TestRpcRsp> MetaOperator::testRpc(TestRpcReq req) {
  // don't need auth user
  co_return co_await runOp(&MetaStore::testRpc, req);
}

}  // namespace hf3fs::meta::server
