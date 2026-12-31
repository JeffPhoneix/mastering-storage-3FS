#include "meta_cache_directory/server/ShardLifecycle.h"

#include <folly/ScopeGuard.h>
#include <folly/experimental/coro/Timeout.h>
#include <folly/logging/xlog.h>

#include "common/monitor/Recorder.h"
#include "common/utils/EnumFormat.h"

namespace hf3fs::meta_cache_directory::server {
namespace {

// 只统计非停机期间返回错误的登记恢复轮次。
monitor::CountRecorder recoverFailed("meta_cache_directory.server.recover_failed");
// 持续保留各分片阶段值，切换时旧阶段需显式归零。
monitor::ValueRecorder shardPhase("meta_cache_directory.server.shard_phase",
                                  std::nullopt,
                                  /*resetWhenCollect=*/false,
                                  /*reportZero=*/true);

// 按逻辑分片和阶段两维记录当前是否处于该阶段。
void reportPhase(uint32_t shard, ShardLifecycle::Phase phase, int64_t value) {
  // 调用方传入一表示进入，零表示离开。
  shardPhase.set(value,
                 monitor::TagSet{{monitor::TagKey::kInstance, std::to_string(shard)},
                                 {monitor::TagKey::kTag, String(magic_enum::enum_name(phase))}});
}

// 非计划丢失服务实例时输出本地身份和实际控制观测，便于定位替换或缺失。
void reportRetirement(const ShardLifecycle::RetirementEvent &event) {
  // 默认使用调试构建可致命的诊断级别，缺失记录以空标识表示。
  XLOGF(DFATAL,
        "Cache directory externally retired: shard={} instance={} phase={} observed_mode={} observed_instance={}",
        event.descriptor.shard,
        event.descriptor.instanceId,
        event.phase,
        event.observed ? magic_enum::enum_name(event.observed->mode) : std::string_view("Missing"),
        event.observed ? event.observed->descriptor.instanceId : Uuid::zero());
}

}  // namespace

// 服务器为每个本机逻辑编号建立独立的控制循环上下文。
ShardLifecycle::ShardLifecycle(std::shared_ptr<DirectoryShard> table,
                               uint32_t shard,
                               ControlStore &control,
                               FdbHealth &health,
                               const MetaCacheDirectoryConfig &config,
                               RetirementReporter reporter)
    // 取得物理表的共享所有权，控制等待期间仍保留注册内存。
    : table_(std::move(table)),
      // 固定本对象负责的逻辑分片。
      shard_(shard),
      // 所有控制事务借用服务器提供的安全数据库入口。
      control_(control),
      // 多个循环向同一节点快照报告读取成功。
      health_(health),
      // 保留配置引用以便在每轮重新计算时间限制。
      config_(config),
      // 未注入诊断函数时使用生产环境的外部退役报告。
      reporter_(reporter ? std::move(reporter) : reportRetirement),
      // 用表内当前描述符建立首次候选，基线身份留待控制读取确定。
      startup_(table_->descriptor(shard)),
      // 配置变化只发送唤醒信号，实际迁移仍由串行循环执行。
      configGuard_(config_.addCallbackGuard([this] { wake_.signal(); })) {
  // 在后台启动前先把初始待命阶段标为有效。
  reportPhase(shard_, Phase::Standby, 1);
}

// 切换本地阶段，同时维护每片只有当前阶段取一的观测值。
void ShardLifecycle::setPhase(Phase phase) {
  // 原子替换并取得旧值，迁移上下文仍由单轮互斥标志保护。
  const auto previous = phase_.exchange(phase, std::memory_order_relaxed);
  // 反复观察到相同模式时无需重复记录切换。
  if (previous == phase) return;
  XLOGF(INFO, "Cache shard {} instance {}: {} -> {}", shard_, startup_.descriptor.instanceId, previous, phase);
  // 清除旧阶段，避免保留过时的活跃状态。
  reportPhase(shard_, previous, 0);
  // 标出新阶段，供观察者区分安装、服务和排空。
  reportPhase(shard_, phase, 1);
}

// 判断本次退役是否意味着已对外服务的实例意外失去所有权。
void ShardLifecycle::reportExternalRetirement(const std::optional<Control> &current) {
  // 在进入排空前保存原阶段供诊断。
  const auto previous = phase();
  // 未确认服务的候选和主动停机都不触发外部退役告警。
  if ((previous != Phase::WriteOnly && previous != Phase::Active) || stopping_.load(std::memory_order_relaxed)) return;
  // 同时交出原候选与实际观测，控制记录消失时后者为空。
  reporter_(RetirementEvent{startup_.descriptor, previous, current});
}

// 从安装或服务路径转入不可逆的候选退役流程。
void ShardLifecycle::beginRetirement(const std::optional<Control> &current) {
  // 重复停机通知不能重建屏障上下文或推迟冷却起点。
  if (retirement_) return;
  // 在阶段仍能反映服务状态时判断是否需报告外部退役。
  reportExternalRetirement(current);
  // One timestamp per retirement, never renewed by failed reads or retries.
  // 从本次退役开始计时，后续等待屏障的时间也计入重新激活延迟。
  retiredAt_ = BootClock::now();
  // 将隔离操作绑定到当前候选，避免错误排空接替它的实例。
  retirement_.emplace(startup_.descriptor);
  // 封存此身份，后续重新安装必须先生成新标识。
  startup_.retired = true;
  // 放弃原先的激活等待，退役后不能再写入激活模式。
  activation_.reset();
  // 不再代替旧基线实例推进排空，接下来只收尾自身候选。
  takeover_.reset();
  // Retirement is a new intent; a failed installation must not delay it.
  // 清除旧迁移的失败时间，使退役可以立即尝试。
  transitionFailedAt_.reset();
  // 此后即使重新待命，也不再抢占别的服务实例。
  initialTakeover_ = false;
  // 本地已进入排空意图，控制库是否已排空仍待确认。
  setPhase(Phase::Drain);
}

// 在允许重试时推进候选屏障和旧读许可的安全等待。
CoTryTask<void> ShardLifecycle::finishRetirement() {
  // 退避尚未结束时本轮不提交事务，保留退役进度。
  if (!transitionDue()) co_return Void{};
  // 控制键的写冲突屏障确认后，若记录已缺失、属于其他实例或已旁路，本候选即可完成退役。
  auto retired = co_await control_.tryRetire(*retirement_);
  // 用结果是否有效更新退避，成功结果中携带的假值只表示安全等待未结束。
  transitionFinished(bool(retired));
  // 屏障或控制事务失败时不能释放表，保留上下文供下一轮重试。
  CO_RETURN_ON_ERROR(retired);
  // 只有确认实例不再服务且早先操作已被隔离，才结束排空。
  if (*retired) {
    // 丢弃已完成的退役进度，保留冷却时间和候选退役标志。
    retirement_.reset();
    // 计划停机进入终态，否则回待命等待空位和冷却期。
    setPhase(stopping_.load(std::memory_order_relaxed) ? Phase::Stopped : Phase::Standby);
  }
  // 未等完安全窗口也正常结束本轮，后续轮次继续。
  co_return Void{};
}

// 用同一候选尝试安装，必要时先让首次观测到的旧实例退出。
CoTryTask<void> ShardLifecycle::install() {
  // 安装失败的退避期内不重复提交，外层仍可读取健康状态。
  if (!transitionDue()) co_return Void{};
  // 控制事务核对固定基线，只在允许的空位安装只写记录。
  auto result = co_await control_.tryInstall(startup_);
  // 记录事务层是否失败，不能把返回旧记录当作错误。
  transitionFinished(bool(result));
  // 先区分候选已失效和仍可按原身份重试的事务错误。
  if (!result) {
    // 基线已被替换或自身已旁路时封存候选，其他错误保留原身份。
    if (startup_.retired) beginRetirement(std::nullopt);
    // 把失败交回循环记录并安排下一轮。
    co_return makeError(result.error());
  }
  // 空结果既可能是刚写入只写模式，也可能是重读到同一描述符且尚未旁路。
  if (!*result) {
    // 安装确认后不再允许通过启动接管驱逐其他实例。
    initialTakeover_ = false;
    // 建立本候选的激活进度，安全等待由后续新鲜读取启动。
    activation_.emplace(startup_.descriptor);
    // 本地先记为只写，客户端能否读缓存取决于控制记录，下一轮还要核实实际模式。
    setPhase(Phase::WriteOnly);
    // 留待下一轮按实际控制模式继续核实。
    co_return Void{};
  }
  // 重新安装时只要基线未旁路就让行，包括对方仍在排空的情形。
  if (!initialTakeover_) {
    // 转而隔离自己的候选，保留对方的控制状态。
    beginRetirement(*result);
    // 下一轮继续退役，不走下面针对旧实例的排空操作。
    co_return Void{};
  }
  // 安装等待期间收到停止信号时不再发起接管。
  if (stopping_.load(std::memory_order_relaxed)) co_return Void{};
  // 复制基线描述符，后续排空只针对这一实例。
  const auto old = (*result)->descriptor;
  // 已激活的旧实例先进入排空，只写实例可直接旁路。
  auto drained = co_await control_.drain(old);
  // 排空请求自身失败会重新开始迁移退避。
  transitionFinished(bool(drained));
  // 不能在排空结果未知时假定旧实例已退出。
  CO_RETURN_ON_ERROR(drained);
  // 只有仍处于排空模式的旧实例需要继续等待读许可到期。
  if (drained->mode == Control::Mode::Drain) {
    // tryInstall only returns the immutable baseline instance for this candidate.
    // 复用同一基线的等待进度，避免每轮都重新计算截止时间。
    if (!takeover_) takeover_.emplace(old);
    // 再次检查异步排空期间是否收到停机请求。
    if (!stopping_.load(std::memory_order_relaxed)) {
      // 重新确认排空并等待安全期，到期后尝试写入旁路。
      auto retired = co_await control_.tryDeactivate(*takeover_);
      // 等待未满也属于成功轮次，只有事务错误触发退避。
      transitionFinished(bool(retired));
      // 失败时保留接管进度，下轮仍用原基线核实。
      CO_RETURN_ON_ERROR(retired);
    }
  }
  // 即使对方已旁路，本候选也要在后续安装事务中重新校验。
  co_return Void{};
}

// 按当前重试间隔判断迁移是否到期，热更新无需重置计时。
bool ShardLifecycle::transitionDue() const {
  // 没有失败记录时可立即推进，否则比较自失败起经过的时间。
  return !transitionFailedAt_ ||
         BootClock::now() - *transitionFailedAt_ >= std::chrono::nanoseconds(config_.control_retry_interval());
}

// 记录最近一次迁移调用的结果，独立于健康读取时间。
void ShardLifecycle::transitionFinished(bool success) {
  // 成功包括尚在等待安全期限的有效返回。
  if (success)
    // 清除之前的错误，后续轮次无需为该失败继续等待。
    transitionFailedAt_.reset();
  else
    // 失败以本次调用返回时刻为退避起点。
    transitionFailedAt_ = BootClock::now();
}

// 串行推进一次控制决策，挂起期间仍独占候选及迁移上下文。
CoTryTask<void> ShardLifecycle::reconcileOnce() {
  // 原子占用本轮执行权，防止两个协程同时决定安装或退役。
  if (reconciling_.test_and_set())
    // 重入者直接收到拒绝，不能清除正在运行者的标志。
    co_return makeError(RPCCode::kRequestRefused, "shard lifecycle round already running");
  // 从这里开始所有返回路径都会归还执行权，包括异步事务失败。
  SCOPE_EXIT { reconciling_.clear(); };
  // 已停止的分片不再刷新限制或访问控制库。
  if (phase() == Phase::Stopped) co_return Void{};
  // Standby is entered only before any install or after confirmed retirement.
  // All other live phases retain a possibly published candidate to fence.
  // 待命以外的存活阶段都可能有已经发布但未确认的候选。
  const bool attempted = phase() != Phase::Standby;
  // 在表锁下更新两项准入上限，缩容不清退既有写者。
  table_->setLimits(config_.max_registrations(), config_.max_clients());

  // 优先响应停止，避免再提交新的安装或激活请求。
  if (stopping_.load(std::memory_order_relaxed)) {
    // 还没尝试安装或已确认退役时没有待隔离的控制写。
    if (!attempted) {
      // 直接进入停止终态，让循环退出。
      setPhase(Phase::Stopped);
      // 这条路径不需要通过控制读取证明健康。
      co_return Void{};
    }
    // 对可能已发布的候选建立或复用退役上下文。
    beginRetirement(std::nullopt);
    // 停机跳过常规健康读取，直接推进退役，失败后仍按迁移间隔重试。
    co_return co_await finishRetirement();
  }

  // 正常轮次先读取本片的最新控制记录，待命和退避时也执行。
  auto current = co_await control_.read(shard_);
  // 读失败只结束本轮，不刷新健康时间或设置迁移退避，run 会用重试间隔限制下一次等待。
  CO_RETURN_ON_ERROR(current);
  // 控制键缺失仍说明读库成功，用当前检查周期刷新节点快照。
  health_.recordSuccess(config_.control_check_interval());
  // 若读取挂起期间收到停机信号，下一轮走专门的退役路径。
  if (stopping_.load(std::memory_order_relaxed)) co_return Void{};
  // 已开始退役时即使又看见本实例激活也不能回到服务路径。
  if (retirement_) co_return co_await finishRetirement();

  // 比较完整描述符，避免只凭分片号认领其他实例的记录。
  const bool ours = *current && (*current)->descriptor == startup_.descriptor;
  // 只有已尝试安装的本地候选才能用本次观测确认先前结果。
  if (attempted && ours) {
    // 读到本候选已激活时无需重发激活事务。
    if ((*current)->mode == Control::Mode::Active) {
      // A fresh observation also confirms an activation with an unknown reply.
      // 新鲜观测解决了先前提交结果的不确定性，取消退避。
      transitionFailedAt_.reset();
      // 本实例已取得服务权，首次接管资格随之结束。
      initialTakeover_ = false;
      // 同步本地阶段，实际缓存读许可由客户端读取控制记录获得。
      setPhase(Phase::Active);
      // 激活正常时本轮无需进一步写库。
      co_return Void{};
    }
    // 本候选仍为只写时继续等待或尝试激活。
    if ((*current)->mode == Control::Mode::WriteOnly) {
      // 只在确认安装时清除安装错误，不能抹掉激活失败的退避。
      if (phase() == Phase::Installing) transitionFailedAt_.reset();
      // 已确认本候选在位，关闭启动抢占路径。
      initialTakeover_ = false;
      // 即使安装应答曾丢失，也以实际观测恢复本地阶段。
      setPhase(Phase::WriteOnly);
      // 首次确认时补建激活上下文，后续复用原来的安全期限。
      if (!activation_) activation_.emplace(startup_.descriptor);
      // 激活失败的重试时间未到时继续保持只写。
      if (!transitionDue()) co_return Void{};
      // tryActivate 另读确认只写后开始计时，满 7.5 秒才可重验身份并激活，提交后读回核对版本下限。
      auto active = co_await control_.tryActivate(*activation_);
      // 把事务失败和安全等待尚未结束区分开来。
      transitionFinished(bool(active));
      // 激活结果未知时保留本候选，下一轮重新读取控制记录。
      CO_RETURN_ON_ERROR(active);
      // 只有返回已确认的控制记录时才标记激活。
      if (*active) setPhase(Phase::Active);
      // 空结果仍保持只写，由后续轮次继续等待。
      co_return Void{};
    }
    // 本实例处于排空中或已旁路，不能再用这个身份尝试激活。
    beginRetirement(*current);
    // 当轮即可推进自己的退役屏障。
    co_return co_await finishRetirement();
  }

  // 已经尝试过发布，但控制记录缺失或描述符与候选不同。
  if (attempted) {
    // 安装中仍用原基线重试，由控制库判断是否已被其他候选取代。
    if (phase() == Phase::Installing) co_return co_await install();
    // 已服务的候选丢失控制权时不得直接覆盖当前记录。
    beginRetirement(*current);
    // 先隔离可能尚在途的旧操作，确认后才能重新待命。
    co_return co_await finishRetirement();
  }

  // Background recovery never evicts a serving replacement. If that process
  // later retires, compete for the vacant slot using a fresh, fixed baseline.
  // 后台恢复只竞争缺失或旁路的记录，连排空中的替代实例也要让行。
  if (!initialTakeover_ && *current && (*current)->mode != Control::Mode::Bypass) co_return Void{};
  // 用原退役时刻和当前延迟计算是否已冷却，首次启动没有此限制。
  if (retiredAt_ && BootClock::now() - *retiredAt_ < std::chrono::nanoseconds(config_.reactivation_delay()))
    // 等待期间保持待命，下一轮仍会重新读库。
    co_return Void{};

  // 已退役的实例标识不可再次用于发布。
  if (startup_.retired) {
    // 只更新该片实例标识，保留共享版本字、写者和未完成恢复。
    startup_ = ControlStore::Startup(table_->rearm(shard_));
  }
  // Unknown installs keep this identity and baseline until fenced retirement.
  // 锁定本次竞争的基线，缺失控制记录用零标识表示。
  startup_.baseInstance = *current ? (*current)->descriptor.instanceId : Uuid::zero();
  // 在异步提交前标明已尝试，停机时据此判断是否需要屏障。
  setPhase(Phase::Installing);
  // 当轮直接尝试安装，后续失败重试沿用这个候选。
  co_return co_await install();
}

// 停机线程只提出退出请求，由持有迁移上下文的循环完成退役。
void ShardLifecycle::stopping() {
  // 让恢复任务停止领取新批次，让控制循环改走退役路径。
  stopping_.store(true, std::memory_order_relaxed);
  // 唤醒定时等待，正在进行的控制事务仍需自行返回。
  wake_.signal();
}

// 用同一常驻协程驱动首次安装、健康读取、故障恢复及停机。
CoTask<void> ShardLifecycle::run() {
  // 只有无需退役或已确认安全退出时才能到达停止阶段。
  while (phase() != Phase::Stopped) {
    // Consume notifications before observing configuration. Subsequent updates
    // retain a token that wakes the next wait, including updates during FDB I/O.
    // 在读取配置前合并积压通知，随后到达的通知会保留给下一次等待。
    while (wake_.try_wait()) {
    }
    // 从轮次开始计时，事务耗时计入检查周期。
    const auto started = BootClock::now();
    // 等待本轮决策结束后再读取迁移失败时间。
    auto result = co_await reconcileOnce();
    if (!result) XLOGF(WARN, "Cache shard {} lifecycle will retry: {}", shard_, result.error());
    // 已确认停机就不再安排额外的定时等待。
    if (phase() == Phase::Stopped) break;
    // 用操作完成后的当前时刻计算剩余睡眠。
    const auto now = BootClock::now();
    // 先以正常健康检查的截止时刻安排下一轮。
    auto next = started + std::chrono::nanoseconds(config_.control_check_interval());
    // 每轮重新取重试间隔，使配置变化能缩短等待。
    const auto retryInterval = std::chrono::nanoseconds(config_.control_retry_interval());
    // 若失败退避还有剩余时间，也考虑在其到期时唤醒。
    if (transitionFailedAt_ && *transitionFailedAt_ + retryInterval > now)
      // 选择较早的截止点，退避不会阻断健康观测。
      next = std::min(next, *transitionFailedAt_ + retryInterval);
    // 本轮返回任何错误或正在停机时，从现在起最多再等一个重试间隔。
    if (!result || stopping_.load(std::memory_order_relaxed)) next = std::min(next, now + retryInterval);
    // 扣除本轮已用时间，避免慢事务后再完整睡一个周期。
    const auto remaining = next - now;
    // 截止点已过则直接继续，不发起无意义的定时等待。
    if (remaining > std::chrono::nanoseconds::zero()) {
      // Join the timed wait before destroying this shard or consuming another
      // notification; the semaphore wait supports timeout cancellation.
      // 等信号或超时取消完成后再复用信号量，两种结果均进入下一轮。
      (void)co_await folly::coro::co_awaitTry(
          folly::coro::timeoutNoDiscard(wake_.co_wait(), std::chrono::ceil<std::chrono::microseconds>(remaining)));
    }
  }
}

// 在同一执行器上安排一次常驻循环和独立重复的登记扫描。
bool ShardLifecycle::startBackground(BackgroundRunner &runner) {
  // 停止中或已有调用取得启动权时拒绝再次排队。
  if (stopping_.load(std::memory_order_relaxed) || started_.exchange(true)) return false;
  // stopping() drives retirement; cancellation must not abandon an unknown
  // install/activation while RPC and RDMA resources are being destroyed.
  // 常驻循环使用空取消令牌，执行器取消不能跳过未确认的控制提交。
  return runner.startOnce(fmt::format("MetaCacheDirectoryLifecycle-{}", shard_),
                          [this] { return folly::coro::co_withCancellation(folly::CancellationToken{}, run()); }) &&
         // 前一任务注册成功才安排扫描，第二次失败不会撤销已安排的循环。
         runner.start(
             fmt::format("MetaCacheDirectoryRecovery-{}", shard_),
             // 单轮恢复自行检查停止标志，保证在途屏障有机会收尾。
             [this] { return folly::coro::co_withCancellation(folly::CancellationToken{}, recover()); },
             // 执行器在轮次之间读取扫描间隔，停止时取消间隔等待。
             config_.scan_interval_getter());
}

// 为本片执行一次登记恢复，独立于控制模式和节点健康判断。
CoTask<void> ShardLifecycle::recover() {
  // 已进入停机流程时不再启动新一轮扫描。
  if (stopping_.load(std::memory_order_relaxed)) co_return;
  // Keep reclaiming old registrations during standby: a retired shard must not
  // leave its active table siblings permanently locked.
  // 超龄登记按本片恢复，客户端按整表清理，登记和两代关闭键全空且距上次准入满五分钟才可删除。
  auto result = co_await table_->recover(control_,
                                         shard_,
                                         config_.scan_stale_for(),
                                         config_.closed_retention(),
                                         config_.scan_batch(),
                                         config_.scan_concurrency(),
                                         5_min,
                                         &stopping_,
                                         config_.client_cleanup_batch());
  // 扫描中收到停止通知时不把中断计作常规恢复失败。
  if (stopping_.load(std::memory_order_relaxed)) co_return;
  // 正常运行时错误留待下一轮扫描重试，不触发分片退役。
  if (!result) {
    // 对失败轮次计数，已成功关闭的登记无需恢复。
    recoverFailed.addSample(1);
    XLOGF(ERR, "Meta Cache Directory recovery for shard {} failed: {}", shard_, result.error());
  }
}

}  // namespace hf3fs::meta_cache_directory::server
