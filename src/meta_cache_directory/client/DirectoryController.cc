#include "DirectoryController.h"

#include <folly/Random.h>
#include <folly/ScopeGuard.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/Collect.h>

#include "common/monitor/Recorder.h"

namespace hf3fs::meta_cache_directory::client {
namespace {

monitor::CountRecorder drainSubmitted("meta_cache_directory.client.drain_submitted");
monitor::CountRecorder bypassCompleted("meta_cache_directory.client.bypass_completed");

}  // namespace

// 让未指定配置的控制器始终引用存活的默认对象。
const DirectoryController::Config DirectoryController::kDefaultConfig;

// 绑定探测客户端、控制记录读写来源和热更新配置。
DirectoryController::DirectoryController(ControlStore &store,
                                         Directory &directory,
                                         ControlView &view,
                                         const Config &config)
    : store_(store),
      directory_(directory),
      view_(view),
      config_(config) {
  // 观察与变更若指向不同控制库，探测结论无法用于该库的退役决策。
  XLOGF_IF(FATAL, !view.belongsTo(store), "DirectoryController's ControlView must observe its ControlStore");
}

// 等捕获本对象的轮询回调退出后才销毁分片状态。
DirectoryController::~DirectoryController() { folly::coro::blockingWait(stop()); }

// 将探测与退役安排在同一个后台循环内。
bool DirectoryController::start(CPUExecutorGroup &executor) {
  // 已持有调度器时拒绝再启动一条循环。
  if (runner_) return false;
  // 借用执行器组调度任务，停止前执行器须可用。
  runner_ = std::make_unique<BackgroundRunner>(executor);
  // 返回调度是否成功，控制事务在后续轮次中执行。
  return runner_->start(
      "CacheDirectoryController",
      [this]() -> CoTask<void> {
        // 等整个轮次收尾，避免周期到达后重复推进同一分片。
        auto result = co_await pollOnce();
        // 失败仅告警，未完成的退役仍由下一轮接续。
        if (!result) XLOGF(WARN, "Cache directory control round failed: {}", result.error());
      },
      [this] {
        // 每轮重新取基础周期以响应配置变更。
        const auto interval = config_.poll_interval();
        // 加上基础周期的百分之零至二十四，错开不同节点的探测。
        return interval + interval * (folly::Random::rand32() % 25) * 0.01;
      });
}

// 在视图和目录仍可用时停止周期轮询。
CoTask<void> DirectoryController::stop() {
  // 跳过未启动或已经停止的调度器。
  if (runner_) {
    // 请求取消并等待后台循环释放回调。
    co_await runner_->stopAll();
    // 退出后才清除启动标记，分片进度仍留在控制器中。
    runner_.reset();
  }
}

// 为控制事务失败的分片安排独立的重试时间。
void DirectoryController::backoff(uint32_t shard) {
  // 只更新仍受跟踪的分片，避免为已退役实例重建状态。
  if (auto it = states_.find(shard); it != states_.end()) {
    // 使用当前配置作为本次退避下限。
    const auto backoff = config_.retry_backoff();
    // 按纳秒追加基础时长的百分之零至九十九，分散并发重试。
    const auto jitter = std::chrono::nanoseconds(backoff.count() * (folly::Random::rand32() % 100) / 100);
    // 从归并失败结果时起计时，之后由轮询检查到期条件。
    it->second.retryAt = BootClock::now() + std::chrono::nanoseconds(backoff) + jitter;
  }
}

// 按单个分片的本地状态选择本轮探测、变更或继续等待。
void DirectoryController::prepare(uint32_t shard, std::vector<DueProbe> &probes, std::vector<Transition> &transitions) {
  // Shared with permit refresh: no extra kv read per shard per round. A shard
  // that was never observed never authorizes a transition.
  // 即使授权已过期也可取观察，控制事务会重新检查实例。
  const auto observed = view_.observe(shard);
  // 没有观察依据时既不探测也不提交变更。
  if (!observed.valid) return;
  // 缺键与显式旁路都表示无需再跟踪服务实例。
  if (!observed.control || observed.control->mode == Control::Mode::Bypass) {
    // 仅从跟踪状态退出时请求刷新，避免每轮都为旁路分片读库。
    if (states_.erase(shard)) refreshPending_ = true;
    // 旁路记录即使保留旧描述符也不能再用来探测。
    return;
  }

  // 此后只处理有服务实例的记录。
  const auto &control = *observed.control;
  // 复制本次观察的目标，后续快照发布不会改变已安排的请求。
  const auto descriptor = control.descriptor;
  // 按逻辑分片定位进度，首次跟踪时创建空状态。
  auto &s = states_[shard];
  // 完整描述符不一致时不能沿用旧实例的退役决定。
  if (s.descriptor != descriptor) {
    // 同时清空失败时间、退避、提交标记和安全等待。
    s = State{};
    // 后续探测结果必须与这个目标匹配。
    s.descriptor = descriptor;
  }
  // 用同一时刻判断本轮退避与探测是否到期。
  const auto now = BootClock::now();
  // 控制操作失败后的冷却期内暂不安排此分片的工作。
  if (now < s.retryAt) return;

  // 即使本机未发起退役，也可接手已观察到的排空，无需重新累计探测失败。
  if (control.mode == Control::Mode::Drain || s.deactivation) {
    // 首次创建绑定描述符的上下文，安全计时要等控制库确认。
    if (!s.deactivation) s.deactivation.emplace(descriptor);
    // The first step confirms DRAIN from FDB. Until its deadline, subsequent
    // rounds keep probing other shards instead of awaiting a safety sleep.
    // 首次确认或等待到期才安排事务，中间轮次继续处理其他分片。
    if (s.deactivation->ready()) transitions.push_back(Transition{shard, descriptor, true});
  // 先前提交的排空结果尚未从观察中确认。
  } else if (s.submitted) {
    // Unknown submissions must be reconciled even if networking has recovered.
    // 再次调用幂等排空操作，避免丢失应答后恢复到普通探测。
    transitions.push_back(Transition{shard, descriptor, false});
  // 只有未进入退役流程且到了探测时间的实例才入批。
  } else if (now >= s.nextProbe) {
    // 以安排探测的时间为起点，慢应答不额外推迟下次探测。
    s.nextProbe = now + std::chrono::nanoseconds(config_.probe_interval());
    // 连同实例描述符保存分片号，供按序回填结果。
    probes.push_back(DueProbe{shard, descriptor});
  }
}

// 将探测应答转化为连续失败窗口和本轮新增的退役请求。
void DirectoryController::applyProbes(const std::vector<DueProbe> &probes,
                                      const Result<std::vector<Result<Void>>> &rpc,
                                      std::vector<Transition> &transitions) {
  // A batch-level failure (transport, short response) fails every probed shard:
  // the batch is per server group, so that is exactly the node-level outcome.
  // RpcDirectory 已把单个地址组的错误填到对应项，只有外层失败或总数不符才判本轮所有探测失败。
  const bool rpcBatch = rpc && rpc->size() == probes.size();
  // 按发出顺序配对结果，不依赖各节点应答先后。
  for (size_t index = 0; index < probes.size(); ++index) {
    // 保留发出时的目标用于核查当前状态。
    const auto &probe = probes[index];
    // 短路检查避免在整批失败或长度异常时索引结果。
    const bool rpcOk = rpcBatch && (*rpc)[index];
    // 只查找已有状态，迟到的应答不能创建跟踪项。
    auto it = states_.find(probe.shard);
    // 已停止跟踪的分片无需更新失败窗口。
    if (it == states_.end()) continue;
    // 后续计时与提交决定都写入该分片的跨轮状态。
    auto &s = it->second;
    // 旧目标的失败不能计入新描述符的连续失败时长。
    if (s.descriptor != probe.descriptor) continue;
    // 只有本项探测成功才能中断连续失败。
    if (rpcOk) {
      s.failedSince.reset();
    } else {
      // 等全部地址组返回后才记首次失败，先返回的组也从此处起算。
      if (!s.failedSince) s.failedSince = BootClock::now();
    }

    // 首次触发只在归并探测结果时判断，两个探测之间即使已过阈值也不提交。
    const bool submit =
        s.submitted || (s.failedSince && BootClock::now() - *s.failedSince >=
                                             std::chrono::nanoseconds(config_.retire_after_probe_failure()));
    if (submit) {
      // 在异步提交前记录决定，即使事务结果未知也能重试。
      s.submitted = true;
      // 本轮直接追加排空任务，不再等一个探测周期。
      transitions.push_back(Transition{probe.shard, probe.descriptor, false});
    }
  }
}

// 推进一次控制事务，用布尔结果区分已旁路与仍需后续轮次。
CoTryTask<bool> DirectoryController::runTransition(const Transition &transition) {
  // 已进入排空确认流程时使用分片保存的等待上下文。
  if (transition.deactivate) {
    // The continuation retains its fresh DRAIN confirmation across rounds and
    // errors. No safety wait blocks this round.
    // 独立读确认同一实例处于排空后才起算安全等待，若已旁路则直接完成。
    auto completed = co_await store_.tryDeactivate(*states_.at(transition.shard).deactivation);
    // 读写失败交由本轮统一退避，保留已确认的截止点。
    CO_RETURN_ON_ERROR(completed);
    // 空结果表示安全等待尚未结束，此轮无需阻塞。
    if (!*completed) co_return false;
    bypassCompleted.addSample(1);
    // 确认旁路后允许汇总阶段删除分片状态。
    co_return true;
  }

  // The submit is sticky before this coroutine is awaited, so an unknown response
  // is reconciled by a later round instead of being lost.
  // 控制库复核目标后把激活改为排空，只写实例可直接旁路。
  auto changed = co_await store_.drain(transition.descriptor);
  // 提交失败或结果未知时保留提交标记，稍后再核对。
  CO_RETURN_ON_ERROR(changed);
  drainSubmitted.addSample(1);
  // 返回排空时保留提交标记，若下轮仍观察到同一目标在服务，就再次调用 drain。
  co_return changed->mode == Control::Mode::Bypass;
}

// 一轮串行组织探测和结果归并，独立分片的控制事务可并行。
CoTryTask<void> DirectoryController::pollOnce() {
  // 原子抢占整轮执行权，重入者立即返回拒绝且不接触状态表。
  if (polling_.test_and_set()) co_return makeError(RPCCode::kRequestRefused, "control round already running");
  // 所有退出路径都释放占用标记，包括末尾刷新失败的早退。
  SCOPE_EXIT { polling_.clear(); };

  // 先完成所有分片的结果归并，再返回遇到的控制错误。
  Status error = Status::OK;
  // 保存本轮到期的探测，顺序与最终应答下标一致。
  std::vector<DueProbe> probes;
  // 合并已有退役进度和本轮探测触发的新排空请求。
  std::vector<Transition> transitions;

  // Phase 1: advance every shard to its next I/O point. This only reads the
  // permit snapshot held in memory; no kv or network access happens here.
  // 每片单独调用 observe，周期刷新可能在两片之间换代，写控制记录前还须复核目标。
  for (uint32_t shard = 0; shard < Layout::shardCount(); ++shard) prepare(shard, probes, transitions);

  // Phase 2: one probe RPC per server for the whole round. The batch groups by
  // server address, so each node is contacted once instead of once per shard.
  // 没有到期探测时仍要执行已排队的控制事务。
  if (!probes.empty()) {
    // 单独组装目录接口需要的描述符，保留原探测列表供归并。
    std::vector<ShardDescriptor> descriptors;
    descriptors.reserve(probes.size());
    // 维持原顺序，便于将每项成功或失败对应回分片。
    for (const auto &probe : probes) descriptors.push_back(probe.descriptor);
    // 等目录按地址分批探测并把应答恢复到输入顺序。
    auto rpc = co_await directory_.probeBatch(std::move(descriptors));
    // Phase 3: a continuous failure window crossing becomes a DRAIN.
    // 探测错误进入分片计时器，不会直接中止整个轮次。
    applyProbes(probes, rpc, transitions);
  }

  // Phase 4: run every due shard's control I/O concurrently. Safety waits live
  // in per-shard continuations, so probes keep running while they elapse.
  // 等所有变更协程退出后再统一修改状态表结构。
  auto recordResult = [&](uint32_t shard, const Result<bool> &result) {
    // 单片错误只推迟该片，不阻止其他分片完成旁路。
    if (!result) {
      // 计算下轮允许重试的最早时刻。
      backoff(shard);
      // 多项失败时保存按结果顺序遇到的最后一个错误。
      error = result.error();
    // 只有明确旁路才清理状态，等待中的分片保留上下文。
    } else if (*result) {
      // 移除已完成的计时与退役信息。
      states_.erase(shard);
      // 记录本轮结束前需要主动更新许可。
      refreshPending_ = true;
    }
  };
  // 每个变更独占其分片的上下文，任务列表与变更列表同序。
  std::vector<CoTryTask<bool>> tasks;
  tasks.reserve(transitions.size());
  // 创建借用变更条目的协程，汇合前保持列表不变。
  for (const auto &transition : transitions) tasks.push_back(runTransition(transition));
  // 并发执行并等待全部返回，避免提前删除仍被任务引用的状态。
  auto results = co_await folly::coro::collectAllRange(std::move(tasks));
  // 按输入下标归并，即使前项失败也处理后续成功项。
  for (size_t index = 0; index < results.size(); ++index) recordResult(transitions[index].shard, results[index]);

  // 本轮确认旁路或上轮刷新失败都要求再取完整视图。
  if (refreshPending_) {
    // Refresh permits right away so blocked writers can re-route without
    // waiting for the periodic refresh. On failure the flag stays set and the
    // next round retries.
    // 刷新错误优先返回，早退使待刷新标记跨轮保留。
    CO_RETURN_ON_ERROR(co_await view_.refresh());
    // 读取成功后才清除请求，写方下次取许可可看到最新发布结果。
    refreshPending_ = false;
  }
  // 刷新成功仍需报告其他分片的控制事务错误。
  if (!error.isOK()) co_return makeError(error);
  // 本轮完成不代表所有分片都已结束安全等待。
  co_return Void{};
}
}  // namespace hf3fs::meta_cache_directory::client
