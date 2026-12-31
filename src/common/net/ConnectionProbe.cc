#include "common/net/ConnectionProbe.h"

#include <algorithm>
#include <folly/Random.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/Sleep.h>

#include "common/monitor/Recorder.h"
#include "common/net/IOWorker.h"
#include "common/serde/ClientContext.h"
#include "common/serde/Echo.h"

namespace hf3fs::net {
namespace {

// 每次进入回显调用前开始计时，结束时按 RPC 状态归类。
monitor::OperationRecorder probeRecorder("common.net.connection_probe", std::nullopt, true);
// 只统计达到连续失败阈值后主动发起的失效操作。
monitor::CountRecorder invalidatedRecorder("common.net.connection_probe.invalidated");

// 探测只覆盖出站 RDMA 连接，两项记录共用这一维度。
const monitor::TagSet rdmaTags = monitor::instanceTagSet("rdma");

}  // namespace

// 将探测循环调度到客户端选定的后台执行器。
void ConnectionProbe::start(folly::Executor &executor) {
  // 已有任务时避免重复启动，停机后也不再复用已取消的令牌。
  if (!future_.valid() && !cancel_.isCancellationRequested()) {
    // 保存整个循环的完成句柄，供客户端关闭收发线程前等待。
    future_ = co_withCancellation(cancel_.getToken(), run()).scheduleOn(&executor).start();
  }
}

// 先通知循环停止，再等待可能仍占用连接的回显返回。
void ConnectionProbe::stopAndJoin() {
  // 取消可打断轮间睡眠，已通过发送前检查的任务仍可能发出回显。
  cancel_.requestCancellation();
  // 客户端启动中途失败时可能根本没有投递探测任务。
  if (future_.valid()) {
    // 直到本轮子任务全部退出后，调用方才能拆除探测依赖的执行器。
    future_.wait();
  }
}

// 串行调度各轮探测，让同一连接的失败次数按轮次顺序累积。
CoTask<Void> ConnectionProbe::run() {
  // 失败表随循环协程跨越多次挂起，子任务只接收各自的计数副本。
  FailureMap failures;
  // 用上次观察到的开关状态识别首次启用和关闭后的再次启用。
  bool enabled = false;
  // 调度依据是上一轮开始时刻，耗时较长的探测会抵扣等待时间。
  auto lastRound = RelativeTime::now();
  // 基准间隔乘以此系数得到下次起点相对上次起点的偏移。
  double intervalFactor = 1.0;

  // 每次醒来或完成一轮后先检查停机请求，再决定是否继续调度。
  while (!cancel_.isCancellationRequested()) {
    // 单次最多睡一百毫秒，关闭期间也能定期重读开关。
    Duration delay = 100_ms;
    // 观察到关闭时停止发起新轮次，但不退出循环。
    if (!config_.enabled()) {
      // 让下次启用重新选择首轮起点。
      enabled = false;
      // 清除关闭前的连续失败记录，两次轮询之间短暂关闭又开启则可能跳过此处。
      failures.clear();
    } else {
      // 仅在进入启用状态时重设时间基准，避免每次轮询都推迟首轮。
      if (!enabled) {
        // 记住本次切换，使后续轮询沿用同一随机偏移。
        enabled = true;
        // 从观察到启用的时刻开始计算首轮等待时间。
        lastRound = RelativeTime::now();
        // Spread the first round across the interval when clients start together.
        // 首轮在一个基准间隔内随机启动，分散同时启动的客户端流量。
        intervalFactor = folly::Random::randDouble01();
      }
      // 每次重算都读取最新间隔，并保留一毫秒下限。
      auto interval = std::max(config_.interval(), Duration(1_ms));
      // 扣除本轮执行和此前睡眠已消耗的时间，热调间隔也以原起点为准。
      auto remaining = lastRound + interval * intervalFactor - RelativeTime::now();
      // 到期或上一轮已耗尽间隔时立即开始下一轮。
      if (remaining <= Duration::zero()) {
        // 在挂起前记录起点，使轮次耗时计入下一次调度。
        lastRound = RelativeTime::now();
        // 等整轮结束再继续，单个回显的错误码由子任务自行折算为次数。
        auto result = co_await folly::coro::co_awaitTry(probeRound(failures));
        // 整轮抛出异常时无法用完整结果重建失败表。
        if (result.hasException()) {
          // 若此时已请求停机，无论异常来自哪里都不再安排下一轮。
          if (cancel_.isCancellationRequested()) {
            break;
          }
          XLOGF_EVERY_MS(ERR, 1000, "Connection probe round failed: {}", result.exception().what());
          // 丢弃不完整轮次之前的连续记录，避免跨越未知结果累加。
          failures.clear();
        }
        // Keep rounds non-overlapping, with jitter to avoid synchronized bursts.
        // 后续间隔围绕配置值上下浮动约一成，降低周期性流量峰值。
        intervalFactor = folly::Random::randDouble(0.9, 1.1);
        // 立即重算剩余时间，长轮次结束后无需额外固定睡眠。
        continue;
      }
      // 若距下轮不足一百毫秒，只等到预计起点。
      delay = std::min(delay, remaining);
    }
    // Poll hot-updated settings even while disabled, without a callback that could
    // outlive the client. Unlike a zero-interval BackgroundRunner this can re-enable.
    // 挂起期间让出后台执行器，取消引起的异常由下方统一判断。
    auto slept = co_await folly::coro::co_awaitTry(folly::coro::sleep(delay));
    // 睡眠异常会结束循环，包括停机时收到的取消。
    if (slept.hasException()) {
      break;
    }
  }
  // 循环返回后启动时保存的句柄就绪，停机等待可以结束。
  co_return Void{};
}

// 按快照顺序收集各连接的新计数，避免并发任务争写失败表。
CoTask<void> ConnectionProbe::probeRound(FailureMap &failures) {
  // 连接管理器逐分片复制未失效连接的地址和弱引用，离开分片锁后再发请求。
  auto snapshot = ioWorker_.snapshotOutcomeTransports();
  // Exclude TCP (including RDMA negotiation connections) before creating tasks.
  // 在分配任务前剔除普通 TCP 连接和用于 RDMA 协商的 TCP 连接。
  std::erase_if(snapshot, [](const auto &ref) { return !ref.addr.isRDMA(); });
  // 子任务的返回值是下一轮应继承的连续失败次数。
  std::vector<CoTask<uint32_t>> tasks;
  // 按筛选后的连接数预留位置，每条连接只创建一个任务。
  tasks.reserve(snapshot.size());
  // 保持任务与快照顺序一致，完成先后不会改变结果归属。
  for (const auto &ref : snapshot) {
    // 按原连接的所有权查找历史，同地址上的其他连接各自计数。
    auto it = failures.find(ref.transport);
    // 新连接从零开始，已有记录按值交给子任务，挂起期间无需持有表迭代器。
    tasks.push_back(probeOne(ref, it == failures.end() ? 0 : it->second));
  }
  // 窗口至少容纳一个任务，等待所有结果后再按输入下标回填。
  auto results = co_await folly::coro::collectAllWindowed(std::move(tasks), std::max(config_.max_concurrency(), 1u));

  // Only this coroutine accesses the map. Rebuilding also drops state for removed
  // connections; weak ownership keys cannot transfer failures to a reused pointer.
  // 只保留本轮返回非零次数的连接，复查后才离池的连接可能在表中多留一轮。
  failures.clear();
  // 按任务输入顺序将每个结果对应回原连接。
  for (size_t i = 0; i < results.size(); ++i) {
    // 成功、跳过和已触发失效的任务均返回零，不再占用表项。
    if (results[i] != 0) {
      // 仅保存弱引用和待累加次数，避免跨轮延长连接寿命。
      failures.emplace(snapshot[i].transport, results[i]);
    }
  }
}

// 在指定连接上完成一次回显，并决定保留失败次数还是让连接失效。
CoTask<uint32_t> ConnectionProbe::probeOne(ConnectionManager::OutcomeTransportRef ref, uint32_t failures) {
  // 保存外层取消令牌，以便在屏蔽取消的回显结束后重新检查停机状态。
  auto cancellation = co_await folly::coro::co_current_cancellation_token;
  // 任务在并发窗口中等候时可能已停机或被热配置关闭。
  if (cancellation.isCancellationRequested() || !config_.enabled()) {
    // 未发送的探测不延续旧失败记录。
    co_return 0;
  }
  // 提升弱引用并核对地址，再在端点分片锁内确认连接仍有效且属于原池。
  auto tr = ioWorker_.acquireOutcomeTransport(ref);
  // 快照可能已经过期，还要核实拿到的实际传输类型。
  if (!tr || !tr->isRDMA()) {
    // 原连接不可用时跳过，不为探测创建替代连接。
    co_return 0;
  }

  // ClientContext only stores tr.get(); keep the strong reference until the RPC
  // completes. Never retry through IOWorker: another connection cannot validate tr.
  // 上下文只借用裸指针，局部强引用让原连接在回显挂起期间仍然存活。
  serde::ClientContext ctx(tr);
  // 直接绑定连接的上下文使用进程默认选项，下面单独覆盖回显的超时和重试次数。
  UserRequestOptions options;
  // 交给传输后才按整毫秒登记响应超时，至少一毫秒，不含等待并发名额的时间。
  options.timeout = std::max(config_.timeout(), Duration(1_ms));
  // 禁止写队列把失败的探测转交其他连接重试，否则无法判断原连接是否可用。
  options.sendRetryTimes = 0;
  // 发送空串，只检查 RPC 返回状态，不比对响应内容。
  serde::echo::Message req{};
  // 从调用前开始计时，排除等待并发名额和核实连接的耗时。
  auto record = probeRecorder.record(rdmaTags);
  // Waiter owns a reference to an item in the RPC coroutine. Drain the call even
  // during shutdown; stop only prevents further probes and failure-driven closes.
  // 等待表借用调用协程中的对象，屏蔽外层取消，让应答、发送失败或超时唤醒调用。
  // 直接绑定传输的调用超时后跳过工作器的 closeIB 和地址降权分支，由下方判断是否失效。
  auto result = co_await co_withCancellation(CancellationToken{}, serde::echo::Service<>::echo(ctx, req, &options));
  // 将正常应答归为成功，保留失败码供统计和失效判断分别使用。
  auto code = result.hasValue() ? StatusCode::kOK : result.error().code();
  // 即使等待期间连接已被移除，也记录本次实际调用的结果。
  record.reportWithCode(code);

  // 回显后复查停机、开关和原连接的池成员身份，分片锁不会一直持有到失效操作。
  if (cancellation.isCancellationRequested() || !config_.enabled() || !ioWorker_.acquireOutcomeTransport(ref)) {
    // 丢弃过期结果，避免把旧连接的失败带入后续轮次。
    co_return 0;
  }
  // 只有超时和发送失败延续计数，服务拒绝和权限错误也会中断连续失败。
  if (code != RPCCode::kTimeout && code != RPCCode::kSendFailed) {
    // A refusal/ACL error is still a round trip. Do not clear shared address/NIC
    // health: other transports may have independently reported a path failure.
    // 只清除此连接的探测历史，不改动同地址其他连接报告的路径故障。
    co_return 0;
  }

  // 回显结束后读取最新阈值，至少为一可避免下方无符号减法下溢。
  auto threshold = std::max(config_.failure_threshold(), 1u);
  // 历史次数尚未包含本次失败，比较阈值减一也能处理运行中调低阈值的情况。
  if (failures >= threshold - 1) {
    XLOGF(WARN, "Connection probe failed {} times, invalidate {}: {}", threshold, tr->describe(), result.error());
    // 记录达到阈值的次数，即使其他线程抢先移除了连接也会计入。
    invalidatedRecorder.addSample(1, rdmaTags);
    // Only this transport is removed. Its existing cleanup handles waiter failure
    // and RDMA path repair; no address-wide drop or new probe-driven connect.
    // 首次置位者摘除原连接，此处不等待读写清理完成。
    // 写侧先解绑可重发的请求，两侧收尾后等待表才以 kTimeout 唤醒仍绑定的请求。
    tr->invalidate();
    // 已发起清理的连接无需再累加失败次数。
    co_return 0;
  }
  // 尚未达到阈值时将本次失败交给轮次协程保存。
  co_return failures + 1;
}

}  // namespace hf3fs::net
