#include "ControlView.h"

#include <folly/ScopeGuard.h>
#include <folly/experimental/coro/BlockingWait.h>

#include "common/kv/WithTransaction.h"
#include "common/monitor/Recorder.h"
#include "common/utils/MagicEnum.hpp"
#include "fdb/FDBRetryStrategy.h"

namespace hf3fs::meta_cache_directory::client {
namespace {
monitor::CountRecorder refreshSucceeded("meta_cache_directory.client.control_refresh_succeeded");
monitor::CountRecorder refreshRetried("meta_cache_directory.client.control_refresh_retried");
monitor::CountRecorder refreshVersionFailed("meta_cache_directory.client.control_refresh_failed",
                                            monitor::TagSet{{monitor::TagKey::kTag, "read_version"}});
monitor::CountRecorder refreshControlsFailed("meta_cache_directory.client.control_refresh_failed",
                                             monitor::TagSet{{monitor::TagKey::kTag, "read_controls"}});
monitor::LatencyRecorder refreshLatency("meta_cache_directory.client.control_refresh_latency");
}  // namespace

// 等周期回调放弃对本对象的引用后再销毁成员。
ControlView::~ControlView() { folly::coro::blockingWait(stop()); }

// 启动首读、周期刷新和退役后的立即刷新都经此处发布。
CoTryTask<void> ControlView::refresh() {
  // 在取得读版本前固定起点，重试取得的新版本也沿用这一时刻计算许可期限。
  const auto started = BootClock::now();
  // 无论读取失败还是发布成功，耗时都包含全部尝试。
  SCOPE_EXIT { refreshLatency.addSample(BootClock::now() - started); };
  // All shards share one fresh snapshot and one range scan. Never reuse a
  // business transaction. The refresh only reads, so retryable errors (e.g.
  // cluster_version_changed while the FDB client connects at startup) are
  // retried; every retry resets the transaction and takes a new read version.
  // Permits are still timed from `started`, so retries only shorten them.
  // Other failures abort the whole refresh; old permits age out.
  // Maybe-committed retries must be allowed: on a real FDB transaction the
  // strategy classifies the native error code, and FDB counts
  // cluster_version_changed as maybe committed. With nothing to commit, retrying
  // it is always safe.
  // 记录最后一次尝试失败时是否尚未取得读版本。
  bool versionFailed = false;
  // 每次进入事务体才算一次实际尝试。
  size_t attempts = 0;
  // 单独创建控制事务，避免沿用业务事务的旧读版本。
  auto txn = store_.newTransaction();
  // 只重试策略认可的事务错误，配置和后续发布检查不在重试范围内。
  auto read =
      // 只读操作可安全重试提交结果不明类错误，仍受次数和退避限制。
      co_await kv::WithTransaction(kv::FDBRetryStrategy({retry_.maxBackoff, retry_.maxRetries, true}))
          .run(
              // 选择只读事务接口，刷新无需提交任何写入。
              static_cast<kv::IReadOnlyTransaction &>(*txn),
              // 重试重新进入整个事务体，不能沿用前一轮取得的版本。
              [&](kv::IReadOnlyTransaction &txn) -> CoTryTask<std::pair<int64_t, std::vector<std::optional<Control>>>> {
                // 后置递增让首次进入不计为重试。
                if (attempts++) refreshRetried.addSample(1);
                // 先固定本次扫描所用的事务读版本。
                auto version = co_await txn.getReadVersion();
                // 每次覆盖失败阶段，避免把后续扫描错误归到早先的取版本失败。
                versionFailed = !version;
                // 取版本失败即交回事务框架判定能否重试。
                CO_RETURN_ON_ERROR(version);
                // 在同一版本扫描控制键，结果按分片号定位并保留缺失槽。
                auto controls = co_await store_.readAll(txn);
                // 扫描失败不能用部分记录替换现有授权。
                CO_RETURN_ON_ERROR(controls);
                // 版本与记录一并交给发布阶段，避免跨尝试混用。
                co_return std::pair{*version, std::move(*controls)};
              });
  // 预算耗尽或错误不可重试时保留旧快照。
  if (!read) {
    // 最后一次取版本失败才记入版本错误，策略初始化失败也会落入另一项。
    (versionFailed ? refreshVersionFailed : refreshControlsFailed).addSample(1);
    // 上层可决定中止启动或留待下一轮刷新。
    co_return makeError(std::move(read.error()));
  }
  // 以下只消费成功尝试的版本和整组记录。
  auto &[version, controls] = *read;
  // 在发布锁外构造独立快照，读者不会见到半填充的数组。
  auto next = std::make_shared<Snapshot>();
  // 每轮只采样一次跳过写栅栏的配置，统一检查所有分片。
  const bool bypassRequired = bypassRequired_ && bypassRequired_();
  // 引擎返回负读版本会触发致命检查，不能把它当作尚未发布的初始版本。
  next->version = int64_t(requireCacheVersion(version));
  // 保留发起时刻，以便同版本竞争时排除迟到的旧请求。
  next->started = started;
  // 所有许可共用同一截止点，刷新过慢时可能发布即过期。
  const auto deadline = started + std::chrono::nanoseconds(store_.permitTTL());
  // 遍历整个布局，缺键的分片也需要生成旁路许可。
  for (uint32_t shard = 0; shard < controls.size(); ++shard) {
    // 引用本槽便于把存在的记录移入只读共享对象。
    auto &control = controls[shard];
    // 跳过写栅栏时发现非旁路记录即终止，版本落后的刷新也要在比较版本前通过此检查。
    XLOGF_IF(FATAL,
             bypassRequired && control && control->mode != Control::Mode::Bypass,
             "unsafe_skip_bypass_write_fences is enabled but cache shard {} is {}",
             shard,
             magic_enum::enum_name(control->mode));
    // 先建立控制器可长期查询的观察，再从中派生限时许可。
    auto &observation = next->observations[shard];
    // 观察时间与许可使用同一刷新起点。
    observation.started = started;
    // 缺键也是明确观察结果，不能与从未扫描混淆。
    observation.valid = true;
    // 只为存在的控制记录分配共享存储。
    if (control) observation.control = std::make_shared<const Control>(std::move(*control));
    // 缺键也发放限时许可，写方可据此旁路，校验器则找不到可读实例。
    next->permits[shard] = Permit{deadline, observation.control};
  }
  {
    // 把比较与发布放在同一临界区，避免并发刷新都按旧基线覆盖。
    std::lock_guard lock(publishMutex_);
    // 加锁后直接取全局最新代，绕开线程缓存。
    auto current = snapshot_.load();
    // Equal snapshot versions renew by request start, never by response arrival.
    // 较高读版本优先，即使其许可更早到期，只有同版本才比较刷新起点。
    if (next->version > current->version || (next->version == current->version && next->started > current->started)) {
      // 一次原子替换同时更新所有观察和许可。
      snapshot_.store(std::move(next));
      // 先发布指针再递增代号，通知线程在下次查询时换代。
      generation_.fetch_add(1, std::memory_order_release);
    }
  }
  // 迟到的读取也算成功，但不会倒退已发布的视图。
  refreshSucceeded.addSample(1);
  // 成功仅表示本次读取完成，调用者应从视图取得最终许可。
  co_return Void{};
}

// 由调用方提供执行器，周期任务独立于启动时的首次读取。
bool ControlView::start(CPUExecutorGroup &executor) {
  // 拒绝重复调度和无法产生有效许可的寿命配置。
  if (runner_ || store_.permitTTL() <= 0_ns) return false;
  // 后台循环持有捕获本对象的回调，停止前须保留执行器。
  runner_ = std::make_unique<BackgroundRunner>(executor);
  // 返回任务调度结果，首轮读取由 CacheClient 在启动前等待。
  return runner_->start(
      "CacheControlView",
      [this]() -> CoTask<void> {
        // 每轮等待全量刷新结束，周期任务自身不会重叠刷新。
        auto result = co_await refresh();
        // 本轮失败只记录告警，旧许可自然过期，之后仍可再读。
        if (!result) XLOGF(WARN, "Cache control record refresh failed: {}", result.error());
      },
      // 后台循环从本轮起点算起，刷新耗时已达许可寿命的三分之一时不再额外睡眠。
      [this] { return Duration(std::chrono::nanoseconds(store_.permitTTL().count() / 3)); });
}

// 停止周期任务，无需清空已被其他协程持有的快照。
CoTask<void> ControlView::stop() {
  // 未启动或已停止时无需等待。
  if (runner_) {
    // 请求取消并等待后台任务释放捕获的回调。
    co_await runner_->stopAll();
    // 循环退出后再销毁调度器，解除重复启动检查。
    runner_.reset();
  }
}
}  // namespace hf3fs::meta_cache_directory::client
