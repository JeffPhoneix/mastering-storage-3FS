#pragma once

#include <atomic>
#include <folly/fibers/Semaphore.h>
#include <functional>
#include <memory>
#include <optional>

#include "common/utils/BackgroundRunner.h"
#include "meta_cache_directory/common/ControlStore.h"
#include "meta_cache_directory/server/DirectoryShard.h"
#include "meta_cache_directory/server/FdbHealth.h"
#include "meta_cache_directory/server/MetaCacheDirectoryConfig.h"

namespace hf3fs::meta_cache_directory::server {

// One serial control loop per logical shard, including startup and shutdown:
// Standby -> Installing -> WriteOnly -> Active -> Drain -> Standby (or Stopped).
// Every round reads FDB, even during standby and safety waits. An incarnation
// keeps its identity across unknown results; retirement fences it before a new
// identity can be installed. The physical table and registrations survive.
// 一个对象只推进一个逻辑分片的控制记录，物理表可由多个对象共享。
class ShardLifecycle {
 public:
  // 本地阶段还包括待命、安装中和已停止，不能直接当作控制库中的服务模式。
  enum class Phase { Standby, Installing, WriteOnly, Active, Drain, Stopped };

  // 外部退役诊断同时保留本地候选和触发退役的观测。
  struct RetirementEvent {
    // 本轮一直使用的实例、分片及远程表描述。
    ShardDescriptor descriptor;
    // 转入排空前的本地阶段，用于区分只写与已激活。
    Phase phase;
    // 控制键缺失时为空，否则保留观测到的模式和实例。
    std::optional<Control> observed;
  };
  // Diagnostics are replaceable in tests so recovery is exercised in Debug as
  // well. The production default reports DFATAL; there is no configuration bypass.
  // 诊断回调接收本次事件的借用引用，默认实现记录严重异常。
  using RetirementReporter = std::function<void(const RetirementEvent &)>;

  // 接管表引用并借用节点的控制库、健康快照和配置，未指定回调时使用默认诊断。
  ShardLifecycle(std::shared_ptr<DirectoryShard> table,
                 uint32_t shard,
                 ControlStore &control,
                 FdbHealth &health,
                 const MetaCacheDirectoryConfig &config,
                 RetirementReporter reporter = {});

  // 返回控制键及服务路由共同使用的逻辑编号。
  uint32_t shard() const { return shard_; }
  // 提供表的共享引用，供服务器构造请求分派映射。
  const std::shared_ptr<DirectoryShard> &table() const { return table_; }
  // 原子读取只用于观察阶段，不同步其余迁移上下文。
  Phase phase() const { return phase_.load(std::memory_order_relaxed); }
  // 从表中复制当前分片描述符，已取得的副本不会随重新安装改变。
  ShardDescriptor descriptor() const { return table_->descriptor(shard_); }

  // A single nonblocking lifecycle round, also exposed for deterministic tests.
  // Concurrent rounds are refused. Only this flow changes lifecycle state.
  // 尝试推进一轮，成功也可能仍在等待安全窗口，并发进入会被拒绝。
  CoTryTask<void> reconcileOnce();
  // Registration cleanup has no health/lifecycle decisions and may run independently.
  // 按配置清理本片过期登记，待命期间也要为共表写者释放计数。
  CoTask<void> recover();
  // Call after RPC listeners are ready. Startup uses the same control loop as
  // recovery, but only a retired incarnation waits before reinstalling.
  // Dependencies must survive runner.stopAll().
  // 监听启动后注册常驻控制循环和周期扫描，任一注册失败都返回假。
  bool startBackground(BackgroundRunner &runner);
  // Wake the lifecycle loop to retire its last candidate, then exit. Call before
  // runner.stopAll(): cancellation must not abandon unknown control submissions.
  // 只设置停止意图并唤醒循环，调用方仍需等待后台任务退出。
  void stopping();

 private:
  // 在检查周期、失败重试和外部唤醒之间调度控制轮次。
  CoTask<void> run();
  // 尝试发布固定候选，首次接管时还可排空基线中的旧实例。
  CoTryTask<void> install();
  // 继续同一退役屏障和安全等待，确认后才允许待命或停止。
  CoTryTask<void> finishRetirement();
  // 一次性冻结当前候选并放弃尚未完成的激活意图。
  void beginRetirement(const std::optional<Control> &current);
  // 切换本地阶段并同步新旧阶段的观测值。
  void setPhase(Phase phase);
  // 仅对服务期间非计划失去控制记录的情况发出诊断。
  void reportExternalRetirement(const std::optional<Control> &current);
  // 根据上次迁移失败时刻和当前配置判断是否允许再试。
  bool transitionDue() const;
  // 保存失败时刻或清除退避，成功等待也会清除上次错误。
  void transitionFinished(bool success);

  // 持有物理表，跨退役保留注册内存和仍待完成的登记。
  std::shared_ptr<DirectoryShard> table_;
  // 固定逻辑编号，决定每轮读哪个控制键和扫描哪组登记。
  const uint32_t shard_;
  // 借用服务器控制存储，所有异步事务结束前必须有效。
  ControlStore &control_;
  // 与本节点其他分片共享最近成功读取的时间。
  FdbHealth &health_;
  // 借用热更新配置，控制和恢复各自按轮次读取参数。
  const MetaCacheDirectoryConfig &config_;
  // 保存外部退役事件接收者，计划停机时不调用。
  RetirementReporter reporter_;
  // 固定候选描述符和首次观察的基线身份，结果未知时不得重置。
  ControlStore::Startup startup_;
  // 安装确认时可先创建空进度，tryActivate 另读到本实例只写后才固定激活期限。
  std::optional<ControlStore::Activation> activation_;
  // 绑定本候选的退役进度，包括未确认提交的屏障及排空等待。
  std::optional<ControlStore::Retirement> retirement_;
  // 首次接管时跨轮保留旧实例的排空期限，停机转入自身退役时丢弃。
  std::optional<ControlStore::Deactivation> takeover_;
  // Initial startup has no retirement to cool down from.
  // 从开始退役而非退役完成时计算重新安装延迟，首次启动为空。
  std::optional<BootTime> retiredAt_;
  // Migration retries back off independently of the same loop's health reads.
  // Keep the failure time so hot updates apply without restarting the wait.
  // 只限制下一次迁移尝试，轮首读库失败不会重置它，读到已激活则可直接解除退避。
  std::optional<BootTime> transitionFailedAt_;
  // Preserve one startup takeover at a fixed baseline. Later incarnations only
  // acquire an empty/BYPASS slot; they never preempt another serving process.
  // 只有初次候选可驱逐固定基线实例，之后只竞争空缺。
  bool initialTakeover_ = true;
  // 由停机线程设置，控制循环和登记扫描分别检查。
  std::atomic<bool> stopping_ = false;
  // 原子占用启动资格，防止重复安排同片后台任务。
  std::atomic<bool> started_ = false;
  // 在挂起期间仍独占本轮迁移上下文，退出时由作用域守卫清除。
  std::atomic_flag reconciling_ = ATOMIC_FLAG_INIT;
  // 初始待命表示尚无需要隔离的安装尝试。
  std::atomic<Phase> phase_{Phase::Standby};
  // 初始无通知，配置变更和停止请求可提前结束定时等待。
  folly::fibers::Semaphore wake_{0};
  // Destroy the guard before the callback's referenced state.
  // 最后声明以最先注销回调，避免回调访问已销毁的信号量。
  std::unique_ptr<config::ConfigCallbackGuard> configGuard_;
};

}  // namespace hf3fs::meta_cache_directory::server
