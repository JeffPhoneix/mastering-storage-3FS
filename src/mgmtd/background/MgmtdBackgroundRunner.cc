#include "MgmtdBackgroundRunner.h"

#include <folly/logging/xlog.h>

#include "MgmtdChainsUpdater.h"
#include "MgmtdClientSessionsChecker.h"
#include "MgmtdHeartbeatChecker.h"
#include "MgmtdHeartbeater.h"
#include "MgmtdLeaseExtender.h"
#include "MgmtdMetricsUpdater.h"
#include "MgmtdNewBornChainsChecker.h"
#include "MgmtdRoutingInfoVersionUpdater.h"
#include "MgmtdTargetInfoLoader.h"
#include "MgmtdTargetInfoPersister.h"
#include "common/utils/BackgroundRunner.h"
#include "mgmtd/service/MgmtdConfig.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 由 MgmtdOperator 在构造共享状态之后创建各任务，此时尚未提交协程。
MgmtdBackgroundRunner::MgmtdBackgroundRunner(MgmtdState &state, SerdeCtxCreator ctxCreator)
    // 保留对同一份服务状态的引用，使后台变化可被请求路径读取。
    : state_(state) {
  // 环境没有后台执行器时保持所有任务指针为空。
  if (state_.env_->backgroundExecutor()) {
    // 各周期循环共用执行器组和停止信号，彼此可并发执行。
    backgroundRunner_ = std::make_unique<BackgroundRunner>(*state_.env_->backgroundExecutor());
    // 把出站 RPC 工厂移交给发送器，等发现远端主节点再创建上下文。
    heartbeater_ = std::make_unique<MgmtdHeartbeater>(state_, std::move(ctxCreator));
    // 让租约任务独立持有首轮完成信号。
    leaseExtender_ = std::make_unique<MgmtdLeaseExtender>(state_);
    // 把链重算接到心跳更新的目标状态上。
    chainsUpdater_ = std::make_unique<MgmtdChainsUpdater>(state_);
    // 会话清理直接访问续期请求写入的分片表。
    clientSessionsChecker_ = std::make_unique<MgmtdClientSessionsChecker>(state_);
    // 超时检查读取与心跳接收路径共享的热数据。
    heartbeatChecker_ = std::make_unique<MgmtdHeartbeatChecker>(state_);
    // 为新链引导期结束后的目标刷新创建独立任务。
    newBornChainsChecker_ = std::make_unique<MgmtdNewBornChainsChecker>(state_);
    // 路由变化可先置位，留给此任务合并升版。
    routingInfoVersionUpdater_ = std::make_unique<MgmtdRoutingInfoVersionUpdater>(state_);
    metricsUpdater_ = std::make_unique<MgmtdMetricsUpdater>(state_);
    // 目标位置写回与链重算分开调度。
    targetInfoPersister_ = std::make_unique<MgmtdTargetInfoPersister>(state_);
    // 加载器跨轮保留进度所属的任期。
    targetInfoLoader_ = std::make_unique<MgmtdTargetInfoLoader>(state_);
  }
}

// 外层操作入口在析构时已等待停止，这里按成员所有权释放各任务。
MgmtdBackgroundRunner::~MgmtdBackgroundRunner() {}

// 启动时先等首轮续租，减少本机尚未装载数据就收到主节点请求的机会。
void MgmtdBackgroundRunner::start() {
  // 只有构造时拿到执行器才有可启动的任务。
  if (backgroundRunner_) {
    // 先提交续租循环，调度器会等待本轮协程返回才进入下一轮。
    backgroundRunner_->start(
        "extendLease",
        // 每轮重新创建协程，同一任务串行更新租约槽。
        [this] { return leaseExtender_->extend(); },
        // 每轮结束重新取间隔，按本轮起点计时，零间隔会结束循环。
        state_.config_.extend_lease_interval_getter());

    // Wait for the first lease-extend round before starting the other
    // background tasks and before the server starts accepting: a
    // lease-winning restart writes the FDB lease record before its state is
    // loaded, so requests pointed at it by other mgmtds would all be answered
    // NotPrimary. Bounded so an FDB outage cannot block startup.
    // 启动线程只按当前配置等待两个续租周期。
    auto timeout = state_.config_.extend_lease_interval() * 2;
    // 首轮报错也会发信号，等待超时则继续启动其余任务，不取消仍在执行的续租。
    if (!leaseExtender_->waitFirstRound(timeout)) {
      XLOGF(CRITICAL, "First lease-extend round did not complete within {}", timeout);
    }

    // 用状态检查周期扫描客户端会话，过期判定另用会话超时配置。
    backgroundRunner_->start(
        "checkClientSessions",
        [this] { return clientSessionsChecker_->check(); },
        state_.config_.check_status_interval_getter());
    // 定期移出已过引导期的新链，触发后续链检查。
    backgroundRunner_->start(
        "checkNewBornChains",
        [this] { return newBornChainsChecker_->check(); },
        state_.config_.check_status_interval_getter());
    // 独立扫描节点和目标，检查频率与心跳失效阈值分别配置。
    backgroundRunner_->start(
        "checkHeartbeat",
        [this] { return heartbeatChecker_->check(); },
        state_.config_.check_status_interval_getter());
    // 各管理节点都调度发送任务，由发送器按本轮租约判断是否发往远端。
    backgroundRunner_->start(
        "sendHeartbeat",
        [this] { return heartbeater_->send(); },
        state_.config_.send_heartbeat_interval_getter());
    // 按链更新周期让目标变化进入链重算。
    backgroundRunner_->start(
        "updateChains",
        // 首次以注册任务的时刻为界，此后只在扫描成功时推进，失败后仍会检查同一段时间内的变化。
        [this, lastUpdateTs = SteadyClock::now()]() mutable { return chainsUpdater_->update(lastUpdateTs); },
        state_.config_.update_chains_interval_getter());
    // 定期消费路由变化标记，多次状态变动可共用一次版本提交。
    backgroundRunner_->start(
        "bumpRoutingInfoVersion",
        [this] { return routingInfoVersionUpdater_->update(); },
        state_.config_.bump_routing_info_version_interval_getter());
    backgroundRunner_->start(
        "updateMetrics",
        [this] { return metricsUpdater_->update(); },
        state_.config_.update_metrics_interval_getter());
    // 按写回周期提交待保存的目标位置。
    backgroundRunner_->start(
        "persistTargetInfo",
        [this] { return targetInfoPersister_->run(); },
        state_.config_.target_info_persist_interval_getter());
    // 按加载周期检查当前任期是否还需要从存储补齐目标位置。
    backgroundRunner_->start(
        "loadTargetInfo",
        [this] { return targetInfoLoader_->run(); },
        state_.config_.target_info_load_interval_getter());
  }
}

// 停止时让持有本对象指针的各个闭包先退出。
CoTask<void> MgmtdBackgroundRunner::stop() {
  // 未创建调度器时没有在途循环需要等待。
  if (backgroundRunner_) {
    // 先禁止新任务并请求取消，再等各循环释放任务和间隔回调后将计数减到零。
    co_await backgroundRunner_->stopAll();
  }
}
}  // namespace hf3fs::mgmtd
