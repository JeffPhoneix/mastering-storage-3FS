#include "MgmtdChainsUpdater.h"

#include "core/utils/ServiceOperation.h"
#include "core/utils/runOp.h"
#include "mgmtd/service/MgmtdState.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
namespace {
// 将一次链扫描及其所有写入批次作为同一个后台操作统计。
struct Op : core::ServiceOperationWithMetric<"MgmtdService", "UpdateChains", "bg"> {
  // 为操作日志提供链更新任务名。
  String toStringImpl() const final { return "UpdateChains"; }

  // 按上次成功扫描的时间和排序开关筛选链，成功时返回新的扫描起点。
  CoTryTask<SteadyTime> handle(MgmtdState &state, SteadyTime lastUpdateTs, bool lastAdjustTargetOrderFlag) {
    // 从选链到发布一直持有写锁，心跳慢路径和管理操作不能改写路由，快速心跳仍可刷新热数据。
    auto writerLock = co_await state.coScopedLock<"UpdateChains">();

    // 多个目标可指向同一条链，按链号去重后每轮只计算一次。
    robin_hood::unordered_set<flat::ChainId> candidateChains;
    // 保存重算后确有变化的完整链记录，供事务和内存发布共用。
    std::vector<flat::ChainInfo> changedChains;
    // 即使链内容不变，目标关键字段的变化也可能需要通知路由读者。
    bool needPromoteRoutingInfoVersion = false;

    // 在扫描前取单调时间，成功后用它划分下一轮要检查的更新。
    auto steadyNow = SteadyClock::now();
    {
      // 持有同一份只读快照，保证目标和所属链来自同一次发布。
      auto dataPtr = state.loadData();
      // 从路由取成员关系和本地状态，心跳时间另存于热数据。
      const auto &ri = dataPtr->routingInfo;

      // 逐个检查目标是否需要重算所属链，同时汇总独立的路由变化。
      for (const auto &[tid, ti] : ri.getTargets()) {
        // Read timestamp from hot data (sole authority).
        // 按目标号查找心跳和后台检查任务共同维护的时间记录。
        auto *h = state.hotData_.findTarget(tid);
        // 无热记录时用默认时间点，避免把缺失本身当成新心跳。
        auto targetSteadyTs = h ? h->getSteadyTs() : SteadyTime{};
        // 只选取严格晚于上次扫描起点的记录，跳过上轮自己写入的同值时间。
        if (targetSteadyTs > lastUpdateTs) {
          // 任一成员更新都可能改变其他副本的公开状态，需按整条链重算。
          candidateChains.insert(ti.base().chainId);
        // 偏好排序从关闭变为开启时，没有新心跳的目标也要参与检查。
        } else if (!lastAdjustTargetOrderFlag && state.config_.try_adjust_target_order_as_preferred()) {
          // 把所属链纳入本轮，避免等待下一次目标更新才尝试调序。
          candidateChains.insert(ti.base().chainId);
        }
        // 独立检查目标的创建、本地状态或节点变化及持久化确认，即使所属链未入选也可能需要升版。
        needPromoteRoutingInfoVersion |= ti.importantInfoChangedTime > lastUpdateTs;
      }

      // 在同一快照上逐链计算，遍历顺序不决定链内副本顺序。
      for (auto chainId : candidateChains) {
        // 跳过受保护或已删除的链，其余链先重算公开状态，全部可服务且有首选顺序时才可能调序。
        dataPtr->appendChangedChains(chainId, changedChains, state.config_.try_adjust_target_order_as_preferred());
      }
    }

    // 没有链记录要写时，单独判断是否仍需提升路由版本。
    if (changedChains.empty()) {
      // 连目标关键字段也没变就直接结束，调用方仍可推进扫描时间。
      if (!needPromoteRoutingInfoVersion) co_return steadyNow;
      // Promote-only (localState/nodeId changed, no chain content change): don't bump
      // versions directly — the heartbeat storm after a mgmtd restart floods this path.
      // Flag routingInfoChanged and let MgmtdRoutingInfoVersionUpdater do one paired bump.
      // 只登记待升版，若其他路由写入未先升版清标记，版本更新任务会合并处理。
      state.rcuUpdateData([](MgmtdData &data) { data.routingInfo.routingInfoChanged = true; });
      // 标记发布即算本轮完成，无需等待版本更新任务执行。
      co_return steadyNow;
    }

    // 批量配置至少按一条链计算，确保循环下标能向前推进。
    size_t updateBatch = std::max(state.config_.update_chains_batch(), 1u);
    // 各批独立提交，内存版本在循环结束前不变，因此每批写入同一个下一版路由号。
    for (size_t first = 0; first < changedChains.size(); first += updateBatch) {
      // 用右开边界截断最后一批，避免访问变更列表末尾之外的记录。
      auto last = std::min(first + updateBatch, changedChains.size());
      // 等待本批事务及其重试结束，期间仍持有服务写锁。
      auto commitRes =
          // 启用写租约校验时先核对主节点、期限和任期，再将路由版本与本批链记录写入同一事务。
          co_await logAndUpdateStoredRoutingInfo(state, *this, [&](kv::IReadWriteTransaction &txn) -> CoTryTask<void> {
            // 仅遍历当前批次，事务重试时按相同边界重写。
            for (size_t idx = first; idx < last; idx++) {
              // 任一链写入报错就退出本次事务回调，交给事务封装判断能否重试。
              CO_RETURN_ON_ERROR(co_await state.store_.storeChainInfo(txn, changedChains[idx]));
            }
            // 回调成功后事务封装才会尝试提交。
            co_return Void{};
          });
      // 本批失败则不发布内存路由，之前已提交的批次不会回滚，扫描时间也不推进。
      CO_RETURN_ON_ERROR(commitRes);
    }

    // 全部提交后在一个路由副本中提升版本、清除待提升标记并应用变更。
    co_await updateMemoryRoutingInfo(state, *this, [&](RoutingInfo &ri) {
      // 同步替换链记录与各成员的公开状态，读者取得新快照时可同时看到两者。
      ri.applyChainTargetChanges(*this, changedChains);
    });

    // Sync hot data for all targets in changed chains.
    // 只刷新本轮实际改动的链，未变链保留原来的目标时间。
    for (const auto &chain : changedChains) {
      // 链内每个成员都用同一个扫描起点，包括未直接触发重算的成员。
      for (const auto &cti : chain.targets) {
        // 直接写回扫描起点也会影响超时判断，期间快速心跳写入的较晚时间可能被覆盖。
        state.hotData_.getOrCreateTarget(cti.targetId).setSteadyTs(steadyNow);
      }
    }

    // 返回与热记录一致的时间，退出协程时释放写锁。
    co_return steadyNow;
  }
};
}  // namespace

// 运行器创建一次更新器，后续轮次复用服务引用和排序开关记录。
MgmtdChainsUpdater::MgmtdChainsUpdater(MgmtdState &state)
    : state_(state) {}

// 接收运行器闭包持有的时间引用，首次取值来自后台任务注册时刻。
CoTask<void> MgmtdChainsUpdater::update(SteadyTime &lastUpdateTs) {
  // 每轮单独建立操作上下文，覆盖本轮协程等待期间的日志和统计。
  Op op;

  // 延迟到主节点检查通过后再读取上次成功扫描的两个条件。
  auto handler = [&]() -> CoTryTask<SteadyTime> {
    // 以后台身份调用扫描逻辑，将新时间或错误交回外层。
    CO_INVOKE_OP_INFO(op, "background", state_, lastUpdateTs, lastAdjustTargetOrderFlag);
  };

  // 先核验当前租约归属，再等待本轮链更新结束。
  auto res = co_await doAsPrimary(state_, std::move(handler));
  // 失败时保留上次成功的时间和开关，下一轮从最新路由重新选链。
  if (res.hasError()) {
    // 无有效主租约或主节点另有其人时正常跳过，其余错误按操作失败记录。
    if (res.error().code() == MgmtdCode::kNotPrimary)
      XLOGF(INFO, "Mgmtd: self is not primary, skip updateChains");
    else
      XLOG_OP_ERR(op, "failed: {}", res.error());
  } else {
    // 用成功返回的扫描起点更新运行器保存的跨轮时间。
    lastUpdateTs = *res;
    // 记录完成时读到的配置，供下次判断是否刚开启偏好排序。
    lastAdjustTargetOrderFlag = state_.config_.try_adjust_target_order_as_preferred();
  }
}
}  // namespace hf3fs::mgmtd
