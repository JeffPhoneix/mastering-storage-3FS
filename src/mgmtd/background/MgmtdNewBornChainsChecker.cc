#include "MgmtdNewBornChainsChecker.h"

#include "core/utils/ServiceOperation.h"
#include "core/utils/runOp.h"
#include "mgmtd/service/MgmtdState.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
namespace {
// 将一次保护期扫描和到期处理归入同一个后台操作。
struct Op : core::ServiceOperationWithMetric<"MgmtdService", "CheckNewBornChains", "bg"> {
  // 在日志中标识本轮新链检查。
  String toStringImpl() const final { return "CheckNewBornChains"; }

  // 先从快照选出等待期已满的链，再持锁解除同一租约下的保护。
  auto handle(MgmtdState &state) -> CoTryTask<void> {
    // 每轮按当前配置把等待时长换算为微秒，已登记的链也使用本轮的时长。
    auto bootstrapInterval = state.config_.new_chain_bootstrap_interval().asUs();

    // 保存扫描所见的本地租约起点，以识别等待写锁期间发生的重新初始化。
    SteadyTime leaseStartTs;
    // 只保留链号，释放快照后再从最新路由查成员。
    std::vector<flat::ChainId> candidates;
    // 全部链使用同一个截止时刻，扫描途中才到期的留到下轮。
    auto steadyNow = SteadyClock::now();
    {
      // 无锁取得只读快照，扫描期间其他写者仍可发布新路由。
      auto dataPtr = state.loadData();
      // 从这份快照提取租约标记，避免与另一轮加载出的链表混用。
      leaseStartTs = dataPtr->leaseStartTs;

      // 路由在插入新链和重新加载全部链时都会登记保护期起点。
      const auto &ri = dataPtr->routingInfo;

      // 按链号检查各自的登记时刻，无需假定登记表按时间排序。
      for (const auto &[chainId, bornTime] : ri.newBornChains) {
        // 恰好到期也入选，链更新器仍要等保护登记实际移除后才能重算。
        if (bornTime + bootstrapInterval <= steadyNow) {
          // 暂存到期链号，稍后在同一次路由发布中移除保护。
          candidates.push_back(chainId);
        }
      }
    }

    // 没有到期链就省去写锁等待和路由副本分配。
    if (!candidates.empty()) {
      XLOG_OP_DBG(*this, "candidates {}", fmt::join(candidates, ","));
      // 与链更新和管理操作串行，防止解除保护与刷新热记录被另一次链扫描隔开。
      auto writerLock = co_await state.coScopedLock<"CheckNewBornChains">();
      {
        // 等锁期间路由可能已重建，持锁后重新读取当前数据。
        auto currentData = state.loadData();
        // 本地租约起点变化说明本轮计算的到期时间已不适用于新快照。
        if (leaseStartTs != currentData->leaseStartTs) {
          XLOG_OP_DBG(*this, "lease changed, skip this round");
          // 放弃全部旧候选并释放写锁，新租约的保护期由下轮重新判断。
          co_return Void{};
        }
      }

      // 在当前数据副本上批量删除登记，回调结束后整体发布。
      state.rcuUpdateData([&](MgmtdData &data) {
        // 再次确认管理数据未重建，随后按候选链号解除保护，不再比较各链的登记时间。
        if (leaseStartTs != data.leaseStartTs) {
          // 租约不符时结束回调，保留副本中的全部保护记录。
          return;
        }
        // 以实际解除保护时刻刷新成员时间，避免使用等待写锁前的旧时间。
        auto steadyNow = SteadyClock::now();
        // 在副本中同时查找保护登记和当前链成员。
        auto &ri = data.routingInfo;
        // 逐条解除本次扫描判定已到期的保护。
        for (auto cid : candidates) {
          // 先移除登记，使后续 appendChangedChains 可以处理该链。
          ri.newBornChains.erase(cid);
          // 扫描后若链已删除，只清理登记，避免对不存在的链调用 getChain。
          if (!data.routingInfo.chains().count(cid)) continue;
          // 取当前成员列表，使等待期间增删的目标以最新路由为准。
          const auto &chain = data.routingInfo.getChain(cid);
          // 逐个刷新成员时间，避免保护期内的心跳已被扫描后整条链失去重算机会。
          for (const auto &cti : chain.targets) {
            // 该时间严格晚于上次链扫描起点时，成员可触发重算，心跳超时检查也以此计时。
            state.hotData_.getOrCreateTarget(cti.targetId).setSteadyTs(steadyNow);
          }
        }
      });
    }
    // 本轮检查完成，实际重算和持久化链记录由链更新器另行执行。
    co_return Void{};
  }
};
}  // namespace

// 后台运行器把共享服务状态交给检查器，保护登记由路由持有。
MgmtdNewBornChainsChecker::MgmtdNewBornChainsChecker(MgmtdState &state)
    : state_(state) {}

// 按状态检查周期触发一次到期扫描。
CoTask<void> MgmtdNewBornChainsChecker::check() {
  // 本轮操作对象在异步主节点检查和后续扫描期间保持有效。
  Op op;
  // 将服务引用交给后台操作入口，等待主节点检查通过才调用。
  auto handler = [&]() -> CoTryTask<void> { CO_INVOKE_OP_INFO(op, "background", state_); };

  // 通过当前租约确认本机为主节点后才允许修改保护登记。
  auto res = co_await doAsPrimary(state_, std::move(handler));
  // 错误由本轮记录，运行器下次仍会重新扫描。
  if (res.hasError()) {
    // 没有有效主节点身份时按正常跳过记录，其他错误保留失败详情。
    if (res.error().code() == MgmtdCode::kNotPrimary)
      XLOG_OP_INFO(op, "self is not primary, skip");
    else
      XLOG_OP_ERR(op, "failed: {}", res.error());
  }
}

}  // namespace hf3fs::mgmtd
