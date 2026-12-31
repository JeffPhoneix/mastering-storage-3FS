#include "MgmtdHeartbeatChecker.h"

#include "core/utils/ServiceOperation.h"
#include "core/utils/runOp.h"
#include "mgmtd/service/MgmtdState.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
namespace {
// 从旧节点构造失联副本，传入的 UTC 时刻在这里未参与状态或历史更新。
flat::NodeInfo onNodeFailed(const flat::NodeInfo &oldNodeInfo, UtcTime) {
  // 保留节点身份、服务地址、标签和配置等已有字段。
  auto sn = oldNodeInfo;
  // 仅切换连接状态，后续合法心跳可再将其改为已连接。
  sn.status = flat::NodeStatus::HEARTBEAT_FAILED;
  // 交给扫描方暂存，遍历只读快照时不直接改动原节点。
  return sn;
}

// 以一次后台操作汇总节点与目标的两组超时检查。
struct Op : core::ServiceOperationWithMetric<"MgmtdService", "CheckHeartbeat", "bg"> {
  // 日志按检查任务名与接收心跳的 RPC 区分。
  String toStringImpl() const final { return "CheckHeartbeat"; }

  // 在同一写锁范围内筛选并发布超时状态，热数据仍可能被心跳快路径刷新。
  auto handle(MgmtdState &state) -> CoTryTask<void> {
    // 将节点和目标共用的失效间隔换算为微秒，扫描周期由调度器另行配置。
    auto heartbeatFailInterval = state.config_.heartbeat_fail_interval().asUs();
    // 保留传给节点转换函数的 UTC 时刻，实际超时比较使用单调时钟。
    auto start = state.utcNow();

    // 与心跳慢路径和链更新串行，防止扫描后覆盖它们对路由快照的改写。
    auto writerLock = co_await state.coScopedLock<"CheckHeartbeat">();

    // 取得写锁后再定比较时点，计入等待锁时经过的时间。
    auto steadyNow = SteadyClock::now();

    // 单独保留失联节点编号供本轮日志汇总。
    std::vector<flat::NodeId> timeoutedNodeIds;
    // 缓存将要写入的新节点副本，避免边扫描边发布。
    std::vector<flat::NodeInfo> timeoutedNodes;
    // 目标只需记下编号，稍后在新快照里单独修改本地状态。
    std::vector<flat::TargetId> candidateTargetIds;

    {
      // 持有快照引用直到两次扫描结束，保证遍历中的对象存活。
      auto dataPtr = state.loadData();
      // 从同一版路由取得节点表和目标表。
      const auto &ri = dataPtr->routingInfo;
      // 逐个检查路由中的节点，按既有状态决定是否参与超时计算。
      for (const auto &[nodeId, nodeInfo] : ri.nodeMap()) {
        // 只有仍需等待心跳的状态才需要读取时间戳。
        switch (nodeInfo.base().status) {
          // 禁用状态由管理操作控制，不能被超时覆盖。
          case flat::NodeStatus::DISABLED:
          // 已失联的节点无需重复发布相同状态。
          case flat::NodeStatus::HEARTBEAT_FAILED:
          // 主管理节点不向自己发送心跳，不能据此判为失联。
          case flat::NodeStatus::PRIMARY_MGMTD:
            break;  // do nothing
          // 其余状态包含等待首次连接及已经连接的节点。
          default: {
            // Read timestamp from hot data (sole authority).
            // 按节点编号查找接收端在快慢两条路径都会刷新的热记录。
            auto *h = state.hotData_.findNode(nodeId);
            // 缺少热记录时使用单调时钟的默认时间点，仍按相同阈值比较。
            auto nodeSteadyTs = h ? h->getSteadyTs() : SteadyTime{};
            // 严格晚于最后活动时间加失效间隔才判超时。
            if (nodeSteadyTs + heartbeatFailInterval < steadyNow) {
              // 记录本次判定的节点以便与目标候选一起输出。
              timeoutedNodeIds.push_back(nodeId);
              // 基于当前快照构造失联状态，后续写入前不再复查热记录中的时间戳。
              timeoutedNodes.push_back(onNodeFailed(nodeInfo.base(), start));
            }
          }
        }
      }

      // 独立检查每个目标，即使所属节点仍有心跳，具体目标也可能停止上报。
      for (const auto &[tid, ti] : ri.getTargets()) {
        // 按目标自身的编号查热记录，不能用节点时间代替。
        auto *h = state.hotData_.findTarget(tid);
        // 记录缺失时同样以默认时间点作为比较基准。
        auto targetSteadyTs = h ? h->getSteadyTs() : SteadyTime{};
        // 跳过已经离线的目标，仅对其余目标检查是否超过失效间隔。
        if (ti.base().localState != flat::LocalTargetState::OFFLINE &&
            targetSteadyTs + heartbeatFailInterval < steadyNow) {
          // 保存需要置为离线的目标，暂不改动链中的公开状态。
          candidateTargetIds.push_back(tid);
        }
      }

      // 两类候选都为空时直接释放快照和写锁，省去复制与升版标记。
      if (timeoutedNodes.empty() && candidateTargetIds.empty()) co_return Void{};

      XLOG_OP_INFO(*this,
                   "found timeouted nodes:[{}] targets:[{}]",
                   fmt::join(timeoutedNodeIds, ","),
                   fmt::join(candidateTargetIds, ","));
    }

    // 任一类超时都在一次路由快照更新中发布。
    if (!candidateTargetIds.empty() || !timeoutedNodes.empty()) {
      // 以写入阶段的单调时间标识本批目标变化，供链更新任务按时间筛选。
      auto writeNow = SteadyClock::now();
      // 回调改写当前数据的副本，返回后原子替换快照，旧读者仍可读旧值。
      state.rcuUpdateData([&](MgmtdData &data) {
        // 路由副本在回调结束后才发布，目标热记录的写入则独立生效。
        auto &ri = data.routingInfo;
        // 逐个应用已筛出的目标，心跳快路径在扫描后更新的时间不会触发复查。
        for (auto tid : candidateTargetIds) {
          // 只设置目标本地离线状态，公开状态交给链重算。
          ri.updateTarget(tid, [](auto &ti) { ti.base().localState = flat::LocalTargetState::OFFLINE; });
          // 链更新器按时间筛选候选链，此处写入的是离线处理时间，不能据此推断目标刚发过心跳。
          state.hotData_.getOrCreateTarget(tid).setSteadyTs(writeNow);
        }

        // 按节点编号替换基础信息，保留包装对象且此处不追加状态变更历史。
        for (auto &info : timeoutedNodes) ri.mutableNodeMap()[info.app.nodeId].base() = std::move(info);
        // 此处只标记待升版，持有同版路由的客户端此时查询仍会得到空指针。
        ri.routingInfoChanged = true;
      });
    }

    // 状态副本已经发布，无需等到客户端下一次拉取路由。
    co_return Void{};
  }
};
}  // namespace

// 沿用服务的共享状态，使检查器能看到接收端最近写入的心跳。
MgmtdHeartbeatChecker::MgmtdHeartbeatChecker(MgmtdState &state)
    : state_(state) {}

// 由状态检查循环触发，先判断本机是否承担主节点职责。
CoTask<void> MgmtdHeartbeatChecker::check() {
  // 为本轮节点与目标检查建立独立操作记录。
  Op op;
  // 通过资格检查后才进入计时并调用实际扫描逻辑。
  auto handler = [&]() -> CoTryTask<void> { CO_INVOKE_OP_INFO(op, "background", state_); };

  // 只在入口核对可信租约，路由写锁并不锁住租约槽。
  auto res = co_await doAsPrimary(state_, std::move(handler));
  // 本轮失败交给日志记录，不中断后续周期。
  if (res.hasError()) {
    // 无可信本机主租约时正常跳过，其他错误单独报告。
    if (res.error().code() == MgmtdCode::kNotPrimary)
      XLOG_OP_INFO(op, "self is not primary, skip");
    else
      XLOG_OP_ERR(op, "failed: {}", res.error());
  }
}

}  // namespace hf3fs::mgmtd
