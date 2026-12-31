#include "EnableDisableNodeOperation.h"

#include "fbs/mgmtd/NodeConversion.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
namespace {
// 从已禁用节点生成待重连副本，传入的 UTC 时间不参与状态计算。
flat::NodeInfo onNodeEnabled(const flat::NodeInfo &oldNodeInfo, UtcTime) {
  // 保留节点角色、服务组及其他管理标签。
  flat::NodeInfo sn = oldNodeInfo;
  // 启用只允许再次上报，收到有效心跳后才能转为已连接。
  sn.status = flat::NodeStatus::HEARTBEAT_CONNECTING;
  // 删除持久化禁用标记，使重载后的节点也能等待心跳。
  [[maybe_unused]] auto ok = flat::removeTag(sn.tags, flat::kDisabledTagKey);
  // 断言原禁用状态确有对应标签，删除动作在断言之外执行。
  assert(ok);
  // 交回候选副本，由调用者统一提交和发布。
  return sn;
}

// 为尚未禁用的成员准备禁用副本，状态历史由发布阶段另行计时。
flat::NodeInfo onNodeDisabled(const flat::NodeInfo &oldNodeInfo, UtcTime) {
  // 复制旧资料以保留节点编号及已有服务地址。
  flat::NodeInfo sn = oldNodeInfo;
  // 后续心跳校验会根据该状态拒绝节点恢复在线。
  sn.status = flat::NodeStatus::DISABLED;
  // 断言未禁用成员没有禁用键，关闭断言时下方仍直接追加标签。
  assert(flat::findTag(sn.tags, flat::kDisabledTagKey) == -1);
  // 禁用由键的存在表示，重载时无需解析标签值。
  sn.tags.emplace_back(flat::kDisabledTagKey, "");
  // 此时只构造了待写入的成员，原快照仍未改变。
  return sn;
}

// 启用与禁用按方法名分别记录锁耗时，实际共用同一把写锁。
template <NameWrapper method>
// 由 enable 选择状态转换，ctx 将查找错误和版本变更归到发起操作。
CoTryTask<void> changeNodeStatus(MgmtdState &state, core::ServiceOperation &ctx, flat::NodeId nodeId, bool enable) {
  // 在等待写锁前采样并传给转换函数，历史记录稍后单独取时。
  auto start = state.utcNow();
  // 持锁跨越事务等待到快照发布，避免标签写入或注销插入读改写之间。
  auto writerLock = co_await state.coScopedLock<method>();

  // 把查找封装成可返回错误的协程，让快照引用止于这次读取。
  auto oldNodeRes = co_await [&]() -> CoTryTask<flat::NodeInfo> {
    // 加锁后再取快照，读取前一个写者已发布的状态。
    auto dataPtr = state.loadData();
    // 节点表由该快照持有，查找期间无需另加读锁。
    const auto &ri = dataPtr->routingInfo;
    // 按管理请求中的编号查找实际状态，不能根据请求方向推断旧值。
    auto it = ri.nodeMap().find(nodeId);
    // 未登记的成员没有可切换的状态，直接报告节点不存在。
    if (it == ri.nodeMap().end()) CO_RETURN_AND_LOG_OP_ERR(ctx, MgmtdCode::kNodeNotFound, "");
    // 按值返回基础资料，状态历史继续留在路由包装对象内。
    co_return it->second.base();
  }();
  // 查找失败即退出，写锁随局部守卫一起释放。
  CO_RETURN_ON_ERROR(oldNodeRes);

  // 暂存候选状态，等事务成功后才替换路由中的旧值。
  flat::NodeInfo newNode;
  // 只有原先禁用的节点才需真正执行启用。
  if (enable && oldNodeRes->status == flat::NodeStatus::DISABLED) {
    // 同时移除禁用标签并恢复到等待心跳状态。
    newNode = onNodeEnabled(*oldNodeRes, start);
  // 禁用可从任意未禁用状态进入，包括心跳超时状态。
  } else if (!enable && oldNodeRes->status != flat::NodeStatus::DISABLED) {
    // 为新状态补上持久化时所需的禁用键。
    newNode = onNodeDisabled(*oldNodeRes, start);
  } else {
    // 重复启停直接成功，启用心跳失败的节点也不会改变状态或重置超时起点。
    co_return Void{};
  }

  // 事务最终报错时不执行下面的内存发布。
  CO_RETURN_ON_ERROR(
      // 将节点变更和下一路由版本放入同一事务，按配置检查写入租约。
      co_await logAndUpdateStoredRoutingInfo(state, ctx, [&](kv::IReadWriteTransaction &txn) -> CoTryTask<void> {
        // 持久化转换只保留标签等稳定字段，禁用状态靠标签重建。
        CO_RETURN_ON_ERROR(co_await state.store_.storeNodeInfo(txn, flat::toPersistentNode(newNode)));
        // 回调成功后仍需等待外层事务提交。
        co_return Void{};
      }));

  // 在路由副本中同步递增版本并修改节点，回调结束才发布新快照。
  co_await updateMemoryRoutingInfo(state, ctx, [&](auto &ri) {
    // 复用既有包装对象，保留此前的状态变更历史。
    auto &info = ri.mutableNodeMap()[nodeId];
    // 将与已提交标签一致的运行时状态写入副本。
    info.base() = newNode;
    // 用发布阶段的 UTC 时间追加状态，环形历史满时淘汰最旧一条。
    info.recordStatusChange(newNode.status, UtcClock::now());
    // 两种切换都刷新单调时间，超时检查跳过禁用节点，重新启用后才按新起点计时。
    state.hotData_.getOrCreateNode(nodeId).setSteadyTs(SteadyClock::now());
  });
  // 发布完成后才向外层操作报告切换成功。
  co_return Void{};
};
}  // namespace

// 处理管理员发起的启用请求，并将状态切换结果转成空应答。
CoTryTask<EnableNodeRsp> EnableNodeOperation::handle(MgmtdState &state) {
  // 先拒绝发往错误集群的启用操作。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));
  // 开启鉴权时，管理员也不能用只读令牌解除禁用。
  CO_RETURN_ON_ERROR(co_await state.validateAdmin(*this, req.user));

  // 取出目标编号，用于本机保护和后续状态切换。
  auto nodeId = req.nodeId;
  // 在确认主租约之前就排除当前接收请求的管理节点自身。
  if (nodeId == state.selfId()) {
    // 对本机执行启用按参数错误返回。
    CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "Can't enable primary mgmtd");
  }
  // 由持有可信主租约的实例执行启用，其他实例返回非主错误。
  co_return co_await doAsPrimary(state, [&]() -> CoTryTask<EnableNodeRsp> {
    // 传入真值选择解除禁用，查找或事务错误直接传回客户端。
    CO_RETURN_ON_ERROR(co_await changeNodeStatus<"EnableNode">(state, *this, nodeId, true));
    // 已启用或刚完成切换都返回同一种成功应答。
    co_return EnableNodeRsp::create();
  });
}

// 处理禁用请求，保留成员记录供后续恢复或注销。
CoTryTask<DisableNodeRsp> DisableNodeOperation::handle(MgmtdState &state) {
  // 禁用只作用于请求指定且与本机匹配的集群。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));
  // 校验可写管理员权限后才允许改变节点可用性。
  CO_RETURN_ON_ERROR(co_await state.validateAdmin(*this, req.user));
  // 目标编号来自管理请求，与调用者身份分开校验。
  auto nodeId = req.nodeId;
  // 本机保护先于主租约检查，避免主节点通过此接口禁用自己。
  if (nodeId == state.selfId()) {
    // 自身编号被拒绝时不会进入写锁等待。
    CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "Can't disable primary mgmtd");
  }
  // 无可信主租约时不执行禁用回调。
  co_return co_await doAsPrimary(state, [&]() -> CoTryTask<DisableNodeRsp> {
    // 传入假值选择写入禁用标记，失败时不构造成功响应。
    CO_RETURN_ON_ERROR(co_await changeNodeStatus<"DisableNode">(state, *this, nodeId, false));
    // 此时只确认成员已禁用，目标的本地状态和链的服务状态由各自的后台任务更新。
    co_return DisableNodeRsp::create();
  });
}

}  // namespace hf3fs::mgmtd
