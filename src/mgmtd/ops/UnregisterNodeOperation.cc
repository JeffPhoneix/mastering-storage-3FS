#include "UnregisterNodeOperation.h"

#include "common/utils/StringUtils.h"
#include "fbs/mgmtd/NodeConversion.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
// 先排除活跃成员及仍被目标引用的存储节点，再删除成员记录。
CoTryTask<UnregisterNodeRsp> UnregisterNodeOperation::handle(MgmtdState &state) {
  // 拒绝集群名不符的请求，防止相同节点号跨集群误删。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));
  // 按鉴权配置检查用户是否具有可写的管理员权限。
  CO_RETURN_ON_ERROR(co_await state.validateAdmin(*this, req.user));

  // 固定待删编号，后续引用检查和事务删除使用同一键。
  auto nodeId = req.nodeId;

  // 仅在主租约检查通过后进入注销流程。
  auto handler = [&]() -> CoTryTask<UnregisterNodeRsp> {
    // 写锁覆盖状态检查、目标扫描和删除发布，阻止心跳慢路径在其间恢复成员。
    auto writerLock = co_await state.coScopedLock<"UnregisterNode">();

    {
      // 取锁后读取最新快照，保证节点和目标来自同一版路由。
      auto dataPtr = state.loadData();
      // 在快照存活期间借用路由，退出此作用域后只保留节点号。
      const auto &ri = dataPtr->routingInfo;
      // 先定位成员，以便按其实际角色选择引用检查。
      auto it = ri.nodeMap().find(nodeId);
      // 查无记录时返回节点不存在，重复注销也走此分支。
      if (it == ri.nodeMap().end()) {
        CO_RETURN_AND_LOG_OP_ERR(*this, MgmtdCode::kNodeNotFound, "{} not found", nodeId);
      }
      // 只读包装内的节点状态和类型，无需复制历史记录。
      const auto &node = it->second.base();
      // 只允许禁用或心跳失败的成员退出，等待首个心跳的节点也会被拒绝。
      if (node.status != flat::NodeStatus::DISABLED && node.status != flat::NodeStatus::HEARTBEAT_FAILED) {
        // 状态不满足时将实际状态随参数错误返回，尚未发起删除事务。
        CO_RETURN_AND_LOG_OP_ERR(*this,
                                 StatusCode::kInvalidArg,
                                 "Do not allow to unregister {} of status {}",
                                 nodeId,
                                 toStringView(node.status));
      }

      // 存储节点还必须解除正式目标表中的全部归属关系。
      if (node.type == flat::NodeType::STORAGE) {
        // 遍历路由中的目标表，此处不扫描独立的孤立目标索引。
        for (const auto &[tid, ti] : ri.getTargets()) {
          // 任一目标仍指向待删节点就足以阻止注销，与目标是否在线无关。
          if (ti.base().nodeId == nodeId) {
            // 报出首个引用的目标及所在链，便于调用方定位阻塞原因。
            CO_RETURN_AND_LOG_OP_ERR(*this,
                                     StatusCode::kInvalidArg,
                                     "Do not allow to unregister {}: referenced by {} of {}",
                                     nodeId,
                                     tid,
                                     ti.base().chainId);
          }
        }
      }
    }

    // 全部约束通过后才等待持久化删除。
    auto persistRes =
        // 删除与路由版本递增共用事务，重试时沿用本次计算依据的租约起点。
        co_await logAndUpdateStoredRoutingInfo(state, *this, [&](kv::IReadWriteTransaction &txn) -> CoTryTask<void> {
          // 按节点号清除存储键，提交结果由外层事务返回。
          co_return co_await state.store_.clearNodeInfo(txn, nodeId);
        });
    // 事务最终报错则保留当前内存路由并随协程退出释放写锁。
    CO_RETURN_ON_ERROR(persistRes);

    // 仅从节点表移除成员并推进版本，同号热记录和孤立目标索引均不在此处清理。
    co_await updateMemoryRoutingInfo(state, *this, [&](RoutingInfo &ri) { ri.mutableNodeMap().erase(nodeId); });

    // 注销不封禁编号，允许自动注册时，后续通过校验的心跳可重新创建成员。
    co_return UnregisterNodeRsp::create();
  };
  // 由当前主节点执行删除，无可信主租约时向调用方返回错误。
  co_return co_await doAsPrimary(state, std::move(handler));
}

}  // namespace hf3fs::mgmtd
