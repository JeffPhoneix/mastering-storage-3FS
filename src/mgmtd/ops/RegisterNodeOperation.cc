#include "RegisterNodeOperation.h"

#include "fbs/mgmtd/NodeConversion.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
// 将管理员指定的成员先登记到存储，再发布给读取路由的客户端。
CoTryTask<RegisterNodeRsp> RegisterNodeOperation::handle(MgmtdState &state) {
  // 集群名不匹配时直接拒绝，避免把编号登记到错误集群。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));
  // 开启鉴权时按令牌查询用户，非管理员和只读令牌都不能注册。
  CO_RETURN_ON_ERROR(co_await state.validateAdmin(*this, req.user));

  // 节点号同时用于检查重复、构造存储键和索引热数据。
  auto nodeId = req.nodeId;
  // 登记的角色将成为后续心跳必须匹配的类型。
  auto type = req.type;
  // 主租约检查通过后才执行捕获本次注册参数的协程。
  auto handler = [&]() -> CoTryTask<RegisterNodeRsp> {
    // 零号不能作为有效成员，直接返回注册失败。
    if (nodeId == 0) {
      CO_RETURN_AND_LOG_OP_ERR(*this, MgmtdCode::kRegisterFail, "Node id is 0");
    }

    // 从查重到发布一直持有全局写锁，阻止另一笔注册或心跳自动注册抢占同一编号。
    auto writerLock = co_await state.coScopedLock<"RegisterNode">();

    {
      // 在取得写锁后读取快照，纳入等待期间已完成的注册。
      auto dataPtr = state.loadData();
      // 只按编号查重，即使类型相同也不覆盖原成员。
      if (dataPtr->routingInfo.nodeMap().contains(nodeId))
        // 重复注册返回失败，原节点的标签和状态保持不变。
        CO_RETURN_AND_LOG_OP_ERR(*this, MgmtdCode::kRegisterFail, "Node id {} duplicated", nodeId);
    }

    // 默认状态为等待心跳，尚无主机名和服务组。
    flat::NodeInfo newNode;
    // 将管理请求指定的编号填入后续心跳也使用的应用标识。
    newNode.app.nodeId = nodeId;
    // 用请求角色覆盖节点结构的默认类型。
    newNode.type = type;

    // 等待包含新路由版本和节点记录的事务返回最终结果。
    auto persistRes =
        // 帮助函数按配置核验租约并重试可恢复的事务错误。
        co_await logAndUpdateStoredRoutingInfo(state, *this, [&](kv::IReadWriteTransaction &txn) -> CoTryTask<void> {
          // 只写持久字段，重载时根据禁用标签恢复初始状态。
          co_return co_await state.store_.storeNodeInfo(txn, flat::toPersistentNode(newNode));
        });
    // 事务报错时退出并释放写锁，跳过本地计时和路由发布。
    CO_RETURN_ON_ERROR(persistRes);

    // 从注册成功时开始计算首个心跳的等待时长，避免超时检查使用零时间。
    state.hotData_.getOrCreateNode(nodeId).setSteadyTs(SteadyClock::now());

    // 在同一份副本上推进内存路由版本并插入成员，回调结束后整体发布。
    co_await updateMemoryRoutingInfo(state, *this, [&](RoutingInfo &ri) {
      // 按节点号创建带有独立状态历史的包装对象。
      auto &node = ri.mutableNodeMap()[nodeId];
      // 填入登记资料，后续心跳再补充进程和服务信息。
      node.base() = newNode;
      // 用当前 UTC 时间记录首次进入等待心跳状态的时刻。
      node.recordStatusChange(newNode.status, UtcClock::now());
    });

    // 空应答只确认注册完成，其他客户端要在路由刷新时才能看到新成员。
    co_return RegisterNodeRsp::create();
  };
  // 本机没有可信主租约时返回非主错误，不执行查重或写入。
  co_return co_await doAsPrimary(state, std::move(handler));
}

}  // namespace hf3fs::mgmtd
