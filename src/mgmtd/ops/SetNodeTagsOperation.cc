#include "SetNodeTagsOperation.h"

#include "fbs/mgmtd/NodeConversion.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
// 根据管理请求计算完整标签集合，并使禁用状态与保留键一致。
CoTryTask<SetNodeTagsRsp> SetNodeTagsOperation::handle(MgmtdState &state) {
  // 先检查集群名，避免同号节点被跨集群修改。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));
  // 启用鉴权时要求令牌属于管理员且具备写权限。
  CO_RETURN_ON_ERROR(co_await state.validateAdmin(*this, req.user));

  // 后续既按此编号定位成员，也用它识别本机标签更新。
  auto nodeId = req.nodeId;
  // 先遍历所有输入项，避免在持有路由写锁时才发现空键。
  for (const auto &tp : req.tags) {
    // 所有模式都要求非空键，删除模式对值的限制在合并时检查。
    if (tp.key.empty()) {
      // 任一空键都会拒绝整批更新。
      CO_RETURN_AND_LOG_OP_ERR(*this, MgmtdCode::kInvalidTag, "tag key is empty");
    }
  }

  // 主节点在此协程内完成读旧值、合并及发布。
  auto handler = [&]() -> CoTryTask<SetNodeTagsRsp> {
    // 与启停操作和心跳慢路径共用写锁，避免按过期标签覆盖并发变更。
    auto writerLock = co_await state.coScopedLock<"SetNodeTags">();

    // 用独立副本承载候选结果，写事务失败时原快照仍可读取。
    flat::NodeInfo node;
    {
      // 获锁后再取路由快照，以等待期间最后发布的标签为准。
      auto dataPtr = state.loadData();
      const auto &ri = dataPtr->routingInfo;
      // 按请求编号定位已登记的成员。
      auto it = ri.nodeMap().find(nodeId);
      // 设置标签不能隐式注册节点，查找失败直接返回。
      if (it == ri.nodeMap().end()) CO_RETURN_AND_LOG_OP_ERR(*this, MgmtdCode::kNodeNotFound, "");
      // 复制完整基础信息，以便持久化时保留原主机名和服务组。
      node = it->second.base();
    }

    // REPLACE 和 UPSERT 对重复键都取请求中的最后一个值，后者还会补回未提及的旧键。
    auto updateRes = updateTags(*this, req.mode, node.tags, req.tags);
    // 删除时传入非空值会在合并阶段报错，尚未改动节点。
    CO_RETURN_ON_ERROR(updateRes);

    XLOGF(DBG,
          "update = {} node.tags = {} newTags = {} oldTags == newTags? {}",
          serde::toJsonString(req.tags),
          serde::toJsonString(node.tags),
          serde::toJsonString(*updateRes),
          node.tags == *updateRes ? "true" : "false");

    // updateTags 按键排序，旧标签即使键值相同也可能因顺序不同而触发写入。
    if (node.tags != *updateRes) {
      // 保存旧标签供事务成功后记录前后差异。
      auto oldTags = std::move(node.tags);
      // 候选节点接管合并结果，状态判断以最终集合为准。
      node.tags = std::move(*updateRes);

      // 移除禁用键时仅恢复原先处于禁用状态的节点。
      if (findTag(node.tags, flat::kDisabledTagKey) == -1 && node.status == flat::NodeStatus::DISABLED) {
        // 此处沿用旧的单调时间，若已超过超时阈值，下一轮检查就可能把节点判为心跳失败。
        node.status = flat::NodeStatus::HEARTBEAT_CONNECTING;
      }
      // 只看禁用键是否存在，空值也能使未禁用的成员停用。
      if (findTag(node.tags, flat::kDisabledTagKey) != -1 && node.status != flat::NodeStatus::DISABLED) {
        // 后续心跳读取到这一状态时会拒绝更新。
        node.status = flat::NodeStatus::DISABLED;
      }

      // 事务最终失败则丢弃候选副本，跳过路由及本机缓存更新。
      CO_RETURN_ON_ERROR(
          // 节点记录与新路由版本在同一读写事务中提交。
          co_await logAndUpdateStoredRoutingInfo(state, *this, [&](kv::IReadWriteTransaction &txn) -> CoTryTask<void> {
            // 持久化标签以便重载时还原禁用状态，运行时状态枚举不单独写入。
            co_return co_await state.store_.storeNodeInfo(txn, flat::toPersistentNode(node));
          }));

      XLOG_OP_INFO(*this, "change tags from {} to {}", serde::toJsonString(oldTags), serde::toJsonString(node.tags));

      // 事务成功后在路由副本上推进版本，回调结束再发布。
      co_await updateMemoryRoutingInfo(state, *this, [&](auto &ri) {
        // 获取可写节点表中的包装对象，保留其中已有的状态历史。
        auto &info = ri.mutableNodeMap()[nodeId];
        // 这里只替换基础数据，没有像专用启停操作那样追加历史或重置超时起点。
        info.base() = node;
        // 标签接口允许修改本机，除路由副本外还要同步续租和重载使用的两份成员资料。
        if (nodeId == state.selfId()) {
          // 更新管理服务自身使用的运行时标签。
          state.selfNodeInfo_.tags = node.tags;
          // 让本机持久化表示也携带相同标签，供后续租约操作使用。
          state.selfPersistentNodeInfo_.tags = node.tags;
        }
      });
    }

    // MgmtdClient 直接返回这份节点资料，此处未像路由查询那样从热表补入最近心跳时间。
    co_return SetNodeTagsRsp::create(std::move(node));
  };
  // 本机不持有可信主租约时直接返回非主错误。
  co_return co_await doAsPrimary(state, std::move(handler));
}
}  // namespace hf3fs::mgmtd
