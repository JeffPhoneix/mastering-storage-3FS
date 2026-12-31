#include "ListOrphanTargetsOperation.h"

#include "common/utils/StringUtils.h"
#include "mgmtd/service/helpers.h"
#include "mgmtd/service/updateChain.h"

namespace hf3fs::mgmtd {
// 从主节点的一份内存快照列举孤立目标，供管理端展示或筛选清理对象。
CoTryTask<ListOrphanTargetsRsp> ListOrphanTargetsOperation::handle(MgmtdState &state) {
  // 集群不匹配就返回 kClusterIdMismatch，此只读入口没有管理员校验。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));

  // 将读取放在主节点检查之后，避免使用其他管理节点的临时索引。
  auto handler = [&]() -> CoTryTask<ListOrphanTargetsRsp> {
    // 从空向量开始收集，索引为空时无需构造错误。
    ListOrphanTargetsRsp rsp;
    // 共享指针保留本轮快照，心跳并发发布新数据时遍历无需取得写锁。
    auto dataPtr = state.loadData();
    // 路由中的孤立索引由存储心跳按上报节点清除旧条目并重新填充。
    auto &ri = dataPtr->routingInfo;
    // 只遍历按目标编号建的索引，仍在正式目标表中的脱链目标不会在此补入。
    for (const auto &[_, ti] : ri.orphanTargetsByTargetId) {
      // 复制含目标编号和上报位置的记录，响应不借用快照中的引用。
      rsp.targets.push_back(ti);
    }
    // 按索引遍历顺序返回，清理命令会另行合并脱链目标并排序。
    co_return rsp;
  };
  // 租约不可用或指向其他节点时返回 kNotPrimary，客户端可重新探测主节点。
  co_return co_await doAsPrimary(state, std::move(handler));
}

}  // namespace hf3fs::mgmtd
