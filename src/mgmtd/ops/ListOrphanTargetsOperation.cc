#include "ListOrphanTargetsOperation.h"

#include "common/utils/StringUtils.h"
#include "mgmtd/service/helpers.h"
#include "mgmtd/service/updateChain.h"

namespace hf3fs::mgmtd {
// 从主节点的一份内存快照列举孤立目标，供管理端展示或筛选清理对象。
CoTryTask<ListOrphanTargetsRsp> ListOrphanTargetsOperation::handle(MgmtdState &state) {
  // 集群不匹配就返回 kClusterIdMismatch，此只读入口没有管理员校验。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));

  // 孤立目标索引不随路由持久化，查主通过后才读取本机数据。
  auto handler = [&]() -> CoTryTask<ListOrphanTargetsRsp> {
    // 空索引直接对应成功响应中的空列表。
    ListOrphanTargetsRsp rsp;
    // 共享指针保留本轮快照，心跳并发发布新数据时遍历无需取得写锁。
    auto dataPtr = state.loadData();
    // 存储心跳走慢路径才按节点重建索引，快路径不会清掉本轮消失的孤立目标。
    auto &ri = dataPtr->routingInfo;
    // 只遍历按目标编号建的索引，仍在正式目标表中的脱链目标不会在此补入。
    for (const auto &[_, ti] : ri.orphanTargetsByTargetId) {
      // 复制上报位置和本地状态等字段，不从热数据表补取已用空间。
      rsp.targets.push_back(ti);
    }
    // 哈希表遍历不保证顺序，列举和清理命令各自合并脱链目标后再排序。
    co_return rsp;
  };
  // 租约不可用或指向其他节点时返回 kNotPrimary，客户端可重新探测主节点。
  co_return co_await doAsPrimary(state, std::move(handler));
}

}  // namespace hf3fs::mgmtd
