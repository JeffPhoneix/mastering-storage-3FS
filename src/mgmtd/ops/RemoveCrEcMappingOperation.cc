#include "RemoveCrEcMappingOperation.h"

#include "fbs/mgmtd/NodeConversion.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
// 在主节点删除指定映射，按事务提交、内存发布的顺序推进路由版本。
CoTryTask<RemoveCrEcMappingRsp> RemoveCrEcMappingOperation::handle(MgmtdState &state) {
  // 拒绝其他集群的映射编号，避免删掉本集群的同号记录。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));
  // 认证开启时先查用户，非管理员或只读令牌不能解除映射。
  CO_RETURN_ON_ERROR(co_await state.validateAdmin(*this, req.user));

  // 主节点检查通过后才执行引用当前请求的删除协程。
  auto handler = [&]() -> CoTryTask<RemoveCrEcMappingRsp> {
    // 写锁贯穿存在性检查、事务和发布，防止并发扩容在删除期间替换同一记录。
    auto writerLock = co_await state.coScopedLock<"RemoveCrEcMapping">();
    {
      // 取得锁内最新快照，检查结束后即可释放这份读引用。
      auto dataPtr = state.loadData();
      // 删除只依赖路由中的映射索引，无需解析两侧链表版本。
      const auto &ri = dataPtr->routingInfo;
      // 若先前的删除已生效，重复请求也会走缺失分支。
      if (!ri.crEcMappings.contains(req.mappingId)) {
        // 以参数错误结束并释放写锁，不为缺失记录递增版本。
        CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "Mapping id not exist");
      }
    }
    // 保持写锁等待事务结果，避免其他写者在此期间使用相同的下一版本。
    auto persistRes =
        // 将下一路由版本与清除操作放入同一事务，启用写租约校验时每次尝试都会复核租约。
        co_await logAndUpdateStoredRoutingInfo(state, *this, [&](kv::IReadWriteTransaction &txn) -> CoTryTask<void> {
          // 按映射编号构造存储键并清除，保留关联的两张链表。
          co_return co_await state.store_.clearCrEcMappingInfo(txn, req.mappingId);
        });
    // 事务最终报错时直接返回，不在本地提前抹去映射。
    CO_RETURN_ON_ERROR(persistRes);

    // 在路由副本中递增版本并移除该键，一次发布让新读者同时看见两项变化。
    co_await updateMemoryRoutingInfo(state, *this, [&](RoutingInfo &ri) { ri.crEcMappings.erase(req.mappingId); });

    // 空响应确认本地发布完成，已持有旧快照的读者仍可读到原映射。
    co_return RemoveCrEcMappingRsp::create();
  };
  // 无可信主租约或本机不是主节点时返回 kNotPrimary，供客户端重新选址。
  co_return co_await doAsPrimary(state, std::move(handler));
}

}  // namespace hf3fs::mgmtd
