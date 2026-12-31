#include "RemoveChainOperation.h"

#include "fbs/mgmtd/NodeConversion.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
// 验证调用身份后在主节点串行检查并删除空链。
CoTryTask<RemoveChainRsp> RemoveChainOperation::handle(MgmtdState &state) {
  // 集群号不匹配时立即拒绝，避免误删同号链。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));
  // 启用鉴权时要求管理员持有可写令牌，查用户失败也直接返回。
  CO_RETURN_ON_ERROR(co_await state.validateAdmin(*this, req.user));

  // 直接按链号查记录，不检查是否还有链表版本引用它。
  auto chainId = req.chainId;
  // 延后执行删除步骤，主节点检查失败时不会进入临界区。
  auto handler = [&]() -> CoTryTask<RemoveChainRsp> {
    // 全局写锁持有到返回，防止 UpdateChain 在判空与删除之间添加成员。
    auto writerLock = co_await state.coScopedLock<"RemoveChain">();
    {
      // 共享指针维持快照的生命期，离开检查块后仍持有写锁。
      auto dataPtr = state.loadData();
      // 在同一份路由中检查链号和成员。
      const auto &ri = dataPtr->routingInfo;
      // getChain 缺项会触发致命检查，先把不存在的链转为参数错误。
      if (!ri.chains().count(chainId)) {
        // 若首次删除成功但应答丢失，重发到这里会得到 kInvalidArg。
        CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "chain {} not found", chainId);
      }
      // 确认存在后借用链记录，引用只在快照作用域内使用。
      const auto &ci = ri.getChain(chainId);
      // 即便所有成员都已离线，也须先把它们移出链。
      if (!ci.targets.empty()) {
        // 拒绝级联删除，保留原链及目标记录。
        CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "chain {} not empty", ci);
      }
    }

    // 等待清键和持久化路由版本递增在同一事务内提交。
    auto persistRes =
        // 事务可重试相同的删除，启用写租约校验时每次核对原租期。
        co_await logAndUpdateStoredRoutingInfo(state, *this, [&](kv::IReadWriteTransaction &txn) -> CoTryTask<void> {
          // 只清除 ChainInfo 键，旧表仍能解析出链号，但刷新后按该号可能查不到链。
          co_return co_await state.store_.clearChainInfo(txn, chainId);
        });
    // 未获提交成功时返回错误，跳过本地快照发布。
    CO_RETURN_ON_ERROR(persistRes);

    // 在路由副本中递增版本并移除链索引，在途读者仍可使用原快照。
    co_await updateMemoryRoutingInfo(state, *this, [&](RoutingInfo &ri) { ri.eraseChain(chainId); });
    // 本机发布完成即可应答，客户端还需刷新路由才能看到删除。
    co_return RemoveChainRsp::create();
  };
  // 没有可信的本机主租约时返回 kNotPrimary，否则等待删链结果。
  co_return co_await doAsPrimary(state, std::move(handler));
}
}  // namespace hf3fs::mgmtd