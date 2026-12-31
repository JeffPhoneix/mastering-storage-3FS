#include "SetPreferredTargetOrderOperation.h"

#include "common/utils/StringUtils.h"
#include "mgmtd/service/helpers.h"
#include "mgmtd/service/updateChain.h"

namespace hf3fs::mgmtd {
// 更新链的偏好元数据，保留当前复制顺序和链版本。
CoTryTask<SetPreferredTargetOrderRsp> SetPreferredTargetOrderOperation::handle(MgmtdState &state) {
  // 校验集群号，避免把偏好写到另一集群的同号链上。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));
  // 启用认证时先查用户并拒绝非管理员或只读令牌。
  CO_RETURN_ON_ERROR(co_await state.validateAdmin(*this, req.user));

  // 零不能标识要调整的链。
  if (req.chainId == 0) {
    // 返回参数错误，不进入主节点写入流程。
    CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "Empty chain id");
  }

  // 偏好可以只覆盖部分成员，但至少要指定一个目标。
  if (req.preferredTargetOrder.empty()) {
    // 空列表会被拒绝，无法借此请求清除偏好。
    CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "Empty preferredTargetOrder");
  }

  // 单独保存去重后的标识，避免排序改变调用者的优先级。
  std::set<flat::TargetId> uniqueIds;
  // 遍历整个请求，使不相邻的重复目标也能被识别。
  for (auto id : req.preferredTargetOrder) {
    // 相同标识只占集合中的一个位置。
    uniqueIds.insert(id);
  }

  // 集合比原序列短说明同一成员被分配了多个位置。
  if (uniqueIds.size() != req.preferredTargetOrder.size()) {
    // 直接拒绝重复项，不替调用者选择保留哪个位置。
    CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "Found duplicated target id in preferredTargetOrder");
  }

  // 只有链成员关系需要在主节点的当前快照中验证。
  auto handler = [&]() -> CoTryTask<SetPreferredTargetOrderRsp> {
    // 全局写锁覆盖成员检查到发布，避免并发移除让偏好引用已离链目标。
    auto writerLock = co_await state.coScopedLock<"SetPreferredTargetOrder">();

    // 复制完整链以便只替换偏好字段后写回。
    flat::ChainInfo chainInfo;
    // 保存链内成员对应的目标信息，后续在快照作用域外检查归属。
    std::vector<ChainTargetInfoEx> oldTargets;
    {
      // 锁内取得快照，借用的链和目标指针都由它维持有效。
      auto dataPtr = state.loadData();
      // 链索引和目标索引取自同一次发布。
      const auto &ri = dataPtr->routingInfo;
      // 按请求中的链号查找要保存偏好的记录。
      auto *cp = ri.chains().find(req.chainId);
      // 请求不能为尚未登记的链预设偏好。
      if (!cp) {
        // 缺链时返回专用错误，释放写锁且不写存储。
        CO_RETURN_AND_LOG_OP_ERR(*this, MgmtdCode::kChainNotFound, "chain: {}", req.chainId.toUnderType());
      }
      // 复制现有链版本和成员序列，后续比较也使用这份副本。
      chainInfo = *cp;
      // 逐个验证整条链的成员，即使偏好只列出其中一部分。
      for (const auto &ti : chainInfo.targets) {
        // 以链内目标号查找全局目标记录。
        auto *tp = ri.getTargets().find(ti.targetId);
        // 链引用了不存在的目标属于内部索引不一致，会触发致命检查。
        XLOGF_IF(FATAL, !tp, "Target not found. chain: {}. target: {}", req.chainId, ti.targetId);
        // 提取标识和状态副本，离开作用域后不再依赖目标指针。
        oldTargets.emplace_back(tp->base());
      }
    }

    // 对每个不同的偏好目标验证成员资格，不要求反向覆盖整条链。
    for (auto id : uniqueIds) {
      // 只要找不到其中一个成员，就拒绝整个偏好列表。
      if (!std::any_of(oldTargets.begin(), oldTargets.end(), [id](const ChainTargetInfoEx &info) {
            // 以目标号匹配，离线成员也可以列入偏好。
            return info.targetId == id;
          })) {
        // 返回不属于本链的目标号，旧偏好保持不变。
        CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "{} not found in chain", id);
      }
    }

    // 按原始顺序比较，成员相同但位置不同仍算变更。
    if (chainInfo.preferredTargetOrder == req.preferredTargetOrder) {
      // 完全相同则返回当前链，跳过事务和热数据更新时间。
      co_return SetPreferredTargetOrderRsp::create(std::move(chainInfo));
    }

    // 保存请求原序列，保持成员实际顺序不变。
    chainInfo.preferredTargetOrder = req.preferredTargetOrder;

    // do not increase RoutingInfoVersion
    // 单独提交链记录，启用写租约校验时重试也须匹配初始租期。
    auto commitRes = co_await withReadWriteTxn(state, [&](kv::IReadWriteTransaction &txn) -> CoTryTask<void> {
      // 按链号覆盖完整记录，绕过会提升全局路由版本的写入入口。
      co_return co_await state.store_.storeChainInfo(txn, chainInfo);
    });
    // 最终未确认提交成功时不发布偏好，也不刷新目标时间。
    CO_RETURN_ON_ERROR(commitRes);

    // 直接在管理数据副本上修改，按路由版本刷新时不会因此单独收到新版。
    state.rcuUpdateData([&](MgmtdData &data) {
      // 在替换前取得旧值用于记录偏好变化。
      const auto &oldChain = data.routingInfo.getChain(chainInfo.chainId);
      XLOG_OP_INFO(*this,
                   "{} change preferredTargetOrder from {} to {}",
                   chainInfo.chainId,
                   serde::toJsonString(oldChain.preferredTargetOrder),
                   serde::toJsonString(chainInfo.preferredTargetOrder));
      // 更新已有链的索引项，回调返回后才发布快照。
      data.routingInfo.updateChain(chainInfo.chainId, chainInfo);
      // 给本次列出的所有目标使用同一单调时钟时间点。
      auto steadyNow = SteadyClock::now();
      // 仅遍历新偏好中的目标，未列出的成员不刷新时间。
      for (auto tid : req.preferredTargetOrder) {
        // 后台更新器按时间筛选候选链，是否自动调序还取决于配置和成员状态。
        state.hotData_.getOrCreateTarget(tid).setSteadyTs(steadyNow);
      }
    });

    // 直接向调用者返回带新偏好的链，无需等待后台轮换。
    co_return SetPreferredTargetOrderRsp::create(std::move(chainInfo));
  };
  // 主租约缺失或指向别处时返回 kNotPrimary，不执行偏好写入。
  co_return co_await doAsPrimary(state, std::move(handler));
}

}  // namespace hf3fs::mgmtd
