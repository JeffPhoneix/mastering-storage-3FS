#include "RotateAsPreferredOrderOperation.h"

#include "common/utils/StringUtils.h"
#include "mgmtd/service/helpers.h"
#include "mgmtd/service/updateChain.h"

namespace hf3fs::mgmtd {
// 每次只处理首个偏好不匹配的位置，返回这一步产生的链。
CoTryTask<RotateAsPreferredOrderRsp> RotateAsPreferredOrderOperation::handle(MgmtdState &state) {
  // 拒绝发往错误集群的调序请求。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));
  // 认证开启时验证可写管理员令牌，失败即停止轮换。
  CO_RETURN_ON_ERROR(co_await state.validateAdmin(*this, req.user));

  // 链号为零时无法确定偏好来源。
  if (req.chainId == 0) {
    // 在申请写锁前报告参数错误。
    CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "Empty chain id");
  }

  // 主节点确认后才开始计算，避免从副本读取过期顺序。
  auto handler = [&]() -> CoTryTask<RotateAsPreferredOrderRsp> {
    // 与后台链更新共用全局写锁，事务等待期间也禁止其他写者替换计算基础。
    auto writerLock = co_await state.coScopedLock<"RotateAsPreferredOrder">();

    // 无需移动时直接返回这份链副本，发生移动时保留链号和偏好。
    flat::ChainInfo chainInfo;
    // 扩展成员记录携带公开及本地状态，用于计算和比较。
    std::vector<ChainTargetInfoEx> oldTargets;
    {
      // 加锁后固定路由快照，链指针与目标指针都仅在本块内使用。
      auto dataPtr = state.loadData();
      // 用同版链和目标索引还原当前状态。
      const auto &ri = dataPtr->routingInfo;
      // 根据请求链号查找实际顺序及其偏好。
      auto *cp = ri.chains().find(req.chainId);
      // 缺少链记录时无法执行轮换。
      if (!cp) {
        // 返回 kChainNotFound，不把缺链视为无需调整。
        CO_RETURN_AND_LOG_OP_ERR(*this, MgmtdCode::kChainNotFound, "chain: {}", req.chainId.toUnderType());
      }
      // 复制链记录，使偏好在释放快照引用后仍有效。
      chainInfo = *cp;
      // 按实际链顺序收集成员，位置将与偏好逐项比较。
      for (const auto &ti : chainInfo.targets) {
        // 链记录决定位置，轮换所用的公开状态和本地状态都取自目标索引。
        auto *tp = ri.getTargets().find(ti.targetId);
        // 已登记成员却没有目标项会触发致命检查，不能跳过而改变链长。
        XLOGF_IF(FATAL, !tp, "Target not found. chain: {}. target: {}", req.chainId, ti.targetId);
        // 按原位置保存目标号及两种状态的副本。
        oldTargets.emplace_back(tp->base());
      }
    }

    // 手动轮换不要求全链都在服务，只检查首个错位处的期望目标是否为 SERVING。
    // 例如 [A,B,C] 首选正在服务的 C 时只把 A 离线移尾，得到 [B,C,A]，C 仍未到链首。
    auto newTargets = rotateAsPreferredOrder(oldTargets, chainInfo.preferredTargetOrder);
    // 偏好为空、已匹配或首个错位的期望目标未在服务时都保持原状。
    if (oldTargets == newTargets) {
      // 直接返回原链，不增加链版本和路由版本。
      co_return RotateAsPreferredOrderRsp::create(std::move(chainInfo));
    }

    // 本轮发生了移动，给新的复制顺序分配下一链版本。
    chainInfo.chainVersion = nextVersion(chainInfo.chainVersion);
    // 清空副本的旧成员，保留偏好供下一轮继续比较。
    chainInfo.targets.clear();
    // 按算法结果重建整个序列，包括被移到末尾的成员。
    for (const auto &ti : newTargets) {
      // 只写入链内的目标号和公开状态，扩展记录的本地状态不会随链保存。
      chainInfo.targets.push_back(ti);
    }

    // 等待新链记录与持久化路由版本同时提交。
    auto commitRes =
        // 事务重试复用本轮结果，客户端重发 RPC 则会按最新顺序重新判断错位。
        co_await logAndUpdateStoredRoutingInfo(state, *this, [&](kv::IReadWriteTransaction &txn) -> CoTryTask<void> {
          // 以链号覆盖原记录，保存新的成员顺序和链版本。
          co_return co_await state.store_.storeChainInfo(txn, chainInfo);
        });
    // 提交最终报错则不动本机路由及目标时间。
    CO_RETURN_ON_ERROR(commitRes);

    // 在路由副本上递增内存版本，完成链与目标索引修改后一起发布。
    co_await updateMemoryRoutingInfo(state, *this, [&](RoutingInfo &ri) {
      // 替换前读取原链，以便日志对照本轮移动结果。
      const auto &oldChain = ri.getChain(chainInfo.chainId);
      XLOG_OP_INFO(*this,
                   "{} change from {} to {}",
                   chainInfo.chainId,
                   serde::toJsonString(oldChain),
                   serde::toJsonString(chainInfo));
      // 更新链索引中的顺序、公开状态和版本。
      ri.updateChain(chainInfo.chainId, chainInfo);
      // 取同一单调时间标记本轮涉及的成员。
      auto steadyNow = SteadyClock::now();
      // 遍历新链全体成员，使目标索引与链内公开状态保持一致。
      for (const auto &cti : chainInfo.targets) {
        // 移尾时设为 OFFLINE 的本地状态只存在于候选副本，目标索引仅更新公开状态。
        ri.updateTarget(cti.targetId, [&](auto &ti) { ti.base().publicState = cti.publicState; });
        // 刷新独立热数据，后台链更新器可按此时间选中该链。
        state.hotData_.getOrCreateTarget(cti.targetId).setSteadyTs(steadyNow);
      }
    });

    // 本机快照已发布，返回单轮结果，不保证整个偏好序列已经就位。
    co_return RotateAsPreferredOrderRsp::create(std::move(chainInfo));
  };
  // 本机没有可信主租约时拒绝调序，否则等待持锁操作结束。
  co_return co_await doAsPrimary(state, std::move(handler));
}

}  // namespace hf3fs::mgmtd
