#include "RotateLastSrvOperation.h"

#include "common/utils/StringUtils.h"
#include "mgmtd/service/helpers.h"
#include "mgmtd/service/updateChain.h"

namespace hf3fs::mgmtd {
// 选择新的 LASTSRV 成员并同步其他成员的公开状态。
CoTryTask<RotateLastSrvRsp> RotateLastSrvOperation::handle(MgmtdState &state) {
  // 集群号必须匹配，避免在另一集群改选恢复起点。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));
  // 开启鉴权时只有可写管理员令牌能执行这项轮换。
  CO_RETURN_ON_ERROR(co_await state.validateAdmin(*this, req.user));

  // 无论是否指定接替者都必须提供非零链号。
  if (req.chainId == 0) {
    // 拒绝缺少链号的请求，不尝试从目标反查所属链。
    CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "Empty chain id");
  }

  // 主节点验证通过后再读取用于轮换的成员状态。
  auto handler = [&]() -> CoTryTask<RotateLastSrvRsp> {
    // 全局写锁串行化恢复选头与后台链更新，跨提交持有并在协程退出时释放。
    auto writerLock = co_await state.coScopedLock<"RotateLastSrv">();

    // 保存待返回的链副本，允许无变化时直接交还原记录。
    flat::ChainInfo chainInfo;
    // 用扩展记录保留成员顺序、公开状态和本地状态。
    std::vector<ChainTargetInfoEx> oldTargets;
    {
      // 从持锁后的当前快照提取轮换输入。
      auto dataPtr = state.loadData();
      // 链与目标信息共用快照，避免把旧链头与新成员状态拼在一起。
      const auto &ri = dataPtr->routingInfo;
      // 按链号定位实际成员列表。
      auto *cp = ri.chains().find(req.chainId);
      // 无法在不存在的链上选择 LASTSRV。
      if (!cp) {
        // 返回缺链错误，区别于后面指定了链外目标的参数错误。
        CO_RETURN_AND_LOG_OP_ERR(*this, MgmtdCode::kChainNotFound, "chain: {}", req.chainId.toUnderType());
      }
      // 复制链记录，释放快照引用后仍可重建和持久化。
      chainInfo = *cp;
      // 按链头到链尾依次还原目标状态，缺省轮换依赖这一顺序。
      for (const auto &ti : chainInfo.targets) {
        // 用链内标识查找完整的目标记录。
        auto *tp = ri.getTargets().find(ti.targetId);
        // 目标索引缺项属于内部错误，不能略过成员再选头。
        XLOGF_IF(FATAL, !tp, "Target not found. chain: {}. target: {}", req.chainId, ti.targetId);
        // 将目标号及公开、本地状态复制到对应位置。
        oldTargets.emplace_back(tp->base());
      }
    }

    // 两种选头方式都先生成候选序列，再统一判断是否需要提交。
    std::vector<ChainTargetInfoEx> newTargets;
    // 未指定接替者时按当前位置轮换，若应答丢失后重发，可能再次移走新链头。
    if (!req.first) {
      // 至少两个成员且链头为 LASTSRV 才把链头移到末尾，由次位接任，其余置为 OFFLINE。
      newTargets = rotateLastSrv(oldTargets);
    } else {
      // EC 恢复可显式指定已加入本链的备份目标作为恢复起点。
      auto id = *req.first;
      // 先确认目标在链内，避免轮换函数使用无效的位置下标。
      if (!std::any_of(oldTargets.begin(), oldTargets.end(), [id](const ChainTargetInfoEx &info) {
            // 只检查成员身份，不要求原链头为 LASTSRV，也不要求接替者本地在线。
            return info.targetId == id;
          })) {
        // 指定链外成员时拒绝请求，不能通过轮换添加成员。
        CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "{} not found in chain", id);
      }
      // 指定目标移到首位并设为 LASTSRV，其他成员保持相对次序且公开状态改为 OFFLINE。
      newTargets = rotateAsFirst(oldTargets, id);
    }
    // 逐项比较顺序和状态，即使指定原链头也可能需要重写公开状态。
    if (oldTargets == newTargets) {
      // 结果一致则原样返回，跳过版本更新和目标时间刷新。
      co_return RotateLastSrvRsp::create(std::move(chainInfo));
    }

    // 为本轮成员顺序或状态变化递增链版本。
    chainInfo.chainVersion = nextVersion(chainInfo.chainVersion);
    // 只清空旧成员序列，保留链上的偏好配置。
    chainInfo.targets.clear();
    // 从选定的链头开始按新位置写入所有成员。
    for (const auto &ti : newTargets) {
      // 链内仅保留标识和公开状态，本地状态仍由目标索引维护。
      chainInfo.targets.push_back(ti);
    }

    // 把恢复顺序与新的全局路由版本放入同一事务。
    auto commitRes =
        // 事务重试时复用已选出的链头，不会再次把次位提升。
        co_await logAndUpdateStoredRoutingInfo(state, *this, [&](kv::IReadWriteTransaction &txn) -> CoTryTask<void> {
          // 此处只将链记录写入事务，提交由外层完成。
          co_return co_await state.store_.storeChainInfo(txn, chainInfo);
        });
    // 未确认成功便返回错误，跳过本机发布。
    CO_RETURN_ON_ERROR(commitRes);

    // 在同一份路由副本上提升版本并更新链与目标索引。
    co_await updateMemoryRoutingInfo(state, *this, [&](RoutingInfo &ri) {
      // 保留替换前的链供日志核对 LASTSRV 交接。
      const auto &oldChain = ri.getChain(chainInfo.chainId);
      XLOG_OP_INFO(*this,
                   "{} change from {} to {}",
                   chainInfo.chainId,
                   serde::toJsonString(oldChain),
                   serde::toJsonString(chainInfo));
      // 先将新头和剩余成员顺序写入链索引。
      ri.updateChain(chainInfo.chainId, chainInfo);
      // 用同一时间标记此次轮换涉及的所有目标。
      auto steadyNow = SteadyClock::now();
      // 逐一同步新头及其余离线成员，避免两个索引展示不同角色。
      for (const auto &cti : chainInfo.targets) {
        // 只改公开状态，选为 LASTSRV 并不代表目标本地已恢复服务。
        ri.updateTarget(cti.targetId, [&](auto &ti) { ti.base().publicState = cti.publicState; });
        // 更新热数据中的单调时间，供后台链更新和心跳超时判断读取。
        state.hotData_.getOrCreateTarget(cti.targetId).setSteadyTs(steadyNow);
      }
    });

    // EC 恢复随后刷新路由并检查链版本是否超过恢复前的基准，不等待新头进入 SERVING。
    co_return RotateLastSrvRsp::create(std::move(chainInfo));
  };
  // 先检查本机主租约，失败返回 kNotPrimary 且不会进入选头流程。
  co_return co_await doAsPrimary(state, std::move(handler));
}

}  // namespace hf3fs::mgmtd
