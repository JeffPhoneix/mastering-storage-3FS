#include "UpdateChainOperation.h"

#include "common/utils/StringUtils.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "mgmtd/service/helpers.h"
#include "mgmtd/service/updateChain.h"

namespace hf3fs::mgmtd {
// 对已有链增删单个目标，按模式决定是否保留独立的目标记录。
CoTryTask<UpdateChainRsp> UpdateChainOperation::handle(MgmtdState &state) {
  // 校验请求集群，防止链号与目标号在其他集群误匹配。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));
  // 启用鉴权时先核实管理员及令牌写权限，失败即返回。
  CO_RETURN_ON_ERROR(co_await state.validateAdmin(*this, req.user));

  // 零链号无法定位待变更的成员列表。
  if (req.chainId == 0) {
    // 缺少链号时直接报参数错误，不尝试创建链。
    CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "Empty chain id");
  }

  // 四种模式都要求明确指定非零目标号。
  if (req.targetId == 0) {
    // 缺少目标号时不能把请求解释为删除整链。
    CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "Empty target id");
  }

  // 只允许普通或强制增删，防止未知枚举值落入删除分支。
  if (req.mode != UpdateChainReq::Mode::ADD && req.mode != UpdateChainReq::Mode::REMOVE &&
      req.mode != UpdateChainReq::Mode::FORCE_ADD && req.mode != UpdateChainReq::Mode::FORCE_REMOVE) {
    // 返回无效参数并记录模式名和数值。
    CO_RETURN_AND_LOG_OP_ERR(*this,
                             StatusCode::kInvalidArg,
                             "Unsupported mode: {}({})",
                             hf3fs::toStringView(req.mode),
                             static_cast<int>(req.mode));
  }

  // 把依赖当前成员关系的检查放到主节点上执行。
  auto handler = [&]() -> CoTryTask<UpdateChainRsp> {
    // 用全局写锁覆盖归属检查、事务重试和发布，防止并发请求将同一目标加入两条链。
    auto writerLock = co_await state.coScopedLock<"UpdateChain">();

    // 全部修改先落在链副本上，校验失败可直接丢弃。
    flat::ChainInfo chainInfo;
    {
      // 等到写锁后才读取快照，避免沿用排队前的成员关系。
      auto dataPtr = state.loadData();
      // 在同一版路由中核对链内成员与独立的目标索引。
      const auto &ri = dataPtr->routingInfo;
      // 按请求链号定位现有链，新增成员也要求链已存在。
      auto *cp = ri.chains().find(req.chainId);
      // 查无此链时强制模式也不会自动建链。
      if (!cp) {
        // 直接返回 kChainNotFound，释放写锁。
        CO_RETURN_AND_LOG_OP_ERR(*this, MgmtdCode::kChainNotFound, "chain: {}", req.chainId.toUnderType());
      }
      // 全局目标记录可能在强制移除后继续存在，不能仅凭它判断归属。
      auto *tp = ri.getTargets().find(req.targetId);
      // 复制当前版本、成员和偏好，供后续修改或幂等返回。
      chainInfo = *cp;
      // 普通新增要求目标号尚未登记，强制移除留下的记录也算占用。
      if (req.mode == UpdateChainReq::Mode::ADD && tp) {
        // 目标已存在时拒绝覆盖其位置和状态。
        CO_RETURN_AND_LOG_OP_ERR(*this, MgmtdCode::kTargetExisted, "target: {}", req.targetId.toUnderType());
      }
      // 强制加入用于重新挂接已有目标，需验证该目标已离开其他链。
      if (req.mode == UpdateChainReq::Mode::FORCE_ADD) {
        // 必须有可供复用的目标记录。
        if (!tp) {
          // 缺少原记录时返回 kTargetNotFound，不能走新建目标路径。
          CO_RETURN_AND_LOG_OP_ERR(*this, MgmtdCode::kTargetNotFound, "target: {}", req.targetId.toUnderType());
        }
        // FORCE_REMOVE retains TargetInfo for EC recovery; check actual chain membership.
        // 扫描所有已发布链的实际成员，排除仍被其他链使用的情况。
        for (const auto &[chainId, chain] : ri.chains()) {
          // 本链内的重复加入稍后按幂等成功处理。
          if (chainId == req.chainId) continue;
          // 逐个核对其他链成员，不能只依赖目标记录中可能残留的旧链号。
          for (const auto &target : chain.targets) {
            // 任意一条其他链仍包含该目标就禁止重新挂接。
            if (target.targetId == req.targetId) {
              // 报出冲突链号，要求先完成原链的成员移除。
              CO_RETURN_AND_LOG_OP_ERR(*this,
                                       MgmtdCode::kTargetExisted,
                                       "target {} is still in chain {}",
                                       req.targetId.toUnderType(),
                                       chainId.toUnderType());
            }
          }
        }
        // 另行记录请求是否已在本链生效。
        bool targetAlreadyInChain = false;
        // 按当前链的实际成员检查强制加入的重放请求。
        for (auto &target : cp->targets) {
          // 命中相同目标号即视为已完成加入。
          if (target.targetId == req.targetId) {
            // 标记为已存在，避免后续重复追加。
            targetAlreadyInChain = true;
            // 确认命中即可结束本链扫描。
            break;
          }
        }
        // 已在本链时无需再检查其他成员的在线状态。
        if (targetAlreadyInChain) {
          // 返回现有链，即使上次加入后链已恢复服务也可重放成功。
          co_return UpdateChainRsp::create(std::move(chainInfo));
        }
      }
      // 仅对真正要追加的强制加入请求检查恢复条件。
      if (req.mode == UpdateChainReq::Mode::FORCE_ADD) {
        // 初始允许空链接收恢复目标。
        bool alreadyOnline = false;
        // 检查目的链上的每个现有成员，判断能否接入恢复副本。
        for (auto &target : cp->targets) {
          // 强制加入前，每个已有成员都必须处于 OFFLINE 或 LASTSRV 状态。
          if (target.publicState != flat::PublicTargetState::OFFLINE &&
              target.publicState != flat::PublicTargetState::LASTSRV) {
            // 发现其他公开状态便标记目的链不满足恢复条件。
            alreadyOnline = true;
            // 一项冲突即可拒绝，无需继续统计。
            break;
          }
        }
        // 链内存在不允许的状态时禁止强制接入。
        if (alreadyOnline) {
          // 此处的 kTargetExisted 表示目的链状态冲突，待加入目标未必在链内。
          CO_RETURN_AND_LOG_OP_ERR(*this,
                                   MgmtdCode::kTargetExisted,
                                   "Some target already online on chain {}",
                                   req.chainId.toUnderType());
        }
      }
    }

    // 两种加入方式共用链内追加规则，目标索引的处理留到提交后区分。
    if (req.mode == UpdateChainReq::Mode::ADD || req.mode == UpdateChainReq::Mode::FORCE_ADD) {
      // already checked req.targetId is not present in any chain,
      // directly append it into this chain
      // 构造链内成员记录，不把旧目标的位置信息复制进链。
      flat::ChainTargetInfo cti;
      // 使用已通过占用检查的目标号。
      cti.targetId = req.targetId;
      // 新成员先以 OFFLINE 追加，强制加入也不直接授予服务角色。
      cti.publicState = flat::PublicTargetState::OFFLINE;

      // 成员集合变化需要新的链版本。
      chainInfo.chainVersion = nextVersion(chainInfo.chainVersion);
      // 先放到链尾，EC 恢复若要改选链头会另调 RotateLastSrv。
      chainInfo.targets.push_back(cti);
      // 用追加前的成员数判断偏好是否完整，原链为空且偏好为空时也满足。
      if (chainInfo.preferredTargetOrder.size() == chainInfo.targets.size() - 1) {
        // 仅为原先完整的偏好补上新成员，部分偏好保持原样。
        chainInfo.preferredTargetOrder.push_back(req.targetId);
      }
    } else {
      // 入口已过滤非法模式，这里诊断意外进入删除路径的其他取值。
      XLOGF_IF(DFATAL,
               req.mode != UpdateChainReq::Mode::REMOVE && req.mode != UpdateChainReq::Mode::FORCE_REMOVE,
               "Invalid mode: {}",
               static_cast<int>(req.mode));
      // 在链副本中定位待删成员，独立目标记录的存在不能替代成员检查。
      auto tit = std::find_if(chainInfo.targets.begin(), chainInfo.targets.end(), [&](const auto &cti) {
        // 按目标号匹配，保留迭代器供状态检查和删除使用。
        return cti.targetId == req.targetId;
      });
      // 未命中时区分普通删除错误与强制删除重放。
      if (tit == chainInfo.targets.end()) {
        // 普通移除要求指定目标确实属于该链。
        if (req.mode == UpdateChainReq::Mode::REMOVE) {
          // 返回缺少成员的错误，同时标明目标号和链号。
          CO_RETURN_AND_LOG_OP_ERR(*this,
                                   MgmtdCode::kTargetNotFound,
                                   "target {} is not found in chain {}",
                                   req.targetId.toUnderType(),
                                   req.chainId.toUnderType());
        } else {
          // 强制移除的目的已达成，直接返回现有链且不再递增版本。
          co_return UpdateChainRsp::create(std::move(chainInfo));
        }
      }
      // 普通移除仅允许 OFFLINE，强制移除可跳过公开状态限制。
      if (tit->publicState != flat::PublicTargetState::OFFLINE && req.mode != UpdateChainReq::Mode::FORCE_REMOVE) {
        // 即使处于 LASTSRV 也不能普通移除，错误中附带当前状态。
        CO_RETURN_AND_LOG_OP_ERR(*this,
                                 StatusCode::kInvalidArg,
                                 "Do not allow to remove target {} from chain {}: state is {}",
                                 req.targetId.toUnderType(),
                                 req.chainId.toUnderType(),
                                 hf3fs::toStringView(tit->publicState));
      }

      // 确定可以删除后再提升链版本。
      chainInfo.chainVersion = nextVersion(chainInfo.chainVersion);
      // 移除该位置并保留其他成员的相对顺序，删至空链仍保留链记录。
      chainInfo.targets.erase(tit);
      // 偏好允许只列部分目标，需要单独查找被删成员。
      if (auto it =
              std::find(chainInfo.preferredTargetOrder.begin(), chainInfo.preferredTargetOrder.end(), req.targetId);
          // 只有原偏好确实包含该目标时才修改列表。
          it != chainInfo.preferredTargetOrder.end()) {
        // 清掉失效偏好，避免后续调序查找已离链成员。
        chainInfo.preferredTargetOrder.erase(it);
      }
    }

    // 将成员变更与全局路由版本递增放在同一事务中提交。
    auto commitRes =
        // 重试沿用已算好的链副本，按配置校验主节点、租约期限和起始时间。
        co_await logAndUpdateStoredRoutingInfo(state, *this, [&](kv::IReadWriteTransaction &txn) -> CoTryTask<void> {
          // 只有普通移除清理独立目标键，强制移除为 EC 恢复保留该记录。
          if (req.mode == UpdateChainReq::Mode::REMOVE) {
            // 清键失败就结束这次事务尝试，避免只提交链内删除。
            CO_RETURN_ON_ERROR(co_await state.store_.clearTargetInfo(txn, req.targetId));
          }
          // 按链号写回新版本、成员和偏好，最终提交由外层事务负责。
          co_return co_await state.store_.storeChainInfo(txn, chainInfo);
        });
    // 最终未确认提交成功则返回错误，不在本机发布候选链。
    CO_RETURN_ON_ERROR(commitRes);

    // 在同一份路由副本中推进版本并修改两个索引，回调结束后原子发布。
    co_await updateMemoryRoutingInfo(state, *this, [&](RoutingInfo &ri) {
      // 取得旧记录用于对照本次成员与版本变化。
      const auto &oldChain = ri.getChain(req.chainId);
      XLOG_OP_INFO(*this,
                   "{} change from {} to {}",
                   chainInfo.chainId,
                   serde::toJsonString(oldChain),
                   serde::toJsonString(chainInfo));
      // 先替换链记录，后续普通删除会检查目标已从链中消失。
      ri.updateChain(req.chainId, chainInfo);
      // 普通新增需要为链尾成员创建全新的目标索引项。
      if (req.mode == UpdateChainReq::Mode::ADD) {
        // 检查追加位置是否仍对应请求目标，避免为其他成员建索引。
        XLOGF_IF(DFATAL,
                 req.targetId != chainInfo.targets.back().targetId,
                 "targetId mismatch: {} and {}",
                 req.targetId.toUnderType(),
                 chainInfo.targets.back().targetId.toUnderType());
        // 登记新目标并清除同号孤立标记，本地状态从 OFFLINE 开始。
        ri.insertNewTarget(req.chainId, chainInfo.targets.back());
      // 强制加入已确认旧目标存在，沿用其位置和本地状态。
      } else if (req.mode == UpdateChainReq::Mode::FORCE_ADD) {
        // 只改动已有目标副本中的归属和公开状态。
        ri.updateTarget(req.targetId, [&](auto &target) {
          // 将可能仍指向恢复链的旧链号换成目的链号。
          target.base().chainId = req.chainId;
          // 与刚追加的链尾记录同步为 OFFLINE，等待后续恢复或轮换。
          target.base().publicState = chainInfo.targets.back().publicState;
        });
      // 普通移除还要删除内存目标，强制移除则保持目标索引原样。
      } else if (req.mode == UpdateChainReq::Mode::REMOVE) {
        // 再核对目标离线且已脱链后移除索引项。
        ri.removeTarget(req.chainId, req.targetId);
      }
    });

    // 返回已发布的链供管理端展示，响应不等待存储节点刷新路由。
    co_return UpdateChainRsp::create(std::move(chainInfo));
  };
  // 主租约不可用或不属于本机时返回 kNotPrimary，否则等待成员变更完成。
  co_return co_await doAsPrimary(state, std::move(handler));
}

}  // namespace hf3fs::mgmtd
