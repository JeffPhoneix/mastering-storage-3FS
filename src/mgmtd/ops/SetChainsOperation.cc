#include "SetChainsOperation.h"

#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
namespace {
// 将已通过校验的新链配置转换为持久化和内存共用的初始记录。
flat::ChainInfo makeChainInfo(const flat::ChainSetting &setting) {
  // 从空成员列表和空偏好列表开始，避免带入旧链的运行状态。
  flat::ChainInfo info;
  // 沿用配置给出的链号作为写入键。
  info.chainId = setting.chainId;
  // 每条新链从版本 1 开始，与整批共享的路由版本分开计数。
  info.chainVersion = flat::ChainVersion{1};
  // 依照上传顺序建立复制链，首个配置的目标排在链头。
  for (const auto &t : setting.targets) {
    // 链内只记录目标标识及公开状态，节点位置由目标索引维护。
    flat::ChainTargetInfo cti;
    // 以目标号关联后续存储节点上报的信息。
    cti.targetId = t.targetId;
    // 建链时公开状态设为 SERVING，插入目标索引时本地状态仍从 OFFLINE 开始。
    cti.publicState = flat::PublicTargetState::SERVING;
    // 直接按配置顺序追加，不采用查重集合的遍历顺序。
    info.targets.push_back(cti);
    // 只有显式要求记录偏好时才把初始顺序作为调序依据。
    if (setting.setPreferredTargetOrder) {
      // 与成员同步追加目标号，使初始偏好覆盖全链。
      info.preferredTargetOrder.push_back(cti.targetId);
    }
  }
  // 交给本批待写列表，暂不影响读者看到的路由。
  return info;
}

// 判断已有链能否接受重复上传，只比较链号和包含重复次数的成员集合。
Result<Void> ensureChainNotChanged(core::ServiceOperation &ctx,
                                   const flat::ChainInfo &oldChain,
                                   const flat::ChainSetting &newChain) {
  // 先确认新旧配置指向同一条链。
  if (oldChain.chainId != newChain.chainId) {
    // 链号不符时通过调用上下文报告整批配置无效。
    RETURN_AND_LOG_OP_ERR(ctx,
                          MgmtdCode::kInvalidChainTable,
                          "Chain id mismatch. old: {}. new: {}",
                          oldChain.chainId,
                          newChain.chainId);
  }
  // 成员数量变化说明上传试图增删目标。
  if (oldChain.targets.size() != newChain.targets.size()) {
    // 拒绝借批量建链接口修改已有链的规模。
    RETURN_AND_LOG_OP_ERR(ctx,
                          MgmtdCode::kInvalidChainTable,
                          "Target count of chain {} mismatch. old: {}. new: {}",
                          oldChain.chainId,
                          oldChain.targets.size(),
                          newChain.targets.size());
  }
  // 为旧链提取独立的目标号序列，避免改动快照中的复制顺序。
  std::vector<flat::TargetId> oldTargets(oldChain.targets.size());
  // 按下标仅复制标识，忽略运行期间变化的公开状态。
  for (size_t i = 0; i < oldTargets.size(); ++i) oldTargets[i] = oldChain.targets[i].targetId;
  // 排序消除轮换导致的位置差异。
  std::sort(oldTargets.begin(), oldTargets.end());

  // 为请求成员建立等长副本，保留原始配置的排列。
  std::vector<flat::TargetId> newTargets(newChain.targets.size());
  // 逐个读取配置目标号，不把设置偏好的开关纳入比较。
  for (size_t i = 0; i < newTargets.size(); ++i) newTargets[i] = newChain.targets[i].targetId;
  // 用相同排序规则让重复目标也能逐项对比。
  std::sort(newTargets.begin(), newTargets.end());

  // 长度相同仍可能替换了成员或改变了某个目标的出现次数。
  if (oldTargets != newTargets) {
    // 报出两组目标号并中止本批创建。
    RETURN_AND_LOG_OP_ERR(ctx,
                          MgmtdCode::kInvalidChainTable,
                          "Target mismatch of {}. old: [{}]. new: [{}]",
                          oldChain.chainId,
                          fmt::join(oldTargets, ","),
                          fmt::join(newTargets, ","));
  }
  // 成员一致时保留现有链版本、顺序和偏好。
  return Void{};
}

// 对照同一份路由筛选新增链，用跨链共享的目标集合检查本批冲突。
Result<Void> checkChains(core::ServiceOperation &ctx,
                         const RoutingInfo &ri,
                         std::span<const flat::ChainSetting> chains,
                         std::vector<flat::ChainInfo> &newChains,
                         robin_hood::unordered_set<flat::TargetId> &newTargets) {
  // 空批次与全部命中已有链的重放请求分开处理。
  if (chains.empty()) {
    // 没有提交任何链配置时返回无效链表错误。
    RETURN_AND_LOG_OP_ERR(ctx, MgmtdCode::kInvalidChainTable, "Empty chains");
  }

  // 逐条核对配置，失败时调用方会丢弃此前收集的候选项。
  for (const auto &chain : chains) {
    // 零链号不能用作新链标识。
    if (chain.chainId == 0) {
      // 在访问链索引前拒绝未指定链号的配置。
      RETURN_AND_LOG_OP_ERR(ctx, MgmtdCode::kInvalidChainTable, "Empty chain id");
    }
    // 上传的每条链至少要有一个目标，已有空链也不能通过此检查。
    if (chain.targets.empty()) {
      // 将缺少成员的链号带回错误，整批都不进入事务。
      RETURN_AND_LOG_OP_ERR(ctx,
                            MgmtdCode::kInvalidChainTable,
                            "Chain contains no targets. chain id: {}.",
                            chain.chainId.toUnderType());
    }
    // 只查已发布的链，本批候选尚未插入该索引。
    auto *p = ri.chains().find(chain.chainId);
    // 已存在的链按重复声明校验，不能借此覆盖原记录。
    if (p) {
      // existed chain
      // 成员不一致立即失败，一致也不加入待写列表。
      RETURN_ON_ERROR(ensureChainNotChanged(ctx, *p, chain));
    } else {
      // new chain
      // 对新链的每个目标同时检查存量占用和本批重复。
      for (const auto &cti : chain.targets) {
        // 正式目标表中即使是强制摘除后保留的目标也算占用，仅有孤立上报则不算。
        if (ri.getTargets().count(cti.targetId) || !newTargets.insert(cti.targetId).second) {
          // 同链重复和跨链复用都会拒绝整批配置。
          RETURN_AND_LOG_OP_ERR(ctx,
                                MgmtdCode::kInvalidChainTable,
                                "{} duplicated. chain id: {}",
                                cti.targetId,
                                chain.chainId.toUnderType());
        }
      }
      // 集合只对目标号去重，若两条新链同号但目标互不重叠，两条都会进入待写列表。
      newChains.push_back(makeChainInfo(chain));
    }
  }
  // 所有配置合法后调用方才能使用已收集的新增链。
  return Void{};
}
}  // namespace

// 在主节点一次提交本批缺少的链，再统一发布路由。
CoTryTask<SetChainsRsp> SetChainsOperation::handle(MgmtdState &state) {
  // 上传所属集群必须与服务端一致，防止向错误集群建链。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));
  // 按鉴权配置校验可写管理员身份，失败时不占用写锁。
  CO_RETURN_ON_ERROR(co_await state.validateAdmin(*this, req.user));

  // 借用操作对象持有的配置，外层协程等待处理结束才返回。
  const auto &chains = req.chains;

  // 将依赖当前路由的校验推迟到主节点身份确认后。
  auto handler = [&]() -> CoTryTask<SetChainsRsp> {
    // 持有全局写锁跨越事务重试和发布，避免其他请求抢先占用已检查的目标。
    auto writerLock = co_await state.coScopedLock<"SetChains">();

    // 只收集需要创建的链，原有链不会随事务重写。
    std::vector<flat::ChainInfo> newChains;

    {
      // 在取得写锁后读取当前快照，避免使用排队前的目标归属。
      auto dataPtr = state.loadData();

      // 临时集合只服务于这批新增链的查重，校验完即可释放。
      robin_hood::unordered_set<flat::TargetId> newTargets;
      // 借用整段请求并填充候选列表，首个错误直接结束持锁协程。
      CO_RETURN_ON_ERROR(
          checkChains(*this, dataPtr->routingInfo, std::span(chains.begin(), chains.size()), newChains, newTargets));
    }

    // 全部是相同成员的旧链时直接成功，不递增路由版本。
    if (newChains.empty()) co_return SetChainsRsp::create();

    // 整批共用一次持久化路由版本更新。
    auto commitRes =
        // 事务重试会重放同一批候选，启用租约校验时每次核对原租期。
        co_await logAndUpdateStoredRoutingInfo(state, *this, [&](kv::IReadWriteTransaction &txn) -> CoTryTask<void> {
          // 每次尝试都在同一个事务中逐条写入链记录。
          for (const auto &newChain : newChains) {
            // 任一写入失败就结束本次尝试，不能按已写条数发布部分路由。
            CO_RETURN_ON_ERROR(co_await state.store_.storeChainInfo(txn, newChain));
            XLOG_OP_DBG(*this, "store chain {} succeeded", serde::toJsonString(newChain));
          }
          // 所有写入已交给事务，仍需外层完成提交。
          co_return Void{};
        });
    // 事务最终报错时不执行内存插入，写锁随返回释放。
    CO_RETURN_ON_ERROR(commitRes);

    // 限制成功日志中的链明细数量，不限制创建数量。
    constexpr size_t kMaxLoggedChains = 100;
    // 小批次仅取实际存在的链，避免日志迭代器越界。
    size_t numLoggedChains = std::min(newChains.size(), kMaxLoggedChains);
    XLOG_OP_INFO(*this,
                 "{} new chains created: {} ...",
                 newChains.size(),
                 fmt::join(newChains.begin(), newChains.begin() + numLoggedChains, ","));

    // 提交成功后在同一份路由副本中递增版本并安装整批链。
    co_await updateMemoryRoutingInfo(state, *this, [&](RoutingInfo &ri) {
      // 遍历全部新链，日志截断不影响发布范围。
      for (auto &newChain : newChains) {
        // 此时事务已提交，同批重复链号会在第二次插入时触发致命检查。
        // 正常插入会清除同号目标的孤立标记，后台重算会跳过仍在保护期内的新链。
        ri.insertNewChain(newChain);
      }
    });
    // EC 恢复收到建链成功后才记录 TARGET_CREATED，此时管理端可能还没收到目标心跳。
    co_return SetChainsRsp::create();
  };
  // 只有持有可信主租约的节点执行建链，否则返回 kNotPrimary。
  co_return co_await doAsPrimary(state, std::move(handler));
}
}  // namespace hf3fs::mgmtd
