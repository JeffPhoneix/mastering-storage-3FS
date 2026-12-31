#include "RoutingInfo.h"

#include "MgmtdConfig.h"
#include "core/utils/ServiceOperation.h"
#include "helpers.h"

namespace hf3fs::mgmtd {

// 为初始快照创建独立空表，后续复制 RoutingInfo 时才会共享节点数据。
RoutingInfo::RoutingInfo()
    : nodeMap_(std::make_shared<NodeMap>()) {}

// 后台改链的各批事务全部成功后才调用，任一批失败都不会在此发布已提交的前几批。
void RoutingInfo::applyChainTargetChanges(core::ServiceOperation &ctx,
                                          const std::vector<flat::ChainInfo> &changedChains) {
  // 逐条应用 changedChains 中已计算好版本和成员顺序的链。
  for (const auto &chain : changedChains) {
    // 在替换映射根之前取得旧定义，供 ctx 记录本次状态迁移。
    const auto &oldChain = getChain(chain.chainId);
    XLOG_OP_INFO(ctx,
                 "{} change from {} to {}",
                 chain.chainId,
                 serde::toJsonString(oldChain),
                 serde::toJsonString(chain));
    // 先替换副本中的链定义，待所有成员同步完毕后由外层一次发布。
    chains_ = std::move(chains_).set(chain.chainId, chain);
    // 遍历新链的所有成员，避免按目标号查询时仍读到旧角色。
    for (const auto &cti : chain.targets) {
      // 仅覆盖公开状态，心跳报告的本地状态和位置继续沿用目标表中的值。
      updateTarget(cti.targetId, [&](auto &ti) { ti.base().publicState = cti.publicState; });
    }
  }
}

// 管理操作已构造好新链，这里只替换链索引中的记录。
void RoutingInfo::updateChain(flat::ChainId cid, const flat::ChainInfo &chain) {
  // 更新路径要求 cid 已存在，误把新增当更新会触发致命检查。
  XLOGF_IF(FATAL, !chains_.count(cid), "cid = {}", cid.toUnderType());
  // 按调用方提供的键写入，不额外递增链版本。
  chains_ = std::move(chains_).set(cid, chain);
}

// 为已确认存在的链提供引用，引用的有效期依赖当前映射中的记录。
const flat::ChainInfo &RoutingInfo::getChain(flat::ChainId cid) const {
  // 用链号定位共享结构中的值，避免复制整个成员列表。
  auto *p = chains_.find(cid);
  // 缺失在此接口中属于致命错误，可缺省的查询需先自行查表。
  XLOGF_IF(FATAL, !p, "cid = {}", cid.toUnderType());
  // 将记录借给调用方，替换映射前应完成对旧值的读取。
  return *p;
}

// 存储心跳需要改动冷数据时在写锁内合并，调用方已单独更新热数据的时间和用量。
void RoutingInfo::localUpdateTargets(flat::NodeId nodeId,
                                     const std::vector<flat::LocalTargetInfo> &targets,
                                     const MgmtdConfig &config) {
  // 同份心跳引起的关键变化共用一个单调时刻，供后台与上次扫描时间比较。
  auto steadyNow = SteadyClock::now();

  // 取出来源节点上一批孤立目标的编号集合，首次上报时建立空集合。
  auto &orphans = orphanTargetsByNodeId[nodeId];
  // 仅进入慢路径才清理旧详情，若本次只更新热数据，消失的孤立目标仍可能留在索引中。
  for (auto tid : orphans) {
    // 删除旧详情，当前心跳中仍存在的目标稍后会重新登记。
    orphanTargetsByTargetId.erase(tid);
  }
  // 保留节点对应的集合对象，供本轮重新填充。
  orphans.clear();

  // 以正式目标表为准，强制脱链但仍有记录的目标也走更新分支。
  for (const auto &lti : targets) {
    // 以目标号匹配正式记录，不能仅凭上报的链号认定成员身份。
    auto *existing = targets_.find(lti.targetId);
    // 正式目标沿用原记录中的公开状态和持久化进度。
    if (existing) {
      // 在替换记录之前借用旧协议字段作为版本判断的依据。
      const auto &base = existing->base();

      // 与心跳快速路径的判定保持一致，决定是否跳过这条冷数据更新。
      bool shouldIgnore = [&] {
        // 零版本无法比较新旧，关闭过滤时同样直接接受上报。
        if (lti.chainVersion == 0 || !config.heartbeat_ignore_stale_targets()) return false;
        // 优先按上报的链号检查版本，未携带链号时退回目标表中的归属。
        auto chainId = lti.chainId != flat::ChainId{} ? lti.chainId : base.chainId;
        // 若上报了新的归属，按新链的版本过滤，此处不核对其成员列表。
        auto *chainPtr = chains_.find(chainId);
        // 找不到链时无法确认心跳对应的成员视图。
        if (!chainPtr) {
          XLOGF(DFATAL, "chain {} is not found! lti: {}, base: {}", chainId, lti, base);
          // 若诊断后继续执行，忽略该目标的冷字段并继续处理其余上报。
          return true;
        }
        // 只有管理端版本严格领先才丢弃，相同或更高的上报版本可通过。
        return chainPtr->chainVersion > lti.chainVersion;
      }();

      // 即使跳过本条，HeartbeatOperation 已刷新该目标的用量和超时检查所用的活动时间。
      if (!shouldIgnore) {
        // 在副本上合并，保持旧路由快照的目标值不变。
        auto copy = *existing;
        // 通过协议部分修改本轮心跳拥有的字段。
        auto &copyBase = copy.base();

        // 这里仅把本地状态或所在节点变化计为关键变化，单独换盘不触发此条件。
        bool importantInfoChanged = copyBase.localState != lti.localState || copyBase.nodeId != nodeId;
        // 即使链公开角色不变，后台也需能识别这两类变化。
        if (importantInfoChanged) {
          // 即使重算后成员顺序和角色都没变，链更新器也能据此标记路由待升版。
          copy.importantInfoChangedTime = steadyNow;
        }

        // 本地状态供下一轮改链判断是否可服务或需要同步。
        copyBase.localState = lti.localState;
        // 以本次心跳的来源节点更新位置。
        copyBase.nodeId = nodeId;
        // 直接接收可空的盘索引，供位置持久化任务比较。
        copyBase.diskIndex = lti.diskIndex;
        // 只有明确上报了不同的非零链号才修改目标归属。
        if (lti.chainId != flat::ChainId{} && lti.chainId != copyBase.chainId) {
          XLOGF(WARN, "target {} is moved from {} into {}", lti.targetId, copyBase.chainId, lti.chainId);
          // 这里只改目标侧链号，不重排两条链的成员列表。
          copyBase.chainId = lti.chainId;
        }
        // 严格按禁用时间戳合并，同一时刻或更旧的报告不能覆盖已有决定。
        if (copyBase.disabledTimestamp < lti.disabledTimestamp) {
          // 较新的报告既可禁用也可解除禁用。
          copyBase.disabled = lti.disabled;
          // 推进当前时间戳，已持久化时间戳留给后台提交成功后更新。
          copyBase.disabledTimestamp = lti.disabledTimestamp;
        }

        // 一次写回合并后的所有冷字段，后续迭代从新映射查找。
        targets_ = std::move(targets_).set(lti.targetId, std::move(copy));
      }
    // 正式表查不到的目标只登记到孤立索引，心跳不能自动把它加入链。
    } else {
      // only insert to orphans, not targets
      // 记录来源节点到目标的反向引用，供下次心跳清理。
      orphans.insert(lti.targetId);
      // 详情只按目标号索引，其他节点先前上报的同号记录也会被覆盖。
      auto &ti = orphanTargetsByTargetId[lti.targetId];
      // 重置整条记录，避免沿用旧归属或旧禁用时间。
      ti = flat::TargetInfo();  // ensure clean state
      // 让详情中的目标号与索引键保持一致。
      ti.targetId = lti.targetId;
      // 只记录本地观测，公开角色保持默认无效值。
      ti.localState = lti.localState;
      // 后续转为正式成员时按此节点号清除反向引用。
      ti.nodeId = nodeId;
      // 保留可选盘位置，便于管理侧识别孤立目标。
      ti.diskIndex = lti.diskIndex;
      // usedSize is maintained in HotData only.
      // 与刚重置的默认时间比较，只有更新的禁用信息才会写入。
      if (ti.disabledTimestamp < lti.disabledTimestamp) {
        // 按本次上报保留禁用标志。
        ti.disabled = lti.disabled;
        // 一并保存标志对应的时间，供查询者判断来源时间。
        ti.disabledTimestamp = lti.disabledTimestamp;
      }
    }
  }
}

namespace {
// 为建链和普通加成员构造统一的初始记录，已知存储中尚无该目标的位置。
TargetInfo makeNewTargetInfo(flat::ChainId cid, const flat::ChainTargetInfo &cti) {
  // 从 cid 和成员项提取归属及公开角色，本地状态先设为 OFFLINE 等待心跳。
  TargetInfo ti(makeTargetInfo(cid, cti));
  // A brand-new target has no persisted record (UpdateChain REMOVE clears it and fresh ids
  // never had one), so its persisted state is known to be empty. Mark it loaded so that
  // MgmtdTargetInfoPersister can persist targets created after MgmtdTargetInfoLoader
  // finished: the loader only runs once per lease and would never backfill them.
  // 标记空位置基准已确定，使本租约内一次性加载结束后新增的目标也能被持久化。
  ti.locationInitLoaded = true;
  // 返回带内部加载标记的目标，供正式目标表接管。
  return ti;
}
}  // namespace

// 建链事务成功后在当前路由副本登记链、成员和保护期。
void RoutingInfo::insertNewChain(const flat::ChainInfo &chain) {
  // 以新定义自身携带的链号统一索引链和成员。
  auto cid = chain.chainId;
  // 重复链号会覆盖原有成员关系，因此在插入前作致命检查。
  XLOGF_IF(FATAL, chains_.count(cid), "Insert duplicated chain {}", cid.toUnderType());
  // 保存完整链定义，稍后逐个补齐目标索引。
  chains_ = std::move(chains_).set(cid, chain);
  // 按成员列表建立目标记录，不从孤立记录继承公开角色。
  for (const auto &t : chain.targets) {
    // 提取全局目标号，同时用作正式表和孤立表的键。
    auto tid = t.targetId;
    // 同一目标号不能在正式表重复登记，冲突表明上层校验前提失效。
    XLOGF_IF(FATAL, targets_.count(tid), "Insert duplicated target {}", tid.toUnderType());
    // 初始化成员的链归属和离线本地状态，等待后续心跳刷新。
    targets_ = std::move(targets_).set(tid, makeNewTargetInfo(cid, t));
    // 清理建链前可能已经出现的孤立上报。
    eraseOrphanTarget(tid);
  }
  // 检查器确认保护期届满且任期未变后移除此标记，刷新成员活动时间供链更新器筛选。
  newBornChains[cid] = SteadyClock::now();
}

// 普通 ADD 已先替换链定义，此处补齐链尾新成员的目标记录。
void RoutingInfo::insertNewTarget(flat::ChainId cid, const flat::ChainTargetInfo &cti) {
  // 用新增成员的目标号查重并清理同号孤立记录。
  auto tid = cti.targetId;
  // 已存在的目标不能走普通新增路径，强制加入由上层单独更新。
  XLOGF_IF(FATAL, targets_.count(tid), "Insert duplicated target {}", tid.toUnderType());
  // 以指定链号创建新记录，等待后续心跳补充位置。
  targets_ = std::move(targets_).set(tid, makeNewTargetInfo(cid, cti));
  // 加入正式路由后不再出现在孤立目标查询中。
  eraseOrphanTarget(tid);
}

// 普通 REMOVE 已提交链变更并清除存储中的目标记录，FORCE_REMOVE 保留目标且不调用这里。
void RoutingInfo::removeTarget(flat::ChainId cid, flat::TargetId tid) {
  // 先查正式目标表，以其公开状态判断能否安全移除。
  auto *p = targets_.find(tid);
  // 目标必须仍存在，缺失说明上层的成员视图与目标索引不一致。
  XLOGF_IF(FATAL, !p, "Try to remove unknown target {}", tid.toUnderType());
  // 必须是公开离线，仅本地报告离线不足以允许删除。
  XLOGF_IF(FATAL,
           p->base().publicState != flat::PublicTargetState::OFFLINE,
           "Try to remove target {} which is not offlined",
           tid.toUnderType());
  // 指定链仍存在时还须确认成员引用已由调用方移除。
  if (chains_.count(cid)) {
    // 读取更新后的定义，检查本次删除的链号而非扫描所有链。
    const auto &chain = getChain(cid);
    // 如果列表仍含 tid，继续删除将使链引用不存在的目标，因而触发致命检查。
    XLOGF_IF(
        FATAL,
        std::find_if(chain.targets.begin(), chain.targets.end(), [&](const auto &ti) { return ti.targetId == tid; }) !=
            chain.targets.end(),
        "target {} is still present in chain {}",
        tid.toUnderType(),
        cid.toUnderType());
  }
  // 只清除当前副本的目标索引，旧快照的读者仍能看到原记录。
  targets_ = std::move(targets_).erase(tid);
}

// 管理禁用请求仅写内存，后台持久化成功后才更新 disabledPersistTimestamp。
Result<bool> RoutingInfo::disableTarget(flat::TargetId tid, UtcTime timestamp) {
  // 仅正式目标可禁用，孤立目标不会在这里被提升为正式记录。
  auto *p = targets_.find(tid);
  // 找到目标后再判断是否需要替换其状态。
  if (p) {
    // 当前未禁用时即使请求时间更早也会接受，只有已禁用时才要求时间戳严格递增。
    if (!p->base().disabled || p->base().disabledTimestamp < timestamp) {
      // 复制原目标，保留所在链、位置和上次持久化基准。
      auto copy = *p;
      // 写入管理端禁用决定，公开角色不会在此同步变更。
      copy.base().disabled = true;
      // 记录请求时间，供后续心跳比较和持久化任务检测差异。
      copy.base().disabledTimestamp = timestamp;
      // 将新值放回待发布的路由，调用方退出 RCU 回调后才对新读者可见。
      targets_ = std::move(targets_).set(tid, std::move(copy));
      // 客户端还要等路由显示目标已禁用且本地离线，禁用时间不早于请求并与持久化时间相等。
      return true;
    }
    // DisableTargetOperation 只检查错误，重复请求和实际修改都返回空的成功响应。
    return false;
  }
  // 未命中时向 DisableTarget 操作传播目标不存在错误。
  return makeError(StorageCode::kTargetNotFound);
}

// 在当前路由登记一组复制链表与纠删码链表的映射。
void RoutingInfo::insertNewCrEcMapping(const flat::CrEcMappingInfo &mapping) {
  // 以映射自身的编号作为索引，两个链表的版本保留在值中。
  auto mid = mapping.crEcMappingId;
  // 禁止以重复编号静默替换现有编码参数和链表引用。
  XLOGF_IF(FATAL, crEcMappings.contains(mid), "Insert duplicated CrEcMapping {}", mid.toUnderType());
  // 保存整份定义，构造对外快照时会复制该映射表。
  crEcMappings[mid] = mapping;
}

// 目标加入正式表后按详情中的来源节点同步删除两处孤立索引。
void RoutingInfo::eraseOrphanTarget(flat::TargetId tid) {
  // 从未作为孤立目标上报时直接结束，避免查表产生空记录。
  if (LIKELY(!orphanTargetsByTargetId.contains(tid))) return;
  // 先借用详情定位所属节点，删除详情前完成所有反向索引操作。
  const auto &oti = orphanTargetsByTargetId[tid];
  // 孤立详情必须带有上报节点，否则无法定位反向集合。
  XLOGF_IF(FATAL, !oti.nodeId.has_value(), "Unexpected orphan target: {}", serde::toJsonString(oti));
  // 节点侧必须存在相应集合，缺失时不能用下标访问自动补空。
  XLOGF_IF(FATAL,
           !orphanTargetsByNodeId.contains(*oti.nodeId),
           "Unexpected orphan target ref: {}",
           serde::toJsonString(oti));
  // 在确认存在后取出可修改的节点集合。
  auto &set = orphanTargetsByNodeId[*oti.nodeId];
  // 集合还必须反向包含该目标，双向索引不一致会触发致命检查。
  XLOGF_IF(FATAL, !set.contains(tid), "Unexpected orphan target ref: {}", serde::toJsonString(oti));
  // 先断开节点到该目标的引用。
  set.erase(tid);
  // 最后一个孤立目标移除后回收该节点的空集合。
  if (set.empty()) orphanTargetsByNodeId.erase(*oti.nodeId);
  // 最后删除详情，此后不再使用借出的 oti。
  orphanTargetsByTargetId.erase(tid);
}

// 从整批加载结果重建内存路由，临时观测和启动保护期重新计算。
void RoutingInfo::reset(flat::RoutingInfoVersion routingInfoVersion,
                        NodeMap allNodes,
                        ChainTableMap allChainTables,
                        ChainMap allChains,
                        TargetMap allTargets,
                        CrEcMappingMap allCrEcMappings) {
  XLOGF(INFO, "Reset RoutingInfo to routingInfoVersion {}", routingInfoVersion);

  // 丢弃旧链表历史，稍后以本次加载的全部版本替换。
  chainTables.clear();
  // 旧保护期的起点不能用于判断新一轮加载后的稳定时间。
  newBornChains.clear();
  // 孤立详情来自心跳，重载后等待节点重新报告。
  orphanTargetsByTargetId.clear();
  // 同时移除旧反向索引，避免下次心跳按过时编号清理。
  orphanTargetsByNodeId.clear();

  // 构造独立节点表，避免影响持有旧节点表的路由快照。
  auto newNodeMap = std::make_shared<NodeMap>();
  // 遍历加载结果，以原节点号重建每条包装记录。
  for (const auto &[id, sn] : allNodes) {
    // 仅取协议字段，节点状态变更历史从空开始。
    newNodeMap->try_emplace(id, sn.base());
  }
  // 完成节点重建后再替换当前副本的共享指针。
  nodeMap_ = std::move(newNodeMap);
  // 接管各链表的完整版本集合。
  chainTables = std::move(allChainTables);
  // 接管加载出的链定义及有序成员。
  chains_ = std::move(allChains);
  // 同步接管与这些链配套的正式目标记录。
  targets_ = std::move(allTargets);
  // 使编码映射与本批链表一起进入新快照。
  crEcMappings = std::move(allCrEcMappings);
  // 接任流程已提交此版本，直接赋值不会像 updateMemoryRoutingInfo 那样清除 routingInfoChanged。
  this->routingInfoVersion = routingInfoVersion;

  // 对所有重载链重新开启保护期，即使它们早已存在于存储中。
  for (const auto &[cid, _] : chains_) {
    // avoid update chain too early after restart or the chain status may be not stable
    // 以本机单调时钟记录起点，后续由新链检查器判断是否到期。
    newBornChains[cid] = SteadyClock::now();
  }
}
}  // namespace hf3fs::mgmtd
