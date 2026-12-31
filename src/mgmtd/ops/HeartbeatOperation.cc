#include "HeartbeatOperation.h"

#include "common/utils/StringUtils.h"
#include "fbs/mgmtd/NodeConversion.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
namespace {
// 从允许自动注册的首次心跳构造成员，尚未写入路由或存储。
flat::NodeInfo onNewNode(const flat::HeartbeatInfo &hb) {
  // 自动注册时标签为空，configStatus 保留默认的 NORMAL，后续心跳才会覆盖它。
  flat::NodeInfo sn;
  // 将节点编号、主机名和服务组等应用信息作为新成员资料。
  sn.app = hb.app;
  // 节点角色由心跳携带的具体载荷类型决定。
  sn.type = hb.type();
  // 自动注册已有本次心跳作为在线依据，直接进入已连接状态。
  sn.status = flat::NodeStatus::HEARTBEAT_CONNECTED;
  // lastHeartbeatTs is maintained in HotData, not in RCU data.
  // sn.tags is empty
  // 保存节点实际使用的配置版本，便于与后续上报比较。
  sn.configVersion = hb.configVersion;
  return sn;
}

// 基于已登记成员生成心跳后的新状态，传入时间由外层另行记录。
flat::NodeInfo onNodeChanged(const flat::NodeInfo &oldNodeInfo, const flat::HeartbeatInfo &hb, UtcTime) {
  // 复制旧节点以保留管理端设置的标签及已校验的角色。
  flat::NodeInfo sn = oldNodeInfo;
  // 采纳本次进程资料，主机名或服务组变化可能触发持久化。
  sn.app = hb.app;
  // 首次连通和超时恢复都通过有效心跳转为已连接。
  sn.status = flat::NodeStatus::HEARTBEAT_CONNECTED;
  // 保存发送方上报的版本，不能从本轮下发的配置推断对方已应用更新。
  sn.configVersion = hb.configVersion;
  // 已登记节点还同步上报的配置状态，状态变化会触发快照更新。
  sn.configStatus = hb.configStatus;
  // 返回副本以便比较差异，避免就地改写读者持有的旧快照。
  return sn;
}

// 根据可空的旧节点和上报内容决定能否接收心跳，借助操作上下文报告失败。
Result<flat::NodeInfo> prepareNewNodeInfo(MgmtdState &state,
                                          core::ServiceOperation &ctx,
                                          UtcTime now,
                                          const NodeInfoWrapper *oldNode,
                                          const flat::HeartbeatInfo &hb) {
  // 用应用编号关联注册记录和独立热表中的版本。
  auto nodeId = hb.app.nodeId;
  // 空指针表示本次路由快照中没有这个成员。
  if (!oldNode) {
    // 仅在允许未注册节点上报时才构造自动登记资料。
    if (state.config_.allow_heartbeat_from_unregistered()) {
      XLOG_OP_INFO(ctx, "auto register");
      // 新节点直接返回候选值，调用方稍后仍会在热表上原子检查版本。
      return onNewNode(hb);
    } else {
      // 禁止自动注册时要求先完成显式登记，本次不创建节点。
      RETURN_AND_LOG_OP_ERR(ctx, MgmtdCode::kHeartbeatFail, "{} not registered", nodeId);
    }
  }

  // 借用快照中的基础资料，状态历史不参与身份检查。
  const auto &oldNodeBase = oldNode->base();
  // 不能用同一编号上报另一种角色的载荷。
  if (oldNodeBase.type != hb.type()) {
    // 心跳失败信息同时给出登记角色与实际角色，原成员保持不变。
    RETURN_AND_LOG_OP_ERR(ctx,
                          MgmtdCode::kHeartbeatFail,
                          "{} type mismatch: registered {} got {}",
                          nodeId,
                          magic_enum::enum_name(oldNodeBase.type),
                          magic_enum::enum_name(hb.type()));
  }
  // 管理禁用优先于心跳恢复，即使序号更新也不能自行上线。
  if (oldNodeBase.status == flat::NodeStatus::DISABLED) {
    // 在推进热表版本之前拒绝禁用节点。
    RETURN_AND_LOG_OP_ERR(ctx, MgmtdCode::kHeartbeatFail, "{} is marked as DISABLED", nodeId);
  }

  // Opportunistic hbVersion pre-check (relaxed read, not authoritative).
  // The real check is the CAS in tryAdvanceHbVersion() at the call site.
  // This just avoids wasted work (toPersistentNode, localUpdateTargetsIsNoop, etc.)
  // for obviously stale heartbeats.
  // 只查已有热记录，预检查无需为未见过的编号分配条目。
  if (auto *h = state.hotData_.findNode(nodeId)) {
    // 当前序号已追平或超过来包时，可提前拒绝重复或乱序心跳。
    if (h->getHbVersion() >= hb.hbVersion) {
      XLOG_OP_WARN(ctx,
                   "{} heartbeat version stale (pre-check): last {} received {}",
                   nodeId,
                   h->getHbVersion(),
                   hb.hbVersion);
      // 返回可解析的服务端序号，发送方据此调整下一次上报版本。
      return makeError(MgmtdCode::kHeartbeatVersionStale, fmt::format("{}", h->getHbVersion().toUnderType()));
    }
  }

  // 校验通过后沿用已登记身份，生成用于差异判断的副本。
  return onNodeChanged(oldNodeBase, hb, now);
}

// 在指定快照上完成节点与目标校验，通过两个输出参数交回旧节点地址和候选值。
Result<Void> prepareHandleHeartbeat(MgmtdState &state,
                                    core::ServiceOperation &ctx,
                                    const MgmtdData &data,
                                    UtcTime now,
                                    const flat::HeartbeatInfo &hb,
                                    const NodeInfoWrapper **oldNodePtr,
                                    flat::NodeInfo &newNode) {
  // 节点编号取自心跳的应用信息，供本轮快照查找使用。
  auto nodeId = hb.app.nodeId;
  // 按上报角色检查配置表，缺少配置或版本超前时终止整次心跳。
  RETURN_ON_ERROR(data.checkConfigVersion(ctx, hb.type(), hb.configVersion));

  // 旧节点的指针只在调用方持有这份数据快照时有效。
  const auto &ri = data.routingInfo;
  // 在当前节点表定位上报者，慢路径会在写锁内重新查找。
  auto nodeIt = ri.nodeMap().find(nodeId);
  // 已登记时向外层提供可用于比较状态和持久字段的旧记录。
  if (nodeIt != ri.nodeMap().end()) {
    // 只借用包装对象，不复制其环形状态历史。
    *oldNodePtr = &nodeIt->second;
  } else {
    // 未登记时清空输出指针，让后续逻辑按自动注册策略处理。
    *oldNodePtr = nullptr;
  }

  // 先检查身份、禁用状态及已有版本，再检查可能很长的目标列表。
  auto newNodeRes = prepareNewNodeInfo(state, ctx, now, *oldNodePtr, hb);
  // 节点校验错误直接传回快慢路径，不再处理目标。
  RETURN_ON_ERROR(newNodeRes);
  // 保存候选成员，全部目标检查通过后调用方才可使用。
  newNode = *newNodeRes;

  // 只有存储角色的载荷中包含逐个目标的本地状态。
  if (hb.type() == flat::NodeType::STORAGE) {
    // 角色匹配后才按存储心跳访问具体载荷。
    const auto &shb = hb.asStorage();
    // 去重集合仅覆盖当前报文，与其他节点的目标表分开。
    robin_hood::unordered_set<flat::TargetId> seenTargets;
    // 按本次目标数预留空间，减少扫描过程中的扩容。
    seenTargets.reserve(shb.targets.size());
    // 每轮先登记目标编号，再检查该目标的本地状态。
    for (const auto &lti : shb.targets) {
      // 插入失败说明同一目标出现两次，即使状态相同也拒绝。
      if (!seenTargets.insert(lti.targetId).second) {
        // 返回冲突编号并终止整包，先前检查过的目标也尚未写入。
        RETURN_AND_LOG_OP_ERR(ctx,
                              MgmtdCode::kHeartbeatFail,
                              "Duplicated target id in HeartbeatInfo: {}",
                              lti.targetId);
      }
      // 使用本地状态枚举，区别于链向客户端公布的服务状态。
      using LS = flat::LocalTargetState;
      // 对本次上报的目标逐一检查本地状态取值。
      switch (lti.localState) {
        // 无效占位值不能作为真实存储状态上报。
        case LS::INVALID:
          // 携带状态和目标编号返回心跳失败，版本尚未推进。
          RETURN_AND_LOG_OP_ERR(ctx,
                                MgmtdCode::kHeartbeatFail,
                                "Invalid LocalTargetState {} for {}",
                                toString(lti.localState),
                                lti.targetId);
        // 离线、在线和已追平三种状态都允许进入后续路由比较。
        case LS::OFFLINE:
        case LS::ONLINE:
        case LS::UPTODATE:
          // valid LocalTargetState
          // 仅结束当前状态分支，外层继续校验下一个目标。
          break;
      }
    }
  }

  // 通过预处理仅表示候选资料可用，尚未原子接受该心跳序号。
  return Void{};
}
}  // namespace

// Check whether localUpdateTargets would modify any cold (RCU) fields.
// Returns true if all targets are known and none have changed localState, nodeId,
// diskIndex, chainId, or disabledTimestamp — meaning the RCU data needs no update.
// 逐项预测是否需要改写目标快照，只检查本次列出的目标，不检查消失的孤立目标。
bool localUpdateTargetsIsNoop(const RoutingInfo &ri,
                              flat::NodeId nodeId,
                              const std::vector<flat::LocalTargetInfo> &targets,
                              const MgmtdConfig &config) {
  // 遇到首个需要改写的目标即可结束预测，剩余目标交给慢路径处理。
  for (const auto &lti : targets) {
    // 在正式目标表查找，孤立目标另有索引。
    auto *p = ri.getTargets().find(lti.targetId);
    // 未纳入正式目标表的上报项需要慢路径重建孤立目标记录。
    if (!p) {
      return false;  // orphan target → needs RCU write
    }
    // 对已知目标只比较路由副本负责保存的字段。
    const auto &base = p->base();

    // Check shouldIgnore logic
    // 与实际更新共用相同的链版本过滤条件，决定是否跳过本项的冷字段。
    bool shouldIgnore = [&] {
      // 链版本为零或关闭旧目标过滤时，仍要比较该项的具体字段。
      if (lti.chainVersion == 0 || !config.heartbeat_ignore_stale_targets()) return false;
      // 优先使用上报的非零链号，未指定时回退到目标当前所属链。
      auto chainId = lti.chainId != flat::ChainId{} ? lti.chainId : base.chainId;
      // 从与目标相同的快照查找链版本。
      auto *chainPtr = ri.chains().find(chainId);
      // 开启过滤且链已不存在时跳过这项路由更新。
      if (!chainPtr) return true;
      // 仅当本地路由中的链版本更高时，才把上报视为过期。
      return chainPtr->chainVersion > lti.chainVersion;
    }();
    // 此处只跳过快照比较，心跳通过后仍按目标号刷新用量和存活时间。
    if (shouldIgnore) continue;

    // 本地状态变化会影响后台链计算，需要写入快照。
    if (base.localState != lti.localState) return false;
    // 目标所属节点改变时需要更新位置及重要信息变更时间。
    if (base.nodeId != nodeId) return false;
    // 同一节点内的磁盘索引变化也需要更新路由副本。
    if (base.diskIndex != lti.diskIndex) return false;
    // 零链号表示未指定，只有明确上报不同链号才需要迁移。
    if (lti.chainId != flat::ChainId{} && lti.chainId != base.chainId) return false;
    // 禁用标记按时间戳择新，旧值或同一时刻的值不会覆盖现状。
    if (base.disabledTimestamp < lti.disabledTimestamp) return false;
  }
  // 所有上报项均可跳过冷字段更新，空目标列表也会到达这里。
  return true;
}

// 接收节点心跳，先尝试只刷新热数据，涉及路由变更时再串行发布。
CoTryTask<HeartbeatRsp> HeartbeatOperation::handle(MgmtdState &state) {
  // 集群名不符则在访问该编号的热记录前拒绝请求。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));

  // 借用操作对象内的载荷，等待写锁和事务期间仍由请求持有。
  const auto &hb = req.info;
  // 发送时间用于校验时钟偏差，管理客户端在每次重发时重新取时。
  auto timestamp = req.timestamp;
  // 固定本次上报者编号，供身份检查和节点、目标归属判断使用。
  auto nodeId = hb.app.nodeId;

  // 主租约检查通过后才对当前实例的状态执行心跳处理。
  auto handler = [&]() -> CoTryTask<HeartbeatRsp> {
    // 主节点不能把自己的编号当成普通心跳成员接收。
    if (nodeId == state.selfId()) {
      // 冲突时返回重复编号错误，避免覆盖主节点状态。
      CO_RETURN_AND_LOG_OP_ERR(*this, MgmtdCode::kHeartbeatFail, "Node id {} duplicated", nodeId);
    }
    // 零号无法标识有效的心跳发送者。
    if (nodeId == 0) {
      // 在自动注册判断之前拒绝零号节点。
      CO_RETURN_AND_LOG_OP_ERR(*this, MgmtdCode::kHeartbeatFail, "Node id is 0");
    }

    // 以服务端 UTC 时间校验报文并记录心跳，慢路径等到写锁后不再复查时间窗口。
    auto now = state.utcNow();
    // 将允许的双向时钟偏差换算为微秒。
    const auto validWindow = state.config_.heartbeat_timestamp_valid_window().asUs();
    // 窗口为零时跳过校验，过早或过晚超过窗口才拒绝，边界相等可通过。
    if (validWindow.count() != 0 && (timestamp + validWindow < now || now + validWindow < timestamp)) {
      // 报告双方时间并终止，不刷新节点或目标的超时起点。
      CO_RETURN_AND_LOG_OP_ERR(*this,
                               MgmtdCode::kHeartbeatFail,
                               "Too much timestamp deviation. now {} timestamp {}",
                               now.toMicroseconds(),
                               timestamp.toMicroseconds());
    }

    // ---- Lock-free fast path ----
    // Most heartbeats only update hot data (timestamps, usedSize, hbVersion).
    // We can skip writerMu_ and rcuUpdateData entirely when:
    //   1. Node is already registered
    //   2. No persistent info changed (hostname, tags, serviceGroups, etc.)
    //   3. Status didn't change (still CONNECTED)
    //   4. localUpdateTargets would be a no-op on RCU data
    {
      // 持有只读快照直至快速判断结束，慢路径排队前释放这份引用。
      auto dataPtr = state.loadData();

      // 预处理将填入快照内的旧成员地址，未登记时保持为空。
      const NodeInfoWrapper *oldNode = nullptr;
      // 用局部变量保存候选节点，避免为比较差异复制整份路由。
      flat::NodeInfo newNode;
      // 在无写锁的快照上执行完整预检查，包括存储目标的去重和状态检查。
      auto prepareRes = prepareHandleHeartbeat(state, *this, *dataPtr, now, hb, &oldNode, newNode);
      // 校验失败属于本次请求错误，不会改走慢路径再次尝试。
      if (prepareRes.hasError()) {
        // 原样传回错误码和消息，保留旧版本恢复所需的数字。
        co_return makeError(std::move(prepareRes).error());
      }

      // 投影出编号、角色、服务组、标签和主机名，排除易变的心跳字段。
      auto persistentNewNode = flat::toPersistentNode(newNode);
      // 首次登记或持久字段不同都需要写事务，短路判断保护空指针。
      bool needPersist = oldNode == nullptr || flat::toPersistentNode(oldNode->base()) != persistentNewNode;
      // 新节点或连接状态变化还要记录状态历史。
      bool statusChanged = oldNode == nullptr || oldNode->base().status != newNode.status;

      // Check if any non-hot NodeInfo fields changed (configVersion, configStatus, app, etc.)
      // Compare newNode against oldNode->base(), ignoring lastHeartbeatTs (which is hot).
      // 其余运行时字段单独比较，以免遗漏无需持久化的快照变化。
      bool nodeInfoChanged = false;
      // 只有已登记成员才有可比较的旧基础资料。
      if (oldNode != nullptr) {
        // 借用旧值以避免复制应用信息中的服务组。
        const auto &old = oldNode->base();
        // 应用信息、配置版本或配置状态发生变化都不能只写热表。
        nodeInfoChanged = old.app != newNode.app || old.configVersion != newNode.configVersion ||
                          old.configStatus != newNode.configStatus;
      }

      // 无目标列表的角色默认无需更新目标路由。
      bool targetNoop = true;
      // 存储节点还须检查本次上报是否会改变目标的冷字段。
      if (hb.type() == flat::NodeType::STORAGE) {
        // 以同一快照和过滤配置预测实际目标更新结果。
        targetNoop = localUpdateTargetsIsNoop(dataPtr->routingInfo, nodeId, hb.asStorage().targets, state.config_);
      }

      // 仅当持久资料、节点状态、运行时资料和目标都无需改写时走快速路径。
      if (!needPersist && !statusChanged && !nodeInfoChanged && targetNoop) {
        // Fast path: only update hot data, no RCU copy needed.
        // Atomically advance hbVersion via CAS to prevent stale/duplicate heartbeats.
        // 取得按节点号共享的热记录，多个心跳可同时到达这里。
        auto &nodeHot = state.hotData_.getOrCreateNode(nodeId);
        // 用原子比较交换仅放行严格更新的序号，预检查后也可能被并发请求抢先。
        if (!nodeHot.tryAdvanceHbVersion(hb.hbVersion)) {
          // NOTE: clients parse the leading integer of the message as the server-side
          // version (scn::scan in MgmtdClient/MgmtdHeartbeater), so it must contain
          // only the numeric value.
          XLOG_OP_WARN(*this,
                       "{} heartbeat version stale: last {} received {}",
                       nodeId,
                       nodeHot.getHbVersion(),
                       hb.hbVersion);
          // MgmtdClient 校正序号后最多立即补发一轮，管理从节点的 MgmtdHeartbeater 则等下次调度。
          co_return makeError(MgmtdCode::kHeartbeatVersionStale,
                              fmt::format("{}", nodeHot.getHbVersion().toUnderType()));
        }

        // CAS 只决定序号能否推进，后续各次热表写入仍可能与另一份已通过的心跳交错。
        auto steadyNow = SteadyClock::now();
        // 路由重新组装时可从热表取出服务端 UTC 心跳时间。
        nodeHot.setLastHeartbeatTs(now);
        // 后台心跳检查用单调时间判断节点超时，不依赖发送方时钟。
        nodeHot.setSteadyTs(steadyNow);

        // 存储心跳即使无需改写路由，仍需逐目标更新用量和存活时间。
        if (hb.type() == flat::NodeType::STORAGE) {
          // 遍历全部上报项，包括链版本过滤跳过冷字段的目标。
          for (const auto &lti : hb.asStorage().targets) {
            // 按目标编号取独立热记录，缺失时并发创建。
            auto &targetHot = state.hotData_.getOrCreateTarget(lti.targetId);
            // 存储端按目标前缀上报已占用的字节数，读取用量失败也可能报零。
            // 重建路由响应时才从热表取用量，命中缓存时不会重新取值。
            targetHot.setUsedSize(lti.usedSize);
            // 未列出的正式目标不随节点续时，超时检查可单独将其本地状态置为 OFFLINE。
            targetHot.setSteadyTs(steadyNow);
          }
        }

        // 热字段分别原子写入完成后准备应答，本路径不推进路由版本。
        HeartbeatRsp rsp;
        // 按首次读取的配置快照选取高于发送方版本的最新配置。
        rsp.config = dataPtr->getConfig(hb.type(), hb.configVersion, /*latest=*/true);
        // 客户端收到成功应答后推进发送序号，配置监听器拒绝更新时仍保留旧配置版本。
        co_return rsp;
      }
    }

    // ---- Slow path: needs writerMu_ + rcuUpdateData ----
    // 与成员增删、标签修改及超时检查共用写锁，快速心跳仍可推进序号。
    auto writerLock = co_await state.coScopedLock<"Heartbeat">();

    // Re-validate under lock (state may have changed since fast-path check).
    // 放弃先前快照内的地址，重新接收锁内查到的旧成员。
    const NodeInfoWrapper *oldNode = nullptr;
    // 重新构造候选值以保留排队期间管理端写入的标签。
    flat::NodeInfo newNode;
    // 获得写锁后取最新快照，并持有它以维持旧节点指针的有效期。
    auto dataPtr = state.loadData();
    // 重新验证配置、成员和目标，等待期间若已注销则重新按自动注册策略判断。
    CO_RETURN_ON_ERROR(prepareHandleHeartbeat(state, *this, *dataPtr, now, hb, &oldNode, newNode));

    // Atomically advance hbVersion via CAS — must happen BEFORE FDB write
    // to avoid persisting stale data that CAS would reject.
    // 即使首次自动注册也先取得热记录，检查可能残留的同号版本。
    auto &nodeHot = state.hotData_.getOrCreateNode(nodeId);
    // 持有写锁也必须与快速路径竞争序号，失败时尚未开始存储事务。
    if (!nodeHot.tryAdvanceHbVersion(hb.hbVersion)) {
      // NOTE: message must contain only the numeric server-side version (see fast path).
      XLOG_OP_WARN(*this,
                   "{} heartbeat version stale: last {} received {}",
                   nodeId,
                   nodeHot.getHbVersion(),
                   hb.hbVersion);
      // 两条路径返回相同的数字格式，以便发送方校正下次心跳序号。
      co_return makeError(MgmtdCode::kHeartbeatVersionStale, fmt::format("{}", nodeHot.getHbVersion().toUnderType()));
    }

    // 重新从锁内候选值提取实际要写入存储的字段。
    auto persistentNewNode = flat::toPersistentNode(newNode);
    // 按新快照重算写入需求，不能沿用等待写锁前的结论。
    auto needPersist = oldNode == nullptr || flat::toPersistentNode(oldNode->base()) != persistentNewNode;
    // 首次出现及从等待或失败恢复都需要记录连接状态变化。
    auto statusChanged = oldNode == nullptr || oldNode->base().status != newNode.status;

    // 仅成员持久字段变化时提交节点记录，单纯恢复在线无需此事务。
    if (needPersist) {
      // 事务失败直接退出，已推进的心跳序号不会回滚，本轮也不会刷新时间或发布快照。
      CO_RETURN_ON_ERROR(
          // 事务同时写下一路由版本，提交结果不明时也可重试同一版本，无需重新竞争心跳序号。
          co_await logAndUpdateStoredRoutingInfo(state, *this, [&](kv::IReadWriteTransaction &txn) -> CoTryTask<void> {
            // 按节点号写入持久化资料，回调返回后仍需等待事务提交。
            co_return co_await state.store_.storeNodeInfo(txn, persistentNewNode);
          }));
    }

    // 仅首次登记或状态转换时记录新状态，普通资料变化不触发此日志。
    if (statusChanged) {
      XLOG_OP_INFO(*this,
                   "ReceiveHeartbeat {} node {} status changed to {}",
                   magic_enum::enum_name(newNode.type),
                   newNode.app.nodeId,
                   magic_enum::enum_name(newNode.status));
    }

    {
      // 应答由下面同步执行的快照更新回调填充。
      HeartbeatRsp rsp;

      // 在可能耗时的事务结束后再取单调时间作为超时检查起点。
      auto steadyNow = SteadyClock::now();
      // 对外报告的心跳时间仍使用进入处理流程时的 UTC 采样。
      nodeHot.setLastHeartbeatTs(now);
      // 从当前单调时间重新计算节点的心跳有效期。
      nodeHot.setSteadyTs(steadyNow);

      // 仅存储载荷需要补齐目标热记录。
      if (hb.type() == flat::NodeType::STORAGE) {
        // 对本次列出的每个目标续时，后面的链版本过滤只影响路由副本。
        for (const auto &lti : hb.asStorage().targets) {
          // 目标热表按目标编号索引，孤立目标也可拥有热记录。
          auto &targetHot = state.hotData_.getOrCreateTarget(lti.targetId);
          // 已用空间独立于路由快照保存，无需写入节点事务。
          targetHot.setUsedSize(lti.usedSize);
          // 用同一个采样点更新各目标的离线判定依据。
          targetHot.setSteadyTs(steadyNow);
        }
      }

      // 写锁内复制当前数据，回调完成后原子发布，旧读者仍可使用原快照。
      state.rcuUpdateData([&](MgmtdData &data) {
        // 节点、目标和版本在同一份待发布路由中修改。
        auto &ri = data.routingInfo;
        // 只有连接状态变化才在此置位，单独更新配置状态或目标本地状态不会在此请求升版。
        ri.routingInfoChanged |= statusChanged;

        // 按编号取得可写包装对象，自动注册时在这里插入成员。
        auto &info = ri.mutableNodeMap()[nodeId];
        // 替换基础资料，保留已有的状态变更历史。
        info.base() = newNode;

        // 存储节点还需把本地目标视图合并进路由。
        if (hb.type() == flat::NodeType::STORAGE) {
          // 重建该节点的孤立目标索引，并按链版本过滤更新已知目标的状态和位置。
          data.routingInfo.localUpdateTargets(nodeId, hb.asStorage().targets, state.config_);
        }

        // 只有本次已经提交了新存储版本才立即同步内存版本。
        if (needPersist) {
          // 递增内存路由版本并清除待更新标记，避免后台为同一变化再次递增。
          updateMemoryRoutingInfo(ri, *this);
        }

        // 状态不变时保留历史容量，普通心跳不追加记录。
        if (statusChanged) {
          // 用本次服务端 UTC 采样记录状态，历史写满时淘汰最早一项。
          info.recordStatusChange(newNode.status, now);
        }

        // 从即将发布的数据中选取较新配置，同版时响应不携带配置内容。
        rsp.config = data.getConfig(hb.type(), hb.configVersion, /*latest=*/true);
      });
      // 应答确认本机已发布快照，未等后台重算链或客户端拉取新路由。
      co_return rsp;
    }
  };
  // 入口若读到租约仍在装载，currentLease 返回空，本次心跳直接得到 kNotPrimary。
  co_return co_await doAsPrimary(state, std::move(handler));
}
}  // namespace hf3fs::mgmtd
