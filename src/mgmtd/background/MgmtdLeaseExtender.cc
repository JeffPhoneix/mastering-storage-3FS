#include "MgmtdLeaseExtender.h"

#include <folly/experimental/coro/Collect.h>

#include "common/utils/StringUtils.h"
#include "core/utils/ServiceOperation.h"
#include "core/utils/runOp.h"
#include "fbs/mgmtd/NodeConversion.h"
#include "mgmtd/service/MgmtdState.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
namespace {
// 将还原出的节点放入接任用的临时节点表，附上初始状态记录。
void addNode(NodeMap &allNodes, flat::NodeInfo nodeInfo) {
  // 按应用中的节点编号定位包装对象，首次出现时创建空项。
  auto &node = allNodes[nodeInfo.app.nodeId];
  // 移入节点基础信息，保持编号与表键对应。
  node.base() = std::move(nodeInfo);
  // 用当前 UTC 时间记录临时包装对象的状态，路由重置时只复制基础信息。
  node.recordStatusChange(node.base().status, UtcClock::now());
}

// 在接任事务中计算待发布版本，通过引用交给后续写入步骤。
CoTryTask<void> loadRoutingInfoVersion(core::ServiceOperation &ctx,
                                       MgmtdStore &store,
                                       kv::IReadWriteTransaction &txn,
                                       flat::RoutingInfoVersion &newVersion) {
  // 读取持久化路由版本，版本键尚不存在时存储层返回零。
  auto res = co_await store.loadRoutingInfoVersion(txn);
  // 读取或解码失败时不能用初始值覆盖已有版本。
  CO_RETURN_ON_ERROR(res);
  XLOG_OP_INFO(ctx, "Load routingInfoVersion {}", *res);
  // 即使路由内容未变，接任也使用持久化版本的下一号。
  newVersion = nextVersion(*res);
  // 此时只得到候选版本，尚未写入事务。
  co_return Void{};
}

// 把新路由版本和必要的本机注册信息安排在同一接任事务中。
CoTryTask<void> persistNewVersionAndSelfInfo(core::ServiceOperation &ctx,
                                             MgmtdStore &store,
                                             kv::IReadWriteTransaction &txn,
                                             flat::NodeInfo &selfNodeInfo,
                                             flat::PersistentNodeInfo &selfPersistentNodeInfo,
                                             flat::RoutingInfoVersion newVersion,
                                             NodeMap &allNodes) {
  // 先写版本键，写入失败立即结束本次尝试，最终提交由外层负责。
  CO_RETURN_ON_ERROR(co_await store.storeRoutingInfoVersion(txn, newVersion));
  // 默认本机尚需注册，只有持久化字段完全相同才能省略写入。
  bool needPersistSelf = true;
  // 按本机编号检查存储中是否已有对应的节点记录。
  auto it = allNodes.find(selfNodeInfo.app.nodeId);
  // 已有记录时先验证节点类型，再沿用管理操作设置的标签。
  if (it != allNodes.end()) {
    // 同一编号若已注册为其他角色会触发致命日志，不能直接改作管理节点。
    XLOGF_IF(FATAL,
             it->second.base().type != flat::NodeType::MGMTD,
             "Unexpected self type: {}",
             toString(it->second.base().type));
    // 只提取编号、类型、服务组、标签和主机名进行持久化比较。
    auto persisted = flat::toPersistentNode(it->second.base());
    // 让即将发布的本机路由条目保留原标签。
    selfNodeInfo.tags = persisted.tags;
    // 此处直接改写后续续租使用的本机副本，事务提交失败也不会回滚标签。
    selfPersistentNodeInfo.tags = persisted.tags;
    // 忽略连接状态等运行期信息，比较需要落库的字段。
    if (persisted == selfPersistentNodeInfo) {
      // 已有记录可直接沿用，事务仍须提交前面写入的版本。
      needPersistSelf = false;
    }
  }
  // 首次注册或服务地址等持久化字段有变时才写节点键。
  if (needPersistSelf) {
    // 写节点失败会使本次事务处理返回错误，不能继续发布内存路由。
    CO_RETURN_ON_ERROR(co_await store.storeNodeInfo(txn, selfPersistentNodeInfo));
  }
  // 无论是否写节点键，都用本机的主节点身份替换临时表中的初始状态。
  allNodes[selfNodeInfo.app.nodeId].base() = selfNodeInfo;
  // 本函数返回成功只表示写入已安排，事务封装还需执行提交。
  co_return Void{};
}

// 读取所有已注册节点，构造供新任期使用的节点表。
CoTryTask<void> loadAllNodes(core::ServiceOperation &ctx,
                             MgmtdStore &store,
                             kv::IReadWriteTransaction &txn,
                             NodeMap &allNodes) {
  // 通过同一事务扫描持久化节点记录。
  auto loadRes = co_await store.loadAllNodes(txn);
  // 扫描异常时中止装载，避免以不完整节点表接任。
  CO_RETURN_ON_ERROR(loadRes);
  XLOG_OP_INFO(ctx, "Load {} nodes", loadRes->size());
  // 逐个把存储格式转换成带运行期状态的节点。
  for (auto &sn : *loadRes) {
    // 有禁用标签的节点恢复为禁用，其他节点从等待心跳连接开始。
    addNode(allNodes, flat::toNode(sn));
  }
  // 节点表已备好，本机条目稍后再覆盖为主节点。
  co_return Void{};
}

// 为每种节点类型重建可按版本检索的配置表。
CoTryTask<void> loadAllConfigs(core::ServiceOperation &ctx,
                               MgmtdStore &store,
                               kv::IReadOnlyTransaction &txn,
                               ConfigMap &configMap) {
  // 扫描配置前缀，存储层解码并核对键值中的版本。
  auto loadRes = co_await store.loadAllConfigs(txn);
  // 配置损坏或读取失败时禁止只凭默认配置完成装载。
  CO_RETURN_ON_ERROR(loadRes);
  // 保留各类型的历史版本，最新版本可由有序表尾取得。
  for (auto &[type, info] : *loadRes) {
    XLOG_OP_INFO(ctx, "Load config {} version {}", magic_enum::enum_name(type), info.configVersion);
    // 移动配置内容前先取出内层索引所需的版本号。
    auto ver = info.configVersion;
    // 按类型和版本写入临时表，供心跳和会话续期查询。
    configMap[type][ver] = std::move(info);
  }
  // 这里只完成配置装载，本机配置要等事务成功后才尝试应用。
  co_return Void{};
}

// 按链表编号及版本重建路由中的链表索引。
CoTryTask<void> loadAllChainTables(core::ServiceOperation &ctx,
                                   MgmtdStore &store,
                                   kv::IReadOnlyTransaction &txn,
                                   ChainTableMap &chainTables) {
  // 读取全部链表记录，保留同一编号的不同版本。
  auto loadRes = co_await store.loadAllChainTables(txn);
  // 无法读取链表时不继续构造可发布的路由。
  CO_RETURN_ON_ERROR(loadRes);
  // 逐条恢复持久化链表中的版本归属。
  for (auto &info : *loadRes) {
    // 外层按链表编号分组，内层按版本定位具体链列表。
    chainTables[info.chainTableId][info.chainTableVersion] = info;
  }
  // 链表索引构造完毕，链本身由另一条读取路径恢复。
  co_return Void{};
}

// 从持久化链同时重建链索引和成员目标的初始路由。
CoTryTask<void> loadAllChains(core::ServiceOperation &ctx,
                              MgmtdStore &store,
                              kv::IReadOnlyTransaction &txn,
                              ChainMap &chains,
                              TargetMap &targetMap) {
  // 读取包含成员列表及公开状态的链记录。
  auto loadRes = co_await store.loadAllChains(txn);
  // 读取失败时链和目标两类索引都不能作为接任依据。
  CO_RETURN_ON_ERROR(loadRes);
  // 每条链先恢复其目标，再保存整条链的信息。
  for (auto &info : *loadRes) {
    // 遍历链中登记的目标，建立从目标编号到所属链的反向关联。
    for (const auto &t : info.targets) {
      // 沿用链成员的公开状态，本地状态初始为离线，位置由后续加载或心跳补充。
      targetMap = std::move(targetMap).set(t.targetId, TargetInfo(makeTargetInfo(info.chainId, t)));
    }
    // 接回不可变映射的更新结果，下一条链在已有条目上继续累积。
    chains = std::move(chains).set(info.chainId, info);
  }
  // 链和目标临时表可随同一份新路由一起发布。
  co_return Void{};
}

// 恢复客户端会话续期按通用标识查询的标签集合。
CoTryTask<void> loadAllUniversalTags(core::ServiceOperation &ctx,
                                     MgmtdStore &store,
                                     kv::IReadOnlyTransaction &txn,
                                     UniversalTagsMap &universalTagsMap) {
  // 读取通用标识及其标签列表，与节点自身的标签分开存放。
  auto loadRes = co_await store.loadAllUniversalTags(txn);
  // 读取失败时不把缺失数据误作客户端没有标签。
  CO_RETURN_ON_ERROR(loadRes);
  // 按每个通用标识恢复整组标签。
  for (auto &[id, tags] : *loadRes) {
    // 移入列表供续期请求用 universalId 查找。
    universalTagsMap[id] = std::move(tags);
  }
  // 等待外层事务成功后再让请求看到这份标签表。
  co_return Void{};
}

// 恢复随路由发布的链复制与纠删码映射。
CoTryTask<void> loadAllCrEcMappings(core::ServiceOperation &ctx,
                                    MgmtdStore &store,
                                    kv::IReadOnlyTransaction &txn,
                                    CrEcMappingMap &crEcMappingMap) {
  // 在接任事务中读取所有持久化映射记录。
  auto loadRes = co_await store.loadAllCrEcMappingInfo(txn);
  // 任一映射读取或反序列化失败都向装载方返回错误。
  CO_RETURN_ON_ERROR(loadRes);
  // 逐项提取映射本身的标识作为路由索引。
  for (auto &info : *loadRes) {
    // 移动记录前先保存其映射编号。
    auto id = info.crEcMappingId;
    // 以映射编号为键接管完整记录，供路由快照使用。
    crEcMappingMap[id] = std::move(info);
  }
  // 映射表准备完毕，仍由接任流程统一决定是否发布。
  co_return Void{};
}

// 本机取得新任期后，在调用方持有的写锁内装载、提交并发布管理数据。
CoTryTask<void> onNewLease(MgmtdState &state, core::ServiceOperation &ctx, const flat::MgmtdLeaseInfo &newLease) {
  // 预置首版编号，成功读取存储后改用实际版本加一。
  flat::RoutingInfoVersion newRoutingInfoVersion{1};
  // 暂存注册节点，发布前还要合入本机主节点信息。
  NodeMap allNodes;
  // 以节点类型和配置版本组织各类配置。
  ConfigMap allConfigs;
  // 为所有已知节点类型预留版本零，保证没有持久化配置时也有基准项。
  magic_enum::enum_for_each<flat::NodeType>(
      // 空配置使客户端初次以零版本上报时有可比较的版本。
      [&](auto type) { allConfigs[type][flat::ConfigVersion(0)] = flat::ConfigInfo{}; });
  // 链表按编号保留多个版本，供路由按版本选取。
  ChainTableMap chainTables;
  // 链索引保存成员顺序及公开状态。
  ChainMap chains;
  // 目标表由链成员派生，先不依赖单独的位置记录。
  TargetMap targetMap;
  // 通用标签将在发布后由客户端续期响应使用。
  UniversalTagsMap universalTagsMap;
  // 将纠删码映射与本次读出的链表一起装入路由。
  CrEcMappingMap crEcMappingMap;

  // 同轮事务重试复用这些容器，重读会覆盖同键记录，但不会清除仅在上次尝试中读到的键。
  auto handler = [&](kv::IReadWriteTransaction &txn) -> CoTryTask<void> {
    // 按任务顺序接收七个结果，全部返回后再逐一检查业务错误。
    auto [rivRes, nodesRes, configsRes, chainTablesRes, chainsRes, utagsRes, crEcMappingRes] =
        // 在同一读写事务内并发装载，版本读取决定接任后要写回的编号。
        co_await folly::coro::collectAll(loadRoutingInfoVersion(ctx, state.store_, txn, newRoutingInfoVersion),
                                         // 节点表还用于判断本机注册信息是否需要更新。
                                         loadAllNodes(ctx, state.store_, txn, allNodes),
                                         // 将存储中的配置叠加到各类型的零版本基准上。
                                         loadAllConfigs(ctx, state.store_, txn, allConfigs),
                                         // 恢复各版本链表中的链编号列表。
                                         loadAllChainTables(ctx, state.store_, txn, chainTables),
                                         // 直接从链记录派生目标索引，无须等待链表读取完成。
                                         loadAllChains(ctx, state.store_, txn, chains, targetMap),
                                         // 独立收集客户端通用标签，暂不修改在用快照。
                                         loadAllUniversalTags(ctx, state.store_, txn, universalTagsMap),
                                         // 等待映射读取与其他装载协程全部结束后才使用输出容器。
                                         loadAllCrEcMappings(ctx, state.store_, txn, crEcMappingMap));
    // 版本读取失败时不能计算安全的接任版本。
    CO_RETURN_ON_ERROR(rivRes);
    // 缺少节点读取结果时无法核对本机旧注册信息。
    CO_RETURN_ON_ERROR(nodesRes);
    // 配置读取错误不能被预填的零版本掩盖。
    CO_RETURN_ON_ERROR(configsRes);
    // 链表扫描失败时放弃本次版本写入。
    CO_RETURN_ON_ERROR(chainTablesRes);
    // 链装载失败会同时影响目标索引，直接返回该错误。
    CO_RETURN_ON_ERROR(chainsRes);
    // 通用标签读取失败也会阻止整批数据发布。
    CO_RETURN_ON_ERROR(utagsRes);
    // 确认映射装载成功后才进入本机信息写入阶段。
    CO_RETURN_ON_ERROR(crEcMappingRes);

    // TODO: check routingInfo integrity

    // 在同一事务内写入接任版本并按需注册本机，返回写入结果供外层提交。
    co_return co_await persistNewVersionAndSelfInfo(ctx,
                                                    state.store_,
                                                    txn,
                                                    // 运行期副本提供主节点状态，并接收原有标签。
                                                    state.selfNodeInfo_,
                                                    // 持久化副本用于比较和写入节点键。
                                                    state.selfPersistentNodeInfo_,
                                                    // 使用本事务读出的版本加一，避免依赖上个任期的内存编号。
                                                    newRoutingInfoVersion,
                                                    // 临时节点表同时提供旧记录并接收更新后的本机条目。
                                                    allNodes);
  };
  // The current MgmtdData belongs to the previous lease (if any); fence on the new one.
  // 显式传入新租约起点，启用写校验时每次尝试都核对持有者、到期时间及起点。
  auto loadRes = co_await withReadWriteTxn(state, std::move(handler), /*expectSelfPrimary=*/true, newLease.leaseStart);

  // 只有装载事务提交成功才更新本机配置并发布新快照。
  if (!loadRes.hasError()) {
    // 管理节点类型应已有零版本占位，整个类型缺失会触发致命日志。
    XLOGF_IF(FATAL, !allConfigs.contains(flat::NodeType::MGMTD), "Found no config for MGMTD");
    // 取管理节点配置中版本号最大的一项。
    const auto &cfg = allConfigs[flat::NodeType::MGMTD].rbegin()->second;
    // 零版本跳过，配置回调报错仍继续接任，但低于本机已有版本会在 updateSelfConfig 中触发致命日志。
    if (cfg.configVersion && updateSelfConfig(state, cfg)) {
      // 记录本机已接受的版本，供后续配置更新检查。
      state.selfNodeInfo_.configVersion = cfg.configVersion;
      // 同步修正待发布节点表中本机对外显示的配置版本。
      allNodes[state.selfId()].base().configVersion = cfg.configVersion;
    }
    // Pre-populate hot data for new nodes/targets BEFORE publishing new MgmtdData,
    // so that concurrent fast-path heartbeats and HeartbeatChecker never see a
    // node/target in MgmtdData without a corresponding hotData entry.
    //
    // We intentionally do NOT clear() hotData here:
    // - Avoids use-after-free: folly::ConcurrentHashMap::clear() can reclaim nodes
    //   while concurrent readers (fast-path HB, getRoutingInfo) hold raw pointers
    //   returned by find(). Without clear(), HotData is append-only and pointers
    //   are valid for the lifetime of MgmtdState.
    // - hbVersion from the previous lease is harmlessly retained: clients with
    //   monotonically increasing hbVersion pass CAS normally; clients that restarted
    //   (hbVersion reset) get one stale rejection and self-heal via bump-and-retry.
    // - Stale steadyTs/lastHeartbeatTs values are overwritten below by setSteadyTs.
    // - Stale entries for unregistered nodes are O(thousands), negligible memory.
    {
      // 用同一单调时刻为新任期的节点和目标建立超时基准。
      auto steadyNow = SteadyClock::now();
      // 为装载出的每个节点先准备好独立于路由快照的热记录。
      for (const auto &[id, _] : allNodes) {
        // 只刷新单调时间，已有的 UTC 心跳时间和心跳版本仍保留。
        state.hotData_.getOrCreateNode(id).setSteadyTs(steadyNow);
      }
      // 为链成员派生出的每个目标建立热记录。
      for (const auto &[id, _] : targetMap) {
        // 刷新目标活动时间，已有的空间用量不在此处清零。
        state.hotData_.getOrCreateTarget(id).setSteadyTs(steadyNow);
      }
    }
    {
      // 独占路由响应缓存，避免与查询路径的读缓存或回填同时改写指针。
      auto cachePtr = state.routingInfoCaches_.routingInfoCache.wlock();
      // 撤下旧响应，离开本作用域即释放缓存锁，已持有响应的读者仍可使用。
      *cachePtr = nullptr;
    }
    // 在写锁下重建数据副本，回调结束后原子发布，此时租约仍标为装载中。
    state.rcuUpdateData([&](MgmtdData &data) {
      // 持久租约起点用于校验写事务，重建时另记单调时间供路由响应计算启动窗口。
      data.reset(newLease.leaseStart,
                 // 发布已经提交的路由版本，供后续按版本拉取。
                 newRoutingInfoVersion,
                 // 交出节点表，路由重建只取各节点的基础信息。
                 std::move(allNodes),
                 // 转交按类型分组的配置，供请求校验和下发。
                 std::move(allConfigs),
                 // 保留所有已装载的链表版本。
                 std::move(chainTables),
                 // 重载的链重新进入保护期，期满后新链检查器会刷新成员时间供链更新器筛选。
                 std::move(chains),
                 // 移入尚待心跳补充本地状态的目标表。
                 std::move(targetMap),
                 // 替换客户端通用标签查询表。
                 std::move(universalTagsMap),
                 // 将映射索引交给新任期路由。
                 std::move(crEcMappingMap));
    });

    // 保持路由写锁，按序取得全部会话分片写锁后清表，让客户端重新建立会话。
    co_await state.clientSessionMap_.clear<"ExtendLease">();
    // 数据与会话均已处理完毕，调用方现在可以清除租约装载标记。
    co_return Void{};
  } else {
    // retry in next round
    // 装载失败不会撤销已提交的租约，若下轮仍由本机持有，装载标记会触发重试。
    CO_RETURN_ERROR(loadRes);
  }
}

// 一次续租操作包含租约事务以及本机接任时单独执行的装载事务。
struct Op : core::ServiceOperationWithMetric<"MgmtdService", "ExtendLease", "bg"> {
  // 为两阶段共用的操作日志提供续租任务名。
  String toStringImpl() const final { return "ExtendLease"; }

  // 先决定是否参与选主，再发布事务返回的租约并按需恢复本机数据。
  auto handle(MgmtdState &state) -> CoTryTask<void> {
    // Standby mode: skip lease acquisition entirely and release any held lease.
    // This allows ops to prevent a specific node from becoming primary via config.
    // 待命模式直接跳过存储访问，本轮既不竞争也不续展。
    if (state.config_.standby_mode()) {
      XLOG_OP_INFO(*this, "standby_mode is enabled, skip lease acquisition");
      // 只清除本地租约值，其他节点仍按存储中的截止时间判断能否接任。
      state.resetLease();
      // 主动待命属于正常完成，也会触发首轮完成通知。
      co_return Void{};
    }

    // 事务结果用空值表示本机被禁用，非空值可能仍指向其他主节点。
    auto handler = [&](kv::IReadWriteTransaction &txn) -> CoTryTask<std::optional<flat::MgmtdLeaseInfo>> {
      // 在竞争租约的同一事务中按本机编号读取注册记录，检查禁用标签。
      auto checkSelfRes = co_await state.store_.loadNodeInfo(txn, state.selfId());
      // 读取失败时不能把未知状态当成未注册而继续竞争。
      CO_RETURN_ON_ERROR(checkSelfRes);

      // 仅已有节点记录且带禁用标签时放弃竞争，首次注册不受此分支阻挡。
      if (checkSelfRes->has_value() && flat::findTag(checkSelfRes->value().tags, flat::kDisabledTagKey) != -1) {
        // 把禁用结论交给提交后的分支，事务尝试内不改本地租约。
        co_return std::nullopt;
      }

      // 已有租约的截止时间严格早于当前时刻才算过期，相等时仍只允许原持有者续展。
      auto extendRes = co_await state.store_.extendLease(txn,
                                                         // 候选主节点使用本机可持久化的身份和服务地址。
                                                         state.selfPersistentNodeInfo_,
                                                         // 租约长度换算为微秒，与本次尝试的当前时间相加得到候选截止点。
                                                         state.config_.lease_length().asUs(),
                                                         // 每次事务尝试重新取服务端 UTC 时间判断旧租约是否已过期。
                                                         state.utcNow(),
                                                         // 候选记录携带当前程序的发布版本。
                                                         flat::ReleaseVersion::fromVersionInfo(),
                                                         // 版本检查先于过期判断，开启后较旧程序即使遇到过期租约也只能取回原记录。
                                                         state.config_.extend_lease_check_release_version());
      // 存储层读写失败交给外层事务重试策略处理。
      CO_RETURN_ON_ERROR(extendRes);
      // 把选出的租约作为待提交结果，暂不让本地读者看到。
      co_return *extendRes;
    };

    // 竞争无需主节点资格，外层每次重试前等一秒，retry_times_on_txn_errors 为 -1 时不限制重试次数。
    auto commitRes = co_await withReadWriteTxn(state, std::move(handler), /*expectSelfPrimary=*/false);
    // 最终报错时保留本地旧租约，即使提交结果未知也不据此延长本地期限。
    if (commitRes.hasError()) {
      // 保留底层错误码并补充事务失败原因，交给操作宏记录。
      co_return makeError(commitRes.error().code(), fmt::format("failed to commit: {}", commitRes.error().message()));
    }

    // The lease slot is single-writer (this task), so publishing it never waits on
    // writerMu_; a long maintenance scan cannot delay the publish and demote us.
    // 事务成功但没有租约值表示本机已被禁用。
    if (!commitRes->has_value()) {
      XLOG_OP_INFO(*this, "self is disabled, release lease");
      // 停止在本机承认原租约，不主动删除存储中的租约键。
      state.resetLease();
      // 无需再比较任期或加载主节点数据。
      co_return Void{};
    }

    // 从已提交的事务结果中取得实际持有者和有效区间。
    const auto &newLease = commitRes->value();
    // 复制旧租约槽，在局部副本中同时计算租约和装载状态。
    auto leaseInfo = *state.loadLease();
    // 依次检查旧租约缺失、主节点变化、起点变化以及上次装载未完成。
    auto leaseChangedReason = leaseInfo.changedReason(newLease);
    // 只延后到期时间且上次装载已完成时不视为换届。
    bool leaseChanged = leaseChangedReason != LeaseChangedReason::NOT_CHANGED;

    // 即使任期不变，也要让读者看到更新后的到期时间。
    leaseInfo.lease = newLease;
    // 本机接任或重试装载时先标为不可用，观察到远端主节点无需本地装载。
    leaseInfo.bootstrapping = newLease.primary.nodeId == state.selfId() && leaseChanged;
    // 在移交租约副本前保存本轮是否需要执行装载的决定。
    bool bootstrapping = leaseInfo.bootstrapping;
    // 独立原子发布租约槽，普通续租不排队等待路由写锁。
    state.storeLease(std::move(leaseInfo));

    // 任期稳定时无需重建数据，即使存储层只是返回原租约也走此分支。
    if (!leaseChanged) {
      XLOG_OP_DBG(*this, "lease not changed");
    // 任期改变或仍在装载时记录原因，后续按实际持有者决定是否重建。
    } else {
      XLOG_OP_INFO(*this,
                   "newLease({}-{}-{}) changed({})",
                   newLease.primary.nodeId,
                   newLease.leaseStart.toMicroseconds(),
                   newLease.leaseEnd.toMicroseconds(),
                   magic_enum::enum_name(leaseChangedReason));
    }

    // 只有本机需要接任或重试装载时才进入耗时的全量读取。
    if (bootstrapping) {
      XLOG_OP_INFO(*this, "self got lease, loading ...");
      // Bootstrap (FDB load, self-info update, MgmtdData publication) must serialize
      // with other writers, or the loaded snapshot would overwrite their updates.
      // 持有写锁跨过装载事务和快照发布，避免覆盖心跳慢路径或管理操作的更新。
      auto writerLock = co_await state.coScopedLock<"ExtendLease">();
      // 装载失败即带错退出并释放写锁，租约槽仍拒绝认主，下轮会再次判定变化。
      CO_RETURN_ON_ERROR(co_await onNewLease(state, *this, newLease));
      // Clear the bootstrapping flag only after the data is published.
      // 清表后解除装载限制，currentLease 仍要求剩余租期严格大于安全余量，路由响应的启动窗口也可能尚未结束。
      state.storeLease(LeaseInfo{newLease, false});
    }

    // 本轮已处理事务结果，实际主节点也可能是其他管理节点。
    co_return Void{};
  }
};
}  // namespace
// 续租器与管理请求共享同一服务状态，完成信号由本对象单独持有。
MgmtdLeaseExtender::MgmtdLeaseExtender(MgmtdState &state)
    : state_(state) {}

// 调度器串行等待每轮租约操作，并在第一次返回后唤醒启动线程。
CoTask<void> MgmtdLeaseExtender::extend() {
  // 为本次租约判断及可能的接任装载创建操作记录。
  Op op;

  // 等待操作宏记录成功或错误，两种正常返回路径都继续检查首轮信号。
  co_await [&]() -> CoTryTask<void> { CO_INVOKE_OP_INFO(op, "background", state_); }();

  // 同一个续租循环串行调用，只需在信号尚未置位时通知一次。
  if (!firstRoundBaton_.ready()) {
    // 唤醒正在限时等待的启动线程，首轮失败也不会要求它等到下轮。
    firstRoundBaton_.post();
  }
}
}  // namespace hf3fs::mgmtd
