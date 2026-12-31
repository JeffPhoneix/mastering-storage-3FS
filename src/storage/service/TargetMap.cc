#include "storage/service/TargetMap.h"

#include <algorithm>
#include <cstdio>
#include <folly/experimental/coro/Sleep.h>
#include <iterator>
#include <optional>

#include "common/monitor/Recorder.h"
#include "common/serde/Serde.h"
#include "common/utils/RobinHood.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "storage/event/Event.h"
#include "storage/service/Components.h"
#include "storage/service/StorageOperator.h"
#include "storage/worker/CheckWorker.h"

namespace hf3fs::storage {
namespace {

// 统计整份管理路由重建，启动阶段对副本的试算也经过此处。
monitor::OperationRecorder updateRoutingRecorder{"storage.update_routing"};
// 单独统计需要预检的对端路由，已知版本的重复请求不进入计时。
monitor::OperationRecorder updateChainRoutingRecorder{"storage.update_chain_routing"};

// These transitions keep the local target in service. Routing changes that take it out of service or
// bring it back from LASTSRV require an mgmtd snapshot. On LASTSRV recovery, updateRouting calls resetUncommitted.
// For OFFLINE -> SYNCING, checkChainRouting separately checks local readiness and the confirmed OFFLINE version.
// 限定对端可以直接推动的公开状态迁移，离线恢复另行校验。
bool keepsTargetInService(flat::PublicTargetState from, flat::PublicTargetState to) {
  using PS = flat::PublicTargetState;
  // 只允许服务或同步状态保持不变、同步转服务以及等待转同步。
  return (from == to && (to == PS::SERVING || to == PS::SYNCING)) || (from == PS::SYNCING && to == PS::SERVING) ||
         (from == PS::WAITING && to == PS::SYNCING);
}

// 把下线现场复制到本次更新的事件列表，避免发布前产生外部告警。
void appendTargetOfflineEvent(std::vector<TargetOfflineEvent> *events,
                              const Target &target,
                              std::string_view reason,
                              flat::LocalTargetState previousLocalState,
                              flat::PublicTargetState publicState) noexcept {
  // 调用方未要求收集事件时，连字符串和路径的复制也跳过。
  if (events == nullptr) {
    return;
  }
  try {
    // 路由重建可能尚未填入活动链号，此时用目标配置中的链号定位。
    const auto activeChainId = target.vChainId.chainId != ChainId{} ? target.vChainId.chainId : target.chainId;
    // 复制原因和目标标识，保证调用方的临时字符串失效后仍可上报。
    events->push_back(TargetOfflineEvent{.reason = std::string(reason),
                                         .targetId = target.targetId,
                                         .chainId = activeChainId,
                                         // 版本只取活动路由，回退到配置链号时不猜测旧版本。
                                         .chainVersion = target.vChainId.chainVer,
                                         .diskIndex = target.diskIndex,
                                         // 留下完整目标目录，报告时再从中提取磁盘目录。
                                         .path = target.path,
                                         // 同时保留切换前的本地状态和本次观察到的公开状态。
                                         .previousLocalState = previousLocalState,
                                         .publicState = publicState});
  // 事件分配或复制失败只写标准错误，不能阻止目标下线。
  } catch (...) {
    std::fputs("target offline event capture failed\n", stderr);
  }
}

// 将一次已发布的下线转换为重要事件，上报失败不向更新路径抛出异常。
void reportTargetOffline(const TargetOfflineEvent &event) noexcept {
  // 在事件构造回调里填入诊断字段，标明事件来自目标表。
  ImportantEvent::reportNoexcept(ImportantEvent::Type::TargetOffline, "target_map", [&](ImportantEvent &report) {
    report.addField("reason", event.reason)
        .addField("target_id", fmt::format("{}", event.targetId))
        .addField("chain_id", event.chainId.toUnderType())
        .addField("chain_version", event.chainVersion.toUnderType())
        .addField("disk_index", event.diskIndex)
        .addField("target_path", event.path.string())
        // 以目标目录的父目录关联同一块盘上的多个副本。
        .addField("disk_path", event.path.parent_path().string())
        .addField("previous_local_state", std::string(magic_enum::enum_name(event.previousLocalState)))
        .addField("public_state", std::string(magic_enum::enum_name(event.publicState)))
        // 按下线原因聚合指标，目标编号和路径保留在事件详情中。
        .addMetricTag(monitor::TagKey::kTag, event.reason);
  });
}

// 批量更新完成后统一消费本轮收集的下线记录。
void reportTargetOffline(const std::vector<TargetOfflineEvent> &events) noexcept {
  // 按收集顺序逐个报告，空列表不会产生事件。
  for (const auto &event : events) {
    reportTargetOffline(event);
  }
}

// A snapshot must list every chain member. Carried chain routing has no target table to check.
// 为校验和重同步按链序保留副本，VerifyWorker 选定比较对象后再检查地址。
Result<std::vector<ReplicaAddress>> getReplicaAddresses(
    const flat::RoutingInfo *snapshot,
    const std::vector<flat::ChainTargetInfo> &targets,
    const robin_hood::unordered_map<TargetId, flat::NodeId> &targetNodeIds,
    const robin_hood::unordered_map<flat::NodeId, flat::NodeInfo> &nodeInfos) {
  // 结果只收录参与服务或同步的成员，下标未必等于原链位置。
  std::vector<ReplicaAddress> addresses;
  // 每轮先决定是否收录成员，再尝试补齐其网络位置。
  for (auto &target : targets) {
    // 等待和离线等状态不进入副本地址列表。
    if (target.publicState != flat::PublicTargetState::SERVING &&
        target.publicState != flat::PublicTargetState::SYNCING) {
      continue;
    }

    // 用成员的目标编号关联管理目标表和本地位置缓存。
    auto targetId = target.targetId;
    // 使用管理快照时，入选成员必须在目标表中存在，否则拒绝这份路由。
    if (UNLIKELY(snapshot && !snapshot->getTarget(targetId))) {
      auto msg = fmt::format("targetInfo id {} not found", targetId);
      XLOG(ERR, msg);
      return makeError(StorageClientCode::kRoutingError, std::move(msg));
    }

    // 先放入身份和公开状态，后续查址失败只留下默认地址。
    addresses.emplace_back(ReplicaAddress{targetId, target.publicState});

    // 先从目标编号找到承载它的节点编号。
    auto nodeId = targetNodeIds.find(targetId);
    // 缺少目标位置时保留已追加的成员，继续处理下一副本。
    if (nodeId == targetNodeIds.end()) {
      continue;
    }
    // 用节点编号取出最近缓存的服务配置。
    auto nodeInfo = nodeInfos.find(nodeId->second);
    // 节点详情尚未加载时也不丢弃副本身份。
    if (nodeInfo == nodeInfos.end()) {
      continue;
    }

    // 副本列表直接复制首组端点，后继地址查询则通过 extractAddressesByIndex 应用远端过滤。
    auto &serviceGroups = nodeInfo->second.app.serviceGroups;
    if (UNLIKELY(serviceGroups.empty())) {
      continue;
    }

    auto &endpoints = serviceGroups.front().endpoints;
    // 首组没有端点时保持地址和节点字段的默认值。
    if (UNLIKELY(endpoints.empty())) {
      continue;
    }

    // 保留首端点兼容单地址读法，VerifyWorker 优先用整组端点构造地址列表。
    addresses.back().address = endpoints.front();
    addresses.back().addresses = endpoints;
    addresses.back().nodeId = nodeInfo->second.app.nodeId;
  }
  // 交回按成员顺序构造的列表，其中可能含无端点的条目。
  return addresses;
}

}  // namespace

// 给转发路径返回后继的候选端点，区分没有后继和后继缺少地址。
Result<net::AddressList> Target::getSuccessorAddrs() const {
  // 当前角色未设置后继，调用者不能发起下一跳转发。
  if (UNLIKELY(!successor.has_value())) {
    return makeError(StorageCode::kNoSuccessorTarget);
  }
  // 使用快照中随后继一起保存的节点资料，不重新查询管理端。
  auto &serviceGroups = successor->nodeInfo.app.serviceGroups;
  // 有后继但没有服务组，按缺少后继地址返回。
  if (UNLIKELY(serviceGroups.empty())) {
    auto msg = fmt::format("target {} successor service groups is empty", *this);
    XLOG(ERR, msg);
    return makeError(StorageCode::kNoSuccessorAddr, std::move(msg));
  }
  // 提取第零组端点并转换为网络层可选择和切换的地址列表。
  auto endpoints = net::AddressList::from(flat::extractAddressesByIndex(serviceGroups, 0));
  // 即使服务组存在，也要拒绝没有可用端点的结果。
  if (UNLIKELY(endpoints.empty())) {
    auto msg = fmt::format("target {} successor service endpoints is empty", *this);
    XLOG(ERR, msg);
    return makeError(StorageCode::kNoSuccessorAddr, std::move(msg));
  }
  return endpoints;
}

// 用链号定位本机承载该链的目标，版本校验留给后续查询。
Result<TargetId> TargetMap::getTargetId(ChainId chainId) const {
  // 先查派生索引，不扫描所有目标的磁盘配置。
  auto chainToTargetIt = chainToTarget_.find(chainId);
  // 本机没有这条链的映射，返回路由错误而非目标离线。
  if (UNLIKELY(chainToTargetIt == chainToTarget_.end())) {
    auto msg = fmt::format("chain {} not found", chainId);
    XLOG(ERR, msg);
    return makeError(StorageClientCode::kRoutingError, std::move(msg));
  }
  // 返回映射中的编号，目标记录是否仍存在还需另查。
  return chainToTargetIt->second;
}

// 为转发等待和对端路由去重提供无需检查服务状态的版本读数。
std::optional<ChainVer> TargetMap::getChainVersion(ChainId chainId) const {
  // 从当前快照的链索引确定本地成员。
  auto it = chainToTarget_.find(chainId);
  // 链已消失时用空值让等待者结束等待。
  if (it == chainToTarget_.end()) return std::nullopt;
  // 再查目标表，以覆盖移除目标后索引尚未重建的情况。
  auto target = targets_.find(it->second);
  // 残留索引没有对应记录时同样视为链不可见。
  if (target == targets_.end()) return std::nullopt;
  // 读取活动链版本，重载后的零版本与找不到目标的空值有别。
  return target->second.vChainId.chainVer;
}

// 为管理查询和按链访问提供共同的目标编号查找。
Result<const Target *> TargetMap::getTarget(TargetId targetId) const {
  // 在本机记录中查找，离线条目也可能命中。
  auto targetsIt = targets_.find(targetId);
  // 找不到记录时返回路由错误，调用方不能继续解引用。
  if (UNLIKELY(targetsIt == targets_.end())) {
    auto msg = fmt::format("target {} not found", targetId);
    XLOG(ERR, msg);
    return makeError(StorageClientCode::kRoutingError, std::move(msg));
  }
  // 返回表内地址，跨协程挂起使用时必须保留这份快照。
  return &targetsIt->second;
}

// 先按版本策略筛选请求，再检查本地存储和公开状态是否允许访问。
Result<const Target *> TargetMap::getByChainId(VersionedChainId vChainId,
                                               VersionCheck check,
                                               bool *needsRefresh) const {
  // 请求链号必须映射到本机，缺失时原样返回查找错误。
  CHECK_RESULT(targetId, getTargetId(vChainId.chainId));
  // 用同一份快照解析实际记录，避免混用两次发布的结果。
  CHECK_RESULT(target, getTarget(targetId));
  // 忽略版本时跳过整个比较分支，包括刷新提示和错误载荷。
  if (check != VersionCheck::Ignore && target->vChainId != vChainId) {
    // 区分本机落后与请求落后，两者的刷新和错误处理不同。
    const bool requestIsNewer = vChainId.chainVer > target->vChainId.chainVer;
    // 请求领先总要提示刷新，客户端写即使获准沿用旧版本，getHeadForWrite 也会收到提示。
    if (needsRefresh) *needsRefresh = requestIsNewer || check == VersionCheck::AllowOlderRequest;
    // 请求领先时必须拒绝，严格模式还会拒绝落后的请求。
    if (requestIsNewer || check == VersionCheck::Exact) {
      auto msg = fmt::format("chain {} version mismatch request {} != local {}",
                             vChainId.chainId,
                             vChainId.chainVer,
                             target->vChainId.chainVer);
      XLOG(ERR, msg);
      // 使用专门的版本错误，便于上游区分路由缺失和版本冲突。
      Status error(StorageClientCode::kRoutingVersionMismatch, std::move(msg));
      // 严格匹配拒绝旧请求时，StorageService::update 可把本地成员表随逐项错误发回前驱。
      if (!requestIsNewer && target->chainRouting) {
        // Keep the routing of the snapshot that rejected the request, including after a chunk lock wait.
        // 错误持有本次拒绝请求的路由，即使随后换版也不会附上另一代成员。
        error.setPayload(target->chainRouting);
      }
      // 版本错误优先返回，不再检查该版本下的目标状态。
      return makeError(std::move(error));
    }
  }
  // 本地已下线时即便还持有存储对象也不能接收请求。
  if (target->localState == flat::LocalTargetState::OFFLINE) {
    auto msg = fmt::format("chain {} target {} is offline", vChainId.chainId, target->targetId);
    XLOG(ERR, msg);
    return makeError(StorageCode::kTargetOffline, std::move(msg));
  }
  // 本地状态允许访问却缺少存储实例时同样按离线拒绝。
  if (target->storageTarget == nullptr) {
    auto msg = fmt::format("chain {} target {} is offline", vChainId.chainId, target->targetId);
    XLOG(CRITICAL, msg);
    return makeError(StorageCode::kTargetOffline, std::move(msg));
  }
  // 公开状态仅放行服务、同步和等待，批量读未指定 IGNORE_TARGET_STATE 时还要求本地已追平。
  if (target->publicState != flat::PublicTargetState::SERVING &&
      target->publicState != flat::PublicTargetState::SYNCING &&
      target->publicState != flat::PublicTargetState::WAITING) {
    return makeError(StorageCode::kTargetStateInvalid, fmt::format("target {} is not ready", *target));
  }
  // 返回可供上层继续检查读写角色的借用指针。
  return target;
}

// 将存储层加载的实例包装为本地记录，并处理同号目标的重载或迁移。
Result<Void> TargetMap::addStorageTarget(const std::shared_ptr<StorageTarget> &storageTarget) {
  // 以加载出的目标编号关联历史禁用决定和旧实例。
  auto targetId = storageTarget->targetId();
  // 未见过的编号默认未禁用，已有记录则沿用其决定时间。
  auto [disabled, disabledTimestamp] = disabledMap_[targetId];
  // 从默认记录开始，避免重载时继承过期的活动版本和后继。
  Target target;
  // 管理端已禁用的目标只保留记录，不能通过重新加载恢复服务。
  if (disabled) {
    // 新快照不持有这个被禁用的实例。
    target.storageTarget = nullptr;
    // 让心跳和本地查询都看到离线状态。
    target.localState = flat::LocalTargetState::OFFLINE;
  // 未禁用时由目标表共同持有加载出的存储对象。
  } else {
    // 保存强引用，保证快照使用期间底层实例存活。
    target.storageTarget = storageTarget;
    // 刚加载只表示在线，是否追平由路由或同步完成通知决定。
    target.localState = flat::LocalTargetState::ONLINE;
  }
  // 将禁用值和对应时间一起交给后续心跳上报。
  target.disabled = disabled;
  target.disabledTimestamp = disabledTimestamp;
  // 将存储编号写入记录，使按链取得的目标可反查自身。
  target.targetId = targetId;
  // 配置链号独立于之后由路由填充的带版本链号。
  target.chainId = storageTarget->chainId();
  // 保留目录，离线释放实例后仍能按路径重新加载。
  target.path = storageTarget->path();
  // 块引擎按此前缀隔离目标数据，不能假定前缀始终等于链号。
  target.prefixId = storageTarget->prefixId();
  // 磁盘下标用于选择目标对应的引擎和容量统计。
  target.diskIndex = storageTarget->diskIndex();
  // 标明该记录使用块引擎存储。
  target.useChunkEngine = true;
  // 先尝试按编号新增，冲突时保留旧记录供下面核验。
  auto [it, succ] = targets_.emplace(targetId, target);
  // 同号记录只有满足重载条件才允许替换。
  if (UNLIKELY(!succ)) {
    // 旧目标必须已离线、表内无强引用且旧实例的存活标记已失效。
    if (it->second.localState != flat::LocalTargetState::OFFLINE || it->second.storageTarget ||
        !it->second.weakStorageTarget.expired()) {
      auto msg = fmt::format("target {} already exists", targetId);
      XLOG(ERR, msg);
      return makeError(StorageCode::kTargetStateInvalid, std::move(msg));
    }

    // 继承上次公开状态，供管理路由尚未追平时判断恢复条件。
    target.publicState = it->second.publicState;
    // 重载让活动版本归零，同链从公开离线转入同步时仍须越过管理端确认的离线版本。
    target.offlineChainVersion = it->second.offlineChainVersion;
    // 启用请求留下迁移意图时，在重新挂入目标表前落实配置。
    if (auto moveToChainId = it->second.moveToChainId) {
      XLOGF(WARN, "move target {} to {}", target, *moveToChainId);
      // 真正跨链时旧链的公开状态和离线版本都不能作为新链的依据。
      if (target.chainId != *moveToChainId) {
        // 让新链从公开离线状态重新接受路由。
        target.publicState = flat::PublicTargetState::OFFLINE;
        // 清除旧链的离线确认，禁止据此直接跟随新链同步。
        target.offlineChainVersion = {};
      }
      // 强制保存指定链号，配置写入失败时不替换旧记录。
      RETURN_AND_LOG_ON_ERROR(storageTarget->setChainId(*moveToChainId, true));
      // 配置保存成功后才同步本地记录中的链号。
      target.chainId = *moveToChainId;
    }
    // 以重新加载的实例替换旧记录，活动角色等待路由重建。
    it->second = std::move(target);
  }
  XLOGF(INFO, "add storage target {}", it->second);
  return Void{};
}

// 在待发布副本中定位可写目标，不会为未知编号默认建项。
Result<Target *> TargetMap::getMutableTarget(TargetId targetId) {
  // 直接按编号访问当前副本的目标表。
  auto targetsIt = targets_.find(targetId);
  // 目标已移除时把错误交给本次修改的调用者。
  if (UNLIKELY(targetsIt == targets_.end())) {
    auto msg = fmt::format("target {} not found", targetId);
    return makeError(StorageClientCode::kRoutingError, std::move(msg));
  }
  // 返回副本中的地址，后续状态修改只针对这条记录。
  return &targetsIt->second;
}

// 接收端完成同步后，确认通知仍属于当前链版本再修改本地状态。
Result<Void> TargetMap::syncReceiveDone(VersionedChainId chainId) {
  // 严格检查版本和可用性，拒绝换版前发出的完成通知。
  CHECK_RESULT(constTarget, getByChainId(chainId, false));
  // 从通过检查的记录取得编号，避免重新选择链成员。
  auto targetId = constTarget->targetId;
  // 在同一副本中取得可写条目。
  CHECK_RESULT(target, getMutableTarget(targetId));
  XLOGF(WARNING,
        "chain {} target {} sync receive done {} -> UPTODATE",
        chainId,
        targetId,
        magic_enum::enum_name(target->localState));
  // 这里只标记本地已追平，既不要求公开状态恰为 SYNCING，也不把它改成 SERVING。
  target->localState = flat::LocalTargetState::UPTODATE;
  return Void{};
}

// 拆除上次路由推导出的关系，留下本次状态迁移所需的比较依据。
TargetMap::PreviousChainState TargetMap::resetChainState(Target &target) {
  // 转移旧成员表的共享引用，同时记下公开状态和首尾角色。
  PreviousChainState previous{std::move(target.chainRouting), target.publicState, target.isHead, target.isTail};
  // 清除当前成员表，未被新路由选中的目标不再携带旧路由。
  target.chainRouting = nullptr;
  // 新链成员顺序确定前不沿用链首身份。
  target.isHead = false;
  // 清除旧链尾标记，后续按是否有后继重新计算。
  target.isTail = false;
  // 未重新匹配的目标不再报告上次活动链版本。
  target.vChainId = VersionedChainId{};
  // 离线版本需由本轮管理快照重新确认。
  target.offlineChainVersion = {};
  // 撤销旧下一跳，防止新链缺少后继时沿用旧节点。
  target.successor = std::nullopt;
  // 清空整链地址，稍后按本轮成员顺序重建。
  target.chainAddresses = {};
  // 将旧值交给单链安装或整表重建路径比较。
  return previous;
}

// 把一条链的成员顺序、公开状态和位置资料转换为本机可用的转发视图。
Result<Void> TargetMap::updateChain(VersionedChainId vChainId,
                                    const std::vector<flat::ChainTargetInfo> &members,
                                    std::vector<flat::ChainTargetInfo>::const_iterator it,
                                    const flat::RoutingInfo *snapshot,
                                    const PreviousChainState &previous,
                                    bool log,
                                    std::vector<TargetOfflineEvent> *offlineEvents) {
  // A snapshot lists every target. Carried chain routing gives the public state of each member:
  // its placement is immutable and comes from the locations cached from earlier snapshots.
  // 统一解析本地成员和紧邻后继，按路由来源选择状态与节点信息。
  auto targetInfoOf = [&](const flat::ChainTargetInfo &member) -> std::optional<flat::TargetInfo> {
    // 有完整管理快照时以其中的目标表为准。
    if (snapshot) {
      // 按成员编号读取管理端记录，不能用位置缓存替代缺失的状态。
      auto info = snapshot->getTarget(member.targetId);
      // 复制找到的目标信息，缺项交给调用点按路由错误处理。
      return info ? std::optional<flat::TargetInfo>(*info) : std::nullopt;
    }
    // 对端只携带链成员，临时构造本轮更新所需的目标信息。
    flat::TargetInfo info;
    // 采用成员编号以便从位置缓存关联节点。
    info.targetId = member.targetId;
    // 对端版本领先时采用该版本携带的公开状态。
    info.publicState = member.publicState;
    // 目标归属取自正在安装的链。
    info.chainId = vChainId.chainId;
    // 已缓存位置时才填节点号，选中后继后还会严格核验。
    if (auto nodeId = targetNodeIds_.find(member.targetId); nodeId != targetNodeIds_.end()) {
      info.nodeId = nodeId->second;
    }
    return info;
  };

  // 4. find target info.
  // 调用方已将迭代器定位到本机承载的成员。
  auto targetId = it->targetId;
  // 取本轮用于判断角色和状态的目标资料。
  auto targetInfo = targetInfoOf(*it);
  // 管理快照列出成员却缺少本地目标详情，不能继续重建。
  if (UNLIKELY(!targetInfo)) {
    auto msg = fmt::format("targetInfo id {} not found", targetId);
    XLOG(ERR, msg);
    return makeError(StorageClientCode::kRoutingError, std::move(msg));
  }

  // 5. update local target.
  // 找到待更新副本里的记录，失败时不发布这轮路由。
  CHECK_RESULT(target, getMutableTarget(targetId));
  // 首尾角色按公开状态和位置推导，本地离线或缺少实例仍会被 getByChainId 拒绝。
  bool targetIsServing = targetInfo->publicState == flat::PublicTargetState::SERVING ||
                         targetInfo->publicState == flat::PublicTargetState::SYNCING;
  // 保留迁移前的本地状态，用于判断是否首次下线。
  auto previousLocalState = target->localState;
  // 从重建前的记录识别同步中断等跨版本变化。
  auto previousPublicState = previous.publicState;
  // 必须同时处于可参与状态且排在首位，才拥有链首身份。
  target->isHead = (targetIsServing && it == members.begin());
  // 请求按活动链号和版本准入，心跳只为非离线目标填活动版本，链号另取 target.chainId。
  target->vChainId = vChainId;
  // A chain version identifies its membership: keep the routing while the version stays.
  // 同版本复用旧成员表，换版则复制新列表供错误响应和转发共享。
  target->chainRouting = previous.chainRouting && previous.chainRouting->vChainId == vChainId
                             ? previous.chainRouting
                             : std::make_shared<const ChainRouting>(ChainRouting{vChainId, members});
  // 离线记录可以没有实例，此时只重建路由资料。
  if (target->storageTarget != nullptr) {
    // 实例尚未绑定链时，允许管理路由补齐配置。
    if (target->storageTarget->chainId() == ChainId{}) {
      // 这里只改共享实例及磁盘配置，不回填记录的 chainId，后续放弃副本也不会撤销配置。
      RETURN_AND_LOG_ON_ERROR(target->storageTarget->setChainId(vChainId.chainId));
    }
    // 重新核对实际配置，普通路由更新不能强制把目标迁往另一条链。
    if (target->storageTarget->chainId() != vChainId.chainId) {
      auto msg = fmt::format("target.chain != routing.chain, target {}, chain {}", *target, vChainId);
      XLOG(ERR, msg);
      return makeError(StorageClientCode::kRoutingError, std::move(msg));
    }
  }
  // 先应用与旧公开状态无关的通用本地状态转换。
  target->localState = updateLocalState(previousLocalState, targetInfo->publicState);
  // 仍处于在线阶段的同步副本被管理端下线时也要中止本地服务。
  if (previousLocalState == flat::LocalTargetState::ONLINE && previousPublicState == flat::PublicTargetState::SYNCING &&
      targetInfo->publicState == flat::PublicTargetState::OFFLINE) {
    // 覆盖通用规则保留的在线状态，进入后面的实例释放流程。
    target->localState = flat::LocalTargetState::OFFLINE;
  }
  // 只有发生本地状态迁移时才按新状态记录变化。
  if (previousLocalState != target->localState) {
    // 新转为离线时保存触发原因和迁移前的状态。
    if (target->localState == flat::LocalTargetState::OFFLINE) {
      XLOGF(CRITICAL,
            "move to offline state, local target: {}, local state: {} -> OFFLINE, public state: {}",
            *target,
            magic_enum::enum_name(previousLocalState),
            magic_enum::enum_name(targetInfo->publicState));
      // 先收集管理路由引起的下线事件，等整表发布后才上报。
      appendTargetOfflineEvent(offlineEvents, *target, "mgmtd_routing", previousLocalState, targetInfo->publicState);
    // 已追平的变化只记日志，不产生下线事件。
    } else if (target->localState == flat::LocalTargetState::UPTODATE) {
      XLOGF(INFO,
            "move to up-to-date state, local target: {}, local state: {} -> UPTODATE, public state: {}",
            *target,
            magic_enum::enum_name(previousLocalState),
            magic_enum::enum_name(targetInfo->publicState));
    }
  // 本地仍在线但公开状态从同步退回等待，说明这次同步不能继续。
  } else if (previousPublicState == hf3fs::flat::PublicTargetState::SYNCING &&
             targetInfo->publicState == hf3fs::flat::PublicTargetState::WAITING &&
             target->localState == flat::LocalTargetState::ONLINE) {
    // 强制转为离线，避免继续使用这轮未完成同步的实例。
    target->localState = flat::LocalTargetState::OFFLINE;
    XLOGF(CRITICAL,
          "move to offline state (syncing -> waiting), local target: {}, local state: ONLINE -> OFFLINE, public "
          "state: SYNCING -> WAITING",
          *target);
    // 单列同步退回等待的原因，便于与普通路由下线区分。
    appendTargetOfflineEvent(offlineEvents,
                             *target,
                             "mgmtd_syncing_to_waiting",
                             previousLocalState,
                             targetInfo->publicState);
  }

  // 完成依赖旧状态的判断后再覆盖公开状态。
  target->publicState = targetInfo->publicState;
  // 仅管理快照确认的离线才可作为后续对端恢复的版本依据。
  if (snapshot && target->publicState == flat::PublicTargetState::OFFLINE) {
    // 记录包含链号的离线决定，防止跨链或旧版本消息重新激活目标。
    target->offlineChainVersion = vChainId;
  }
  // 建立从链号到本地成员的唯一索引，供后续请求直接定位。
  auto [chainToTargetIt, succ] = chainToTarget_.emplace(vChainId.chainId, targetId);
  // 同一链号重复插入会造成映射冲突，终止本轮重建。
  if (!succ) {
    auto msg = fmt::format("chain {} map to 2 targets {}, {}", vChainId.chainId, chainToTargetIt->second, targetId);
    XLOG(ERR, msg);
    return makeError(StorageClientCode::kRoutingError, std::move(msg));
  }

  // 收集整链参与服务或同步的副本位置，独立于下一跳选择。
  auto addressResult = getReplicaAddresses(snapshot, members, targetNodeIds_, nodeInfos_);
  // 管理目标表缺项时向外传播错误，不能发布残缺的成员视图。
  RETURN_AND_LOG_ON_ERROR(addressResult);
  // 将整组地址移入目标，避免引用构建过程中的临时容器。
  target->chainAddresses = std::move(addressResult.value());

  // 只有本轮刚下线的实例需要交出强引用并跳过下一跳构建。
  if (previousLocalState != flat::LocalTargetState::OFFLINE && target->localState == flat::LocalTargetState::OFFLINE) {
    // 先借用实例内部的存活标记，供重载线程检查旧请求是否退出。
    target->weakStorageTarget = target->storageTarget->aliveWeakPtr();
    // 仅释放当前副本的持有，旧快照和在途请求仍可能持有实例。
    target->storageTarget = nullptr;
    // 保留下线记录与链索引，本轮不再确定后继或链尾。
    return Void{};
  }

  // 6. update successor.
  // 公开状态为 SERVING 或 SYNCING 时只看紧邻成员，不跳过 WAITING 或 OFFLINE 去找下一跳。
  while (targetIsServing && ++it != members.end()) {
    // 按与本地成员相同的来源解析下一跳资料。
    auto successorInfo = targetInfoOf(*it);
    // 紧邻成员在管理目标表中缺失时不能把本机误判为链尾。
    if (UNLIKELY(!successorInfo)) {
      auto msg = fmt::format("successor {} not found", it->targetId);
      XLOG(ERR, msg);
      return makeError(StorageClientCode::kRoutingError, std::move(msg));
    }
    // 下一位正常服务时将其选作写入转发后继。
    if (successorInfo->publicState == flat::PublicTargetState::SERVING) {
      // 先保存后继目标信息，稍后从缓存补齐节点资料。
      target->successor = Successor{{}, *successorInfo};
    // 下一位正在同步时也保留转发关系，并登记同步任务所需链版本。
    } else if (successorInfo->publicState == flat::PublicTargetState::SYNCING) {
      // 固定同步接收方的目标编号与公开状态。
      target->successor = Successor{{}, *successorInfo};
      // 同步工作线程按这条带版本的链寻找发送端和接收端。
      syncingChains_.push_back(vChainId);
    }

    // 只有选中可服务或同步的后继时才要求位置可解析。
    if (target->successor) {
      // 默认当前快照未提供可用位置，后续据此判断是否需要记录缓存回退。
      bool hasCurrentNodeInfo = false;
      // 管理快照提供节点号时检查本轮节点资料的完整性。
      if (snapshot && successorInfo->nodeId) {
        // 用后继声明的节点号回查本轮节点表。
        auto currentNode = snapshot->getNode(*successorInfo->nodeId);
        // 节点存在且第零组有端点才算本轮地址齐全。
        hasCurrentNodeInfo = currentNode && !flat::extractAddressesByIndex(currentNode->app.serviceGroups, 0).empty();
      }
      // 实际转发统一从缓存解析，目标位置或节点资料缺失都中止安装。
      CHECK_RESULT(nodeInfo, getSuccessorNodeInfo(it->targetId));
      // 复制节点资料，后续转发不依赖原管理快照的生命周期。
      target->successor->nodeInfo = *nodeInfo;
      // 仅管理快照本轮缺地址而缓存可用时记录回退。
      XLOGF_IF(WARNING, snapshot && !hasCurrentNodeInfo, "use cached node info for successor {}", it->targetId);
    }
    break;
  }
  // 紧邻成员未入选和本机排在末位一样，都能让服务中或同步中的成员成为链尾。
  target->isTail = (targetIsServing && !target->successor.has_value());

  // 比较新旧链首标记，只记录角色切换。
  if (previous.isHead ^ target->isHead) {
    // 按新标记区分接任和卸任，启动试算可关闭这类日志。
    if (target->isHead) {
      XLOGF_IF(WARNING, log, "target {} becomes head, {}", targetId, *target);
    } else {
      XLOGF_IF(WARNING, log, "target {} is no longer head, {}", targetId, *target);
    }
  }
  // 链尾身份独立于链首，单副本链可能同时发生两种变化。
  if (previous.isTail ^ target->isTail) {
    // 根据新角色记录成为链尾或不再是链尾。
    if (target->isTail) {
      XLOGF_IF(WARNING, log, "target {} becomes tail, {}", targetId, *target);
    } else {
      XLOGF_IF(WARNING, log, "target {} is no longer tail, {}", targetId, *target);
    }
  }
  return Void{};
}

// 解析后继必须同时命中目标位置和可用节点资料两级缓存。
Result<const flat::NodeInfo *> TargetMap::getSuccessorNodeInfo(TargetId targetId) const {
  // 先按后继目标编号查承载节点。
  auto location = targetNodeIds_.find(targetId);
  // 连节点号都未知时无法确定转发目的地。
  if (location == targetNodeIds_.end()) {
    return makeError(StorageClientCode::kRoutingError, fmt::format("successor {} node id not found", targetId));
  }
  // 再用节点号找包含服务端点的缓存记录。
  auto node = nodeInfos_.find(location->second);
  // 已知位置但缺少节点资料时仍须拒绝这条路由。
  if (node == nodeInfos_.end()) {
    return makeError(StorageClientCode::kRoutingError,
                     fmt::format("successor {} node {} not found", targetId, location->second));
  }
  // 返回缓存内的借用地址，安装时会复制到后继记录。
  return &node->second;
}

// 在复制整表前判断能否跟随对端单链路由，成功返回本机成员位置。
Result<size_t> TargetMap::checkChainRouting(const ChainRouting &routing) const {
  // 从对端消息取出待安装的链及其版本。
  const auto vChainId = routing.vChainId;
  // 仅允许更新已有本地映射的链，对端不能创建新的本机归属。
  CHECK_RESULT(targetId, getTargetId(vChainId.chainId));
  // 验证映射仍指向实际存在的记录。
  CHECK_RESULT(target, getTarget(targetId));
  // 将拒绝原因、对端成员表和本地目标一起放进路由错误。
  auto reject = [&](std::string_view reason) {
    return makeError(StorageClientCode::kRoutingError,
                     fmt::format("cannot follow chain routing {}: {}, local target {}", routing, reason, *target));
  };
  // 只有严格领先的版本才能替换当前路由。
  if (vChainId.chainVer <= target->vChainId.chainVer) {
    return reject("it is not newer");
  }
  // 在对端给出的新成员顺序中寻找原本的本地目标。
  auto it = std::find_if(routing.targets.begin(), routing.targets.end(), [&](const flat::ChainTargetInfo &member) {
    // 按目标编号匹配，允许本机在新版本中改变位置。
    return member.targetId == targetId;
  });
  // 本地成员已被移出时必须等管理快照处理。
  if (it == routing.targets.end()) {
    return reject("the local target is not a member");
  }
  // 从公开离线转入同步是特殊恢复路径，不能只比较当前活动版本。
  if (target->publicState == flat::PublicTargetState::OFFLINE && it->publicState == flat::PublicTargetState::SYNCING) {
    // 要求实例已重载上线，且没有盘错、手动下线、停服或禁用标志。
    if (target->localState != flat::LocalTargetState::ONLINE || !target->storageTarget ||
        target->unrecoverableOffline()) {
      return reject("the local target is not ready to sync");
    }
    // Reload resets the version reported in heartbeats. Compare with the OFFLINE decision that preceded it.
    // 例如管理端在版本 8 判离线，即使重载后活动版本为 0，延迟到达的版本 7 也不能启动同步。
    const auto offline = target->offlineChainVersion;
    // 实例和离线决定都须属于该链，且新版本必须越过非零离线版本。
    if (target->storageTarget->chainId() != vChainId.chainId || offline.chainId != vChainId.chainId ||
        offline.chainVer == ChainVer{} || vChainId.chainVer <= offline.chainVer) {
      return reject("no earlier OFFLINE version for this chain");
    }
  // 其他迁移只接受无需管理端下线或最后服务副本恢复的组合。
  } else if (!keepsTargetInService(target->publicState, it->publicState)) {
    return reject("the local target changes service state");
  }

  // 提前定位紧邻成员，确保预检与实际安装采用同一后继规则。
  const auto successor = std::next(it);
  // 仅当下一位将成为转发后继时才强制要求其节点资料可用。
  if (successor != routing.targets.end() && (successor->publicState == flat::PublicTargetState::SERVING ||
                                             successor->publicState == flat::PublicTargetState::SYNCING)) {
    // 缓存无法解析后继时直接返回错误，省去克隆与安装。
    RETURN_ON_ERROR(getSuccessorNodeInfo(successor->targetId));
  }
  // 已绑定其他链的本地实例不能被对端路由改绑。
  if (target->storageTarget && target->storageTarget->chainId() != ChainId{} &&
      target->storageTarget->chainId() != vChainId.chainId) {
    return reject("the local target belongs to another chain");
  }
  // 返回相对于对端成员数组起点的下标，供持锁安装时重新定位。
  return static_cast<size_t>(it - routing.targets.begin());
}

// 在可写副本中替换一条链的派生状态并记录对端领先版本。
Result<Void> TargetMap::installChainRouting(const ChainRouting &routing, size_t localIndex) {
  // 取出新链版本，其他链的版本保持原样。
  const auto vChainId = routing.vChainId;
  // 复用预检给出的下标，成员列表在两步间保持不变。
  const auto it = routing.targets.begin() + localIndex;
  // 用已确认的本地成员定位副本中的可写记录。
  CHECK_RESULT(target, getMutableTarget(it->targetId));
  // 先记住旧版本，清理同步列表时必须按旧值匹配。
  const auto previousVersion = target->vChainId;
  // 保存旧角色并撤销目标上的派生路由信息。
  auto previous = resetChainState(*target);
  // 先删旧映射，让共用的重建逻辑能重新插入该链。
  chainToTarget_.erase(vChainId.chainId);
  // 删除原版本的同步登记，新后继仍在同步时会重新加入。
  std::erase(syncingChains_, previousVersion);
  // 对端没有完整快照，按成员表与缓存重建，失败则丢弃副本。
  RETURN_ON_ERROR(updateChain(vChainId, routing.targets, it, nullptr, previous, true, nullptr));
  XLOGF(WARNING,
        "chain {} follows peer routing {} -> {}, {}",
        vChainId.chainId,
        previousVersion.chainVer,
        vChainId.chainVer,
        *target);
  // 保存安装成功的成员表，避免下一份滞后的管理快照把此链降版。
  carriedChains_.insert_or_assign(vChainId.chainId, target->chainRouting);
  return Void{};
}

// 启动试算等无需事件的路径也复用相同的全表重建逻辑。
Result<Void> TargetMap::updateRouting(std::shared_ptr<hf3fs::client::RoutingInfo> r, bool log) {
  // 转移路由引用并关闭事件收集，保留调用方的角色日志选择。
  return updateRouting(std::move(r), log, nullptr);
}

// 按管理快照重建本机路由，逐链保留尚未被管理端追平的对端更新。
Result<Void> TargetMap::updateRouting(std::shared_ptr<hf3fs::client::RoutingInfo> r,
                                      bool log /* = true */,
                                      std::vector<TargetOfflineEvent> *offlineEvents /* = nullptr */) {
  // 计时覆盖版本检查、索引重建和最后服务副本恢复。
  auto recordGuard = updateRoutingRecorder.record();

  // 管理客户端尚未提供路由时拒绝更新，保留原视图。
  if (UNLIKELY(r == nullptr)) {
    XLOGF(ERR, "routing info is empty");
    return makeError(StorageClientCode::kRoutingError, "routing info is empty");
  }
  // 借用客户端包装对象中的原始管理快照，供以下多轮遍历共用。
  auto &routingInfo = r->raw();
  // 非零全局版本只接受递增值，重载后再次应用同版缓存也会在重建链索引前返回错误。
  if (routingInfoVersion_ >= routingInfo->routingInfoVersion && routingInfoVersion_) {
    auto msg = fmt::format("routing info expired! {} >= {}", routingInfoVersion_, routingInfo->routingInfoVersion);
    XLOG(ERR, msg);
    return makeError(StorageClientCode::kRoutingError, std::move(msg));
  }
  XLOGF(INFO, "routing info updated, {} -> {}", routingInfoVersion_, routingInfo->routingInfoVersion);

  // 1. reset current state.
  // 先写入副本的全局版本，整轮成功发布后读者才可见。
  routingInfoVersion_ = routingInfo->routingInfoVersion;
  // 从空索引重新收录链，自动淘汰本轮未出现的旧映射。
  chainToTarget_.clear();
  // 同步发送列表随本轮后继选择重新生成。
  syncingChains_.clear();
  // 按目标编号保存旧路由和角色，供跨轮比较及恢复判断。
  robin_hood::unordered_map<TargetId, PreviousChainState> previousStates;
  // 遍历所有本地目标，包括新快照里可能不再出现的成员。
  for (auto &[targetId, target] : targets_) {
    // 在清除派生信息的同时保留该目标的旧状态。
    previousStates.emplace(targetId, resetChainState(target));
  }
  // Chain routing from a peer stays in effect until a snapshot reaches its chain version.
  // 逐链清理对端领先记录，删除时使用容器返回的下一位置。
  for (auto it = carriedChains_.begin(); it != carriedChains_.end();) {
    // 按链号查管理端本轮是否仍保留该链。
    auto chain = routingInfo->getChain(it->first);
    // 链已删除或管理端版本已追平时，不再沿用对端成员表。
    if (!chain || chain->chainVersion >= it->second->vChainId.chainVer) {
      // 删除后迭代器已指向后续待检查项，无需再递增。
      it = carriedChains_.erase(it);
    // 管理端仍落后时保留此项并前进一位。
    } else {
      ++it;
    }
  }
  // 2. iterate routing info.
  // 遍历管理端现存的链，只为包含本地目标的链建立映射。
  for (auto &[id, chain] : routingInfo->chains) {
    // 3. find target in chain.
    // 查找本轮清理后仍领先的对端路由。
    auto carried = carriedChains_.find(chain.chainId);
    // 命中即表示该链必须继续使用对端版本。
    const bool useCarried = carried != carriedChains_.end();
    // 沿用对端路由时从成员表取公开状态，普通管理路由还要查目标表确定本机和后继的状态。
    const auto &members = useCarried ? carried->second->targets : chain.targets;
    // 按链顺序找首个已在本机登记的目标。
    auto it = std::find_if(members.begin(), members.end(), [&](const flat::ChainTargetInfo &targetInfo) {
      // 这里只判断目标表是否命中，离线记录也需接收路由更新。
      return bool(getMutableTarget(targetInfo.targetId));
    });
    // 本机不承载任何成员时跳过整条链及其位置缓存更新。
    if (it == members.end()) {
      continue;
    }

    // Target placement and node addresses are immutable. Cache locations for chains hosted
    // locally so bootstrap snapshots can still publish state changes while locations are loading.
    // 遍历选定成员，从管理快照补充整条本地链的位置资料。
    for (const auto &chainTarget : members) {
      // 即便成员表来自对端，节点归属仍从管理目标表获取。
      auto chainTargetInfo = routingInfo->getTarget(chainTarget.targetId);
      // 目标或节点号暂缺时保留以前的位置缓存。
      if (!chainTargetInfo || !chainTargetInfo->nodeId) {
        continue;
      }
      // 取出已确认存在的节点编号，作为两级缓存的关联键。
      auto nodeId = *chainTargetInfo->nodeId;
      // 保存目标到节点的映射，供后续只带成员列表的更新使用。
      targetNodeIds_.insert_or_assign(chainTarget.targetId, nodeId);
      // 继续查询该节点的服务组和端点。
      auto nodeInfo = routingInfo->getNode(nodeId);
      // 仅用第零组有可用地址的节点更新缓存，避免空资料覆盖旧地址。
      if (nodeInfo && !flat::extractAddressesByIndex(nodeInfo->app.serviceGroups, 0).empty()) {
        // 将节点资料复制进快照，脱离输入路由对象保存。
        nodeInfos_.insert_or_assign(nodeId, *nodeInfo);
      }
    }

    // 链版本必须与上方选中的成员列表同源。
    const auto vChainId = useCarried ? carried->second->vChainId : VersionedChainId{chain.chainId, chain.chainVersion};
    // 重建本地角色与后继，使用对端成员时传空快照，任一链失败即终止本轮。
    RETURN_ON_ERROR(updateChain(vChainId,
                                members,
                                it,
                                useCarried ? nullptr : routingInfo.get(),
                                previousStates.at(it->targetId),
                                log,
                                offlineEvents));
  }

  // 再遍历管理目标表，处理未匹配到完整链的目标和独立的禁用决定。
  for (auto &[targetId, targetInfo] : routingInfo->targets) {
    // 即使本机尚未加载该目标，也先按编号保留禁用历史。
    auto &pair = disabledMap_[targetId];
    // 只接受时间严格更新的决定，避免旧路由覆盖本地启用操作。
    if (pair.second < targetInfo.disabledTimestamp) {
      // 缓存新决定的禁用值供下次加载使用。
      pair.first = targetInfo.disabled;
      // 同步推进比较时间，防止重复应用同一决定。
      pair.second = targetInfo.disabledTimestamp;
    }

    // 查找本机实例以决定是否还需更新运行状态。
    auto targetResult = getMutableTarget(targetId);
    // 非本机目标只保留禁用缓存，无需进行本地状态迁移。
    if (!targetResult) {
      continue;
    }
    // 取得已命中的可写记录，后续修改均落在本轮副本。
    auto target = std::move(*targetResult);

    // An incomplete snapshot can still provide the offline recovery decision.
    // 缺少活动链时仍接受 OFFLINE 或 LASTSRV，但没有链版本可记入 offlineChainVersion。
    if (target->vChainId.chainId == ChainId{} && (targetInfo.publicState == flat::PublicTargetState::OFFLINE ||
                                                  targetInfo.publicState == flat::PublicTargetState::LASTSRV)) {
      // 保存原状态以判断是否需要交出存储实例。
      const auto previousLocalState = target->localState;
      // 按公开决定处理已追平副本的下线。
      target->localState = updateLocalState(previousLocalState, targetInfo.publicState);
      // 先前仍在线且处于同步阶段的副本也必须中止本次同步。
      if (previousLocalState == flat::LocalTargetState::ONLINE &&
          target->publicState == flat::PublicTargetState::SYNCING) {
        // 对未追平的同步副本补做下线转换。
        target->localState = flat::LocalTargetState::OFFLINE;
      }
      // 保留管理端给出的公开状态，即使当前没有完整链信息。
      target->publicState = targetInfo.publicState;
      // 仅首次转为离线时记录事件并释放当前副本持有的实例。
      if (previousLocalState != flat::LocalTargetState::OFFLINE &&
          target->localState == flat::LocalTargetState::OFFLINE) {
        // 用目标配置中的链号补充缺失的活动链信息。
        appendTargetOfflineEvent(offlineEvents, *target, "mgmtd_routing", previousLocalState, targetInfo.publicState);
        // 保留旧实例存活标记，让后台重载等待在途使用结束。
        target->weakStorageTarget = target->storageTarget->aliveWeakPtr();
        // 新副本停止持有该实例，旧快照的引用不受影响。
        target->storageTarget = nullptr;
      }
    }

    // 单独跟踪管理端已持久化的时间，启用请求据此判断是否完成。
    target->disabledPersistTimestamp = targetInfo.disabledPersistTimestamp;
    // 只有管理决定比目标当前记录更新时才覆盖本地选择。
    if (target->disabledTimestamp < targetInfo.disabledTimestamp) {
      XLOGF(WARN, "fetch disable state from routing info: {} {}", *target, targetInfo);
      // 接受管理端给出的禁用或启用值。
      target->disabled = targetInfo.disabled;
      // 将决定时间与生效的标志保持一致。
      target->disabledTimestamp = targetInfo.disabledTimestamp;
    }
    // 最终仍禁用的目标不能因链角色更新而继续在线。
    if (target->disabled) {
      // 已离线目标无需再次取存活标记，也不重复告警。
      if (target->localState != flat::LocalTargetState::OFFLINE) {
        // 留下禁用前的本地状态用于事件详情。
        const auto previousLocalState = target->localState;
        XLOGF(CRITICAL,
              "move to offline state (disabled), local target: {}, local state: {} -> OFFLINE, public state: {}",
              *target,
              magic_enum::enum_name(target->localState),
              magic_enum::enum_name(targetInfo.publicState));
        // 禁用决定优先于前面依据链成员推导的就绪状态。
        target->localState = flat::LocalTargetState::OFFLINE;
        // 单列管理端禁用原因，区别于普通的路由下线。
        appendTargetOfflineEvent(offlineEvents, *target, "mgmtd_disabled", previousLocalState, targetInfo.publicState);
        // 在释放强引用之前记录实例是否仍被旧请求使用。
        target->weakStorageTarget = target->storageTarget->aliveWeakPtr();
        // 从新快照移除存储实例，保留目标记录等待后续启用。
        target->storageTarget = nullptr;
      }
    }
  }

  // 等全部链和禁用决定处理完，再检查哪些本地实例需要恢复未提交块。
  for (auto &[targetId, target] : targets_) {
    // 仅从最后服务副本状态回到服务、同步或等待且仍有实例时执行恢复。
    if (previousStates.at(targetId).publicState == flat::PublicTargetState::LASTSRV && target.storageTarget &&
        (target.publicState == flat::PublicTargetState::SERVING ||
         target.publicState == flat::PublicTargetState::SYNCING ||
         target.publicState == flat::PublicTargetState::WAITING)) {
      // 块引擎按目标前缀为待提交块设置新链版本并提交，写表锁本身不排空前台操作。
      auto result = target.storageTarget->resetUncommitted(target.vChainId.chainVer);
      // 恢复失败则阻止新快照发布，已执行的引擎操作不会随副本丢弃而回滚。
      if (UNLIKELY(!result)) {
        XLOGF(ERR, "reset target {} uncommitted chunks failed: {}", targetId, result.error());
        return makeError(std::move(result.error()));
      }
    }
  }

  // 所有目标恢复成功后才把本轮路由重建记为成功。
  recordGuard.succ();
  return Void{};
}

// 从本地目标表删除记录，链索引留待路由重建。
Result<Void> TargetMap::removeTarget(TargetId targetId) {
  // 以实际删除条数判断目标是否还在本轮副本中。
  auto succ = targets_.erase(targetId);
  // 未删除到记录时返回路由错误，不能把重复移除当作成功。
  if (succ != 1) {
    auto msg = fmt::format("target {} not found", targetId);
    return makeError(StorageClientCode::kRoutingError, std::move(msg));
  }
  XLOGF(INFO, "remove target {}", targetId);
  return Void{};
}

// 无需采集事件时仍执行完整的手动下线操作。
Result<Void> TargetMap::offlineTarget(TargetId targetId) { return offlineTarget(targetId, nullptr); }

// 记录用户下线意图并释放本份记录持有的实例，阻止后台自动重载。
Result<Void> TargetMap::offlineTarget(TargetId targetId,
                                      std::vector<TargetOfflineEvent> *offlineEvents /* = nullptr */) {
  // 重新在待发布副本查找目标，防止沿用管理请求先前借用的记录。
  CHECK_RESULT(target, getMutableTarget(targetId));
  // 保存下线前的状态，用于报告真实迁移。
  const auto previousLocalState = target->localState;
  // 在覆盖状态前区分首次下线与重复请求。
  const bool transitionedOffline = target->localState != flat::LocalTargetState::OFFLINE;
  // 即使原来已离线，也要记住用户要求保持离线。
  target->offlineUponUserRequest = true;
  // 发布后按新快照查链会被拒绝，已借出的旧快照仍保留原状态。
  target->localState = flat::LocalTargetState::OFFLINE;
  // 只有记录仍持有实例时才更新弱标记，避免覆盖已有的退出依据。
  if (target->storageTarget) {
    // 先取得实例的存活标记，以便移除或重载前检查。
    target->weakStorageTarget = target->storageTarget->aliveWeakPtr();
    // 撤销新快照的强引用，已取得旧快照的操作仍可持有对象。
    target->storageTarget = nullptr;
  }
  XLOGF(INFO, "offline target {}", *target);
  // 重复下线不再产生相同事件。
  if (transitionedOffline) {
    // 使用专门的手动请求原因，保留当时的公开状态。
    appendTargetOfflineEvent(offlineEvents, *target, "offline_rpc", previousLocalState, target->publicState);
  }
  return Void{};
}

// 默认按磁盘错误批量下线且不收集事件。
Result<Void> TargetMap::offlineTargets(const Path &path) { return offlineTargets(path, "disk_error", nullptr); }

// 按路径区分全机停服和单盘故障，两条路径都保留记录中的存储引用。
Result<Void> TargetMap::offlineTargets(const Path &path,
                                       std::string_view reason,
                                       std::vector<TargetOfflineEvent> *offlineEvents /* = nullptr */) {
  // 遍历本机所有目标，使同盘副本在同一次发布中改变状态。
  for (auto &[targetId, target] : targets_) {
    // 空路径是停服信号，不受目录和先前故障标记限制。
    if (path.empty()) {
      // 标记停服原因，防止检查线程重新加载。
      target.offlineCausedByStop = true;
      // 停服时所有目标均停止服务，此分支不追加磁盘故障事件。
      target.localState = flat::LocalTargetState::OFFLINE;
      XLOGF(INFO, "offline target {} because of stop", target);
    // 非空路径只匹配父目录，跳过已因盘错、手动下线、停服或禁用而不可恢复的目标。
    } else if (path == target.path.parent_path() && !target.unrecoverableOffline()) {
      // 记下旧状态以避免对已经离线的目标重复报告。
      const auto previousLocalState = target.localState;
      // 标记磁盘故障，使该目标不再进入自动重载流程。
      target.diskError = true;
      // 即使存储实例还在，按链查找也会因本地离线失败。
      target.localState = flat::LocalTargetState::OFFLINE;
      XLOGF(WARNING, "offline target {} because of {}", target.path, reason);
      // 只有从非离线状态切换时才收集调用方给出的故障原因。
      if (previousLocalState != flat::LocalTargetState::OFFLINE) {
        appendTargetOfflineEvent(offlineEvents, target, reason, previousLocalState, target.publicState);
      }
    }
  }
  return Void{};
}

// 更新启用决定和可选迁移意图，真正加载存储对象由检查线程完成。
Result<Void> TargetMap::enableTarget(TargetId targetId, std::optional<ChainId> chainId) {
  // 在写入副本中复查目标存在，避免为未知编号创建启用决定。
  CHECK_RESULT(target, getMutableTarget(targetId));
  // 从禁用转为启用时才产生新的决定时间并允许指定迁移计划。
  if (target->disabled) {
    // 用本机当前时间标识这次启用，后续等待管理端回传相同持久化时间。
    target->disabledTimestamp = UtcTime::now();
    // 同步更新重载所查的禁用缓存，避免重新加载时再次禁用。
    disabledMap_[targetId] = std::make_pair(false, target->disabledTimestamp);
    // 清除此副本的禁用标记，尚未改变本地在线状态。
    target->disabled = false;
    // 请求指定目的链时才需要检查已有计划是否冲突。
    if (chainId) {
      // 若已有另一个迁移目的则返回错误，发布器丢弃前面修改过的副本。
      if (target->moveToChainId && target->moveToChainId != chainId) {
        return makeError(StorageCode::kTargetStateInvalid,
                         fmt::format("moveToChainId is already set: {}, expected: {}", target->moveToChainId, chainId));
      }
    }
    // 保存供下次加载使用的链号，空值会清除待迁移计划。
    target->moveToChainId = chainId;
  // 已启用的目标不重新生成时间，也不接受新的跨链迁移。
  } else {
    // 未指定目的链时可直接继续解除手动下线。
    if (chainId) {
      // 目的与待执行计划相同时允许重复请求。
      if (target->moveToChainId && target->moveToChainId == chainId) {
      // 目的就是当前配置链时也无需更改计划。
      } else if (target->chainId == chainId) {
      // 其余目的链都需要先禁用目标才能安排迁移。
      } else {
        return makeError(StorageCode::kTargetStateInvalid,
                         fmt::format("target {} invalid move to chain {}", *target, chainId));
      }
    }
  }
  // 解除手动下线限制，磁盘故障和停服标志仍然有效。
  target->offlineUponUserRequest = false;
  XLOGF(INFO, "enable target {}", *target);
  return Void{};
}

// 将一次空间检查结果应用到整块盘或单个目标。
Result<Void> TargetMap::updateDiskState(const Path &path, bool lowSpace, bool rejectCreateChunk) {
  // 遍历目标以支持同一磁盘目录下的多条记录。
  for (auto &[targetId, target] : targets_) {
    // 父目录或目标目录精确命中且未被禁止恢复时才更新。
    if ((path == target.path.parent_path() || path == target.path) && !target.unrecoverableOffline()) {
      // 低空间标志用于心跳上报，与是否拒绝建块分别设置。
      target.lowSpace = lowSpace;
      // 写入新建块限制并取回旧值，以便识别开关变化。
      auto old = std::exchange(target.rejectCreateChunk, rejectCreateChunk);
      // 只有拒绝策略改变时才输出警告，重复采样不重复报警。
      if (old != rejectCreateChunk) {
        XLOGF(WARNING, "target {} reject create chunk {} -> {}", target.path, old, rejectCreateChunk);
      }
    }
  }
  return Void{};
}

// 将检查线程按目标路径整理的空间状态合并到副本。
Result<Void> TargetMap::batchUpdateDiskState(const robin_hood::unordered_map<Path, std::pair<bool, bool>> &state) {
  // 每个本地目标只查自己的完整目录，批量接口不展开磁盘路径。
  for (auto &[targetId, target] : targets_) {
    // 按完整路径关联本轮检测结果。
    auto it = state.find(target.path);
    // CheckWorker 在采样时排除离线和不可恢复目标，这里只匹配路径，不复查采样后的状态变化。
    if (it != state.end()) {
      // 按约定依次取低空间提示和拒绝新建块的决定。
      auto [lowSpace, rejectCreateChunk] = it->second;
      // 保存该目标本轮的空间告警状态。
      target.lowSpace = lowSpace;
      // 替换建块限制并保留旧值用于比较。
      auto old = std::exchange(target.rejectCreateChunk, rejectCreateChunk);
      // 限制开关发生变化才记录该目标的切换方向。
      if (old != rejectCreateChunk) {
        XLOGF(WARNING, "target {} reject create chunk {} -> {}", target.path, old, rejectCreateChunk);
      }
    }
  }
  return Void{};
}

// 把校验完成时间写入指定目标，供后续快照查询。
Result<Void> TargetMap::completeVerification(TargetId targetId) {
  // 目标已被移除时返回查找错误，不重建记录。
  CHECK_RESULT(target, getMutableTarget(targetId));
  // VerifyWorker 按目标编号提交结果，这里记录当前 UTC 时间，不再校验任务启动时的链版本。
  target->lastVerifyTimestamp = UtcTime::now();
  return Void{};
}

// 根据原本地状态与新公开状态推导无需历史路由的通用转换。
hf3fs::flat::LocalTargetState TargetMap::updateLocalState(hf3fs::flat::LocalTargetState localState,
                                                          hf3fs::flat::PublicTargetState publicState) {
  // 已追平副本收到离线、最后服务副本或等待决定时不能继续沿用就绪状态。
  if (localState == hf3fs::flat::LocalTargetState::UPTODATE &&
      (publicState == hf3fs::flat::PublicTargetState::OFFLINE ||
       publicState == hf3fs::flat::PublicTargetState::LASTSRV ||
       publicState == hf3fs::flat::PublicTargetState::WAITING)) {
    // 返回离线，由调用点负责事件记录和存储引用释放。
    return hf3fs::flat::LocalTargetState::OFFLINE;
  // 已加载在线且管理端宣布服务时可以直接视为已追平。
  } else if (localState == hf3fs::flat::LocalTargetState::ONLINE &&
             publicState == hf3fs::flat::PublicTargetState::SERVING) {
    // 使依赖已追平状态的常规读检查能够通过。
    return hf3fs::flat::LocalTargetState::UPTODATE;
  }
  // 其余组合保留本地状态，离线目标不会仅靠公开状态自行上线。
  return localState;
}

// 为只查询一次的调用方返回自带快照寿命的目标指针。
Result<std::shared_ptr<const Target>> AtomicallyTargetMap::getByChainId(
    VersionedChainId vChainId,
    bool allowOutdatedChainVer /* = false */) const {
  // 先持有当前发布版本，查找和构造返回值使用同一份表。
  auto map = snapshot();
  // 通过带刷新通知的重载查找，失败则自动释放本地快照引用。
  CHECK_RESULT(target, getByChainId(map, vChainId, allowOutdatedChainVer));
  // 别名共享指针指向表内目标，控制块实际持有整张表。
  return std::shared_ptr<const Target>(std::move(map), target);
}

// 在调用方固定的快照内查询，本地版本落后时顺带调度刷新。
Result<const Target *> AtomicallyTargetMap::getByChainId(const std::shared_ptr<const TargetMap> &map,
                                                         VersionedChainId vChainId,
                                                         bool allowOutdatedChainVer) const {
  // 先置假，因为版本匹配、忽略版本或索引缺失时查询不会写入提示。
  bool localStale = false;
  // 布尔策略只在严格检查且请求版本领先时报告本地过旧。
  auto result = map->getByChainId(vChainId, allowOutdatedChainVer, &localStale);
  // 只有确认本地落后且已安装刷新入口时才调用组件。
  if (UNLIKELY(localStale && onStaleRoutingInfo_)) {
    // The request's chain version exceeds the local target's version, meaning local
    // routing info is stale. Trigger an immediate refresh; the callback is responsible
    // for de-duplicating concurrent calls.
    // 回调只调度刷新，此处不等待新快照也不重试查询。
    onStaleRoutingInfo_();
  }
  // 将原快照的结果交还请求方，包括触发刷新的版本错误。
  return result;
}

// 按编号取得可跨挂起点持有的目标，离线记录也可返回。
Result<std::shared_ptr<const Target>> AtomicallyTargetMap::getByTargetId(TargetId targetId) const {
  // 固定本次管理查询所见的目标表。
  auto map = snapshot();
  // 按编号直接查表，不要求活动链映射存在。
  auto result = map->getTarget(targetId);
  // 未命中时透传错误，避免构造无效别名。
  RETURN_ON_ERROR(result);
  // 将快照所有权转入别名指针，调用者释放后才可能销毁旧表。
  return std::shared_ptr<const Target>(std::move(map), *result);
}

// 让可靠转发在链变化时提前结束退避，等待上限由调用方的绝对截止时间决定。
CoTask<void> AtomicallyTargetMap::waitForChainVersionChange(VersionedChainId observed,
                                                            std::chrono::steady_clock::time_point deadline) {
  // 保留父任务取消令牌，以便区分上游取消和路由发布唤醒。
  const auto parent = co_await folly::coro::co_current_cancellation_token;
  // 任意链发布都可能唤醒本协程，每轮重新订阅并检查关注的链。
  while (true) {
    // 本轮令牌独立持有通知状态，离开临界区后仍能观察到发布。
    folly::CancellationToken published;
    {
      // 与发布者移走取消源互斥，保证取得完整的一轮订阅。
      std::lock_guard lock(publicationMutex_);
      // Subscribe before sampling the map so publication cannot be missed between the check and sleep.
      // 首个等待者按需创建新源，同轮后续等待者复用它。
      if (!publication_.canBeCancelled()) publication_ = folly::CancellationSource{};
      // 先订阅再读取版本，避免在检查和开始睡眠之间漏掉发布。
      published = publication_.getToken();
    }
    // 按原截止点重算剩余微秒并向上取整，其他链的唤醒不会延长期限。
    const auto remaining = std::chrono::ceil<std::chrono::microseconds>(deadline - SteadyClock::now());
    // 到期、链映射或目标消失、版本变化才正常返回，同版下线由转发循环在短期限到达后复查。
    if (remaining <= remaining.zero() || snapshot()->getChainVersion(observed.chainId) != observed.chainVer) co_return;
    // 合并父任务和本轮发布令牌，在无锁状态睡眠，任一取消都会提前返回。
    co_await folly::coro::co_withCancellation(folly::CancellationToken::merge(parent, published),
                                              folly::coro::sleepReturnEarlyOnCancel(remaining));
    // 父任务取消向上传播，仅因发布而唤醒则回到循环复查。
    if (parent.isCancellationRequested()) co_yield folly::coro::co_cancelled;
  }
}

// 统一取得写锁后执行快照更新，让普通写入和对端安装串行。
Result<Void> AtomicallyTargetMap::updateTargetMap(auto &&updateFunc, bool chainVersionsMayChange) {
  // 将锁所有权交给发布流程，使其能在通知等待者前主动解锁。
  return updateTargetMapLocked(std::unique_lock(mutex_),
                               std::forward<decltype(updateFunc)>(updateFunc),
                               chainVersionsMayChange);
}

// 持写锁从当前快照派生新表，发布成功后刷新心跳并按需通知转发协程。
Result<Void> AtomicallyTargetMap::updateTargetMapLocked(std::unique_lock<std::mutex> lock,
                                                        auto &&updateFunc,
                                                        bool chainVersionsMayChange) {
  // 在锁内读取基准，包含上一个写者刚发布的所有变更。
  auto map = snapshot();
  // 写锁已串行化常规更新，只有原子比较失败才用回填的基准重做修改，业务错误不在这里重试。
  while (true) {
    // 克隆表内记录和索引，读者仍可访问未改动的原表。
    auto newMap = map->clone();
    // 修改失败直接退出并释放写锁，不发布副本也不调用心跳回调。
    RETURN_AND_LOG_ON_ERROR(updateFunc(newMap));
    // 仅当基准仍是当前表时一次替换指针，失败时比较操作会更新基准。
    if (targetMap_.compare_exchange_strong(map, std::move(newMap))) {
      // 只有成功发布的那一轮才进入后续通知。
      break;
    }
  }
  // 读者此时已能取得新表，锁内回调重建心跳载荷，载荷变化时由巡检再触发额外发送。
  updateCallback_(*snapshot());
  // 只改状态或容量时无需通知链版本等待者，返回时自动解锁。
  if (!chainVersionsMayChange) return Void{};
  // 先释放写锁，避免取消回调恢复转发协程时重入写路径。
  lock.unlock();
  // 用局部变量接管旧通知源，没有订阅者时无需创建新源。
  folly::CancellationSource published = folly::CancellationSource::invalid();
  {
    // 与订阅方短暂互斥，只在锁内摘取本轮通知源。
    std::lock_guard publicationLock(publicationMutex_);
    // 移走后新订阅者可创建下一轮源，不会收到本轮取消。
    published = std::move(publication_);
  }
  // 在两把锁外唤醒本轮全部等待者，由各自重新检查链版本。
  published.requestCancellation();
  return Void{};
};

// 发布已加载的存储对象，重载会让原活动版本归零，因此通知等待者。
Result<Void> AtomicallyTargetMap::addStorageTarget(std::shared_ptr<StorageTarget> storageTarget) {
  // 同步修改期间保留传入的共享引用，副本接管后由快照维持实例寿命。
  return updateTargetMap([&](std::shared_ptr<TargetMap> &newMap) { return newMap->addStorageTarget(storageTarget); },
                         true);
}

// 将同步完成通知串行化，避免旧请求在等待写锁期间跨过版本切换。
Result<Void> AtomicallyTargetMap::syncReceiveDone(VersionedChainId vChainId, const serde::CallContext *ctx) {
  // 把期限检查和状态修改放在同一次持锁更新中。
  return updateTargetMap([&](std::shared_ptr<TargetMap> &newMap) -> Result<Void> {
    // 请求上下文存在且已过期时拒绝发布，原快照仍保留先前状态。
    if (ctx && ctx->isExpired()) return makeError(RPCCode::kRequestExpired, "syncDone expired before publication");
    // 在最新副本严格复查链版本，成功只改本地同步状态。
    return newMap->syncReceiveDone(vChainId);
  });
}

// 发布管理路由后再发送这次成功更新产生的下线报告。
Result<Void> AtomicallyTargetMap::updateRouting(std::shared_ptr<hf3fs::client::RoutingInfo> r) {
  // 事件按值存放在更新调用外，便于退出写锁后上报。
  std::vector<TargetOfflineEvent> events;
  // 允许本轮增删链或换版，发布后通知版本等待者。
  auto result = updateTargetMap(
      [&](std::shared_ptr<TargetMap> &newMap) {
        // 若需重新克隆，先丢弃上一次尝试收集的事件。
        events.clear();
        // 在副本上重建路由，开启角色日志并收集下线现场。
        return newMap->updateRouting(r, true, &events);
      },
      true);
  // 只有新视图成功发布才对外报告其中的下线变化。
  if (result) {
    // 写锁已释放，事件上报不占用路由写入临界区。
    reportTargetOffline(events);
  }
  return result;
}

// 将对端提供的更新版本安装到本机已有链，重复到达时避免重复复制整表。
Result<Void> AtomicallyTargetMap::updateChainRouting(const ChainRouting &routing) {
  // Components 已尝试调度整图刷新，持同一写锁预检并安装，防止监听回调在两步之间换表。
  auto lock = std::unique_lock(mutex_);
  // Concurrent requests carry the same routing. Only the first one installs it.
  // 在锁内重新读取快照，调用方先前的版本判断可能已经过时。
  auto current = snapshot();
  // 查询本机当前可见版本，链不存在时留给预检报告具体错误。
  auto known = current->getChainVersion(routing.vChainId.chainId);
  // 同版或更旧的对端消息无需再次发布，也不触发回调。
  if (known && *known >= routing.vChainId.chainVer) {
    return Void{};
  }
  // 只对真正进入预检的尝试记录耗时和结果。
  auto recordGuard = updateChainRoutingRecorder.record();
  // 先验证成员、角色与下一跳，只有通过后才承担整表复制开销。
  auto localIndex = current->checkChainRouting(routing);
  // 预检失败时旧路由保持生效，退出时自动释放写锁。
  if (UNLIKELY(!localIndex)) {
    // 按拒绝原因的状态码统计预检失败。
    recordGuard.reportWithCode(localIndex.error().code());
    XLOGF(ERR, "cannot install peer chain routing: {}", localIndex.error());
    // 把原始错误返回给调用方，不进入安装阶段。
    RETURN_ERROR(localIndex);
  }
  // 下标指向输入成员表，预检用的快照引用可以提前释放。
  current.reset();
  // 沿用预检获得的写锁，在副本中安装并通知可能等待这条链的协程。
  auto result = updateTargetMapLocked(
      // 转移锁所有权，避免持锁时再次调用普通加锁入口。
      std::move(lock),
      // 安装时复用已验证的成员下标，无需再次扫描对端列表。
      [&](std::shared_ptr<TargetMap> &newMap) { return newMap->installChainRouting(routing, *localIndex); },
      true);
  // 预检通过后仍以实际安装和发布结果决定是否记为成功。
  if (result) {
    recordGuard.succ();
  } else {
    // 将安装阶段的失败码与预检拒绝一并纳入指标。
    recordGuard.reportWithCode(result.error().code());
  }
  return result;
}

// 移除记录会令版本查询返回空值，需要唤醒观察该链的转发协程。
Result<Void> AtomicallyTargetMap::removeTarget(TargetId targetId) {
  // 只发布目标表删除结果，不在写锁内执行磁盘清理。
  return updateTargetMap([&](std::shared_ptr<TargetMap> &newMap) { return newMap->removeTarget(targetId); }, true);
}

// 串行发布用户要求的下线，并将事件上报推迟到写锁释放之后。
Result<Void> AtomicallyTargetMap::offlineTarget(TargetId targetId, const serde::CallContext *ctx) {
  // 为这次管理请求单独保存可能产生的下线事件。
  std::vector<TargetOfflineEvent> events;
  // 在待发布副本上复查请求期限与目标记录。
  auto result = updateTargetMap([&](std::shared_ptr<TargetMap> &newMap) -> Result<Void> {
    // 等锁期间请求可能已经过期，此时不再改变目标状态。
    if (ctx && ctx->isExpired()) return makeError(RPCCode::kRequestExpired, "offlineTarget expired before publication");
    // 重试发布时只保留最终尝试产生的事件。
    events.clear();
    // 按编号标记手动下线，本次变更不修改活动链版本。
    return newMap->offlineTarget(targetId, &events);
  });
  // 发布失败不报告下线，重复下线成功时事件列表也可能为空。
  if (result) {
    // 在更新临界区外提交手动下线报告。
    reportTargetOffline(events);
  }
  return result;
}

// 未提供具体原因时将非空路径的故障归为磁盘错误。
Result<Void> AtomicallyTargetMap::offlineTargets(const Path &path) { return offlineTargets(path, "disk_error"); }

// 将同盘多个副本的下线放进一次原子发布，空路径用于停服。
Result<Void> AtomicallyTargetMap::offlineTargets(const Path &path, std::string_view reason) {
  // 同一块盘上不同目标各自保留一份状态转换记录。
  std::vector<TargetOfflineEvent> events;
  // 以当前表为基准统一应用路径匹配结果。
  auto result = updateTargetMap([&](std::shared_ptr<TargetMap> &newMap) {
    // 清除未成功发布的尝试所收集的事件，防止重复计数。
    events.clear();
    // 将调用方给出的原因传给所有本轮新下线的目标。
    return newMap->offlineTargets(path, reason, &events);
  });
  // 只报告最终可见的那一批状态变化。
  if (result) {
    // 停服分支不收集故障事件，因此这里也不会产生磁盘告警。
    reportTargetOffline(events);
  }
  return result;
}

// 发布启用决定和迁移意图，等待实际生效由管理协程负责。
Result<Void> AtomicallyTargetMap::enableTarget(TargetId targetId, std::optional<ChainId> chainId) {
  // 若目的链冲突则整份副本被丢弃，之前写入的启用时间不会发布。
  return updateTargetMap([&](std::shared_ptr<TargetMap> &newMap) { return newMap->enableTarget(targetId, chainId); });
}

// 将单路径的空间状态变化串行合并到当前路由。
Result<Void> AtomicallyTargetMap::updateDiskState(const Path &path, bool lowSpace, bool rejectCreateChunk) {
  // 通过普通发布流程刷新心跳，无需唤醒链版本等待者。
  return updateTargetMap(
      [&](std::shared_ptr<TargetMap> &newMap) { return newMap->updateDiskState(path, lowSpace, rejectCreateChunk); });
}

// 一次克隆和发布覆盖整批目标，避免逐目标触发心跳回调。
Result<Void> AtomicallyTargetMap::batchUpdateDiskState(
    const robin_hood::unordered_map<Path, std::pair<bool, bool>> &state) {
  // 更新函数同步消费调用方提供的路径表，不将其引用保存在快照中。
  return updateTargetMap([&](std::shared_ptr<TargetMap> &newMap) { return newMap->batchUpdateDiskState(state); });
}

// 让后续快照可见指定目标的最近校验完成时刻。
Result<Void> AtomicallyTargetMap::completeVerification(TargetId targetId) {
  // 目标在校验期间被移除时，修改失败且不会重新发布。
  return updateTargetMap([&](std::shared_ptr<TargetMap> &newMap) { return newMap->completeVerification(targetId); });
}

// 容量可能在路由不变时变化，直接用当前快照重新生成心跳载荷。
void AtomicallyTargetMap::updateTargetUsedSize() {
  // 与快照发布和回调替换串行，避免旧视图采样覆盖新载荷。
  auto lock = std::unique_lock(mutex_);
  // 回调从在线实例读取实际用量，此处不更换快照或通知链等待者。
  updateCallback_(*snapshot());
}

// 检查线程只重载允许恢复且旧实例已经退出的离线目标。
void CheckWorker::reloadOfflineTargets() {
  // 固定本次扫描视图，循环中的加载和路由刷新会另行发布新表。
  auto snapshot = components_.targetMap.snapshot();
  // 逐个检查扫描开始时登记的本地目标，单个失败不终止其余检查。
  for (auto &[targetId, target] : snapshot->getTargets()) {
    // 盘错、用户下线、停服或禁用任一标记都会阻止自动重载。
    if (target.unrecoverableOffline()) {
      continue;
    }
    // An explicitly migrated target has already been disabled and may have left its old
    // chain while still marked SERVING. Reload applies the new chain after old requests drain.
    // 仅在待迁移链与当前配置不同的情况下放宽旧链公开状态限制。
    const bool movingToAnotherChain = target.moveToChainId && *target.moveToChainId != target.chainId;
    // 本地必须离线，且公开状态允许恢复或已有明确的跨链迁移计划。
    if (target.localState == flat::LocalTargetState::OFFLINE &&
        (target.publicState == flat::PublicTargetState::OFFLINE ||
         target.publicState == flat::PublicTargetState::LASTSRV || movingToAnotherChain)) {
      // 当前记录没有强引用且旧实例的存活标记已失效，才允许重新打开同一目录。
      if (!target.storageTarget && target.weakStorageTarget.expired()) {
        // 存储层校验路径、目标编号和前缀后，经发布器重新登记实例。
        auto result = components_.storageTargets.loadTarget(target.path);
        // 加载失败只记录错误，仍满足条件的目标可在后续巡检再次尝试。
        if (UNLIKELY(!result)) {
          XLOGF(ERR, "CheckWorker@{} reload target {} failed", fmt::ptr(this), target.path);
        // 重新登记成功只恢复本地记录，还需依据管理路由确定链角色。
        } else {
          XLOGF(INFO, "CheckWorker@{} reload target {} succ", fmt::ptr(this), target.path);
          // 这里只重用客户端缓存，同版被拒也不撤销加载，活动版本可保持为零直到后续路由更新。
          components_.refreshRoutingInfo();
        }
      // 实例尚在使用时不阻塞巡检，留到后续轮次再判断。
      } else {
        XLOGF(WARNING, "CheckWorker@{} offline target {} is still being used", fmt::ptr(this), target.path);
      }
    }
  }
}

// 处理创建目标请求，将磁盘配置和目标注册交给存储管理层。
CoTryTask<CreateTargetRsp> StorageOperator::createTarget(const CreateTargetReq &req) {
  // 存储层校验磁盘和链号，按链串行检查已有目标并执行创建或加载。
  auto createResult = components_.storageTargets.create(req);
  // 创建或登记失败时把底层错误交还请求方，不返回成功响应。
  if (UNLIKELY(!createResult)) {
    XLOGF(ERR, "create target {} failed {}", req, createResult.error());
    co_return makeError(std::move(createResult.error()));
  }
  // 允许复用时已有记录且指定目录存在也可成功，应答不保证新建了实例或已经能服务。
  co_return CreateTargetRsp{};
}

// 按请求指定的链或目标编号执行手动下线，默认保护同时承担首尾的副本。
CoTryTask<OfflineTargetRsp> StorageOperator::offlineTarget(const OfflineTargetReq &req, const serde::CallContext *ctx) {
  // 非零链号走严格版本和状态检查，否则按目标编号直接查询。
  auto targetResult = req.vChainId.chainId != ChainId{} ? components_.targetMap.getByChainId(req.vChainId)
                                                        : components_.targetMap.getByTargetId(req.targetId);
  // 定位失败时保留原错误码，不执行后续下线操作。
  if (UNLIKELY(!targetResult)) {
    auto msg = fmt::format("offline target failed: {}, {}", req, targetResult.error());
    XLOG(ERR, msg);
    co_return makeError(std::move(targetResult.error()));
  }
  // 通过共享指针保留准入时的快照，下面的角色判断基于该视图。
  auto &target = **targetResult;

  // 同时是链首和链尾时，只有显式强制请求才能撤下这个副本。
  if (target.isHead && target.isTail && !req.force) {
    auto msg = fmt::format("offline failed: target is the last online target! {}", target);
    XLOG(ERR, msg);
    co_return makeError(StorageCode::kTargetStateInvalid, std::move(msg));
  }

  // 按编号在新副本上执行下线并复查期限，写锁内不再复查首尾角色。
  CO_RETURN_AND_LOG_ON_ERROR(components_.targetMap.offlineTarget(target.targetId, ctx));

  XLOGF(WARN, "offline target succ: {}, target: {}", req, target);
  // 成功表示本地下线已发布，旧快照持有的实例可能仍未析构。
  co_return OfflineTargetRsp{};
}

// 先检查目标能否移除，再清理引擎数据和目录，最后撤销目标记录。
CoTryTask<RemoveTargetRsp> StorageOperator::removeTarget(const RemoveTargetReq &req) {
  // 1. get storage target.
  // 按编号查询以便访问已离线目标的磁盘下标、前缀和路径。
  auto targetResult = components_.targetMap.getByTargetId(req.targetId);
  // 请求指向不存在的目标时直接失败，不触碰存储。
  if (UNLIKELY(!targetResult)) {
    auto msg = fmt::format("remove target failed: {}, {}", req, targetResult.error());
    XLOG(ERR, msg);
    co_return makeError(std::move(targetResult.error()));
  }
  // 保持所查快照存活，供后续检查和磁盘清理读取同一份记录。
  auto &target = **targetResult;

  // 2. check status.
  // 必须存在盘错、手动下线、停服或禁用标志，仅本地离线仍可能自动重载。
  if (!target.unrecoverableOffline()) {
    auto msg = fmt::format("remove failed: target is not offline! {}", target);
    XLOG(ERR, msg);
    co_return makeError(StorageCode::kTargetStateInvalid, std::move(msg));
  }

  // 仍带有活动链信息时要求强制移除，此开关不跳过其余检查。
  if (target.vChainId != VersionedChainId{} && !req.force) {
    auto msg = fmt::format("remove failed: target is still in a chain! {}", target);
    XLOG(ERR, msg);
    co_return makeError(StorageCode::kTargetStateInvalid, std::move(msg));
  }

  // 此处只查旧实例的弱标记，按盘下线会保留强引用，弱标记过期不能证明当前记录没有实例。
  if (!target.weakStorageTarget.expired()) {
    auto msg = fmt::format("remove failed: target is still in use! {}", target);
    XLOG(ERR, msg);
    co_return makeError(StorageCode::kTargetStateInvalid, std::move(msg));
  }

  // 3. do remove.
  // 先按前缀删除块，再删目录并释放前缀登记，失败时不继续移除表项。
  CO_RETURN_AND_LOG_ON_ERROR(components_.storageTargets.removeTarget(target));
  // 存储清理成功后再发布记录删除，若此步失败不会恢复已删除的磁盘内容。
  CO_RETURN_AND_LOG_ON_ERROR(components_.targetMap.removeTarget(req.targetId));

  XLOGF(WARN, "remove target succ: {}, target: {}", req, target);
  // 两层移除操作都成功后才向调用方确认。
  co_return RemoveTargetRsp{};
}

// 返回同一快照中的全部目标信息，剥离只在本进程有效的存储引用。
CoTryTask<QueryTargetsRsp> StorageOperator::queryTargets(const QueryTargetsReq &req) {
  // 固定查询视图，避免遍历过程中混入另一轮发布的数据。
  auto snapshot = components_.targetMap.snapshot();
  // 单独构建响应副本，清理句柄时不改动正在服务的记录。
  std::vector<Target> targets;
  // 按当前目标总数预留位置，离线条目也会计入。
  targets.reserve(snapshot->getTargets().size());
  // 遍历完整目标表，不按目标状态过滤。
  for (auto &[targetId, target] : snapshot->getTargets()) {
    // 先复制记录，使响应保留路径、角色和路由等查询字段。
    targets.push_back(target);
    // 去掉副本的强引用，避免响应继续延长存储实例寿命。
    targets.back().storageTarget = nullptr;
    // 弱存活标记只供本地管理使用，也从响应副本移除。
    targets.back().weakStorageTarget.reset();
  }
  // 将整理好的列表移交响应对象，避免再复制整批记录。
  QueryTargetsRsp rsp{.targets = std::move(targets)};
  co_return rsp;
}

// 先提交启用意图，再轮询本地就绪、管理端持久化及可选的迁移结果。
CoTryTask<EnableTargetRsp> StorageOperator::enableTarget(const EnableTargetReq &req) {
  // 用目标编号检查记录是否存在，允许对离线目标发起启用。
  auto targetResult = components_.targetMap.getByTargetId(req.targetId);
  // 初次查询失败时直接应答，尚未发布启用决定。
  if (UNLIKELY(!targetResult)) {
    auto msg = fmt::format("enable target failed: {}, {}", req, targetResult.error());
    XLOG(ERR, msg);
    co_return makeError(std::move(targetResult.error()));
  }

  // 先发布解除禁用和可选迁移计划，目的链冲突会立即返回错误。
  CO_RETURN_AND_LOG_ON_ERROR(components_.targetMap.enableTarget(req.targetId, req.moveToChainId));

  // 最多检查一千轮，每轮未达条件后休眠一百毫秒。
  for (auto i = 0ul; i < 1000; ++i) {
    // 每轮重新取当前快照，才能观察检查线程重载和管理路由更新。
    auto targetResult = components_.targetMap.getByTargetId(req.targetId);
    // 等待期间目标消失时立即结束，避免一直轮询已移除的编号。
    CO_RETURN_ON_ERROR(targetResult);
    // 本轮的共享指针固定各项判断所见的状态。
    auto &target = *targetResult;

    // 本地须在线或已追平，开启公开状态等待时还须处于服务、等待或同步状态。
    if ((target->localState == flat::LocalTargetState::ONLINE ||
         target->localState == flat::LocalTargetState::UPTODATE) &&
        (target->publicState == flat::PublicTargetState::SERVING ||
         target->publicState == flat::PublicTargetState::WAITING ||
         target->publicState == flat::PublicTargetState::SYNCING ||
         // 默认关闭这项等待，仍要核对下方的持久化时间戳。
         !config_.wait_for_public_state_in_enable_target()) &&
        // 比较本轮快照中的两个时间戳，未保存请求发起时的决定时间，两者同为默认值也能通过。
        target->disabledPersistTimestamp == target->disabledTimestamp) {
      // 指定迁移时还要核实重新加载后实际使用的配置链号。
      if (req.moveToChainId) {
        // 实际归属与请求相符才确认迁移完成。
        if (target->chainId == req.moveToChainId) {
          XLOGF(INFO, "enable target {} finished", *target);
          co_return EnableTargetRsp{};
        // 其余就绪条件已满足但链号不符时直接报错，不再继续等待。
        } else {
          co_return makeError(StorageCode::kTargetStateInvalid,
                              fmt::format("target {} invalid moveToChain {}", *target, req.moveToChainId));
        }
      // 普通启用无需额外核对目的链。
      } else {
        XLOGF(INFO, "enable target {} finished", *target);
        co_return EnableTargetRsp{};
      }
    }

    // 挂起协程等待下一次采样，期间不占用目标表写锁。
    co_await folly::coro::sleep(100_ms);
  }

  // 轮询耗尽只向请求方返回超时，不撤回先前已发布的启用决定。
  co_return makeError(RPCCode::kTimeout, fmt::format("enable target {} timeout", req));
}

}  // namespace hf3fs::storage
