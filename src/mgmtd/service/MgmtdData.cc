#include "MgmtdData.h"

#include "HotData.h"
#include "MgmtdConfig.h"
#include "common/serde/Serde.h"
#include "core/utils/ServiceOperation.h"
#include "helpers.h"
#include "updateChain.h"

namespace hf3fs::mgmtd {
// 配置请求、心跳和会话续期共用此检查，错误关联到调用操作 ctx。
Result<Void> MgmtdData::checkConfigVersion(core::ServiceOperation &ctx,
                                           flat::NodeType type,
                                           flat::ConfigVersion version) const {
  const auto &cm = configMap;
  // 按请求的节点类型选择独立的配置版本序列。
  auto it = cm.find(type);
  // 未知类型没有可比较的版本上界，按参数错误返回。
  if (it == cm.end()) {
    RETURN_AND_LOG_OP_ERR(ctx, StatusCode::kInvalidArg, "unknown NodeType {}", static_cast<int>(type));
  }
  // 后续检查都基于同一份快照中的有序版本表。
  const auto &versionedMap = it->second;
  // 即使类型存在，空表也不能取反向首项。
  if (versionedMap.empty()) {
    // 通过操作上下文记录异常类型并终止本次查询。
    RETURN_AND_LOG_OP_ERR(ctx, StatusCode::kInvalidArg, "empty config table for NodeType {}", static_cast<int>(type));
  }
  // 最大版本键代表此类型当前能提供的最新配置。
  auto vit = versionedMap.rbegin();
  // 请求方领先时不能用本机旧配置覆盖它的状态。
  if (version > vit->first) {
    // 返回专门的版本错误，附上双方版本以区别于配置未变化。
    RETURN_AND_LOG_OP_ERR(ctx,
                          MgmtdCode::kInvalidConfigVersion,
                          "ConfigVersion {} of {} is newer than server's {}",
                          version,
                          magic_enum::enum_name(type),
                          vit->first);
  }
  // 允许相等或落后的版本继续按调用方要求查询。
  return Void{};
}

// 通过版本上界检查后，查最新配置返回空表示已是最新版，精确查询返回空表示缺少指定版本。
std::optional<flat::ConfigInfo> MgmtdData::getConfig(flat::NodeType type,
                                                     flat::ConfigVersion version,
                                                     bool latest) const {
  const auto &cm = configMap;
  // 只在所请求的节点类型下查找，版本号不能跨类型比较。
  auto it = cm.find(type);
  // 未装入该类型时记录错误，调用方拿不到配置内容。
  if (it == cm.end()) {
    XLOGF(ERR, "config table not found for NodeType {}", static_cast<int>(type));
    // 此接口用空值表达缺失，参数错误由前置检查报告。
    return std::nullopt;
  }
  const auto &versionedMap = it->second;
  // 空版本表无法选择最新项，也不会命中精确查询。
  if (versionedMap.empty()) {
    XLOGF(ERR, "config table is empty for NodeType {}", static_cast<int>(type));
    // 直接结束以免解引用空表的反向迭代器。
    return std::nullopt;
  }
  // 心跳、续期和未指定精确版本的查询都只关心是否有更新。
  if (latest) {
    // 直接选版本最大的记录，无须逐版下发中间配置。
    auto vit = versionedMap.rbegin();
    const auto &info = vit->second;
    // 此分支依赖前置版本校验，请求仍超前会触发致命日志。
    XLOGF_IF(FATAL,
             version > info.configVersion,
             "Should checked that version from user ({}) not larger than from server ({})",
             version.toUnderType(),
             info.configVersion.toUnderType());
    // 仅当请求方落后才附上完整配置。
    if (version < info.configVersion) {
      // 返回配置副本，使响应可在释放快照后继续使用。
      return info;
    } else {
      // 版本相等时用空结果通知请求方保留当前配置。
      return std::nullopt;
    }
  } else {
    // 精确查询允许读取历史版本，也允许取回与请求同版的内容。
    auto vit = versionedMap.find(version);
    // 不存在该键时不回退到相邻版本。
    if (vit == versionedMap.end()) {
      // 空结果在这里表示指定版本未找到。
      return std::nullopt;
    } else {
      // 命中时返回该版本对应的内容与描述。
      return vit->second;
    }
  }
}

// 读取节点类型的版本上界，供后台比较节点或会话上报的配置进度。
flat::ConfigVersion MgmtdData::getLatestConfigVersion(flat::NodeType type) const {
  auto it = configMap.find(type);
  // 调用方须保证类型已建表，否则后续不能解引用迭代器。
  assert(it != configMap.end());
  const auto &versionedMap = it->second;
  // 取最大键依赖至少一条配置，新任期装载会预置零版本。
  assert(!versionedMap.empty());
  // 仅读取排序键，避免复制整份配置内容。
  return versionedMap.rbegin()->first;
}

// 主节点用同一份快照校验请求版本并在随后选择路由响应。
Result<Void> MgmtdData::checkRoutingInfoVersion(core::ServiceOperation &ctx, flat::RoutingInfoVersion version) const {
  const auto &info = routingInfo;
  // 请求版本高于本地时不能将本地路由当作更新下发。
  if (version > info.routingInfoVersion) {
    // 向查询操作返回版本错误，阻止后续缓存查找和响应构建。
    RETURN_AND_LOG_OP_ERR(ctx,
                          MgmtdCode::kInvalidRoutingInfoVersion,
                          "RoutingInfoVersion {} is newer than server's ({})",
                          version,
                          info.routingInfoVersion);
  }
  // 等版和旧版均合法，是否附带路由由后续查询决定。
  return Void{};
}

// 为普通查询或从节点确认请求选择已有响应，未命中时组装完整路由。
std::shared_ptr<const flat::RoutingInfo> MgmtdData::getRoutingInfo(flat::RoutingInfoVersion version,
                                                                   const MgmtdConfig &config,
                                                                   RoutingInfoCaches &caches,
                                                                   const HotData *hotData) const {
  const auto &info = routingInfo;
  // 调用方应当已在这份快照上完成版本上界检查。
  assert(version <= info.routingInfoVersion);
  // 同版直接回答无变化，即使热字段已刷新也不重建。
  if (version == info.routingInfoVersion) {
    // 响应中空指针让客户端沿用已有路由内容。
    return nullptr;
  }
  // 本次查询只读取一次缓存开关，使查找和回填采用同一策略。
  bool enableRoutingInfoCache = config.enable_routinginfo_cache();
  // 关闭缓存时跳过查找，直接从本快照构造结果。
  if (enableRoutingInfoCache) {
    // 共享锁保护缓存指针的检查和复制，离开此块后才开始耗时的组装。
    auto cachePtr = caches.routingInfoCache.rlock();
    // 只复用与当前读取快照同版的对象，其他版本即使存在也不采用。
    if (*cachePtr && (*cachePtr)->routingInfoVersion == info.routingInfoVersion) {
      // version != 0: the client gave a concrete older version, the latest cached copy is always a
      // valid (newer) answer. version == 0 is a force refresh: only serve from cache while the cached
      // copy is fresh enough, to bound staleness of the baked-in hot fields. max age 0 disables it.
      // 非零旧版请求直接复用同版缓存，即使启动期已结束也不重算缓存中的启动标志。
      if (version != 0) {
        // 复制共享所有权，缓存随后被替换也不影响本次应答。
        return *cachePtr;
      }
      // 首次获取和强制刷新都传零，限制的是缓存对象的年龄，节点本身可能更久没有上报。
      auto maxAge = config.force_refresh_routinginfo_cache_max_age();
      // 从对象构造时刻算起，只有正时限内的缓存可以直接应答。
      if (maxAge.count() > 0 && RelativeTime::now() - (*cachePtr)->cacheBuiltAt <= maxAge) {
        // 命中时复用构造时采样的值，不再读取热表。
        return *cachePtr;
      }
    }
  }
  // Build a new RoutingInfo into a shared_ptr (single allocation, no extra copies).
  // 在缓存锁外分配完整响应，其他请求可并发读取或构建。
  auto res = std::make_shared<flat::RoutingInfo>();
  // 用所持快照的版本标识整份结果，供请求方下次比较。
  res->routingInfoVersion = info.routingInfoVersion;
  // 已有路由的客户端若不接受启动期的不完整视图，看到此标志且仍有节点在连接心跳时会保留旧图。
  res->bootstrapping = bootstrapping(config);
  // 遍历路由节点表确定成员，热表中的残留编号不会单独出现在结果里。
  for (const auto &[id, nw] : info.nodeMap()) {
    // 用相同节点编号建立响应条目，便于后续覆盖心跳时间。
    auto &node = res->nodes[id];
    // 仅拷贝协议字段，排除节点包装器保存的状态历史。
    node = nw.base();
    // 未提供热表时保留节点基础记录中的时间值。
    if (hotData) {
      // 只采样已存在的条目，读取请求不会创建热数据。
      if (auto *h = hotData->findNode(id)) {
        // 填入管理端记录的 UTC 接收时间，单调计时仅供本机使用。
        node.lastHeartbeatTs = h->getLastHeartbeatTs();
      }
    }
  }
  // 保留各链表的版本映射，供客户端按指定版本定位链。
  res->chainTables = info.chainTables;
  // 将内部共享结构中的每条链展开到协议映射中。
  for (const auto &[k, v] : info.chains()) {
    // 沿用链编号、版本和有序目标列表。
    res->chains[k] = v;
  }
  // 只导出正式目标表，排除仅由心跳发现的孤立目标。
  for (const auto &[k, v] : info.getTargets()) {
    // 按目标编号定位响应中的记录，保持与链成员引用一致。
    auto &ti = res->targets[k];
    // 排除位置回填进度等仅管理端使用的包装字段。
    ti = v.base();
    // 可选热表只为本次构建提供动态用量。
    if (hotData) {
      // 未找到目标热记录时沿用基础值。
      if (auto *h = hotData->findTarget(k)) {
        // 独立采样用量，各目标的读数可能来自不同轮心跳。
        ti.usedSize = h->getUsedSize();
      }
    }
  }
  // 将复制链与纠删码的映射随本次路由一并下发。
  res->crEcMappings = info.crEcMappings;
  // 允许缓存时，强制刷新构建的结果也可供后续请求复用。
  if (enableRoutingInfoCache) {
    // always try to update cache even for a force refresh since the result is reusable to other requests
    // 重新独占缓存槽，组装期间其他请求可能已发布更新版本。
    auto cachePtr = caches.routingInfoCache.wlock();
    // 拒绝低版本覆盖高版本，同版不比较构建时间，后拿到写锁的请求可能带着更早的采样值。
    if (!*cachePtr || (*cachePtr)->routingInfoVersion <= info.routingInfoVersion) {
      // 缓存和当前调用方共同持有这份已完成的响应。
      *cachePtr = res;
    }
  }
  // 即使缓存已领先，也返回与本次校验所用快照一致的结果。
  return res;
}

// 后台链更新器把各候选链的推演结果汇入 changedChains，稍后分批提交。
void MgmtdData::appendChangedChains(flat::ChainId chainId,
                                    std::vector<flat::ChainInfo> &changedChains,
                                    bool tryAdjustTargetOrder) const {
  // 即使保护时长已过，标记仍会阻止调整，检查器移除标记时会刷新成员计时以触发重算。
  if (routingInfo.newBornChains.contains(chainId)) return;
  // 目标指向的链可能已不存在，跳过以免触发 getChain 的缺失检查。
  if (!routingInfo.chains().count(chainId)) return;

  // 保留原链作为成员顺序、版本和首选顺序的基准。
  const auto &oldChain = routingInfo.getChain(chainId);

  // 构造同时包含公开状态和本地状态的临时列表。
  std::vector<ChainTargetInfoEx> oldTargets;
  // 按原链顺序遍历，状态转换时首个可用副本的位置有意义。
  for (const auto &cti : oldChain.targets) {
    // 按目标编号补入本地状态，依赖每个链成员在正式目标表有对应记录。
    oldTargets.emplace_back(cti, routingInfo.getTargets().at(cti.targetId).base().localState);
  }

  // 根据本地可用性和原公开状态重新分组，服务中的成员排在最前。
  auto newTargets = generateNewChain(oldTargets);
  // 仅启用自动调整且有首选顺序时才检查末项，末项仍在服务表示全链都在服务。
  if (tryAdjustTargetOrder && !oldChain.preferredTargetOrder.empty() &&
      newTargets.back().publicState == flat::PublicTargetState::SERVING) {
    // 首个错位处的现有成员移到末尾并标为公开离线，后续发布只改目标的公开状态，保留本地观测。
    newTargets = rotateAsPreferredOrder(newTargets, oldChain.preferredTargetOrder);
  }
  // 成员顺序或扩展状态发生变化才产生待写入的新链。
  if (oldTargets != newTargets) {
    // 单独构造协议记录，避免提前改变其他读者持有的链。
    flat::ChainInfo newChain;
    // 沿用原编号，使后续事务更新同一条链记录。
    newChain.chainId = chainId;
    // 此处递增单链版本，整份路由版本由事务辅助函数处理。
    newChain.chainVersion = nextVersion(oldChain.chainVersion);
    // 保留首选顺序，供后续轮次继续尝试调整。
    newChain.preferredTargetOrder = oldChain.preferredTargetOrder;
    // 按推演后的顺序逐个写入链成员。
    for (const auto &ti : newTargets) {
      // 只保留协议中的目标编号与公开状态，本地状态不随链记录提交。
      newChain.targets.push_back(ti);
    }
    XLOGF(WARN, "append changed chain {}", serde::toJsonString(newChain));
    // 链更新器分批提交，全部成功后才一次发布内存变更，后批失败不会撤销已提交的前批。
    changedChains.push_back(std::move(newChain));
  }
}

// 新主任期的装载事务成功后，在尚未发布的副本上重建集群状态。
void MgmtdData::reset(UtcTime leaseStart,
                      flat::RoutingInfoVersion routingInfoVersion,
                      NodeMap allNodes,
                      ConfigMap allConfigs,
                      ChainTableMap allChainTables,
                      ChainMap allChains,
                      TargetMap allTargets,
                      UniversalTagsMap allUniversalTags,
                      CrEcMappingMap allCrEcMappings) {
  // 用事务确定的版本及节点、链表、链、目标和映射重建路由，并重新标记新链保护期。
  routingInfo.reset(routingInfoVersion,
                    std::move(allNodes),
                    std::move(allChainTables),
                    std::move(allChains),
                    std::move(allTargets),
                    std::move(allCrEcMappings));

  // 接管按类型组织的完整配置历史，替换上一任期的版本表。
  configMap = std::move(allConfigs);
  // 以本机完成重建时的单调时间作为启动窗口和后台复查的基准。
  leaseStartTs = SteadyClock::now();
  // 保存本次装载对应的持久租约起点，后续写事务用它识别同节点的新任期。
  this->leaseStart = leaseStart;
  // 让会话查询从新快照读取本任期装载的共享标签。
  universalTagsMap = std::move(allUniversalTags);
}

// 计算面向客户端的启动期提示，与当前租约能否受理请求分别判断。
bool MgmtdData::bootstrapping(const MgmtdConfig &config) const {
  // 从本机重载时刻加上配置时长，到达截止时刻即结束启动期。
  return leaseStartTs + config.bootstrapping_length().asUs() > SteadyClock::now();
}
}  // namespace hf3fs::mgmtd
