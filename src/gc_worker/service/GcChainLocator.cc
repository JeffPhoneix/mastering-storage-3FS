#include "GcChainLocator.h"

#include <folly/hash/Hash.h>
#include <folly/logging/xlog.h>

#include "common/utils/UtcTime.h"
#include "fbs/mgmtd/ChainTable.h"

namespace hf3fs::gc_worker::server {
namespace {

/// Determine which node is the GC owner for a chain by hashing each UPTODATE
/// target's (targetId, nodeId) pair and picking the node with the highest hash.
/// This gives a deterministic, uniform assignment that all GC workers agree on.
/// Returns std::nullopt if no UPTODATE target exists.
// 在同一路由快照内选出回收负责节点，选择依据与服务链头顺序不同。
std::optional<flat::NodeId> getGcOwnerNode(const flat::ChainInfo &chainInfo, const flat::RoutingInfo &routingInfo) {
  // 空值表示尚未遇到位置明确且数据已追平的目标。
  std::optional<flat::NodeId> bestNode;
  // 保存已选目标的分值，首次选择允许哈希值为零。
  uint64_t bestHash = 0;

  // 逐个比较链成员，候选单位是目标与所在节点的组合。
  for (const auto &t : chainInfo.targets) {
    // 从目标详情取得位置和本地状态。
    auto targetInfo = routingInfo.getTarget(t.targetId);
    // 目标缺失或未绑定节点时无法参与归属计算。
    if (targetInfo == nullptr || !targetInfo->nodeId.has_value()) {
      // 跳过位置不完整的成员，继续寻找其他副本。
      continue;
    }
    // 这里检查本地数据状态，公开服务状态另用于访问时间合并。
    if (targetInfo->localState != flat::LocalTargetState::UPTODATE) {
      // 尚未追平的目标不承担本轮回收。
      continue;
    }
    // 目标号和节点号共同参与打分，迁到另一节点后需重新计算。
    auto h = folly::hash::hash_combine(uint32_t(t.targetId), uint32_t(targetInfo->nodeId.value()));
    // 仅更高分替换已有选择，同分时保留遍历中较早的成员。
    if (!bestNode.has_value() || h > bestHash) {
      // 保存新最高分供后续候选比较。
      bestHash = h;
      // 记录获选的存储节点，调用者据此判定是否同机。
      bestNode = targetInfo->nodeId.value();
    }
  }
  // 无合格副本时返回空值，发现和复查路径都会放弃该链。
  return bestNode;
}

}  // namespace

// 从路由全集生成回收范围，使没有现行表配置的链仍可被扫描。
robin_hood::unordered_set<flat::ChainId> GcChainLocator::buildGcChainSet(const flat::RoutingInfo &routingInfo) const {
  // 用集合消除重复引用，并支持按映射剔除纠删码链。
  robin_hood::unordered_set<flat::ChainId> gcChains;
  // 先遍历路由中实际存在的全部链。
  for (const auto &[chainId, _] : routingInfo.chains) {
    // 暂时保留该链，不要求能反查到链表。
    gcChains.insert(chainId);
  }
  // 逐条检查复制链表到纠删码链表的映射。
  for (const auto &[_, mapping] : routingInfo.crEcMappings) {
    // 版本为零时取最新链表，非零版本缺失时不会回退到其他版本。
    auto *ecTable = routingInfo.getChainTable(mapping.ecChainTableId, mapping.ecChainTableVersion);
    // 只有能解析出的纠删码链表才参与排除。
    if (ecTable != nullptr) {
      // 遍历该版本登记的全部纠删码链。
      for (auto chainId : ecTable->chains) {
        // 从候选中删除该链，重复出现也不会重复计数。
        gcChains.erase(chainId);
      }
    }
  }
  // 返回剩余链供归属筛选和磁盘目标过滤共用。
  return gcChains;
}

// 将各版本链表的成员关系反转为每条链一个链表编号。
robin_hood::unordered_map<flat::ChainId, flat::ChainTableId> GcChainLocator::buildChainToTableMap(
    const flat::RoutingInfo &routingInfo) const {
  // 同一条链只能保留一次赋值，后续覆盖决定表名和配额分组。
  robin_hood::unordered_map<flat::ChainId, flat::ChainTableId> result;
  // 先纳入路由中的所有链表，包括本轮没有配置表名的链表。
  for (const auto &[tableId, versions] : routingInfo.chainTables) {
    // 历史版本中的成员也能获得链表归属。
    for (const auto &[_, table] : versions) {
      // 展开当前版本里的每条链。
      for (auto chainId : table.chains) {
        // 发生重叠时先以本次遍历的链表覆盖先前记录。
        result[chainId] = tableId;
      }
    }
  }
  // Keep the existing assignment for configured tables when chain tables overlap.
  // 再处理配置中实际引用的复制链表，使其优先于第一遍结果。
  for (const auto &[tableId, _] : chainTableToTables_) {
    // 省略版本号时路由返回该链表的最新版本。
    auto *chainTable = routingInfo.getChainTable(tableId);
    // 配置引用的链表可能尚未出现在当前路由中。
    if (chainTable == nullptr) {
      // 查不到时保留第一遍得到的归属。
      continue;
    }
    // 仅用最新版本包含的链覆盖历史结果。
    for (auto chainId : chainTable->chains) {
      // 多个配置链表重叠时以本循环最后一次写入为准。
      result[chainId] = tableId;
    }
  }
  // 扫描器按此索引选择物理表，定位器也用它查容量比例。
  return result;
}

// 找出可以代表当前主机参与归属判断和空间查询的存储节点。
std::vector<flat::NodeId> GcChainLocator::getLocalStorageNodeIds(const flat::RoutingInfo &routingInfo) const {
  std::vector<flat::NodeId> result;
  // 一个主机名可能对应多个节点，需检查整份节点表。
  for (const auto &[nodeId, nodeInfo] : routingInfo.nodes) {
    // 同时要求存储角色、同机和心跳连通，排除回收进程本身。
    if (nodeInfo.type == flat::NodeType::STORAGE && nodeInfo.app.hostname == hostname_ &&
        nodeInfo.status == flat::NodeStatus::HEARTBEAT_CONNECTED) {
      // 保存节点编号供集合查找和定向请求使用。
      result.push_back(nodeId);
    }
  }
  // 没有符合条件的节点时返回空列表。
  return result;
}

// 在本轮路由中筛选本机负责回收的链，尚未检查磁盘是否可查询。
std::vector<flat::ChainId> GcChainLocator::getLocalHeadChains(const flat::RoutingInfo &routingInfo) const {
  std::vector<flat::ChainId> result;

  // Include unconfigured and historical CR chains so unknown tables remain discoverable.
  // 从所有可回收链开始，避免遗漏未知物理表。
  auto gcChains = buildGcChainSet(routingInfo);
  // 剔除纠删码链后若无候选，无需再匹配本机节点。
  if (gcChains.empty()) {
    XLOGF(INFO, "GcChainLocator: no CR chains found in routing info");
    // 返回空的归属列表。
    return result;
  }

  // Collect all storage node IDs on the same hostname as this GC worker.
  // 用节点集合判断每条链的获选节点是否属于本机。
  robin_hood::unordered_set<flat::NodeId> localNodeIds;
  // 复用空间查询所用的同机在线节点条件。
  for (auto nodeId : getLocalStorageNodeIds(routingInfo)) {
    // 将所有匹配节点纳入，避免仅考虑其中一个存储进程。
    localNodeIds.insert(nodeId);
  }

  // 缺少同机在线节点时本轮无法认领任何链。
  if (localNodeIds.empty()) {
    XLOGF(WARN, "GcChainLocator: no local storage nodes found on hostname {}", hostname_);
    // 留给后续路由更新后的扫描重新发现。
    return result;
  }

  // Iterate routed CR chains whose GC owner is a local node.
  // The GC owner is determined by hashing each UPTODATE target's (targetId, nodeId)
  // and picking the node with the highest hash, giving a uniform and deterministic
  // assignment across all GC workers.
  // 对每条候选链独立计算归属。
  for (auto chainId : gcChains) {
    // 查询链详情以获得参与选择的目标列表。
    auto chainInfo = routingInfo.getChain(chainId);
    // 路由缺项或没有副本时无法确定负责人。
    if (chainInfo == nullptr || chainInfo->targets.empty()) {
      // 单链不可用不阻止其他链参与本轮扫描。
      continue;
    }

    // 先在全链选出负责人，再判断是否属于本机。
    auto ownerNode = getGcOwnerNode(*chainInfo, routingInfo);
    // 获选节点不在同机在线集合时直接跳过，不改选得分次高的本机副本。
    if (ownerNode.has_value() && localNodeIds.count(ownerNode.value()) > 0) {
      // 将链号加入本轮归属结果，后续还要与磁盘条目匹配。
      result.push_back(chainId);
    }
  }

  // 扫描器将这些链号转为集合，用于给磁盘摘要标记本机归属。
  return result;
}

// 基准列举和未知表残留清理在每页请求前复查归属，副本合并和条件删除不做此项复查。
bool GcChainLocator::isGcOwnerLocal(flat::ChainId chainId) const {
  // 读取管理客户端当前缓存，不主动发起路由刷新请求。
  auto ri = mgmtdClient_->getRoutingInfo()->raw();
  // 缓存中没有原始路由就无法验证归属。
  if (!ri) {
    // 让调用方停止依赖该归属的扫描。
    return false;
  }
  // 从新快照重新定位正在处理的链。
  auto chainInfo = ri->getChain(chainId);
  // 链被移除或成员已清空时旧选择失效。
  if (chainInfo == nullptr || chainInfo->targets.empty()) {
    // 不再沿用上一页看到的负责人。
    return false;
  }
  // 根据当前成员位置和本地状态重新选举。
  auto ownerNode = getGcOwnerNode(*chainInfo, *ri);
  // 全部目标都不满足条件时没有可确认的负责人。
  if (!ownerNode.has_value()) {
    // 通知分页路径放弃继续扫描。
    return false;
  }
  // 用获选节点查当前主机名。
  auto nodeInfo = ri->getNode(ownerNode.value());
  // 缺少节点详情时不能仅凭目标编号推断同机。
  if (nodeInfo == nullptr) {
    // 将缺失节点视为归属校验失败。
    return false;
  }
  // 复查只比较主机名，没有重复初选时的角色和心跳筛选。
  return nodeInfo->app.hostname == hostname_;
}

// 将本轮路由和各节点空间响应合成磁盘快照及链级容量上限。
CoTask<std::vector<gc_worker::GcDiskStatus>> GcChainLocator::computeCapacityLimits(
    const flat::RoutingInfo &routingInfo,
    storage::client::StorageClient &storageClient,
    const robin_hood::unordered_set<flat::ChainId> &localHeadChainSet,
    const robin_hood::unordered_map<flat::ChainId, flat::ChainTableId> &chainToTable,
    const std::map<std::string, double> &chainTableCapacityRatio,
    uint64_t diskCapacityOverride) const {
  // 仅为成功响应中的磁盘生成记录。
  std::vector<gc_worker::GcDiskStatus> diskStatuses;
  // Per-target capacity limit, used internally to compute per-chain limits.
  // 目标配额跨磁盘累积，链摘要会查找截至当前已算出的配额。
  robin_hood::unordered_map<flat::TargetId, uint64_t> targetCapacity;

  // Build EC target set and per-CR-chain EC scaling info from crEcMappings.
  // Capacity formula: disk_capacity / num_cr_targets_on_disk * k * R / (k + m)
  // where k = dataFragments, m = parityFragments, R = numReplicas (mode of target counts).
  // 同一复制链表的链共享一组纠删码容量折算参数。
  struct EcScalingInfo {
    // 数据分片数决定编码后有效数据占比的分子。
    uint32_t k = 0;  // dataFragments
    // 校验分片与数据分片之和构成编码总片数。
    uint32_t m = 0;  // parityFragments
    // 用表内最常见的链成员数估算副本数，零表示无法折算。
    uint32_t r = 0;  // numReplicas (mode of target counts in the CR chain table)
  };
  // 纠删码目标只累计用量，不参与复制目标的磁盘分摊。
  robin_hood::unordered_set<flat::TargetId> ecTargetIds;
  // 按复制链编号查找编码参数，未映射的链沿用原始份额。
  robin_hood::unordered_map<flat::ChainId, EcScalingInfo> crChainEcScaling;
  // 同一次遍历分别收集映射两端的目标和折算信息。
  for (const auto &[_, mapping] : routingInfo.crEcMappings) {
    // Collect EC targets.
    // 按映射指定版本定位纠删码侧链表。
    auto ecChainTable = routingInfo.getChainTable(mapping.ecChainTableId, mapping.ecChainTableVersion);
    // 缺少纠删码侧表时仍可继续处理复制侧参数。
    if (ecChainTable != nullptr) {
      // 逐链收集纠删码目标，供后续逐盘识别。
      for (auto chainId : ecChainTable->chains) {
        // 通过链详情展开实际目标。
        auto chainInfo = routingInfo.getChain(chainId);
        // 映射中的成员可能不在当前链路由里。
        if (chainInfo == nullptr) {
          // 忽略缺失的链，保留其他链的目标。
          continue;
        }
        // 纳入该链所有成员，不按服务状态过滤。
        for (const auto &t : chainInfo->targets) {
          // 按目标编号去重，便于与空间响应相交。
          ecTargetIds.insert(t.targetId);
        }
      }
    }
    // Map CR chains to their EC scaling info (encoding args + replica count).
    // 独立查询映射指定的复制链表版本。
    auto crChainTable = routingInfo.getChainTable(mapping.crChainTableId, mapping.crChainTableVersion);
    // 只有找到复制链表才能确定折算参数适用于哪些链。
    if (crChainTable != nullptr) {
      // Compute mode (most frequent value) of target counts across all CR chains in this table.
      // 键为链的目标总数，值为具有该目标数的链数。
      robin_hood::unordered_map<uint32_t, uint32_t> targetCountFreq;
      // 遍历表内各链，为副本数估计收集样本。
      for (auto chainId : crChainTable->chains) {
        // 使用当前路由中的链成员列表。
        auto chainInfo = routingInfo.getChain(chainId);
        // 缺失的链不作为零副本样本。
        if (chainInfo != nullptr) {
          // 统计所有成员，包括当前没有对外服务的目标。
          targetCountFreq[static_cast<uint32_t>(chainInfo->targets.size())]++;
        }
      }
      // 未取得样本时保持零值，折算函数会回退到基础容量。
      uint32_t modeTargetCount = 0;
      // 记录当前最高出现次数，供比较其他副本数。
      uint32_t maxFreq = 0;
      // 从频次表选择出现次数最多的目标数。
      for (const auto &[count, freq] : targetCountFreq) {
        // 同频时保留哈希表遍历最先遇到的目标数。
        if (freq > maxFreq) {
          // 记住当前最高频次。
          maxFreq = freq;
          // 将对应的成员数用作整张表的副本数。
          modeTargetCount = count;
        }
      }

      // 组装需要复制到各条链的折算参数。
      EcScalingInfo info;
      // 从映射读取编码的数据片数。
      info.k = mapping.encodingArgs.dataFragments;
      // 从同一编码配置读取校验片数。
      info.m = mapping.encodingArgs.parityFragments;
      // 采用表级众数，单条链的成员波动不直接决定其倍率。
      info.r = modeTargetCount;
      // 将参数分发给该版本列出的每条复制链。
      for (auto chainId : crChainTable->chains) {
        // 同链再次出现时后一次映射覆盖已有参数。
        crChainEcScaling[chainId] = info;
      }
    }
  }

  // Build the set of GC-managed chain IDs for filtering targets on each disk.
  // 与归属发现使用同一排除规则，但这里还要计算非本机负责链的份额。
  auto gcChains = buildGcChainSet(routingInfo);
  // Collect target IDs belonging to GC-managed chains for disk filtering.
  // 预先建立回收范围内的目标集合，供空间响应逐项匹配。
  robin_hood::unordered_set<flat::TargetId> gcTargetIds;
  // 遍历所有候选链，包括无表配置的历史链。
  for (auto chainId : gcChains) {
    // 读取候选链包含的目标列表。
    auto chainInfo = routingInfo.getChain(chainId);
    // 仅展开仍有详情的链。
    if (chainInfo != nullptr) {
      // 各副本都可能占用本地磁盘份额。
      for (const auto &t : chainInfo->targets) {
        // 以目标号为键避免重复登记。
        gcTargetIds.insert(t.targetId);
      }
    }
  }

  // Convert string-keyed ratio map to uint32_t-keyed for fast lookup (once, outside loop).
  // 将配置中的文本编号转换为与链表底层编号一致的键。
  robin_hood::unordered_map<uint32_t, double> ratioMap;
  // 每个比例单独解析，错误不会丢弃其他已解析项。
  for (const auto &[key, ratio] : chainTableCapacityRatio) {
    try {
      // 按转换后的编号存比例，多个文本键可能映射到同一编号。
      ratioMap[static_cast<uint32_t>(std::stoul(key))] = ratio;
    // 数字转换抛出异常时只告警并跳过该项。
    } catch (const std::exception &) {
      XLOGF(WARN, "GcChainLocator: invalid chain_table_capacity_ratio key '{}', skipping", key);
    }
  }

  // Helper lambda: apply EC scaling to a base per-target capacity.
  // 按目标所属复制链把基础字节份额换算为有效容量。
  auto applyEcScaling = [&](uint64_t baseCapacity, flat::TargetId anyTargetId) -> uint64_t {
    // 从目标路由反查链号。
    auto targetInfo = routingInfo.getTarget(anyTargetId);
    // 查不到目标时无法套用链级参数。
    if (targetInfo != nullptr) {
      // 在复制侧索引中查找此链的编码方案。
      auto it = crChainEcScaling.find(targetInfo->chainId);
      // 未建立纠删码映射的链不调整配额。
      if (it != crChainEcScaling.end()) {
        // 取有效数据片数作为比例分子。
        auto k = it->second.k;
        // 取冗余片数计算总编码开销。
        auto m = it->second.m;
        // 取估计的复制倍数参与换算。
        auto r = it->second.r;
        // 缺少数据片、有效分母或副本数时跳过缩放。
        if (k > 0 && k + m > 0 && r > 0) {
          // 按数据片占比和副本数折算，整数除法舍去不足一字节的余量。
          return baseCapacity * k * r / (k + m);
        }
      }
    }
    // 所有无法折算的情况都保留基础字节份额。
    return baseCapacity;
  };

  // 在发出空间请求前统一取时，所有磁盘共享该快照时间。
  auto now = UtcClock::now();
  // 仅查询同机且心跳连通的存储节点。
  auto localNodeIds = getLocalStorageNodeIds(routingInfo);
  // 按节点依次等待空间响应，盘号在各节点内独立编号。
  for (auto nodeId : localNodeIds) {
    // 由存储客户端按节点号解析地址，等待空间信息或路由和通信错误。
    auto spaceResult = co_await storageClient.querySpaceInfo(nodeId);
    // 失败节点不生成盘条目，仅在这些盘上出现的链即使归本机也不会派发。
    if (spaceResult.hasError()) {
      XLOGF(WARN, "GcChainLocator: failed to querySpaceInfo for node {}: {}", nodeId, spaceResult.error());
      // 跳过失败节点，继续查询其余本地节点。
      continue;
    }
    // 每个节点从零开始按响应数组位置编号。
    uint32_t diskIndex = 0;
    // 每个空间条目独立计算磁盘用量和目标分摊。
    for (const auto &spaceInfo : spaceResult.value().spaceInfos) {
      // 新建盘记录，避免沿用前一块盘的计数。
      gc_worker::GcDiskStatus ds;
      // 保存存储节点号供状态请求过滤。
      ds.nodeId = nodeId;
      // 同节点内用响应下标区分磁盘。
      ds.diskIndex = diskIndex;
      // 保留存储端上报路径用于定位磁盘。
      ds.diskPath = spaceInfo.path;
      // 展示值始终采用物理总字节数，容量覆盖只影响预算。
      ds.diskCapacity = spaceInfo.capacity;
      // 空闲字节单独展示，不作为分配基数。
      ds.diskFree = spaceInfo.free;
      // 用本轮统一时间标记更新，而非逐盘收到响应的时刻。
      ds.lastUpdateTime = now;

      // Compute EC used size for observability.
      // 遍历当前盘上报的目标，单独统计纠删码占用。
      for (auto targetId : spaceInfo.targetIds) {
        // 仅汇总映射中已识别的纠删码目标。
        if (ecTargetIds.count(targetId) > 0) {
          // 用本轮路由取得目标用量，空间响应提供的是目标列表。
          auto targetInfo = routingInfo.getTarget(targetId);
          // 缺少详情的目标不计入汇总。
          if (targetInfo != nullptr) {
            // 累加已用字节供查询展示，不从后续分配基数中扣除。
            ds.ecTargetUsedSize += targetInfo->usedSize;
          }
        }
      }

      // Collect GC-managed CR targets on this disk and their chain IDs.
      // 链按编号去重，同盘多个目标可以对应同一链。
      robin_hood::unordered_set<flat::ChainId> crChainIds;
      // 容量按目标分配，因此另外保留逐目标列表。
      std::vector<flat::TargetId> crTargetsOnDisk;
      // 再遍历本盘目标，筛选实际参与回收预算的成员。
      for (auto targetId : spaceInfo.targetIds) {
        // 要求目标在回收范围内并显式排除纠删码目标。
        if (gcTargetIds.count(targetId) > 0 && ecTargetIds.count(targetId) == 0) {
          // 先保留候选目标，分组时再检查能否查到位置详情。
          crTargetsOnDisk.push_back(targetId);
          // 查询目标所属链以建立磁盘摘要。
          auto targetInfo = routingInfo.getTarget(targetId);
          // 只有能反查链号的目标才贡献链条目。
          if (targetInfo != nullptr) {
            // 同一链在本盘只生成一个摘要。
            crChainIds.insert(targetInfo->chainId);
          }
        }
      }

      // 无复制目标的磁盘仍会发布状态，只跳过配额分配。
      if (!crTargetsOnDisk.empty()) {
        // Group CR targets by chain table ID.
        // 按配置了比例的链表编号分别收集本盘目标。
        robin_hood::unordered_map<uint32_t, std::vector<flat::TargetId>> tableTargets;
        // 没有指定比例的目标共用一个剩余容量池。
        std::vector<flat::TargetId> unlistedTargets;
        // 逐目标确定应使用固定份额还是剩余份额。
        for (auto targetId : crTargetsOnDisk) {
          // 从目标详情取得查反向索引所需的链号。
          auto targetInfo = routingInfo.getTarget(targetId);
          // 路由缺少目标时连所属链也无法确定。
          if (targetInfo == nullptr) {
            // 不将该目标计入任一分摊分母。
            continue;
          }
          // 查找历史成员关系和配置覆盖合成的链表编号。
          auto ctIt = chainToTable.find(targetInfo->chainId);
          // 未挂到链表的链仍然参与回收。
          if (ctIt == chainToTable.end()) {
            // 将无链表目标计入剩余份额。
            unlistedTargets.push_back(targetId);
            // 已完成归类，无需访问缺失的链表编号。
            continue;
          }
          // 将强类型链表编号转为比例索引的整数键。
          uint32_t ctIdRaw = ctIt->second.toUnderType();
          // 即使配置比例为零，存在该键也视为显式分配。
          if (ratioMap.count(ctIdRaw) > 0) {
            // 该组仅在本盘同链表的目标之间均分。
            tableTargets[ctIdRaw].push_back(targetId);
          } else {
            // 已知链表但未指定比例时也归入公共剩余池。
            unlistedTargets.push_back(targetId);
          }
        }

        // Compute remaining ratio for unlisted chain tables.
        // 累加全部可解析的配置份额。
        double listedRatioSum = 0.0;
        // 即使某链表在当前盘没有目标，其比例仍会被预留。
        for (const auto &[ctIdRaw, ratio] : ratioMap) {
          // 该总和只决定未列出目标的剩余比例。
          listedRatioSum += ratio;
        }
        // 总和超过一时剩余份额归零，显式比例不会在这里归一化。
        double unlistedRatio = std::max(0.0, 1.0 - listedRatioSum);

        // 默认按上报总容量计算，不随当前空闲空间变化。
        uint64_t diskCapacity = spaceInfo.capacity;
        // 覆盖值过大时触发限频诊断，若继续执行则保留物理容量。
        if (diskCapacityOverride > spaceInfo.capacity) {
          XLOGF_EVERY_MS(DFATAL,
                         1000,
                         "GcChainLocator: disk capacity override {} exceeds capacity {} for node {} disk {} ({})",
                         diskCapacityOverride,
                         spaceInfo.capacity,
                         nodeId,
                         diskIndex,
                         spaceInfo.path);
        // 仅在覆盖值非零且未超过物理容量时采用。
        } else if (diskCapacityOverride > 0) {
          // 此后各组以覆盖字节数为计算基数。
          diskCapacity = diskCapacityOverride;
        }

        // Assign capacity to listed chain tables.
        // 为每个显式分组单独计算其目标份额。
        for (auto &[ctIdRaw, targets] : tableTargets) {
          // 分组阶段已确认该比例存在。
          double ratio = ratioMap.at(ctIdRaw);
          // 先取整得到链表在本盘的总字节预算。
          uint64_t tableCapacity = static_cast<uint64_t>(diskCapacity * ratio);
          // 再按本盘该组目标数均分，余数不再分配。
          uint64_t perTargetCapacity = tableCapacity / targets.size();
          // 同组各目标起始份额相同，所属链的编码倍率可能不同。
          for (auto targetId : targets) {
            // 按目标保存折算后的字节上限，供链摘要查找。
            targetCapacity[targetId] = applyEcScaling(perTargetCapacity, targetId);
          }
        }

        // Assign remaining capacity to unlisted chain tables.
        // 剩余池非空才有分摊对象，也避免除以零。
        if (!unlistedTargets.empty()) {
          // 从同一容量基数取出未预留的字节数。
          uint64_t remainingCapacity = static_cast<uint64_t>(diskCapacity * unlistedRatio);
          // 跨链表按目标总数均分，没有先按链表平均。
          uint64_t perTargetCapacity = remainingCapacity / unlistedTargets.size();
          // 逐个检查剩余池目标所属链的编码参数。
          for (auto targetId : unlistedTargets) {
            // 与显式组采用相同折算，未映射目标保留均分结果。
            targetCapacity[targetId] = applyEcScaling(perTargetCapacity, targetId);
          }
        }
      }

      // Build skeleton GcChainSummary entries with capacity limits.
      // 磁盘总链数取去重后的复制链数。
      ds.totalChains = static_cast<uint32_t>(crChainIds.size());
      // 为每条链填写路由和配额字段，运行状态留给查询时合并。
      for (auto chainId : crChainIds) {
        // 从默认摘要开始，未查到配额时保持默认上限。
        gc_worker::GcChainSummary summary;
        // 链号也是后续关联实时状态和调度去重的键。
        summary.chainId = chainId;
        // 标志表示本机负责该链回收，不要求当前盘承载服务链头。
        summary.isLocalHead = localHeadChainSet.count(chainId) > 0;
        // 此处按归属计数，尚未经过扫描器的跨盘去重和在途检查。
        if (summary.isLocalHead) {
          // 每盘独立计数，同链可能出现在多个磁盘上。
          ds.localHeadChains++;
        }
        // Look up per-chain capacity from the first matching target.
        // 按链成员顺序寻找首个已算出配额的目标。
        auto chainInfo = routingInfo.getChain(chainId);
        // 未找到链详情时仍保留已填好的身份字段。
        if (chainInfo != nullptr) {
          // 遍历顺序来自路由，查找范围包含之前处理过的盘。
          for (const auto &t : chainInfo->targets) {
            // 查当前累计索引，尚未计算的目标不会命中。
            auto capIt = targetCapacity.find(t.targetId);
            // 零字节配额也是有效命中。
            if (capIt != targetCapacity.end()) {
              // 摘要采用首个命中值，扫描器再取同链首个本机负责的盘条目作为任务预算。
              summary.capacityLimit = capIt->second;
              // 首次命中就结束，不再比较其他目标。
              break;
            }
          }
        }
        // 将链摘要移入本盘响应数组。
        ds.chains.push_back(std::move(summary));
      }
      // 按链号排序，消除集合遍历顺序对盘内展示的影响。
      std::sort(ds.chains.begin(), ds.chains.end(), [](const auto &a, const auto &b) { return a.chainId < b.chainId; });

      // 没有可调度链的盘也进入查询快照。
      diskStatuses.push_back(std::move(ds));
      // 下一项使用同一节点内的下一个磁盘下标。
      ++diskIndex;
    }
  }

  // 返回成功节点的磁盘列表，扫描器据此发布状态并交错派发链任务。
  co_return diskStatuses;
}

// 为首目标检查和副本访问统计合并提取有序的服务目标。
std::vector<flat::TargetId> GcChainLocator::getServingTargetIds(flat::ChainId chainId) const {
  // 读取调用时的缓存快照，成员可能与初选时不同。
  auto ri = mgmtdClient_->getRoutingInfo()->raw();
  // 缺少原始路由就无法确定可服务副本。
  if (!ri) {
    // 返回空列表，调用方没有可遍历的额外副本。
    return {};
  }
  // 以本次处理的链号查成员。
  auto chainInfo = ri->getChain(chainId);
  // 链已离开路由时不再沿用旧目标。
  if (!chainInfo) {
    // 用空列表表示此次未找到服务目标。
    return {};
  }
  std::vector<flat::TargetId> result;
  // 依照路由顺序筛选，保留首个服务目标的位置语义。
  for (const auto &t : chainInfo->targets) {
    // 只接受正在服务的公开状态，排除退役和同步中的成员。
    if (t.publicState == flat::PublicTargetState::SERVING) {
      // 后续合并从结果下标一开始读取其他副本。
      result.push_back(t.targetId);
    }
  }
  // 合并阶段将空列表视为失败，只有一个服务目标时则直接报告成功。
  return result;
}

// 用缓存判断目标所在盘是否参与任一链的同步。
bool GcChainLocator::isTargetOnSyncingDisk(flat::TargetId targetId) const {
  // 未提供跟踪器时直接放行，不在此处全量遍历链。
  if (!syncingDiskTracker_) return false;

  // 固定一份集合，后台替换缓存不会使本次查找失效。
  auto cachedSet = syncingDiskTracker_->getSyncingDiskSet();
  // 首次刷新前没有可用集合，此时不跳过列举。
  if (!cachedSet) return false;

  // 目标位置取自当前客户端缓存，可能比磁盘集合的版本更新。
  auto ri = mgmtdClient_->getRoutingInfo()->raw();
  // 无路由时无法确认同盘关系。
  if (!ri) return false;

  // 由目标号读取节点和节点内磁盘序号。
  const auto *targetInfo = ri->getTarget(targetId);
  // 位置字段缺失时返回假，已赋值的零号盘仍可查询。
  if (!targetInfo || !targetInfo->nodeId || !targetInfo->diskIndex) return false;

  // 按刷新端相同的高低位布局拼接磁盘键。
  auto key = (static_cast<uint64_t>(targetInfo->nodeId->toUnderType()) << 32) | *targetInfo->diskIndex;
  // 只要同盘任一链涉及同步就命中，不要求查询目标自身正在同步。
  return cachedSet->count(key) > 0;
}

}  // namespace hf3fs::gc_worker::server
