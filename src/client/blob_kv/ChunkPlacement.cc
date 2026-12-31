#include "client/blob_kv/ChunkPlacement.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cmath>
#include <folly/Random.h>
#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/logging/xlog.h>
#include <utility>

#include "fbs/mgmtd/NodeInfo.h"

namespace hf3fs::blob_kv {
namespace {

// 周期刷新额外错开的时间最多五分钟，避免多个客户端长期同步查询。
constexpr Duration kMaxSteadyRefreshJitter = 5_min;

// 在给定上限内抽取延迟，供整轮刷新和轮内首个查询共用。
Duration randomJitter(Duration maxJitter) {
  // 随机数以整数微秒为单位，不足一微秒的部分舍去。
  const int64_t maxJitterUs = maxJitter.asUs().count();
  // 非正上限不能作为随机数范围。
  if (maxJitterUs <= 0) {
    // 不引入额外等待，采样窗口为零时可直接查询。
    return Duration::zero();
  }
  // 在零到上限之前等概率取微秒数，再转回调度使用的时长。
  return Duration(std::chrono::microseconds(folly::Random::rand64(static_cast<uint64_t>(maxJitterUs))));
}

// Resolves only `crChainTableId`'s CR->EC group mapping from `routing` (same indexing rule as BalancedChainAllocator),
// avoiding building vectors for unrelated tables or crashing on unrelated mappings.
// 只解析目标 CR 表的关联关系，供筛选节点和聚合压力两处复用。
struct ResolvedEcGroups {
  // 借用本轮路由中的 EC 链序列，空指针表示本轮只看 CR 副本。
  const std::vector<flat::ChainId> *ecChains = nullptr;
  // 每个 EC 组需要访问的数据分片链与校验分片链总数。
  uint32_t ecGroupSize = 0;
  // 按 CR 链 ID 找到对应组在 EC 表中的起始偏移，访问时再回绕。
  folly::F14FastMap<flat::ChainId, size_t> ecChainStartByCrChain;

  // 依据映射指定的两张版本化链表建立索引，不能按传入链子集重新分组。
  static ResolvedEcGroups fromRouting(const flat::RoutingInfo &routing, flat::ChainTableId crChainTableId) {
    // 先保留无关联组的默认结果，映射缺失或无效时仍能采样 CR。
    ResolvedEcGroups resolved;
    // 指向路由内首个匹配项，查找期间不复制映射内容。
    const flat::CrEcMappingInfo *ecMapping = nullptr;
    // 逐项检查映射声明的 CR 表号，映射自身的 ID 不能代替表号。
    for (const auto &[mappingId, candidate] : routing.crEcMappings) {
      // 只接受当前块存储所用 CR 表的映射。
      if (candidate.crChainTableId == crChainTableId) {
        // 保留该项，以便读取两侧的版本和分组宽度。
        ecMapping = &candidate;
        // 命中后结束查找，不合并其他映射。
        break;
      }
    }
    // 没有对应关系时无需查询额外的 EC 节点。
    if (ecMapping == nullptr) {
      // 返回空索引，后续遍历关联链会直接跳过。
      return resolved;
    }
    // 组宽由编码参数中的数据片数与校验片数相加得到。
    const uint32_t ecGroupSize = ecMapping->getEcGroupSize();
    // 先定位映射所依据的 CR 链顺序。
    const flat::ChainTable *crTable =
        // getChainTable 会把零版本解析为最新表，此处直接跳过，避免按新顺序划分旧组。
        ecMapping->crChainTableVersion != flat::ChainTableVersion(0)
            // 按映射记录的表号和版本取得完整 CR 表。
            ? routing.getChainTable(ecMapping->crChainTableId, ecMapping->crChainTableVersion)
            : nullptr;
    // 再定位用于展开分片链的 EC 表。
    const flat::ChainTable *ecTable =
        // EC 侧同样拒绝随最新版本变化的链序列。
        ecMapping->ecChainTableVersion != flat::ChainTableVersion(0)
            // 取出指定版本，缺失时交给下方统一降级。
            ? routing.getChainTable(ecMapping->ecChainTableId, ecMapping->ecChainTableVersion)
            : nullptr;
    // 任一表缺失、组宽为零或 EC 链不足一组时，都无法按该关系展开。
    if (crTable == nullptr || ecTable == nullptr || ecMapping->crGroupSize == 0 || ecGroupSize == 0 ||
        ecTable->chains.size() < ecGroupSize) {
      XLOGF(WARN,
            "BlobKV placement: invalid EC mapping {} for CR table {} (cr {}@{} found={}, ec {}@{} found={}, "
            "crGroupSize={}, ecGroupSize={}), judging chains by replicas only",
            ecMapping->crEcMappingId,
            crChainTableId,
            ecMapping->crChainTableId,
            ecMapping->crChainTableVersion,
            crTable != nullptr,
            ecMapping->ecChainTableId,
            ecMapping->ecChainTableVersion,
            ecTable != nullptr,
            ecMapping->crGroupSize,
            ecGroupSize);
      // 保留 CR 采样能力，不让无效映射阻断整轮刷新。
      return resolved;
    }

    // 保存路由内的链序列引用，调用方须在遍历期间持有该路由。
    resolved.ecChains = &ecTable->chains;
    // 记录每次遍历需要取出的连续链数。
    resolved.ecGroupSize = ecGroupSize;
    // 以整张 CR 表的规模预留反查空间。
    resolved.ecChainStartByCrChain.reserve(crTable->chains.size());
    // 按映射版本中的原始位置遍历，后续可用链 ID 查询任意子集。
    for (size_t crChainIdx = 0; crChainIdx < crTable->chains.size(); ++crChainIdx) {
      // 相邻的 crGroupSize 条 CR 链共享一个组号。
      const size_t groupIdx = crChainIdx / ecMapping->crGroupSize;
      // 将组号换算成 EC 侧的首链偏移，允许偏移超过表长。
      resolved.ecChainStartByCrChain.emplace(crTable->chains[crChainIdx], groupIdx * ecGroupSize);
    }
    // 交回按链 ID 查询的索引，实际访问时才展开各组。
    return resolved;
  }

  // 同一遍历规则既可收集节点，也可把 EC 使用率并入 CR 结果。
  template <typename Fn>
  void forEachEcChain(flat::ChainId crChainId, Fn &&fn) const {
    // 未解析出有效链表或组宽时不调用回调。
    if (ecChains == nullptr || ecGroupSize == 0) {
      // 调用方已处理 CR 本身，无需额外补入占位链。
      return;
    }
    // 按链 ID 查组，避免把写入版本的下标误作映射版本的下标。
    const auto startIt = ecChainStartByCrChain.find(crChainId);
    // 写入链可能不在映射采用的 CR 表版本中。
    if (startIt == ecChainStartByCrChain.end()) {
      // 仅跳过该链的 EC 部分，其他链仍可使用映射。
      return;
    }
    // 有效映射已保证表长至少为一个非空组。
    const size_t ecTableSize = ecChains->size();
    // 从组首依次覆盖数据片和校验片所在的链。
    for (uint32_t offset = 0; offset < ecGroupSize; ++offset) {
      // 偏移越过表尾时回到表首，将实际链 ID 交给回调。
      fn((*ecChains)[(startIt->second + offset) % ecTableSize]);
    }
  }
};

}  // namespace

// 从指定 CR 链及其关联 EC 组提取本轮需要查询的存储节点。
std::vector<storage::NodeId> relevantStorageNodes(const flat::RoutingInfo &routing,
                                                  flat::ChainTableId crChainTableId,
                                                  std::span<const flat::ChainId> chainIds) {
  // 先按本轮路由确定需要扩展的 EC 范围。
  const ResolvedEcGroups ecGroups = ResolvedEcGroups::fromRouting(routing, crChainTableId);
  // 多条 CR 链可能共享一个 EC 组，记录已展开的链以免重复查目标。
  folly::F14FastSet<flat::ChainId> visitedChainIds;
  // 以输入链数预留空间，关联链仍可继续加入。
  visitedChainIds.reserve(chainIds.size());
  // 多个目标可共用节点，空间查询按节点合并。
  folly::F14FastSet<flat::NodeId> relevantNodeIds;

  // 对一条链逐个解析目标的宿主节点。
  auto collectChainNodes = [&](flat::ChainId chainId) {
    // 插入失败说明同一路由中的这条链已经检查过。
    if (!visitedChainIds.insert(chainId).second) {
      // 略过重复链的全部目标查找。
      return;
    }
    // 在本轮路由快照中按链 ID 找到副本列表。
    const flat::ChainInfo *chainInfo = routing.getChain(chainId);
    // 路由中已找不到该链时无法推断其宿主。
    if (chainInfo == nullptr) {
      // 结束当前链的收集，外层还会继续检查关联组。
      return;
    }
    // 遍历链上所有目标，任一副本所在磁盘都可能成为瓶颈。
    for (const flat::ChainTargetInfo &target : chainInfo->targets) {
      // 链成员给出目标 ID，宿主节点须另查本轮路由中的目标详情。
      const flat::TargetInfo *targetInfo = routing.getTarget(target.targetId);
      // 目标仍存在且已绑定节点才有可供查询的地址归属。
      if (targetInfo != nullptr && targetInfo->nodeId.has_value()) {
        // 只收录一次节点 ID，稍后统一筛选类型与活跃状态。
        relevantNodeIds.insert(*targetInfo->nodeId);
      }
    }
  };

  // 依次覆盖固定写入链表中的每条 CR 链。
  for (const flat::ChainId crChainId : chainIds) {
    // 先把副本所在节点纳入采样范围。
    collectChainNodes(crChainId);
    // 再用同一去重集合纳入关联分片所在节点。
    ecGroups.forEachEcChain(crChainId, collectChainNodes);
  }

  // 输出只包含可以作为空间查询目标的节点。
  std::vector<storage::NodeId> activeStorageNodes;
  // 去重后的宿主数量是本轮请求数的上界。
  activeStorageNodes.reserve(relevantNodeIds.size());
  // 使用路由定义的活跃状态判定，避免对离线节点发请求。
  const auto isActiveNode = flat::selectActiveNode();
  // 逐个检查宿主，节点类型和状态以本次路由为准。
  for (const flat::NodeId nodeId : relevantNodeIds) {
    // 目标仍有节点号时，节点详情也可能已缺失。
    const flat::NodeInfo *nodeInfo = routing.getNode(nodeId);
    // 同时要求节点存在、类型为存储且满足活跃状态选择器。
    if (nodeInfo != nullptr && nodeInfo->type == flat::NodeType::STORAGE && isActiveNode(*nodeInfo)) {
      // 转为存储客户端查询接口使用的节点 ID。
      activeStorageNodes.push_back(storage::NodeId(nodeId));
    }
  }
  // 返回去重后的节点列表，刷新方随后打乱发起顺序。
  return activeStorageNodes;
}

// 把节点级磁盘报告折算为与固定写入链表逐项对齐的使用率。
ChainPressure buildChainPressure(const flat::RoutingInfo &routing,
                                 flat::ChainTableId crChainTableId,
                                 std::span<const flat::ChainId> chainIds,
                                 std::span<const storage::SpaceInfoRsp> reports,
                                 SteadyClock::time_point sampledAt) {
  // 使用筛选节点时的同一路由解释 EC 组，避免跨版本混算。
  const ResolvedEcGroups ecGroups = ResolvedEcGroups::fromRouting(routing, crChainTableId);
  // 先按实际链 ID 聚合各盘最高使用率，之后再合并关联组。
  folly::F14FastMap<flat::ChainId, double> maxUsageByChain;
  // 只遍历刷新方收集到的成功响应。
  for (const storage::SpaceInfoRsp &report : reports) {
    // 每份响应可能含多块磁盘，各盘分别提供容量和目标列表。
    for (const storage::SpaceInfo &disk : report.spaceInfos) {
      // 零容量无法计算比例，也不能作为有效覆盖样本。
      if (disk.capacity == 0) {
        // 跳过该盘，保留同一节点其他磁盘的贡献。
        continue;
      }
      // 服务端空闲量可包含引擎预留空间，最多按整盘容量计算。
      const uint64_t clampedFree = std::min(disk.free, disk.capacity);
      // 使用报告中的 free 而非 available，以浮点除法得到已用比例。
      const double diskUsage = 1.0 - static_cast<double>(clampedFree) / static_cast<double>(disk.capacity);
      // 非有限比例无法参与最大值比较和权重计算。
      if (!std::isfinite(diskUsage)) {
        // 此盘不为任何目标贡献样本。
        continue;
      }
      // 一块盘可承载多条链的目标，每条相关链都使用该盘的完整使用率。
      for (const flat::TargetId targetId : disk.targetIds) {
        // 以本轮路由确定报告中目标当前对应的链。
        const flat::TargetInfo *targetInfo = routing.getTarget(targetId);
        // 报告中的目标若不在该快照内就无法可靠归链。
        if (targetInfo == nullptr) {
          // 仅忽略这个目标，继续处理同盘其他目标。
          continue;
        }
        // 链首次出现时用当前盘的使用率建立记录。
        auto [it, inserted] = maxUsageByChain.emplace(targetInfo->chainId, diskUsage);
        // 多个副本已被采到时，只允许更满的盘抬高链压力。
        if (!inserted && diskUsage > it->second) {
          // 保留目前最紧张的副本，空闲副本不能抵消它。
          it->second = diskUsage;
        }
      }
    }
  }

  // 先在局部组装快照，覆盖判断通过前不会影响正在分配的批次。
  ChainPressure pressure;
  // 采用调用方给出的汇总时间，供后续判断整份样本是否过期。
  pressure.sampledAt = sampledAt;
  // 每个输入位置都需对应一个结果，包括未测到的链。
  pressure.usageByChain.reserve(chainIds.size());
  // 按写入链表顺序组织向量，使散列下标可以直接索引。
  for (const flat::ChainId crChainId : chainIds) {
    // 先查本链副本的统计，单独的 EC 报告不能证明 CR 已覆盖。
    const auto crIt = maxUsageByChain.find(crChainId);
    // 没有任何可归入该 CR 链的磁盘报告时走保守路径。
    if (crIt == maxUsageByChain.end()) {
      // 用满盘值占住原位置，避免后续链的下标左移。
      pressure.usageByChain.push_back(kUnmeasuredChainUsage);
      // 单独累计缺测数，实际满盘但有报告的链仍算已测。
      ++pressure.unmeasuredChains;
      // 缺少副本数据时不再用 EC 使用率替代。
      continue;
    }
    // 每条 CR 链只取自身副本的最大值作起点，同组其他 CR 链的使用率不参与比较。
    double groupFullestUsage = crIt->second;
    // 展开对应的 EC 分片链，逐条检查是否也有磁盘样本。
    ecGroups.forEachEcChain(crChainId, [&](flat::ChainId ecChainId) {
      // 只合入确实测到的 EC 链，缺失的 EC 样本不改变 CR 覆盖数。
      if (const auto ecUsageIt = maxUsageByChain.find(ecChainId); ecUsageIt != maxUsageByChain.end()) {
        // 更满的 EC 盘会抬高本链使用率，但若仍低于两道水位，候选权重就不变。
        groupFullestUsage = std::max(groupFullestUsage, ecUsageIt->second);
      }
    });
    // 追加最终压力，保持与输入位置一一对应。
    pressure.usageByChain.push_back(groupFullestUsage);
  }
  // 将压力向量、缺测数和时间一起交给刷新方判断能否发布。
  return pressure;
}

// 按链覆盖率决定样本是否足以替换旧快照，节点成功率不能代替它。
bool ChainPressure::meetsCoverage(double minChainCoverage) const {
  // 分母包括所有固定写入链，即使某些位置只是满盘占位。
  const size_t totalChains = usageByChain.size();
  // 空表或没有实测链时，即使覆盖门槛为零也拒绝发布。
  if (totalChains == 0 || unmeasuredChains >= totalChains) {
    // 让刷新方继续保留上一份快照。
    return false;
  }
  // 有限门槛限制在零到一之间，非有限值按要求全覆盖处理。
  const double requiredCoverage = std::isfinite(minChainCoverage) ? std::clamp(minChainCoverage, 0.0, 1.0) : 1.0;
  // 从总数扣除缺测项，真实满盘链仍计入分子。
  const size_t measuredChains = totalChains - unmeasuredChains;
  // 用浮点比例衡量有 CR 样本的链占比。
  const double measuredCoverage = static_cast<double>(measuredChains) / static_cast<double>(totalChains);
  // 比较时留出微小舍入容差，避免刚好达标的样本被拒绝。
  return measuredCoverage + 1e-12 >= requiredCoverage;
}

// 按候选链距离紧急水位的余量抽签，同时记录全部达到水位时的备选位置。
PlacementChoice chooseCandidate(std::span<const double> candidateUsages,
                                double lowThreshold,
                                double emergencyThreshold,
                                double unitRandom) {
  // 正常调用必须提供至少一个候选且不超过栈数组容量。
  assert(!candidateUsages.empty() && candidateUsages.size() <= kMaxPlacementCandidateCount);
  // 关闭断言后仍防止空输入进入下标计算。
  if (candidateUsages.empty()) {
    // 空输入只返回默认结构，调用方没有可据此访问的候选。
    return {};
  }
  // 紧急水位限定为有效比例，非有限值按零处理使所有候选走最低使用率选择。
  const double sanitizedEmergency = std::isfinite(emergencyThreshold) ? std::clamp(emergencyThreshold, 0.0, 1.0) : 0.0;
  // Clamp lowThreshold to [0, sanitizedEmergency] so lowering emergency_threshold alone or concurrent reloads stay
  // well-defined (low >= emergency acts as a step threshold at emergency_threshold).
  // 低水位非有限或不低于紧急水位时，仅对严格低于紧急水位的候选等权抽签。
  const double clampedLow =
      std::isfinite(lowThreshold) ? std::clamp(lowThreshold, 0.0, sanitizedEmergency) : sanitizedEmergency;
  // 限制遍历长度，防止越过固定权重数组。
  const size_t candidateCount = std::min<size_t>(candidateUsages.size(), kMaxPlacementCandidateCount);
  // 未低于紧急水位的位置保留零权重。
  std::array<double, kMaxPlacementCandidateCount> weights{};
  // 累积所有可选区间的宽度，用于缩放随机数。
  double totalWeight = 0.0;
  // 保存最后一个有效候选，吸收浮点舍入留下的区间尾差。
  size_t lastPositiveIndex = 0;
  // 单独标明是否存在可抽取的候选，避免误用初始下标。
  bool hasPositiveWeight = false;
  // 记录整个候选集合中的最低使用率位置，供紧急回退。
  size_t leastLoadedIndex = 0;
  // 先按满盘初始化，首个候选会无条件提供比较基准。
  double leastLoadedUsage = kUnmeasuredChainUsage;

  // 每轮既更新最低使用率，也为低于紧急水位的位置分配权重。
  for (size_t index = 0; index < candidateCount; ++index) {
    // 将异常样本按满盘处理，正常样本限制到有效比例范围。
    const double usage =
        std::isfinite(candidateUsages[index]) ? std::clamp(candidateUsages[index], 0.0, 1.0) : kUnmeasuredChainUsage;
    // 首项建立基准，后续只接受严格更低值，因此并列时保留最早者。
    if (index == 0 || usage < leastLoadedUsage) {
      // 记下可用于回查 UUID 的候选位置。
      leastLoadedIndex = index;
      // 更新后续比较的使用率下界。
      leastLoadedUsage = usage;
    }
    // 等于紧急水位也没有权重，只有严格低于它才进入抽签。
    if (usage < sanitizedEmergency) {
      // 低水位以下等权，以上按剩余距离减权，两道水位重合时合格项统一取一。
      weights[index] = (sanitizedEmergency > clampedLow) ? (sanitizedEmergency - std::max(usage, clampedLow)) : 1.0;
      // 将该候选的区间宽度纳入本轮总长。
      totalWeight += weights[index];
      // 随遍历更新最后一个可抽中的位置，跳过尾部零权重项。
      lastPositiveIndex = index;
      // 标记本轮可以使用加权抽签。
      hasPositiveWeight = true;
    }
  }

  // 全部候选都达到紧急水位时没有可供抽签的区间。
  if (!hasPositiveWeight) {
    // 仍返回使用率最低的候选，并让上层单独记录这次退化选择。
    return {.candidateIndex = leastLoadedIndex, .outcome = PlacementOutcome::kAllAboveEmergency};
  }

  // 把随机输入限制到零至一，负值或无法比较的值落在起点。
  const double sanitizedRandom = (unitRandom >= 0.0) ? std::min(unitRandom, 1.0) : 0.0;
  // 将单位随机数映射到由候选权重拼成的区间上。
  double remainingTarget = sanitizedRandom * totalWeight;
  // 依次检查最后一个正权重位置以前的区间。
  for (size_t index = 0; index < lastPositiveIndex; ++index) {
    // 严格小于才命中，恰在右端点时留给下一区间，零权重不会命中。
    if (remainingTarget < weights[index]) {
      // 返回命中的候选下标，调用方据此取得对应 UUID。
      return {.candidateIndex = index, .outcome = PlacementOutcome::kBalanced};
    }
    // 扣掉已经越过的区间，把目标换算到下一段的起点。
    remainingTarget -= weights[index];
  }
  // 余下区间及舍入到总长的端点都归最后一个正权重候选。
  return {.candidateIndex = lastPositiveIndex, .outcome = PlacementOutcome::kBalanced};
}

// ChunkStore 启动时建立选择器，此时尚不查询节点。
ChunkPlacer::ChunkPlacer(const PlacementConfig &placementConfig,
                         Target target,
                         storage::client::StorageClient &storageClient,
                         hf3fs::client::ICommonMgmtdClient &mgmtdClient,
                         folly::Executor::KeepAlive<> executor)
    // 保留配置引用，使后续批次和刷新轮次能读取热更新值。
    : placementConfig_(placementConfig),
      // 接管固定版本的链序列和映射器，与实际写入保持一致。
      target_(std::move(target)),
      // 借用存储客户端，后台查询完成前由 ChunkStore 保持其可用。
      storageClient_(storageClient),
      // 借用管理客户端，每轮获取当时的路由快照。
      mgmtdClient_(mgmtdClient),
      // 将执行器保活句柄交给后台调度器。
      bgRunner_(std::move(executor)) {}

// 析构时再次确保采样已退出，成员销毁后回调不能继续使用 this。
ChunkPlacer::~ChunkPlacer() { stop(); }

// stopAll 在锁内禁止新登记并请求取消，解锁后等采样循环释放两个捕获 this 的回调并将计数减至零。
void ChunkPlacer::stop() { folly::coro::blockingWait(bgRunner_.stopAll()); }

// 注册一次周期采样，调度器先运行首轮再计算下一轮等待时间。
void ChunkPlacer::startSampling() {
  // 若调度器已经停止，start 会拒绝注册，此处不重置一次性启动标记。
  bgRunner_.start(
      "blobkv_placement",
      // 每轮通过当前对象检查策略并执行刷新，停止时需等回调释放。
      [this]() -> CoTask<void> { return refreshLoopStep(); },
      // 每轮结束后重新计算间隔，使刷新周期的热更新生效。
      [this]() -> Duration {
        // 读取本轮使用的基础周期，调度器按轮次开始时刻计时。
        const Duration refreshInterval = placementConfig_.refresh_interval();
        // 额外延迟受五分钟和当前周期双重限制，分散客户端刷新时刻。
        return refreshInterval + randomJitter(std::min(kMaxSteadyRefreshJitter, refreshInterval));
      });
}

// 已启动的周期任务每轮都重新判断是否需要采样。
CoTask<void> ChunkPlacer::refreshLoopStep() {
  // 运行中切回随机策略后，无需发起空间查询。
  if (placementConfig_.strategy() == PlacementStrategy::Random) {
    // 只结束这一轮，后续轮次仍能观察到策略切回。
    co_return;
  }
  // 等本轮汇总完成后才把控制权交回周期调度器。
  co_await refreshOnce();
}

// 为一个节点安排相对延迟，并把空间查询结果交给整轮收集器。
CoTryTask<storage::SpaceInfoRsp> ChunkPlacer::querySpaceInfoAfter(Duration delay, storage::NodeId nodeId) {
  // 窗口为零或首节点无需错开时省去定时等待。
  if (delay > Duration::zero()) {
    // 挂起当前查询协程，其他节点可同时等待各自的发起时刻。
    co_await folly::coro::sleep(delay);
  }
  // 在发请求前取当前协程的取消令牌，检查等待期间是否已停止采样。
  const CancellationToken &cancelToken = co_await folly::coro::co_current_cancellation_token;
  // 若停止请求已到达，不再向该节点发送新 RPC。
  if (cancelToken.isCancellationRequested()) {
    // 通过协程取消通道结束，让后台调度器识别取消。
    co_yield folly::coro::co_cancelled;
  }
  // 存储客户端按发起时的路由解析节点，查询出错由本轮汇总方计数，放置器不在本轮重试。
  co_return co_await storageClient_.querySpaceInfo(nodeId);
}

// 一轮刷新先固定路由，再分散查询，只有覆盖达标才原子替换快照。
CoTask<void> ChunkPlacer::refreshOnce() {
  // 持有本轮路由跨越异步等待，汇总时仍按同一份目标归属解释报告。
  const auto routing = mgmtdClient_.getRoutingInfo();
  // 管理客户端尚未提供路由或缺少底层数据时无法筛选节点。
  if (!routing || !routing->raw()) {
    XLOGF(WARN, "BlobKV placement: no HDD routing to sample disk usage");
    // 保留旧快照，等下一轮再获取路由。
    co_return;
  }
  // 只查询固定 CR 链与关联 EC 组实际涉及的活跃存储节点。
  std::vector<storage::NodeId> nodes = relevantStorageNodes(*routing->raw(), target_.chunkChainTableId, target_.chains);
  // 没有可查询节点时无法计算轮内间隔。
  if (nodes.empty()) {
    // 本轮不发布空样本，也不更新旧快照时间。
    co_return;
  }

  // 打乱节点与发起时隙的对应关系，实际响应顺序仍取决于各次查询耗时。
  std::shuffle(nodes.begin(), nodes.end(), folly::ThreadLocalPRNG{});
  // 将负的分散窗口收敛到零，零表示不做错峰。
  const Duration sampleSpread = std::max(Duration::zero(), placementConfig_.sample_spread());
  // 按节点数均分窗口，纳秒整数除法可能得到零间隔。
  const Duration gap = Duration(std::chrono::nanoseconds(sampleSpread) / nodes.size());
  // 在一个间隔内抽取本轮共同的起始偏移。
  const Duration phase = randomJitter(gap);

  // 保存待启动的节点查询协程，结果类型允许逐节点携带错误。
  std::vector<CoTryTask<storage::SpaceInfoRsp>> queries;
  // 每个去重节点只建立一次查询。
  queries.reserve(nodes.size());
  // 按打乱后的序号为节点分配相对发起时间。
  for (size_t index = 0; index < nodes.size(); ++index) {
    // 起始偏移加序号乘间隔，延迟从各自协程启动时计算。
    queries.push_back(querySpaceInfoAfter(phase + gap * index, nodes[index]));
  }
  // 并发启动并等待整组查询完成，普通错误保留在各自的 Result 中。
  std::vector<Result<storage::SpaceInfoRsp>> responses = co_await folly::coro::collectAllRange(std::move(queries));

  // 单独汇集成功响应，避免将失败节点当作零使用率。
  std::vector<storage::SpaceInfoRsp> reports;
  // 最多每个节点贡献一份报告。
  reports.reserve(responses.size());
  // 失败数以节点为单位，不能直接推导出缺测链数。
  uint64_t failedNodes = 0;
  // 逐个处理已完成查询，允许部分节点失败。
  for (Result<storage::SpaceInfoRsp> &response : responses) {
    // 路由查找或空间查询失败时没有可用磁盘数据。
    if (response.hasError()) {
      // 将该节点计入本轮失败数。
      ++failedNodes;
      // 跳过失败项，继续收集其他节点的有效结果。
      continue;
    }
    // 移交成功报告中的磁盘列表，供后续按目标归链。
    reports.push_back(std::move(*response));
  }
  // 存在失败时记录数量，是否接受样本仍取决于链覆盖率。
  if (failedNodes > 0) {
    placement_sample_failed_nodes.addSample(failedNodes);
    XLOGF(WARN, "BlobKV placement: {} of {} storage nodes failed to report disk usage", failedNodes, nodes.size());
  }
  // 全部查询失败时不能用一组满盘占位覆盖旧数据。
  if (reports.empty()) {
    // Preserve any existing snapshot until maxPlacementSampleAge expires rather than replacing it with a blind one.
    // 沿用旧快照，分配端仍会独立检查其年龄。
    co_return;
  }

  // 用汇总时刻标记本轮结果，节点报告本身可能来自服务端缓存。
  ChainPressure pressure =
      buildChainPressure(*routing->raw(), target_.chunkChainTableId, target_.chains, reports, SteadyClock::now());
  // 只要有链没有 CR 样本就记录缺测规模，即使本轮最终不发布。
  if (pressure.unmeasuredChains > 0) {
    placement_sample_unmeasured_chains.addSample(pressure.unmeasuredChains);
  }
  // 在发布前读取当前覆盖门槛。
  const double minChainCoverage = placementConfig_.min_chain_coverage();
  // 成功报告也可能缺少足够的目标，按实际覆盖链数作最终判断。
  if (!pressure.meetsCoverage(minChainCoverage)) {
    // 日志中的分子只统计至少测到一个 CR 目标的链。
    const size_t measuredChains = target_.chains.size() - pressure.unmeasuredChains;
    XLOGF(WARN,
          "BlobKV placement: measured chain coverage {}/{} below min_chain_coverage {:.2f}, keeping previous snapshot",
          measuredChains,
          target_.chains.size(),
          minChainCoverage);
    // 未达标就丢弃本轮局部结果，不延长旧快照有效期。
    co_return;
  }
  // 一次发布不可变对象，已取得旧引用的并发分配仍可完成原批次。
  chainPressure_.store(std::make_shared<const ChainPressure>(std::move(pressure)));
  // 发布后才把本轮计为一次有效采样。
  placement_samples.addSample(1);
}

// 按表批量生成新块 UUID，结果按调用方提供的槽位顺序写回。
void ChunkPlacer::allocateChunkUuids(const Uuid &tableId, std::span<Uuid> chunkUuids) {
  // 无物理块需要分配时无需读取策略或启动采样。
  if (chunkUuids.empty()) {
    // 空批次不产生任何候选。
    return;
  }
  // 本批只读一次策略，其他热更新参数分别读取，可能来自不同配置时刻。
  switch (placementConfig_.strategy()) {
    // 随机模式不依赖压力快照。
    case PlacementStrategy::Random:
      // 为每个物理块独立生成标识。
      for (Uuid &chunkUuid : chunkUuids) {
        // 直接接受随机 UUID，真正写入时仍按映射器选链。
        chunkUuid = Uuid::random();
      }
      // 完成整批后跳过后台启动及余量决策统计。
      return;
    // 余量模式继续检查样本，首次调用可能尚无结果。
    case PlacementStrategy::Headroom:
      break;
  }
  // 并发调用只注册一个采样循环，注册返回时无需等待首轮查询完成。
  std::call_once(samplingOnce_, [this] { startSampling(); });

  // 整批共用一次加载结果，切回余量模式时仍可复用切换前发布且尚未过期的快照。
  const std::shared_ptr<const ChainPressure> pressureSnapshot = chainPressure_.load();
  // 用当前刷新周期计算这批可接受的最大样本年龄。
  const Duration maxSampleAge = maxPlacementSampleAge(placementConfig_.refresh_interval());
  // 无样本或向量长度与固定链表不符时，无法按散列下标取压力。
  if (!pressureSnapshot || pressureSnapshot->usageByChain.size() != target_.chains.size() ||
      // 年龄严格超过上限也视为不可用，恰好等于上限仍可使用。
      SteadyClock::now() - pressureSnapshot->sampledAt > maxSampleAge) {
    // 整批退回随机分配，无需阻塞写路径等待刷新。
    for (Uuid &chunkUuid : chunkUuids) {
      // 每个槽位各取一个 UUID，不使用过期的使用率。
      chunkUuid = Uuid::random();
    }
    // 按块数记录缺样本回退，区别于主动选择随机策略。
    recordPlacementDecisions(PlacementOutcome::kNoSample, static_cast<int64_t>(chunkUuids.size()));
    // 已填满全部输出槽位，不再为这批生成额外候选。
    return;
  }

  // 每块至少比较两个候选，最多使用固定栈数组容纳的十六个。
  const size_t candidateCount = std::clamp<size_t>(placementConfig_.candidate_count(), 2, kMaxPlacementCandidateCount);
  // 固定本批等权区间的上界。
  const double lowThreshold = placementConfig_.low_threshold();
  // 固定本批停止赋予正权重的紧急水位。
  const double emergencyThreshold = placementConfig_.emergency_threshold();
  // 统计按权重选出的块数，批末一次上报。
  int64_t balancedCount = 0;
  // 单独累计所有候选均达到紧急水位的块数。
  int64_t allAboveEmergencyCount = 0;
  // 暂存当前块的备选标识，后续物理块复用这段空间。
  std::array<Uuid, kMaxPlacementCandidateCount> candidateUuids;
  // 使用率和 UUID 按同一候选下标配对，只有本轮填入的前缀有效。
  std::array<double, kMaxPlacementCandidateCount> candidateUsages;

  // 每个输出槽位独立完成一次候选生成和选择。
  for (Uuid &outUuid : chunkUuids) {
    // 按 UUID 逐个取样，不按链去重，也不为本批先前选中的块预扣空间。
    for (size_t index = 0; index < candidateCount; ++index) {
      // 先生成标识再推导链，读取方可用胜出的 UUID、表标识和对应版本的路由重算落点。
      const Uuid candidateUuid = Uuid::random();
      // 按实际写入格式拼出类型、子类型、表 UUID 和块 UUID 共 34 字节。
      const auto blobBytes = encodeChunkStoreBlobIdBytes(target_.subtype, tableId, candidateUuid);
      // 与 ChunkStore 的 chainFor 采用相同映射器、表种子和固定链数。
      const size_t chainIndex =
          target_.chainMapper->mapBytesToIndex(tableId,
                                               std::string_view(blobBytes.data(), blobBytes.size()),
                                               target_.chains.size());
      // 保存原始候选，待抽签后按候选位置取回。
      candidateUuids[index] = candidateUuid;
      // 用链表下标读压力，再按候选下标存放，两个下标不能混用。
      candidateUsages[index] = pressureSnapshot->usageByChain[chainIndex];
    }
    // 只对本块已填满的候选前缀抽签，每块使用一次新的随机数。
    const PlacementChoice choice = chooseCandidate(std::span<const double>(candidateUsages.data(), candidateCount),
                                                   lowThreshold,
                                                   emergencyThreshold,
                                                   folly::Random::randDouble01());
    // 写回胜出标识，随后由 ChunkStore 按写组顺序分配给物理块计划。
    outUuid = candidateUuids[choice.candidateIndex];
    // 区分正常加权结果与所有候选都无余量的情况。
    if (choice.outcome == PlacementOutcome::kBalanced) {
      // 该块由正权重区间选出。
      ++balancedCount;
    } else {
      // 该块使用了最低使用率候选，仍可进入写入流程。
      ++allAboveEmergencyCount;
    }
  }

  // 批量记录正常选择次数，UUID 分配完成尚不代表块已写入。
  recordPlacementDecisions(PlacementOutcome::kBalanced, balancedCount);
  // 单独记录紧急回退次数，便于区分空间紧张与样本缺失。
  recordPlacementDecisions(PlacementOutcome::kAllAboveEmergency, allAboveEmergencyCount);
}

}  // namespace hf3fs::blob_kv
