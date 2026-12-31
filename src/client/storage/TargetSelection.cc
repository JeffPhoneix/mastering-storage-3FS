#include "TargetSelection.h"

#include <folly/AtomicUnorderedMap.h>

namespace hf3fs::storage::client {
namespace {

// 各批策略共享按节点累计的分配计数，原子增量不代表实时在途数。
folly::AtomicUnorderedInsertMap<NodeId, folly::MutableAtom<uint64_t>> numAccumIOs{32_KB};
// 游标只按链号共享，同一链在不同流量区域选路也会推进同一个计数。
folly::AtomicUnorderedInsertMap<ChainId, folly::MutableAtom<uint64_t>> nextTargetIndex{1_MB};

}  // namespace

// Try to distribute the read IOs evenly over all storage nodes
// 按节点分摊本批请求，批内计数相同时参考共享计数。
class LoadBalanceStrategy : public TargetSelectionStrategy {
 public:
  // 每次构造都新建批内统计表，进程级历史计数继续保留。
  LoadBalanceStrategy(const TargetSelectionSnapshot &options)
      : TargetSelectionStrategy(options),
        numIOs(kNodeIdKeyedMapExpectedNumElements) {}

  // 调用者已排除空列表，此处按宿主比较候选，不区分链号。
  Result<SlimTargetInfo> selectTarget(const ChainId, const std::vector<SlimTargetInfo> &servingTargets) override {
    // 随机起选，避免计数完全相同时总偏向列表首项。
    uint32_t targetIndex = folly::Random::rand32(0, servingTargets.size());
    // 保存候选值，后续比较可替换它而不改动路由快照。
    SlimTargetInfo preferredTarget = servingTargets[targetIndex];
    // 获取起选节点的共享计数，首次出现时以零插入。
    auto [preferredIt, succ] = numAccumIOs.emplace(preferredTarget.nodeId, 0);

    // 扫描整个候选列表，每轮与当前优选节点比较。
    for (const auto &target : servingTargets) {
      // 批内分配数更少时直接胜出，新节点首次查询按零计。
      if (numIOs[target.nodeId] < numIOs[preferredTarget.nodeId]) {
        // 此分支只替换目标，共享计数迭代器仍指向先前节点。
        preferredTarget = target;
      // 不同节点的批内计数相等时才比较共享计数。
      } else if (target.nodeId != preferredTarget.nodeId && numIOs[target.nodeId] == numIOs[preferredTarget.nodeId]) {
        // 取当前候选的共享计数，与迭代器所指节点比较，后者可能已不是优选目标的宿主。
        auto [currentIt, succ1] = numAccumIOs.emplace(target.nodeId, 0);
        // 共享计数严格更小时才替换，平局保留当前选择。
        if (currentIt->second.data < preferredIt->second.data) {
          preferredTarget = target;
          // 同步复制胜出节点的迭代器，供后续比较和最终累加使用。
          std::memcpy(&preferredIt, &currentIt, sizeof(preferredIt));
        }
      }
    }

    // 批内计数始终归入最终选中目标的宿主。
    numIOs[preferredTarget.nodeId]++;
    // 递增当前迭代器所指计数，若仅按批内负载换过目标，两者可能不对应。
    preferredIt->second.data++;

    // 返回目标值，调用者会把它和链版本一起记在操作上。
    return preferredTarget;
  }

  // 允许调用者在均衡前优先排除仍处于冷却期的目标。
  bool selectAnyTarget() override { return true; }

 private:
  // 只统计本实例已分配的操作数，同一节点上的不同目标共享一项。
  std::unordered_map<NodeId, uint64_t> numIOs;
};

// Select storage targets on the chain in a round-robin fashion
// 区域或冷却筛选改变列表长度时，仍以同一链游标对新长度取余。
class RoundRobinStrategy : public TargetSelectionStrategy {
 public:
  // 构造实例时不重置跨批共享的链游标。
  RoundRobinStrategy(const TargetSelectionSnapshot &options)
      : TargetSelectionStrategy(options) {}

  // 为本次操作取得一个位置，并按当前非空候选数折回列表内。
  Result<SlimTargetInfo> selectTarget(const ChainId chainId,
                                      const std::vector<SlimTargetInfo> &servingTargets) override {
    // 首次遇到这条链时从零开始，已有链沿用原计数。
    auto [it, succ] = nextTargetIndex.emplace(chainId, 0);
    // 原子后增取得递增前的位置，并发选择分别领取游标值。
    auto targetIndex = (it->second.data++) % servingTargets.size();
    // 返回该位置当前对应的目标，游标不绑定固定目标号。
    return servingTargets[targetIndex];
  }

  // 轮询前允许调用方按冷却状态缩减候选集。
  bool selectAnyTarget() override { return true; }
};

// Select a random storage target on the chain
// 每个操作独立抽取候选，不维护节点负载或链游标。
class RandomTargetStrategy : public TargetSelectionStrategy {
 public:
  // 沿用基类的快照初始化，无需额外的批内状态。
  RandomTargetStrategy(const TargetSelectionSnapshot &options)
      : TargetSelectionStrategy(options) {}

  // 从调用方筛好的非空列表中随机选择一次。
  Result<SlimTargetInfo> selectTarget(const ChainId, const std::vector<SlimTargetInfo> &servingTargets) override {
    // 随机范围不含上界，因此返回值可直接作下标。
    uint32_t targetIndex = folly::Random::rand32(0, servingTargets.size());
    // 将抽中的目标复制给调用方，同批多次抽取可能重复。
    return servingTargets[targetIndex];
  }

  // 允许先排除冷却目标，再从剩余列表抽取。
  bool selectAnyTarget() override { return true; }
};

// Select the tail target, optionally allowing failover to other targets.
// 严格选尾和优先选尾共用同一实现，区别在选前过滤。
class TailTargetStrategy : public TargetSelectionStrategy {
 public:
  // 未显式开启切换时，冷却信息不会改变候选末项。
  TailTargetStrategy(const TargetSelectionSnapshot &options, bool allowFailover = false)
      : TargetSelectionStrategy(options),
        allowFailover_(allowFailover) {}

  // 使用调用方提供的链顺序，不再按节点号排序。
  Result<SlimTargetInfo> selectTarget(const ChainId, const std::vector<SlimTargetInfo> &servingTargets) override {
    // 返回筛选后最后一个目标，调用方已处理空列表。
    return servingTargets.back();
  }

  // 将是否允许冷却筛选告知选路循环。
  bool selectAnyTarget() override { return allowFailover_; }

 private:
  // 只有优先选尾模式在构造时传入真。
  bool allowFailover_;
};

// Select the head target, optionally allowing failover to other targets.
// 严格选头和优先选头共享取首项的逻辑。
class HeadTargetStrategy : public TargetSelectionStrategy {
 public:
  // 默认保持候选首项，优先模式显式允许绕过冷却目标。
  HeadTargetStrategy(const TargetSelectionSnapshot &options, bool allowFailover = false)
      : TargetSelectionStrategy(options),
        allowFailover_(allowFailover) {}

  // 从调用方保证非空的有序候选中取头。
  Result<SlimTargetInfo> selectTarget(const ChainId, const std::vector<SlimTargetInfo> &servingTargets) override {
    // 返回当前首项，区域过滤可能已缩减原列表。
    return servingTargets.front();
  }

  // 由此开关决定调用者能否先按冷却状态过滤。
  bool selectAnyTarget() override { return allowFailover_; }

 private:
  // 保存本实例的切换许可，选择函数本身不执行重试。
  bool allowFailover_;
};

// Always select the head target
// 手动模式实际按指定位置取目标，只有下标为零才选头。
class ManualModeStrategy : public TargetSelectionStrategy {
 public:
  // 从快照继承本批固定的手动下标。
  ManualModeStrategy(const TargetSelectionSnapshot &options)
      : TargetSelectionStrategy(options) {}

  // 每条链的可选副本数可能不同，逐次验证同一个下标。
  Result<SlimTargetInfo> selectTarget(const ChainId, const std::vector<SlimTargetInfo> &servingTargets) override {
    // 下标等于长度也已越界，不能回绕到其他副本。
    if (targetIndex_ >= servingTargets.size()) {
      XLOGF(CRITICAL, "Target index chosen by user is out of boundary: {} >= {}", targetIndex_, servingTargets.size());
      // 将路由错误交给调用方写回当前操作。
      return makeError(StorageClientCode::kRoutingError);
    }

    // 返回指定位置的目标，不自动切换到其他位置。
    return servingTargets[targetIndex_];
  }
};

// updateCurrentRoutingInfo 先发布新路由再逐项清零，使用新快照的选路仍可能读到旧计数。
void TargetSelectionStrategy::resetGlobalState() {
  // 遍历已登记的节点，保留节点键。
  for (auto &[k, v] : numAccumIOs) {
    // 将该节点的跨批累计分配数归零。
    v.data = 0;
  }
  // 链版本未变也会重置游标，目标冷却记录由客户端另行清理。
  for (auto &[k, v] : nextTargetIndex) {
    // 使该链下一次从候选首项开始轮询。
    v.data = 0;
  }
}

// 按已解析的模式构造本次选路独占的策略实例。
std::unique_ptr<TargetSelectionStrategy> TargetSelectionStrategy::create(const TargetSelectionSnapshot &options) {
  // 头尾模式通过构造参数区分是否允许冷却筛选。
  switch (options.mode) {
    // 均衡模式需要一张新的批内节点统计表。
    case TargetSelectionMode::LoadBalance:
      return std::make_unique<LoadBalanceStrategy>(options);

    // 轮询实例通过链号访问共享游标。
    case TargetSelectionMode::RoundRobin:
      return std::make_unique<RoundRobinStrategy>(options);

    // 随机模式逐次抽取，无需累计分配数。
    case TargetSelectionMode::RandomTarget:
      return std::make_unique<RandomTargetStrategy>(options);

    // 严格选尾沿用禁止切换的构造默认值。
    case TargetSelectionMode::TailTarget:
      return std::make_unique<TailTargetStrategy>(options);

    // 严格选头保留候选首项，即使它仍在冷却。
    case TargetSelectionMode::HeadTarget:
      return std::make_unique<HeadTargetStrategy>(options);

    // 手动选择使用快照内的固定下标。
    case TargetSelectionMode::ManualMode:
      return std::make_unique<ManualModeStrategy>(options);

    // 优先选头允许过滤后改选新的首项。
    case TargetSelectionMode::PreferHead:
      return std::make_unique<HeadTargetStrategy>(options, /*allowFailover=*/true);

    // 优先选尾允许过滤后改选新的末项。
    case TargetSelectionMode::PreferTail:
      return std::make_unique<TailTargetStrategy>(options, /*allowFailover=*/true);

    // 默认占位值、枚举上界和未知值都没有对应策略。
    default:
      // 返回空指针，直接解引用策略的调用路径须先提供有效模式。
      return nullptr;
  }
}

}  // namespace hf3fs::storage::client
