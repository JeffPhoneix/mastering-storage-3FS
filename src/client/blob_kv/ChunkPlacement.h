#pragma once

#include <algorithm>
#include <cstddef>
#include <folly/Executor.h>
#include <folly/concurrency/AtomicSharedPtr.h>
#include <memory>
#include <mutex>
#include <span>
#include <vector>

#include "client/blob_kv/BlobKVConfig.h"
#include "client/blob_kv/ChainMapper.h"
#include "client/blob_kv/Metrics.h"
#include "client/mgmtd/ICommonMgmtdClient.h"
#include "client/storage/StorageClient.h"
#include "common/app/NodeId.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/UtcTime.h"
#include "fbs/mgmtd/RoutingInfo.h"
#include "fbs/storage/ChunkIdPrefix.h"
#include "fbs/storage/Common.h"

namespace hf3fs::blob_kv {

// Where new chunks go. A chunk's chain follows from its UUID alone (ChainMapper), so ChunkPlacer::allocateChunkUuids
// draws `candidate_count` random UUIDs per chunk and chooses one with probability proportional to clamped headroom
// above `max(chainUsage, lowThreshold)` up to `emergencyThreshold`, where `chainUsage` is the fullest sampled disk
// among its CR replicas and mapped EC group. Chains at or below `lowThreshold` share equal weight (uniform random);
// unmeasured chains default to 1.0 (full / zero headroom, matching BalancedChainAllocator).
// Readers and maintenance find the chunk from its UUID as before; nothing stored changes.

// 缺少 CR 样本的链按满盘计，若本块所有候选都缺测，仍会选中第一个候选。
inline constexpr double kUnmeasuredChainUsage = 1.0;

// 按刷新周期计算分配时还能接受的快照年龄。
[[nodiscard]] inline Duration maxPlacementSampleAge(Duration refreshInterval) {
  // 至少容忍半小时，周期较长时允许沿用三个周期。
  return std::max(Duration(30_min), refreshInterval * 3);
}

// Per-chain fullest disk usage in [0.0, 1.0] aligned with ChunkStore::chains().
// Chains with zero sampled CR targets are assigned kUnmeasuredChainUsage (1.0) and counted in `unmeasuredChains`.
// 一轮采样汇总成不可变快照，供整批 UUID 分配共享。
struct ChainPressure {
  // 下标与固定版本链表一致，值为关联磁盘中最高的已采样使用率。
  std::vector<double> usageByChain;
  // 统计没有有效 CR 样本的链表位置，只有 EC 样本也算缺测。
  size_t unmeasuredChains = 0;
  // 记录汇总时的单调时间，分配时据此判断是否过期。
  SteadyClock::time_point sampledAt{};

  // 至少测到一条 CR 链且覆盖比例达到要求才能替换旧快照。
  [[nodiscard]] bool meetsCoverage(double minChainCoverage) const;
};

// 将候选位置与选择原因一起交回，便于按块累计决策结果。
struct PlacementChoice {
  // 这是本块候选数组的下标，不能直接当链表下标使用。
  size_t candidateIndex = 0;
  // 区分按余量抽中与所有候选都达到紧急水位时的回退。
  PlacementOutcome outcome = PlacementOutcome::kBalanced;
};

// Returns active STORAGE nodes hosting targets in `chainIds` or their mapped EC groups for `crChainTableId`.
// 从同一路由中查找所给 CR 链及关联 EC 组的宿主，按节点去重后查询。
[[nodiscard]] std::vector<storage::NodeId> relevantStorageNodes(const flat::RoutingInfo &routing,
                                                                flat::ChainTableId crChainTableId,
                                                                std::span<const flat::ChainId> chainIds);

// Computes each CR chain's fullest sampled disk usage across its sampled CR replicas and (if `crChainTableId` has an
// EC mapping in `routing`) any sampled EC group chains. Chains with zero sampled CR targets get kUnmeasuredChainUsage.
// 用成功的节点报告按输入链顺序生成压力向量，采样时间由汇总方传入。
[[nodiscard]] ChainPressure buildChainPressure(const flat::RoutingInfo &routing,
                                               flat::ChainTableId crChainTableId,
                                               std::span<const flat::ChainId> chainIds,
                                               std::span<const storage::SpaceInfoRsp> reports,
                                               SteadyClock::time_point sampledAt);

// Selects one candidate from `candidateUsages` (1..kMaxPlacementCandidateCount) by clamped headroom:
// - Candidates below `emergencyThreshold` get weight `emergencyThreshold - max(usage, clampedLow)` (or equal weight 1.0
//   when `clampedLow == emergencyThreshold`), where `clampedLow = clamp(lowThreshold, 0, emergencyThreshold)`, picked
//   via `unitRandom` in [0, 1) (`kBalanced`). Candidates at or below `lowThreshold` are therefore chosen uniformly.
// - Otherwise (every candidate at or above `emergencyThreshold`) picks the candidate with lowest usage
//   (`kAllAboveEmergency`).
// 每个候选 UUID 单独计权，同链候选也不合并，全部无权重时取最早的最低使用率项。
[[nodiscard]] PlacementChoice chooseCandidate(std::span<const double> candidateUsages,
                                              double lowThreshold,
                                              double emergencyThreshold,
                                              double unitRandom);

// Owns background disk-usage sampling and batched chunk UUID allocation for one ChunkStore.
// 每个 ChunkStore 持有一个选择器，生成新块标识时利用后台采集的空间信息。
class ChunkPlacer {
 public:
  /// Immutable routing snapshot defining where this placer hashes candidate UUIDs and samples disk pressure.
  // 写入按启动时的链顺序取下标，每轮采样另查当前路由来找宿主、展开 EC 组并将报告归链。
  struct Target {
    // 数据子类型参与构造完整 Blob 标识，必须与实际写入一致。
    storage::DataChunkSubtype subtype;
    // 与 ChunkStore 共用同一算法，确保候选链能由最终 UUID 重算。
    std::shared_ptr<const ChainMapper> chainMapper;
    // 指定查找 CR 到 EC 映射的链表，启动时已拒绝零表号。
    flat::ChainTableId chunkChainTableId{0};
    // 保存启动时指定版本的链 ID 序列，也是压力向量的下标基准。
    std::vector<flat::ChainId> chains;
  };

  // 接收配置和客户端引用，接管目标快照及执行器保活句柄，首次按余量分配才启动采样。
  ChunkPlacer(const PlacementConfig &placementConfig,
              Target target,
              storage::client::StorageClient &storageClient,
              hf3fs::client::ICommonMgmtdClient &mgmtdClient,
              folly::Executor::KeepAlive<> executor);

  // 析构前等待后台任务退出，避免捕获 this 的回调访问已销毁成员。
  ~ChunkPlacer();

  // 采样循环和快照只归当前实例，禁止复制出第二个拥有者。
  ChunkPlacer(const ChunkPlacer &) = delete;
  // 禁止用其他实例覆盖运行中的采样状态。
  ChunkPlacer &operator=(const ChunkPlacer &) = delete;
  // 后台回调依赖对象地址固定，禁止移动构造。
  ChunkPlacer(ChunkPlacer &&) = delete;
  // 禁止通过移动赋值替换回调正在使用的目标。
  ChunkPlacer &operator=(ChunkPlacer &&) = delete;

  // ChunkStore 在关闭存储客户端前同步停止采样，停止后不会重启。
  void stop();

  // Fills `chunkUuids` for `tableId` in one batch (one snapshot load, one clock check, one metric flush per outcome).
  // Lazy-starts background sampling on the first call under PlacementStrategy::Headroom.
  // 为同一表按输出槽位填入新 UUID，不等待首份样本，也不发起数据写入。
  void allocateChunkUuids(const Uuid &tableId, std::span<Uuid> chunkUuids);

  // Runs one disk-usage refresh cycle (set sample_spread = 0s in deterministic tests to skip pacing).
  // 刷新失败或覆盖不足时保留旧快照，只有分配端检查它是否已经过期。
  CoTask<void> refreshOnce();

 private:
  // 由首次进入余量策略的线程注册周期任务。
  void startSampling();
  // 每轮重新检查策略，切回随机模式可跳过节点查询。
  CoTask<void> refreshLoopStep();
  // 等待分配给该节点的延迟后查询空间，返回单节点结果供聚合。
  CoTryTask<storage::SpaceInfoRsp> querySpaceInfoAfter(Duration delay, storage::NodeId nodeId);

  // 借用可热更新的配置，分配与后台循环分别在使用时取值。
  const PlacementConfig &placementConfig_;
  // 按值持有固定路由，生成候选期间不跟随最新链表扩容。
  const Target target_;
  // 向相关存储节点查询磁盘报告，生命周期须覆盖在途采样。
  storage::client::StorageClient &storageClient_;
  // 每轮从管理客户端取得路由，供节点筛选和报告归链共用。
  hf3fs::client::ICommonMgmtdClient &mgmtdClient_;

  // 在给定执行器上调度周期协程，停止时负责取消并等待退出。
  BackgroundRunner bgRunner_;
  // 并发首批分配共享一次启动机会，避免重复注册采样循环。
  std::once_flag samplingOnce_;
  // 后台原子发布完整快照，前台持有旧共享引用时可继续完成本批选择。
  folly::atomic_shared_ptr<const ChainPressure> chainPressure_;
};

}  // namespace hf3fs::blob_kv
