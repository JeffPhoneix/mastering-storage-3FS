#pragma once

#include <folly/Random.h>
#include <mutex>
#include <vector>

#include "common/utils/RobinHood.h"
#include "common/utils/StatusCodeDetails.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client {

/* Slim routing info */

// 为选路保留副本身份和所在节点，避免在策略内反复查完整路由。
struct SlimTargetInfo {
  // 标识链上的具体存储目标，也用于核对显式指定的副本。
  SERDE_STRUCT_FIELD(targetId, TargetId{});
  // 标识承载目标的节点，负载均衡按此合并同机目标的计数。
  SERDE_STRUCT_FIELD(nodeId, NodeId{});

 public:
  // 比较目标及其宿主，目标迁移到另一节点后两条记录不再相等。
  bool operator==(const SlimTargetInfo &other) const = default;
};

// 保存一条链在某次路由快照中的版本和有序候选。
struct SlimChainInfo {
  // 供操作按链号查找，也作为轮询计数的键。
  SERDE_STRUCT_FIELD(chainId, ChainId{});
  // 链成员版本随选中目标写回操作，发送前可据此识别过期批次。
  SERDE_STRUCT_FIELD(version, ChainVer{});
  // 记录生成此链信息时的全局路由版本，与单链版本分开传递。
  SERDE_STRUCT_FIELD(routingInfoVer, flat::RoutingInfoVersion{});
  // 保留原链成员总数，即使其中有成员尚不能服务。
  SERDE_STRUCT_FIELD(totalNumTargets, size_t{});  // total number of targets including non-serving targets
  // 从链首连续收集服务中目标，遇到首个非服务成员即停止。
  SERDE_STRUCT_FIELD(servingTargets, std::vector<SlimTargetInfo>{});
};

// 将管理端路由压缩为按链查询的候选表。
struct SlimRoutingInfo {
  // 路由构建时会跳过信息不完整的链，查不到时操作报告路由错误。
  robin_hood::unordered_map<ChainId, SlimChainInfo> chains;
};

// 将节点查询所需的完整路由与同一来源的候选表放在一起。
struct CompleteRoutingInfo {
  // 按节点号查流量区域等策略输入之外的信息。
  hf3fs::client::RoutingInfo routingInfo;
  // 批量选路直接查此表，避免逐操作重建服务中目标列表。
  SlimRoutingInfo slimRoutingInfo;
};

// 读事务按枚举值分组，策略工厂据此选择具体算法。
enum TargetSelectionMode {
  // 交给调用路径补默认值，普通读默认均衡，普通写默认选头。
  Default = 0,
  // 先比较本批分配数，同负载时再参考跨批节点计数。
  LoadBalance,
  // 每条链独立推进轮询位置。
  RoundRobin,
  // 在本次候选中随机取一个目标。
  RandomTarget,
  // 取候选末项，不因失败冷却而换位。
  TailTarget,
  // 取候选首项，更新路径默认使用此模式。
  HeadTarget,
  // 按调用方指定的零基下标选择，越界时报错。
  ManualMode,
  // 允许先过滤冷却目标，再取剩余首项。
  PreferHead,
  // 允许先过滤冷却目标，再取剩余末项。
  PreferTail,
  // 作为事务读分组数组的长度，不能作为提交下标。
  EndOfMode
};

// 声明可热更新的选路参数，实际选路前提取值快照。
class TargetSelectionOptions : public hf3fs::ConfigBase<TargetSelectionOptions> {
  // if mode = Tail/Head, but tail/head is not in the specified traffic zone, the read could fail
  // if mode = LB/RR/Random, only storage targets hosted in the specified traffic zone are selected
  // 未显式指定模式时由各操作的发送路径决定默认策略。
  CONFIG_HOT_UPDATED_ITEM(mode, TargetSelectionMode::Default);
  // 手动模式下索引经过区域过滤的候选，零指向首项。
  CONFIG_HOT_UPDATED_ITEM(targetIndex, 0U);  // the target chosen by user in ManualMode
  // 空串跳过区域筛选，非空时按宿主节点的区域保留候选。
  CONFIG_HOT_UPDATED_ITEM(trafficZone, "");
};

// Capture values without copying ConfigBase's per-instance thread-local caches.
// 单次选路持有配置值，后续策略和节点筛选共用这些值。
struct TargetSelectionSnapshot {
  // 读取模式、下标和区域，允许调用路径指定默认模式。
  explicit TargetSelectionSnapshot(const TargetSelectionOptions &options,
                                   TargetSelectionMode defaultMode = TargetSelectionMode::Default)
      : mode(options.mode()),
        targetIndex(options.targetIndex()),
        trafficZone(options.trafficZone()) {
    // 只有未指定策略时才替换，显式模式优先。
    if (mode == TargetSelectionMode::Default) mode = defaultMode;
  }

  // 工厂按此值创建策略，仍为默认值时无法匹配具体实现。
  TargetSelectionMode mode;
  // 保存手动选择的候选位置，使用时再按实际列表长度校验。
  uint32_t targetIndex;
  // 自持区域字符串，选路期间无需借用配置中的字符数据。
  std::string trafficZone;
};

// An instance of each TargetSelectionStrategy implementation is created for each batch read.
// 每次批量选路共享一个策略实例，逐操作传入对应链的非空候选。
class TargetSelectionStrategy {
 public:
  // 缓存手动下标，区域筛选由调用者先完成。
  TargetSelectionStrategy(const TargetSelectionSnapshot &options)
      : targetIndex_(options.targetIndex) {}

  // 工厂返回基类独占指针，通过虚析构释放具体策略。
  virtual ~TargetSelectionStrategy() = default;

  // selectTarget() is called for each read IO in the batch.
  // 返回选中目标的副本或路由错误，调用方负责将版本和目标写回操作。
  virtual Result<SlimTargetInfo> selectTarget(const ChainId chainId,
                                              const std::vector<SlimTargetInfo> &servingTargets) = 0;

  // 默认跳过冷却筛选，固定位置和手动下标不会因这一步改变。
  virtual bool selectAnyTarget() { return false; }

  /// Reset global counters used by LoadBalance and RoundRobin strategies.
  // 逐项清零进程共享的节点计数与链游标，保留各实例的本批计数。
  static void resetGlobalState();

  // 按快照创建独占策略，未解析的默认值和未知模式返回空指针。
  static std::unique_ptr<TargetSelectionStrategy> create(const TargetSelectionSnapshot &options);
  // 直接传配置时只提取当前值，不额外指定读写默认策略。
  static std::unique_ptr<TargetSelectionStrategy> create(const TargetSelectionOptions &options) {
    // 临时快照只需覆盖构造过程，策略自行保存需要的字段。
    return create(TargetSelectionSnapshot(options));
  }

 protected:
  // 给按节点统计的批内哈希表提供初始规模，不限制候选数。
  static constexpr size_t kNodeIdKeyedMapExpectedNumElements = 1000;
  // 手动策略使用的零基下标，其他策略自行计算位置。
  uint32_t targetIndex_;
};

}  // namespace hf3fs::storage::client
