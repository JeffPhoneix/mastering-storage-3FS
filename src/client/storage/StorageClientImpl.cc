#include "StorageClientImpl.h"

#include <atomic>
#include <boost/core/ignore_unused.hpp>
#include <folly/Random.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/experimental/symbolizer/Symbolizer.h>
#include <folly/hash/Hash.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <optional>
#include <random>
#include <unistd.h>

#include "client/storage/ClientRequestContext.h"
#include "client/storage/MergeQueryChunks.h"
#include "client/storage/StorageClientHelper.h"
#include "client/storage/StorageClientMetrics.h"
#include "client/storage/TargetSelection.h"
#include "common/logging/LogHelper.h"
#include "common/monitor/Recorder.h"
#include "common/monitor/ScopedMetricsWriter.h"
#include "common/utils/Nameof.hpp"
#include "common/utils/RequestInfo.h"
#include "common/utils/Result.h"
#include "common/utils/SemaphoreGuard.h"
#include "common/utils/StringUtils.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client {

/* Helper functions to get and check routing info */

// 从同一份路由快照取出链描述，供发送前核对链版本。
static inline Result<hf3fs::flat::ChainInfo> getChainInfo(
    const std::shared_ptr<hf3fs::client::RoutingInfo const> &routingInfo,
    hf3fs::flat::ChainId chainId) {
  // 用操作携带的链号查表，不从节点反推所属链。
  auto chainInfo = routingInfo->getChain(chainId);

  // 快照缺链时无法判断副本顺序，向上返回路由错误。
  if (!chainInfo) {
    XLOGF(ERR,
          "Cannot find chain info with id {}, routing version {}",
          chainId,
          routingInfo->raw()->routingInfoVersion);
    return makeError(StorageClientCode::kRoutingError);
  }

  // 表项自报的链号必须与查找键一致，防止拿别的链做版本校验。
  if (chainInfo->chainId != chainId) {
    XLOGF(ERR,
          "Unexpected chain id {}, expected value {}, routing version {}",
          chainInfo->chainId,
          chainId,
          routingInfo->raw()->routingInfoVersion);
    return makeError(StorageClientCode::kRoutingError);
  }

  // 按值返回链信息，调用方无需保留表内指针。
  return *chainInfo;
}

// 校验节点身份和服务类型，避免把存储请求发给其他角色。
static inline Result<hf3fs::flat::NodeInfo> getNodeInfo(const hf3fs::client::RoutingInfo *routingInfo,
                                                        hf3fs::flat::NodeId nodeId) {
  // 这里只借用快照，查找期间由外层保持其存活。
  auto nodeInfo = routingInfo->getNode(nodeId);

  // 找不到节点就无法解析服务地址。
  if (!nodeInfo) {
    XLOGF(ERR, "Cannot find node info with id {}, routing version {}", nodeId, routingInfo->raw()->routingInfoVersion);
    return makeError(StorageClientCode::kRoutingError);
  }

  // 拒绝键与应用登记编号不一致的节点。
  if (nodeInfo->app.nodeId != nodeId) {
    XLOGF(ERR,
          "Unexpected node id {}, expected value {}, routing version {}",
          nodeInfo->app.nodeId,
          nodeId,
          routingInfo->raw()->routingInfoVersion);
    return makeError(StorageClientCode::kRoutingError);
  }

  // 即使编号匹配，也只允许向存储节点发送这类请求。
  if (nodeInfo->type != hf3fs::flat::NodeType::STORAGE) {
    XLOGF(ERR,
          "Unexpected node type {} for node with id {}, routing version {}",
          toStringView(nodeInfo->type),
          nodeId,
          routingInfo->raw()->routingInfoVersion);
    return makeError(StorageClientCode::kRoutingError);
  }

  // 返回节点描述副本，后续可从中选择通信地址。
  return *nodeInfo;
}

// 让持有共享快照的调用方复用同一套节点校验。
static inline Result<hf3fs::flat::NodeInfo> getNodeInfo(
    const std::shared_ptr<hf3fs::client::RoutingInfo const> &routingInfo,
    hf3fs::flat::NodeId nodeId) {
  // 裸指针只在这次同步调用内使用。
  return getNodeInfo(routingInfo.get(), nodeId);
}

// 解析目标到节点的映射，允许特定调用方放宽服务状态检查。
static inline Result<hf3fs::flat::TargetInfo> getTargetInfo(
    const std::shared_ptr<hf3fs::client::RoutingInfo const> &routingInfo,
    hf3fs::flat::TargetId targetId,
    bool ignoreTargetState = false) {
  // 先按目标编号查独立表项，链上的摘要不足以定位节点。
  auto targetInfo = routingInfo->getTarget(targetId);

  // 目标缺失意味着当前快照无法解释这条链。
  if (!targetInfo) {
    XLOGF(ERR,
          "Cannot find target info with id {}, routing version {}",
          targetId,
          routingInfo->raw()->routingInfoVersion);
    return makeError(StorageClientCode::kRoutingError);
  }

  // 表项编号不匹配时拒绝沿用其中的节点映射。
  if (targetInfo->targetId != targetId) {
    XLOGF(ERR,
          "Unexpected target id {}, expected value {}, routing version {}",
          targetInfo->targetId,
          targetId,
          routingInfo->raw()->routingInfoVersion);
    return makeError(StorageClientCode::kRoutingError);
  }

  // 即使忽略目标状态，也必须有可解引用的所属节点。
  if (!targetInfo->nodeId) {
    XLOGF(ERR,
          "Host node id of target {} is unknown, routing version {}: {}",
          targetId,
          routingInfo->raw()->routingInfoVersion,
          *targetInfo);
    return makeError(StorageClientCode::kRoutingError);
  }

  // 默认只接受对外服务的目标，状态不符与路由表缺项分开报错。
  if (targetInfo->publicState != hf3fs::flat::PublicTargetState::SERVING && !ignoreTargetState) {
    XLOGF(ERR,
          "Unexpected target state {}, routing version {}",
          toStringView(targetInfo->publicState),
          routingInfo->raw()->routingInfoVersion);
    return makeError(StorageClientCode::kTargetUnavailable);
  }

  // 通过检查后调用者可以直接取出节点号。
  return *targetInfo;
}

// 按节点条件筛选服务前缀中的副本，updateCurrentRoutingInfo 建表时另行扫描，不调用此模板。
template <UnaryPredicate<flat::NodeInfo> NodeSelector>
static Result<std::vector<SlimTargetInfo>> selectServingTargets(
    const std::shared_ptr<hf3fs::client::RoutingInfo const> &routingInfo,
    const hf3fs::flat::ChainInfo &chainInfo,
    const NodeSelector &nodeSelector) {
  // 只保留后续选路需要的目标号和节点号。
  std::vector<SlimTargetInfo> servingTargets;
  // 以整条链的长度作为候选数上限，减少追加时的扩容。
  servingTargets.reserve(chainInfo.targets.size());

  // 从链头逐个检查，保留剩余候选的相对次序。
  for (const auto &target : chainInfo.targets) {
    XLOGF(DBG7,
          "Storage target {} on {}@{}, state: {}, routing version {}",
          target.targetId,
          chainInfo.chainId,
          chainInfo.chainVersion,
          toStringView(target.publicState),
          routingInfo->raw()->routingInfoVersion);

    // 链描述中首个非服务成员标志着可用前缀结束。
    if (target.publicState != hf3fs::flat::PublicTargetState::SERVING) {
      XLOGF(DBG5,
            "Found the first non-serving target {} on {}@{}, routing version {}: {}",
            target.targetId,
            chainInfo.chainId,
            chainInfo.chainVersion,
            routingInfo->raw()->routingInfoVersion,
            chainInfo);
      // 停止扫描，后面的成员即使标为可用也不会入选。
      break;
    }

    // 再核实目标表中的公开状态及所属节点。
    auto targetInfo = getTargetInfo(routingInfo, target.targetId);
    // 目标表校验失败时放弃整份候选结果。
    if (!targetInfo) return makeError(targetInfo.error());

    // 检查目标所属节点确实提供存储服务。
    auto nodeInfo = getNodeInfo(routingInfo, *targetInfo->nodeId);
    // 节点映射异常不能当作普通的区域过滤。
    if (!nodeInfo) return makeError(nodeInfo.error());

    // 节点不符合调用者的选择条件时只跳过当前副本。
    if (!nodeSelector(*nodeInfo)) {
      XLOGF(DBG5,
            "Target {} on {}@{} is skipped since its host {} is filtered out: {}",
            targetInfo->targetId,
            chainInfo.chainId,
            chainInfo.chainVersion,
            *targetInfo->nodeId,
            *nodeInfo);
      continue;
    }

    // 将通过两层校验的映射追加到有序候选表。
    servingTargets.push_back({TargetId(targetInfo->targetId), NodeId(*targetInfo->nodeId)});
  }

  XLOGF_IF(DBG3,
           servingTargets.size() < chainInfo.targets.size(),
           "Number of reachable targets {} is less than {} targets on {}@{}, routing version {}: {}",
           servingTargets.size(),
           chainInfo.targets.size(),
           chainInfo.chainId,
           chainInfo.chainVersion,
           routingInfo->raw()->routingInfoVersion,
           chainInfo);
  // 空候选也是有效的筛选结果，由后续选路判断链是否可用。
  return servingTargets;
}

// 给本轮操作逐项选路，失败写回原对象，返回值只含可分批的指针。
template <OpType Op>
std::vector<Op *> StorageClientImpl::selectRoutingTargetForOps(ClientRequestContext &requestCtx,
                                                               const CompleteRoutingInfo *completeRoutingInfo,
                                                               const TargetSelectionSnapshot &options,
                                                               const std::vector<Op *> &ops) {
  // 尚未发布完整快照时整轮都无法选路。
  if (completeRoutingInfo == nullptr) {
    XLOGF(ERR, "Unexpected: routing info is nullptr");
    // 给每项留下失败原因，外层重试按操作状态分类。
    setErrorCodeOfOps(ops, Status(StorageClientCode::kRoutingError));
    return {};
  }
  // 完整表与精简表取自同一快照，避免跨版本拼接。
  auto routingInfo = &completeRoutingInfo->routingInfo;

  XLOGF_IF(INFO,
           requestCtx.retryCount > 0,
           "Start to select routing targets for {} {} ops {} based on {}: "
           "bootstrapping? {}, {} nodes, {} chain tables, {} chains, {} targets",
           ops.size(),
           nameof::nameof_short_type<Op>(),
           fmt::ptr(&ops),
           routingInfo->raw()->routingInfoVersion,
           routingInfo->raw()->bootstrapping,
           routingInfo->raw()->nodes.size(),
           routingInfo->raw()->chainTables.size(),
           routingInfo->raw()->chains.size(),
           routingInfo->raw()->targets.size());

  // 精简表已按链缓存服务目标，常规路径无需逐项查节点。
  auto &chains = completeRoutingInfo->slimRoutingInfo.chains;
  // 本轮共享策略实例，按选项决定是否允许任意副本。
  auto targetSelectionStrategy = TargetSelectionStrategy::create(options);
  const auto &trafficZone = options.trafficZone;
  // 区域约束作用于节点，同一节点上的目标共用匹配规则。
  auto selectNodeInTrafficZone = flat::selectNodeByTrafficZone(trafficZone);

  // 指针列表只借用调用者的操作，便于直接回填结果。
  std::vector<Op *> targetedOps;
  targetedOps.reserve(ops.size());

  // 同一轮以同一个毫秒时间点判断所有目标的冷却状态。
  auto nowMs = static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::milliseconds>(UtcClock::now().time_since_epoch()).count());
  // 把配置的秒数换算成与失败记录一致的毫秒数。
  auto cooldownMs = static_cast<uint64_t>(requestCtx.clientConfig.retry().cooldown_secs_after_failure()) * 1000;

  // 每项独立选路，单条链异常不阻塞其余操作。
  for (size_t opIndex = 0; opIndex < ops.size(); opIndex++) {
    auto op = ops[opIndex];
    // 重试仍以原始链号为准，具体副本可以重新选择。
    auto chainId = op->routingTarget.chainId;

    // 在当前版本的精简表定位该链。
    auto it = chains.find(chainId);
    // 缺少精简链时只标记这一项，留给外层决定是否重试。
    if (UNLIKELY(it == chains.end())) {
      XLOGF(ERR,
            "Cannot find chain info with id {}, routing version {}",
            chainId,
            routingInfo->raw()->routingInfoVersion);
      op->setErrorCode(Status(StorageClientCode::kRoutingError));
      continue;
    }

    auto &slimChain = it->second;
    // 默认直接借用快照中的有序列表，过滤时再切换到临时列表。
    auto servingTargets = &slimChain.servingTargets;

    // 只有指定流量区域才需要回查完整节点描述。
    if (UNLIKELY(!trafficZone.empty())) {
      // 每个线程复用自己的筛选空间，后续操作不能持有其中的引用。
      thread_local std::vector<SlimTargetInfo> filteredTargets;
      // 清掉上一项的副本，保留已分配容量。
      filteredTargets.clear();

      // 区分节点信息损坏和该区域恰好没有副本。
      bool hasError = false;
      // 遍历当前链的服务副本，逐个应用区域限制。
      for (const auto &targetInfo : *servingTargets) {
        // 用目标绑定的节点号取出区域判定所需信息。
        auto nodeInfo = getNodeInfo(routingInfo, targetInfo.nodeId);
        // 节点校验失败先记下异常，再继续检查其他成员。
        if (!nodeInfo) {
          hasError = true;
          continue;
        };

        // 区域不匹配只排除这个目标，不视为表项损坏。
        if (!selectNodeInTrafficZone(*nodeInfo)) {
          XLOGF(DBG5,
                "Target {} on {}@{} is skipped since its host {} is filtered out: {}",
                targetInfo.targetId,
                slimChain.chainId,
                slimChain.version,
                targetInfo.nodeId,
                *nodeInfo);
          continue;
        }

        // 通过区域检查的目标仍按链顺序排列。
        filteredTargets.push_back(targetInfo);
      }
      // 任何节点解析失败都会使本项放弃部分筛选结果。
      if (hasError) {
        op->setErrorCode(Status(StorageClientCode::kRoutingError));
        continue;
      }
      // 后续冷却判断和指定目标查找都受区域限制。
      servingTargets = &filteredTargets;
    }

    // 只有可任选副本的策略才按近期失败剔除目标，避免改变固定位置的含义。
    if (targetSelectionStrategy->selectAnyTarget()) {
      // 另用线程局部空间保存可达目标，避免覆盖正在遍历的区域候选。
      thread_local std::vector<SlimTargetInfo> reachableTargets;
      // 本项开始时不能沿用前一条链的可达列表。
      reachableTargets.clear();

      // Track the cooldown target with the oldest most-recent failure, i.e. the least
      // recently failed target, as the best probe candidate when all targets are in
      // cooldown. Probe failures refresh lastFailTimeMs, so probing naturally rotates
      // across the chain's targets over time.
      // 暂借候选元素的地址，全部冷却时再复制探测对象。
      const SlimTargetInfo *leastRecentlyFailedTarget = nullptr;
      // 用无符号整数上限作初值，寻找上次失败距今最久的目标。
      uint64_t oldestLastFailTimeMs = std::numeric_limits<uint64_t>::max();

      // 逐个检查已通过服务状态和区域过滤的候选。
      for (const auto &targetInfo : *servingTargets) {
        const auto &[targetId, nodeId] = targetInfo;
        // 失败记录按目标、链和链版本隔离，链变更后不会继承旧版本的冷却。
        auto targetOnChain = std::make_tuple(targetId, slimChain.chainId, slimChain.version);

        // Skip the target if it is within the cooldown period after crossing the failure threshold
        // 重试器按此键汇总暂不可用的目标，同一次调用的一轮内只为每个目标累计一次失败。
        auto stateIter = targetFailureState_.find(targetOnChain);
        // 未触发冷却的目标按已到期处理。
        uint64_t expiryTimeMs = 0;
        uint64_t lastFailTimeMs = 0;
        // 只有达到失败阈值并记录了起点才进入冷却计算。
        if (stateIter != targetFailureState_.end() && stateIter->second.cooldownStartTimeMs != 0) {
          // 失败次数再次达到阈值可重设冷却起点，最近失败时间另用于探测排序。
          expiryTimeMs = stateIter->second.cooldownStartTimeMs + cooldownMs;
          lastFailTimeMs = stateIter->second.lastFailTimeMs;
        }
        // 到期时即可重新入选，只有尚未到期才暂时排除。
        if (expiryTimeMs > nowMs) {
          WARNLOGF_IF(DBG5,
                      opIndex < 100,
                      "Target {} on {}@{} should be skipped if possible since its host {} cannot be reached",
                      targetId,
                      slimChain.chainId,
                      slimChain.version,
                      nodeId);
          // 比较最近失败时刻，相同时保留链中先遇到的副本。
          if (lastFailTimeMs < oldestLastFailTimeMs) {
            oldestLastFailTimeMs = lastFailTimeMs;
            // 记录与最早时间戳对应的候选，供全链冷却时探测。
            leastRecentlyFailedTarget = &targetInfo;
          }
        } else {
          // 未触发冷却或窗口已到期的目标可参加本轮选择。
          reachableTargets.push_back({targetId, nodeId});
        }
      }

      // A fail-fast op should still make one real attempt per user request. On the initial
      // round, probe a cooldown target when every serving target is cooling down; after that
      // attempt fails, exclude cooldown targets so the retry round returns kChainUnavailable.
      // 快速失败项从第二轮起不再探测冷却中的副本，若无其他候选就报链不可用。
      if (!reachableTargets.empty() || (op->failFastIfChainUnavailable && requestCtx.retryCount > 0)) {
        WARNLOGF_IF(DBG5,
                    opIndex < 100 && reachableTargets.size() < servingTargets->size(),
                    "Found {}/{} reachable targets on the chain: {}",
                    reachableTargets.size(),
                    servingTargets->size(),
                    slimChain);
        // 切换到过滤结果，空列表将在下面产生链不可用错误。
        servingTargets = &reachableTargets;
      // 全部冷却且允许探测时仅放行一个候选。
      } else if (leastRecentlyFailedTarget != nullptr) {
        // All serving targets are in cooldown: probe the least recently failed target (the one
        // with the oldest most-recent failure) instead of blindly rotating over all cooldown targets.
        WARNLOGF_IF(DBG5,
                    opIndex < 100,
                    "All serving targets on the chain in cooldown, probing least recently failed target {} "
                    "(last failure {}ms ago): {}",
                    leastRecentlyFailedTarget->targetId,
                    nowMs - oldestLastFailTimeMs,
                    slimChain);
        // 复制探测目标，避免策略再次选到其他冷却成员。
        reachableTargets.push_back(*leastRecentlyFailedTarget);
        servingTargets = &reachableTargets;
      // 没有可探测成员时保留原来的空候选表。
      } else {
        WARNLOGF_IF(DBG5, opIndex < 100, "All serving targets on the chain not reachable: {}", slimChain);
      }
    }

    // 无候选时不能调用需要链头或链尾的选择策略。
    if (UNLIKELY(servingTargets->empty())) {
      WARNLOGF_IF(DBG5,
                  opIndex < 100,
                  "All targets on chain {}@{} not serving/reachable or not in traffic zone ({}): {}",
                  slimChain.chainId,
                  slimChain.version,
                  options.trafficZone,
                  slimChain);
      // 写回链不可用，让快速失败规则与普通重试作区分。
      op->setErrorCode(Status(StorageClientCode::kChainUnavailable));
      continue;
    }

    // If the op has a preferred target, find it directly instead of using the strategy.
    // 显式指定目标时仍须满足前面的可用性约束。
    if (op->preferredTargetId) {
      // 即使全部副本都在冷却，也只能在刚才放行的候选中查找指定目标。
      auto found = std::find_if(servingTargets->begin(), servingTargets->end(), [&](const SlimTargetInfo &t) {
        return t.targetId == *op->preferredTargetId;
      });
      // 候选非空却缺少指定目标时报路由错误，与上面的空候选分支区分。
      if (found == servingTargets->end()) {
        XLOGF(WARN,
              "Preferred target {} not found in {}/{} serving targets on {}@{}: {}",
              *op->preferredTargetId,
              servingTargets->size(),
              slimChain.totalNumTargets,
              slimChain.chainId,
              slimChain.version,
              slimChain);
        op->setErrorCode(Status(StorageClientCode::kRoutingError));
        continue;
      }
      // 把链版本、路由版本与副本一起写回，供发包和重试核对。
      op->setRoutingTarget(slimChain.version, slimChain.routingInfoVer, *found);
    // 没有指定目标时交给本轮策略选择。
    } else {
      // 传入链号和有序候选，策略可按链或位置决定落点。
      auto selectedTarget = targetSelectionStrategy->selectTarget(slimChain.chainId, *servingTargets);

      // 策略失败时保留其具体错误，跳过本轮发送。
      if (UNLIKELY(!selectedTarget)) {
        XLOGF(WARN,
              "Unable to select a routing target from {}/{} serving targets on {}@{}, selection mode {}: {}",
              servingTargets->size(),
              slimChain.totalNumTargets,
              slimChain.chainId,
              slimChain.version,
              toStringView(options.mode),
              slimChain);
        op->setErrorCode(Status(selectedTarget.error()));
        continue;
      }

      // 组合操作会将选中的路由同步给子项。
      op->setRoutingTarget(slimChain.version, slimChain.routingInfoVer, *selectedTarget);
    }
    XLOGF(DBG7,
          "Selected routing target for operation {} {}: {}",
          nameof::nameof_short_type<Op>(),
          fmt::ptr(op),
          op->routingTarget);

    // 仅把已写好路由的原操作指针交给分批阶段。
    targetedOps.push_back(op);
  }

  // 返回顺序仍与输入中成功选路的相对顺序一致。
  return targetedOps;
}

// 按涉及的链逐条复核版本，全局路由变化不一定使本批失效。
template <OpType Op>
bool isLatestRoutingInfo(std::shared_ptr<hf3fs::client::RoutingInfo const> currentRoutingInfo,
                         const std::vector<Op *> &ops) {
  // 批内可能混有多条链，须逐项验证。
  for (const auto op : ops) {
    auto chainId = op->routingTarget.chainId;
    auto chainVer = op->routingTarget.chainVer;
    // 按选路时的链号查询发送前所见的快照。
    auto currentChainInfo = getChainInfo(currentRoutingInfo, hf3fs::flat::ChainId(chainId));
    // 缺链或版本变化都要求放弃这批旧路由。
    if (!currentChainInfo || currentChainInfo->chainVersion != chainVer) return false;
  }
  // 全部链版本吻合才允许沿用原来的分批结果。
  return true;
}

// 分传输方式、请求和用户统计完成量，并累计本次用户调用的字节数。
static void reportTxMetrics(ClientRequestContext &requestCtx,
                            size_t totalNumChunks,
                            size_t totalDataLen,
                            const monitor::TagSet &rdmaTxTagSet,
                            size_t rdmaTxOps,
                            size_t rdmaTxBytes,
                            const monitor::TagSet &inlineTxTagSet,
                            size_t inlineTxOps,
                            size_t inlineTxBytes) {
  // Skip xmit types with no completed ops: zero-valued samples are no-ops for the counters and
  // only pollute the distributions, while each addSample pays a recorder hash map lookup.
  // 有已完成的远程传输项才记录该方式的分布与总量。
  if (rdmaTxOps > 0) {
    ops_per_request.addSample(rdmaTxOps, rdmaTxTagSet);
    bytes_per_request.addSample(rdmaTxBytes, rdmaTxTagSet);
    num_completed_ops.addSample(rdmaTxOps, rdmaTxTagSet);
    data_payload_bytes.addSample(rdmaTxBytes, rdmaTxTagSet);
  }

  // 内联项单独计数，避免把随响应携带的字节计入远程传输。
  if (inlineTxOps > 0) {
    ops_per_request.addSample(inlineTxOps, inlineTxTagSet);
    bytes_per_request.addSample(inlineTxBytes, inlineTxTagSet);
    num_completed_ops.addSample(inlineTxOps, inlineTxTagSet);
    data_payload_bytes.addSample(inlineTxBytes, inlineTxTagSet);
  }

  // the client throughput and iops
  // 按请求标签汇总块数和数据量，不再细分传输方式。
  num_processed_chunks.addSample(totalNumChunks, requestCtx.requestTagSet);
  data_payload_bytes.addSample(totalDataLen, requestCtx.requestTagSet);

  // the throughput and iops of each user
  // 同一批完成量还按用户归集，供观察各用户吞吐。
  num_processed_chunks_per_user.addSample(totalNumChunks, requestCtx.userTagSet);
  data_payload_bytes_per_user.addSample(totalDataLen, requestCtx.userTagSet);

  // the bandwidth of each user call
  // 一次用户调用可拆成多批，收尾时使用累计字节数。
  requestCtx.userCallBytes += totalDataLen;
}

/* Helper functions for building requests */

// 把调试开关编码成服务端识别的请求位。
uint32_t buildFeatureFlagsFromOptions(const DebugOptions &debugOptions) {
  // 默认不绕过任何数据路径。
  uint32_t featureFlags = 0;
  // 允许服务端跳过磁盘操作，调试结果不能据此证明已落盘。
  if (debugOptions.bypass_disk_io()) BITFLAGS_SET(featureFlags, hf3fs::storage::FeatureFlags::BYPASS_DISKIO);
  // 独立控制是否绕过远程数据传输。
  if (debugOptions.bypass_rdma_xmit()) BITFLAGS_SET(featureFlags, hf3fs::storage::FeatureFlags::BYPASS_RDMAXMIT);
  return featureFlags;
}

// 写请求在通用调试位之外还可声明跳过去重。
uint32_t buildFeatureFlagsFromOptions(const WriteOptions &options) {
  // 保留磁盘和传输旁路选项。
  auto featureFlags = buildFeatureFlagsFromOptions(options.debug());
  // 只有显式开启才向服务端传递跳过去重标志。
  if (options.skipDeduplication()) BITFLAGS_SET(featureFlags, hf3fs::storage::FeatureFlags::SKIP_DEDUPLICATION);
  return featureFlags;
}

// 提供通用组包入口，各类实际载荷由下方显式特化填充。
template <OpType Op, typename BatchReq, typename Options>
BatchReq buildBatchRequest(const ClientRequestContext &requestCtx,
                           const ClientId &clientId,
                           std::atomic_uint64_t &nextRequestId,
                           const StorageClient::Config &config,
                           const Options &options,
                           const flat::UserInfo &userInfo,
                           const std::vector<Op *> &ops) {
  boost::ignore_unused(clientId, nextRequestId, requestCtx, config, options, userInfo, ops);
  // 未命中特化时只构造默认请求，不会自动复制操作列表。
  return BatchReq();
}

// ReadIO

// 把同批读操作按原顺序编码，响应结果将按这个次序回填。
static hf3fs::storage::BatchReadReq buildReadRequest(const ClientRequestContext &requestCtx,
                                                     const ClientId &clientId,
                                                     std::atomic_uint64_t &nextRequestId,
                                                     ChecksumType checksumType,
                                                     uint32_t featureFlags,
                                                     const flat::UserInfo &userInfo,
                                                     const std::vector<ReadIO *> &ops,
                                                     size_t maxInlineReadBytes) {
  // 协议载荷与客户端操作分开保存，不转移用户缓冲区所有权。
  std::vector<hf3fs::storage::ReadIO> payloads;
  payloads.reserve(ops.size());

  // 原子领取本次发包的编号，重组读批时会重新编号。
  hf3fs::storage::RequestId requestId(nextRequestId.fetch_add(1));
  // 客户端标识和请求号共同标记整批读。
  hf3fs::storage::MessageTag tag{clientId, requestId};

  size_t requestedBytes = 0;
  // 累加请求长度，选传输方式时尚不知道实际短读量。
  for (auto &op : ops) requestedBytes += op->length;

  // 记录内联项数，用于判断整批能否声明单一传输方式。
  size_t numInlineXmitOps = 0;
  // 阈值为零时禁用小批转换，否则总长度等于阈值也可内联。
  bool inlineSmallPayload = maxInlineReadBytes > 0 && maxInlineReadBytes >= requestedBytes;

  // 每个操作都要留下本次传输方式，供响应解包使用。
  for (auto &op : ops) {
    // 内联项保留空远端描述符。
    net::RDMARemoteBuf rdmabuf;

    // 把批号写回原操作，方便对应本次尝试。
    op->requestId = requestId;
    // 无注册缓冲区必须内联，小批也可主动改走内联。
    op->inlineXmit = op->buffer == nullptr || inlineSmallPayload;

    // 内联读随响应返回数据，无需暴露目标地址。
    if (op->inlineXmit) {
      numInlineXmitOps++;
    // 非内联读只向对端描述允许写入的子区间。
    } else {
      // 这里计算的是注册区内的字节偏移，与块内偏移独立。
      size_t offset = op->data - op->buffer->data();
      // 将目标起点和请求长度限定在本次远端描述中。
      rdmabuf = op->buffer->toRemoteBuf(offset, op->length);
    }

    // 服务端用带版本的链号和块号共同定位数据。
    hf3fs::storage::GlobalKey key{op->routingTarget.getVersionedChainId(), op->chunkId};
    // 清除调用方残留的拉取位，后续准备好接收票据后再按需设置。
    const auto readFlags = op->readFlags & ~ReadFlags::RDMAPULL;
    // 保持请求下标稳定，拉取目的编号也依赖这个位置。
    payloads.push_back({op->offset, op->length, std::move(key), rdmabuf, readFlags});
  }

  // 此处采集请求量，完成统计另按实际返回长度计算。
  bytes_per_request.addSample(requestedBytes, requestCtx.requestTagSet);
  ops_per_request.addSample(ops.size(), requestCtx.requestTagSet);

  // 没有内联项时标记整批使用远程传输。
  if (numInlineXmitOps == 0) {
    BITFLAGS_SET(featureFlags, hf3fs::storage::FeatureFlags::RDMAXMIT_ONLY);
  // 全部内联才标记纯内联，混合批不设置这两个专用位。
  } else if (numInlineXmitOps == ops.size()) {
    BITFLAGS_SET(featureFlags, hf3fs::storage::FeatureFlags::INLINEXMIT_ONLY);
  }

  // 将载荷移交给请求，连同用户身份和校验选项一起发送。
  return hf3fs::storage::BatchReadReq{std::move(payloads),
                                      tag,
                                      requestCtx.retryCount,
                                      userInfo,
                                      featureFlags,
                                      checksumType,
                                      requestCtx.debugFlags};
}

// QueryLastChunkOp

// 将末块查询按链版本和块号范围组成一个只读请求。
template <>
typename hf3fs::storage::QueryLastChunkReq buildBatchRequest(const ClientRequestContext &requestCtx,
                                                             const ClientId &clientId,
                                                             std::atomic_uint64_t &nextRequestId,
                                                             const StorageClient::Config &config,
                                                             const ReadOptions &options,
                                                             const flat::UserInfo &userInfo,
                                                             const std::vector<QueryLastChunkOp *> &ops) {
  boost::ignore_unused(config);

  // 每个查询范围占一个响应位置。
  std::vector<hf3fs::storage::QueryLastChunkOp> payloads;
  payloads.reserve(ops.size());

  // 为本批查询领取新的请求号。
  hf3fs::storage::RequestId requestId(nextRequestId.fetch_add(1));
  hf3fs::storage::MessageTag tag{clientId, requestId};

  // 依次把同一批号关联到各个范围查询。
  for (auto &op : ops) {
    op->requestId = requestId;
    // 每项携带自己的链版本，同一节点可以服务多条链。
    payloads.push_back({op->routingTarget.getVersionedChainId(), op->range});
  }

  // 统计范围查询数，实际命中块数由服务端决定。
  ops_per_request.addSample(ops.size(), requestCtx.requestTagSet);

  // 只带读路径支持的调试位。
  uint32_t featureFlags = buildFeatureFlagsFromOptions(options.debug());
  // 批级消息标签用于关联这次末块查询。
  return hf3fs::storage::QueryLastChunkReq{payloads,
                                           tag,
                                           requestCtx.retryCount,
                                           userInfo,
                                           featureFlags,
                                           requestCtx.debugFlags};
}

// RemoveChunksOp

// 范围删除逐项保留更新身份和条件，允许重试时重新分批。
template <>
typename hf3fs::storage::RemoveChunksReq buildBatchRequest(const ClientRequestContext &requestCtx,
                                                           const ClientId &clientId,
                                                           std::atomic_uint64_t &nextRequestId,
                                                           const StorageClient::Config &config,
                                                           const WriteOptions &options,
                                                           const flat::UserInfo &userInfo,
                                                           const std::vector<RemoveChunksOp *> &ops) {
  boost::ignore_unused(nextRequestId, config);

  // 删除条件随每条范围载荷发送。
  std::vector<hf3fs::storage::RemoveChunksOp> payloads;
  payloads.reserve(ops.size());

  // 按当前批序列化已分配更新通道的操作。
  for (auto &op : ops) {
    // 沿用操作自己的请求号和通道，供服务端识别重复更新。
    hf3fs::storage::MessageTag tag{clientId, op->requestId, op->routingTarget.channel};
    // 除链版本和范围外，还传递重试轮次、预期标签与访问时间限制。
    payloads.push_back({.vChainId = op->routingTarget.getVersionedChainId(),
                        .chunkIdRange = op->range,
                        .tag = tag,
                        .retryCount = requestCtx.retryCount,
                        .flags = op->flags,
                        .expectedTag = op->expectedEtag,
                        .maxAccessTimestamp = op->maxAccessTimestamp});
  }

  // 计数单位是提交的删除操作，并非实际删除的块数。
  ops_per_request.addSample(ops.size(), requestCtx.requestTagSet);

  // 删除请求沿用写路径的调试和去重选项。
  uint32_t featureFlags = buildFeatureFlagsFromOptions(options);
  // 用户身份对本批所有删除条件生效。
  return hf3fs::storage::RemoveChunksReq{payloads, userInfo, featureFlags, requestCtx.debugFlags};
}

// TruncateChunkOp

// 按项编码截断参数和重试身份，保留各块独立的更新结果。
template <>
typename hf3fs::storage::TruncateChunksReq buildBatchRequest(const ClientRequestContext &requestCtx,
                                                             const ClientId &clientId,
                                                             std::atomic_uint64_t &nextRequestId,
                                                             const StorageClient::Config &config,
                                                             const WriteOptions &options,
                                                             const flat::UserInfo &userInfo,
                                                             const std::vector<TruncateChunkOp *> &ops) {
  boost::ignore_unused(nextRequestId, config);

  // 截断载荷与原操作一一对应。
  std::vector<hf3fs::storage::TruncateChunkOp> payloads;
  payloads.reserve(ops.size());

  // 逐块生成可由服务端独立识别的更新。
  for (auto &op : ops) {
    // 通道和请求号由发送前的分配阶段提供，组包时不重新领取。
    hf3fs::storage::MessageTag tag{clientId, op->requestId, op->routingTarget.channel};
    // 将目标链版本、块信息及本轮重试次数一起交给服务端。
    payloads.push_back({op->routingTarget.getVersionedChainId(),
                        op->chunkId,
                        op->chunkLen,
                        op->chunkSize,
                        op->onlyExtendChunk,
                        tag,
                        requestCtx.retryCount});
  }

  // 记录本次发出的截断项数。
  ops_per_request.addSample(ops.size(), requestCtx.requestTagSet);

  // 截断同样受写侧去重开关控制。
  uint32_t featureFlags = buildFeatureFlagsFromOptions(options);
  // 把各项更新和公共用户信息封装为一次调用。
  return hf3fs::storage::TruncateChunksReq{payloads, userInfo, featureFlags, requestCtx.debugFlags};
}

// ListChunksOp
// 编码块列表查询，同时保留块号和时间两个筛选维度。
template <>
typename hf3fs::storage::ListChunksReq buildBatchRequest(const ClientRequestContext &requestCtx,
                                                         const ClientId &clientId,
                                                         std::atomic_uint64_t &nextRequestId,
                                                         const StorageClient::Config &config,
                                                         const ReadOptions &options,
                                                         const flat::UserInfo &userInfo,
                                                         const std::vector<ListChunksOp *> &ops) {
  boost::ignore_unused(config);

  // 为每个查询范围保留独立载荷。
  std::vector<hf3fs::storage::ListChunksOp> payloads;
  payloads.reserve(ops.size());

  // 列表查询共用一个新批号，无需更新通道。
  hf3fs::storage::RequestId requestId(nextRequestId.fetch_add(1));
  hf3fs::storage::MessageTag tag{clientId, requestId};

  // 依次关联原操作与本次列表请求。
  for (auto &op : ops) {
    op->requestId = requestId;
    // 将时间范围与块号范围同时绑定到选中的链版本。
    payloads.push_back({op->routingTarget.getVersionedChainId(), op->range, op->timestampRange});
  }

  // 统计查询条数，不随返回列表的大小变化。
  ops_per_request.addSample(ops.size(), requestCtx.requestTagSet);

  // 从读选项提取这批查询的调试标志。
  uint32_t featureFlags = buildFeatureFlagsFromOptions(options.debug());
  // 将公共标签与逐项筛选条件一同发送。
  return hf3fs::storage::ListChunksReq{payloads,
                                       tag,
                                       requestCtx.retryCount,
                                       userInfo,
                                       featureFlags,
                                       requestCtx.debugFlags};
}

// 收尾远程拉取并核对实际写入布局，防止把错误目的区间当作成功读。
CoTryTask<void> finishBatchReadRDMAPull(std::optional<net::RDMAPullReceiver::Ticket> &ticket,
                                        BatchReadRsp &rsp,
                                        std::span<const uint32_t> pullDestinationIds,
                                        Duration reclaimTimeout) {
  // 没有接收票据时无需执行拉取协议收尾。
  if (!ticket) {
    co_return Void{};
  }
  // 已申请拉取却缺少响应描述，不能按普通读继续解包。
  if (UNLIKELY(!rsp.rdmaPull.valid())) {
    // 等待取消和资源回收流程后再报告协议错误。
    co_await ticket->cancelAndTakeOwned(reclaimTimeout);
    co_return makeError(StorageClientCode::kProtocolMismatch, "batchRead RDMA pull response is missing");
  }
  // 由票据校验远端完成信息并取回接收结果。
  auto data = ticket->finish(rsp.rdmaPull);
  // 接收未成功时不再用响应长度推断有效数据。
  CO_RETURN_ON_ERROR(data);

  // 按服务端返回的实际长度重建应当写入的区间。
  std::vector<net::RDMAPullDestinationSpan> expected;
  expected.reserve(pullDestinationIds.size());
  // 只检查发包时选为拉取目的地的请求下标。
  for (auto index : pullDestinationIds) {
    // 结果数组须由调用方先核对数量，才能按原下标访问。
    const auto &lengthInfo = rsp.results[index].lengthInfo;
    // 失败和零字节读都不应占用传输区间。
    if (lengthInfo && *lengthInfo != 0) {
      // 每项目的区间从自身起点开始，短读只覆盖实际返回的字节。
      expected.push_back({index, 0, *lengthInfo});
    }
  }
  // 目的编号、顺序、偏移或长度不一致都视为协议不匹配。
  if (UNLIKELY(data->destinations != expected)) {
    co_return makeError(StorageClientCode::kProtocolMismatch, "batchRead RDMA pull destination layout mismatch");
  }
  // 只有布局吻合才允许后续逐项发布结果。
  co_return Void{};
}

/* Helper functions for rpc communication */

// 此别名描述单地址签名，下面的调用实际将地址列表传给模板参数 Method。
template <typename Req, typename Rsp>
using MessengerMethod = CoTryTask<Rsp> (StorageMessenger::*)(const hf3fs::net::Address &,
                                                             const Req &,
                                                             const net::UserRequestOptions *,
                                                             serde::Timestamp *);

// 在调用消息层前检查取消与地址，调用后按传输方式记录耗时。
template <typename Req, typename Rsp, auto Method>
CoTryTask<Rsp> StorageClientImpl::callMessengerMethod(StorageMessenger &messenger,
                                                      ClientRequestContext &requestCtx,
                                                      const hf3fs::flat::NodeInfo &nodeInfo,
                                                      const Req &request) {
  // 同时选出监控标签和在途计数下标，保持两个统计维度一致。
  auto [xmitTypeTagSet, xmitType] = [&]() -> std::pair<const monitor::TagSet &, XmitType> {
    // 只对协议中含特性位的请求读取传输标志。
    if constexpr (requires { request.featureFlags; }) {
      // 纯远程批归入远程传输计数。
      if (BITFLAGS_CONTAIN(request.featureFlags, hf3fs::storage::FeatureFlags::RDMAXMIT_ONLY))
        return {requestCtx.rdmaTxTagSet, XmitType::RDMA};
      // 纯内联批单独统计，避免与混合传输混淆。
      if (BITFLAGS_CONTAIN(request.featureFlags, hf3fs::storage::FeatureFlags::INLINEXMIT_ONLY))
        return {requestCtx.inlineTxTagSet, XmitType::Inline};
      // 有特性字段但未声明单一方式时归入混合批。
      return {requestCtx.mixedTxTagSet, XmitType::Mixed};
    }
    // 没有特性字段的消息按内联统计。
    return {requestCtx.inlineTxTagSet, XmitType::Inline};
  }();

  // log the waiting time before communication starts
  // 在真正通信前结算本轮排队时间。
  requestCtx.logWaitingTime(xmitTypeTagSet);

  // 用作用域记录调用耗时，提前返回也会结束采样。
  monitor::ScopedLatencyWriter latencyWriter(request_latency, xmitTypeTagSet);
  // 按方法和传输方式增加在途数，离开协程作用域时自动扣回。
  monitor::ScopedCounterWriter inflightRequests(
      inflight_requests,
      atomic_inflight_requests[static_cast<size_t>(requestCtx.methodType)][static_cast<size_t>(xmitType)].value,
      1 /*value*/,
      xmitTypeTagSet);

  net::UserRequestOptions options;
  // 批量路径把本轮退避额度用作每次 RPC 的超时，批内顺序调用各自使用完整额度。
  options.timeout = requestCtx.requestTimeout;
  // 网络层的发送重试参数与操作级重试轮数分别控制。
  options.sendRetryTimes = 1;
  // 消息层根据是否仍暴露未受保护的远端缓冲区决定超时后是否关闭连接。
  // Messenger owns timeout fencing, including the protected RDMA pull protocol.

  // 上游已经取消时停止发包，让重试循环把该项移出待办集。
  if (auto reqInfo = RequestInfo::get(); reqInfo && reqInfo->canceled()) {
    XLOGF(WARN, "Request {} {} canceled", reqInfo->describe(), fmt::ptr(&request));
    co_return makeError(StorageClientCode::kRequestCanceled);
  }

  // All addresses of this node: the net layer picks a healthy one and fails over.
  // 收集节点公布的全部 RDMA 地址，健康检查与端点切换留给网络层。
  auto address = messenger.selectAddresses(nodeInfo);
  // 没有匹配接口时直接返回专用错误，尚未提交消息。
  if (UNLIKELY(address.empty())) {
    XLOGF(DBG1, "No RDMA interface found on node: {:?}", nodeInfo);
    co_return makeError(StorageClientCode::kNoRDMAInterface);
  }

  // 时间戳由消息层回填，供成功响应分解耗时。
  serde::Timestamp timestamp;
  // 正常路径等待消息方法结束，调试路径可模拟通信错误。
  auto response =
      FAULT_INJECTION_POINT(requestCtx.debugFlags.injectClientError(),
                            makeError(StorageClientCode::kCommError),
                            (co_await std::invoke(Method, messenger, address, request, &options, &timestamp)));

  // 实际耗时超过本轮超时两倍时记录慢调用，不据此覆盖返回状态。
  XLOGF_IF(WARN,
           latencyWriter.getElapsedTime() > requestCtx.requestTimeout * 2,
           "Latency higher than expected, request: {}, timeout: {}, latency: {}, host: {}, address: {}",
           fmt::ptr(&request),
           requestCtx.requestTimeout,
           Duration(latencyWriter.getElapsedTime()).asMs(),
           nodeInfo.app.hostname,
           address);

  // 仅在收到成功响应时使用回填的分段时间戳。
  if (response) {
    inflight_time.addSample(timestamp.inflightLatency(), xmitTypeTagSet);
    server_latency.addSample(timestamp.serverLatency(), xmitTypeTagSet);
    network_latency.addSample(timestamp.networkLatency(), xmitTypeTagSet);
  // 消息失败保留原始状态，供上层批量回填。
  } else {
    auto code = response.error().code();
    // 连接超时、调用超时和发送失败额外记录端点，当前层不重新选链。
    if (code == RPCCode::kConnectTimeout || code == RPCCode::kTimeout || code == RPCCode::kSendFailed) {
      // Endpoint failover is handled inside the net layer (per-address health).
      XLOGF(WARN, "Endpoint failure for NodeId({}) at address {}", nodeInfo.app.nodeId, address);
    }
    XLOGF(ERR,
          "Call messenger error: {}, {} request: {}, usercall: #{}, timeout: {}, latency: {}, host: {}, address: {}",
          response.error(),
          nameof::nameof_short_type<Req>(),
          fmt::ptr(&request),
          requestCtx.userCallId,
          requestCtx.requestTimeout,
          Duration(latencyWriter.getElapsedTime()).asMs(),
          nodeInfo.app.hostname,
          address);
  }

  // 将响应或错误原样交给批处理层。
  co_return response;
}

// 发送前检查数据区间与单项上限，可选检查不同操作是否覆盖同一内存。
template <IOType IO>
bool validateDataRange(const std::vector<IO *> &ios, size_t maxDataLen, bool checkOverlappingBuffers) {
  // 复制指针再排序，保持调用方操作顺序和结果下标不变。
  std::vector<IO *> sortedIOs(begin(ios), end(ios));

  // 只有检查重叠才需要按内存起点排序。
  if (checkOverlappingBuffers) {
    std::sort(begin(sortedIOs), end(sortedIOs), [](const IO *a, const IO *b) { return a->data < b->data; });
  }

  // 首项没有前驱，后续只需比较相邻区间。
  IO *lastIO = nullptr;

  // 逐项校验，任一非法区间都会阻止整组发送。
  for (size_t ioIndex = 0; ioIndex < sortedIOs.size(); ioIndex++) {
    auto io = sortedIOs[ioIndex];
    // 组合读写在调用前已展开，字节上限逐个约束子项。
    auto dataLen = io->dataLen();

    // 先确认数据指针与缓冲区边界符合该操作类型的约束。
    if (!io->validateDataRange()) {
      // 统一写回参数错误，避免其他项留下似乎已发送的状态。
      setErrorCodeOfOps(sortedIOs, Status(StorageClientCode::kInvalidArg));
      return false;
    }

    // 单项超过限制时不会在这里拆分数据。
    if (dataLen > maxDataLen) {
      XLOGF(ERR,
            "#{}/{} Data length of {} operation {} is greater than max value {}",
            ioIndex + 1,
            ios.size(),
            nameof::nameof_short_type<IO>(),
            dataLen,
            maxDataLen);
      // 超长项使整个输入集合失效。
      setErrorCodeOfOps(sortedIOs, Status(StorageClientCode::kInvalidArg));
      return false;
    }

    // 开启重叠检查且当前指针非空时，起点可以紧接前项末尾，但不能落在它之前。
    if (checkOverlappingBuffers && lastIO != nullptr && io->data != nullptr && io->data < lastIO->dataEnd()) {
      XLOGF(ERR,
            "#{}/{} User data overlaps: current data starts at {}, ends at {}, length {}; "
            "last data starts at {}, ends at {}, length {}",
            ioIndex + 1,
            ios.size(),
            fmt::ptr(io->data),
            fmt::ptr(io->dataEnd()),
            io->length,
            fmt::ptr(lastIO->data),
            fmt::ptr(lastIO->dataEnd()),
            lastIO->length);
      // 重叠可能导致并发回填相互覆盖，拒绝整组操作。
      setErrorCodeOfOps(sortedIOs, Status(StorageClientCode::kInvalidArg));
      return false;
    }

    // 保存当前区间作为下一次比较的前驱。
    lastIO = io;
  }

  // 所有区间都合格后才可进入选路。
  return true;
}

// 按节点、可选链号及传输约束分组，再以块数和字节数切批。
template <OpType Op>
std::vector<std::vector<Op *>> buildBatchesFromOps(ClientRequestContext &requestCtx,
                                                   const std::vector<Op *> &ops,
                                                   const size_t maxBatchSize,
                                                   const size_t maxBatchBytes,
                                                   const bool randomShuffle,
                                                   StorageClient::BatchPackingMode packingMode,
                                                   const bool groupByChain = false,
                                                   const bool uniqueChunkIdsPerBatch = false) {
  // 分组键的第二维为零时允许同节点跨链合批。
  using GroupKey = std::pair<NodeId, ChainId>;
  // 为节点和链的组合提供哈希，供分组表使用。
  struct GroupKeyHash {
    // 两个编号都参与散列，键是否相等仍按二元组判断。
    size_t operator()(const GroupKey &key) const { return folly::hash::hash_combine(key.first, key.second); }
  };

  // Use a composite key of (NodeId, ChainId) when groupByChain is true,
  // otherwise use (NodeId, ChainId(0)) to group by node only.
  // 每组保存原操作指针，重排批次不会移动实际操作。
  std::unordered_map<GroupKey, std::vector<Op *>, GroupKeyHash> groupedOps;

  // 逐项取出选路结果，保证每个批次只发往一个节点。
  for (auto op : ops) {
    auto nodeId = op->routingTarget.targetInfo.nodeId;
    // 需要链隔离时使用真实链号，否则统一落入节点下的零号组。
    auto chainId = groupByChain ? ChainId(op->routingTarget.chainId) : ChainId(0);
    // 追加顺序保留组内原始相对次序。
    groupedOps[{nodeId, chainId}].push_back(op);
  }

  // 根据硬上限估算均衡模式下的每批目标负载。
  static auto calcAvgSize = [](size_t total, size_t max) {
    // 上限必须非零，否则无法计算所需批数。
    XLOGF_IF(FATAL, max == 0, "Invalid argument: total {} max {}", total, max);
    // 没有负载的维度沿用配置上限，避免零除。
    if (total == 0) return max;
    // 向上取整求至少需要多少批，先减一避免加法溢出。
    size_t n = 1 + (total - 1) / max;
    // 再把总量均摊到这些批次并向上取整。
    size_t avg = 1 + (total - 1) / n;
    // 均衡目标不能放宽配置的硬限制。
    return std::min(avg, max);
  };

  // Track the number of batches per node for metrics
  // 同一节点可能分多条链和多种传输组，统计时重新合并。
  std::unordered_map<NodeId, size_t> numBatchesPerNode;
  // 最终批列表持有指针数组，实际操作仍由上游持有。
  std::vector<std::vector<Op *>> batches;

  // 每个分组独立切批，不跨目标节点拼接。
  for (const auto &[groupKey, groupOps] : groupedOps) {
    // Partition into inline and non-inline sub-groups to ensure homogeneous batches.
    // This allows inline-only batches to skip concurrency semaphores.
    // 下标零放只能内联的操作，另一组留给其余操作。
    std::array<std::vector<Op *>, 2> xmitGroups;
    // 仅对提供内联判定的操作类型细分传输组。
    if constexpr (requires(Op op) { op.inlineOnly(); }) {
      // 在各自子组内保留操作次序。
      for (auto op : groupOps) {
        xmitGroups[op->inlineOnly() ? 0 : 1].push_back(op);
      }
    // 无传输分类接口的类型全部放入第一组。
    } else {
      xmitGroups[0] = groupOps;
    }

    // 对每个传输子组单独计算均衡目标。
    for (const auto &xmitOps : xmitGroups) {
      // 空组无需生成请求或占用并发配额。
      if (xmitOps.empty()) continue;

      // 点操作计一个块号，范围操作计起止两个块号，组合操作累加各子项的块号数。
      size_t batchChunks = 0;
      size_t batchBytes = 0;
      // 这里统计调度批数，普通写的一批可逐项发出多次 RPC。
      size_t numBatches = 0;
      // 暂存尚未封批的原操作指针。
      std::vector<Op *> batchOps;
      // 仅在要求批内块号唯一时维护已占用块号。
      std::unordered_set<ChunkId> batchChunkIds;

      // 均衡切批按待装入的块号数计算，与范围查询实际命中多少块无关。
      size_t remainingChunks = std::accumulate(xmitOps.begin(), xmitOps.end(), 0ULL, [](size_t s, auto op) {
        return s + op->numChunkIds();
      });
      // 数据字节单独累计，范围操作可能没有数据负载。
      size_t remainingBytes =
          std::accumulate(xmitOps.begin(), xmitOps.end(), 0ULL, [](size_t s, auto op) { return s + op->dataLen(); });
      // 用整组块数确定本组固定的均衡目标。
      size_t avgBatchSize = calcAvgSize(remainingChunks, maxBatchSize);
      // 字节维度也独立估算，任一维度均可触发切批。
      size_t avgBatchBytes = calcAvgSize(remainingBytes, maxBatchBytes);

      // 按原顺序尝试加入下一项，组合操作始终作为整体移动。
      for (size_t opIndex = 0; opIndex < xmitOps.size(); opIndex++) {
        auto op = xmitOps[opIndex];
        // 取出本项会消耗的块数与字节数。
        auto numChunks = op->numChunkIds();
        auto dataLen = op->dataLen();

        // Only materialize the full chunkIds vector when uniqueChunkIdsPerBatch is enabled.
        // 块号列表延迟展开，普通分批只需数量。
        std::vector<ChunkId> opChunkIds;
        bool chunkIdConflict = false;
        // 启用唯一性约束时检查与当前批已收录块号的交集。
        if (uniqueChunkIdsPerBatch) {
          opChunkIds = op->chunkIds();
          // 任一子块重复就让整个操作移到下一批。
          chunkIdConflict = std::any_of(opChunkIds.begin(), opChunkIds.end(), [&](const auto &chunkId) {
            // 这里只检查与已入批操作的冲突，组合内部的重复块由入口校验。
            return batchChunkIds.contains(chunkId);
          });
        }

        // 先假设可加入，随后分别检查容量和均衡条件。
        bool split = false;
        // An oversized atomic operation can occupy an otherwise empty batch.
        // 空批允许接收一个超限的原子操作，避免产生空请求。
        if (!batchOps.empty()) {
          // 先判断已有块数是否超限，再做减法以免无符号下溢。
          const bool exceedsChunkLimit = batchChunks > maxBatchSize || numChunks > maxBatchSize - batchChunks;
          // 同样按剩余字节容量判断，避免直接相加溢出。
          const bool exceedsByteLimit = batchBytes > maxBatchBytes || dataLen > maxBatchBytes - batchBytes;
          // 任一硬限制不足都要在当前项之前封批。
          split = exceedsChunkLimit || exceedsByteLimit;

          // Check balancing only when the next operation fits both hard limits.
          // 只有仍能容纳当前项时才考虑为均衡提前切批。
          if (!split && packingMode == StorageClient::BatchPackingMode::Balanced) {
            // 若加入后达到块数均值且余项无法全部装下，就把当前项留给下一批。
            const bool splitToBalanceChunks =
                batchChunks + numChunks >= avgBatchSize && remainingChunks > maxBatchSize - batchChunks;
            // 字节数达到均值且仍需另一批时也可提前切开。
            const bool splitToBalanceBytes =
                batchBytes + dataLen >= avgBatchBytes && remainingBytes > maxBatchBytes - batchBytes;
            // 两种均衡条件满足其一即可。
            split = splitToBalanceChunks || splitToBalanceBytes;
          }
        }
        // 块号冲突独立于容量限制，同样需要另开一批。
        if (chunkIdConflict || split) {
          // add a batch of ops
          // 移交已收集的指针，当前待加项尚未计入其中。
          batches.emplace_back(std::move(batchOps));
          // 清空移出后的容器及块号集合，下一批重新判断冲突。
          batchOps.clear();
          batchChunkIds.clear();
          // 两种容量从零重新累计。
          batchChunks = 0;
          batchBytes = 0;
          // 此次封批计入当前节点的请求数。
          numBatches++;
        }

        // 确定归属后才登记块号，防止污染上一批。
        if (uniqueChunkIdsPerBatch) {
          batchChunkIds.insert(opChunkIds.begin(), opChunkIds.end());
        }

        // 将当前项加入选定批次，不拆开内部子操作。
        batchOps.push_back(op);
        // 已装入量增加，待装入量同步减少，供下一轮判断是否仍需切批。
        batchChunks += numChunks;
        batchBytes += dataLen;
        remainingChunks -= numChunks;
        remainingBytes -= dataLen;
      }

      // 循环结束时把未触发切分的尾批也交给发送阶段。
      if (!batchOps.empty()) {
        // add the last batch of ops
        batches.emplace_back(std::move(batchOps));
        numBatches++;
      }

      const auto &nodeId = groupKey.first;
      // 按节点合计所有链组和传输组生成的批数。
      numBatchesPerNode[nodeId] += numBatches;
    }
  }

  // 按计划访问的节点记录批数，此时尚未申请发送配额。
  for (const auto &[nodeId, numBatches] : numBatchesPerNode) {
    requests_per_server.addSample(numBatches, requestCtx.requestTagSet);
  }

  // 这三个样本只覆盖本轮成功选路的操作，重试重新分批时会再次采样。
  accessed_servers_per_user_call.addSample(numBatchesPerNode.size(), requestCtx.requestTagSet);
  requests_per_user_call.addSample(batches.size(), requestCtx.requestTagSet);
  ops_per_user_call.addSample(ops.size(), requestCtx.requestTagSet);

  // 允许随机调度时只打乱批次，批内结果位置保持稳定。
  if (randomShuffle) {
    // 各线程独立维护随机引擎，连续调用沿用本线程状态。
    static thread_local std::mt19937 generator;
    std::shuffle(batches.begin(), batches.end(), generator);
  }

  // 返回已分组的指针数组，等待调用方调度。
  return batches;
}

// Queues every slice after the first on the executor, then starts the first slice on the caller.
// Batches within a slice still start inline, so each extra slice costs two executor handoffs:
// one to start it and one to rejoin the caller's executor when it completes.
// 分摊启动批协程的开销，所有分片汇合前调用方须保持借出的批数组有效。
static CoTask<void> dispatchBatchSlices(std::vector<CoTask<bool>> tasks, size_t sliceSize) {
  // 持有当前执行器，供其他分片调度与汇合。
  const folly::Executor::KeepAlive<> executor = co_await folly::coro::co_current_executor;
  // 每个额外分片对应一个绑定执行器的集合任务。
  std::vector<folly::coro::TaskWithExecutor<std::vector<bool>>> otherSlices;
  // 调用处仅在片长非零且任务数超过片长时进入，首片无需排队。
  otherSlices.reserve((tasks.size() - 1) / sliceSize);
  // 跳过首片，按固定步长分配剩余批次。
  for (size_t begin = sliceSize; begin < tasks.size(); begin += sliceSize) {
    const auto first = tasks.begin() + begin;
    // 最后一片不足指定长度时截到任务尾部。
    const auto last = tasks.begin() + std::min(begin + sliceSize, tasks.size());
    // 移交协程所有权，避免同一任务被启动两次。
    std::vector<CoTask<bool>> slice(std::make_move_iterator(first), std::make_move_iterator(last));
    // 片内共同等待，片间可由执行器分开启动。
    otherSlices.push_back(folly::coro::collectAllRange(std::move(slice)).scheduleOn(executor));
  }
  // 原数组只保留由当前协程启动的首片。
  tasks.erase(tasks.begin() + sliceSize, tasks.end());
  // collectAll starts its arguments in order, so the other slices are queued before the caller
  // spends time starting its own slice.
  // 先排入其他分片，再启动首片，两个集合全部完成才返回。
  co_await folly::coro::collectAll(folly::coro::collectAllRange(std::move(otherSlices)),
                                   folly::coro::collectAllRange(std::move(tasks)));
}

// 等待本轮非空批全部结束，忽略各批返回的布尔值，重试器直接检查原操作。
template <OpType Op>
CoTask<void> StorageClientImpl::processBatches(ClientRequestContext &requestCtx,
                                               const std::vector<std::vector<Op *>> &batches,
                                               BatchProcessFunc<Op> processFunc,
                                               const HotLoadOperationConcurrency &config) {
  // Plain tasks start inline: each batch runs until its RPC is in flight before the next batch
  // starts. max_dispatch_slice_size spreads that work.
  // 先收集尚未启动的批协程，随后统一决定并发方式。
  std::vector<CoTask<bool>> tasks;
  tasks.reserve(batches.size());

  // 使用原批下标调用处理函数，即使中间跳过空批也不重新编号。
  for (size_t index = 0; index < batches.size(); index++) {
    const auto &ops = batches[index];
    // 空批没有可用于确定节点的首项。
    if (!ops.empty()) {
      // 分批时已按节点隔离，因此首项代表整个批的目的节点。
      const NodeId &nodeId = ops.front()->routingTarget.targetInfo.nodeId;
      // 创建任务时借用批内指针数组，当前函数会等待它们全部结束。
      tasks.push_back(processFunc(index, nodeId, ops));
    }
  }

  // 输入非空却没有可执行任务意味着分批结果异常。
  XLOGF_IF(DFATAL, tasks.empty() && !batches.empty(), "processBatches: all {} batches are empty", batches.size());

  // 单批直接等待，沿用当前执行器和取消状态。
  if (tasks.size() == 1) {
    // No sibling tasks to cancel or coordinate: retain the caller's executor
    // and cancellation token without allocating a merged cancellation state.
    co_await std::move(tasks.front());
  // 零任务直接结束，多任务才需要选择并发策略。
  } else if (!tasks.empty()) {
    // max_concurrent_batches_per_call: 0 = unlimited, 1 = sequential, N = at most N concurrent.
    // 读取本次调用可同时启动的批数。
    const size_t maxConcurrency = config.effectiveBatchConcurrency();
    // 并发上限为零表示整个任务列表都可同时执行。
    const size_t windowSize = maxConcurrency == 0 ? tasks.size() : maxConcurrency;
    // 分片大小控制一次连续启动多少批，与在途上限分开。
    const size_t sliceSize = config.max_dispatch_slice_size();
    // 禁用分片或需要限制并发时由滑动窗口控制启动。
    if (sliceSize == 0 || windowSize < tasks.size()) {
      // A worker whose batch completes while the caller is still starting batches starts the
      // next one on its own thread, so long calls get some parallel dispatch here too.
      // 窗口中有任务结束后才能补入后续批次。
      co_await folly::coro::collectAllWindowed(std::move(tasks), windowSize);
    // 并发额度足够且超过一片时分散启动开销。
    } else if (tasks.size() > sliceSize) {
      // 将首片之外的启动工作交给当前执行器，并等待所有分片。
      co_await dispatchBatchSlices(std::move(tasks), sliceSize);
    // 所有任务可一次启动时直接汇合，省去窗口协调。
    } else {
      // The call fits in one slice: collectAllRange avoids collectAllWindowed's mutex, whose
      // contended acquisitions when batches complete each cost an extra executor handoff.
      // 等待片内任务各自回填结果，单批返回 false 不会截断其他批。
      co_await folly::coro::collectAllRange(std::move(tasks));
    }
  }
}

// Share result-level fault injection and success accounting with merged queries.
// Query operations retain their existing resultLen() byte-accounting convention.
// 按响应下标写回各项结果，只为成功操作结算流量和归还通道。
template <OpType Op, typename Results>
static void completeBatchRequest(ClientRequestContext &requestCtx,
                                 const std::vector<Op *> &ops,
                                 Results &results,
                                 UpdateChannelAllocator &chanAllocator,
                                 SteadyClock::time_point startTime) {
  // 分别累计两种传输方式实际完成的字节和操作数。
  size_t rdmaTxBytes = 0;
  size_t inlineTxBytes = 0;
  size_t rdmaTxOps = 0;
  size_t inlineTxOps = 0;
  // 总字节与处理块数使用操作自身定义的统计口径。
  size_t totalDataLen = 0;
  size_t totalNumChunks = 0;

  // 在遍历前取好两套标签及记录器，避免每项重复查表。
  const auto &rdmaTxTagSet = requestCtx.rdmaTxTagSet;
  const auto &inlineTxTagSet = requestCtx.inlineTxTagSet;
  auto rdmabuf_bytes_per_operation = bytes_per_operation.getRecoderWithTag(rdmaTxTagSet);
  auto inline_bytes_per_operation = bytes_per_operation.getRecoderWithTag(inlineTxTagSet);

  // 批量暂存要归还的通道编号，离开作用域时交还共享池。
  auto chanBatch = chanAllocator.batch();

  // 调用方已校验结果数量，原批次序就是回填依据。
  for (uint32_t opIdx = 0; opIdx < results.size(); opIdx++) {
    auto &op = ops[opIdx];
    // 借用响应中的元素，稍后把内容移入操作。
    auto &result = results[opIdx];

    // 按结果类型选择可注入错误的状态字段。
    if constexpr (requires { result.statusCode; }) {
      // 独立状态码的结果直接替换状态。
      result.statusCode = FAULT_INJECTION_POINT(requestCtx.debugFlags.injectClientError(),
                                                makeError(StorageClientCode::kRemoteIOError),
                                                result.statusCode);
    // 以长度或错误表示结果的类型通过长度字段模拟失败。
    } else {
      result.lengthInfo = FAULT_INJECTION_POINT(requestCtx.debugFlags.injectClientError(),
                                                makeError(StorageClientCode::kRemoteIOError),
                                                result.lengthInfo);
    }

    // 转移结果后由原操作保存状态，外层据此挑选重试项。
    op->setResult(std::move(result));

    // 服务端返回重复更新码时触发内部异常诊断，不将它计为普通成功。
    XLOGF_IF(DFATAL,
             op->statusCode() == StorageClientCode::kDuplicateUpdate,
             "[BUG] Operation {} {} has an unexpected status code: {}, routing target: {}",
             fmt::ptr(op),
             op->requestId,
             op->statusCode(),
             op->routingTarget);

    // 只有明确成功才计入完成量，失败项的通道由重试逻辑处理。
    if (op->statusCode() == StatusCode::kOK) {
      XLOGF_IF(DBG3,
               requestCtx.retryCount > 0,
               "Operation {} {} with id {} done, #{} retry, routing target: {}, chunk range: {}",
               nameof::nameof_short_type<Op>(),
               fmt::ptr(op),
               op->requestId,
               requestCtx.retryCount,
               op->routingTarget,
               op->chunkRange());

      // 按回填结果统计实际长度，短读只计入已返回的字节。
      auto opResultLen = op->resultLen();
      // 一个操作可能处理多个块，块数与请求项数分开累计。
      auto opNumChunks = op->numProcessedChunks();
      totalDataLen += opResultLen;
      totalNumChunks += opNumChunks;
      // 成功更新不再重试，可以解除操作与通道的绑定。
      op->releaseChannel(chanBatch);

      // 非数据操作默认进入非内联统计分支。
      bool isInline = false;
      constexpr bool ioBaseType = std::is_base_of_v<IOBase, Op>;
      // 只有输入输出类型才从操作上读取本次实际传输方式。
      if constexpr (ioBaseType) isInline = op->inlineXmit;

      // 内联成功项累计次数、字节和单项长度样本。
      if (isInline) {
        inlineTxOps++;
        inlineTxBytes += opResultLen;
        inline_bytes_per_operation->addSample(opResultLen);
      // 其余成功项沿用远程传输标签记录。
      } else {
        rdmaTxOps++;
        rdmaTxBytes += opResultLen;
        rdmabuf_bytes_per_operation->addSample(opResultLen);
      }
    }
  }

  // 从发送开始计时，含回填前的协议收尾。
  Duration elapsedTime(hf3fs::SteadyClock::now() - startTime);
  // 用成功字节数和本批耗时估算带宽。
  double bytesPerSec = requestCtx.computeBandwidth(totalDataLen, elapsedTime);
  // 不把零吞吐样本写入带宽分布。
  if (bytesPerSec > 0.0) request_bw.addSample(bytesPerSec, requestCtx.requestTagSet);

  // 将本批完成量归入请求、用户及整次调用。
  reportTxMetrics(requestCtx,
                  totalNumChunks,
                  totalDataLen,
                  rdmaTxTagSet,
                  rdmaTxOps,
                  rdmaTxBytes,
                  inlineTxTagSet,
                  inlineTxOps,
                  inlineTxBytes);
}

// 通用发送路径先校验整批响应，再执行可选收尾并发布逐项结果。
template <OpType Op, typename BatchReq, typename BatchRsp, auto Method>
CoTryTask<BatchRsp> StorageClientImpl::sendBatchRequest(StorageMessenger &messenger,
                                                        ClientRequestContext &requestCtx,
                                                        std::shared_ptr<hf3fs::client::RoutingInfo const> routingInfo,
                                                        const NodeId &nodeId,
                                                        const BatchReq &batchReq,
                                                        const std::vector<Op *> &ops,
                                                        std::function<CoTryTask<void>(BatchRsp &)> beforeCommit) {
  // 按本次选路快照解析批次的唯一目的节点。
  auto nodeInfo = getNodeInfo(routingInfo, hf3fs::flat::NodeId(nodeId));

  // 节点无效时整批尚未发出，所有项共享该错误。
  if (!nodeInfo) {
    XLOGF(ERR, "Cannot get node info to communicate with {}", nodeId);
    // 同时保留逐项错误和协程返回错误，供两层调用者读取。
    setErrorCodeOfOps(ops, nodeInfo.error());
    co_return makeError(nodeInfo.error());
  }

  // 从消息调用前开始计量该批的有效带宽。
  auto startTime = hf3fs::SteadyClock::now();
  // 等待所选协议方法返回，响应成功仍需检查内部各项。
  auto response = co_await callMessengerMethod<BatchReq, BatchRsp, Method>(messenger, requestCtx, *nodeInfo, batchReq);

  // 没有可用响应时无法区分服务端各项执行情况。
  if (!response) {
    XLOGF(ERR,
          "Cannot communicate with node {}, error: {}, request: {} {} ops, usercall: #{}",
          nodeInfo->app.nodeId,
          response.error(),
          ops.size(),
          nameof::nameof_short_type<Op>(),
          requestCtx.userCallId);
    // 将通信错误复制给本批每项，交给外层重试。
    setErrorCodeOfOps(ops, response.error());
    co_return response;
  }

  // 在响应仍存活时借用结果数组。
  auto &results = (*response).results;

  // 数量不一致无法按位置配对，也不能安全执行依赖下标的回调。
  if (results.size() != ops.size()) {
    XLOGF(DFATAL, "[BUG] Unexpected length of results: {}, expected value: {}", results.size(), ops.size());
    // 拒绝部分回填，整批标为内部异常。
    setErrorCodeOfOps(ops, Status(StorageClientCode::kFoundBug));
    co_return makeError(StorageClientCode::kFoundBug);
  }

  // 有额外数据接收步骤时必须先完成它。
  if (beforeCommit) {
    // 回调可以检查拉取布局，等待期间响应对象仍由本协程持有。
    auto commitResult = co_await beforeCommit(*response);
    // 收尾失败时即使消息已成功也不能发布其中的成功结果。
    if (UNLIKELY(!commitResult)) {
      // 用同一收尾错误覆盖整批，阻止错误数据进入成功统计。
      setErrorCodeOfOps(ops, commitResult.error());
      co_return makeError(std::move(commitResult.error()));
    }
  }

  // 将结果移到操作对象中，成功项在此释放通道。
  completeBatchRequest(requestCtx, ops, results, chanAllocator_, startTime);

  // 内联读数据已随结果移入各个 ReadIO，调用方从那里复制到用户缓冲区。
  co_return response;
}

/* StorageClientImpl */

// 绑定管理客户端并初始化普通与更新通信路径及各类并发额度。
StorageClientImpl::StorageClientImpl(const ClientId &clientId,
                                     const Config &config,
                                     hf3fs::client::ICommonMgmtdClient &mgmtdClient)
    : StorageClient(clientId, config),
      // 完成启动流程前不把客户端标记为可用。
      clientStarted_(false),
      // 管理客户端由外部持有，路由监听期间须保持有效。
      mgmtdClient_(mgmtdClient),
      // 通信层通过回调读取非远程传输超时后的连接保留配置。
      messenger_(config_.net_client(), [&config] { return config.keep_transport_on_non_rdma_timeout(); }),
      // 更新通信实例使用独立网络配置，是否启动由开关决定。
      messengerForUpdates_(config_.net_client_for_updates(),
                           [&config] { return config.keep_transport_on_non_rdma_timeout(); }),
      // 更新通道编号来自客户端共享的有限池。
      chanAllocator_(UpdateChannelAllocator::kMaxNumChannels),
      // 读、写、查询、删除和截断分别使用各自的流控配置。
      readConcurrencyLimit_(config_.traffic_control().read()),
      writeConcurrencyLimit_(config_.traffic_control().write()),
      queryConcurrencyLimit_(config_.traffic_control().query()),
      removeConcurrencyLimit_(config_.traffic_control().remove()),
      truncateConcurrencyLimit_(config_.traffic_control().truncate()) {}

// 析构时复用显式停止路径注销监听并等待通信层退出。
StorageClientImpl::~StorageClientImpl() { stop(); }

// 启动通信层，安装初始路由和更新监听后才标记启动完成。
Result<Void> StorageClientImpl::start(folly::Executor::KeepAlive<>) {
  XLOGF(INFO, "Starting storage client {}", clientId_);

  // 已完成启动时不再注册同名监听。
  if (clientStarted_) {
    XLOGF(INFO, "Storage client {} already started", clientId_);
    return Void{};
  }

  // atomic counter arrays are statically zero-initialized; no per-method init needed.

  // 没有显式用户参数的请求可使用当前进程的用户和组。
  userInfo_ = flat::UserInfo(flat::Uid(::getuid()), flat::Gid(::getgid()));
  XLOGF(INFO, "Storage client {} default user info: {}/{}", clientId_, userInfo_.uid, userInfo_.gid);

  // 先启动通用消息客户端，读请求依赖这条路径。
  auto msgrInit = messenger_.start("StorageMsgr");

  // 通用通信初始化失败时直接向调用者传播错误。
  if (!msgrInit) {
    XLOGF(CRITICAL, "Failed to start storage messenger of {}", clientId_);
    return msgrInit;
  }

  // 只有配置要求隔离更新流量时才启动第二套网络客户端。
  if (config_.create_net_client_for_updates()) {
    // 独立实例使用更新专用的网络配置和线程名称。
    auto msgrInit = messengerForUpdates_.start("StorageMsgrUpdates");

    // 独立更新客户端失败也会中止启动，此处分支未回滚先前启动的实例。
    if (!msgrInit) {
      XLOGF(CRITICAL, "Failed to start storage messenger (for updates) of {}", clientId_);
      return msgrInit;
    }
  }

  XLOGF(INFO, "Storage client {} is getting the first routing info", clientId_);
  // 从管理客户端取得首次可用于选路的本地快照。
  auto routingInfo = mgmtdClient_.getRoutingInfo();

  // 包装对象和底层路由表都必须存在。
  if (routingInfo == nullptr || routingInfo->raw() == nullptr) {
    XLOGF(CRITICAL, "Failed to get the first routing info");
    return makeError(StorageClientCode::kRoutingError);
  }

  // 先发布初始路由，使后续调用能直接使用精简表。
  setCurrentRoutingInfo(routingInfo);

  // 以客户端标识注册捕获当前对象的监听，停止时用同一名称移除。
  bool addListenerOK = mgmtdClient_.addRoutingInfoListener(fmt::to_string(clientId_), [this](auto &&routingInfo) {
    // 后续通知同样经过版本检查与精简表重建。
    setCurrentRoutingInfo(std::forward<decltype(routingInfo)>(routingInfo));
  });

  // 监听注册失败意味着无法持续跟踪路由变化。
  if (!addListenerOK) {
    XLOGF(CRITICAL, "Failed to add routing info listener with name {}", fmt::to_string(clientId_));
    return makeError(StorageClientCode::kRoutingError);
  }

  // 可选预热会在启动返回前等待节点查询结束。
  if (config_.warmup_connections_on_startup()) {
    warmupConnections(routingInfo);
  }

  XLOGF(INFO, "Storage client {} started", clientId_);
  // 只有上述必需步骤完成后停止路径才会执行清理。
  clientStarted_ = true;

  return Void{};
}

// 先解除路由回调，再停止本客户端使用的通信实例。
void StorageClientImpl::stop() {
  XLOGF(INFO, "Stopping storage client {}", clientId_);

  // 未完成启动或已经停止时跳过清理。
  if (!clientStarted_) {
    XLOGF(INFO, "Storage client {} already stopped or not started", clientId_);
    return;
  }

  // 用注册时的客户端名称撤销管理端监听。
  bool removeListenerOK = mgmtdClient_.removeRoutingInfoListener(fmt::to_string(clientId_));

  // 移除失败说明监听生命周期异常，回调捕获了当前对象。
  if (!removeListenerOK) {
    XLOGF(DFATAL, "Failed to remove routing info listener with name {}", fmt::to_string(clientId_));
  }

  XLOGF(INFO, "Stopping storage messenger of {}", clientId_);
  // 等待普通消息客户端停止，避免后台任务继续使用其资源。
  messenger_.stopAndJoin();

  // 单独启动的更新通道也必须停止并等待退出。
  if (config_.create_net_client_for_updates()) {
    XLOGF(INFO, "Stopping storage messenger (for updates) of {}", clientId_);
    messengerForUpdates_.stopAndJoin();
  }

  // 通信实例退出后才清除启动标记。
  clientStarted_ = false;

  XLOGF(INFO, "Storage client {} stopped", clientId_);
}

// 并发查询活跃存储节点的空间信息，以建立后续通信所需连接。
void StorageClientImpl::warmupConnections(const std::shared_ptr<hf3fs::client::RoutingInfo const> &routingInfo) {
  std::vector<NodeId> storageNodeIds;
  // 从这份快照枚举所有角色的节点。
  for (const auto &[nodeId, nodeInfo] : routingInfo->raw()->nodes) {
    // 仅把活跃存储节点加入预热集合。
    if (nodeInfo.type == flat::NodeType::STORAGE && flat::selectActiveNode()(nodeInfo)) {
      storageNodeIds.push_back(nodeId);
    }
  }

  // 没有合适节点时无需进入阻塞等待。
  if (storageNodeIds.empty()) return;

  XLOGF(INFO, "Storage client {} warming up connections to {} storage nodes", clientId_, storageNodeIds.size());

#ifndef NDEBUG
  // 调试构建只进行一轮节点查询。
  const static int kWarmupRounds = 1;
#else
  // 定义了该宏的构建重复两轮预热。
  const static int kWarmupRounds = 2;
#endif

  // 各轮串行，每轮内的节点查询可以并发。
  for (int round = 0; round < kWarmupRounds; round++) {
    // 启动接口同步等待本轮协程，借用的节点数组在此期间有效。
    folly::coro::blockingWait([&]() -> folly::coro::Task<void> {
      // 保存绑定后台执行器的各节点任务。
      std::vector<folly::coro::TaskWithExecutor<void>> tasks;
      tasks.reserve(storageNodeIds.size());
      // 每个活跃节点独立发起一次查询。
      for (auto nodeId : storageNodeIds) {
        // 把节点号与轮次按值传入协程，避免引用下一轮循环变量。
        tasks.push_back([](StorageClientImpl *self, NodeId nid, int r) -> folly::coro::Task<void> {
          // 空间查询只用于触发通信，返回容量在这里不消费。
          auto result = co_await self->querySpaceInfo(nid);
          // 单节点预热失败仅告警，不阻止其他节点和客户端启动。
          if (result.hasError()) {
            XLOGF(WARN, "Warmup round #{} querySpaceInfo to {} failed: {}", r, nid, result.error());
          }
        }(this, nodeId, round)
                                                                              .scheduleOn(getBgExecutor()));
      }
      // 等待本轮所有后台查询收尾再进入下一轮。
      co_await folly::coro::collectAllRange(std::move(tasks));
    }());
  }

  XLOGF(INFO, "Storage client {} warmup complete", clientId_);
}

// 从管理快照重建选路所需的精简链表，并一并发布两种视图。
void StorageClientImpl::updateCurrentRoutingInfo(std::shared_ptr<hf3fs::client::RoutingInfo const> routingInfo) {
  // 原始表提供全局版本与各链的成员顺序。
  auto r = routingInfo->raw();
  // 在本地构建新表，读者仍可使用旧快照。
  SlimRoutingInfo slimRoutingInfo;

  // 对每条链独立提取可服务前缀。
  for (auto &[chainId, chainInfo] : r->chains) {
    SlimChainInfo slimChain{};
    // 链号用于索引，链版本用于发送前复核。
    slimChain.chainId = chainId;
    slimChain.version = chainInfo.chainVersion;
    // 另存全局版本，便于追踪选路时所依据的管理快照。
    slimChain.routingInfoVer = r->routingInfoVersion;
    // 保留过滤前的成员总数，区别于实际候选数。
    slimChain.totalNumTargets = chainInfo.targets.size();

    // 表键和链号不符时整条链不进入精简表。
    if (chainInfo.chainId != chainId) {
      XLOGF(ERR,
            "Unexpected chain id {}, expected value {}, routing version {}",
            chainInfo.chainId,
            chainId,
            routingInfo->raw()->routingInfoVersion);
      continue;
    }

    // 临时收集目标映射，校验失败时可以整体丢弃。
    std::vector<SlimTargetInfo> servingTargets;
    servingTargets.reserve(chainInfo.targets.size());
    // 区分正常结束服务前缀和目标表损坏。
    bool hasError = false;
    // 从链头开始扫描，顺序决定后续固定位置策略的含义。
    for (const auto &target : chainInfo.targets) {
      XLOGF(DBG7,
            "Storage target {} on {}@{}, state: {}, routing version {}",
            target.targetId,
            chainInfo.chainId,
            chainInfo.chainVersion,
            toStringView(target.publicState),
            routingInfo->raw()->routingInfoVersion);

      // 遇到非服务成员就截断前缀，保留此前已验证的成员。
      if (target.publicState != hf3fs::flat::PublicTargetState::SERVING) {
        XLOGF(DBG5,
              "Found the first non-serving target {} on {}@{}, routing version {}: {}",
              target.targetId,
              chainInfo.chainId,
              chainInfo.chainVersion,
              routingInfo->raw()->routingInfoVersion,
              chainInfo);
        break;
      }

      // 通过目标表取得节点号并再次核实公开状态。
      auto targetInfo = getTargetInfo(routingInfo, target.targetId);
      // 目标缺失或状态矛盾时放弃该链，避免发布残缺映射。
      if (!targetInfo) {
        hasError = true;
        break;
      }

      // 仅缓存选路需要的目标号和节点号。
      servingTargets.push_back({TargetId(targetInfo->targetId), NodeId(*targetInfo->nodeId)});
    }
    // 校验异常的链不入表，区别于合法但候选为空的链。
    if (hasError) {
      continue;
    }

    XLOGF_IF(DBG3,
             servingTargets.size() < chainInfo.targets.size(),
             "Number of reachable targets {} is less than {} targets on {}@{}, routing version {}: {}",
             servingTargets.size(),
             chainInfo.targets.size(),
             chainInfo.chainId,
             chainInfo.chainVersion,
             routingInfo->raw()->routingInfoVersion,
             chainInfo);

    // 移交有序候选数组，不再复制每个目标。
    slimChain.servingTargets = std::move(servingTargets);
    // 将该链完整摘要放入新快照。
    slimRoutingInfo.chains[chainId] = std::move(slimChain);
  }

  // 完整路由与摘要一起封装，读者只需取得一次共享指针。
  CompleteRoutingInfo completeRoutingInfo{.routingInfo = *routingInfo, .slimRoutingInfo = std::move(slimRoutingInfo)};
  // 在发布前建立共享所有权，旧读者可继续持有旧版本。
  auto newRoutingInfo = std::make_shared<CompleteRoutingInfo>(std::move(completeRoutingInfo));
  // 以释放语义发布，读取侧以获取语义看到完整构造结果。
  currentRoutingInfo_.store(newRoutingInfo, std::memory_order_release);
  // 新表发布后重置选路策略共享状态。
  TargetSelectionStrategy::resetGlobalState();

  // Only clear failure/cooldown state of updated chains: an entry is keyed by
  // (targetId, chainId, chainVer) and becomes stale once its chain disappears from the
  // routing info or advances to a new chain version. State of unchanged chains is kept.
  {
    // 以刚发布的精简表为准判断哪些失败记录已经过期。
    const auto &chains = newRoutingInfo->slimRoutingInfo.chains;
    // 先收集待删键，遍历结束再修改并发表。
    std::vector<TargetOnChain> staleEntries;
    // 从并发表读取各记录所属链及版本，此处不持有重试侧的失败计数锁。
    for (const auto &[target, state] : targetFailureState_) {
      const auto &[targetId, chainId, chainVer] = target;
      auto it = chains.find(chainId);
      // 链消失或版本改变才清除记录，无关更新保留冷却状态。
      if (it == chains.end() || it->second.version != chainVer) staleEntries.push_back(target);
    }
    // 按完整键删除旧记录，避免误删同一目标的新版本状态。
    for (const auto &target : staleEntries) targetFailureState_.erase(target);
  }
}

// 接收初始快照或管理端变更通知，版本相同时避免重复重建。
void StorageClientImpl::setCurrentRoutingInfo(std::shared_ptr<hf3fs::client::RoutingInfo const> latestRoutingInfo) {
  // 无效通知不能覆盖已有路由。
  if (latestRoutingInfo == nullptr || latestRoutingInfo->raw() == nullptr) {
    XLOGF(DFATAL, "Latest (raw) routing info is null");
    return;
  }

  // 取得当前共享快照，在比较期间固定旧表的生命周期。
  auto currentRoutingInfo = getCurrentRoutingInfo();

  // 首次加载没有旧链可比较，直接构造并发布。
  if (currentRoutingInfo == nullptr) {
    XLOGF(INFO, "First routing info obtained: {}", latestRoutingInfo->raw()->routingInfoVersion);
    // 首份快照直接移交给重建逻辑，无需扫描旧成员。
    return updateCurrentRoutingInfo(std::move(latestRoutingInfo));
  }

  // 这里只判断版本相等，没有按大小拒绝较低版本。
  if (currentRoutingInfo->raw()->routingInfoVersion == latestRoutingInfo->raw()->routingInfoVersion) {
    XLOGF(DBG3, "Routing info version not updated: {}", latestRoutingInfo->raw()->routingInfoVersion);
    return;
  // 版本不同则进入链变更检查，后续仍会发布传入快照。
  } else {
    XLOGF(INFO,
          "Routing info version updated: {} ==> {}",
          currentRoutingInfo->raw()->routingInfoVersion,
          latestRoutingInfo->raw()->routingInfoVersion);
  }

  // 遍历旧表诊断多副本链变化，最终仍以传入的新表重建。
  for (const auto &[chainId, oldChainInfo] : currentRoutingInfo->raw()->chains) {
    // 单副本和空链只跳过变化诊断，不影响后续重建。
    if (oldChainInfo.targets.size() <= 1) continue;  // skip single replica chain

    // 用相同链号在新表中寻找可比较的链。
    auto newChainInfo = getChainInfo(latestRoutingInfo, chainId);

    // 新表缺链时跳过本链的后续检查。
    if (!newChainInfo) {
      XLOGF(ERR, "Cannot find {} in latest routing info {}", chainId, latestRoutingInfo->raw()->routingInfoVersion);
      continue;
    }

    // 链版本变化时记录前后成员信息，便于解释在途请求重新选路。
    if (oldChainInfo.chainVersion != newChainInfo->chainVersion) {
      XLOGF(INFO,
            "Replication chain updated {}@{} ==> {}@{}: {}",
            oldChainInfo.chainId,
            oldChainInfo.chainVersion,
            newChainInfo->chainId,
            newChainInfo->chainVersion,
            *newChainInfo);
    }

    // 新链没有成员时记录异常，后续选路会面对空候选。
    if (newChainInfo->targets.empty()) {
      XLOGF(DFATAL,
            "Target list of {}@{} is empty: {}",
            newChainInfo->chainId,
            newChainInfo->chainVersion,
            *newChainInfo);
    }

    // 逐位置检查新链成员的公开状态，便于定位服务前缀的断点。
    for (size_t targetIndex = 0; targetIndex < newChainInfo->targets.size(); targetIndex++) {
      const auto &targetInfo = newChainInfo->targets[targetIndex];
      XLOGF_IF(DBG3,
               targetInfo.publicState != flat::PublicTargetState::SERVING,
               "#{} storage target {} on chain {}@{} not serving: {}",
               targetIndex,
               targetInfo.targetId,
               newChainInfo->chainId,
               newChainInfo->chainVersion,
               magic_enum::enum_name(targetInfo.publicState));
    }
  }

  // 比较完成后移交新快照，实际候选过滤在重建函数中完成。
  return updateCurrentRoutingInfo(std::move(latestRoutingInfo));
};

// 复用基类的普通写构造规则，保留调用方数据指针和上下文。
WriteIO StorageClientImpl::createWriteIO(ChainId chainId,
                                         const ChunkId &chunkId,
                                         uint32_t offset,
                                         uint32_t length,
                                         uint32_t chunkSize,
                                         uint8_t *data,
                                         IOBuffer *buffer,
                                         void *userCtx) {
  // 块内偏移、传输长度与块容量各自传递，创建时尚未选定节点。
  return StorageClient::createWriteIO(chainId, chunkId, offset, length, chunkSize, data, buffer, userCtx);
}

// 创建可参与组合更新的写项，携带条件标签、校验和及访问时间。
UpdateOp StorageClientImpl::createWriteUpdate(ChainId chainId,
                                              const ChunkId &chunkId,
                                              uint32_t offset,
                                              uint32_t length,
                                              uint32_t chunkSize,
                                              uint8_t *data,
                                              IOBuffer *buffer,
                                              UpdateFlags flags,
                                              const ETag &expectedTag,
                                              const ETag &desiredTag,
                                              std::optional<ChecksumInfo> checksum,
                                              uint64_t maxAccessTimestamp,
                                              const AccessTimestamp &accessTimestamp,
                                              void *userCtx) {
  // 这里只需要原子取得唯一编号，无需借计数器发布数据内容。
  RequestId requestId(nextRequestId_.fetch_add(1, std::memory_order_relaxed));
  // 把写参数和请求号绑定到操作上，重试时可重用同一身份。
  return WriteUpdate{requestId,
                     chainId,
                     chunkId,
                     offset,
                     length,
                     chunkSize,
                     data,
                     buffer,
                     flags,
                     expectedTag,
                     desiredTag,
                     checksum,
                     maxAccessTimestamp,
                     accessTimestamp,
                     userCtx};
}

// 构造截断更新，目标长度与块容量分开表示。
UpdateOp StorageClientImpl::createTruncateUpdate(ChainId chainId,
                                                 const ChunkId &chunkId,
                                                 uint32_t chunkLen,
                                                 uint32_t chunkSize,
                                                 bool onlyExtendChunk,
                                                 UpdateFlags flags,
                                                 const ETag &expectedTag,
                                                 const ETag &desiredTag,
                                                 uint64_t maxAccessTimestamp,
                                                 const AccessTimestamp &accessTimestamp,
                                                 void *userCtx) {
  // 在组批前确定更新编号，后续分批不会改变它。
  RequestId requestId(nextRequestId_.fetch_add(1, std::memory_order_relaxed));
  // 将只允许扩展的限制连同条件标签传入截断操作。
  return TruncateUpdate{requestId,
                        chainId,
                        chunkId,
                        chunkLen,
                        chunkSize,
                        onlyExtendChunk,
                        flags,
                        expectedTag,
                        desiredTag,
                        maxAccessTimestamp,
                        accessTimestamp,
                        userCtx};
}

// 为单块删除创建可纳入更新序列的操作。
UpdateOp StorageClientImpl::createRemoveUpdate(ChainId chainId,
                                               const ChunkId &chunkId,
                                               UpdateFlags flags,
                                               const ETag &expectedTag,
                                               uint64_t maxAccessTimestamp,
                                               void *userCtx) {
  // 每个删除项独立领取请求编号。
  RequestId requestId(nextRequestId_.fetch_add(1, std::memory_order_relaxed));
  // 保留预期标签和最大访问时间，供服务端判断是否仍可删除。
  return RemoveUpdate{requestId, chainId, chunkId, flags, expectedTag, maxAccessTimestamp, userCtx};
}

// 用无写入载荷的更新表达读锁及其内容前提。
UpdateOp StorageClientImpl::createReadLockUpdate(ChainId chainId,
                                                 const ChunkId &chunkId,
                                                 const ETag &expectedTag,
                                                 std::span<const uint8_t> expectedInlineData,
                                                 UpdateFlags flags,
                                                 void *userCtx) {
  // 读锁也参与更新协议，需要独立请求号。
  RequestId requestId(nextRequestId_.fetch_add(1, std::memory_order_relaxed));
  // 以零长度和空缓冲区构造读锁，条件通过标签和可选内联数据传递。
  UpdateOp op{requestId,
              chainId,
              chunkId,
              0 /*offset*/,
              0 /*length*/,
              0 /*chunkSize*/,
              nullptr /*data*/,
              nullptr /*buffer*/,
              UpdateType::READ_LOCK,
              flags,
              expectedTag,
              "" /*desiredTag*/,
              std::nullopt /*checksum*/,
              0 /*maxAccessTimestamp*/,
              AccessTimestamp{},
              userCtx};
  // 未提供期望内容时不分配额外存储。
  if (!expectedInlineData.empty()) {
    // 复制调用方视图中的字节，后续异步发送不再依赖该视图。
    op.expectedInlineData_.assign(expectedInlineData.begin(), expectedInlineData.end());
  }
  // 返回持有条件数据的操作对象。
  return op;
}

// 普通读和组合读共用分批调度，组合项到提交阶段才展开。
template <OpType Op>
CoTask<void> StorageClientImpl::processReadBatches(ClientRequestContext &requestCtx,
                                                   std::shared_ptr<const hf3fs::client::RoutingInfo> routingInfo,
                                                   const std::vector<Op *> &ops,
                                                   const flat::UserInfo &userInfo,
                                                   const ReadOptions &options) {
  // 取读路径的流控配置，分批和后续合批使用同一组上限。
  const auto &config = config_.traffic_control().read();
  // 分别固定本轮块数及字节预算。
  const size_t maxOps = config.max_batch_size();
  const size_t maxBytes = config.max_batch_bytes();
  // 分开计量构造批次和等待调度的时间。
  const auto batchingStart = SteadyClock::now();
  // 只对已有目标的操作按节点和传输约束切批。
  auto batches = buildBatchesFromOps(requestCtx,
                                     ops,
                                     maxOps,
                                     maxBytes,
                                     config.random_shuffle_requests(),
                                     config.batch_packing_mode());
  // 所有批构造结束的时刻也是排队计时起点。
  const auto batchesReady = SteadyClock::now();
  batching_latency.addSample(batchesReady - batchingStart, requestCtx.requestTagSet);
  // 调度器启动该协程时才提交对应节点的读批。
  auto send = [&](size_t, const NodeId &node, const std::vector<Op *> &batch) -> CoTask<bool> {
    // 记录该批等待调用级并发窗口的时间。
    batch_queue_latency.addSample(SteadyClock::now() - batchesReady, requestCtx.requestTagSet);
    // 等待提交及可能由其他调用方代发的合并请求完成。
    co_return co_await submitReadBatch(requestCtx, routingInfo, node, batch, userInfo, options, maxOps, maxBytes);
  };
  // Every original batch occupies one slot, including batches sent by another caller.
  // 原批即使合并发送也会占用本次调用的调度名额直到完成。
  co_await processBatches<Op>(requestCtx, batches, send, config);
}

// 为普通读指针列表显式实例化共用调度入口。
template CoTask<void> StorageClientImpl::processReadBatches<ReadIO>(ClientRequestContext &,
                                                                    std::shared_ptr<const hf3fs::client::RoutingInfo>,
                                                                    const std::vector<ReadIO *> &,
                                                                    const flat::UserInfo &,
                                                                    const ReadOptions &);
// 为组合读保留外层原子分批语义，复用同一套调度。
template CoTask<void> StorageClientImpl::processReadBatches<MultiReadIO>(
    ClientRequestContext &,
    std::shared_ptr<const hf3fs::client::RoutingInfo>,
    const std::vector<MultiReadIO *> &,
    const flat::UserInfo &,
    const ReadOptions &);

// 每个原批整体提交，允许合并时由创建共享批的协程代发，其他调用方等它通知。
template <OpType Op>
CoTask<bool> StorageClientImpl::submitReadBatch(ClientRequestContext &requestCtx,
                                                std::shared_ptr<const hf3fs::client::RoutingInfo> routingInfo,
                                                NodeId node,
                                                const std::vector<Op *> &ops,
                                                const flat::UserInfo &userInfo,
                                                const ReadOptions &options,
                                                size_t maxOps,
                                                size_t maxBytes) {
  // 组合读展开后的指针数组由本协程持有，必须活到共享批完成。
  std::vector<ReadIO *> flattenedReads;
  // 队列保存的是指针数组视图，实际读对象仍属于原调用方。
  std::span<ReadIO *const> reads;
  // 普通读可以直接借用已分批的指针数组。
  if constexpr (std::is_same_v<Op, ReadIO>) {
    reads = ops;
  // 组合读需要按外层顺序再按子项顺序展开。
  } else {
    // 每个组合项贡献其全部子读，不能跨批拆开。
    for (auto op : ops) {
      // 只收集地址，响应会直接写到原来的子读对象上。
      for (auto &read : op->ios) flattenedReads.push_back(&read);
    }
    // 统一成普通读视图后即可共用发送路径。
    reads = flattenedReads;
  }

  // 从调试选项开始构造参与合批比较的协议位。
  uint32_t flags = buildFeatureFlagsFromOptions(options.debug());
  // 仅在调用方允许时请求读取未提交数据。
  if (options.allowReadUncommitted()) BITFLAGS_SET(flags, FeatureFlags::ALLOW_READ_UNCOMMITTED);
  // 主访问时间的更新由独立开关控制。
  if (options.updateAccessTsPrimary()) BITFLAGS_SET(flags, FeatureFlags::UPDATE_ACCESS_TS_PRIMARY);
  // 次访问时间可单独开启，合批不能改变调用者的选择。
  if (options.updateAccessTsSecondary()) BITFLAGS_SET(flags, FeatureFlags::UPDATE_ACCESS_TS_SECONDARY);

  // 固定路由、用户、重试轮次、超时及传输参数，队列只合并参数相等的批。
  ReadBatchParams params{routingInfo,
                         userInfo,
                         // 共享请求只编码一次重试次数，同一节点上的首轮读与重试读不能合并。
                         requestCtx.retryCount,
                         requestCtx.requestTimeout,
                         options.verifyChecksum() ? config_.chunk_checksum_type() : ChecksumType::NONE,
                         flags,
                         requestCtx.enableBatchReadRDMAPull,
                         config_.max_inline_read_bytes()};
  // 按原操作汇总字节，组合读的数据长度已包括内部子项。
  const size_t bytes =
      std::accumulate(ops.begin(), ops.end(), size_t{0}, [](size_t sum, auto op) { return sum + op->dataLen(); });
  // 全部只能内联或总量落入非零内联阈值时，可免去两级读配额。
  const bool bypass = std::all_of(reads.begin(), reads.end(), [](auto read) { return read->inlineOnly(); }) ||
                      (params.inlineReadBytes != 0 && bytes <= params.inlineReadBytes);

  // 定位该节点的并发信号量和两种待发队列。
  auto &perServer = readConcurrencyLimit_.getPerServerState(node);
  // 空队列指针表示本批独立发送，无需执行出队操作。
  ReadQueue *queue = nullptr;
  ReadQueue::EnqueueResult enqueueResult;
  // 仅允许开启合并、需要等待配额且无故障注入的读批共享发送。
  if (config_.traffic_control().merge_pending_read_batches() && !bypass &&
      !requestCtx.debugFlags.faultInjectionEnabled()) {
    // 普通读与组合读使用不同队列，避免跨类型合并。
    queue = std::is_same_v<Op, ReadIO> ? &perServer.reads : &perServer.multiReads;
    // 锁内选首个参数和上限相同、还能容纳全部子读及字节的批，找不到就新建。
    enqueueResult = co_await queue->enqueue(params, reads, reads.size(), bytes, maxOps, maxBytes);
  // 独立发送也复用共享批的完成通知机制。
  } else {
    // 该批只服务当前调用，不放入可供其他请求加入的队列。
    auto batch = std::make_shared<ReadQueue::Batch>(params, node.toUnderType(), maxOps, maxBytes);
    // 登记实际子读数量和数据量，保留原指针视图。
    batch->append(reads, reads.size(), bytes);
    // 将内联判定带到配额获取处。
    batch->bypassSemaphores = bypass;
    // 独立批没有其他发送者，由当前协程负责。
    enqueueResult = {std::move(batch), true};
  }
  // 只有创建该批的协程申请配额和执行通信。
  if (enqueueResult.sender) {
    // 发送者负责发布结果，跟随者不能重复发包。
    co_await sendPendingReadBatch(requestCtx, perServer.semaphore, queue, enqueueResult.batch);
  }
  // 跟随者等到发送者用完所有视图才可返回，组合读展开的局部数组也因此仍有效。
  co_await enqueueResult.batch->done;
  // 通知后读取同一份完成状态，异常也从共享结果传播。
  co_return enqueueResult.batch->result.value();
}

// 等待节点和全局配额，封闭可追加的读批后统一发送并唤醒贡献者。
CoTask<void> StorageClientImpl::sendPendingReadBatch(ClientRequestContext &requestCtx,
                                                     hf3fs::Semaphore &perServerSemaphore,
                                                     ReadQueue *queue,
                                                     std::shared_ptr<ReadQueue::Batch> batch) {
  // 记录是否已从队列移除，供取消或异常路径补做清理。
  bool sealed = false;
  // 将获取配额和发包包在同一个可捕获完成状态的协程中。
  auto send = [&]() -> CoTask<bool> {
    // 两个守卫只归还实际取得的配额，发送协程离开时自动释放。
    SemaphoreGuard perServer(perServerSemaphore);
    SemaphoreGuard global(readConcurrencyLimit_.getConcurrencySemaphore());
    // 分开记录等待节点和取得全部配额的耗时。
    const auto semWaitStart = SteadyClock::now();
    auto perServerSemWaitEnd = semWaitStart;
    // 纯内联独立批无需占用远程传输额度。
    if (!batch->bypassSemaphores) {
      // 先等目标节点，避免拥塞节点提前占住全局名额。
      co_await perServer.coWait();
      // 记录节点配额到手时间，下一段等待属于全局限制。
      perServerSemWaitEnd = SteadyClock::now();
      // 等待全局名额期间队列仍允许其他兼容批加入。
      co_await global.coWait();
    }
    const auto semWaitEnd = SteadyClock::now();
    // 只有参与合并的批才需从节点队列移除。
    if (queue) {
      // 与入队使用同一把协程锁，移除后条目列表才稳定。
      co_await queue->seal(batch);
      // 正常封闭成功后无需在收尾时再次移除。
      sealed = true;
    }
    // 只有实际经过限流的请求才贡献等待时间样本。
    if (!batch->bypassSemaphores) {
      semaphore_latency_per_server.addSample(perServerSemWaitEnd - semWaitStart, requestCtx.requestTagSet);
      semaphore_latency.addSample(semWaitEnd - semWaitStart, requestCtx.requestTagSet);
    }

    // 封闭后构造这次消息使用的连续指针列表。
    std::vector<ReadIO *> reads;
    // 预留所有贡献者的子读总数。
    reads.reserve(batch->ops);
    // 依次拼接各调用方贡献的整批视图，保持其内部顺序。
    for (const auto &part : batch->entries) {
      reads.insert(reads.end(), part.begin(), part.end());
    }
    // 没有实际读项时不构造空消息。
    if (reads.empty()) co_return false;

    // 合并后的通信与完成字节记在发送者的上下文中，逐项结果仍写回各自的读对象。
    co_return co_await sendReadBatch(requestCtx, NodeId(batch->node), reads, batch->params);
  };
  // 保存正常返回或异常，确保异常路径也能继续清理并通知等待方。
  batch->result = co_await folly::coro::co_awaitTry(send());
  // 执行到这里发送协程已退出，配额守卫只归还已取得的名额。
  // Permit acquisition can fail before sealing. Cleanup must finish even after
  // cancellation, before followers can release their contributed buffers.
  // 获取配额时若提前退出，该批可能仍能被新请求找到。
  if (queue && !sealed) {
    // 用不受原取消信号影响的令牌完成移除，防止继续借用即将失效的视图。
    co_await folly::coro::co_withCancellation(folly::CancellationToken{}, queue->seal(batch));
  }
  // 先保存返回值或异常并移出待发队列，再唤醒借出读数组的所有调用方。
  batch->done.post();
}

// 对封闭读批准备传输目的区，等待响应后完成内联复制及校验。
CoTask<bool> StorageClientImpl::sendReadBatch(ClientRequestContext &requestCtx,
                                              NodeId nodeId,
                                              const std::vector<ReadIO *> &batchIOs,
                                              const ReadBatchParams &params) {
  // 用合并后的总请求字节数重新判断是否内联，并给所有子读分配同一个批号。
  auto batchReq = buildReadRequest(requestCtx,
                                   clientId_,
                                   nextRequestId_,
                                   params.checksum,
                                   params.featureFlags,
                                   params.user,
                                   batchIOs,
                                   params.inlineReadBytes);

  // 票据在响应回调与异常收尾之间共享，跟踪接收资源是否仍待回收。
  std::optional<net::RDMAPullReceiver::Ticket> pullTicket;
  // 单独保留原始下标，响应到达后按实际长度复核布局。
  std::vector<uint32_t> pullDestinationIds;
  // 启用拉取且没有绕过远程传输时才准备接收资源。
  if (params.rdmaPull && !BITFLAGS_CONTAIN(batchReq.featureFlags, hf3fs::storage::FeatureFlags::BYPASS_RDMAXMIT)) {
    // 每个目的项持有相应缓冲区的引用，供接收端管理生命周期。
    std::vector<net::OwnedRDMADestination> destinations;
    destinations.reserve(batchIOs.size());
    // 按最终发包顺序分配目的编号，内联项仍占原请求下标。
    for (uint32_t index = 0; index < batchIOs.size(); ++index) {
      // 仅非内联且长度非零的读需要拉取区间。
      if (!batchIOs[index]->inlineXmit && batchIOs[index]->length != 0) {
        // 让接收协议持有该读对应的远程内存缓冲区。
        destinations.push_back({index, net::OwnedRDMABuffer(batchIOs[index]->rdmabuf())});
        // 保存同一编号，避免把稀疏目的列表当作连续下标。
        pullDestinationIds.push_back(index);
      }
    }
    // 没有实际拉取数据时不申请票据。
    if (!destinations.empty()) {
      // 移交目的布局，取得随请求发送的拉取凭据。
      auto ticketResult = messenger_.rdmaPullReceiver().prepareOwnedExplicit(std::move(destinations));
      // 接收资源未准备好时直接拒绝整批，此时消息尚未发出。
      if (UNLIKELY(!ticketResult)) {
        // 将准备错误写回全批，外层按各项状态分类。
        setErrorCodeOfOps(batchIOs, ticketResult.error());
        co_return false;
      }
      // 移入本地票据，保持接收资源直到完成或取消。
      pullTicket.emplace(std::move(*ticketResult));
      // 请求只携带协议描述，资源所有权留在接收侧。
      batchReq.rdmaPull = pullTicket->request();
      // Pull requests cannot also expose legacy RDMA Write buffers. This includes valid
      // zero-length remote buffers, which intentionally have no pull destination.
      // 拉取协议与旧式远端写互斥，连零长度项的远端描述也要清除。
      for (auto &payload : batchReq.payloads) {
        payload.rdmabuf = {};
      }
      // 仅给已登记目的区的载荷设置拉取位。
      for (auto index : pullDestinationIds) {
        batchReq.payloads[index].flags |= ReadFlags::RDMAPULL;
      }
    }
  }

  // 暂存调用结果或异常，先处理未结束的接收票据。
  auto sent = co_await folly::coro::co_awaitTry(
      sendBatchRequest<ReadIO, BatchReadReq, BatchReadRsp, &StorageMessenger::batchRead>(
          messenger_,
          requestCtx,
          // 读批排队后沿用选路快照，客户端不再像普通写那样复核链版本。
          params.routingInfo,
          nodeId,
          batchReq,
          batchIOs,
          // 通用发送层校验结果数量后、移交结果前调用此回调。
          [&](BatchReadRsp &rsp) {
            // 等待拉取完成并核对目的布局，失败会阻止整批结果发布。
            return finishBatchReadRDMAPull(pullTicket,
                                           rsp,
                                           pullDestinationIds,
                                           config_.net_client().rdma_pull().reclaim_timeout());
          }));
  // A completed pull clears its ticket; reclaim any unfinished pull before returning or throwing.
  // 尚有有效请求说明正常收尾没有消耗票据。
  if (pullTicket && pullTicket->request().valid()) {
    // 回收宽限期届满时若仍有已投递的读，取消路径会尝试中断连接并继续等待在途读退出。
    co_await pullTicket->cancelAndTakeOwned(config_.net_client().rdma_pull().reclaim_timeout());
  }
  // 清理完成后才取出消息结果或重新传播协程异常。
  auto response = std::move(sent).value();

  // 通用回填已按响应统计成功量，后续内联复制或校验仍可能把读项改为失败。
  for (auto readIO : batchIOs) {
    // 错误和零字节读没有需要复制的数据。
    if (readIO->result.lengthInfo && *readIO->result.lengthInfo > 0) {
      // 只为提供了目标地址的内联读复制，远程传输已经指定目的区。
      if (readIO->inlineXmit && readIO->data != nullptr) {
        // 由读对象核对返回长度，再按请求容量限制复制量。
        readIO->setData(&readIO->result.allocatedBuf.data[0], readIO->result.allocatedBuf.data.size());
      }
    }
  }

  // 未要求校验时省去整批数据扫描。
  if (params.checksum != ChecksumType::NONE) {
    // 根据配置在后台或当前执行路径计算，返回前等待校验结束。
    co_await maybeOffloadToBgPool(requestCtx.clientConfig.offload_checksum_computation(), [&]() {
      // 对合并批中各个原始读对象分别核对。
      for (auto readIO : batchIOs) {
        // 正长度读还需有用户目的地址才会复算，仅保留响应内联数据的读会跳过。
        if (readIO->result.lengthInfo && *readIO->result.lengthInfo > 0)
          // 校验不符会改写该项错误，外层重试看到的是校验后的状态。
          readIO->verifyChecksum(requestCtx.debugFlags.injectClientError());
      }
    });
  }

  // 布尔值反映批响应是否可用，读校验失败仍由原操作报告。
  co_return bool(response);
}

// read operation

// 接收上层拆出的块读，调用级配额覆盖校验、各轮发送及失败汇总。
CoTryTask<void> StorageClientImpl::batchRead(std::span<ReadIO> readIOs,
                                             const flat::UserInfo &userInfo,
                                             const ReadOptions &options,
                                             std::vector<ReadIO *> *failedIOs) {
  // 守卫随本次用户调用存活，返回时释放读调用名额。
  SemaphoreGuard userCallGuard(readConcurrencyLimit_.getUserCallSemaphore());
  // 先等待调用额度，再进入本次读的统计与重试流程。
  co_await userCallGuard.coWait();
  // 同一用户调用的所有批和重试共用上下文。
  ClientRequestContext requestCtx(MethodType::batchRead,
                                  effectiveUserInfo(userInfo),
                                  &options.debug(),
                                  config_,
                                  readIOs.size());
  // 只复制指针，使上层能在原数组读取每块结果。
  std::vector<ReadIO *> readIOPtrs = createVectorOfPtrsFromOps(readIOs);
  std::vector<ReadIO *> failedIOVec;
  // 未要求返回失败列表时仍用局部列表完成统计。
  if (failedIOs == nullptr) failedIOs = &failedIOVec;
  // 用生效的用户身份发起重试，等待期间保留输入视图和局部列表。
  co_return co_await batchReadWithRetry(requestCtx, readIOPtrs, effectiveUserInfo(userInfo), options, *failedIOs);
}

// 普通批读与事务的 batchReadDirect 共用此入口，后者直接传入读指针列表。
CoTryTask<void> StorageClientImpl::batchReadWithRetry(ClientRequestContext &requestCtx,
                                                      const std::vector<ReadIO *> &readIOs,
                                                      const flat::UserInfo &userInfo,
                                                      const ReadOptions &options,
                                                      std::vector<ReadIO *> &failedIOs) {
  // 回调每次只接收本轮仍需尝试的操作。
  auto sendOps = [this, &requestCtx, &userInfo, &options](const std::vector<ReadIO *> &ops) -> auto {
    // 单轮函数重新选路和分批，不自行递归重试。
    return batchReadWithoutRetry(requestCtx, ops, userInfo, options);
  };

  // 单项不能超过读批字节上限，是否拒绝目标内存重叠由配置决定。
  bool ok = validateDataRange(readIOs,
                              config_.traffic_control().read().max_batch_bytes(),
                              config_.check_overlapping_read_buffers());

  // 验证失败已写入逐项状态，直接进入统一汇总。
  if (!ok) {
    XLOGF(ERR, "Found invalid IOs in {} read IOs", readIOs.size());
    goto exit;
  }

  // 读仲裁按成功项累计，指定 ETag 时只计匹配项，达标后同组失败项保留错误但不再重发。
  co_await sendOpsWithRetry<ReadIO>(requestCtx, readIOs, sendOps, config_.retry().mergeWith(options.retry()));

exit:
  // 将所有失败读的原地址追加到输出，包括未通过校验和因仲裁达标而停止重试的项。
  collectFailedOps(readIOs, failedIOs, requestCtx);
  // 以最终失败数统计本次调用，避免重试次数放大计数。
  reportNumFailedOps(failedIOs, requestCtx);
  // File::read 还会检查各项 lengthInfo，按实际返回字节数处理短读和空洞。
  co_return Void{};
}

// 执行一次普通读尝试，默认在可服务副本间均衡选择。
CoTryTask<void> StorageClientImpl::batchReadWithoutRetry(ClientRequestContext &requestCtx,
                                                         const std::vector<ReadIO *> &readIOs,
                                                         const flat::UserInfo &userInfo,
                                                         const ReadOptions &options) {
  // collect target/chain infos
  // 固定本轮策略选项，未显式指定时采用负载均衡。
  TargetSelectionSnapshot targetSelectionOptions(options.targetSelection(), TargetSelectionMode::LoadBalance);

  auto routingStart = hf3fs::SteadyClock::now();
  // 获取与路由发布配对的共享快照。
  auto completeRoutingInfo = currentRoutingInfo_.load(std::memory_order_acquire);
  // 仅成功选路的读进入批处理，其他项已带选路错误。
  auto targetedOps = selectRoutingTargetForOps(requestCtx, completeRoutingInfo.get(), targetSelectionOptions, readIOs);
  // 用别名共享指针保留完整快照，消息发送时仍可查询节点。
  auto routingInfo = convertRoutingInfo(std::move(completeRoutingInfo));
  routing_latency.addSample(hf3fs::SteadyClock::now() - routingStart, requestCtx.requestTagSet);

  // 等待本轮所有读批完成，再由外层查看逐项状态。
  co_await processReadBatches(requestCtx, routingInfo, targetedOps, userInfo, options);

  co_return Void{};
}

// 单块读取复用批读的流控、选路及错误回填。
CoTryTask<void> StorageClientImpl::read(ReadIO &readIO, const flat::UserInfo &userInfo, const ReadOptions &options) {
  // 用单元素视图直接引用调用者的读对象。
  std::span<ReadIO> readIOs(&readIO, 1);
  // 调用者从传入的读对象取得实际长度或失败状态。
  co_return co_await batchRead(readIOs, userInfo, options);
}

// write operation

// 接收上层的块写数组，在一次调用额度内完成所有重试。
CoTryTask<void> StorageClientImpl::batchWrite(std::span<WriteIO> writeIOs,
                                              const flat::UserInfo &userInfo,
                                              const WriteOptions &options,
                                              std::vector<WriteIO *> *failedIOs) {
  // 写调用有独立于读路径的并发配额。
  SemaphoreGuard userCallGuard(writeConcurrencyLimit_.getUserCallSemaphore());
  // 等待名额后才开始该次写调用，协程返回时守卫归还名额。
  co_await userCallGuard.coWait();
  // 在多批发送间共享用户身份、调试选项与本轮超时。
  ClientRequestContext requestCtx(MethodType::batchWrite,
                                  effectiveUserInfo(userInfo),
                                  &options.debug(),
                                  config_,
                                  writeIOs.size());
  // 保留原写对象地址，便于重试复用更新身份和回填结果。
  std::vector<WriteIO *> writeIOPtrs = createVectorOfPtrsFromOps(writeIOs);
  std::vector<WriteIO *> failedIOVec;
  // 调用者省略输出时把失败指针收集到本地。
  if (failedIOs == nullptr) failedIOs = &failedIOVec;
  // 写项借用调用方的数据区，重试时仍可能从同一地址取数。
  co_return co_await batchWriteWithRetry(requestCtx, writeIOPtrs, effectiveUserInfo(userInfo), options, *failedIOs);
}

// 统一检查写入源区间，再按操作结果决定是否重发。
CoTryTask<void> StorageClientImpl::batchWriteWithRetry(ClientRequestContext &requestCtx,
                                                       const std::vector<WriteIO *> &writeIOs,
                                                       const flat::UserInfo &userInfo,
                                                       const WriteOptions &options,
                                                       std::vector<WriteIO *> &failedIOs) {
  // 重试器只在首轮前重置结果，后续每轮只传入仍可重试的写项。
  auto sendOps = [this, &requestCtx, &userInfo, &options](const std::vector<WriteIO *> &ops) -> auto {
    // 本轮发送抛出 OperationCancelled 时，重试器保留成功项并把其余待发项标为取消。
    return batchWriteWithoutRetry(requestCtx, ops, userInfo, options);
  };

  // 用写批字节上限检查单项，并按配置检查源区间重叠。
  bool ok = validateDataRange(writeIOs,
                              config_.traffic_control().write().max_batch_bytes(),
                              config_.check_overlapping_write_buffers());

  // 参数异常跳过通信，保留验证阶段写入的失败状态。
  if (!ok) {
    XLOGF(ERR, "Found invalid IOs in {} write IOs", writeIOs.size());
    goto exit;
  }

  // 已取消的写不重试，永久错误只在客户端配置或本次调用开启 retry_permanent_error 时重试。
  co_await sendOpsWithRetry<WriteIO>(requestCtx, writeIOs, sendOps, config_.retry().mergeWith(options.retry()));

exit:
  // 把失败写项的地址追加到输出，调用者已有的条目不会被清空。
  collectFailedOps(writeIOs, failedIOs, requestCtx);
  // 统计会复查整个输出列表，旧条目若仍指向失败项也会计入。
  reportNumFailedOps(failedIOs, requestCtx);
  // File::write 还要逐项确认 lengthInfo 等于请求字节数，整批通过才推进本地文件长度。
  co_return Void{};
}

// 执行一轮写入，按节点分批并在取得配额后复核链版本。
CoTryTask<void> StorageClientImpl::batchWriteWithoutRetry(ClientRequestContext &requestCtx,
                                                          const std::vector<WriteIO *> &writeIOs,
                                                          const flat::UserInfo &userInfo,
                                                          const WriteOptions &options) {
  // collect target/chain infos

  // 默认策略 HeadTarget 取区域筛选后的首个服务目标，不按冷却记录跳过它。
  TargetSelectionSnapshot targetSelectionOptions(options.targetSelection(), TargetSelectionMode::HeadTarget);

  auto routingStart = hf3fs::SteadyClock::now();
  // 取得本轮完整路由与精简表的共同快照。
  auto completeRoutingInfo = currentRoutingInfo_.load(std::memory_order_acquire);
  // 首轮为全部写项选路，后续只为待重试项选路，找不到目标的项就地记错。
  auto targetedIOs = selectRoutingTargetForOps(requestCtx, completeRoutingInfo.get(), targetSelectionOptions, writeIOs);
  // 批协程通过共享所有权继续使用这份节点表。
  auto routingInfo = convertRoutingInfo(std::move(completeRoutingInfo));
  routing_latency.addSample(hf3fs::SteadyClock::now() - routingStart, requestCtx.requestTagSet);

  // select storage target for each IO and group by node id

  auto batchingStart = hf3fs::SteadyClock::now();
  // 同节点的写可跨链共用调度批，批内每项仍单独构造 WriteReq。
  auto batches = buildBatchesFromOps(requestCtx,
                                     targetedIOs,
                                     config_.traffic_control().write().max_batch_size(),
                                     config_.traffic_control().write().max_batch_bytes(),
                                     config_.traffic_control().write().random_shuffle_requests(),
                                     config_.traffic_control().write().batch_packing_mode());
  batching_latency.addSample(hf3fs::SteadyClock::now() - batchingStart, requestCtx.requestTagSet);

  // create batch read request and communicate with storage service
  // 固定本轮是否重新分配通道，申请与释放必须遵循相同策略。
  const bool reallocateChannel = config_.traffic_control().reallocate_channel();

  // 批次准备完成后开始计算调度排队时间。
  auto batchesReadyTime = hf3fs::SteadyClock::now();
  // 每批独立取得配额，批内写请求交给顺序发送路径。
  auto sendReq =
      [&, this](size_t batchIndex, const NodeId &nodeId, const std::vector<WriteIO *> &batchIOs) -> CoTask<bool> {
    batch_queue_latency.addSample(hf3fs::SteadyClock::now() - batchesReadyTime, requestCtx.requestTagSet);
    auto semWaitStart = hf3fs::SteadyClock::now();
    // 节点级守卫限制同一存储节点上的并发写批。
    SemaphoreGuard perServerReq(writeConcurrencyLimit_.getPerServerSemaphore(nodeId));
    // 先等节点名额，再占用客户端全局写额度。
    co_await perServerReq.coWait();
    auto perServerSemWaitEnd = hf3fs::SteadyClock::now();

    // 两个守卫覆盖版本复查和全部顺序发送，早退也会归还。
    SemaphoreGuard concurrentReq(writeConcurrencyLimit_.getConcurrencySemaphore());
    // 节点名额到手后仍可能等待全局配额。
    co_await concurrentReq.coWait();
    auto semWaitEnd = hf3fs::SteadyClock::now();
    // 分别采集节点等待和两级总等待时间。
    semaphore_latency_per_server.addSample(perServerSemWaitEnd - semWaitStart, requestCtx.requestTagSet);
    semaphore_latency.addSample(semWaitEnd - semWaitStart, requestCtx.requestTagSet);

    // 两级配额到手后按批复核一次链版本，后续逐项发送时不再重查。
    if (!isLatestRoutingInfo(getCurrentRoutingInfo(), batchIOs)) {
      // 任一链缺失或变版都使整批停发，仍有待重试项时外层异步请求刷新，不等新版本到达。
      setErrorCodeOfOps(batchIOs, Status(StorageClientCode::kRoutingVersionMismatch));
      // 本批提前结束，两级守卫在退出时释放已取得的写名额。
      co_return false;
    }

    // 批量申请更新通道，分配器提交失败时撤回该批占用。
    if (!allocateChannelsForOps(chanAllocator_, batchIOs, reallocateChannel)) {
      XLOGF(WARN,
            "Cannot allocate channel ids for {} write IOs, first IO {}",
            batchIOs.size(),
            fmt::ptr(batchIOs.front()));
      // 资源不足时未发送任何写，按资源忙交回重试循环。
      setErrorCodeOfOps(batchIOs, Status(StorageClientCode::kResourceBusy));
      co_return false;
    }

    // 持有配额等待本批的顺序发送，实际状态写回各操作。
    auto statusCode =
        co_await sendWriteRequestsSequentially(requestCtx, batchIOs, routingInfo, nodeId, userInfo, options);

    // 开启重分配时连失败项和未发尾项的通道也在此归还，否则可跨轮沿用。
    if (reallocateChannel) releaseChannelsForOps(chanAllocator_, batchIOs);
    // 返回批级执行状态，具体哪些写失败仍看原操作。
    co_return bool(statusCode);
  };

  // 等本轮所有写批收尾后再由重试层汇总。
  co_await processBatches<WriteIO>(requestCtx, batches, sendReq, config_.traffic_control().write());

  co_return Void{};
}

// 按整批数据量选择写传输方式，使限流判断和实际组包一致。
template <IOType IO>
static void selectWriteBatchTransmission(const ClientRequestContext &requestCtx, std::span<IO *const> ops) {
  size_t requestedBytes = 0;
  // 按各项定义汇总字节，读锁用于比较的内联数据也占用预算。
  for (auto op : ops) requestedBytes += op->dataLen();
  // 读取允许直接放入消息的写字节上限。
  const auto maxInlineWriteBytes = requestCtx.clientConfig.max_inline_write_bytes();
  // 零阈值关闭小批内联优化，恰好达到非零上限仍可内联。
  const bool inlineSmallPayload = maxInlineWriteBytes > 0 && maxInlineWriteBytes >= requestedBytes;
  // 对每个子项保存本轮决定，便于后续组包和分类统计。
  for (auto op : ops) {
    // 没有注册缓冲区时必须内联，即使整批超过阈值。
    op->inlineXmit = op->buffer == nullptr || inlineSmallPayload;
  }
}

// Transmission is selected before admission and reused when constructing the request.
// 判断整个更新序列是否都无需从客户端远程取数。
static bool isInlineXmitOnly(std::span<UpdateOp *const> ops) {
  // 任一写项需要远程传输就不能绕过对应并发限制。
  return std::all_of(ops.begin(), ops.end(), [](const auto op) {
    // 非写更新无需远程取数，读锁比较数据也随消息传输。
    return op->updateType != UpdateType::WRITE || op->inlineXmit;
  });
}

// 把一项普通写封装为独立更新消息，并将成功或错误留在写对象中。
CoTryTask<void> StorageClientImpl::sendWriteRequest(ClientRequestContext &requestCtx,
                                                    WriteIO *writeIO,
                                                    const hf3fs::flat::NodeInfo &nodeInfo,
                                                    const flat::UserInfo &userInfo,
                                                    const WriteOptions &options) {
  // create write request and communicate with storage service

  // 链版本取自本轮选路，服务端据此识别旧路由。
  hf3fs::storage::VersionedChainId vChainId{writeIO->routingTarget.chainId,
                                            hf3fs::storage::ChainVer(writeIO->routingTarget.chainVer)};
  // 带版本的链号和块号组成写目标。
  hf3fs::storage::GlobalKey key{vChainId, hf3fs::storage::ChunkId(writeIO->chunkId)};

  // 普通写每次消息只有一个操作，分别记录单项和请求字节。
  bytes_per_operation.addSample(writeIO->length, requestCtx.requestTagSet);
  bytes_per_request.addSample(writeIO->length, requestCtx.requestTagSet);
  ops_per_request.addSample(1, requestCtx.requestTagSet);

  // 仅在要求校验时读取写入源数据计算校验和。
  if (options.verifyChecksum()) {
    // 可把计算移到后台，但必须等结果就绪再构造载荷。
    co_await maybeOffloadToBgPool(requestCtx.clientConfig.offload_checksum_computation(), [&]() {
      // 按客户端配置的算法更新写对象中的校验信息。
      writeIO->computeChecksum(config_.chunk_checksum_type(), requestCtx.debugFlags.injectClientError());
    });
  }

  // 沿用创建写项时领取的请求号，重试时不因重新发包而改号。
  hf3fs::storage::RequestId requestId(writeIO->requestId);
  // 将请求号与当前更新通道组合，供可靠更新路径识别重发。
  hf3fs::storage::MessageTag tag{clientId_, requestId, writeIO->routingTarget.channel};
  // 把写侧去重和调试开关编码到请求中。
  uint32_t featureFlags = buildFeatureFlagsFromOptions(options);
  // 启用缓冲区检查时通知服务端执行额外验证。
  if (requestCtx.enableWriteRDMABufferCheck) {
    BITFLAGS_SET(featureFlags, hf3fs::storage::FeatureFlags::CHECK_RDMA_BUFFER);
  }

  // 普通写按单项长度决定是否内联，同一调度批内可各不相同。
  selectWriteBatchTransmission<WriteIO>(requestCtx, {&writeIO, 1});

  // 远端描述和内联数据只填入本次选择的那一种。
  net::RDMARemoteBuf rdmabuf;
  UInt8Vector inlinebuf;

  // 内联写将有效数据随消息发送。
  if (writeIO->inlineXmit) {
    // 以用户指定的起点和长度构造内联载荷。
    inlinebuf = UInt8Vector(writeIO->data, writeIO->length);
    BITFLAGS_SET(featureFlags, hf3fs::storage::FeatureFlags::INLINEXMIT_ONLY);
  // 远程路径向服务端提供可读取的注册区间。
  } else {
    // 计算源数据在注册内存中的位置，与文件块偏移无关。
    size_t offset = writeIO->data - writeIO->buffer->data();
    // 限定服务端可取的本次写入长度。
    rdmabuf = writeIO->buffer->toRemoteBuf(offset, writeIO->length);
    BITFLAGS_SET(featureFlags, hf3fs::storage::FeatureFlags::RDMAXMIT_ONLY);
  }

  // 载荷包含块内范围、容量、校验和及条件标签，初始更新版本填零。
  hf3fs::storage::UpdateIO payload{writeIO->offset,
                                   writeIO->length,
                                   writeIO->chunkSize,
                                   key,
                                   rdmabuf,
                                   hf3fs::storage::ChunkVer(0) /*updateVer*/,
                                   UpdateType::WRITE,
                                   writeIO->checksum,
                                   inlinebuf,
                                   writeIO->expectedTag,
                                   writeIO->desiredTag,
                                   writeIO->flags};

  // 把稳定的操作身份与本轮重试次数一起传给服务端。
  hf3fs::storage::WriteReq request{payload, tag, requestCtx.retryCount, userInfo, featureFlags, requestCtx.debugFlags};

  // 经更新专用或共用消息客户端等待写响应。
  auto response =
      co_await callMessengerMethod<WriteReq, WriteRsp, &StorageMessenger::write>(getStorageMessengerForUpdates(),
                                                                                 requestCtx,
                                                                                 nodeInfo,
                                                                                 request);

  // 未取得响应时无法从消息层判断远端是否已经执行。
  if (!response) {
    XLOGF(ERR,
          "Cannot communicate with node {}, error: {}, usercall: #{}, write key: {}",
          nodeInfo.app.nodeId,
          response.error(),
          requestCtx.userCallId,
          key);
    // 将失败写入原对象，顺序发送循环会据此中止本批。
    writeIO->setErrorCode(response.error());
    // 此处正常返回控制权，调用者通过写对象读取通信错误。
    co_return Void{};
  }

  // 移交服务端逐块结果，写对象负责转换为客户端状态码。
  writeIO->setResult(std::move(response->result));

  co_return Void{};
}

// 将多个子更新按输入次序串成一条写载荷链。
template <>
typename hf3fs::storage::WriteReq buildBatchRequest(const ClientRequestContext &requestCtx,
                                                    const ClientId &clientId,
                                                    std::atomic_uint64_t & /*nextRequestId*/,
                                                    const StorageClient::Config & /*config*/,
                                                    const WriteOptions &options,
                                                    const flat::UserInfo &userInfo,
                                                    const std::vector<UpdateOp *> &ops) {
  // 首节点由请求值持有，尾指针只在构造链表时使用。
  UpdateIO payloadHead{};
  UpdateIO *payloadTail = nullptr;

  size_t requestedBytes = 0;
  // 汇总各子更新的数据量用于请求级统计。
  for (auto &op : ops) requestedBytes += op->dataLen();

  // 统计无需远程取数的子项，决定能否标记整批纯远程。
  size_t numInlineXmitOps = 0;

  // 每个子项保留独立块键、更新条件及消息身份。
  for (auto op : ops) {
    // 逐项携带所属链版本，不从批标签推断块位置。
    VersionedChainId vChainId{op->routingTarget.chainId, ChainVer(op->routingTarget.chainVer)};
    GlobalKey key{vChainId, ChunkId(op->chunkId)};

    // 每轮重新建立两类载荷，避免沿用前一项的地址。
    net::RDMARemoteBuf rdmabuf;
    UInt8Vector inlinebuf;

    // 只有写数据操作需要在内联和远程源之间选择。
    if (op->updateType == UpdateType::WRITE) {
      // 复用准入前确定的方式，不在这里重新读取阈值。
      if (op->inlineXmit) {
        // 把该子项的有效字节放入消息。
        inlinebuf = UInt8Vector(op->data, op->length);
        numInlineXmitOps++;
      // 远程写只编码注册区间，服务端随后取数。
      } else {
        // 将子项数据地址换算为其注册缓冲区内偏移。
        size_t offset = op->data - op->buffer->data();
        // 生成长度受当前子写约束的远端描述。
        rdmabuf = op->buffer->toRemoteBuf(offset, op->length);
      }
    // 其他更新没有写入源，但读锁可能携带比较内容。
    } else {
      // 仅在读锁指定了预期内联字节时附加比较数据。
      if (op->updateType == UpdateType::READ_LOCK && !op->expectedInlineData().empty()) {
        const auto expectedData = op->expectedInlineData();
        // 把比较字节复制到协议载荷中。
        inlinebuf.data.assign(expectedData.begin(), expectedData.end());
      }
      // 无远程取数的更新也计入内联项。
      numInlineXmitOps++;
    }

    // 每个节点单独保存请求号、通道、标签与访问时间，后继指针初始为空。
    UpdateIO current{op->offset,
                     op->length,
                     op->chunkSize,
                     key,
                     rdmabuf,
                     ChunkVer(0) /*updateVer*/,
                     op->updateType,
                     op->checksum,
                     inlinebuf,
                     op->expectedTag,
                     op->desiredTag,
                     op->flags,
                     {} /*next*/,
                     UpdateIOTag{op->requestId, op->routingTarget.channel},
                     op->maxAccessTimestamp,
                     op->accessTimestamp};

    // 按输入顺序接到链尾，响应解链时依赖相同顺序。
    list_concat(payloadHead, payloadTail, std::move(current));
  }

  // 记录整条载荷链的总字节和子项数。
  bytes_per_request.addSample(requestedBytes, requestCtx.requestTagSet);
  ops_per_request.addSample(ops.size(), requestCtx.requestTagSet);

  // 非空批以首项提供外层消息身份，内部各项仍有自己的标签。
  auto firstOp = ops.front();
  RequestId requestId(firstOp->requestId);
  // 批标签沿用首项的更新通道。
  MessageTag tag{clientId, requestId, firstOp->routingTarget.channel};
  // 编码适用于整条更新链的写选项。
  uint32_t featureFlags = buildFeatureFlagsFromOptions(options);
  // 需要检查远程缓冲区时设置批级协议位。
  if (requestCtx.enableWriteRDMABufferCheck) {
    BITFLAGS_SET(featureFlags, hf3fs::storage::FeatureFlags::CHECK_RDMA_BUFFER);
  }

  // 没有任何内联项时可明确标为纯远程传输。
  if (numInlineXmitOps == 0) {
    BITFLAGS_SET(featureFlags, hf3fs::storage::FeatureFlags::RDMAXMIT_ONLY);
  // 所有写都内联时标为纯内联，其余混合批保留两位为空。
  } else if (isInlineXmitOnly(ops)) {
    BITFLAGS_SET(featureFlags, hf3fs::storage::FeatureFlags::INLINEXMIT_ONLY);
  }

  // 将完整载荷链连同本轮尝试次数封装为一次写请求。
  return WriteReq{payloadHead, tag, requestCtx.retryCount, userInfo, featureFlags, requestCtx.debugFlags};
}

// 解开组合写响应链，验证结果数量及全成全败约束后才结算。
template <>
CoTryTask<WriteRsp> StorageClientImpl::sendBatchRequest<UpdateOp, WriteReq, WriteRsp, &StorageMessenger::write>(
    StorageMessenger &messenger,
    ClientRequestContext &requestCtx,
    std::shared_ptr<hf3fs::client::RoutingInfo const> routingInfo,
    const NodeId &nodeId,
    const WriteReq &batchReq,
    const std::vector<UpdateOp *> &ops,
    std::function<CoTryTask<void>(WriteRsp &)> beforeCommit) {
  // 写响应没有读拉取收尾步骤，不调用通用提交回调。
  boost::ignore_unused(beforeCommit);
  // 根据选路时持有的快照解析这批更新的节点。
  auto nodeInfo = getNodeInfo(routingInfo, hf3fs::flat::NodeId(nodeId));

  // 节点无法解析时所有子更新都没有发包机会。
  if (!nodeInfo) {
    XLOGF(ERR, "Cannot get node info to communicate with {}", nodeId);
    // 逐项写回同一节点错误，外层还可汇总到组合对象。
    setErrorCodeOfOps(ops, nodeInfo.error());
    co_return makeError(nodeInfo.error());
  }

  // 从通信前开始计时，供整批成功后的带宽计算使用。
  auto startTime = hf3fs::SteadyClock::now();
  // 通过一次写消息发送整条子更新链。
  auto response = co_await callMessengerMethod<WriteReq, WriteRsp, &StorageMessenger::write>(messenger,
                                                                                             requestCtx,
                                                                                             *nodeInfo,
                                                                                             batchReq);

  // 通信失败时没有可供逐个拆分的结果链。
  if (!response) {
    XLOGF(ERR,
          "Cannot communicate with node {}, error: {}, usercall: #{}, routing target: {}, first chunk: {}",
          nodeInfo->app.nodeId,
          response.error(),
          requestCtx.userCallId,
          ops[0]->routingTarget,
          ops[0]->chunkRange());
    // 将消息错误传给每个子项，保留批级错误返回值。
    setErrorCodeOfOps(ops, response.error());
    co_return makeError(response.error());
  }

  // 分开累计内联和远程传输的有效字节及子项数。
  size_t rdmaTxBytes = 0;
  size_t inlineTxBytes = 0;
  size_t rdmaTxOps = 0;
  size_t inlineTxOps = 0;
  // 整批带宽和块吞吐只在响应一致性通过后计算。
  size_t totalDataLen = 0;
  size_t totalNumChunks = 0;
  // 同一请求可包含不同更新类型，分别累计处理块数。
  std::map<UpdateType, size_t> numChunksByType;

  // 预取传输标签和单项字节记录器，供成功路径共用。
  const auto &rdmaTxTagSet = requestCtx.rdmaTxTagSet;
  const auto &inlineTxTagSet = requestCtx.inlineTxTagSet;
  auto rdmabuf_bytes_per_operation = bytes_per_operation.getRecoderWithTag(rdmaTxTagSet);
  auto inline_bytes_per_operation = bytes_per_operation.getRecoderWithTag(inlineTxTagSet);

  // 首个错误代表整批失败，其他错误仍保留在各自操作中。
  status_code_t firstError = StatusCode::kOK;
  // 成功数用于区分全成、全败和协议异常。
  size_t numSucceeded = 0;
  // 实际结果数单独累计，超出预期的节点也必须计数。
  size_t numResults = 0;

  // 从响应移出结果链，由本地指针持有尚未分发的部分。
  CopyablePtr<IOResult> remainingResults = std::make_unique<IOResult>(std::move(response->result));
  // 沿后继指针消费所有节点，直至结果链耗尽。
  while (remainingResults) {
    // 先取走当前节点的所有权。
    auto result = std::move(remainingResults);
    // 分离后继链，避免某一项的结果继续持有其余节点。
    remainingResults = std::move(result->next);
    // 计数先用旧值检查边界，超长链只计数不访问越界操作。
    if (numResults++ >= ops.size()) {
      continue;  // count remaining results but skip processing to avoid OOB access
    }

    // 自增后的计数减一才是当前结果在输入中的位置。
    auto op = ops[numResults - 1];
    // 将已断开后继的结果移入对应更新项。
    op->setResult(std::move(*result));

    // 对重复更新结果单独诊断，仍按子项状态参与整批一致性判断。
    XLOGF_IF(DFATAL,
             op->statusCode() == StorageClientCode::kDuplicateUpdate,
             "[BUG] Operation {} {} has an unexpected status code: {}, routing target: {}",
             fmt::ptr(op),
             op->requestId,
             op->statusCode(),
             op->routingTarget);

    // 根据转换后的操作状态累计成功数。
    if (op->statusCode() == StatusCode::kOK) {
      numSucceeded++;
    // 只记下第一个非成功码，后续错误不替换批级原因。
    } else if (firstError == StatusCode::kOK) {
      firstError = op->statusCode();
    }
  }

  // 过短或过长都破坏逐项对应关系。
  if (numResults != ops.size()) {
    XLOGF(DFATAL,
          "[BUG] Number of results {} does not match number of operations {} in the response from node {}, first "
          "error: {}, first chunk: {}",
          numResults,
          ops.size(),
          nodeId,
          firstError,
          ops[0]->chunkRange());
    Status errorCode(StorageClientCode::kFoundBug, "Mismatched number of results returned from server");
    // 用一致性错误覆盖先前已回填的部分结果。
    setErrorCodeOfOps(ops, errorCode);
    co_return makeError(errorCode);
  }

  // The server must return either all-success or all-failure for a batch.
  // 用成功数与实际返回数比较，判断全批是否完成。
  bool allSucceeded = (numSucceeded == numResults);
  // 零个成功表示服务端整批拒绝或执行失败。
  bool allFailed = (numSucceeded == 0);

  // 同时出现成功和失败违反组合更新响应约定。
  if (!allSucceeded && !allFailed) {
    XLOGF(DFATAL,
          "[BUG] Batch write got partial results: {}/{} ops succeeded, first error: {}, first chunk: {}",
          numSucceeded,
          numResults,
          firstError,
          ops[0]->chunkRange());
    Status errorCode(StorageClientCode::kFoundBug, "Partial success returned from server");
    // 将混合结果统一标为异常，避免调用方接受部分成功。
    setErrorCodeOfOps(ops, errorCode);
    co_return makeError(errorCode);
  }

  // 全失败时返回首个错误，通道去留交给外层策略。
  if (allFailed)
    co_return makeError(firstError);
  // 只有全成功才在此批量归还通道。
  else
    releaseChannelsForOps(chanAllocator_, ops);

  // 再遍历已确认成功的子项，异常响应不会进入流量统计。
  for (size_t opIdx = 0; opIdx < ops.size(); ++opIdx) {
    auto op = ops[opIdx];
    XLOGF_IF(INFO,
             requestCtx.retryCount > 0,
             "Write IO #{} {} with id {} done, #{} retry, routing target: {}, chunk id: {}",
             opIdx,
             fmt::ptr(op),
             op->requestId,
             requestCtx.retryCount,
             op->routingTarget,
             op->chunkId);

    // 读取实际完成长度和处理块数，分别累计。
    auto opResultLen = op->resultLen();
    auto opNumChunks = op->numProcessedChunks();
    totalDataLen += opResultLen;
    totalNumChunks += opNumChunks;
    // 按子项类型额外归集，区分写入、截断和删除等操作。
    numChunksByType[op->updateType] += opNumChunks;

    // 内联项使用内联标签统计实际完成量。
    if (op->inlineXmit) {
      inlineTxOps++;
      inlineTxBytes += opResultLen;
      inline_bytes_per_operation->addSample(opResultLen);
    // 远程项单独计数并采样长度。
    } else {
      rdmaTxOps++;
      rdmaTxBytes += opResultLen;
      rdmabuf_bytes_per_operation->addSample(opResultLen);
    }
  }

  // 计算本次组合更新从调用到响应核对结束的耗时。
  Duration elapsedTime(hf3fs::SteadyClock::now() - startTime);
  // 以所有成功子项的字节总量计算请求带宽。
  double bytesPerSec = requestCtx.computeBandwidth(totalDataLen, elapsedTime);
  // 无有效数据流量时不写入带宽分布。
  if (bytesPerSec > 0.0) request_bw.addSample(bytesPerSec, requestCtx.requestTagSet);

  // 将组合请求汇总到用户调用及各传输方式的指标。
  reportTxMetrics(requestCtx,
                  totalNumChunks,
                  totalDataLen,
                  rdmaTxTagSet,
                  rdmaTxOps,
                  rdmaTxBytes,
                  inlineTxTagSet,
                  inlineTxOps,
                  inlineTxBytes);

  // 逐个上报本批实际出现的更新类型。
  for (const auto &[updateType, numChunks] : numChunksByType) {
    // 使用更新类型名称作为请求与用户统计的共同标签值。
    const auto updateTypeStr = magic_enum::enum_name(updateType);
    const auto updateTypeTagSet = requestCtx.requestTagSet.newTagSet(monitor::TagKey::kTag, updateTypeStr);
    const auto userUpdateTypeTagSet = requestCtx.userTagSet.newTagSet(monitor::TagKey::kTag, updateTypeStr);
    // 同一类型的块数分别记到整体和用户维度。
    num_processed_chunks.addSample(numChunks, updateTypeTagSet);
    num_processed_chunks_per_user.addSample(numChunks, userUpdateTypeTagSet);
  }

  // 结果链已交给各子项，返回响应表示整批一致性检查通过。
  co_return response;
}

// 普通写批共用目标节点，逐条等待写响应，遇到首个失败即停。
CoTryTask<void> StorageClientImpl::sendWriteRequestsSequentially(
    ClientRequestContext &requestCtx,
    const std::vector<WriteIO *> &writeIOs,
    std::shared_ptr<hf3fs::client::RoutingInfo const> routingInfo,
    NodeId nodeId,
    const flat::UserInfo &userInfo,
    const WriteOptions &options) {
  // 同一批只解析一次节点信息。
  auto nodeInfo = getNodeInfo(routingInfo, hf3fs::flat::NodeId(nodeId));

  // 节点无效时没有任何一项可以发出。
  if (!nodeInfo) {
    XLOGF(ERR, "Cannot get node info to communicate with {}", nodeId);
    // 给所有写项填入节点错误，避免把未发送项误当成功。
    setErrorCodeOfOps(writeIOs, nodeInfo.error());
    co_return makeError(nodeInfo.error());
  }

  // 累计已成功前缀的内联与远程传输量。
  size_t rdmaTxBytes = 0;
  size_t inlineTxBytes = 0;
  size_t rdmaTxOps = 0;
  size_t inlineTxOps = 0;
  // 处理块数和实际字节数用于本批总吞吐。
  size_t totalDataLen = 0;
  size_t totalNumChunks = 0;

  // 预取两类记录器，循环中按单项实际传输方式选择。
  const auto &rdmaTxTagSet = requestCtx.rdmaTxTagSet;
  const auto &inlineTxTagSet = requestCtx.inlineTxTagSet;
  auto rdmabuf_bytes_per_operation = bytes_per_operation.getRecoderWithTag(rdmaTxTagSet);
  auto inline_bytes_per_operation = bytes_per_operation.getRecoderWithTag(inlineTxTagSet);

  // 初始没有失败，遇到首个错误后不再推进本批。
  status_code_t firstError = StatusCode::kOK;
  // 计时覆盖顺序等待的全部请求，包括导致中止的尝试。
  auto startTime = hf3fs::SteadyClock::now();

  // 批内按顺序推进，不要求不同批之间串行。
  for (auto &writeIO : writeIOs) {
    // 等当前写回填状态后才决定是否发下一项。
    co_await sendWriteRequest(requestCtx, writeIO, *nodeInfo, userInfo, options);

    // 普通写也检查异常的重复更新状态，后续按该项状态决定是否继续。
    XLOGF_IF(DFATAL,
             writeIO->statusCode() == StorageClientCode::kDuplicateUpdate,
             "[BUG] Operation {} {} has an unexpected status code: {}, routing target: {}",
             fmt::ptr(writeIO),
             writeIO->requestId,
             writeIO->statusCode(),
             writeIO->routingTarget);

    // 仅确认成功的写才可以结算并归还更新通道。
    if (writeIO->statusCode() == StatusCode::kOK) {
      XLOGF_IF(INFO,
               requestCtx.retryCount > 0,
               "Write IO {} with id {} done, #{} retry, routing target: {}, chunk id: {}",
               fmt::ptr(writeIO),
               writeIO->requestId,
               requestCtx.retryCount,
               writeIO->routingTarget,
               writeIO->chunkId);

      // 统计返回长度和块数，避免把未发出的尾项计入。
      auto opResultLen = writeIO->resultLen();
      auto opNumChunks = writeIO->numProcessedChunks();
      totalDataLen += opResultLen;
      totalNumChunks += opNumChunks;
      // 该写已经成功，后续失败不影响其通道复用。
      releaseChannelsForOp(chanAllocator_, writeIO);

      // 随消息发送的写入数据计入内联流量。
      if (writeIO->inlineXmit) {
        inlineTxOps++;
        inlineTxBytes += opResultLen;
        inline_bytes_per_operation->addSample(opResultLen);
      // 经注册区取数的写入单独统计。
      } else {
        rdmaTxOps++;
        rdmaTxBytes += opResultLen;
        rdmabuf_bytes_per_operation->addSample(opResultLen);
      }
    // 一项失败就停止本批，已成功的前缀不会随它重发。
    } else {
      // 保存触发中止的错误，稍后作为批级返回值。
      firstError = writeIO->statusCode();
      // 未发尾项保留初始状态或上轮错误，预算耗尽时只给仍未初始化的项补超时。
      break;
    }
  }

  // 已完成前缀的带宽按本批实际耗时计算。
  Duration elapsedTime(hf3fs::SteadyClock::now() - startTime);
  double bytesPerSec = requestCtx.computeBandwidth(totalDataLen, elapsedTime);
  // 即便后续失败，只要已产生正带宽仍记录样本。
  if (bytesPerSec > 0.0) request_bw.addSample(bytesPerSec, requestCtx.requestTagSet);

  // 汇报已经确认的完成量，不因批级失败抹去成功前缀。
  reportTxMetrics(requestCtx,
                  totalNumChunks,
                  totalDataLen,
                  rdmaTxTagSet,
                  rdmaTxOps,
                  rdmaTxBytes,
                  inlineTxTagSet,
                  inlineTxOps,
                  inlineTxBytes);

  // 循环未遇到错误才返回批级成功。
  if (firstError == StatusCode::kOK) {
    co_return Void{};
  // 有失败时返回第一个中止原因，逐项结果仍由调用方持有。
  } else {
    co_return makeError(firstError);
  }
}

// 单项写沿用批写的通道分配、重试和结果回填规则。
CoTryTask<void> StorageClientImpl::write(WriteIO &writeIO,
                                         const flat::UserInfo &userInfo,
                                         const WriteOptions &options) {
  // 单元素视图直接引用原写对象，不复制数据区。
  std::span<WriteIO> writeIOs(&writeIO, 1);
  // 等待批写完成后由原对象保存该块的写入结果。
  co_return co_await batchWrite(writeIOs, userInfo, options);
}

// query last chunk

// 过滤非法查询或删除范围，合法项仍可继续独立发送。
template <OpType Op>
std::vector<Op *> validateChunkIdRange(const std::vector<Op *> &ops) {
  // 保留原操作指针，便于最终同时汇总有效与无效项。
  std::vector<Op *> validOps;
  validOps.reserve(ops.size());

  // 逐项检查编码、边界顺序和处理数量。
  for (size_t opIndex = 0; opIndex < ops.size(); opIndex++) {
    auto op = ops[opIndex];
    // 默认按块号范围解释，只有列表操作可能改按时间扫描。
    bool timestampRange = false;
    // 在编译期限制时间字段访问，其他范围操作没有这个参数。
    if constexpr (std::is_same_v<Op, ListChunksOp>) {
      // 是否提供时间区间决定是否检查块号编码及顺序。
      timestampRange = op->timestampRange.has_value();
    }
    // 时间扫描无需按普通块号区间验证编码。
    if (!timestampRange) {
      // 编码不兼容时保留验证器的具体错误，跳过这一项。
      if (auto valid = validateChunkIdRangeEncoding(op->range); !valid) {
        op->setErrorCode(std::move(valid.error()));
        continue;
      }
    }
    // 末块查询对有序块号另有范围限制。
    if constexpr (std::is_same_v<Op, QueryLastChunkOp>) {
      // 有序块号的非空范围若超出单块表示形式，须改用列表查询。
      if (op->range.begin.isOrdered() && op->range.begin < op->range.end &&
          op->range.end != op->range.begin.rangeEndForCurrentChunk()) {
        // 拒绝不受支持的有序范围，避免返回含义不明的末块。
        op->setErrorCode(
            Status(StatusCode::kInvalidArg, "queryLastChunk does not support ordered chunk ID ranges; use listChunks"));
        continue;
      }
    }
    // 非时间范围不能反向，所有模式的处理数量上限都必须非零。
    if ((!timestampRange && op->range.begin > op->range.end) || op->range.maxNumChunkIdsToProcess == 0) {
      XLOGF(ERR,
            "#{}/{} Invalid chunk id range: begin {} > end {} or maxNumChunkIdsToProcess {} == 0",
            opIndex + 1,
            ops.size(),
            op->range.begin,
            op->range.end,
            op->range.maxNumChunkIdsToProcess);
      // 只标记当前非法项，不撤销前面已通过的范围。
      op->setErrorCode(Status(StorageClientCode::kInvalidArg));
    // 通过验证的项按原次序进入候选集合。
    } else {
      validOps.push_back(op);
    }
  }

  // 调用方只重试有效子集，最终仍从全集提取失败。
  return validOps;
}

// 对每个范围查询末块，保留非法范围及重试耗尽的逐项错误。
CoTryTask<void> StorageClientImpl::queryLastChunk(std::span<QueryLastChunkOp> ops,
                                                  const flat::UserInfo &userInfo,
                                                  const ReadOptions &options,
                                                  std::vector<QueryLastChunkOp *> *failedOps) {
  // 末块查询与其他查询共用调用级额度。
  SemaphoreGuard userCallGuard(queryConcurrencyLimit_.getUserCallSemaphore());
  // 等到名额后才进入范围检查和重试。
  co_await userCallGuard.coWait();
  // 用原始范围数建立本次末块查询的统计上下文。
  ClientRequestContext requestCtx(MethodType::queryLastChunk,
                                  effectiveUserInfo(userInfo),
                                  &options.debug(),
                                  config_,
                                  ops.size());

  // 后续仅调整指针集合，不移动调用者的结果槽。
  auto opsPtrs = createVectorOfPtrsFromOps(ops);

  std::vector<QueryLastChunkOp *> failedIOVec;
  // 未传失败输出时用本地数组接收最终失败项。
  if (failedOps == nullptr) failedOps = &failedIOVec;

  // 单轮回调捕获本次查询选项，输入由重试器缩减。
  auto sendOps = [this, &requestCtx, &userInfo, &options](const std::vector<QueryLastChunkOp *> &ops) -> auto {
    // 使用有效用户身份执行一次查询尝试。
    return queryLastChunkWithoutRetry(requestCtx, ops, effectiveUserInfo(userInfo), options);
  };

  // 先排除非法编码和不支持的有序块号范围。
  auto validOps = validateChunkIdRange(opsPtrs);

  // 没有可发送范围时直接汇总，避免构造空批。
  if (validOps.empty()) {
    XLOGF(ERR, "Empty list of ops: all the {} query ops are invalid", opsPtrs.size());
    goto exit;
  }

  // 仅对合法查询应用合并后的重试预算。
  co_await sendOpsWithRetry<QueryLastChunkOp>(requestCtx,
                                              validOps,
                                              sendOps,
                                              config_.retry().mergeWith(options.retry()));

exit:
  // 从完整输入收集错误，保留验证阶段被剔除的项。
  collectFailedOps(opsPtrs, *failedOps, requestCtx);
  // 按最后仍失败的范围数量统计。
  reportNumFailedOps(*failedOps, requestCtx);
  co_return Void{};
}

// 单轮末块查询按节点聚合，排队后再确认路由是否有效。
CoTryTask<void> StorageClientImpl::queryLastChunkWithoutRetry(ClientRequestContext &requestCtx,
                                                              const std::vector<QueryLastChunkOp *> &ops,
                                                              const flat::UserInfo &userInfo,
                                                              const ReadOptions &options) {
  // collect target/chain infos

  // 末块查询默认选择链头，区别于普通读的均衡策略。
  TargetSelectionSnapshot targetSelectionOptions(options.targetSelection(), TargetSelectionMode::HeadTarget);

  // 固定本轮查询所使用的完整路由。
  auto completeRoutingInfo = currentRoutingInfo_.load(std::memory_order_acquire);
  // 未能选路的范围保留错误，其余继续分批。
  auto targetedOps = selectRoutingTargetForOps(requestCtx, completeRoutingInfo.get(), targetSelectionOptions, ops);
  // 保留节点表所属快照，避免排队期间被更新替换后失效。
  auto routingInfo = convertRoutingInfo(std::move(completeRoutingInfo));

  // select head target for each operation and group by node id

  // 按查询流控配置切分同节点范围。
  auto batches = buildBatchesFromOps(requestCtx,
                                     targetedOps,
                                     config_.traffic_control().query().max_batch_size(),
                                     SIZE_MAX,
                                     config_.traffic_control().query().random_shuffle_requests(),
                                     config_.traffic_control().query().batch_packing_mode());

  // create batch request and communicate with storage service

  // 每个批协程只负责一个目标节点的末块查询。
  auto sendReq = [&, this](size_t batchIndex,
                           const NodeId &nodeId,
                           const std::vector<QueryLastChunkOp *> &batchOps) -> CoTask<bool> {
    // 节点守卫限制发往同一节点的查询并发。
    SemaphoreGuard perServerReq(queryConcurrencyLimit_.getPerServerSemaphore(nodeId));
    // 等到节点名额再参与全局查询竞争。
    co_await perServerReq.coWait();

    // 全局守卫在响应处理或早退时自动释放。
    SemaphoreGuard concurrentReq(queryConcurrencyLimit_.getConcurrencySemaphore());
    // 两级名额均取得后才进入组包。
    co_await concurrentReq.coWait();

    // 排队时任一相关链发生变化都使整批旧选路失效。
    if (!isLatestRoutingInfo(getCurrentRoutingInfo(), batchOps)) {
      // 标记版本错误，让外层重新获取快照。
      setErrorCodeOfOps(batchOps, Status(StorageClientCode::kRoutingVersionMismatch));
      co_return false;
    }

    // 将各查询范围按批内顺序关联到同一消息号。
    auto batchReq = buildBatchRequest<QueryLastChunkOp, QueryLastChunkReq>(requestCtx,
                                                                           clientId_,
                                                                           nextRequestId_,
                                                                           config_,
                                                                           options,
                                                                           userInfo,
                                                                           batchOps);

    // 经普通消息客户端发送并按下标回填末块查询结果。
    auto response = co_await sendBatchRequest<QueryLastChunkOp,
                                              QueryLastChunkReq,
                                              QueryLastChunkRsp,
                                              &StorageMessenger::queryLastChunk>(messenger_,
                                                                                 requestCtx,
                                                                                 routingInfo,
                                                                                 nodeId,
                                                                                 batchReq,
                                                                                 batchOps);

    // 批响应可用性与各范围是否成功分别表达。
    co_return bool(response);
  };

  // 所有节点的查询都结束后，重试器才能筛选失败范围。
  co_await processBatches<QueryLastChunkOp>(requestCtx, batches, sendReq, config_.traffic_control().query());

  co_return Void{};
}

// remove chunks

// 验证删除范围并区分精确单块删除与需要服务端扫描的范围删除。
CoTryTask<void> StorageClientImpl::removeChunks(std::span<RemoveChunksOp> ops,
                                                const flat::UserInfo &userInfo,
                                                const WriteOptions &options,
                                                std::vector<RemoveChunksOp *> *failedOps) {
  // 整次删除占用删除调用名额，包括嵌套的点删除过程。
  SemaphoreGuard userCallGuard(removeConcurrencyLimit_.getUserCallSemaphore());
  // 等待删除路径的入口额度。
  co_await userCallGuard.coWait();
  // 两种删除路径最终都按原始操作集合汇总。
  ClientRequestContext requestCtx(MethodType::removeChunks,
                                  effectiveUserInfo(userInfo),
                                  &options.debug(),
                                  config_,
                                  ops.size());

  // 保留原范围操作指针，转换成更新后仍要向它们回填。
  auto opsPtrs = createVectorOfPtrsFromOps(ops);
  std::vector<RemoveChunksOp *> failedIOVec;
  // 未提供输出数组时本地保留失败指针用于统计。
  if (failedOps == nullptr) failedOps = &failedIOVec;

  // 此回调只供需要扫描的范围删除重试使用。
  auto sendOps = [this, &requestCtx, &userInfo, &options](const std::vector<RemoveChunksOp *> &ops) -> auto {
    // 每轮以生效身份调用范围删除消息路径。
    return removeChunksWithoutRetry(requestCtx, ops, effectiveUserInfo(userInfo), options);
  };

  // 在判定单块之前先排除编码和边界不合法的范围。
  auto validOps = validateChunkIdRange(opsPtrs);

  // [id, id.rangeEndForCurrentChunk()) removes exactly id. With byte-inverted metadata
  // keys, a descending scan from this upper bound can skip id. Route point removes
  // through the update path to avoid a range scan.
  // 分开保存两种删除操作，指针仍指向同一个输入数组。
  std::vector<RemoveChunksOp *> pointOps;
  std::vector<RemoveChunksOp *> rangeOps;
  // 只对通过校验的区间选择删除协议。
  for (auto op : validOps) {
    // 上界恰为当前块的专用结束键时可精确定位单块。
    if (op->range.end == op->range.begin.rangeEndForCurrentChunk()) {
      // 点删除走更新协议，避免反向扫描因键编码而漏掉目标。
      pointOps.push_back(op);
    // 其余区间仍交给服务端按范围扫描。
    } else {
      rangeOps.push_back(op);
    }
  }

  // 全部无效时两条发送路径都跳过。
  if (validOps.empty()) {
    XLOGF(ERR, "Empty list of ops: all the {} remove ops are invalid", opsPtrs.size());
    goto exit;
  }

  // 存在单块项就先执行转换后的组合更新。
  if (!pointOps.empty()) {
    // 等待点删除结果回填后再开始范围批，不把两者放进同一重试集合。
    co_await removePointChunks(pointOps, effectiveUserInfo(userInfo), options);
  }

  // 即使点删除有逐项错误，剩余范围仍使用独立的重试预算。
  if (!rangeOps.empty()) {
    // 范围删除按独立操作状态重试，已处理的点删除不再参与。
    co_await sendOpsWithRetry<RemoveChunksOp>(requestCtx,
                                              rangeOps,
                                              sendOps,
                                              config_.retry().mergeWith(options.retry()));
  }

exit:
  // 统一检查原数组，兼收参数、点删除和范围删除三类失败。
  collectFailedOps(opsPtrs, *failedOps, requestCtx);
  // 按原删除接口的粒度报告最终失败量。
  reportNumFailedOps(*failedOps, requestCtx);
  co_return Void{};
}

// Remove exactly one chunk per op via the update path (UpdateType::REMOVE), like
// KeyStore::batchRemove.  Unlike the range-remove RPC this needs no server-side range scan, so it
// is exact in every chunk id namespace, including variable-length ones where a longer id may
// extend the target id.
// 用单块更新实现精确删除，再转换回范围删除接口的结果格式。
CoTryTask<void> StorageClientImpl::removePointChunks(const std::vector<RemoveChunksOp *> &ops,
                                                     const flat::UserInfo &userInfo,
                                                     const WriteOptions &options) {
  // 本地数组拥有转换得到的更新对象，直到异步发送和回填结束。
  std::vector<UpdateOp> removeUpdates;
  removeUpdates.reserve(ops.size());
  // 保持与原点删除相同的顺序，便于按下标映射结果。
  for (auto op : ops) {
    // 将范围起点作为精确块号，并保留删除条件和用户上下文。
    removeUpdates.push_back(createRemoveUpdate(op->chainId(),
                                               op->range.begin,
                                               op->flags,
                                               op->expectedEtag,
                                               op->maxAccessTimestamp,
                                               op->userCtx));
  }

  // One MultiUpdateIO per remove keeps each op an independent retry unit; the spans borrow
  // elements from removeUpdates.
  // 更新数组构造完毕后再创建借用它的组合视图。
  std::vector<MultiUpdateIO> multiUpdates;
  multiUpdates.reserve(removeUpdates.size());
  // 每项单独包装，避免多个点删除共用一个重试状态。
  for (auto &removeUpdate : removeUpdates) {
    // 单元素视图借用当前更新，之后不能再使底层数组重新分配。
    multiUpdates.push_back(createMultiUpdateIO(std::span<UpdateOp>(&removeUpdate, 1)));
  }

  // 复用组合写的选路、通道分配与重试，等待全部更新结束。
  co_await batchMultiUpdate(std::span<MultiUpdateIO>(multiUpdates), userInfo, options);

  // 按创建顺序把更新结果映射回原删除操作。
  for (size_t i = 0; i < ops.size(); i++) {
    auto &removeUpdate = removeUpdates[i];
    // 成功还需要区分实际删除和目标原本不存在。
    if (removeUpdate.success()) {
      // Removing an absent chunk succeeds with a NONE checksum; a range remove reports such a
      // chunk as 0 chunks removed, so mirror that here.
      // 无校验和表示没有删到块，仍按成功返回零个。
      uint32_t numRemoved = removeUpdate.result.checksum.type != ChecksumType::NONE ? 1 : 0;
      // 精确删除最多命中一个块，不会有需要继续扫描的余项。
      ops[i]->result = RemoveChunksResult(Void{}, numRemoved, false /*moreChunksInRange*/);
    // 失败时保留该更新的具体状态供原接口收集。
    } else {
      ops[i]->result = RemoveChunksResult(removeUpdate.status());
    }
  }

  co_return Void{};
}

// 对需要扫描的删除范围执行一轮链头选路与批发送。
CoTryTask<void> StorageClientImpl::removeChunksWithoutRetry(ClientRequestContext &requestCtx,
                                                            const std::vector<RemoveChunksOp *> &ops,
                                                            const flat::UserInfo &userInfo,
                                                            const WriteOptions &options) {
  // collect target/chain infos

  // 默认将范围删除交给链头处理。
  TargetSelectionSnapshot targetSelectionOptions(options.targetSelection(), TargetSelectionMode::HeadTarget);

  // 固定当前完整快照，避免节点和链版本来自不同轮次。
  auto completeRoutingInfo = currentRoutingInfo_.load(std::memory_order_acquire);
  // 给本轮有效删除范围选定目标。
  auto targetedOps = selectRoutingTargetForOps(requestCtx, completeRoutingInfo.get(), targetSelectionOptions, ops);
  // 通过别名指针让该快照存活到删除消息结束。
  auto routingInfo = convertRoutingInfo(std::move(completeRoutingInfo));

  // select head target for each operation and group by node id

  // 按删除操作的批量配置聚合同节点范围。
  auto batches = buildBatchesFromOps(requestCtx,
                                     targetedOps,
                                     config_.traffic_control().remove().max_batch_size(),
                                     SIZE_MAX,
                                     config_.traffic_control().remove().random_shuffle_requests(),
                                     config_.traffic_control().remove().batch_packing_mode());

  // create batch request and communicate with storage service

  // 每个删除批独立申请并发名额和更新通道。
  auto sendReq = [&, this](size_t batchIndex,
                           const NodeId &nodeId,
                           const std::vector<RemoveChunksOp *> &batchOps) -> CoTask<bool> {
    // 守卫负责归还该节点的删除并发名额。
    SemaphoreGuard perServerReq(removeConcurrencyLimit_.getPerServerSemaphore(nodeId));
    // 先限制单节点压力，再申请全局额度。
    co_await perServerReq.coWait();

    // 全局删除额度覆盖发包和回填过程。
    SemaphoreGuard concurrentReq(removeConcurrencyLimit_.getConcurrencySemaphore());
    // 等待期间尚未申请更新通道。
    co_await concurrentReq.coWait();

    // 重新检查本批范围所属链，旧版本不能继续删除。
    if (!isLatestRoutingInfo(getCurrentRoutingInfo(), batchOps)) {
      // 把版本变化作为整批重新选路的理由。
      setErrorCodeOfOps(batchOps, Status(StorageClientCode::kRoutingVersionMismatch));
      co_return false;
    }

    // 范围删除每次发送都重新申请通道，按该范围最多处理的块数预留连续序号。
    if (!allocateChannelsForOps(chanAllocator_, batchOps, true /*reallocate*/)) {
      XLOGF(WARN, "Cannot allocate channel ids for {} ops, first op {}", batchOps.size(), fmt::ptr(batchOps.front()));
      // 申请失败时标记资源忙，本轮不会发送部分删除。
      setErrorCodeOfOps(batchOps, Status(StorageClientCode::kResourceBusy));
      co_return false;
    }

    // 每条范围携带自己的请求号、通道及条件。
    auto batchReq = buildBatchRequest<RemoveChunksOp, RemoveChunksReq>(requestCtx,
                                                                       clientId_,
                                                                       nextRequestId_,
                                                                       config_,
                                                                       options,
                                                                       userInfo,
                                                                       batchOps);

    // 通过更新消息客户端等待服务端扫描结果并逐项回填。
    auto response =
        co_await sendBatchRequest<RemoveChunksOp, RemoveChunksReq, RemoveChunksRsp, &StorageMessenger::removeChunks>(
            getStorageMessengerForUpdates(),
            requestCtx,
            routingInfo,
            nodeId,
            batchReq,
            batchOps);

    // always release channels for remove ops regardless of success or failure,
    // since we would reallocate channels in next retry
    // 不论响应成败都归还仍持有的通道，下一轮重新分配。
    releaseChannelsForOps(chanAllocator_, batchOps);
    // 范围删除失败也可能带回已删块数，后续重试回填会替换该结果，不在这里累加。
    co_return bool(response);
  };

  // 按删除并发窗口执行并等待全部批次。
  co_await processBatches<RemoveChunksOp>(requestCtx, batches, sendReq, config_.traffic_control().remove());

  co_return Void{};
}

// truncate chunks

// 验证每个截断目标长度是否在声明的块容量内。
std::vector<TruncateChunkOp *> validateChunkSize(const std::vector<TruncateChunkOp *> &ops) {
  // 仅收集可以进入选路的截断指针。
  std::vector<TruncateChunkOp *> validOps;
  validOps.reserve(ops.size());

  // 逐块校验，不让一个非法长度阻塞其他块。
  for (size_t opIndex = 0; opIndex < ops.size(); opIndex++) {
    auto op = ops[opIndex];
    // 允许长度等于容量，超过容量才拒绝。
    if (op->chunkLen > op->chunkSize) {
      XLOGF(ERR,
            "#{}/{} Invalid chunk length/size: length {} > size {}",
            opIndex + 1,
            ops.size(),
            op->chunkLen,
            op->chunkSize);
      // 在原对象记录参数错误，供调用者按上下文定位失败。
      op->setErrorCode(Status(StorageClientCode::kInvalidArg));
    // 合法项按输入顺序保留。
    } else {
      validOps.push_back(op);
    }
  }

  // 返回可发送子集，未通过的项仍在原集合中。
  return validOps;
}

// 批量截断后返回失败项，写前截断的调用者可据此跳过相应写入。
CoTryTask<void> StorageClientImpl::truncateChunks(std::span<TruncateChunkOp> ops,
                                                  const flat::UserInfo &userInfo,
                                                  const WriteOptions &options,
                                                  std::vector<TruncateChunkOp *> *failedOps) {
  // 截断有自己的调用并发限制，不占普通写的入口额度。
  SemaphoreGuard userCallGuard(truncateConcurrencyLimit_.getUserCallSemaphore());
  // 在本次截断的全部尝试期间持有该名额。
  co_await userCallGuard.coWait();
  // 用截断方法类型记录整批调用的统计信息。
  ClientRequestContext requestCtx(MethodType::truncateChunks,
                                  effectiveUserInfo(userInfo),
                                  &options.debug(),
                                  config_,
                                  ops.size());

  // 后续筛选只操作指针，保留原项的用户上下文。
  auto opsPtrs = createVectorOfPtrsFromOps(ops);
  std::vector<TruncateChunkOp *> failedIOVec;
  // 没有外部失败列表时仍需内部汇总。
  if (failedOps == nullptr) failedOps = &failedIOVec;

  // 为每轮重试绑定相同的截断选项。
  auto sendOps = [this, &requestCtx, &userInfo, &options](const std::vector<TruncateChunkOp *> &ops) -> auto {
    // 将本轮剩余截断项交给单轮发送路径。
    return truncateChunksWithoutRetry(requestCtx, ops, effectiveUserInfo(userInfo), options);
  };

  // 超出块容量的项不加入重试。
  auto validOps = validateChunkSize(opsPtrs);

  // 无合法长度时跳过选路和通信。
  if (validOps.empty()) {
    XLOGF(ERR, "Empty list of ops: all the {} truncate ops are invalid", opsPtrs.size());
    goto exit;
  }

  // 按写选项覆盖的退避策略重试有效截断。
  co_await sendOpsWithRetry<TruncateChunkOp>(requestCtx, validOps, sendOps, config_.retry().mergeWith(options.retry()));

exit:
  // 从全集收集失败，供上层筛掉依赖这些截断的写项。
  collectFailedOps(opsPtrs, *failedOps, requestCtx);
  // 统计未能完成截断的操作数。
  reportNumFailedOps(*failedOps, requestCtx);
  co_return Void{};
}

// 单轮截断在版本复核通过后获取更新通道并批量发送。
CoTryTask<void> StorageClientImpl::truncateChunksWithoutRetry(ClientRequestContext &requestCtx,
                                                              const std::vector<TruncateChunkOp *> &ops,
                                                              const flat::UserInfo &userInfo,
                                                              const WriteOptions &options) {
  // collect target/chain infos

  // 截断默认选择链头作为更新入口。
  TargetSelectionSnapshot targetSelectionOptions(options.targetSelection(), TargetSelectionMode::HeadTarget);

  // 取出当前发布的链和节点快照。
  auto completeRoutingInfo = currentRoutingInfo_.load(std::memory_order_acquire);
  // 仅成功定位目标的截断操作继续分批。
  auto targetedOps = selectRoutingTargetForOps(requestCtx, completeRoutingInfo.get(), targetSelectionOptions, ops);
  // 保留这次选路对应的节点信息供消息层查询。
  auto routingInfo = convertRoutingInfo(std::move(completeRoutingInfo));

  // select head target for each operation and group by node id

  // 按截断专用上限分组，保持每批节点一致。
  auto batches = buildBatchesFromOps(requestCtx,
                                     targetedOps,
                                     config_.traffic_control().truncate().max_batch_size(),
                                     SIZE_MAX,
                                     config_.traffic_control().truncate().random_shuffle_requests(),
                                     config_.traffic_control().truncate().batch_packing_mode());

  // create batch request and communicate with storage service
  // 按配置确定失败后是否跨轮保留通道。
  const bool reallocateChannel = config_.traffic_control().reallocate_channel();

  // 每个截断批都有独立的配额和请求对象。
  auto sendReq = [&, this](size_t batchIndex,
                           const NodeId &nodeId,
                           const std::vector<TruncateChunkOp *> &batchOps) -> CoTask<bool> {
    // 用目标节点号选择截断信号量。
    SemaphoreGuard perServerReq(truncateConcurrencyLimit_.getPerServerSemaphore(nodeId));
    // 等待节点名额时尚未占用全局截断名额。
    co_await perServerReq.coWait();

    // 全局守卫确保版本错误等早退也释放已获额度。
    SemaphoreGuard concurrentReq(truncateConcurrencyLimit_.getConcurrencySemaphore());
    // 两级配额持有到本批处理结束。
    co_await concurrentReq.coWait();

    // 检查等待期间是否有链消失或改变版本。
    if (!isLatestRoutingInfo(getCurrentRoutingInfo(), batchOps)) {
      // 版本不匹配时不构造截断请求，等待重新选路。
      setErrorCodeOfOps(batchOps, Status(StorageClientCode::kRoutingVersionMismatch));
      co_return false;
    }

    // 申请本批需要的更新通道，是否更换已有通道由本轮配置决定。
    if (!allocateChannelsForOps(chanAllocator_, batchOps, reallocateChannel)) {
      XLOGF(WARN, "Cannot allocate channel ids for {} ops, first op {}", batchOps.size(), fmt::ptr(batchOps.front()));
      // 资源不足时让全批以资源忙进入错误分类。
      setErrorCodeOfOps(batchOps, Status(StorageClientCode::kResourceBusy));
      co_return false;
    }

    // 把各块目标长度、容量和更新身份编码为截断消息。
    auto batchReq = buildBatchRequest<TruncateChunkOp, TruncateChunksReq>(requestCtx,
                                                                          clientId_,
                                                                          nextRequestId_,
                                                                          config_,
                                                                          options,
                                                                          userInfo,
                                                                          batchOps);

    // 通过更新通信路径取得响应，通用完成逻辑负责逐项写回。
    auto response = co_await sendBatchRequest<TruncateChunkOp,
                                              TruncateChunksReq,
                                              TruncateChunksRsp,
                                              &StorageMessenger::truncateChunks>(getStorageMessengerForUpdates(),
                                                                                 requestCtx,
                                                                                 routingInfo,
                                                                                 nodeId,
                                                                                 batchReq,
                                                                                 batchOps);

    // 需要重新分配时把失败项剩余的通道也归还给池。
    if (reallocateChannel) releaseChannelsForOps(chanAllocator_, batchOps);
    // 返回批响应状态，单项失败仍由重试层处理。
    co_return bool(response);
  };

  // 等所有节点的截断批结束再检查重试集合。
  co_await processBatches<TruncateChunkOp>(requestCtx, batches, sendReq, config_.traffic_control().truncate());

  co_return Void{};
}

// 执行按块号或时间范围的列表查询，并为可续查的时间页生成游标。
CoTryTask<void> StorageClientImpl::listChunks(std::span<ListChunksOp> ops,
                                              const flat::UserInfo &userInfo,
                                              const ReadOptions &options,
                                              std::vector<ListChunksOp *> *failedOps) {
  // 列表请求和末块查询共用用户调用配额。
  SemaphoreGuard userCallGuard(queryConcurrencyLimit_.getUserCallSemaphore());
  // 等到查询名额后进入本次分页请求。
  co_await userCallGuard.coWait();
  // 用列表操作数建立上下文，与返回的元数据条数区分。
  ClientRequestContext requestCtx(MethodType::listChunks,
                                  effectiveUserInfo(userInfo),
                                  &options.debug(),
                                  config_,
                                  ops.size());

  // 保留输入顺序，后续在原查询对象上设置续查位置。
  auto opsPtrs = createVectorOfPtrsFromOps(ops);

  std::vector<ListChunksOp *> failedIOVec;
  // 未请求输出失败列表时仍记录最终失败数量。
  if (failedOps == nullptr) failedOps = &failedIOVec;

  // 单轮函数只接收需要重新查询的范围。
  auto sendOps = [this, &requestCtx, &userInfo, &options](const std::vector<ListChunksOp *> &ops) -> auto {
    // 使用有效用户身份和原读选项执行本轮。
    return listChunksWithoutRetry(requestCtx, ops, effectiveUserInfo(userInfo), options);
  };

  // 时间查询和块号查询通过同一入口执行各自适用的校验。
  auto validOps = validateChunkIdRange(opsPtrs);

  // 全部无效时不会生成分页游标。
  if (validOps.empty()) {
    XLOGF(ERR, "Empty list of ops: all the {} query ops are invalid", opsPtrs.size());
    goto exit;
  }

  // 对合法范围执行重试，成功页保存在各自操作中。
  co_await sendOpsWithRetry<ListChunksOp>(requestCtx, validOps, sendOps, config_.retry().mergeWith(options.retry()));

  // 重试结束后检查每项是否需要为下一页保存位置。
  for (auto op : opsPtrs) {
    // 仅成功且仍有后续数据的时间查询才生成游标。
    if (op->timestampRange.has_value() && op->result.statusCode && op->result.moreChunksInRange) {
      // 此处依赖服务端在声明还有后续数据时至少返回一条元数据。
      auto &last = op->result.chunkMetaVec.back();
      // 保留原结束时间，用末项时间和块号共同定位同时间戳下的续查位置。
      op->nextTimestampRange = TimestampRange{
          last.timestamp,
          op->timestampRange->end,
          last.chunkId,
      };
    }
  }

exit:
  // 从完整输入收集错误，兼顾未发送的非法范围。
  collectFailedOps(opsPtrs, *failedOps, requestCtx);
  // 按最终失败的查询数采样。
  reportNumFailedOps(*failedOps, requestCtx);
  co_return Void{};
}

// 单轮列表查询按节点批量发送，返回页与输入范围按位置对应。
CoTryTask<void> StorageClientImpl::listChunksWithoutRetry(ClientRequestContext &requestCtx,
                                                          const std::vector<ListChunksOp *> &ops,
                                                          const flat::UserInfo &userInfo,
                                                          const ReadOptions &options) {
  // collect target/chain infos

  // 默认在链头查询块元数据。
  TargetSelectionSnapshot targetSelectionOptions(options.targetSelection(), TargetSelectionMode::HeadTarget);

  // 每轮重新获取路由，以适应失败后的链变化。
  auto completeRoutingInfo = currentRoutingInfo_.load(std::memory_order_acquire);
  // 筛出能定位到服务目标的列表项。
  auto targetedOps = selectRoutingTargetForOps(requestCtx, completeRoutingInfo.get(), targetSelectionOptions, ops);
  // 留存本轮节点表，供等待配额后的消息调用使用。
  auto routingInfo = convertRoutingInfo(std::move(completeRoutingInfo));

  // select head target for each operation and group by node id

  // 使用查询批上限把多个列表范围聚合到节点。
  auto batches = buildBatchesFromOps(requestCtx,
                                     targetedOps,
                                     config_.traffic_control().query().max_batch_size(),
                                     SIZE_MAX,
                                     config_.traffic_control().query().random_shuffle_requests(),
                                     config_.traffic_control().query().batch_packing_mode());

  // create batch request and communicate with storage service

  // 定义节点批的发送协程，引用的选项由本轮调用持有。
  auto sendReq =
      [&, this](size_t batchIndex, const NodeId &nodeId, const std::vector<ListChunksOp *> &batchOps) -> CoTask<bool> {
    // 按节点限制同时进行的列表扫描请求。
    SemaphoreGuard perServerReq(queryConcurrencyLimit_.getPerServerSemaphore(nodeId));
    // 先取得节点额度，避免等待时占住全局名额。
    co_await perServerReq.coWait();

    // 全局查询守卫与其他查询类型共享在途限制。
    SemaphoreGuard concurrentReq(queryConcurrencyLimit_.getConcurrencySemaphore());
    // 进入发送阶段前等待两级额度齐备。
    co_await concurrentReq.coWait();

    // 旧路由上的范围扫描可能落到过期副本，先复核链版本。
    if (!isLatestRoutingInfo(getCurrentRoutingInfo(), batchOps)) {
      // 将整批标记为需要重新选路，不向旧目标发送。
      setErrorCodeOfOps(batchOps, Status(StorageClientCode::kRoutingVersionMismatch));
      co_return false;
    }

    // 编码各项的块号和可选时间范围。
    auto batchReq = buildBatchRequest<ListChunksOp, ListChunksReq>(requestCtx,
                                                                   clientId_,
                                                                   nextRequestId_,
                                                                   config_,
                                                                   options,
                                                                   userInfo,
                                                                   batchOps);

    // 通用发送函数按响应位置分发各页元数据。
    auto response =
        co_await sendBatchRequest<ListChunksOp, ListChunksReq, ListChunksRsp, &StorageMessenger::listChunks>(
            messenger_,
            requestCtx,
            routingInfo,
            nodeId,
            batchReq,
            batchOps);

    // 布尔值只表示该批是否取得可用响应。
    co_return bool(response);
  };

  // 等所有查询批完成，外层才生成时间分页游标。
  co_await processBatches<ListChunksOp>(requestCtx, batches, sendReq, config_.traffic_control().query());

  co_return Void{};
}

// 对多条链查询同一区间，先在服务端按批归并，再在客户端全局归并。
CoTryTask<MergeQueryChunksRsp> StorageClientImpl::mergeQueryChunks(std::span<const ChainId> chainIds,
                                                                   const ChunkIdRange &range,
                                                                   const flat::UserInfo &userInfo,
                                                                   const ReadOptions &options) {
  // 校验归并查询特有的范围限制，失败直接转换成客户端错误。
  CO_RETURN_ON_ERROR(StatusCodeConversion::convertToStorageClientCode(validateMergeQueryChunkRange(range)));
  // 按调用者给出的链顺序编号，同块号的排序以此为准。
  std::unordered_map<ChainId, size_t> sourceIndices;
  // 每条链保留一个独立的结果容器和重试状态。
  std::vector<ListChunksOp> ops;
  ops.reserve(chainIds.size());
  // 顺序建立来源索引，后续跨节点重排不能改变它。
  for (auto chainId : chainIds) {
    // 重复链号无法唯一映射返回条目，提前拒绝。
    if (!sourceIndices.emplace(chainId, ops.size()).second) {
      co_return makeError(StorageClientCode::kInvalidArg, "merged range queries require distinct chain IDs");
    }
    // 用相同的起止键和数量上限为每个来源创建查询。
    ops.push_back(createListChunksOp(chainId, range.begin, range.end, range.maxNumChunkIdsToProcess));
  }

  // 多条链共同占用一次查询调用配额。
  SemaphoreGuard userCallGuard(queryConcurrencyLimit_.getUserCallSemaphore());
  // 取得额度后才开始选路与发送。
  co_await userCallGuard.coWait();
  // 为归并方法单独统计，内部复用列表操作保存各来源结果。
  ClientRequestContext requestCtx(MethodType::mergeQueryChunks,
                                  effectiveUserInfo(userInfo),
                                  &options.debug(),
                                  config_,
                                  ops.size());
  // 数组已构造完毕，后续只重排指针以保持来源位置稳定。
  auto opPtrs = createVectorOfPtrsFromOps(std::span(ops));
  // 重试回调只为尚未成功的来源重新分批。
  auto sendOps = [&](const std::vector<ListChunksOp *> &pending) -> CoTryTask<void> {
    // 默认从各链链头读取归并范围。
    TargetSelectionSnapshot selection(options.targetSelection(), TargetSelectionMode::HeadTarget);
    // 获取本轮源链共享的路由快照。
    auto completeRoutingInfo = currentRoutingInfo_.load(std::memory_order_acquire);
    // 每个来源独立选路，失败项不进本轮消息。
    auto targeted = selectRoutingTargetForOps(requestCtx, completeRoutingInfo.get(), selection, pending);
    // 保留本次选择对应的节点描述。
    auto routingInfo = convertRoutingInfo(std::move(completeRoutingInfo));
    // 每条来源链的查询占两个块号名额，返回条数另由公共范围限制。
    auto batches = buildBatchesFromOps(requestCtx,
                                       targeted,
                                       config_.traffic_control().query().max_batch_size(),
                                       SIZE_MAX,
                                       config_.traffic_control().query().random_shuffle_requests(),
                                       config_.traffic_control().query().batch_packing_mode());
    // The engine breaks equal-ID ties in source order, so restore that order
    // after batching, which may shuffle operations to balance requests.
    // 每个批都需恢复用户传入的来源次序。
    for (auto &batch : batches) {
      // 只重排批内指针，原操作数组仍按用户顺序保存。
      std::sort(batch.begin(), batch.end(), [&](const auto *left, const auto *right) {
        // 比较全局来源序号，保证同块号时服务端与最终归并使用一致顺序。
        return sourceIndices.at(left->chainId()) < sourceIndices.at(right->chainId());
      });
    }

    // 同一节点的多个来源共用一个归并请求。
    auto send = [&](size_t, const NodeId &nodeId, const std::vector<ListChunksOp *> &batch) -> CoTask<bool> {
      // 节点查询额度限制本次归并对单台服务器的压力。
      SemaphoreGuard perServer(queryConcurrencyLimit_.getPerServerSemaphore(nodeId));
      // 先取得本节点名额再等待全局查询名额。
      co_await perServer.coWait();
      // 全局守卫覆盖消息调用和返回数据的完整性检查。
      SemaphoreGuard concurrent(queryConcurrencyLimit_.getConcurrencySemaphore());
      // 所需配额到齐后再复核路由。
      co_await concurrent.coWait();
      // 任一来源链版本变化都会使本批旧方案失效。
      if (!isLatestRoutingInfo(getCurrentRoutingInfo(), batch)) {
        // 标记版本不符，让下轮按最新节点分布重新组批。
        setErrorCodeOfOps(batch, Status(StorageClientCode::kRoutingVersionMismatch));
        co_return false;
      }
      // 从选路快照中解析本批归并节点。
      auto nodeInfo = getNodeInfo(routingInfo, nodeId);
      // 节点异常时整批来源都无法执行查询。
      if (!nodeInfo) {
        // 给这些来源保留相同的解析错误。
        setErrorCodeOfOps(batch, nodeInfo.error());
        co_return false;
      }

      // 归并协议只传一份公共范围和有序的链列表。
      MergeQueryChunksReq request;
      // 各节点都使用原始数量上限，最终再按全局上限截取。
      request.chunkIdRange = range;
      // 为这一批来源领取新的消息号。
      request.tag = {clientId_, RequestId(nextRequestId_.fetch_add(1, std::memory_order_relaxed))};
      // 重试轮次和用户身份取自当前调用上下文。
      request.retryCount = requestCtx.retryCount;
      request.userInfo = requestCtx.userInfo;
      // 同时携带读路径特性和本轮调试标志。
      request.featureFlags = buildFeatureFlagsFromOptions(options.debug());
      request.debugFlags = requestCtx.debugFlags;
      // 建立本批局部下标，不能直接用全局来源序号访问批结果。
      std::unordered_map<ChainId, size_t> batchSources;
      // 按恢复后的来源顺序填写协议链列表。
      for (auto *op : batch) {
        // 各来源记录同一个消息号，方便定位批级错误。
        op->requestId = request.tag.requestId;
        // 服务端按有序的带版本链列表构造归并输入。
        request.vChainIds.push_back(op->routingTarget.getVersionedChainId());
        // 保存链号到本批结果槽的映射。
        batchSources.emplace(op->chainId(), batchSources.size());
      }
      // 以参与的链数记录这次消息的操作量。
      ops_per_request.addSample(batch.size(), requestCtx.requestTagSet);
      // 为后续通用完成统计保留开始时间。
      auto startTime = SteadyClock::now();
      // 直接调用归并消息方法，返回的是跨来源的有序序列。
      auto response =
          co_await callMessengerMethod<MergeQueryChunksReq, MergeQueryChunksRsp, &StorageMessenger::mergeQueryChunks>(
              messenger_,
              requestCtx,
              *nodeInfo,
              request);
      // 无响应时不能把缺失来源解释成空范围。
      if (!response) {
        // 整批来源共享这次通信错误。
        setErrorCodeOfOps(batch, response.error());
        co_return false;
      }

      // A malformed reply must never silently turn into an incomplete merged result.
      // 首先检查返回条数没有超过每批约定的上限。
      bool valid = response->chunks.size() <= range.maxNumChunkIdsToProcess;
      // 保存上一条的地址，用于验证相邻条目的顺序。
      const MergeQueryChunk *previous = nullptr;
      // 在移动任何元数据前完整检查响应。
      for (const auto &entry : response->chunks) {
        // 只接受本批请求中的来源以及左闭右开的块号范围。
        if (!batchSources.contains(entry.chainId) || entry.chunkMeta.chunkId < range.begin ||
            entry.chunkMeta.chunkId >= range.end) {
          // 发现错误来源或越界键即判定整批无效。
          valid = false;
          break;
        }
        // 块号必须非递减，同块号的来源序号必须严格递增。
        if (previous && (previous->chunkMeta.chunkId > entry.chunkMeta.chunkId ||
                         (previous->chunkMeta.chunkId == entry.chunkMeta.chunkId &&
                          sourceIndices.at(previous->chainId) >= sourceIndices.at(entry.chainId)))) {
          // 拒绝乱序以及同一来源的重复块号。
          valid = false;
          break;
        }
        // 为下一条保留当前条目，响应仍持有其存储。
        previous = &entry;
      }
      // 任一约束不符都不能把局部数据纳入最终归并。
      if (!valid) {
        // 将协议不匹配广播给本批全部来源。
        setErrorCodeOfOps(batch, Status(StorageClientCode::kProtocolMismatch, "invalid merged range query response"));
        co_return false;
      }
      // 先为每条链建立成功空列表，零命中的来源也有结果。
      std::vector<ListChunksResult> results(batch.size(), ListChunksResult{Void{}, {}, false});
      // 遍历已验证的有序响应，把元数据拆回各个来源。
      for (auto &entry : response->chunks) {
        // 按批内下标移交条目，单个来源内部仍然有序。
        results[batchSources.at(entry.chainId)].chunkMetaVec.push_back(std::move(entry.chunkMeta));
      }
      // 复用列表结果回填和统计，让重试器看到逐来源状态。
      completeBatchRequest(requestCtx, batch, results, chanAllocator_, startTime);
      co_return true;
    };
    // 等待本轮各节点的归并结果都已拆回来源。
    co_await processBatches<ListChunksOp>(requestCtx, batches, send, config_.traffic_control().query());
    co_return Void{};
  };

  // 以单条链为重试单位，已成功来源的元数据继续保留。
  co_await sendOpsWithRetry<ListChunksOp>(requestCtx, opPtrs, sendOps, config_.retry().mergeWith(options.retry()));
  std::vector<ListChunksOp *> failed;
  // 汇总所有来源最终状态，不能忽略失败链。
  collectFailedOps(opPtrs, failed, requestCtx);
  // 记录最终未能参与归并的来源数。
  reportNumFailedOps(failed, requestCtx);
  // 有任何失败就返回首个错误，避免交付缺少来源的结果。
  if (!failed.empty()) co_return makeError(failed.front()->status());
  // 按块号和用户链序进行堆归并，只取全局上限内的条目。
  co_return detail::mergeQueryResults(ops, range.maxNumChunkIdsToProcess);
}

// CopyIO
// 将复制操作编码为目标块键与源块清单，由服务端按清单取数。
template <>
typename hf3fs::storage::BatchCopyReq buildBatchRequest(const ClientRequestContext &requestCtx,
                                                        const ClientId &clientId,
                                                        std::atomic_uint64_t & /*nextRequestId*/,
                                                        const StorageClient::Config & /*config*/,
                                                        const WriteOptions &options,
                                                        const flat::UserInfo &userInfo,
                                                        const std::vector<CopyIO *> &ops) {
  // 每个复制目标对应一条协议载荷。
  std::vector<hf3fs::storage::CopyIO> payloads;
  payloads.reserve(ops.size());
  // 汇总计划复制的字节数，与消息本身携带的描述符大小不同。
  size_t requestedBytes = 0;
  const auto &requestTagSet = requestCtx.requestTagSet;
  // 复用当前请求标签的单项长度记录器。
  auto tagged_bytes_per_operation = bytes_per_operation.getRecoderWithTag(requestTagSet);

  // 按原批次序组装复制项，便于按位置接收结果。
  for (auto &op : ops) {
    // 以各项计划长度累计本批请求量。
    requestedBytes += op->length;
    tagged_bytes_per_operation->addSample(op->length);

    // 复制会修改目标块，逐项携带更新通道和请求号。
    hf3fs::storage::MessageTag tag{clientId, op->requestId, op->routingTarget.channel};
    // 这里的带版本链号与块号定位复制目的地。
    GlobalKey key{op->routingTarget.getVersionedChainId(), op->chunkId};
    // 源块清单、目标容量和重试轮次随每项一起发送。
    payloads.push_back({op->chunkSize, key, op->sourceChunks, tag, requestCtx.retryCount});
  }
  // 分别统计本批复制的数据量和目的块操作数。
  bytes_per_request.addSample(requestedBytes, requestTagSet);
  ops_per_request.addSample(ops.size(), requestTagSet);

  // 将载荷数组移入请求并应用写选项的特性位。
  return hf3fs::storage::BatchCopyReq{std::move(payloads),
                                      userInfo,
                                      buildFeatureFlagsFromOptions(options),
                                      requestCtx.debugFlags};
}

// 批量复制与普通写共用调用额度，复制结果回填到原操作。
CoTryTask<void> StorageClientImpl::batchCopy(std::span<CopyIO> copyIOs,
                                             const flat::UserInfo &userInfo,
                                             const WriteOptions &options,
                                             std::vector<CopyIO *> *failedIOs) {
  // 复制可能产生目标端写入，入口使用写并发限制。
  SemaphoreGuard userCallGuard(writeConcurrencyLimit_.getUserCallSemaphore());
  // 等待一次用户调用名额，守卫覆盖全部重试。
  co_await userCallGuard.coWait();
  // 将复制单独标记为一种方法，便于区分普通写流量。
  ClientRequestContext requestCtx(MethodType::batchCopy,
                                  effectiveUserInfo(userInfo),
                                  &options.debug(),
                                  config_,
                                  copyIOs.size());
  // 用指针保存原复制项及其源块清单的关联。
  std::vector<CopyIO *> copyIOPtrs = createVectorOfPtrsFromOps(copyIOs);
  std::vector<CopyIO *> failedIOVec;
  // 无外部失败接收者时使用局部列表。
  if (failedIOs == nullptr) failedIOs = &failedIOVec;
  // 带入有效用户身份并等待复制校验与重试结束。
  co_return co_await batchCopyWithRetry(requestCtx, copyIOPtrs, effectiveUserInfo(userInfo), options, *failedIOs);
}

// 逐个筛选可执行的复制，单个无效目标不阻塞其他目标。
CoTryTask<void> StorageClientImpl::batchCopyWithRetry(ClientRequestContext &requestCtx,
                                                      const std::vector<CopyIO *> &copyIOs,
                                                      const flat::UserInfo &userInfo,
                                                      const WriteOptions &options,
                                                      std::vector<CopyIO *> &failedIOs) {
  // 将本次复制选项绑定到单轮发送回调。
  auto sendOps = [this, &requestCtx, &userInfo, &options](const std::vector<CopyIO *> &ops) -> auto {
    // 重试器传入的子集需要重新为目的块选路。
    return batchCopyWithoutRetry(requestCtx, ops, userInfo, options);
  };

  // 单独保存合法操作的指针，原数组仍包含全部结果。
  std::vector<CopyIO *> validIOs;
  validIOs.reserve(copyIOs.size());

  // 按源片段声明长度的总和校验目标容量，此处不逐个检查源块。
  for (size_t ioIndex = 0; ioIndex < copyIOs.size(); ioIndex++) {
    auto io = copyIOs[ioIndex];
    // 容量和长度都必须非零，长度不得超过容量且至少有一个源块。
    if (io->chunkSize == 0 || io->length > io->chunkSize || io->sourceChunks.empty() || io->length == 0) {
      XLOGF(ERR,
            "#{}/{} copy io is invalid: num source chunks {}, length {}, chunk size {}",
            ioIndex + 1,
            copyIOs.size(),
            io->sourceChunks.size(),
            io->length,
            io->chunkSize);
      // 非法复制只在本地标错，不占用更新通道。
      io->setErrorCode(Status(StorageClientCode::kInvalidArg));
    // 其余复制保留到本轮可发送集合。
    } else {
      validIOs.push_back(io);
    }
  }

  // 没有有效复制时直接汇总错误。
  if (validIOs.empty()) {
    XLOGF(ERR, "Empty list of IOs: all the {} copy IOs are invalid", copyIOs.size());
    goto exit;
  }

  // 按调用选项与默认配置合并的策略重试有效复制。
  co_await sendOpsWithRetry<CopyIO>(requestCtx, validIOs, sendOps, config_.retry().mergeWith(options.retry()));

exit:
  // 将源参数错误和最终复制失败一起返回给调用者。
  collectFailedOps(copyIOs, failedIOs, requestCtx);
  // 迁移调用方未传失败列表，批调用返回后还会重新列举目标块并核对数量及校验和。
  reportNumFailedOps(failedIOs, requestCtx);
  co_return Void{};
}

// 每轮按目的块选路，使用复制分批配置和写路径的并发配额。
CoTryTask<void> StorageClientImpl::batchCopyWithoutRetry(ClientRequestContext &requestCtx,
                                                         const std::vector<CopyIO *> &copyIOs,
                                                         const flat::UserInfo &userInfo,
                                                         const WriteOptions &options) {
  // collect target/chain infos
  // 默认向目的链链头提交复制。
  TargetSelectionSnapshot targetSelectionOptions(options.targetSelection(), TargetSelectionMode::HeadTarget);

  // 固定本轮目的链及节点快照。
  auto completeRoutingInfo = currentRoutingInfo_.load(std::memory_order_acquire);
  // 找不到复制目的地的操作留在原列表中等待错误分类。
  auto targetedIOs = selectRoutingTargetForOps(requestCtx, completeRoutingInfo.get(), targetSelectionOptions, copyIOs);
  // 保留快照所有权，直到各节点的消息返回。
  auto routingInfo = convertRoutingInfo(std::move(completeRoutingInfo));

  // select storage target for each IO and group by node id
  // 按复制专用的块数、字节与装批选项分组。
  auto batches = buildBatchesFromOps(requestCtx,
                                     targetedIOs,
                                     config_.traffic_control().copy().max_batch_size(),
                                     config_.traffic_control().copy().max_batch_bytes(),
                                     config_.traffic_control().copy().random_shuffle_requests(),
                                     config_.traffic_control().copy().batch_packing_mode());

  // create batch copy request and comminucate with storage service
  // 记录是否要求重试重新分配更新通道。
  const bool reallocateChannel = config_.traffic_control().reallocate_channel();

  // 为每个目的节点的复制批构造独立发送协程。
  auto sendReq =
      [&, this](size_t batchIndex, const NodeId &nodeId, const std::vector<CopyIO *> &batchIOs) -> CoTask<bool> {
    // 与普通写共用目的节点的并发信号量。
    SemaphoreGuard perServerReq(writeConcurrencyLimit_.getPerServerSemaphore(nodeId));
    // 先等目标节点可接收更多写请求。
    co_await perServerReq.coWait();

    // 全局写配额也覆盖复制请求。
    SemaphoreGuard concurrentReq(writeConcurrencyLimit_.getConcurrencySemaphore());
    // 在取得两级名额之前不分配复制通道。
    co_await concurrentReq.coWait();

    // 等待期间目标链可能更新，发送前按链版本复查。
    if (!isLatestRoutingInfo(getCurrentRoutingInfo(), batchIOs)) {
      // 旧路由不再提交，整批交给外层重新选择目的地。
      setErrorCodeOfOps(batchIOs, Status(StorageClientCode::kRoutingVersionMismatch));
      co_return false;
    }

    // 按本轮策略申请复制更新通道，申请失败时撤回整批分配。
    if (!allocateChannelsForOps(chanAllocator_, batchIOs, reallocateChannel)) {
      XLOGF(WARN,
            "Cannot allocate channel ids for {} write IOs, first IO {}",
            batchIOs.size(),
            fmt::ptr(batchIOs.front()));
      // 返回资源忙供重试器分类，不会发送缺少通道的复制请求。
      setErrorCodeOfOps(batchIOs, Status(StorageClientCode::kResourceBusy));
      co_return false;
    }

    // 将每个复制目标和源块清单编码为批载荷。
    auto batchReq = buildBatchRequest<CopyIO, BatchCopyReq>(requestCtx,
                                                            clientId_,
                                                            nextRequestId_,
                                                            config_,
                                                            options,
                                                            userInfo,
                                                            batchIOs);
    // 复制虽共用写配额，实际消息由普通通信客户端发送。
    auto response =
        co_await sendBatchRequest<CopyIO, BatchCopyReq, BatchCopyRsp, &StorageMessenger::batchCopy>(messenger_,
                                                                                                    requestCtx,
                                                                                                    routingInfo,
                                                                                                    nodeId,
                                                                                                    batchReq,
                                                                                                    batchIOs);

    // 需要换号时本轮归还仍占用的通道。
    if (reallocateChannel) releaseChannelsForOps(chanAllocator_, batchIOs);
    // 批响应可用并不排除个别复制失败。
    co_return bool(response);
  };

  // 用复制配置控制单次调用可同时调度的批数。
  co_await processBatches<CopyIO>(requestCtx, batches, sendReq, config_.traffic_control().copy());

  co_return Void{};
}

// 对指定节点查询空间信息，启动预热也通过这条路径建立通信。
CoTryTask<SpaceInfoRsp> StorageClientImpl::querySpaceInfo(NodeId nodeId) {
  // 这里按单次请求计时，使用最大等待时间作为超时，没有操作级重试循环。
  ClientRequestContext requestCtx(MethodType::querySpaceInfo,
                                  flat::UserInfo(),
                                  nullptr,
                                  config_,
                                  1 /*numOps*/,
                                  0 /*retryCount*/,
                                  config_.retry().max_wait_time() /*requestTimeout*/);

  // 保留当前路由以解析显式指定的节点。
  std::shared_ptr<hf3fs::client::RoutingInfo const> routingInfo = getCurrentRoutingInfo();

  // 检查节点编号与存储服务角色，不经过链副本选择。
  auto nodeInfo = getNodeInfo(routingInfo, hf3fs::flat::NodeId(nodeId));

  // 节点无效时直接向预热或查询调用者返回路由错误。
  if (!nodeInfo) {
    XLOGF(ERR, "Cannot get node info to communicate with {}", nodeId);
    co_return makeError(StorageClientCode::kRoutingError);
  }

  // 空间查询只需目的节点，不附带块范围。
  SpaceInfoReq req;
  // 等待节点空间应答，消息错误直接传回调用方。
  co_return co_await callMessengerMethod<SpaceInfoReq, SpaceInfoRsp, &StorageMessenger::querySpaceInfo>(messenger_,
                                                                                                        requestCtx,
                                                                                                        *nodeInfo,
                                                                                                        req);
}

// 将目标创建请求定向发送到调用者指定的存储节点。
CoTryTask<CreateTargetRsp> StorageClientImpl::createTarget(NodeId nodeId, const CreateTargetReq &req) {
  // 创建操作按单次控制请求设置超时和统计上下文。
  ClientRequestContext requestCtx(MethodType::createTarget,
                                  req.userInfo,
                                  nullptr,
                                  config_,
                                  1 /*numOps*/,
                                  0 /*retryCount*/,
                                  config_.retry().max_wait_time() /*requestTimeout*/);

  // 取当前路由定位承载新目标的节点。
  std::shared_ptr<hf3fs::client::RoutingInfo const> routingInfo = getCurrentRoutingInfo();

  // 只校验宿主节点，待创建的目标尚不要求在路由中存在。
  auto nodeInfo = getNodeInfo(routingInfo, hf3fs::flat::NodeId(nodeId));

  // 无有效节点时停止创建，不改发给其他节点。
  if (!nodeInfo) {
    XLOGF(ERR, "Cannot get node info to communicate with {}", nodeId);
    co_return makeError(StorageClientCode::kRoutingError);
  }

  // 原样发送创建参数，路由缓存的变更另由管理端通知。
  co_return co_await callMessengerMethod<CreateTargetReq, CreateTargetRsp, &StorageMessenger::createTarget>(messenger_,
                                                                                                            requestCtx,
                                                                                                            *nodeInfo,
                                                                                                            req);
}

// 在指定节点请求目标离线，客户端不自行改写目标公开状态。
CoTryTask<OfflineTargetRsp> StorageClientImpl::offlineTarget(NodeId nodeId, const OfflineTargetReq &req) {
  // 用离线方法单独计量这次控制请求。
  ClientRequestContext requestCtx(MethodType::offlineTarget,
                                  req.userInfo,
                                  nullptr,
                                  config_,
                                  1 /*numOps*/,
                                  0 /*retryCount*/,
                                  config_.retry().max_wait_time() /*requestTimeout*/);

  // 从当前路由快照获取节点映射。
  std::shared_ptr<hf3fs::client::RoutingInfo const> routingInfo = getCurrentRoutingInfo();

  // 核对目标所在存储节点，无需先选取可服务副本。
  auto nodeInfo = getNodeInfo(routingInfo, hf3fs::flat::NodeId(nodeId));

  // 节点查找失败直接返回路由错误。
  if (!nodeInfo) {
    XLOGF(ERR, "Cannot get node info to communicate with {}", nodeId);
    co_return makeError(StorageClientCode::kRoutingError);
  }

  // 消息层负责等待离线应答，调用方取得对应状态。
  co_return co_await callMessengerMethod<OfflineTargetReq, OfflineTargetRsp, &StorageMessenger::offlineTarget>(
      messenger_,
      requestCtx,
      *nodeInfo,
      req);
}

// 向指定宿主提交移除存储目标的控制请求。
CoTryTask<RemoveTargetRsp> StorageClientImpl::removeTarget(NodeId nodeId, const RemoveTargetReq &req) {
  // 移除目标只有一次显式消息调用，超时采用重试配置的最大等待值。
  ClientRequestContext requestCtx(MethodType::removeTarget,
                                  req.userInfo,
                                  nullptr,
                                  config_,
                                  1 /*numOps*/,
                                  0 /*retryCount*/,
                                  config_.retry().max_wait_time() /*requestTimeout*/);

  // 固定本次移除使用的节点目录。
  std::shared_ptr<hf3fs::client::RoutingInfo const> routingInfo = getCurrentRoutingInfo();

  // 通过节点编号查找存储服务地址来源。
  auto nodeInfo = getNodeInfo(routingInfo, hf3fs::flat::NodeId(nodeId));

  // 节点映射不可用时拒绝发送移除操作。
  if (!nodeInfo) {
    XLOGF(ERR, "Cannot get node info to communicate with {}", nodeId);
    co_return makeError(StorageClientCode::kRoutingError);
  }

  // 将目标选择参数传给该节点，返回服务端的移除应答。
  co_return co_await callMessengerMethod<RemoveTargetReq, RemoveTargetRsp, &StorageMessenger::removeTarget>(messenger_,
                                                                                                            requestCtx,
                                                                                                            *nodeInfo,
                                                                                                            req);
}

// 直接查询节点上的目标信息，避免仅凭本地链摘要推断实际状态。
CoTryTask<QueryTargetsRsp> StorageClientImpl::queryTargets(NodeId nodeId, const QueryTargetsReq &req) {
  // 查询上下文按一次节点请求统计。
  ClientRequestContext requestCtx(MethodType::queryTargets,
                                  flat::UserInfo(),
                                  nullptr,
                                  config_,
                                  1 /*numOps*/,
                                  0 /*retryCount*/,
                                  config_.retry().max_wait_time() /*requestTimeout*/);

  // 读取当前快照以解析查询目的节点。
  std::shared_ptr<hf3fs::client::RoutingInfo const> routingInfo = getCurrentRoutingInfo();

  // 校验被查询节点的编号和存储角色。
  auto nodeInfo = getNodeInfo(routingInfo, hf3fs::flat::NodeId(nodeId));

  // 节点不存在时返回路由错误，不能视作空目标列表。
  if (!nodeInfo) {
    XLOGF(ERR, "Cannot get node info to communicate with {}", nodeId);
    co_return makeError(StorageClientCode::kRoutingError);
  }

  // 将调用方的筛选参数交给节点并返回实际目标信息。
  co_return co_await callMessengerMethod<QueryTargetsReq, QueryTargetsRsp, &StorageMessenger::queryTargets>(messenger_,
                                                                                                            requestCtx,
                                                                                                            *nodeInfo,
                                                                                                            req);
}

// 将启用目标请求发往指定宿主，无需该目标已处于服务状态。
CoTryTask<EnableTargetRsp> StorageClientImpl::enableTarget(NodeId nodeId, const EnableTargetReq &req) {
  // 为启用操作设置单次请求的超时与指标。
  ClientRequestContext requestCtx(MethodType::enableTarget,
                                  req.userInfo,
                                  nullptr,
                                  config_,
                                  1 /*numOps*/,
                                  0 /*retryCount*/,
                                  config_.retry().max_wait_time() /*requestTimeout*/);

  // 使用本地路由快照解析目标所在的节点。
  std::shared_ptr<hf3fs::client::RoutingInfo const> routingInfo = getCurrentRoutingInfo();

  // 按存储节点身份定位通信地址。
  auto nodeInfo = getNodeInfo(routingInfo, hf3fs::flat::NodeId(nodeId));

  // 无法确认节点时不对其他副本执行启用。
  if (!nodeInfo) {
    XLOGF(ERR, "Cannot get node info to communicate with {}", nodeId);
    co_return makeError(StorageClientCode::kRoutingError);
  }

  // 返回启用应答，后续选路仍以管理端发布的快照为准。
  co_return co_await callMessengerMethod<EnableTargetReq, EnableTargetRsp, &StorageMessenger::enableTarget>(messenger_,
                                                                                                            requestCtx,
                                                                                                            *nodeInfo,
                                                                                                            req);
}

// 按链成员顺序逐节点查询块信息，每个成员保留独立的成功或错误。
CoTryTask<std::vector<Result<QueryChunkRsp>>> StorageClientImpl::queryChunk(const QueryChunkReq &req) {
  // 整条链的查询共用上下文，每次消息使用配置的最大等待时间。
  ClientRequestContext requestCtx(MethodType::queryChunk,
                                  flat::UserInfo(),
                                  nullptr,
                                  config_,
                                  1 /*numOps*/,
                                  0 /*retryCount*/,
                                  config_.retry().max_wait_time() /*requestTimeout*/);

  // 固定同一份快照，遍历期间不改变成员顺序。
  auto routingInfo = getCurrentRoutingInfo();
  // 先解析整条链才能知道应返回多少个成员结果。
  auto chainInfoResult = getChainInfo(routingInfo, req.chainId);
  // 缺链时无法建立位置对应关系，直接返回外层错误。
  CO_RETURN_ON_ERROR(chainInfoResult);
  auto &chainInfo = *chainInfoResult;

  // 数组内每个位置都是独立结果，允许部分节点查询失败。
  std::vector<Result<QueryChunkRsp>> rsp;
  // 遍历完整成员列表，不在首个非服务成员处截断。
  for (auto &target : chainInfo.targets) {
    // 忽略目标公开状态，仍要求目标表中有有效节点映射。
    auto targetInfo = getTargetInfo(routingInfo, target.targetId, true);
    // 目标解析失败只影响当前成员。
    if (UNLIKELY(!targetInfo)) {
      // 用错误占住该成员的位置，后面的结果不会前移。
      rsp.push_back(makeError(targetInfo.error()));
      continue;
    }

    // 用目标所属节点定位存储服务。
    auto nodeInfo = getNodeInfo(routingInfo, *targetInfo->nodeId);
    // 节点校验失败时保留对应目标的错误上下文。
    if (!nodeInfo) {
      auto msg = fmt::format("target {} get node info failed", *targetInfo);
      XLOG(ERR, msg);
      // 在该位置填入路由错误，再继续查询后续成员。
      rsp.push_back(makeError(StorageClientCode::kRoutingError, std::move(msg)));
      continue;
    }

    // 逐次等待节点按请求中的链号查找本地目标，原样保留消息结果。
    rsp.push_back(co_await callMessengerMethod<QueryChunkReq, QueryChunkRsp, &StorageMessenger::queryChunk>(messenger_,
                                                                                                            requestCtx,
                                                                                                            *nodeInfo,
                                                                                                            req));
  }
  // 外层成功仅表示完成成员遍历，调用方还须逐项检查。
  co_return rsp;
}

// 读取指定副本的块元数据，支持全量请求和按块号游标续页。
CoTryTask<ChunkMetaVector> StorageClientImpl::getAllChunkMetadata(const ChainId &chainId,
                                                                  const TargetId &targetId,
                                                                  ChunkId begin,
                                                                  uint32_t batchSize,
                                                                  std::optional<ChunkId> *nextBegin) {
  // 页大小超过协议上限时直接拒绝，零表示请求全量。
  if (batchSize > kMaxChunkMetadataPageSize) {
    co_return MAKE_ERROR_F(StorageClientCode::kInvalidArg,
                           "metadata batch size {} exceeds {}",
                           batchSize,
                           kMaxChunkMetadataPageSize);
  }
  // 每次调用只请求当前页，后续页由调用方用输出游标继续。
  ClientRequestContext requestCtx(MethodType::getAllChunkMetadata,
                                  flat::UserInfo(),
                                  nullptr,
                                  config_,
                                  1 /*numOps*/,
                                  0 /*retryCount*/,
                                  config_.retry().max_wait_time() /*requestTimeout*/);

  // 以同一快照校验链成员身份并解析节点。
  auto routingInfo = getCurrentRoutingInfo();
  // 查找指定链，以取得成员列表与当前版本。
  auto chainInfo = getChainInfo(routingInfo, chainId);
  // 链不存在时无法验证副本归属。
  CO_RETURN_ON_ERROR(chainInfo);

  // 在完整成员列表中确认目标属于这条链。
  auto foundTarget = std::any_of(chainInfo->targets.begin(), chainInfo->targets.end(), [targetId](const auto &info) {
    // 只比较目标编号，成员位置不影响定向扫描。
    return info.targetId == targetId;
  });

  // 目标不在链上属于输入组合错误，不尝试替代副本。
  if (!foundTarget) {
    co_return makeError(StorageClientCode::kInvalidArg,
                        fmt::format("Cannot find target {} on chain {}", targetId, chainId));
  }

  // 客户端放宽公开状态筛选，服务端仍会检查目标实际状态。
  auto targetInfo = getTargetInfo(routingInfo, targetId, true);
  // 缺少可定位节点的目标信息时终止扫描。
  CO_RETURN_ON_ERROR(targetInfo);

  // 按目标绑定的节点解析通信目的地。
  auto nodeInfo = getNodeInfo(routingInfo, *targetInfo->nodeId);
  // 节点错误直接返回，不生成下一页游标。
  CO_RETURN_ON_ERROR(nodeInfo);

  // 首次请求以目标号固定副本，把起始块号移入请求。
  GetAllChunkMetadataReq req{.targetId = targetId, .pageSize = batchSize, .begin = std::move(begin)};
  // Older servers resolve a supplied chain before the target ID. Keep the initial lookup pinned to the replica.
  // 只有启用分页且起点非空才视为续页。
  const bool continuing = batchSize && !req.begin.data().empty();
  // 续页附上当前链版本，服务端可复核解析出的目标是否仍匹配。
  if (continuing) req.vChainId = {chainId, chainInfo->chainVersion};
  // 向目标所在节点请求当前页，等待元数据和可选下一起点。
  auto response =
      co_await callMessengerMethod<GetAllChunkMetadataReq,
                                   GetAllChunkMetadataRsp,
                                   &StorageMessenger::getAllChunkMetadata>(messenger_, requestCtx, *nodeInfo, req);
  // 消息失败时不修改调用方的游标。
  CO_RETURN_ON_ERROR(response);
  // 兼容只支持全量结果的旧服务端。
  if (!response->paginated) {
    // 续页收到全量响应无法保持扫描位置，明确返回不支持。
    if (continuing) co_return makeError(StatusCode::kNotImplemented, "storage server cannot resume a metadata scan");
    // 全量结果不应带续页游标，否则响应自相矛盾。
    if (response->nextBegin) co_return makeError(StatusCode::kDataCorruption, "unexpected cursor in full metadata");
  // 分页响应必须符合请求上限，带游标时本页非空且新起点非空并异于原起点。
  } else if (!batchSize || response->chunkMetaVec.size() > batchSize ||
             (response->nextBegin && (response->chunkMetaVec.empty() || response->nextBegin->data().empty() ||
                                      *response->nextBegin == req.begin))) {
    // 页大小或游标异常时拒绝交付，以免重复读取同一页。
    co_return makeError(StatusCode::kDataCorruption, "invalid metadata page size or continuation");
  }
  // 调用者要求游标时才移交，末页的空值会清除旧游标。
  if (nextBegin) *nextBegin = std::move(response->nextBegin);
  // 校验通过后将整页元数据移给调用者。
  co_return std::move(response->chunkMetaVec);
}

/* multi read and write */

// 把非空同链子读包装为共同选路和重试的组合读。
MultiReadIO StorageClientImpl::createMultiReadIO(std::span<ReadIO> readIOs,
                                                 bool failFastIfChainUnavailable,
                                                 void *const userCtx) {
  // 外层组合有独立编号，实际发送时子读还会获得批号。
  RequestId requestId(nextRequestId_.fetch_add(1, std::memory_order_relaxed));
  // 组合对象借用子读数组，并保存链不可用时是否快速失败。
  return MultiReadIO(requestId, readIOs, failFastIfChainUnavailable, userCtx);
}

// 将同链子更新包装成不可拆开的重试单位。
MultiUpdateIO StorageClientImpl::createMultiUpdateIO(std::span<UpdateOp> updateOps,
                                                     bool failFastIfChainUnavailable,
                                                     void *const userCtx) {
  // 为外层组合分配编号，保留各子项原有的更新身份。
  RequestId requestId(nextRequestId_.fetch_add(1, std::memory_order_relaxed));
  // 只保存非空子项视图，调用方须保持底层数组有效。
  return MultiUpdateIO(requestId, updateOps, failFastIfChainUnavailable, userCtx);
}

// 组合读共用读调用额度，对外按组合对象报告失败。
CoTryTask<void> StorageClientImpl::batchMultiRead(std::span<MultiReadIO> multiReads,
                                                  const flat::UserInfo &userInfo,
                                                  const ReadOptions &options,
                                                  std::vector<MultiReadIO *> *failedMultiReads) {
  // 用户调用守卫覆盖多个组合和所有重试轮次。
  SemaphoreGuard userCallGuard(readConcurrencyLimit_.getUserCallSemaphore());
  // 取得读入口名额后再执行子项验证。
  co_await userCallGuard.coWait();
  // 上下文记录外层组合数，传输阶段另按子读计数。
  ClientRequestContext requestCtx(MethodType::batchMultiRead,
                                  effectiveUserInfo(userInfo),
                                  &options.debug(),
                                  config_,
                                  multiReads.size());
  // 以组合指针构造重试集合，保持子读结果在原位置。
  std::vector<MultiReadIO *> multiReadsPtrs = createVectorOfPtrsFromOps(multiReads);
  std::vector<MultiReadIO *> failedMultiReadsVec;
  // 未提供失败输出时只在本次调用内保存失败组合。
  if (failedMultiReads == nullptr) failedMultiReads = &failedMultiReadsVec;
  // 以有效用户身份等待组合读完整结束。
  co_return co_await batchMultiReadWithRetry(requestCtx,
                                             multiReadsPtrs,
                                             effectiveUserInfo(userInfo),
                                             options,
                                             *failedMultiReads);
}

// 展开子读以检查整个调用的缓冲区，实际发送仍按组合重试。
CoTryTask<void> StorageClientImpl::batchMultiReadWithRetry(ClientRequestContext &requestCtx,
                                                           const std::vector<MultiReadIO *> &multiReads,
                                                           const flat::UserInfo &userInfo,
                                                           const ReadOptions &options,
                                                           std::vector<MultiReadIO *> &failedMultiReads) {
  // 重试回调以组合列表为输入，不单独抽出失败子读。
  auto sendOps = [this, &requestCtx, &userInfo, &options](const std::vector<MultiReadIO *> &ops) -> auto {
    // 每次调用都重新决定组合所属的服务副本。
    return batchMultiReadWithoutRetry(requestCtx, ops, userInfo, options);
  };

  // 临时列表只用于跨组合检查读目标内存。
  std::vector<ReadIO *> readIOs;

  // 遍历全部组合，避免只在单个组合内部检测重叠。
  for (auto multiRead : multiReads) {
    // 取得各子读在调用方数组中的地址。
    auto ptrs = createVectorOfPtrsFromOps(multiRead->ios);
    // 拼到同一个检查集合，不改变原有组合边界。
    readIOs.insert(readIOs.end(), ptrs.begin(), ptrs.end());
  }

  // 按单项字节上限和读缓冲区重叠开关验证展开后的集合。
  bool ok = validateDataRange(readIOs,
                              config_.traffic_control().read().max_batch_bytes(),
                              config_.check_overlapping_read_buffers());

  // 校验失败只给子读写入参数错误，跳过 updateStatus 后失败列表仍按外层原有状态收集。
  if (!ok) {
    XLOGF(ERR, "Found invalid IOs in {} read IOs of {} multi reads", readIOs.size(), multiReads.size());
    goto exit;
  }

  // 通过验证后重试单位仍为整个组合。
  co_await sendOpsWithRetry<MultiReadIO>(requestCtx, multiReads, sendOps, config_.retry().mergeWith(options.retry()));

exit:
  // 失败输出检查外层状态，子读自身保留各自结果。
  collectFailedOps(multiReads, failedMultiReads, requestCtx);
  // 按失败组合数而非失败子读数上报。
  reportNumFailedOps(failedMultiReads, requestCtx);
  co_return Void{};
}

// 对每组子读选择同一目标，发送完成后再从子项汇总状态。
CoTryTask<void> StorageClientImpl::batchMultiReadWithoutRetry(ClientRequestContext &requestCtx,
                                                              const std::vector<MultiReadIO *> &multiReads,
                                                              const flat::UserInfo &userInfo,
                                                              const ReadOptions &options) {
  // collect target/chain infos
  // 组合读默认采用负载均衡，选择粒度是整个组合。
  TargetSelectionSnapshot targetSelectionOptions(options.targetSelection(), TargetSelectionMode::LoadBalance);

  // 记录选路耗时，分批与收发另行计时。
  auto routingStart = hf3fs::SteadyClock::now();
  // 本轮所有组合共享同一版路由表。
  auto completeRoutingInfo = currentRoutingInfo_.load(std::memory_order_acquire);
  // 外层选路结果会同步给组合中每个子读。
  auto targetedOps =
      selectRoutingTargetForOps(requestCtx, completeRoutingInfo.get(), targetSelectionOptions, multiReads);
  // 保留完整表的共享引用，供读批等待和发送使用。
  auto routingInfo = convertRoutingInfo(std::move(completeRoutingInfo));
  routing_latency.addSample(hf3fs::SteadyClock::now() - routingStart, requestCtx.requestTagSet);

  // 先按组合分批，提交到节点时才展开为普通读指针。
  co_await processReadBatches(requestCtx, routingInfo, targetedOps, userInfo, options);
  // 若失败全是缺块，组合报错但保留成功子读，出现其他错误则把成功子读也标为失败。
  for (auto multiRead : targetedOps) multiRead->updateStatus(true /*allowPartialSuccess*/);

  co_return Void{};
}

// 把同链的多个块号范围绑定成一次共同查询。
MultiListChunksOp StorageClientImpl::createMultiListChunksOp(std::span<ListChunksOp> ops, void *const userCtx) {
  // 为范围组合分配独立于实际查询消息的标识。
  RequestId requestId(nextRequestId_.fetch_add(1, std::memory_order_relaxed));
  // 保存原范围视图，逐范围结果仍由调用方持有。
  return MultiListChunksOp(requestId, ops, userCtx);
}

// 批量提交多个范围组合，每个组合单独参与校验和重试。
CoTryTask<void> StorageClientImpl::batchMultiListChunks(std::span<MultiListChunksOp> multiListChunks,
                                                        const flat::UserInfo &userInfo,
                                                        const ReadOptions &options,
                                                        std::vector<MultiListChunksOp *> *failedMultiListChunks) {
  // 与普通列表共享查询入口的并发限制。
  SemaphoreGuard userCallGuard(queryConcurrencyLimit_.getUserCallSemaphore());
  // 等待查询名额，直至全部组合处理结束才归还。
  co_await userCallGuard.coWait();
  // 上下文以外层范围组数作为本次操作数。
  ClientRequestContext requestCtx(MethodType::batchMultiListChunks,
                                  effectiveUserInfo(userInfo),
                                  &options.debug(),
                                  config_,
                                  multiListChunks.size());
  // 保存原组合指针以便重试后回填状态。
  std::vector<MultiListChunksOp *> multiListChunksPtrs = createVectorOfPtrsFromOps(multiListChunks);
  std::vector<MultiListChunksOp *> failedVec;
  // 调用者不需要失败指针时使用本地集合统计。
  if (failedMultiListChunks == nullptr) failedMultiListChunks = &failedVec;
  // 以生效用户信息执行组合范围查询。
  co_return co_await batchMultiListChunksWithRetry(requestCtx,
                                                   multiListChunksPtrs,
                                                   effectiveUserInfo(userInfo),
                                                   options,
                                                   *failedMultiListChunks);
}

// 逐组验证所有子范围，任一不合法都会排除整个组合。
CoTryTask<void> StorageClientImpl::batchMultiListChunksWithRetry(
    ClientRequestContext &requestCtx,
    const std::vector<MultiListChunksOp *> &multiListChunks,
    const flat::UserInfo &userInfo,
    const ReadOptions &options,
    std::vector<MultiListChunksOp *> &failedMultiListChunks) {
  // 固定查询上下文，重试器每轮传入尚未结束的组合。
  auto sendOps = [this, &requestCtx, &userInfo, &options](const std::vector<MultiListChunksOp *> &ops) -> auto {
    // 只执行一次选路和分批，不在回调内重复退避。
    return batchMultiListChunksWithoutRetry(requestCtx, ops, userInfo, options);
  };

  // Validate at parent granularity: a MultiListChunksOp is sent only if all its sub-ops are valid
  // chunk id ranges. timestampRange is not supported by this API.
  // 可发送列表只保留整组通过验证的操作。
  std::vector<MultiListChunksOp *> validOps;
  validOps.reserve(multiListChunks.size());
  // 每组独立判定，非法组不影响其余组提交。
  for (auto multiOp : multiListChunks) {
    // 空组合没有可查询的范围，初始即判作无效。
    bool valid = !multiOp->ops.empty();
    // 在发送前逐一检查组内每个子范围。
    for (const auto &sub : multiOp->ops) {
      // 组合接口不支持时间扫描，也拒绝反向区间、零上限和非法编码。
      if (sub.timestampRange.has_value() || sub.range.begin > sub.range.end || sub.range.maxNumChunkIdsToProcess == 0 ||
          !validateChunkIdRangeEncoding(sub.range)) {
        XLOGF(ERR,
              "Invalid sub-op in MultiListChunksOp: timestampRange set {}, begin {}, end {}, maxNum {}",
              sub.timestampRange.has_value(),
              sub.range.begin,
              sub.range.end,
              sub.range.maxNumChunkIdsToProcess);
        // 首个无效子项已经足以拒绝整组。
        valid = false;
        break;
      }
    }
    // 所有子项都符合要求时整体加入重试集合。
    if (valid) {
      validOps.push_back(multiOp);
    // 其余组通过外层错误回填把参数错误传播给子项。
    } else {
      multiOp->setErrorCode(Status(StorageClientCode::kInvalidArg));
    }
  }

  // 没有完整合法的组就无需调度查询。
  if (validOps.empty()) {
    XLOGF(ERR, "Empty list of ops: all the {} multi list chunks ops are invalid", multiListChunks.size());
    goto exit;
  }

  // 重试仍以组合为单位，保证每次查询都包含该组的全部范围。
  co_await sendOpsWithRetry<MultiListChunksOp>(requestCtx,
                                               validOps,
                                               sendOps,
                                               config_.retry().mergeWith(options.retry()));

exit:
  // 从全部原始组提取最终失败，包括校验未通过的组。
  collectFailedOps(multiListChunks, failedMultiListChunks, requestCtx);
  // 统计失败组合总数，避免按子范围重复计数。
  reportNumFailedOps(failedMultiListChunks, requestCtx);
  co_return Void{};
}

// 同一组合在一次列表消息中查询，服务端可用同一快照读取同链范围。
CoTryTask<void> StorageClientImpl::batchMultiListChunksWithoutRetry(
    ClientRequestContext &requestCtx,
    const std::vector<MultiListChunksOp *> &multiListChunks,
    const flat::UserInfo &userInfo,
    const ReadOptions &options) {
  // collect target/chain infos
  // 组合列表默认选择链头，组内范围不单独选择副本。
  TargetSelectionSnapshot targetSelectionOptions(options.targetSelection(), TargetSelectionMode::HeadTarget);

  // 取得当前路由，供所有待查组使用。
  auto completeRoutingInfo = currentRoutingInfo_.load(std::memory_order_acquire);
  // 选中目标后将版本和副本同步到每个子范围。
  auto targetedOps =
      selectRoutingTargetForOps(requestCtx, completeRoutingInfo.get(), targetSelectionOptions, multiListChunks);
  // 持有节点表所在快照直到消息处理结束。
  auto routingInfo = convertRoutingInfo(std::move(completeRoutingInfo));

  // group by node id; each MultiListChunksOp stays whole in one batch so all its ranges land in
  // the same RPC (and thus the same server-side snapshot).
  // 以组合为不可拆分单位按节点切批，避免同组范围分散到多次查询。
  auto batches = buildBatchesFromOps(requestCtx,
                                     targetedOps,
                                     config_.traffic_control().query().max_batch_size(),
                                     SIZE_MAX,
                                     config_.traffic_control().query().random_shuffle_requests(),
                                     config_.traffic_control().query().batch_packing_mode());

  // 每个节点批都在获得查询配额后才展开其子项。
  auto sendReq = [&, this](size_t batchIndex,
                           const NodeId &nodeId,
                           const std::vector<MultiListChunksOp *> &multiOps) -> CoTask<bool> {
    // 按节点限制多个组合查询的并发量。
    SemaphoreGuard perServerReq(queryConcurrencyLimit_.getPerServerSemaphore(nodeId));
    // 等待节点名额时尚不占用全局查询额度。
    co_await perServerReq.coWait();

    // 用全局守卫限制整个客户端在途查询批数。
    SemaphoreGuard concurrentReq(queryConcurrencyLimit_.getConcurrencySemaphore());
    // 获取两级名额后再确认目标仍然有效。
    co_await concurrentReq.coWait();

    // 任一组合的链版本变化都会使本批需要重新选路。
    if (!isLatestRoutingInfo(getCurrentRoutingInfo(), multiOps)) {
      // 外层组合错误会同步给其子范围。
      setErrorCodeOfOps(multiOps, Status(StorageClientCode::kRoutingVersionMismatch));
      co_return false;
    }

    // Flatten all sub-ops of this batch into a single ListChunksReq. The generic sendBatchRequest
    // sets each sub-op's result 1:1; buildBatchRequest keeps all payloads under one requestId, so
    // the server serves same-chain ranges from a single batchQueryChunks (single snapshot).
    // 临时列表保存本批全部子范围的地址，不复制结果对象。
    std::vector<ListChunksOp *> listOps;
    // 按批内组合次序依次展开。
    for (auto &multiOp : multiOps) {
      // 获取每组内部原始子操作指针。
      auto ptrs = createVectorOfPtrsFromOps(multiOp->ops);
      // 保留组内顺序，使通用响应回填可直接按下标进行。
      listOps.insert(listOps.end(), ptrs.begin(), ptrs.end());
    }

    // 用一个列表请求号关联所有子范围，服务端按链批量查询。
    auto batchReq = buildBatchRequest<ListChunksOp, ListChunksReq>(requestCtx,
                                                                   clientId_,
                                                                   nextRequestId_,
                                                                   config_,
                                                                   options,
                                                                   userInfo,
                                                                   listOps);

    // 通用发送层负责把各个范围的结果移回子操作。
    auto response =
        co_await sendBatchRequest<ListChunksOp, ListChunksReq, ListChunksRsp, &StorageMessenger::listChunks>(
            messenger_,
            requestCtx,
            routingInfo,
            nodeId,
            batchReq,
            listOps);

    // Blob 列表查询先检查组合状态，整组成功才会合并数据块页与元数据页。
    for (auto &multiOp : multiOps) {
      // 折叠状态时优先保留永久错误，不覆盖已经返回的各范围结果。
      multiOp->updateStatus();
    }

    // 消息级状态和逐组合状态分别传递。
    co_return bool(response);
  };

  // 所有批的父级状态更新完毕后再交给重试器。
  co_await processBatches<MultiListChunksOp>(requestCtx, batches, sendReq, config_.traffic_control().query());

  co_return Void{};
}

// 在写流控下提交组合更新，失败列表按外层组合返回。
CoTryTask<void> StorageClientImpl::batchMultiUpdate(std::span<MultiUpdateIO> multiUpdates,
                                                    const flat::UserInfo &userInfo,
                                                    const WriteOptions &options,
                                                    std::vector<MultiUpdateIO *> *failedMultiUpdates) {
  // 与普通写共用调用级守卫，纯内联也需经过该入口。
  SemaphoreGuard userCallGuard(writeConcurrencyLimit_.getUserCallSemaphore());
  // 等到用户调用名额后再进行重复块和缓冲区检查。
  co_await userCallGuard.coWait();
  // 以组合更新方法记录本次调用的外层操作数。
  ClientRequestContext requestCtx(MethodType::batchMultiUpdate,
                                  effectiveUserInfo(userInfo),
                                  &options.debug(),
                                  config_,
                                  multiUpdates.size());
  // 指针集合用于分组和重试，实际更新仍保存在调用方的数组中。
  std::vector<MultiUpdateIO *> multiUpdateIOPtrs = createVectorOfPtrsFromOps(multiUpdates);
  std::vector<MultiUpdateIO *> failedMultiUpdateVec;
  // 未提供失败列表时本地收集组合错误。
  if (failedMultiUpdates == nullptr) failedMultiUpdates = &failedMultiUpdateVec;
  // 等待有效用户身份下的所有组合更新完成。
  co_return co_await batchMultiUpdateWithRetry(requestCtx,
                                               multiUpdateIOPtrs,
                                               effectiveUserInfo(userInfo),
                                               options,
                                               *failedMultiUpdates);
}

// 检查组内块号唯一性及跨组数据区间，再按组合执行重试。
CoTryTask<void> StorageClientImpl::batchMultiUpdateWithRetry(ClientRequestContext &requestCtx,
                                                             const std::vector<MultiUpdateIO *> &multiUpdates,
                                                             const flat::UserInfo &userInfo,
                                                             const WriteOptions &options,
                                                             std::vector<MultiUpdateIO *> &failedMultiUpdates) {
  // 单轮发送回调捕获相同的用户身份和写选项。
  auto sendOps = [this, &requestCtx, &userInfo, &options](const std::vector<MultiUpdateIO *> &ops) -> auto {
    // 重试只将仍需处理的组合交给下一轮。
    return batchMultiUpdateWithoutRetry(requestCtx, ops, userInfo, options);
  };

  // 展开的子项列表用于统一检查写数据范围。
  std::vector<UpdateOp *> updateOps;
  // 外层列表只保留通过组内块号检查的组合。
  std::vector<MultiUpdateIO *> validMultiUpdates;

  // 对每个组合重新建立块号集合，组间冲突留给分批阶段处理。
  for (auto multiUpdate : multiUpdates) {
    // 记录当前组已经出现过的块号。
    std::unordered_set<ChunkId> uniqueChunks;

    // 逐个检查本组子更新，不允许同一块在组内被更新两次。
    for (const auto &io : multiUpdate->ios) {
      // 第一个重复块就使整组不合法，无需继续收集。
      if (uniqueChunks.contains(io.chunkId)) break;
      // 将首次遇到的块号加入本组集合。
      uniqueChunks.insert(io.chunkId);
    }

    // 不同块号少于子项数说明存在重复，不能拆开这个组合规避冲突。
    if (uniqueChunks.size() < multiUpdate->ios.size()) {
      // 把重复块参数错误写给组合及内部操作。
      multiUpdate->setErrorCode(
          Status(StorageClientCode::kInvalidArg, fmt::format("Found duplicate chunks in multi update")));
      // 非法组合不再参与后续内存区间检查和发送。
      continue;
    }

    // 取出合法组合全部子项的地址。
    auto ptrs = createVectorOfPtrsFromOps(multiUpdate->ios);
    // 展开到同一列表以检查跨组缓冲区重叠。
    updateOps.insert(updateOps.end(), ptrs.begin(), ptrs.end());
    // 同时保存外层指针供实际重试使用。
    validMultiUpdates.push_back(multiUpdate);
  }

  // 按写批字节限制和配置的重叠规则校验全部待发子项。
  bool ok = validateDataRange(updateOps,
                              config_.traffic_control().write().max_batch_bytes(),
                              config_.check_overlapping_write_buffers());

  // 任一数据区不合法都会使本次待发子项全部被标错。
  if (!ok) {
    XLOGF(ERR, "Found invalid ops in {} update ops of {} multi updates", updateOps.size(), multiUpdates.size());
    // 遍历已通过块号检查的组合，把验证错误折叠到外层。
    for (auto multiUpdate : validMultiUpdates) {
      // 按组合更新的整体结果规则汇总，不把局部成功当作组成功。
      multiUpdate->updateStatus(false /*allowPartialSuccess*/);
    }
    // 参数校验失败后跳过所有通信。
    goto exit;
  }

  // 将有效组合交给重试器，重试期间维持组内操作边界。
  co_await sendOpsWithRetry<MultiUpdateIO>(requestCtx,
                                           validMultiUpdates,
                                           sendOps,
                                           config_.retry().mergeWith(options.retry()));

exit:
  // 取回原始输入的所有失败组，包括重复块和区间错误。
  collectFailedOps(multiUpdates, failedMultiUpdates, requestCtx);
  // 以外层失败数完成本次组合更新统计。
  reportNumFailedOps(failedMultiUpdates, requestCtx);
  co_return Void{};
}

// 在同一节点和链上合并无块号冲突的更新组，按批提交写消息。
CoTryTask<void> StorageClientImpl::batchMultiUpdateWithoutRetry(ClientRequestContext &requestCtx,
                                                                const std::vector<MultiUpdateIO *> &multiUpdates,
                                                                const flat::UserInfo &userInfo,
                                                                const WriteOptions &options) {
  // collect target/chain infos
  // 组合更新默认从链头进入复制链。
  TargetSelectionSnapshot targetSelectionOptions(options.targetSelection(), TargetSelectionMode::HeadTarget);

  // 从获取路由快照开始计量本轮选路耗时。
  auto routingStart = hf3fs::SteadyClock::now();
  // 取得完整表和精简表的共同版本。
  auto completeRoutingInfo = currentRoutingInfo_.load(std::memory_order_acquire);
  // 按组合选路，所有子更新继承同一副本和链版本。
  auto targetedOps =
      selectRoutingTargetForOps(requestCtx, completeRoutingInfo.get(), targetSelectionOptions, multiUpdates);
  // 别名共享指针保证通信阶段仍能读取本轮节点表。
  auto routingInfo = convertRoutingInfo(std::move(completeRoutingInfo));
  routing_latency.addSample(hf3fs::SteadyClock::now() - routingStart, requestCtx.requestTagSet);

  // select storage target for each IO and group by node id

  // 通道是否重分配也决定能否把多个组合放进同一批。
  const bool reallocateChannel = config_.traffic_control().reallocate_channel();
  // 将切批耗时与前面的选路分开统计。
  auto batchingStart = hf3fs::SteadyClock::now();
  // 要求同链且批内块号唯一，保留通道时块数上限设为一但不拆开单个组合。
  auto batches = buildBatchesFromOps(requestCtx,
                                     targetedOps,
                                     reallocateChannel ? config_.traffic_control().write().max_batch_size() : 1U,
                                     config_.traffic_control().write().max_batch_bytes(),
                                     config_.traffic_control().write().random_shuffle_requests(),
                                     config_.traffic_control().write().batch_packing_mode(),
                                     true /*groupByChain*/,
                                     true /*uniqueChunkIdsPerBatch*/);
  // 批次构造完成后单独采集分组耗时。
  batching_latency.addSample(hf3fs::SteadyClock::now() - batchingStart, requestCtx.requestTagSet);

  // create batch update request and communicate with storage service

  // 从整批就绪时开始计算各发送协程的调度等待。
  auto batchesReadyTime = hf3fs::SteadyClock::now();
  // 每个发送协程处理同一节点同一链上的一批更新组。
  auto sendReq = [&, this](size_t batchIndex,
                           const NodeId &nodeId,
                           const std::vector<MultiUpdateIO *> &multiUpdates) -> CoTask<bool> {
    // 记录进入并发准入之前等待调度的时间。
    batch_queue_latency.addSample(hf3fs::SteadyClock::now() - batchesReadyTime, requestCtx.requestTagSet);
    // 先构造节点与全局守卫，只有后续实际等待成功才会在退出时归还额度。
    SemaphoreGuard perServerReq(writeConcurrencyLimit_.getPerServerSemaphore(nodeId));
    SemaphoreGuard concurrentReq(writeConcurrencyLimit_.getConcurrencySemaphore());

    // collect all the update IOs from this batch of multi update ops
    // 保存本批子更新指针，传输决策、校验和消息组装均使用这份顺序。
    std::vector<UpdateOp *> updateOps;
    // 逐组展开，保留外层数组供响应后汇总状态。
    for (auto &multiUpdate : multiUpdates) {
      // 取得组合借用的每个子更新地址。
      auto ptrs = createVectorOfPtrsFromOps(multiUpdate->ios);
      // 依次拼接为写载荷链所需的顺序。
      updateOps.insert(updateOps.end(), ptrs.begin(), ptrs.end());
    }

    // Select transmission before admission and preserve it through request construction, even if
    // max_inline_write_bytes changes while waiting. Inline-only batches retain their admission bypass.
    // 在等待配额前固定各子项传输方式，后续配置变化不会改变本批选择。
    selectWriteBatchTransmission<UpdateOp>(requestCtx, updateOps);

    // 只要有写项需要远程取数，整批就必须取得两级写配额。
    if (!isInlineXmitOnly(updateOps)) {
      // 纯内联批不进入等待计时。
      auto semWaitStart = hf3fs::SteadyClock::now();
      // 先取得目标节点写名额，避免等待热点节点时占用全局额度。
      co_await perServerReq.coWait();
      // 保存节点等待的结束点，便于区分后续全局等待。
      auto perServerSemWaitEnd = hf3fs::SteadyClock::now();
      // 持有节点名额后再申请全局写并发名额。
      co_await concurrentReq.coWait();
      auto semWaitEnd = hf3fs::SteadyClock::now();
      // 分别记录节点等待与两级配额的总等待。
      semaphore_latency_per_server.addSample(perServerSemWaitEnd - semWaitStart, requestCtx.requestTagSet);
      semaphore_latency.addSample(semWaitEnd - semWaitStart, requestCtx.requestTagSet);
    }

    // compute checksums before building the batch request
    // 要求校验时在组包前补齐写数据的校验和。
    if (options.verifyChecksum()) {
      // 可移交后台计算，但必须等所有校验完成再继续使用子项。
      co_await maybeOffloadToBgPool(requestCtx.clientConfig.offload_checksum_computation(), [&]() {
        // 遍历本批展开后的每个更新，独立判断是否需要计算。
        for (auto op : updateOps) {
          // 只有写数据且已有校验类型与配置不同才进入计算路径。
          if (op->updateType == UpdateType::WRITE && op->checksum.type != config_.chunk_checksum_type()) {
            // 已经提供了其他非空算法的校验和属于内部约定冲突。
            XLOGF_IF(FATAL, op->checksum.type != ChecksumType::NONE, "BUG");
            // 把校验信息写回当前子项，后续组包及重试可直接复用。
            op->computeChecksum(config_.chunk_checksum_type(), requestCtx.debugFlags.injectClientError());
          }
        }
      });
    }

    // Routing may have changed while waiting for admission or checksum computation.
    // Do not allocate channels for a stale batch.
    // 配额等待和校验计算都可能挂起，分配通道前再次核对链版本。
    if (!isLatestRoutingInfo(getCurrentRoutingInfo(), multiUpdates)) {
      // 版本变化时整组写回路由错误，不占用新通道。
      setErrorCodeOfOps(multiUpdates, Status(StorageClientCode::kRoutingVersionMismatch));
      co_return false;
    }

    // Reserve new channels after RDMA admission. Existing retry channels retain their tags.
    // 只为首组的各个子更新申请通道，合批时其余组也随首项的外层消息标签发送。
    const auto firstMultiUpdate = multiUpdates.front();
    // 在分配批对象离开作用域后仍需检查提交结果。
    bool channelAllocated;
    {
      // 暂存首组子项的通道申请，集中提交给共享编号池。
      auto chanBatch = chanAllocator_.batch();
      // 按配置决定为子项换号还是保留重试时已有的通道。
      firstMultiUpdate->allocateChannel(chanBatch, reallocateChannel);
      // 分配器在锁内先归还再领取编号，池中数量不足时整批申请失败。
      channelAllocated = chanBatch.commit();
      // on exhaustion also free ids held by reallocated ios so other threads can use them
      // 申请失败也要清理首组仍持有的编号，避免其他请求一直等不到资源。
      if (!channelAllocated) firstMultiUpdate->releaseChannel(chanBatch);
    }
    // 未取得通道时不能构造并发送可靠更新。
    if (!channelAllocated) {
      XLOGF(WARN,
            "Cannot allocate channel ids for {} multi updates, first IO {}",
            multiUpdates.size(),
            fmt::ptr(firstMultiUpdate));
      // 整批组合都标为资源忙，后续由重试策略决定是否再申请。
      setErrorCodeOfOps(multiUpdates, Status(StorageClientCode::kResourceBusy));
      co_return false;
    }

    // 按展开顺序构造写载荷链，沿用准入前选定的传输方式。
    auto writeReq = buildBatchRequest<UpdateOp, WriteReq>(requestCtx,
                                                          clientId_,
                                                          nextRequestId_,
                                                          config_,
                                                          options,
                                                          userInfo,
                                                          updateOps);

    // 经更新消息客户端等待响应，写特化负责校验结果链长度与全成全败约束。
    auto response = co_await sendBatchRequest<UpdateOp, WriteReq, WriteRsp, &StorageMessenger::write>(
        getStorageMessengerForUpdates(),
        requestCtx,
        routingInfo,
        nodeId,
        writeReq,
        updateOps);

    // 即使整批返回首个错误，也按各组自己的子项汇总，下一轮可只重发其中一部分组合。
    for (auto &multiUpdate : multiUpdates) {
      // 用组合更新规则折叠状态，作为下一轮重试分类依据。
      multiUpdate->updateStatus(false /*allowPartialSuccess*/);
    }

    // 换号模式下本轮不再保留首组剩余通道。
    if (reallocateChannel) {
      // 把仍需归还的编号集中交回共享池。
      auto chanBatch = chanAllocator_.batch();
      // 遍历首组子更新释放有效通道，已在成功路径释放的零号会被跳过。
      firstMultiUpdate->releaseChannel(chanBatch);
    }
    // 返回批响应状态，组合失败原因仍由外层操作对象保存。
    co_return bool(response);
  };

  // 按写并发窗口调度各批，全部汇总结束后才交还重试循环。
  co_await processBatches<MultiUpdateIO>(requestCtx, batches, sendReq, config_.traffic_control().write());

  co_return Void{};
}

}  // namespace hf3fs::storage::client
