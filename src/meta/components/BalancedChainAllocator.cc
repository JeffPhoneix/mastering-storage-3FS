#include "meta/components/BalancedChainAllocator.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <fmt/core.h>
#include <folly/Random.h>
#include <folly/dynamic.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/json.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "common/monitor/Recorder.h"
#include "common/monitor/Sample.h"
#include "common/serde/Serde.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/Result.h"
#include "common/utils/Shuffle.h"
#include "common/utils/UtcTime.h"
#include "fbs/mgmtd/ChainRef.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fmt/format.h"

namespace hf3fs::meta::server {

// 仅在均衡路径成功写入链范围后按桶和等级计数。
monitor::CountRecorder num_allocated{"meta_server.balanced_chain_allocated", true};
// 统计进入轮转回退的次数，包含随后分配失败的请求。
monitor::CountRecorder num_fallback_allocated{"meta_server.fallback_allocated", true};

// 以万分之一为单位上报桶的瓶颈使用率。
monitor::ValueRecorder bucket_used_percent{"meta_server.bucket_used_percent", std::nullopt, true};
// 记录选定两端目标的使用率差，便于观察桶内空间偏差。
monitor::ValueRecorder bucket_used_diff_percent{"meta_server.bucket_used_diff_percent", std::nullopt, true};

// Distinct targets actually removed this update, including cached entries purged
// this round. This is not the number of targets covered by the configured range.
// 同一备份目标在新样本和缓存中都被删除也只计一次。
monitor::ValueRecorder backup_targets_skipped{"meta_server.backup_targets_skipped", std::nullopt, true};

namespace {

// keep the legacy tag format for the default entry so existing dashboards are unaffected
// 为每个配置项的桶生成分配和空间指标共用的实例标签。
std::string instanceTag(const std::string &name, size_t bucketIdx) {
  // 默认项沿用纯桶号，附加项加名称前缀以区分同号桶。
  return name.empty() ? fmt::format("{}", bucketIdx) : fmt::format("{}:{}", name, bucketIdx);
}

}  // namespace

// 按默认项在先的顺序筛选可独立建立状态的配置项。
std::vector<BalancedChainAllocator::EntrySpec> BalancedChainAllocator::buildEntries(const Config &config) {
  // 保留接受顺序，后续刷新按此顺序逐项构建。
  std::vector<EntrySpec> entries;
  // 名称用于区分指标，不能让两项共享同一名称。
  std::set<std::string> names;
  // 前台只按表号和条带宽度查找，同一组合只能有一项。
  std::set<StateKey> keys;

  // 两类配置共用去重入口，按值接收以便转移名称和模式。
  auto add = [&](EntrySpec entry) {
    // 名称已登记时直接拒绝后来的项，不再占用其分配键。
    if (!names.insert(entry.name).second) {
      XLOGF_EVERY_MS(CRITICAL, 30000, "BalancedChainAllocator: duplicated entry name {}, skip", entry.display());
      // 仅结束本次添加，外层仍可继续检查其他配置。
      return;
    }
    // 即使桶宽或模式不同，重复的分配键也无法由请求区分。
    if (!keys.insert(StateKey{entry.tableId, entry.stripeSize}).second) {
      XLOGF_EVERY_MS(CRITICAL,
                     30000,
                     "BalancedChainAllocator: entry {} has duplicated (table {}, stripe {}), skip",
                     entry.display(),
                     entry.tableId,
                     entry.stripeSize);
      // 跳过冲突项，前面插入的名称仍留在去重集合中。
      return;
    }
    // 通过两道检查后才把参数交给重建流程。
    entries.push_back(std::move(entry));
  };

  // 顶层三个数值都非零才启用默认项，缺省时仍可只使用附加项。
  if (config.chain_table() && config.bucket_size() && config.stripe_size()) {
    // 先用空名登记默认项，使其优先占有相同的表号和宽度组合。
    add(EntrySpec{.name = "",
                  .tableId = config.chain_table(),
                  .bucketSize = config.bucket_size(),
                  .stripeSize = config.stripe_size(),
                  .spaceMode = config.space_mode()});
  }

  // 逐项检查配置数组，单项无效不影响后面的独立链表。
  for (size_t i = 0; i < config.extra_tables_length(); i++) {
    // 读取当前项自己的表参数，避免混用顶层空间模式。
    const auto &extra = config.extra_tables(i);
    // 附加项必须有名称，不能借用默认项的匿名标签。
    if (extra.name().empty()) {
      XLOGF_EVERY_MS(CRITICAL, 30000, "BalancedChainAllocator: extra_tables[{}] has empty name, skip", i);
      // 未命名项不会占用表号与宽度组合。
      continue;
    }
    // 零表号不可用于范围布局，零桶宽或条带宽度也无法进行分组计算。
    if (!extra.chain_table() || !extra.bucket_size() || !extra.stripe_size()) {
      XLOGF_EVERY_MS(
          CRITICAL,
          30000,
          "BalancedChainAllocator: extra_tables[{}] ({}) invalid, table {}, bucket size {}, stripe size {}, skip",
          i,
          extra.name(),
          extra.chain_table(),
          extra.bucket_size(),
          extra.stripe_size());
      // 不把无效参数传给后续整除检查。
      continue;
    }
    // 复制本项参数后再与默认项及之前的附加项统一去重。
    add(EntrySpec{.name = extra.name(),
                  .tableId = extra.chain_table(),
                  .bucketSize = extra.bucket_size(),
                  .stripeSize = extra.stripe_size(),
                  .spaceMode = extra.space_mode()});
  }

  // 空结果会使刷新流程清除已发布状态。
  return entries;
}

// 由元数据服务启动周期任务，串行采样并按需重建。
void BalancedChainAllocator::start(CPUExecutorGroup &exec) {
  // 固定本任务使用的执行器，调度器由分配器持有。
  bgRunner_ = std::make_unique<BackgroundRunner>(&exec.pickNext());
  // 注册持续运行的刷新循环，启动返回时首轮状态未必已就绪。
  bgRunner_->start(
      "balancedChainAllocator",
      // 回调借用当前实例，等待本轮更新完成才进入下一轮。
      [&]() -> CoTask<void> { co_await update(); },
      // 每轮读取最新查询间隔，间隔为零时调度循环结束。
      config_.query_disk_interval_getter());
}

// 在服务停止时等待借用本实例的刷新回调全部退出。
void BalancedChainAllocator::stopAndJoin() {
  // 未启动或已回收时无需再次等待。
  if (bgRunner_) {
    // 发出取消请求并阻塞等待调度器释放回调，防止它继续访问成员。
    folly::coro::blockingWait(bgRunner_->stopAll());
    // 等待完成后再释放调度器持有的执行器引用。
    bgRunner_.reset();
  }
}

// 收集各活跃存储节点的路径空间，按目标编号返回这一轮的有效样本。
CoTask<std::unordered_map<flat::TargetId, BalancedChainAllocator::TargetSpace>> BalancedChainAllocator::querySpace(
    client::RoutingInfo &routingInfo) {
  // 按节点顺序保存异步请求，汇合时用相同下标找回节点信息。
  std::vector<folly::SemiFuture<Result<storage::SpaceInfoRsp>>> reqs;
  // 从本轮路由筛出活跃的存储节点，其他类型的节点不提供磁盘样本。
  auto nodes = routingInfo.getNodeBy(flat::selectNodeByType(flat::NodeType::STORAGE) && flat::selectActiveNode());
  // 每个节点准备一个查询，收集完全部异步结果句柄后再统一等待。
  for (auto &node : nodes) {
    // 存储客户端用自己的当前路由解析节点号，服务端可能返回缓存的路径空间。
    auto req = storageClient_->querySpaceInfo(storage::NodeId(node.app.nodeId)).semi();
    // 将异步结果移交给请求列表，避免逐节点串行等待。
    reqs.push_back(std::move(req));
  }

  // 本地表仅承接本轮成功样本，跨轮合并由更新流程完成。
  auto targetSpaceMap = std::unordered_map<flat::TargetId, TargetSpace>{};
  // 并发等待整批查询结束，结果顺序与请求列表一致。
  auto results = co_await folly::coro::collectAllRange(std::move(reqs));
  // 按原下标把响应与发起查询时的节点身份配对。
  for (size_t i = 0; i < nodes.size(); i++) {
    // 主机和容器信息取自筛选节点时的路由视图。
    const auto &node = nodes.at(i);
    // 单节点错误封装在各自的结果中，可与其他成功响应并存。
    const auto &result = results.at(i);
    // 单节点返回错误时本轮不补查，下一轮按当时的活跃节点列表重新查询。
    if (result.hasError()) {
      XLOGF(ERR, "failed to querySpaceInfo of {}, error {}", node, result.error());
      // 保留其他节点的结果，旧样本仍受后续过期判断约束。
      continue;
    }

    // 按路径展开节点响应，同一路径下的目标共用容量和空闲量。
    for (auto &spaceInfo : result->spaceInfos) {
      // 空闲量超过总量会算出负使用率，不能参加分桶。
      if (spaceInfo.capacity < spaceInfo.free) {
        XLOGF(ERR, "node {} free > capacity {}", node.app.nodeId, serde::toJsonString(spaceInfo));
        // 丢弃该路径下所有目标的本次样本，继续检查下一条路径。
        continue;
      }

      // 逐个关联路径上的目标，供后面按目标所属链归组。
      for (auto &target : spaceInfo.targetIds) {
        // 同一目标重复出现时，后遍历到的样本覆盖前值。
        targetSpaceMap[target] = {
            .target = target,
            .node = node.app.nodeId,
            .hostname = node.app.hostname,
            .pod = node.app.podname,
            .path = spaceInfo.path,
            .capacity = spaceInfo.capacity,
            // 此值已由存储端计入块引擎预留字节，直接用于空闲率计算。
            .free = spaceInfo.free,
            .available = spaceInfo.available,
            // 墙钟时间用于展示本地处理时间，不代表磁盘实际采样时刻。
            .utctime = UtcClock::now(),
            // 即使存储端复用缓存，样本年龄也从本地处理这批响应时重新起算。
            .timestamp = SteadyClock::now(),
        };
      }
    }
  }

  // 即便部分节点失败，也交付其余路径产生的目标样本。
  co_return targetSpaceMap;
}

// 在新样本合并进缓存前，按期望单盘字节数排除容量异常的目标。
void BalancedChainAllocator::filterByDiskCapacity(std::unordered_map<flat::TargetId, TargetSpace> &targetSpaceMap,
                                                  uint64_t expectedCapacity) {
  // 下界取期望容量的百分之八十五，边界本身可接受。
  auto minCap = expectedCapacity * 0.85;
  // 上界取期望容量的百分之一百一十五。
  auto maxCap = expectedCapacity * 1.15;

  // 暂存需要删除的目标号，避免遍历过程中使当前迭代器失效。
  std::set<flat::TargetId> otherTargets;
  // 对每个目标所属路径的总容量做比较，空闲量不参与筛选。
  for (auto &[targetId, diskSpace] : targetSpaceMap) {
    // 仅严格超出容许区间的样本被排除。
    if (diskSpace.capacity > maxCap || diskSpace.capacity < minCap) {
      XLOGF(WARN, "skip target {}, capacity {} != exepcted {}", targetId, diskSpace.capacity, expectedCapacity);
      // 记下异常目标，同盘的其他目标也会各自接受检查。
      otherTargets.insert(targetId);
    }
  }

  // 扫描结束后逐一删除越界目标。
  for (auto targetId : otherTargets) {
    // 只修改传入的本轮样本，跨轮缓存中的旧值没有在此清除。
    targetSpaceMap.erase(targetId);
  }
}

// 依据当前路由归并尚未过期的目标，形成各链的空间极值。
std::map<flat::ChainId, BalancedChainAllocator::ChainSpace> BalancedChainAllocator::groupByChain(
    std::unordered_map<flat::TargetId, TargetSpace> &targetSpaceMap,
    flat::RoutingInfo &routingInfo,
    const Config &config) {
  // 聚合结果按实际链号索引，供多个表项共用。
  std::map<flat::ChainId, ChainSpace> chainSpaceMap;
  // 逐个重查缓存目标的归属，不能假定它仍在采样时的链上。
  for (auto &[targetId, targetSpace] : targetSpaceMap) {
    // 使用本轮路由把目标号解析为目标记录。
    auto targetInfo = routingInfo.getTarget(targetId);
    // 已从路由消失的目标无法确定归属。
    if (!targetInfo) {
      XLOGF(ERR, "skip target {}, no target info", targetId);
      // 本轮忽略该样本，原缓存记录未被删除。
      continue;
    }
    // 取实际链号，避免把不同表中的相同位置误认为同一条链。
    auto chainId = targetInfo->chainId;
    // 查找本轮是否已有其他目标为这条链建立聚合。
    auto iter = chainSpaceMap.find(chainId);
    // 样本到达有效期边界即失效，同链其他新鲜样本仍可参加计算。
    if (targetSpace.timestamp + config.ignore_chain_after() > SteadyClock::now()) {
      // 已有聚合时只更新该链的明细和空闲率端点。
      if (iter != chainSpaceMap.end()) {
        // 比较目标空闲比例，必要时替换最满或最空目标。
        iter->second.add(targetId, targetSpace);
      } else {
        // 用首个有效目标初始化该链，避免空聚合参与后续排序。
        chainSpaceMap.insert({chainId, ChainSpace{chainId, targetSpace}});
      }
    }
  }

  // 没有任何有效目标的链不会出现在结果中。
  return chainSpaceMap;
}

// 基于同一份路由和空间汇总，为一个配置项建立尚未发布的分配状态。
std::unique_ptr<BalancedChainAllocator::State> BalancedChainAllocator::createState(
    const EntrySpec &entry,
    const std::map<flat::ChainId, ChainSpace> &chainSpaceMap,
    const Config &config,
    flat::RoutingInfo &routingInfo,
    bool print) {
  // 取配置项的表号，后续映射和历史状态都以此表为准。
  auto tableId = entry.tableId;
  // 桶宽决定相邻桶起点间隔，单位是链表位置。
  auto bucketSize = entry.bucketSize;
  // 条带宽度决定每桶能轮转多少个起点。
  auto stripeSize = entry.stripeSize;
  // 未指定版本时取当前路由中最新的链表。
  auto chainTable = routingInfo.getChainTable(tableId);
  // 缺表时无法将桶号转换为链位置。
  if (!chainTable) {
    XLOGF(CRITICAL, "BalancedChainAllocator: entry {} ChainTable {} not found", entry.display(), tableId);
    // 仅放弃这一项，本轮仍可发布其他表的状态。
    return {};
  }

  // 保存实际版本，供旧状态匹配和前台布局固定版本使用。
  auto tableVersion = chainTable->chainTableVersion;
  // 要求整表至少有一桶、各桶等宽并能划分成完整条带。
  if (chainTable->chains.size() % bucketSize != 0 || bucketSize % stripeSize != 0 ||
      chainTable->chains.size() < bucketSize) {
    XLOGF(CRITICAL,
          "BalancedChainAllocator: entry {}, table {}, version {}, {} chains, bucket size {}, stripe size {}, check "
          "config please!!!",
          entry.display(),
          tableId,
          tableVersion,
          chainTable->chains.size(),
          bucketSize,
          stripeSize);
    // 不截掉尾部链或条带，划分失败就交由请求路径回退。
    return {};
  }

  // Build CR chain -> EC chains mapping for this CR chain table, following the same
  // computation as blob client's CrEcMapping::create: chain positions are taken from
  // the chain tables at the versions pinned in the mapping, then looked up by ChainId.
  // 按实际副本链号索引关联的纠删码链，避免直接套用新表中的位置。
  std::unordered_map<flat::ChainId, std::vector<flat::ChainId>> crToEcChains;
  // 只有统计模式需要纠删码空间时才展开映射。
  if (entry.useEc()) {
    // 空指针表示尚未找到以当前表为源的映射。
    const flat::CrEcMappingInfo *ecMapping = nullptr;
    // 按路由容器的遍历顺序寻找一条适用映射。
    for (auto &[id, mapping] : routingInfo.crEcMappings) {
      // 以副本表号匹配，映射所固定的版本可以早于分桶版本。
      if (mapping.crChainTableId == tableId) {
        // 借用本轮路由中的映射，构建期间路由由更新协程持有。
        ecMapping = &mapping;
        // 只采用首次命中的映射，不拼接同源表的其他映射。
        break;
      }
    }
    // 缺少映射时关联表保持为空，后面仍可用副本链空间。
    if (!ecMapping) {
      XLOGF(WARN, "BalancedChainAllocator: no EC mapping found for CR table {}, fallback to CR only", tableId);
    } else {
      // 按映射指定的副本表版本解释源链在组中的位置。
      auto crChainTable = routingInfo.getChainTable(ecMapping->crChainTableId, ecMapping->crChainTableVersion);
      // 目标链的排列也以映射指定的纠删码表版本为准。
      auto ecChainTable = routingInfo.getChainTable(ecMapping->ecChainTableId, ecMapping->ecChainTableVersion);
      // 数据分片数加校验分片数给出每组需要关联的链数。
      auto ecGroupSize = ecMapping->getEcGroupSize();
      // 缺表、源组宽为零或目标表不足一组时放弃整份映射。
      if (!crChainTable || !ecChainTable || ecMapping->crGroupSize == 0 || ecChainTable->chains.size() < ecGroupSize) {
        XLOGF(CRITICAL,
              "BalancedChainAllocator: invalid EC mapping {} for CR table {}: cr table {}@{} found {}, ec table {}@{} "
              "found {}, crGroupSize {}, ecGroupSize {}, fallback to CR only",
              ecMapping->crEcMappingId,
              tableId,
              ecMapping->crChainTableId,
              ecMapping->crChainTableVersion,
              crChainTable != nullptr,
              ecMapping->ecChainTableId,
              ecMapping->ecChainTableVersion,
              ecChainTable != nullptr,
              ecMapping->crGroupSize,
              ecGroupSize);
      } else {
        // 遍历固定版本中从零开始的副本链位置，为每条源链建立关联。
        for (size_t crChainIdx = 0; crChainIdx < crChainTable->chains.size(); crChainIdx++) {
          // 同一副本组内的所有链共享一个纠删码组。
          auto groupIdx = crChainIdx / ecMapping->crGroupSize;
          // 用目标组宽换算该组在纠删码表中的零基起点。
          auto ecChainStart = groupIdx * ecGroupSize;
          // 用源链号保存结果，使最新表重排后仍能按链号查回。
          auto &ecChains = crToEcChains[crChainTable->chains[crChainIdx]];
          // 为本组的全部分片关联预留位置。
          ecChains.reserve(ecGroupSize);
          // 遍历数据和校验分片，两者的磁盘空间都会影响选桶。
          for (uint32_t ecIdx = 0; ecIdx < ecGroupSize; ecIdx++) {
            // 目标位置超过表尾时按表长环回，保存解析后的实际链号。
            ecChains.push_back(ecChainTable->chains[(ecChainStart + ecIdx) % ecChainTable->chains.size()]);
          }
        }
      }
    }
  }

  // 仅复制上轮等级供恢复判断，轮转进度在最终发布时另行接续。
  std::map<size_t, BucketStatus> origStatus;
  {
    // 与请求选桶及整表替换共用互斥锁，离开此作用域后再做耗时统计。
    auto guard = state_.lock();
    // 只查同一表号和条带宽度的历史状态。
    auto iter = guard->find(StateKey{tableId, stripeSize});
    // 版本和桶宽也要一致，才能把旧桶号解释为同一段链位置。
    if (iter != guard->end() && iter->second->tableVersion == tableVersion && iter->second->bucketSize == bucketSize) {
      // 逐桶提取等级，锁外计算不再借用旧状态指针。
      for (auto &bucket : iter->second->buckets) {
        // 以桶号为键保留上轮等级，供对应阈值应用恢复余量。
        origStatus[bucket.id] = bucket.status;
      }
    }
  }

  // 整除检查已通过，商即完整桶的数量。
  size_t bucketCnt = chainTable->chains.size() / bucketSize;
  // 按表中顺序构建桶向量，使桶号可直接用作下标。
  std::vector<Bucket> buckets;
  // 预留整表所需空间，减少搬移已初始化的轮转序列。
  buckets.reserve(bucketCnt);
  // 每轮独立计算一个桶的候选链、瓶颈使用率和空间等级。
  for (size_t bucketIdx = 0; bucketIdx < bucketCnt; bucketIdx++) {
    // 从零基桶号换算到链表的一基起点。
    auto chainStart = bucketIdx * bucketSize + 1;  // 1-based
    // 末端为不包含的边界，最后一桶可到表长加一。
    auto chainEnd = chainStart + bucketSize;
    // 收集当前桶能取得样本的全部副本链。
    auto crChainSpaces = std::vector<ChainSpace>{};
    // 单独收集关联的纠删码链，以便合并前统计其使用率。
    auto ecChainSpaces = std::vector<ChainSpace>{};
    // 单列缺少映射的副本链，供纯纠删码模式补计。
    auto unmappedCrChainSpaces = std::vector<ChainSpace>{};
    // 即使没有空间样本也记录缺失映射的链数。
    size_t unmappedChains = 0;
    // 去重范围限于本桶，多个源链可能关联同一组目标链。
    std::set<flat::ChainId> ecChainsSeen;

    // 顺序扫描桶覆盖的半开区间，真实链号由当前版本的表给出。
    for (size_t chainIdx = chainStart; chainIdx < chainEnd; chainIdx++) {
      // 一基索引超过表长意味着前面的分桶边界不成立。
      XLOGF_IF(FATAL, chainIdx > chainTable->chains.size(), "BUG");
      // 减一后访问零基数组，取得用于匹配采样和映射的链号。
      auto chainId = chainTable->chains[chainIdx - 1];
      // 查找该副本链是否还有未过期目标。
      auto spaceIter = chainSpaceMap.find(chainId);
      // 缺失副本样本时仍可继续检查关联的纠删码链。
      if (spaceIter != chainSpaceMap.end()) {
        // 保存聚合副本，后面对候选列表排序不影响共享汇总。
        crChainSpaces.push_back(spaceIter->second);
      }

      // Collect EC chain spaces for this CR chain
      // 完全没有关联表时只统计副本链，不将每条链记为部分缺失。
      if (crToEcChains.empty()) {
        // 跳过本链的纠删码查找，继续扫描桶内下一条链。
        continue;
      }
      // 按实际链号查固定版本的映射，区分无映射和有映射但未采到空间。
      if (auto ecIter = crToEcChains.find(chainId); ecIter != crToEcChains.end()) {
        // 逐条检查该源链所在组的纠删码链。
        for (auto ecChainId : ecIter->second) {
          // 桶内首次见到且有有效空间样本时才计入该链。
          if (ecChainsSeen.insert(ecChainId).second && chainSpaceMap.contains(ecChainId)) {
            // 收入候选列表，供纯纠删码和混合模式使用。
            ecChainSpaces.push_back(chainSpaceMap.find(ecChainId)->second);
          }
        }
      } else {
        // 当前表中的链可能未收录在旧映射版本中。
        unmappedChains++;
        // 没有映射时只有取得副本样本才能补计空间。
        if (spaceIter != chainSpaceMap.end()) {
          // 单独保留这些仍需看副本空间的链。
          unmappedCrChainSpaces.push_back(spaceIter->second);
        }
      }
    }
    // 映射表非空时，整桶都未命中也会告警，计数不取决于能否取得副本样本。
    if (unmappedChains) {
      XLOGF(WARN,
            "BalancedChainAllocator: entry {} bucket {}({}, chain {}-{}): {} CR chains not in EC mapping, count their "
            "CR space",
            entry.display(),
            bucketIdx,
            tableId,
            chainStart,
            chainEnd,
            unmappedChains);
    }

    // Compute EC-only used percent for display
    // 纠删码展示值默认为零，独立于桶无样本时的保守使用率。
    double ecUsedPercent = 0.0;
    // 非空才可解引用最大值查找结果。
    if (!ecChainSpaces.empty()) {
      // 在补入副本样本之前找出使用率最高的纠删码链。
      auto maxEcUsed = std::max_element(ecChainSpaces.begin(), ecChainSpaces.end(), [](auto &a, auto &b) {
        // 每条链由空闲比例最低的目标代表。
        return a.minFreeTarget.usedPercent() < b.minFreeTarget.usedPercent();
      });
      // 保存纯纠删码瓶颈值，后续合并不再改变它。
      ecUsedPercent = maxEcUsed->minFreeTarget.usedPercent();
    }

    // Select chain spaces based on space_mode
    // 返回桶内局部向量的引用，让后面的排序和分级共用所选样本。
    auto &chainSpaces = [&]() -> std::vector<ChainSpace> & {
      // 纯纠删码模式先排除已有映射的常规副本样本。
      if (!entry.useCr()) {
        // "ec_only" mode: data on CR chains without EC mapping stays on CR (blob client
        // falls back to CR write), so count their CR space as well.
        // 逐条补回没有映射且仍有有效样本的副本链。
        for (auto &cr : unmappedCrChainSpaces) {
          // 这些链可能继续承接副本写入，需与纠删码链一起比较。
          ecChainSpaces.push_back(cr);
        }
        // 补计后只要列表非空就采用它，即使其中只有未映射的副本链。
        if (!ecChainSpaces.empty()) {
          // 已映射但缺少纠删码样本的链不会在此逐条补回。
          return ecChainSpaces;
        }
        // 整个候选列表仍为空时才回到本桶所有可用副本样本。
        return crChainSpaces;
      }
      // 允许副本统计且要求纠删码空间时采用混合模式。
      if (entry.useEc()) {
        // "both" mode: merge CR and EC
        // 遍历已经在本桶去重的纠删码样本。
        for (auto &ec : ecChainSpaces) {
          // 合入副本列表，后续统一取最满目标的使用率。
          crChainSpaces.push_back(ec);
        }
      }
      // 纯副本模式直接返回原列表，混合模式返回合并结果。
      return crChainSpaces;
    }();

    // 按链上最小空闲比例从低到高排列，首链决定桶的空间压力。
    std::sort(chainSpaces.begin(), chainSpaces.end(), [](auto &a, auto &b) -> bool {
      // 比较的是两条链各自最满的目标，末链不一定拥有全桶最空目标。
      return a.minFreeTarget.freePercent() < b.minFreeTarget.freePercent();
    });

    // 先按满盘且紧急初始化，缺少样本时仍保留该桶供最后兜底。
    auto bucket =
        Bucket{bucketIdx, tableId, tableVersion, chainStart, bucketSize, stripeSize, 1.0, BucketStatus::Emergency};

    std::vector<std::string> chainSpaceInfos;
    // 无法比较两端目标时，差值指标保持为零。
    double usedDiffPercent = 0.0;

    // 只要有一条链提供样本就按已有样本分级，桶内轮转仍覆盖全部条带。
    if (chainSpaces.empty()) {
      XLOGF(CRITICAL,
            "Failed to get entry {} bucket {}({}, chain {}-{}) space, set to EMERGENCY",
            entry.display(),
            bucketIdx,
            tableId,
            chainStart,
            chainEnd);
      // 保留初始使用率一，将无样本桶放入紧急候选组。
      bucket.status = BucketStatus::Emergency;
    } else {
      // 首链包含所选样本中空闲率最低的目标。
      auto minFreeSpace = *chainSpaces.begin();
      // 末链的瓶颈空闲率最高，差值计算再取该链最空的目标。
      auto maxFreeSpace = *chainSpaces.rbegin();
      // 用最满目标的使用率代表整个桶，避免平均值掩盖瓶颈。
      bucket.usedPercent = minFreeSpace.minFreeTarget.usedPercent();
      // 差值取首链最满目标与末链最空目标之差，未遍历全桶寻找最空目标。
      usedDiffPercent = minFreeSpace.minFreeTarget.usedPercent() - maxFreeSpace.maxFreeTarget.usedPercent();

      // 以本轮配置的紧急阈值为基准。
      auto emergencyThreshold = config.emergency_threshold();
      // 仅上次已经紧急的桶需要跨过更低的恢复线。
      if (origStatus.contains(bucket.id) && origStatus[bucket.id] == BucketStatus::Emergency) {
        // 正余量降低退出阈值，负余量也不会把阈值抬高。
        emergencyThreshold = std::min(emergencyThreshold, emergencyThreshold - config.recovery_margin());
      }
      // 低空间等级有自己的恢复线，与紧急等级分别判断。
      auto lowThreshold = config.low_threshold();
      // 仅上次处于低空间等级才调整这条线。
      if (origStatus.contains(bucket.id) && origStatus[bucket.id] == BucketStatus::Low) {
        // 使刚降到普通阈值以下的桶不会立即回到健康组。
        lowThreshold = std::min(lowThreshold, lowThreshold - config.recovery_margin());
      }

      // 优先严格比较紧急线，等于这条线时继续判断低空间等级。
      if (bucket.usedPercent > emergencyThreshold) {
        // 移出常规候选，只在健康和低空间组都不可用时参与。
        bucket.status = BucketStatus::Emergency;
        XLOGF(WARN,
              "entry {} bucket {}({}, chain {}-{}) in Emergency state, chain {}, min space {}",
              entry.display(),
              bucketIdx,
              tableId,
              chainStart,
              chainEnd,
              minFreeSpace.chainId,
              minFreeSpace.minFreeTarget);
      // 未超过紧急线但严格超过低空间线时仍可常规分配。
      } else if (bucket.usedPercent > lowThreshold) {
        // 低空间组在加权策略中使用独立的单桶权重。
        bucket.status = BucketStatus::Low;
        XLOGF(WARN,
              "entry {} bucket {}({}, chain {}-{}) in Low state, chain {}, min space {}",
              entry.display(),
              bucketIdx,
              tableId,
              chainStart,
              chainEnd,
              minFreeSpace.chainId,
              minFreeSpace.minFreeTarget);
      } else {
        // 两条线均未超过，归入健康候选。
        bucket.status = BucketStatus::Healthy;
        XLOGF(INFO,
              "entry {} bucket {}({}, chain {}-{}) in Healthy state, chain {}, min space {}",
              entry.display(),
              bucketIdx,
              tableId,
              chainStart,
              chainEnd,
              minFreeSpace.chainId,
              minFreeSpace.minFreeTarget);
      }
    }

    // 同一配置项和桶号生成一致的分配与空间指标标签。
    auto instance = instanceTag(entry.name, bucketIdx);
    // 将瓶颈比例换成万分数并按本轮等级记录。
    bucket_used_percent.set(bucket.usedPercent * 10000,
                            {{monitor::TagKey::kInstance, instance},
                             {monitor::TagKey::kTag, std::string(magic_enum::enum_name(bucket.status))}});
    // 使用相同单位和标签记录两端样本的使用率差。
    bucket_used_diff_percent.set(usedDiffPercent * 10000,
                                 {{monitor::TagKey::kInstance, instance},
                                  {monitor::TagKey::kTag, std::string(magic_enum::enum_name(bucket.status))}});
    // 按桶号顺序转移桶及其轮转序列，之后按下标访问。
    buckets.push_back(std::move(bucket));

    // 仅显式要求时输出本桶统计，不影响候选分组。
    if (print) {
      fmt::println("{},{},{},{},{},{}",
                   entry.display(),
                   bucketIdx,
                   magic_enum::enum_name(bucket.status),
                   bucket.usedPercent,
                   ecUsedPercent,
                   usedDiffPercent);
    }
  }

  // 三个列表只保存桶号，实际桶仍由同一个向量持有。
  std::vector<size_t> healthy, low, emergency;
  // 分级结束后逐桶建立互斥的候选组。
  for (auto &bucket : buckets) {
    // 每个桶按本轮等级恰好进入一个列表。
    switch (bucket.status) {
      // 健康组参与两种常规选桶策略。
      case BucketStatus::Healthy:
        // 保留总表下标，组内打乱后仍能找到原桶。
        healthy.push_back(bucket.id);
        break;
      // 低空间组独立维护轮转顺序和权重。
      case BucketStatus::Low:
        // 保存低空间桶号供加权或双候选抽取。
        low.push_back(bucket.id);
        break;
      // 紧急组与普通候选分离，避免正常情况下选中。
      case BucketStatus::Emergency:
        // 兜底时仅从这些桶号中取候选。
        emergency.push_back(bucket.id);
        break;
    }
  }

  // 把表版本、分桶参数及三组候选封装为一份待发布状态。
  auto state = State{.name = entry.name,
                     .tableId = tableId,
                     .tableVersion = tableVersion,
                     .bucketSize = bucketSize,
                     .stripeSize = stripeSize,
                     // 移交桶及各自的条带游标，不再依赖构建时的局部向量。
                     .buckets = std::move(buckets),
                     // 三组分别从桶号列表初始化随机轮转序列。
                     .healthy = {healthy},
                     .low = {low},
                     .emergency = {emergency}};
  // 返回独占状态，由刷新流程决定怎样继承旧游标并发布。
  return std::make_unique<State>(std::move(state));
}

// 串行刷新目标缓存，达到重建条件后一次替换前台可见的分配状态。
CoTask<void> BalancedChainAllocator::update(bool print) {
  // 本轮使用同一份配置副本，跨越异步查询时不混入后续热更新。
  auto config = config_.clone();
  // 先确定可用配置项，避免无表可建时仍查询存储节点。
  auto entries = buildEntries(config);
  // 没有有效配置项时清空前台状态，这里并不检查分配开关。
  if (entries.empty()) {
    XLOGF(INFO, "BalancedChainAllocator disabled, skip update");
    // 与正在选桶的请求互斥，避免清表时请求仍持有桶指针。
    auto state = state_.lock();
    // 清除所有可选状态，后续空布局请求将走轮转。
    state->clear();
    // 忘掉历史尝试，使配置恢复时不必等待重建间隔。
    attemptedKeys_.clear();
    // 本轮没有执行备份目标过滤，将实际跳过数归零。
    backup_targets_skipped.set(0);
    // 保留目标缓存并结束本轮，作用域退出时释放状态锁。
    co_return;
  }

  // 持有本轮路由视图，查询节点、归链和建表都以它为依据。
  auto routingInfo = getRoutingInfo();
  // 等待节点查询期间不占状态锁，前台可继续使用旧桶。
  auto targetSpace = co_await querySpace(*routingInfo);
  // 仅期望容量非零时筛选本轮新样本。
  if (config.expected_disk_capacity()) {
    // 按字节传入期望值，异常容量样本不会覆盖缓存。
    filterByDiskCapacity(targetSpace, config.expected_disk_capacity().toInt());
  }

  // 从本轮配置取得有效的备份目标半开区间。
  const auto backupRange = config.backupTargetIdRange();
  // 区间启用、关闭或边界改变都需要绕过常规重建间隔。
  const bool backupRangeChanged = backupRange != lastBackupTargetIdRange_;
  // 用集合合并新旧样本中被排除的相同目标号。
  std::set<flat::TargetId> skippedTargets;
  // 区间有效才执行删除，避免把缺省边界当成目标号。
  if (backupRange) {
    // 编号等于下界的目标属于备份范围。
    const auto minTargetId = backupRange->first;
    // 编号等于上界的目标仍可参加归链。
    const auto maxTargetId = backupRange->second;
    // 两张表共用删除条件，同时收集实际命中的目标。
    auto isBackup = [&](const auto &entry) {
      // 以映射键作为目标编号，判断与样本年龄无关。
      const auto targetId = entry.first;
      // 采用含下界、不含上界的约定，与备份目标分段一致。
      if (targetId >= minTargetId && targetId < maxTargetId) {
        // 先记录不同目标号，再通知容器删除当前项。
        skippedTargets.insert(targetId);
        // 返回真使当前样本从调用方的表中移除。
        return true;
      }
      // 区间外目标保留给后续空间统计。
      return false;
    };
    // 先阻止本轮备份样本进入缓存。
    std::erase_if(targetSpace, isBackup);
    // Previously collected targets can remain cached when a disk stops reporting.
    // 再清理未上报或先前已缓存的备份目标，避免旧值继续影响分桶。
    std::erase_if(targetSpaceMap_, isBackup);
  }
  // 即使本轮无需重建也报告实际剔除的目标数。
  backup_targets_skipped.set(skippedTargets.size());
  // 记住本轮使用的区间，下次据此检测变化。
  lastBackupTargetIdRange_ = backupRange;

  // update target space map
  // 仅用本次成功且通过筛选的目标更新共享于各轮的采样缓存。
  for (auto &[target, space] : targetSpace) {
    // 覆盖同号目标的空间和时间，未上报目标留待归链时检查年龄。
    targetSpaceMap_[target] = space;
  }

  {
    // Rebuild immediately when filtering changes or entries were never attempted;
    // entries that failed to build retry at update_state_interval pace
    // 短暂锁住已发布表以判断是否需要重建，昂贵的分组计算放在锁外。
    auto guard = state_.lock();
    // 逐项检查是否已有状态或尝试记录，遇到全新键即可停止检查。
    auto allKnown = std::all_of(entries.begin(), entries.end(), [&](const EntrySpec &entry) {
      // 与前台一样用表号和宽度定位，其他参数不参与此处比较。
      auto key = StateKey{entry.tableId, entry.stripeSize};
      // 上次构建失败也算已尝试，避免每次查询都为缺表重复重建。
      return guard->contains(key) || attemptedKeys_.contains(key);
    });
    // 备份区间未变且没有新键时，即使路由已有新版链表，也要等重建间隔届满。
    if (!backupRangeChanged && allKnown && lastUpdate_ + config.update_state_interval() > SteadyClock::now()) {
      // 退出时自动释放锁，前台继续使用上一轮已发布状态。
      co_return;
    }
  }

  // 从开始重建时计时，即使部分配置失败也受下一轮间隔限制。
  lastUpdate_ = SteadyClock::now();
  // 按本轮路由汇总有效缓存，所有配置项复用同一份链空间数据。
  auto chainSpaceMap = groupByChain(targetSpaceMap_, *routingInfo->raw(), config);

  // 显式要求打印时先输出后续各桶共用的列名。
  if (print) {
    fmt::println("name,bucket,status,used,ec_used,used_diff");
  }

  // 在锁外准备新表，构建期间旧表仍能响应分配请求。
  StateMap newStates;
  // 重新记录本轮尝试，已撤销的配置不再占用尝试集合。
  attemptedKeys_.clear();
  // 每项独立建表，单项失败不阻塞其他项发布。
  for (auto &entry : entries) {
    // 新旧状态都用与请求相同的键定位。
    auto key = StateKey{entry.tableId, entry.stripeSize};
    // 构建前先登记，使失败项也遵守重建间隔。
    attemptedKeys_.insert(key);
    // 以同一份配置、路由和空间汇总计算该项的桶与等级。
    auto newState = createState(entry, chainSpaceMap, config, *routingInfo->raw(), print);
    // 仅成功结果进入新表，失败项不会沿用旧状态。
    if (newState) {
      // 把该项的唯一所有权转交待发布映射。
      newStates[key] = std::move(newState);
    }
  }

  // 判断新旧候选组是否只改变了排列，以决定能否接续轮转。
  auto sameItems = [](const RoundRobin &a, const RoundRobin &b) -> bool {
    // 数量不同意味着组成员发生变化，不能照搬旧序列。
    if (a.items.size() != b.items.size()) return false;
    // 用两个集合消除随机洗牌顺序对比较的影响。
    std::set<size_t> seta, setb;
    // 收集第一份序列的全部桶号。
    for (auto &item : a.items) seta.insert(item);
    // 收集另一份序列的全部桶号，不比较游标位置。
    for (auto &item : b.items) setb.insert(item);
    // 每桶在组内只出现一次，集合相等即可沿用原顺序。
    return seta == setb;
  };

  // 重新加锁接续构建期间前台推进的游标，整表替换前其他请求不能再从旧表选桶。
  auto state = state_.lock();
  // 逐个为构建成功的状态寻找可继承的旧进度。
  for (auto &[key, newState] : newStates) {
    // 用相同表号和条带宽度取旧状态，避免跨布局借用进度。
    auto iter = state->find(key);
    // 新增配置项或上次失败的项没有可复用游标。
    if (iter == state->end()) {
      // 保留构建时随机初始化的顺序和位置。
      continue;
    }
    // 锁内借用旧状态，整表替换后该引用失效。
    auto &oldState = *iter->second;
    // 版本或桶宽改变时同号桶可能已覆盖另一段链。
    if (oldState.tableVersion != newState->tableVersion || oldState.bucketSize != newState->bucketSize) {
      // 放弃该项所有旧进度，使用新分桶的轮转序列。
      continue;
    }
    // 同一表版本与桶宽应产生相同桶数，违反时视作内部错误。
    XLOGF_IF(FATAL,
             newState->buckets.size() != oldState.buckets.size(),
             "BUG {} != {}",
             newState->buckets.size(),
             oldState.buckets.size());

    // restore round robin counter
    // 健康组成员不变才可恢复，避免选到已经降级的桶。
    if (sameItems(newState->healthy, oldState.healthy)) {
      // 同时复制旧排列和计数器，单独恢复计数器会指向不同桶。
      newState->healthy = oldState.healthy;
    }
    // 低空间组独立比较，其他组变化不必打断本组轮转。
    if (sameItems(newState->low, oldState.low)) {
      // 沿用低空间桶的原访问次序及下一位置。
      newState->low = oldState.low;
    }
    // 紧急组也只在成员相同时复用原列表。
    if (sameItems(newState->emergency, oldState.emergency)) {
      // 复制紧急候选序列，实际兜底仍按随机下标取样。
      newState->emergency = oldState.emergency;
    }
    // restore round robin counter in bucket
    // 逐个对应相同链范围的桶，即使桶的空间等级变化也接续条带进度。
    for (auto idx = 0u; idx < std::min(newState->buckets.size(), oldState.buckets.size()); idx++) {
      // 只复制桶内轮转状态，保留新测得的使用率和等级。
      newState->buckets[idx].rr = oldState.buckets[idx].rr;
    }
  }
  // 持锁整体替换，未成功重建或已撤销的键从此不再可选。
  *state = std::move(newStates);

  // 结束更新并释放状态锁，后续请求看到完整的新表。
  co_return;
}

// 先选桶，再在桶内轮转得到一基链起点。
bool BalancedChainAllocator::State::allocate(size_t &bucketIdx, size_t &chainStart, const Config &config) {
  // 常规选桶成功即短路，只有失败才尝试紧急组。
  if (allocateBucket(bucketIdx, config) || allocateEmergencyP2C(bucketIdx, config)) {
    // 按选中桶的独立游标推进一个完整条带。
    chainStart = buckets[bucketIdx].allocate();
    // 两个输出都已赋值，调用者可据此构造布局和指标。
    return true;
  }
  // 所有组都无法给出桶号时通知调用方改走轮转分配器。
  return false;
}

// 根据当前策略在健康和低空间桶之间分配请求。
bool BalancedChainAllocator::State::allocateBucket(size_t &bucketIdx, const Config &config) {
  // 精确指定双候选策略时无需计算低空间组权重。
  if (config.p2c()) {
    // 直接返回抽取结果，空候选由上层统一兜底。
    return allocateBucketP2C(bucketIdx, config);
  } else {
    // 加权策略按健康桶在非紧急组中的占比选取单桶权重。
    auto lowBucketWeight =
        // 分母不计紧急桶，两组都空时此浮点比值为零除以零。
        (double)healthy.items.size() / (healthy.items.size() + low.items.size()) < config.weighted_min_healthy_ratio()
            // 健康占比严格低于门槛时采用提升后的低空间权重。
            ? config.weighted_low_bucket_boost_multiplier()
            // 其余情况沿用常规低空间权重。
            : config.weighted_low_bucket_multiplier();
    // 实际候选是否为空由加权选择函数检查。
    return allocateBucketWeighted(bucketIdx, lowBucketWeight);
  }
}

// 按桶数和单桶权重选择组，组内沿随机排列轮转。
bool BalancedChainAllocator::State::allocateBucketWeighted(size_t &bucketIdx, double lowBucketWeight) {
  // 两组都存在且低空间权重非零时才需要概率抽组。
  if (lowBucketWeight && healthy.items.size() && low.items.size()) {
    // have HEALTHY or LOW buckets
    // 低空间桶数决定该组权重累加多少次。
    auto lowCnts = low.items.size();
    // 健康桶各占一份权重，桶数即组权重。
    auto healthyCnts = healthy.items.size();
    // 把低空间单桶权重换算成整组权重。
    auto lowWeight = lowCnts * lowBucketWeight;
    // 两组总权重作为归一化概率的分母。
    auto totalWeight = lowWeight + healthyCnts;
    // 按低空间组占总权重的比例决定是否进入该组。
    if (folly::Random::randBool(lowWeight / totalWeight)) {
      // LOW bucket
      // 只推进命中组的游标，取回总表中的桶号。
      bucketIdx = low.next();
      // 选桶完成，桶内条带由上层继续分配。
      return true;
    }
    // 未命中低空间组时推进健康组的下一个位置。
    bucketIdx = healthy.next();
    return true;
  }

  // HEALTHY
  // 只剩健康组或低空间权重为零时优先使用健康桶。
  if (healthy.items.size()) {
    // 无需抽组，直接接续健康组轮转。
    bucketIdx = healthy.next();
    return true;
  }

  // LOW
  // 没有健康桶时即使权重为零也可使用低空间桶。
  if (low.items.size()) {
    // 低空间组非空就不必转入紧急组。
    bucketIdx = low.next();
    return true;
  }

  // 两个常规组均为空，交给紧急候选逻辑。
  return false;
}

// 从非紧急桶中独立抽样两次，再按等级和使用率差决定偏好。
bool BalancedChainAllocator::State::allocateBucketP2C(size_t &bucketIdx, const Config &config) {
  // 将两个组视为一个连续的抽样区间，每个桶占一个位置。
  auto healthyOrLow = healthy.items.size() + low.items.size();
  // 没有非紧急桶时不能在空区间内生成随机下标。
  if (!healthyOrLow) {
    // 通知上层尝试紧急组。
    return false;
  }

  // 返回桶向量中的引用，外层分配锁使两次抽样期间桶地址有效。
  auto randomBucket = [&]() -> Bucket & {
    // 在两组总长度内等概率选择一个位置，不推进组内轮转计数器。
    auto idx = folly::Random::rand64(healthyOrLow);
    // 区间前段直接对应健康组内下标。
    if (idx < healthy.items.size()) {
      // 通过组内保存的真实桶号访问桶对象。
      return buckets[healthy.items[idx]];
    } else {
      // 后段减去健康组长度才是低空间组内下标。
      return buckets[low.items[idx - healthy.items.size()]];
    }
  };

  // 第一次抽样不移除候选。
  auto &b1 = randomBucket();
  // 第二次可再次抽中同一个桶，单桶场景也能走此路径。
  auto &b2 = randomBucket();
  // 两个候选都健康时不按空间差进一步区分。
  if (b1.status == BucketStatus::Healthy && b2.status == BucketStatus::Healthy) {
    // 等概率选其一，避免持续偏向稍空的健康桶。
    bucketIdx = folly::Random::oneIn(2) ? b1.id : b2.id;
    return true;
  }

  // 使用率差的符号指示哪个桶剩余比例更高。
  auto diff = b1.usedPercent - b2.usedPercent;
  // 差值绝对值严格小于容差时忽略这点空间差距。
  if (std::abs(diff) < std::abs(config.p2c_usage_diff_threshold())) {
    // 接近的候选平分机会，不使用配置的偏好概率。
    bucketIdx = folly::Random::oneIn(2) ? b1.id : b2.id;
    return true;
  }

  // 差为负表示第一个候选使用率更低。
  if (diff < 0) {
    // prefer b1
    // 以配置概率选第一个桶，剩余概率仍分给第二个。
    bucketIdx = folly::Random::randBool(config.p2c_preference_fraction()) ? b1.id : b2.id;
    return true;
  } else {
    // prefer b2
    // 第二个桶更空或零容差下相等时，用互补概率选第一个桶。
    bucketIdx = folly::Random::randBool(1 - config.p2c_preference_fraction()) ? b1.id : b2.id;
    return true;
  }
}

// 常规组无候选时，在紧急组内尽量比较两个不同桶。
bool BalancedChainAllocator::State::allocateEmergencyP2C(size_t &bucketIdx, const Config &config) {
  // 借用紧急桶号列表，随机位置还需转换成实际桶号。
  const auto &items = emergency.items;
  // 紧急组也为空时没有可返回的链范围。
  if (items.empty()) return false;
  // 唯一候选无法组成不同的二元组。
  if (items.size() == 1) {
    // 直接返回该桶在总表中的下标。
    bucketIdx = items.front();
    return true;
  }
  // 在紧急列表中均匀选取第一个位置。
  const auto first = folly::Random::rand64(items.size());
  // 从一到组长减一的偏移中抽取并环回，保证第二个位置不同。
  const auto second = (first + 1 + folly::Random::rand64(items.size() - 1)) % items.size();
  // 通过组内索引找到第一个桶的最新使用率。
  const auto &b1 = buckets[items[first]];
  // 第二个位置也必须经过桶号列表映射到总表。
  const auto &b2 = buckets[items[second]];
  // 将使用率较低的桶作为较优者，相等时暂取第一个。
  const auto &better = b1.usedPercent <= b2.usedPercent ? b1 : b2;
  // 通过对象身份找出另一个桶，避免相等时重复选中同一对象。
  const auto &worse = &better == &b1 ? b2 : b1;
  // Near full, an absolute 0.5% tolerance would hide most remaining space; cap it at 5% of the free space.
  // 容差最多为较空桶剩余比例的百分之五，接近满盘时仍可辨认差异。
  const auto tolerance =
      std::min(std::abs(config.p2c_usage_diff_threshold()), std::max(0.0, 1.0 - better.usedPercent) * 0.05);
  // 紧急组将恰好等于容差的差距也视为相近。
  if (worse.usedPercent - better.usedPercent <= tolerance) {
    // 相近时均分机会，避免比较相等时固定偏向第一项。
    bucketIdx = folly::Random::oneIn(2) ? b1.id : b2.id;
  } else {
    // 差距明显时按偏好概率选择剩余空间更多的桶。
    bucketIdx = folly::Random::randBool(config.p2c_preference_fraction()) ? better.id : worse.id;
  }
  // 已选出紧急桶，后续仍复用普通桶内条带轮转。
  return true;
}

// 为未指定链的布局选择匹配的均衡状态，无法使用时转入普通轮转。
CoTryTask<void> BalancedChainAllocator::allocateChainsForLayout(Layout &layout) {
  // 校验结构及已有链引用，非法布局直接返回错误而不触发回退。
  CO_RETURN_ON_ERROR(co_await checkLayoutValid(layout));
  // 已有有效链序列时无需查看空间状态。
  if (!layout.empty()) {
    // 保持原布局与各组轮转进度不变。
    co_return Void{};
  }

  // 为这次请求固定开关和选桶参数，避免选择途中切换策略。
  auto config = config_.clone();

  // 开关关闭时即使已建好桶也直接走普通轮转。
  if (config.enable()) {
    // 锁住状态表及其游标，避免更新替换对象或并发请求重复消费同一位置。
    auto guard = state_.lock();
    // 按请求表号和条带宽度精确匹配，不借用其他宽度的状态。
    auto iter = guard->find(StateKey{layout.tableId, layout.stripeSize});
    // 没有已发布状态时离开锁作用域再走回退。
    if (iter != guard->end()) {
      // 裸指针仅在持锁期间有效，解锁后更新线程可销毁旧表。
      auto state = iter->second.get();
      // 版本为零时沿用上次发布的版本，显式版本不符则交给轮转路径重新查表。
      if (layout.tableVersion == flat::ChainTableVersion{} || layout.tableVersion == state->tableVersion) {
        // 桶号用于取等级和生成指标标签。
        size_t bucket;
        // 一基起点将与种子一起写入范围布局。
        size_t chainStart;
        // 持锁完成选桶与桶内推进，两级选择都失败才走回退。
        if (state->allocate(bucket, chainStart, config)) {
          // 复制选中桶的等级，解锁后不再读取桶。
          auto status = state->buckets[bucket].status;
          // 提前生成独立标签，避免锁外借用状态中的名称。
          auto instance = instanceTag(state->name, bucket);
          // 先把选桶依据的表版本固定到布局，防止解析时跟随最新版本。
          layout.tableVersion = state->tableVersion;
          // 游标已推进且所需信息已复制，查找种子期间允许其他分配和刷新。
          guard.unlock();

          // find safe shuffle seed
          // 为当前条带宽度寻找可跨洗牌实现复现的排列种子。
          auto seed = find_safe_seed(layout.stripeSize);
          // 若种子搜索返回空值，直接报参数错误，保留已写版本和游标进度，不再尝试轮转。
          if (!seed) co_return makeError(StatusCode::kInvalidArg);
          // 写入范围起点、算法和种子，后续按块号选择展开后的条带槽位。
          layout.chains = Layout::ChainRange(chainStart, Layout::ChainRange::STD_SHUFFLE_MT19937, *seed);

          // add metrics
          // 只统计完成布局编码的均衡分配，文件创建事务此时仍可能失败。
          num_allocated.addSample(1,
                                  {{monitor::TagKey::kInstance, instance},
                                   {monitor::TagKey::kTag, std::string(magic_enum::enum_name(status))}});
          // 这里不再逐链查目标，创建文件、创建 Blob 目录或启动迁移的调用方负责把布局写入 inode。
          co_return Void{};
        }
      }
    }
  }

  // fallback to round robin allocator
  // 开关关闭、状态不匹配或选桶失败均在尝试轮转前计数。
  num_fallback_allocated.addSample(1);
  // 已退出状态锁作用域，等待轮转分配器独立查表并原样返回其结果。
  co_return co_await rrAllocator_.allocateChainsForLayout(layout);
}

}  // namespace hf3fs::meta::server