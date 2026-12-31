#include "ResyncCoordinator.h"

#include <folly/Random.h>
#include <folly/experimental/coro/Baton.h>
#include <folly/experimental/coro/Invoke.h>
#include <folly/experimental/coro/Result.h>
#include <folly/experimental/coro/Sleep.h>
#include <limits>
#include <map>
#include <memory>
#include <type_traits>

#include "client/storage/blob/Blob.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/utils/Result.h"
#include "common/utils/TypeTraits.h"
#include "ec_worker/service/EcWorkerOperatorImpl.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/storage/Common.h"
#include "fmt/core.h"

namespace hf3fs::ec_worker::server {
namespace {
// 按原 EC 链记录尚未整链完成的 CR 链数，包含正在处理的一条。
monitor::ValueRecorder ecResyncRemainingChainsCount{"ec_worker.resync.remaining_chains_count", std::nullopt, false};
// 当前 CR 链先累计枚举到的 Blob 数，再逐项扣除重建成功数。
monitor::ValueRecorder ecResyncRemainingChunksCount{"ec_worker.resync.remaining_chunks_count", std::nullopt, false};
// 上报值为持久化状态枚举加一，正常巡检对应一。
monitor::ValueRecorder ecResyncChainStatus{"ec_worker.resync.chain_status", std::nullopt, false};
// 按纳秒上报巡检时刻减去本步退出时的 lastServeTime，重置基准的分支上报零。
monitor::ValueRecorder ecResyncChainOfflineTime{"ec_worker.resync.chain_offline_time", std::nullopt, false};
// 记录限速器要求等待的时长，取消可能让实际等待提前结束。
monitor::LatencyRecorder ecResyncReconstructThrottleWait{"ec_worker.resync.reconstruct_throttle_wait"};
// 只累计需要等待的批次所含 Blob 的逻辑字节数。
monitor::CountRecorder ecResyncReconstructThrottledBytes{"ec_worker.resync.reconstruct_throttled_bytes"};

// 为临时单目标链抽取候选编号，随机抽取本身不检查路由冲突。
inline flat::ChainId randomBackupChainId(const std::pair<uint32_t, uint32_t> &range) {
  // 配置区间包含下界、不含上界，链编号按三十二位生成。
  return flat::ChainId{folly::Random::rand32(range.first, range.second)};
}
// 为接收重建分片的目标生成独立于原目标的编号。
inline flat::TargetId randomBackupTargetId(const std::pair<uint64_t, uint64_t> &range) {
  // 此范围与识别原 EC 目标时排除的半开区间一致。
  return flat::TargetId{folly::Random::rand64(range.first, range.second)};
}

// 在实参已经求值后替换返回值，模拟应答失败时保留调用已产生的副作用。
template <class T>
inline T faultInjection(ResyncCoordinator::CheckPoint checkPoint, T result) {
  // 发布构建不读开关，显式忽略检查点参数。
  (void)checkPoint;
#ifndef NDEBUG
  // 调试构建按本次调用对应的下标读取共享开关。
  if (ResyncCoordinator::faultInjectionEnabled()[(size_t)checkPoint].load(std::memory_order_acquire)) {
    // 命中即累计一次，同一阶段重试可多次计数。
    ResyncCoordinator::faultInjectionCount()[(size_t)checkPoint].fetch_add(1, std::memory_order_acq_rel);
    XLOGF(ERR, "fault injection on {}", magic_enum::enum_name(checkPoint));
    // 路由查询用空的可选值表示没有查到对象。
    if constexpr (is_specialization_of_v<T, std::optional>) {
      // 让调用方走原有的缺失检查。
      return std::nullopt;
    // 返回裸指针的查询沿用空指针约定。
    } else if constexpr (std::is_pointer_v<T>) {
      // 不把模拟故障包装成可解引用的对象。
      return nullptr;
    // 带状态码的结果用超时模拟应答不确定的情形。
    } else {
      // 在错误消息中保留具体检查点，便于区分同一步中的多次调用。
      return makeError(RPCCode::kTimeout, fmt::format("fault injection: {}", magic_enum::enum_name(checkPoint)));
    }
  }
#endif
  // 未启用注入时保留原调用的成功值或错误。
  return result;
}

// 从原 EC 链在指定版本链表中的位置反推需要中断编码和枚举元数据的 CR 链组。
std::vector<flat::ChainId> getCrChainIds(std::shared_ptr<client::RoutingInfo> ri,
                                         flat::ChainId cid,
                                         flat::CrEcMappingId mid) {
  // 后续两张链表都取自本步持有的路由视图。
  auto routingInfo = ri->raw();

  // 若下方未命中则下标仍为零，这里依赖扫描时选出的链仍在表内。
  uint32_t ecChainIdx = 0;
  // 用映射编号确定两张表的版本及各自的分组宽度。
  auto mappingInfoRes = routingInfo->getCrEcMapping(mid);
  // 此处把映射缺失视为致命错误，调用前的归属复核须已通过。
  XLOGF_IF(FATAL, !mappingInfoRes, "Unavailable mapping id {} in getCrChainIds", mid);
  // 保存映射内容供两次查表使用。
  auto mappingInfo = *mappingInfoRes;

  // 按映射固定的版本查 EC 表，不能用链编号大小代替表内次序。
  auto chainTable = routingInfo->getChainTable(mappingInfo.ecChainTableId, mappingInfo.ecChainTableVersion);
  // ownsChain 没有核对原链在映射中的位置，这里按表序查找。
  for (uint32_t chainIdx = 0; chainIdx < chainTable->chains.size(); chainIdx++) {
    auto chainId = chainTable->chains[chainIdx];
    // 只有匹配原链的槽位才能确定其所属分片组。
    if (chainId == cid) {
      // 保留表内下标供后续整除求组号。
      ecChainIdx = chainIdx;
      // 首次命中后无需扫描其余分片组。
      break;
    }
  }

  // 收集同组所有可能持有相关 Blob 元数据的 CR 链。
  std::vector<flat::ChainId> res;
  // EC 组宽为数据片数加校验片数，组号乘 CR 组宽得到源表起点。
  uint32_t crChainOffset = ecChainIdx / mappingInfo.getEcGroupSize() * mappingInfo.crGroupSize;
  // 依赖同一映射指定的 CR 表存在且覆盖整个对应组。
  auto crChainTable = routingInfo->getChainTable(mappingInfo.crChainTableId, mappingInfo.crChainTableVersion);
  // 从组首连续取满一组，终点属于下一组。
  for (uint32_t k = crChainOffset; k < crChainOffset + mappingInfo.crGroupSize; k++) {
    // 按表序保存链号，重建阶段从列表尾部逐条消费。
    res.push_back(crChainTable->chains[k]);
  }
  // 创建阶段将同一列表用于中断编码和初始化恢复进度。
  return res;
}

// 以当前映射内原目标的服务比例判断节点是否适合启动单链恢复。
bool checkNodeServing(EcWorkerOperatorImpl *impl,
                      std::shared_ptr<client::RoutingInfo> ri,
                      flat::CrEcMappingId mid,
                      flat::NodeId nid) {
  // 复用离线判定所用快照，避免统计期间切换路由版本。
  auto routingInfo = ri->raw();
  // 查询指定映射以限定统计所覆盖的 EC 表。
  auto mappingInfoRes = routingInfo->getCrEcMapping(mid);
  // 与反查 CR 组一样，缺少映射会触发致命日志。
  XLOGF_IF(FATAL, !mappingInfoRes, "Unavailable mapping id {} in checkNodeServing", mid);
  // 后续按映射指定的表号和版本统计。
  auto mappingInfo = *mappingInfoRes;
  // 这里遍历整张 EC 表，统计范围大于故障链所在分片组。
  auto chainTable = routingInfo->getChainTable(mappingInfo.ecChainTableId, mappingInfo.ecChainTableVersion);
  // 分母只含指定节点上的原目标，分子只计其中可服务者。
  int serving = 0, total = 0;
  // 逐链汇总同一映射内该节点的服务情况。
  for (auto chainId : chainTable->chains) {
    // 直接使用表中链的成员，依赖路由中链信息齐全。
    auto chainInfo = routingInfo->getChain(chainId);
    // 一条链可能还挂有恢复目标，需逐个区分。
    for (auto target : chainInfo->targets) {
      // 从目标详情取得所在节点，公开状态则取自链成员。
      auto targetInfo = ri->getTarget(target.targetId);
      // 排除恢复编号段及其他节点的目标，避免它们改变本节点的比例。
      if (impl->isEcTargetId(target.targetId) && targetInfo->nodeId == nid) {
        // 原目标即使已离线也要计入分母。
        total++;
        // 仅公开状态为 SERVING 的成员计入分子。
        if (target.publicState == flat::PublicTargetState::SERVING) {
          serving++;
        }
      }
    }
  }
  // 必须严格超过四分之三，恰好达线或样本为空都不通过。
  return total * 3 < serving * 4;
}
}  // namespace

// 由扫描器按链构造，后台运行器持有实例直到启动协程返回。
ResyncCoordinator::ResyncCoordinator(EcWorkerOperatorImpl *impl,
                                     flat::ChainId chainId,
                                     flat::CrEcMappingId mappingId,
                                     flat::NodeId storageNodeId)
    // 借用发起扫描的服务实现以访问共享资源。
    : impl_(impl),
      // 后续用原链号索引内存快照和持久化记录。
      chainId_(chainId),
      // 保留本次扫描命中的映射供后续反查源链。
      mappingId_(mappingId),
      // 固定原目标归属，不能随恢复目标迁移而改变。
      storageNodeId_(storageNodeId),
      // 状态读取与服务写事务复用同一引擎和重试配置。
      utils_({.retryStrategy = impl_->createRetryStrategy()}, impl_->getKvEngine()),
      // 持有管理客户端以读取路由并发起链变更。
      mgmtdClient_(impl_->getMgmtdClient()),
      // 后续直接调用 Blob 专用接口，依赖注入的存储客户端支持该实现。
      storageClient_(
          std::dynamic_pointer_cast<storage::client::blob::StorageClientBlobImpl>(impl_->getStorageClient())) {}

// 供扫描回收和每步入口快速检查归属，完整的唯一性校验在准备上下文时进行。
bool ResyncCoordinator::ownsChain() const {
  // 只读当前客户端缓存，不在同步检查中发起刷新。
  auto ri = mgmtdClient_->getRoutingInfo();
  // 映射消失时请求退出，已经入池的步骤仍由运行循环等到结束。
  if (!ri->getCrEcMapping(mappingId_)) return false;
  // 用原链号重新查找成员，避免沿用上轮目标列表。
  auto chain = ri->getChain(chainId_);
  // 链已消失时通知调用者停止该实例。
  if (!chain) return false;
  // 按链中顺序寻找恢复编号段以外的原目标。
  for (const auto &target : chain->targets) {
    // 已挂入的备份目标不能决定哪个工作节点负责巡检。
    if (impl_->isEcTargetId(target.targetId)) {
      // 查询首个原目标当前所在的存储节点。
      auto info = ri->getTarget(target.targetId);
      // 目标缺失、未分配节点或已迁走都会使归属检查失败。
      return info && info->nodeId == storageNodeId_;
    }
  }
  // 只有恢复目标或链为空时也应退出。
  return false;
}

// 每次从共享进度复制一份工作副本，只执行当前阶段并交回调度动作。
CoTryTask<ResyncAction> ResyncCoordinator::handle() {
  // 在发起本步的外部操作前先淘汰已失去归属的实例。
  if (!ownsChain()) co_return ResyncAction::TERMINATE;
  // 阶段内的字段改动先留在协程局部，等待持久化后再发布。
  EcWorkerChainData data;
  // 读端以获取语义加载不可变快照，不持写锁跨越后面的异步调用。
  CO_RETURN_ON_ERROR(impl_->withConstData(chainId_, [&](const EcWorkerChainData &d) -> Result<Void> {
    // 连同剩余链列表一起复制，后续弹出元素不会修改读者持有的旧版本。
    data = d;
    // 完成同步读取回调后即可释放快照引用。
    return Void{};
  }));

  // 各阶段都用原链号归集进度，即使数据写入的是临时链。
  monitor::TagSet tag{{monitor::TagKey::kTag, std::to_string(chainId_)}};
  // 首次上报可能来自重启前的记录，本步若提交新阶段，persistData 会再次上报。
  ecResyncChainStatus.getRecoderWithTag(tag)->set(static_cast<int64_t>(data.state) + 1);

  // 创建和切换都会修改链成员，进入这两个阶段前先请求更新路由。
  bool needRefresh = (data.state == ChainResyncState::NEED_RESYNC) || (data.state == ChainResyncState::RECONSTRUCTED);
  // 统一解析原链、原目标及其所在节点供本步使用。
  auto ctxResult = co_await prepareContext(needRefresh);
  // 上下文不完整时保留原进度，由外层延时重试。
  CO_RETURN_AND_LOG_ON_ERROR(ctxResult);
  // 将快照所有权转入本步，阶段协程等待期间引用仍有效。
  auto ctx = std::move(ctxResult.value());
  // 准备期间路由可能变化，原目标已迁走时立即退出。
  if (ctx.targetInfo.nodeId != storageNodeId_) co_return ResyncAction::TERMINATE;

  // 再按本步快照检查映射，防止沿已撤销的关系查表。
  if (!ctx.routingInfo->getCrEcMapping(mappingId_)) {
    // 交由后台扫描按新映射重新分配协调器。
    co_return ResyncAction::TERMINATE;
  }

  // 正常状态也需持续巡检，不能只根据上轮状态认定链可用。
  if (data.state == ChainResyncState::NORMAL) {
    // 根据服务状态和恢复门槛决定等待还是登记故障。
    co_return co_await checkEcChainState(data, ctx);
  // 已登记故障但尚无可续用的临时链。
  } else if (data.state == ChainResyncState::NEED_RESYNC) {
    // 即使上一轮已禁用部分成员，也从禁用和中断编码重新开始。
    co_return co_await createRecoveryTarget(data, ctx);
  // 已有临时链时直接沿剩余源链列表续做。
  } else if (data.state == ChainResyncState::TARGET_CREATED) {
    // 每步至多完成一条源链，让其他协调器也能取得池内执行机会。
    co_return co_await reconstructRecoveryTarget(data, ctx);
  // 重建完成后仍需把备份目标接回原链。
  } else if (data.state == ChainResyncState::RECONSTRUCTED) {
    // 将换链结果和版本检查交给启用阶段。
    co_return co_await enableRecoveryTarget(data, ctx);
  // 未知状态不能按正常巡检覆盖已有恢复记录。
  } else {
    // 返回参数错误，运行循环按失败路径等待。
    co_return makeError(StatusCode::kInvalidArg, "Unknown chain resync state");
  }

  // 上述分支均已返回，当前控制流不会走到此等待动作。
  co_return ResyncAction::NEED_SLEEP;
}

// 为一个阶段解析路由依赖，缺项统一按路由未就绪返回。
CoTryTask<ResyncCoordinator::ResyncContext> ResyncCoordinator::prepareContext(bool refresh) {
  // 每步重新组装上下文，不跨轮缓存节点和目标状态。
  ResyncContext ctx{};

  // 仅调用方要求时才等待刷新，其余步骤使用已有缓存。
  if (refresh) {
    // 传入假值表示不强制全量获取，默认同步等待刷新操作。
    auto refreshRes = co_await mgmtdClient_->refreshRoutingInfo(false, "ec_resync_prepare");
    // 刷新失败时不使用旧视图继续创建或切换。
    CO_RETURN_AND_LOG_ON_ERROR(refreshRes);
  }
  // 保存一次读取的快照，以下查询共享同一版本。
  ctx.routingInfo = mgmtdClient_->getRoutingInfo();

  // 先查原链以取得成员列表和版本基准。
  auto ecChainRes = faultInjection(CheckPoint::GetChainInfo, ctx.routingInfo->getChain(chainId_));
  // 链可能在入口检查后消失，无法继续定位原目标。
  if (!ecChainRes) {
    auto msg = fmt::format("chain {} not in ec chain tables", chainId_);
    XLOGF(CRITICAL, msg);
    // 让外层等待后重新判断归属。
    co_return makeError(MgmtdClientCode::kRoutingInfoNotReady, std::move(msg));
  }
  // 保存完整成员列表，禁用阶段还会遍历其中的恢复目标。
  ctx.ecChainInfo = std::move(ecChainRes.value());

  // 零值仅作初值，实际是否找到原目标由计数决定。
  auto ecTargetId = flat::TargetId{0};
  // 单独计数才能区分唯一命中与多个编号均落在恢复段之外。
  size_t ecTargetCount = 0;
  // 检查全部成员，不能在首次命中时结束。
  for (auto &target : ctx.ecChainInfo.targets) {
    // 按当前配置的恢复目标编号区间区分原目标。
    if (impl_->isEcTargetId(target.targetId)) {
      // 暂存候选编号，待确认唯一后才向下查询。
      ecTargetId = target.targetId;
      // 每次命中都计数以暴露编号范围配置冲突。
      ecTargetCount++;
    }
  }
  // 缺少或存在多个原目标时都无法唯一定位故障盘。
  if (ecTargetCount != 1) {
    auto msg = fmt::format("chain {} has {} ec targets, expect exactly 1, check ec_resync target id range config",
                           chainId_,
                           ecTargetCount);
    XLOGF(CRITICAL, msg);
    // 拒绝按最后一次命中的编号继续操作。
    co_return makeError(MgmtdClientCode::kRoutingInfoNotReady, std::move(msg));
  }
  // 用唯一原目标编号取得节点归属及容量信息。
  auto targetInfo = faultInjection(CheckPoint::GetTargetInfo, ctx.routingInfo->getTarget(ecTargetId));
  // 目标不存在或没有节点编号时不能检查心跳和选盘。
  if (!targetInfo || !targetInfo->nodeId) {
    auto msg = fmt::format("Cannot find target {} in routing info", chainId_);
    XLOGF(CRITICAL, msg);
    // 此处只检查节点编号，后续故障盘统计另依赖磁盘下标存在。
    co_return makeError(MgmtdClientCode::kRoutingInfoNotReady, std::move(msg));
  }
  // 上下文保留唯一原目标的编号，后续归属复查实际读取的是 targetInfo.nodeId。
  ctx.ecTargetId = ecTargetId;
  // 复制目标详情，供归属复查和空间门槛计算使用。
  ctx.targetInfo = *targetInfo;

  // 按原目标归属查节点，避免用工作节点自身的心跳判断存储故障。
  auto nodeInfo = faultInjection(CheckPoint::GetNodeInfo, ctx.routingInfo->getNode(targetInfo->nodeId.value()));
  // 缺失节点记录时无法判定是否为整机失联。
  if (!nodeInfo) {
    auto msg = fmt::format("Cannot find node {} in routing info", targetInfo->nodeId.value());
    XLOGF(CRITICAL, msg);
    // 保持当前阶段，下一轮重新解析路由。
    co_return makeError(MgmtdClientCode::kRoutingInfoNotReady, std::move(msg));
  }
  // 节点状态与前面的链和目标来自同一快照。
  ctx.nodeInfo = *nodeInfo;
  // 把完整上下文交给本轮阶段函数。
  co_return ctx;
}

// 将本步副本转为可跨重启恢复的记录，提交成功后才替换进程内快照。
CoTryTask<Void> ResyncCoordinator::persistData(const EcWorkerChainData &data) {
  // 序列化对象只保存恢复所需字段，不包含本步路由和缓冲区。
  ResyncChainStatus status;
  // 下次启动据此选择巡检、创建、重建或换链阶段。
  status.state = data.state;
  // 以整条 CR 链为进度单位，页游标和批内下标不落库。
  status.reconstructRemainChains = data.reconstructRemainChains;
  // 记录接收分片的目标，换链时仍沿用这一编号。
  status.backupTargetId = data.backupTargetId;
  // 临时链号同时用于分片写入和换链前的摘除。
  status.backupChainId = data.backupChainId;
  // 保存实际落点，其他工作节点无需等待路由更新即可核算预留量。
  status.backupNodeId = data.backupNodeId;
  // 磁盘下标与节点号一起才能唯一指明备份盘。
  status.backupDiskIndex = data.backupDiskIndex;
  // 保存离线时长的计算基准，重启后继续沿用。
  status.lastServeTime = data.lastServeTime;
  // 保存换链后必须超过的原链版本。
  status.ecChainVersion = data.ecChainVersion;

  // 服务级写锁串行化本进程的事务和内存发布，初始化回填也持同一把锁。
  auto writerGuard = co_await impl_->writerMutex_.co_scoped_lock();
  // 写入不成功时不能把工作副本提前暴露给读者。
  CO_RETURN_AND_LOG_ON_ERROR(
      // 使用服务的事务重试策略，事务最终失败会在封装内触发致命日志。
      co_await impl_->withReadWriteTxn("Resync", chainId_, [&](kv::IReadWriteTransaction &txn) -> CoTryTask<Void> {
        // 状态和活动索引同事务更新，正常状态清索引，其余状态写索引。
        return EcWorkerOperatorImpl::persistTargetData(chainId_, txn, status);
      }));
  // 仍持写锁替换可变数据并发布新的只读副本，避免另一写者插入两次更新之间。
  impl_->withMutableData(chainId_, writerGuard, [&](EcWorkerChainData &mutableData) { mutableData = data; });
  // report the new state immediately, otherwise the metric lags one scan cycle behind
  // 用原链标签报告刚刚提交的新阶段。
  monitor::TagSet tag{{monitor::TagKey::kTag, std::to_string(chainId_)}};
  // 与步骤入口保持相同的枚举偏移，读者无需等待下一轮巡检。
  ecResyncChainStatus.getRecoderWithTag(tag)->set(static_cast<int64_t>(data.state) + 1);
  // 至此事务和本地发布均已结束，退出作用域释放写锁。
  co_return Void{};
}

// 巡检只在链失去服务且节点整体仍可用时尝试登记单链恢复。
CoTryTask<ResyncAction> ResyncCoordinator::checkEcChainState(EcWorkerChainData &data, const ResyncContext &ctx) {
  // 空链或没有可服务成员时保持离线判定。
  bool serving = false;
  // 检查全部类型的链成员，接替原目标的备份目标也可以提供服务。
  for (auto target : ctx.ecChainInfo.targets) {
    // 任一成员公开可服务即可阻止本轮重建。
    if (target.publicState == flat::PublicTargetState::SERVING) {
      // 记录链整体可用，即使原目标仍处于离线状态。
      serving = true;
      // 已找到服务成员，无需再判断其余成员。
      break;
    }
  }

  // 固定本轮时间，判定阈值和退出时的统计使用同一时刻。
  auto nowTime = UtcTime::now();
  // 离线时长按原链单独记录。
  monitor::TagSet tag{{monitor::TagKey::kTag, std::to_string(chainId_)}};
  // 退出时按本步副本计算，哪怕新基准尚未写回，本轮也会上报零。
  // 若基准仍为零，差值从 Unix 纪元算起，不能据此认定已达到自动恢复阈值。
  SCOPE_EXIT { ecResyncChainOfflineTime.getRecoderWithTag(tag)->set(Duration(nowTime - data.lastServeTime).count()); };
  // 用节点号和盘下标去重，同盘多条链只占一个故障盘名额。
  robin_hood::unordered_set<std::pair<flat::NodeId, int>> brokenDisks;
  // 整机心跳失败时跳过单链恢复，落到下方更新时间基准的路径。
  if (!serving && ctx.nodeInfo.status != flat::NodeStatus::HEARTBEAT_FAILED) {
    // 用同一映射内该节点原目标的服务比例过滤大面积失联。
    auto nodeServing = checkNodeServing(impl_, ctx.routingInfo, mappingId_, storageNodeId_);
    // 只有通过节点比例检查才会读取人工标记或占用故障盘名额。
    if (nodeServing) {
      // 从未记录过服务时间时不能自动超时，已有记录则要求严格超过离线阈值。
      bool offlineTooLong = data.lastServeTime != UtcTime{} &&
                            nowTime - data.lastServeTime > impl_->getConfig().ec_resync().resync_offline_time();
      // 默认没有人工授权，读标记失败也保持此值。
      bool manualResync = false;
      // 已达到自动恢复条件时无需再访问标签服务。
      if (!offlineTooLong) {
        // 查询管理命令为这条链写入的 ResyncMark 标签。
        auto getTagRes = co_await impl_->getMgmtdClient()->getUniversalTags(flat::resyncMarkTagKey(chainId_));
        // 仅在查询成功时解析，失败不会作为本步错误上抛。
        if (getTagRes.hasValue()) {
          // 遍历键值对寻找与当前版本同时匹配的标记。
          for (auto &[k, v] : *getTagRes) {
            // 用十进制链版本约束人工请求，旧版本的标记不能触发新一轮恢复。
            if (k == "ChainVer" && v == std::to_string(ctx.ecChainInfo.chainVersion)) {
              // 本轮允许跳过离线时间门槛，后续仍受故障盘数限制。
              manualResync = true;
              // 一个匹配项已经足够，无需检查其他标签。
              break;
            }
          }
        }
      }
      // 两种触发条件都不满足时保留旧时间，以便离线时长继续累积。
      if (!offlineTooLong && !manualResync) {
        XLOGF(CRITICAL, "ResyncCoordinator found offline chain {}", chainId_);
        // 若基准为零且每轮都走到这里，基准始终不会更新，单靠等待无法触发自动恢复。
        co_return ResyncAction::NEED_SLEEP;
      }

      // Only chains in a non-NORMAL state have an active index key, so scanning the small
      // active prefix is semantically equivalent to scanning the whole status prefix and
      // filtering out NORMAL chains.
      // 活动索引不按映射或节点分区，其他 EC 组的故障盘也可能占用名额。
      auto activeChains = co_await utils_.listActiveResync();
      // 无法取得活动列表时不估算名额，保留原阶段。
      CO_RETURN_AND_LOG_ON_ERROR(activeChains);
      // 先给本轮候选故障盘计一个名额。
      int resyncing = 1;
      // 用原目标所在盘初始化集合，这里直接解引用其磁盘下标。
      brokenDisks.insert(std::make_pair(*ctx.targetInfo.nodeId, *ctx.targetInfo.diskIndex));
      // 对每条活动链查原盘，备份盘预留另在选盘阶段计算。
      for (const auto activeChainId : activeChains.value()) {
        // 活动索引和路由读取并非一个事务，链可能已从快照中消失。
        auto chainInfoRes = ctx.routingInfo->getChain(activeChainId);
        // 只统计当前快照可以解析的链。
        if (chainInfoRes) {
          // 成员列表里可能同时存在原目标和接替它的备份目标。
          for (const auto &target : chainInfoRes->targets) {
            // 仅原目标所在的故障盘计入并发限制。
            if (impl_->isEcTargetId(target.targetId)) {
              // 通过目标详情把链成员还原为物理位置。
              auto targetInfoRes = ctx.routingInfo->getTarget(target.targetId);
              // 缺少目标、节点或盘下标时跳过该成员。
              if (targetInfoRes && targetInfoRes->nodeId && targetInfoRes->diskIndex) {
                // 不同节点上相同的盘下标属于不同故障盘。
                auto diskId = std::make_pair(*targetInfoRes->nodeId, *targetInfoRes->diskIndex);
                // 同盘上的其他活动链和候选链共享一个名额。
                if (!brokenDisks.contains(diskId)) {
                  // 只有首次见到的物理盘才增加占用数。
                  resyncing++;
                  // 保存已计数的位置供后续成员去重。
                  brokenDisks.insert(diskId);
                }
              }
            }
          }
        }
      }

      // 计入本盘后可恰好达到上限，扫描和登记分属不同事务，同进程的协调器也可能同时通过。
      if (resyncing <= impl_->getConfig().ec_resync().max_resync_disks()) {
        // 先登记需要恢复，下一步才会禁用原链成员。
        data.state = ChainResyncState::NEED_RESYNC;
        // 提交后其他工作节点可从活动索引看到该链。
        CO_RETURN_ON_ERROR(co_await persistData(data));
        // 无需再等一次巡检间隔，直接调度创建阶段。
        co_return ResyncAction::CONTINUE;
      // 超额时不写活动索引，也不重置离线计时。
      } else {
        XLOGF(CRITICAL, "ResyncCoordinator found offline chain {}", chainId_);
        // 等其他故障盘完成恢复后重新核算。
        co_return ResyncAction::NEED_SLEEP;
      }
    }
  }
  // 心跳失败或服务比例不足时也走这条路径，因此持久化时间不一定是链最后可服务的时刻。
  auto lastServeTime = data.lastServeTime;
  // 更新本步副本中的时间，未持久化时下轮仍从旧快照读取。
  data.lastServeTime = nowTime;
  // 同时采样原链版本，供换链后的版本检查使用。
  data.ecChainVersion = ctx.ecChainInfo.chainVersion;
  // 仅超过健康记录间隔才发布这两个字段，减少正常巡检的事务次数。
  if (nowTime - lastServeTime > impl_->getConfig().ec_resync().resync_health_record_time()) {
    // 写回正常状态也会清除可能残留的活动索引。
    CO_RETURN_ON_ERROR(co_await persistData(data));
  }
  // 本轮无需创建目标，等待下一次健康检查。
  co_return ResyncAction::NEED_SLEEP;
}

// 从禁用原成员开始建立临时链，只有最后保存成功才进入重建阶段。
CoTryTask<ResyncAction> ResyncCoordinator::createRecoveryTarget(EcWorkerChainData &data, const ResyncContext &ctx) {
  XLOGF(CRITICAL, "STATE NEED_RESYNC {}", chainId_);
  // 逐个禁用原链全部成员，包括曾加入的备份目标。
  for (auto &target : ctx.ecChainInfo.targets) {
    // 每次发出禁用请求前都允许停服打断。
    if (cancel_.isCancellationRequested()) {
      // 保持待恢复状态，交回外层检查取消，已禁用的成员不会在这里恢复。
      co_return ResyncAction::CONTINUE;
    }
    // 客户端须看到目标本地离线，且禁用时间戳与持久化值一致并且不早于本次请求。
    auto disableRsp = faultInjection(CheckPoint::DisableEcTarget,
                                     co_await mgmtdClient_->disableTarget(impl_->getUserInfo(), target.targetId));
    XLOGF(CRITICAL, "disableEcTarget {}", target.targetId);
    // 任一成员禁用失败就停止推进，下次从成员列表开头重试。
    CO_RETURN_AND_LOG_ON_ERROR(disableRsp);
  }

  // 反查同一分片组的所有 CR 链，它们可能仍有未完成的编码。
  auto crChainIds = getCrChainIds(ctx.routingInfo, chainId_, mappingId_);
  // 每条链单次最多扫描一千零二十四个块编号。
  constexpr int kMaxInterrupt = 1024;
  // 每个操作保存自己的链号、扫描范围及返回的续扫位置。
  std::vector<storage::client::blob::InterruptEncodeOp> ops;
  // 给每条源链准备首次全范围扫描。
  for (auto crChainId : crChainIds) {
    // 客户端扫描 GC 块，用旧 gcEtag 作写入条件，将尚未启动回收的记录置为 started 并更换标签。
    auto op = storageClient_->createInterruptEncodeOp(crChainId,
                                                      storage::client::blob::blobIdRange().first,
                                                      storage::client::blob::blobIdRange().second,
                                                      kMaxInterrupt);
    // 将各链操作集中到同一批，等待批次返回后再读取结果。
    ops.push_back(std::move(op));
  }
  // 只要还有链返回后续范围就继续提交下一批。
  while (!ops.empty()) {
    // 在两批之间响应取消，避免新开一组事务。
    if (cancel_.isCancellationRequested()) {
      // 未持久化分页游标，重启后会从完整范围重新扫描。
      co_return ResyncAction::CONTINUE;
    }
    // multi-op batch transactions deadlock when cancelled mid-flight: the IO collector in
    // StorageClientTxn aborts on cancellation while the transaction coroutines still wait on
    // their batons, and collectAllRange then never finishes. shield these calls from the stop
    // token; the cancellation checks between batches keep stop responsive.
    // 使用空令牌等待整批中断事务收尾，避免收集协程先于等待结果的事务退出。
    auto interruptRsp = faultInjection(CheckPoint::InterruptEncode,
                                       co_await folly::coro::co_withCancellation(
                                           folly::CancellationToken{},
                                           storageClient_->batchInterruptEncode(ops, impl_->getStorageUserInfo())));
    // 批次级错误使本轮无法确认所有源链的中断结果。
    if (interruptRsp.hasError()) {
      XLOGF(CRITICAL, "batchInterrupt failed {}", interruptRsp.error());
      // 交给外层延时重试，不进入磁盘选择。
      CO_RETURN_ERROR(interruptRsp);
    }
    // batchInterruptEncode 等待事务结束后返回 Void，各链的条件写错误要从操作对象读取。
    for (auto &op : ops) {
      // 任一链失败都不能用其分页结果继续扫描。
      if (op.failure()) {
        XLOGF(CRITICAL, "batchInterrupt failed status {}", op.status());
        // 传回具体操作的状态，其他已完成的更新保留。
        co_return makeError(op.status());
      }
    }
    // 新列表只收集仍有 GC 块要扫描的链。
    std::vector<storage::client::blob::InterruptEncodeOp> newOps;
    // 从各链独立的结果构造下一轮，避免已结束的链重复扫描。
    for (auto &op : ops) {
      // 没有后续范围表示本链的中断扫描已结束。
      if (op.result->nextRange) {
        // 沿用原链号和客户端返回的新边界，每页仍受相同条数限制。
        auto newOp = storageClient_->createInterruptEncodeOp(op.chainId(),
                                                             op.result->nextRange->begin,
                                                             op.result->nextRange->end,
                                                             kMaxInterrupt);
        // 将续扫操作移入下一批，保留本批结果直到遍历完毕。
        newOps.push_back(std::move(newOp));
      }
    }
    // 换入剩余操作，集合为空即表示所有源链均已扫完。
    std::swap(ops, newOps);
  }

  // serialize disk selection and recovery target creation in this process, so that a concurrent
  // selection always sees the previous one as a TARGET_CREATED status in the shared kv.
  // 持选盘锁跨过建目标和建链请求，persistData 再取写锁提交预留，其他进程仍可能同时选中同一块盘。
  auto selectGuard = co_await impl_->resyncDiskSelectMutex_.co_scoped_lock();

  // each in-flight resync (TARGET_CREATED: recovery target created but its data not landed yet)
  // reserves space on its selected disk. the statuses are in the shared kv, so reservations made
  // by other ec_workers are also visible here.
  // 按备份节点和磁盘下标汇总尚在重建的任务预留字节数。
  std::map<std::pair<flat::NodeId, uint32_t>, uint64_t> reservedSpace;
  // 每条在建链按当前配置扣减固定容量，不按已写分片动态调整。
  auto reservationSize = impl_->getConfig().ec_resync().resync_disk_reservation_size();
  // 取得选盘锁后重读活动索引，以纳入前一位持锁者刚提交的预留。
  auto activeChains = co_await utils_.listActiveResync();
  // 扫描失败时退出并释放选盘锁，不按零预留冒险选盘。
  CO_RETURN_AND_LOG_ON_ERROR(activeChains);
  // 逐条读取活动状态，索引键自身不包含备份位置。
  for (auto activeChainId : activeChains.value()) {
    // 每次单独读状态，结果可能较先前的索引扫描更新。
    auto statusResult = co_await utils_.getResync(activeChainId);
    // 读取错误会终止本轮，区别于记录已经消失。
    CO_RETURN_AND_LOG_ON_ERROR(statusResult);
    // 只按 TARGET_CREATED 扣预留，即使最后一条 CR 链已移出列表也要等下一步改状态。
    if (!statusResult->has_value() || statusResult->value().state != ChainResyncState::TARGET_CREATED) {
      // 跳过已消失、尚未选盘或已完成重建的记录。
      continue;
    }
    // 在本次查询结果存活期间借用其中的状态。
    const auto &status = statusResult->value();
    // 非零节点号表示记录直接保存了备份盘位置。
    if (status.backupNodeId != 0) {
      // 同盘有多个在建目标时预留容量相加。
      reservedSpace[{status.backupNodeId, status.backupDiskIndex}] += reservationSize;
    // 旧记录没有节点号，不能把默认下标零当作实际盘号。
    } else {
      // status written by an old version: fall back to routing info, which may not contain
      // a backup target created after this ctx snapshot was taken.
      // 从本步路由尝试补出旧记录的备份位置。
      auto backupTarget = ctx.routingInfo->getTarget(status.backupTargetId);
      // 快照中位置不完整时这条预留不会计入统计。
      if (backupTarget && backupTarget->nodeId && backupTarget->diskIndex) {
        // 使用路由给出的节点和盘下标与新格式记录合并计数。
        reservedSpace[{*backupTarget->nodeId, *backupTarget->diskIndex}] += reservationSize;
      }
    }
  }

  // pick the eligible backup disk with the most available space instead of the first fit.
  // 复制本轮候选盘配置，后续选出的下标始终对应这份列表。
  auto backupDisks = impl_->getBackupDisks();
  // 默认没有合格磁盘，所有候选都被跳过时统一返回空间不足。
  Result<uint32_t> selectedDiskResult =
      makeError(StorageClientCode::kNoSpace, fmt::format("all disk has low space for resync {}", chainId_));
  // 记录扣除预留后的最大可用字节数，供后续候选比较。
  uint64_t selectedAvailable = 0;
  // 同一节点的各盘共用一次空间查询结果，失败也在本轮缓存。
  std::map<flat::NodeId, Result<storage::SpaceInfoRsp>> spaceInfoCache;
  // 目标健康信息同样按节点缓存，避免每块磁盘都发起查询。
  std::map<flat::NodeId, Result<storage::QueryTargetsRsp>> targetInfoCache;
  // 按配置顺序遍历所有候选，容量相同时保留较早选中的盘。
  for (uint32_t curDisk = 0; curDisk < backupDisks.size(); ++curDisk) {
    // 候选项给出节点号和节点内盘号，后者与配置列表下标不同。
    auto disk = backupDisks[curDisk];
    // 排除原目标所在的整台存储节点。
    if (disk.node_id() == ctx.targetInfo.nodeId.value()) {
      // 即使该节点的其他磁盘健康也不参与本次恢复。
      continue;
    }
    // 先检查本轮是否已有该节点的目标清单。
    auto targets = targetInfoCache.find(disk.node_id());
    // 仅首次遇到节点时访问存储端。
    if (targets == targetInfoCache.end()) {
      // 用空请求获取节点上的目标，供同盘错误筛查。
      targets =
          targetInfoCache.emplace(disk.node_id(), co_await storageClient_->queryTargets(disk.node_id(), {})).first;
    }
    // 查询失败或盘上任一目标报磁盘错误时放弃该盘。
    if (targets->second.hasError() ||
        std::any_of(targets->second->targets.begin(), targets->second->targets.end(), [&](const auto &target) {
          // 只用当前盘的报错作判断，不连带排除同节点其他磁盘。
          return target.diskIndex == disk.disk_index() && target.diskError;
        })) {
      // 不为已排除的候选继续请求容量。
      continue;
    }
    // 检查同一节点是否已返回各盘空间。
    auto it = spaceInfoCache.find(disk.node_id());
    // 只有通过目标健康筛查的节点才需要首次空间查询。
    if (it == spaceInfoCache.end()) {
      // 存储端按节点返回整组磁盘容量，保留结果供后续候选复用。
      it = spaceInfoCache.emplace(disk.node_id(), co_await storageClient_->querySpaceInfo(disk.node_id())).first;
    }
    // 借用缓存结果以检查盘号是否落在返回数组内。
    auto &spaceRes = it->second;
    // 查询失败或没有对应盘位时不参与容量比较。
    if (spaceRes.hasValue() && disk.disk_index() < spaceRes->spaceInfos.size()) {
      // 从节点报告的空闲字节数开始核算。
      auto freeSpace = spaceRes->spaceInfos[disk.disk_index()].free;
      // 按实际节点和盘号查找在建目标占用的预留。
      auto reservedIt = reservedSpace.find({disk.node_id(), disk.disk_index()});
      // 没有在建目标的盘无需额外扣减。
      uint64_t reserved = reservedIt != reservedSpace.end() ? reservedIt->second : 0;
      // 预留达到或超过空闲量时按零处理，避免无符号减法下溢。
      auto available = freeSpace > reserved ? freeSpace - reserved : 0;
      // 净空闲量必须严格超过原目标已用量的两倍，并优于当前最佳候选。
      if (available > ctx.targetInfo.usedSize * 2 && available > selectedAvailable) {
        // 保存配置列表下标，创建请求再从中取实际盘号。
        selectedDiskResult = curDisk;
        // 同步更新最佳容量，供下一块候选盘比较。
        selectedAvailable = available;
      }
    }
  }
  // 在发出创建请求前允许把选盘结果替换成错误。
  selectedDiskResult = faultInjection(CheckPoint::SelectRecoveryDisk, selectedDiskResult);
  // 没有合格盘或选盘结果被注入失败时保持待恢复阶段。
  if (selectedDiskResult.hasError()) {
    XLOGF(CRITICAL, "{}", selectedDiskResult.error());
    // 返回错误并释放选盘锁，下一轮重新查询容量。
    co_return makeError(std::move(selectedDiskResult.error()));
  }
  // 此下标只对本轮复制的备份盘列表有效。
  auto selectedDisk = *selectedDiskResult;
  XLOGF(CRITICAL,
        "selectRecoveryDisk node {} disk {} available {} for resync {}",
        backupDisks[selectedDisk].node_id(),
        backupDisks[selectedDisk].disk_index(),
        selectedAvailable,
        chainId_);

  // 重新进入创建阶段会重新抽取目标编号，不复用失败尝试的局部值。
  auto backupTargetId = randomBackupTargetId(impl_->getResyncTargetIdRange());
  // 临时链与原链分开编号，使重建写入先落到备份目标。
  auto backupChainId = randomBackupChainId(impl_->getResyncChainIdRange());

  // 先在选中节点创建实际存储目标，再让管理端建立链关系。
  storage::CreateTargetReq req;
  // 使用存储专用的工作节点身份发起目标操作。
  req.userInfo = impl_->getStorageUserInfo();
  // 目标编号随后还要用于管理端链成员和恢复记录。
  req.targetId = backupTargetId;
  // 拒绝把随机编号碰撞的已有目标当成本次新目标。
  req.allowExistingTarget = false;
  // 创建时先绑定临时链，换链阶段才改为原链号。
  req.chainId = backupChainId;
  // 请求使用节点内部的盘号，不能传候选列表下标。
  req.diskIndex = backupDisks[selectedDisk].disk_index();
  // 等待选中节点返回创建结果，此时仍持有进程内选盘锁。
  auto createTargetRsp =
      faultInjection(CheckPoint::CreateRecoveryTarget,
                     co_await storageClient_->createTarget(backupDisks[selectedDisk].node_id(), req));
  // 未收到成功应答就不登记临时链或预留，存储端可能已创建目标，本步不会删除它。
  CO_RETURN_AND_LOG_ON_ERROR(createTargetRsp);

  // 构造与刚创建的存储目标相匹配的管理端配置。
  flat::ChainSetting chainSetting;
  // 临时链编号必须与存储端创建请求一致。
  chainSetting.chainId = backupChainId;
  // 临时链只指定本次新建的一个目标。
  flat::ChainTargetSetting chainTargetSetting;
  // 按目标号把存储端实体与链成员关联。
  chainTargetSetting.targetId = backupTargetId;
  // 单成员链将重建写入引向这块备份盘。
  chainSetting.targets = std::vector<flat::ChainTargetSetting>(1, chainTargetSetting);
  // 批量设链接口本次只提交一条临时链。
  std::vector<flat::ChainSetting> chainSettings(1, chainSetting);
  // 用管理身份向管理端登记临时链，等待设链结果后再推进状态。
  auto setChainsRsp = faultInjection(CheckPoint::CreateRecoveryChain,
                                     co_await mgmtdClient_->setChains(impl_->getUserInfo(), chainSettings));
  // 此处失败不会撤销已创建的存储目标，下一轮仍从待恢复阶段开始。
  CO_RETURN_AND_LOG_ON_ERROR(setChainsRsp);

  // 两端均已应答，此处没有等待临时链出现在客户端路由中。
  // 下一步按临时链号发起重建，若写入失败还要检查缓存中的备份目标状态。
  data.state = ChainResyncState::TARGET_CREATED;
  // 从完整源链组开始，重新选盘后也须重做此前已完成的链。
  data.reconstructRemainChains = crChainIds;
  // 保存后续健康检查及换链所用的备份目标编号。
  data.backupTargetId = backupTargetId;
  // 保存重建写入的目的链，避免重启后重新抽取编号。
  data.backupChainId = backupChainId;
  // 直接记录落点节点，预留核算不必等待目标出现在路由里。
  data.backupNodeId = backupDisks[selectedDisk].node_id();
  // 记录实际盘号以区分同节点上的多个备份盘。
  data.backupDiskIndex = backupDisks[selectedDisk].disk_index();

  // 在释放选盘锁之前提交新状态，使下一位本地选盘者能读到预留。
  CO_RETURN_ON_ERROR(co_await persistData(data));
  // 交还执行机会后即可开始第一条源链的重建。
  co_return ResyncAction::CONTINUE;
}

// 换链前向存储节点核实备份目标或同盘目标是否已报告磁盘故障。
CoTryTask<bool> ResyncCoordinator::recoveryDiskFailed(const EcWorkerChainData &data) {
  // 优先使用创建时记录的节点，避免依赖路由补全位置。
  auto nodeId = data.backupNodeId;
  // 旧记录以零表示没有保存节点号。
  if (nodeId == 0) {
    // 旧格式只能通过备份目标反查其所在节点。
    auto target = mgmtdClient_->getRoutingInfo()->getTarget(data.backupTargetId);
    // 位置不可解时返回未发现故障，不能据此证明磁盘健康。
    if (!target || !target->nodeId) co_return false;
    // 只补出本次查询的节点号，不把旧记录中的默认盘号当作有效位置。
    nodeId = *target->nodeId;
  }
  // 获取整台节点的目标状态，以便检查其他目标报告的同盘错误。
  auto targets = co_await storageClient_->queryTargets(nodeId, {});
  // 查询失败上抛给换链步骤，不能当作无故障继续切换。
  CO_RETURN_ON_ERROR(targets);
  // 检查每个返回目标与备份目标的关系。
  for (const auto &target : targets->targets) {
    // 只有报错目标是备份目标本身，或能从已保存的位置确认二者同盘，才采信这条磁盘错误。
    if (target.diskError && (target.targetId == data.backupTargetId ||
                             (data.backupNodeId != 0 && target.diskIndex == data.backupDiskIndex))) {
      // 一条匹配的报错就足以要求重新选盘。
      co_return true;
    }
  }
  // 没有匹配的磁盘错误时允许调用方继续换链。
  co_return false;
}

// 逐条恢复 CR 链记录的缺失分片，本步按持久化列表工作，批后另查最新目标状态。
CoTryTask<ResyncAction> ResyncCoordinator::reconstructRecoveryTarget(EcWorkerChainData &data,
                                                                     const ResyncContext &ctx) {
  XLOGF(CRITICAL, "STATE TARGET_CREATED {}", chainId_);
  // 用原 EC 链归集进度，源链随每步处理而变化。
  monitor::TagSet tag{{monitor::TagKey::kTag, std::to_string(chainId_)}};
  // 最后一条源链已在上一步移除，本步单独提交重建完成状态。
  if (data.reconstructRemainChains.empty()) {
    XLOGF(INFO, "reconstructRecoveryTarget {}: reconstruct finish", chainId_.toUnderType());
    // 清零源链计数，避免保留上次开始时的一条在途链。
    ecResyncRemainingChainsCount.getRecoderWithTag(tag)->set(0);
    // 当前已无待处理的 Blob，清除上次枚举的进度值。
    ecResyncRemainingChunksCount.getRecoderWithTag(tag)->set(0);
    // 原链成员在创建阶段已被禁用，此处只登记重建完成，尚未把新目标加入原链。
    data.state = ChainResyncState::RECONSTRUCTED;
    // 持久化后选盘逻辑不再为这条链扣除在建预留。
    CO_RETURN_ON_ERROR(co_await persistData(data));
    // 下一步刷新路由并尝试迁回目标。
    co_return ResyncAction::CONTINUE;
  // 列表非空时只处理末尾一条，未完成前保持列表原样。
  } else {
    XLOGF(INFO, "reconstructRecoveryTarget {}: start reconstruct", chainId_.toUnderType());
    // 取出源链号但暂不弹出，失败后可从这条链的首轮范围重扫。
    auto reconstructChainId = data.reconstructRemainChains.back();
    // 统计尚未完成的整链数量，包括本轮选中的链。
    ecResyncRemainingChainsCount.getRecoderWithTag(tag)->set(data.reconstructRemainChains.size());
    // 以 Blob 编号范围枚举，客户端会转换为元数据块范围。
    auto blobIdRange = storage::client::blob::blobIdRange();
    // 每次并发重建的 Blob 上限也决定缓冲区切片数，配置需为正。
    auto batchSize = impl_->getConfig().ec_resync().reconstruct_batch_size();
    // 枚举页容量向下对齐到重建批量的整数倍，最小保留一批。
    auto listBatchSize =
        std::max(batchSize, impl_->getConfig().ec_resync().reconstruct_list_batch_size() / batchSize * batchSize);
    // 首次扫描从完整编号范围开始，页大小限制单次处理量。
    auto chunkIdRange = storage::ChunkIdRange{blobIdRange.first, blobIdRange.second, listBatchSize};
    // 计数只在本次源链扫描期间有效，不作为恢复游标。
    uint64_t remainChunkNum = 0;
    // 第一遍只统计进度基数，逐页读取但不保留整链元数据。
    while (true) {
      // 每次枚举前响应停止请求，避免继续扫描大链。
      if (cancel_.isCancellationRequested()) {
        // 交回外层结束循环，持久化列表仍含当前链。
        co_return ResyncAction::CONTINUE;
      }
      XLOGF(INFO, "reconstructRecoveryTarget {}: progress listECBlobs", chainId_.toUnderType());
      // 为当前源链和剩余编号区间创建一次元数据枚举操作。
      auto listOp = storageClient_->createListECBlobs(reconstructChainId,
                                                      chunkIdRange.begin,
                                                      chunkIdRange.end,
                                                      chunkIdRange.maxNumChunkIdsToProcess);
      // 单元素视图借用本地操作，异步返回后仍从该对象取结果。
      std::span<storage::client::blob::ListECBlobs> listReq(&listOp, 1);
      // 按存储身份等待枚举完成，这遍统计不经过枚举故障注入点。
      auto listRes = co_await storageClient_->listECBlobs(listReq, impl_->getStorageUserInfo());
      XLOGF(INFO, "reconstructRecoveryTarget {}: progress listECBlobs return", chainId_.toUnderType());
      // 批接口报错时当前计数不完整，不能进入重建。
      if (listRes.hasError()) {
        XLOGF(CRITICAL,
              "ListECBlobs failed when resync(list) {}, chain {}, range {}",
              listRes.error(),
              reconstructChainId,
              chunkIdRange);
        // 保留源链进度并把批次错误传给运行循环。
        CO_RETURN_ERROR(listRes);
      // 即使批接口成功，单项列举或元数据解析仍可能失败。
      } else if (listOp.result.hasError()) {
        XLOGF(CRITICAL,
              "ListECBlobs result no value when resync(list) {}, chain {}, range {}",
              listOp.result.error(),
              reconstructChainId,
              chunkIdRange);
        // 传回单项错误，避免把失败页当作空页。
        CO_RETURN_ERROR(listOp.result);
      } else {
        // 取出本页 Blob 列表及下一页范围，后续只保留计数和范围。
        auto result = listOp.result.value();
        // 这里按元数据条数计数，原链是否在该 Blob 的分片列表中要到 reconstructImpl 才检查。
        remainChunkNum += result.blobs.size();
        // 每页上报一次累计值，第一遍结束后才得到本次统计总量。
        ecResyncRemainingChunksCount.getRecoderWithTag(tag)->set(remainChunkNum);
        // 没有后续范围才表示本次计数扫描结束。
        if (!result.nextRange) {
          // 退出计数循环，重新从头枚举实际要恢复的条目。
          break;
        }
        // 客户端用页末块对应的 Blob 编号收窄下一页的范围上界。
        chunkIdRange = *result.nextRange;
      }
    }
    XLOGF(INFO, "reconstructRecoveryTarget {}: progress finished", chainId_.toUnderType());

    // 两遍枚举不共享快照，第二遍从头取元数据，结束条件看 nextRange 而非首遍计数。
    chunkIdRange = storage::ChunkIdRange{blobIdRange.first, blobIdRange.second, listBatchSize};
    // 此次每页要等全部重建批次处理完毕才推进游标。
    while (true) {
      // 新页开始前检查取消，已完成批次无需在这里回滚。
      if (cancel_.isCancellationRequested()) {
        // 当前源链尚未整体提交，下次恢复仍会从头枚举。
        co_return ResyncAction::CONTINUE;
      }
      XLOGF(INFO, "reconstructRecoveryTarget {}: resync listECBlobs", chainId_.toUnderType());
      // 重新按源链和当前范围获取用于构造重建请求的 Blob 元数据。
      auto listOp = storageClient_->createListECBlobs(reconstructChainId,
                                                      chunkIdRange.begin,
                                                      chunkIdRange.end,
                                                      chunkIdRange.maxNumChunkIdsToProcess);
      // 借用单个操作对象，批量接口把本页结果写回其中。
      std::span<storage::client::blob::ListECBlobs> listReq(&listOp, 1);
      // 在实际重建的枚举返回后允许模拟超时，验证整链重试路径。
      auto listRes = faultInjection(CheckPoint::ListECBlobs,
                                    co_await storageClient_->listECBlobs(listReq, impl_->getStorageUserInfo()));
      XLOGF(INFO, "reconstructRecoveryTarget {}: resync listECBlobs return", chainId_.toUnderType());
      // 调用级失败时本页不会分配重建缓冲区。
      if (listRes.hasError()) {
        XLOGF(CRITICAL,
              "ListECBlobs failed when resync {}, chain {}, range {}",
              listRes.error(),
              reconstructChainId,
              chunkIdRange);
        // 上报批次错误，已写到临时链的旧页分片仍然保留。
        CO_RETURN_ERROR(listRes);
      // 单项失败时无法可靠确定本页条目及续扫边界。
      } else if (listOp.result.hasError()) {
        XLOGF(CRITICAL,
              "ListECBlobs result no value when resync {}, chain {}, range {}",
              listOp.result.error(),
              reconstructChainId,
              chunkIdRange);
        // 交回原始枚举错误，不跳过失败页。
        CO_RETURN_ERROR(listOp.result);
      } else {
        XLOGF(INFO, "reconstructRecoveryTarget {}: resync reconstruct", chainId_.toUnderType());
        // 本页条目在所有批次完成前保持有效。
        auto result = listOp.result.value();
        // 从共享池等待一块可容纳整批的注册内存，同页各批顺序复用。
        auto rdmabuf = co_await impl_->getReconstructRdmabufPool()->allocate();
        // 将注册内存包装成客户端缓冲区，批内请求都借用此对象。
        auto readBuffer = storage::client::IOBuffer{rdmabuf};
        // 每个切片至少需要分片长度乘以总片数的字节空间，否则 reconstructImpl 返回参数错误。
        auto singleBufferSize = impl_->getConfig().ec_resync().reconstruct_buffer_size();
        // 按固定批量遍历本页，上一批返回后才可复用相同的缓冲区切片。
        for (size_t startIdx = 0; startIdx < result.blobs.size(); startIdx += batchSize) {
          // 开始计费前先检查停止请求，若随后因限速挂起，醒来还会再检查一次。
          if (cancel_.isCancellationRequested()) {
            // 退出本页作用域释放缓冲区，不更新整链进度。
            co_return ResyncAction::CONTINUE;
          }
          // 末批可能不足配置条数，右边界取本页长度与批尾的较小值。
          size_t endIdx = std::min(startIdx + batchSize, result.blobs.size());
          // 每批重读工作节点共享的每秒字节限额，允许热更新。
          auto bytesPerSec = impl_->getConfig().ec_resync().reconstruct_bytes_per_sec();
          // 零表示不限速，跳过计费和等待。
          if (bytesPerSec != 0) {
            // 每批独立汇总本次需要预订的字节数。
            uint64_t batchBytes = 0;
            // 只统计当前批次内的条目，不能重复计入整页。
            for (auto i = startIdx; i < endIdx; i++) {
              // 按 Blob 逻辑长度计费，不按写出的单个分片大小计费。
              batchBytes += result.blobs[i].blobMeta.length;
            }
            // 向所有协调器共用的令牌桶一次预订整批，突发容忍时间以秒配置。
            auto wait =
                impl_->getReconstructLimiter().reserve(batchBytes,
                                                       bytesPerSec,
                                                       impl_->getConfig().ec_resync().reconstruct_burst_seconds());
            // 预订已生效，返回正时长才需要等待且无需再次扣费。
            if (wait > Duration::zero()) {
              // 记录限速器计算出的等待时长。
              ecResyncReconstructThrottleWait.addSample(wait);
              // 仅把发生等待的这一批计入限速字节数。
              ecResyncReconstructThrottledBytes.addSample(batchBytes);
              // 允许停止请求提前唤醒限速等待。
              co_await folly::coro::sleepReturnEarlyOnCancel(wait);
              // 区分正常到期和被取消唤醒，后者不能再提交重建事务。
              if (cancel_.isCancellationRequested()) {
                // 本批尚未发出，退出时不退还已预订的额度，也不推进整链进度。
                co_return ResyncAction::CONTINUE;
              }
            }
          }
          // 每批独立保存操作及其完成状态，等待返回后再逐个检查。
          std::vector<storage::client::blob::ReconstructIO> reconstructOps;
          // 为批内每个 Blob 构造一项缺失分片恢复请求。
          for (auto i = startIdx; i < endIdx; i++) {
            // 借用本页的编号和元数据，客户端据此确定编码布局。
            const auto &blob = result.blobs[i];
            // 将操作保留到整批完成，避免异步执行期间丢失结果对象。
            reconstructOps.push_back(
                // 源 CR 链用于复查元数据，原 EC 链定位缺片，临时链接收恢复写入。
                storageClient_->createReconstructIO(reconstructChainId,
                                                    blob.blobId,
                                                    blob.blobMeta,
                                                    chainId_,
                                                    data.backupChainId,
                                                    // 按批内相对下标分配不重叠的缓冲区，下一批从零偏移复用。
                                                    readBuffer.data() + (i - startIdx) * singleBufferSize,
                                                    singleBufferSize,
                                                    &readBuffer));
            // 此处记录的是准备发起的重建事件，不能据此判定写入成功。
            impl_->appendTraceLog(EcWorkerEventTrace{
                // 标记发起恢复的工作节点，区别于实际接收写入的存储节点。
                .nodeId = impl_->getNodeId(),
                // 将该操作归入分片重建事件。
                .eventType = EventType::Reconstruct,
                // 事件按枚举元数据的源链定位。
                .chainId = reconstructChainId,
                // 同一源链上的具体恢复对象由 Blob 编号区分。
                .blobId = blob.blobId,
            });
          }
          // shield from the stop token, see the comment on batchInterruptEncode.
          // 屏蔽批内取消直到客户端完成读片和恢复写入，重试遇到已有分片会核验标签、校验和及长度。
          auto res = faultInjection(CheckPoint::ReconstructRecoveryTarget,
                                    co_await folly::coro::co_withCancellation(
                                        folly::CancellationToken{},
                                        storageClient_->batchReconstruct(reconstructOps, impl_->getStorageUserInfo())));
          XLOGF(INFO, "reconstructRecoveryTarget {}: resync reconstruct return", chainId_.toUnderType());

          // 批次等待期间路由可能变化，重新读取客户端当前缓存来决定失败后去向。
          auto newRoutingInfo = mgmtdClient_->getRoutingInfo();
          // 查询的是本次写入的备份目标，未强制刷新路由，缓存中也可能还没有新目标。
          auto newTargetInfo = newRoutingInfo->getTarget(data.backupTargetId);
          // 只有批次或单项报错才使用这个判断，整批成功时即使查不到目标也继续推进。
          bool targetNotAvailable = !newTargetInfo || newTargetInfo->publicState != flat::PublicTargetState::SERVING;
          // 优先处理整批返回的错误，再考虑单个操作状态。
          if (res.hasError()) {
            XLOGF(ERR, "Reconstruct failed res {}", res.error());
            // 只有重建出错且备份不可用时才退回创建阶段。
            if (targetNotAvailable) {
              // 放弃沿当前列表续写，重新创建时会装入完整源链组。
              data.state = ChainResyncState::NEED_RESYNC;
              // 先保存回退决定，避免重启后仍向不可用目标重建。
              CO_RETURN_ON_ERROR(co_await persistData(data));
            }
            // 即使已回退也返回本次错误，由外层延时后再调度。
            co_return makeError(res.error());
          } else {
            // batchReconstruct 等事务结束后返回 Void，实际读写错误保存在各个操作中。
            for (const auto &op : reconstructOps) {
              // 任一分片失败都阻止整条源链从列表中移除。
              if (op.failure()) {
                XLOGF(ERR, "Reconstruct failed {}", op.status());
                // 备份仍可服务时保留当前链，下轮从头重扫，已写分片须读回核对后才能复用。
                if (targetNotAvailable) {
                  // 备份不可用时单项失败也要重新选盘。
                  data.state = ChainResyncState::NEED_RESYNC;
                  // 保存回退状态后再交回具体的操作错误。
                  CO_RETURN_ON_ERROR(co_await persistData(data));
                }
                // 首个失败状态结束本步，其余已完成写入不会撤销。
                co_return makeError(op.status());
              } else {
                // 读片报缺失后若回查 CR 成功且已无 EC 元数据，客户端也按成功返回，无需写片。
                remainChunkNum--;
              }
            }
          }
          // 整批检查通过后才报告剩余量，计数不用于判断整链完成。
          ecResyncRemainingChunksCount.getRecoderWithTag(tag)->set(remainChunkNum);
        }

        // 当前页没有后续范围且各批都成功时才结束实际重建。
        if (!result.nextRange) {
          // 退出分页循环，进入整链进度提交。
          break;
        }
        // 沿本次实际枚举给出的范围继续，不复用计数阶段的游标。
        chunkIdRange = *result.nextRange;
      }
    }
    XLOGF(INFO, "reconstructRecoveryTarget {}: chain complete", chainId_.toUnderType());
    // 只在扫描完整条源链后移除尾项，失败重试粒度因此是整条链。
    data.reconstructRemainChains.pop_back();
    // 保存缩短后的列表，哪怕最后一项已移除也先保留目标已创建状态。
    CO_RETURN_ON_ERROR(co_await persistData(data));
    // 下一步继续处理尾项或确认全部重建结束。
    co_return ResyncAction::CONTINUE;
  }
}

// 把重建好的目标从临时链迁入原链，确认客户端看到更高版本后再结束恢复。
CoTryTask<ResyncAction> ResyncCoordinator::enableRecoveryTarget(EcWorkerChainData &data, const ResyncContext &ctx) {
  XLOGF(CRITICAL, "STATE RECONSTRUCTED {}", chainId_);
  // 从本步刷新后的快照定位备份目标，供后续存储端迁移请求寻址。
  auto ssdTargetInfo =
      faultInjection(CheckPoint::GetRecoveryTargetInfo, ctx.routingInfo->getTarget(data.backupTargetId));
  // 目标缺失或编号不符时不能把已有重建结果接回原链。
  if (!ssdTargetInfo || ssdTargetInfo->targetId != data.backupTargetId) {
    // 退回需要重建的阶段，重新准备临时目标。
    data.state = ChainResyncState::NEED_RESYNC;
    XLOGF(CRITICAL, "RECONSTRUCTED ssd target {} info not found {}", data.backupTargetId, chainId_);
    // 先持久化回退状态，避免重启继续尝试迁移已丢失的目标。
    CO_RETURN_ON_ERROR(co_await persistData(data));
    // 本次是明确的阶段转换，外层可以立即重试创建。
    co_return ResyncAction::CONTINUE;
  }
  // 摘除临时链成员之前再向存储端核实备份盘错误。
  auto failed = co_await recoveryDiskFailed(data);
  // 查询失败时保留重建完成状态，稍后重查而不直接弃盘。
  CO_RETURN_ON_ERROR(failed);
  // 确认备份盘故障后不能继续使用这份数据。
  if (*failed) {
    // 要求下一步重新选盘并重做全部源链。
    data.state = ChainResyncState::NEED_RESYNC;
    XLOGF(CRITICAL, "RECONSTRUCTED ssd target {} disk failed {}", data.backupTargetId, chainId_);
    // 回退仅更新进度，此处未删除旧临时链或目标。
    CO_RETURN_ON_ERROR(co_await persistData(data));
    // 返回后重新执行创建阶段的健康和空间筛查。
    co_return ResyncAction::CONTINUE;
  }

  // 强制摘除仅解除临时链成员关系并保留目标信息，重复摘除已不在链中的目标也可成功。
  auto removeRsp = faultInjection(CheckPoint::RemoveFromRecoveryChain,
                                  co_await mgmtdClient_->updateChain(impl_->getUserInfo(),
                                                                     data.backupChainId,
                                                                     data.backupTargetId,
                                                                     mgmtd::UpdateChainReq::Mode::FORCE_REMOVE));
  // 摘除失败时不能继续让同一目标加入另一条链。
  if (removeRsp.hasError()) {
    XLOGF(CRITICAL, "updateChain force remove failed {}", removeRsp.error());
    // 保留重建完成阶段，下次从换链前检查重新开始。
    CO_RETURN_ERROR(removeRsp);
  }

  // 等待管理端禁用记录持久化且目标本地离线，为存储端更改链号做准备。
  auto disableRsp = faultInjection(CheckPoint::OfflineRecoveryTarget,
                                   co_await mgmtdClient_->disableTarget(impl_->getUserInfo(), data.backupTargetId));
  // 即使已从临时链摘除，等待目标离线仍可能超时。
  if (disableRsp.hasError()) {
    XLOGF(CRITICAL, "RECONSTRUCTED disableTarget failed {}", disableRsp.error());
    // 不回滚前面的摘除操作，稍后重新执行换链步骤。
    CO_RETURN_ERROR(disableRsp);
  }

  // 复用已有目标及分片，通过启用请求更改其归属。
  storage::EnableTargetReq enableReq;
  // 存储端请求使用工作节点的存储身份。
  enableReq.userInfo = impl_->getStorageUserInfo();
  // 迁移对象是已经写好分片的备份目标。
  enableReq.targetId = data.backupTargetId;
  // 明确要求目标改用原 EC 链号，分片随后可沿原链寻址。
  enableReq.moveToChainId = chainId_;
  // 请求发往备份目标所在节点，依赖快照中的节点号有效，成功时存储端已核对新链号。
  auto enableRsp = faultInjection(CheckPoint::ReenableRecoveryTarget,
                                  co_await storageClient_->enableTarget(*ssdTargetInfo->nodeId, enableReq));
  // 未确认本地迁移时不能在管理端追加成员。
  if (enableRsp.hasError()) {
    XLOGF(CRITICAL, "RECONSTRUCTED enableTarget failed {}", enableRsp.error());
    // 保持原进度以便稍后复查并重试。
    CO_RETURN_ERROR(enableRsp);
  }

  // 管理端先排除目标仍在其他链的情况，已在原链则直接成功，首次追加要求原成员均为 OFFLINE 或 LASTSRV。
  auto addRsp = faultInjection(CheckPoint::AddIntoEcChain,
                               co_await mgmtdClient_->updateChain(impl_->getUserInfo(),
                                                                  chainId_,
                                                                  data.backupTargetId,
                                                                  mgmtd::UpdateChainReq::Mode::FORCE_ADD));
  // 加链被拒或应答失败时不继续调整链首。
  if (addRsp.hasError()) {
    XLOGF(CRITICAL, "updateChain force add failed {}", addRsp.error());
    // 已执行的存储端改链不会在这个错误分支撤销。
    CO_RETURN_ERROR(addRsp);
  }

  // 指定备份目标为首成员，管理端将其标为 LASTSRV，其余成员置为离线。
  auto rotateRsp =
      faultInjection(CheckPoint::RotateLastSrv,
                     co_await mgmtdClient_->rotateLastSrv(impl_->getUserInfo(), chainId_, data.backupTargetId));
  // 排序失败时不能仅凭追加成功就结束恢复。
  if (rotateRsp.hasError()) {
    XLOGF(CRITICAL, "rotateLastSrv add to head failed {}", rotateRsp.error());
    // 下轮仍从重建完成阶段重新检查备份目标。
    CO_RETURN_ERROR(rotateRsp);
  }

  // 管理端变更返回后再等待本客户端刷新路由，不强制全量拉取。
  auto refreshRsp = faultInjection(CheckPoint::RefreshRoutingInfo,
                                   co_await mgmtdClient_->refreshRoutingInfo(false, "ec_resync_after_rotate"));
  // 刷新失败时无法核实本地可见的链版本。
  if (refreshRsp.hasError()) {
    XLOGF(CRITICAL, "refreshRoutingInfo failed {}", refreshRsp.error());
    // 保留活动状态和人工标记，稍后重试。
    CO_RETURN_ERROR(refreshRsp);
  }

  // 从刷新后的缓存重查原链，不再使用换链前的上下文。
  auto newEcChainInfo = mgmtdClient_->getRoutingInfo()->getChain(chainId_);
  // 新视图中缺少原链时还不能确认切换结果。
  if (!newEcChainInfo) {
    auto res = fmt::format("New ec chain {} not found in routing info", chainId_);
    XLOGF(CRITICAL, res);
    // 用路由未就绪错误交回运行循环。
    co_return makeError(MgmtdClientCode::kRoutingInfoNotReady, res);
  }
  // 版本基准来自此前的巡检记录，未采样时为默认值，此处也不等待备份目标进入 SERVING。
  if (newEcChainInfo->chainVersion <= data.ecChainVersion) {
    auto res = fmt::format("New ec chain {} version wrong {} <= {}",
                           chainId_,
                           newEcChainInfo->chainVersion,
                           data.ecChainVersion);
    XLOGF(CRITICAL, res);
    // 版本未前进时不清标记也不发布正常状态。
    co_return makeError(MgmtdClientCode::kRoutingInfoNotReady, res);
  }

  // Clear the ResyncMark tag now that resync has completed successfully.
  {
    // 用空标签集合整体替换这条链的人工恢复标记，防止后续巡检再次使用。
    auto clearRes = co_await mgmtdClient_->setUniversalTags(impl_->getUserInfo(),
                                                            flat::resyncMarkTagKey(chainId_),
                                                            std::vector<flat::TagPair>{},
                                                            flat::SetTagMode::REPLACE);
    // 清理失败只记日志，仍继续提交正常状态。
    if (clearRes.hasError()) {
      XLOGF(ERR, "Failed to clear ResyncMark tag for chain {}: {}", chainId_, clearRes.error());
    }
  }

  // 回到健康巡检阶段，持久化时同步清除活动索引。
  data.state = ChainResyncState::NORMAL;
  // 以本轮切换完成时刻重新计算离线时间，链版本留待健康采样更新。
  data.lastServeTime = UtcTime::now();
  // 清标记和提交 NORMAL 不在同一事务，若两者之间停机，重启仍按 RECONSTRUCTED 重走换链流程。
  CO_RETURN_ON_ERROR(co_await persistData(data));
  // 恢复完成后保留协调器，等待下一轮巡检。
  co_return ResyncAction::NEED_SLEEP;
}

// 后台运行器在此绑定实例的取消令牌，并在循环收尾后通知扫描器。
CoTask<void> ResyncCoordinator::start() {
  XLOGF(CRITICAL, "Resync coordinator start for chain {}", chainId_);
  // propagate the cancellation token into the whole run, so stop() interrupts every
  // cancellation-aware await inside (mgmtd polls, FDB retry backoffs, buffer waits, the
  // sleeps between steps). cancellation mid-step is equivalent to a crash, which the
  // persisted state machine already tolerates. swallow OperationCancelled here: any
  // exception escaping a DynamicCoroutinesPool task is fatal.
  // 捕获运行协程的完成结果，让停止请求引起的取消也能走到终止标记。
  auto res = co_await folly::coro::co_awaitTry(folly::coro::co_withCancellation(cancel_.getToken(), run()));
  // 只吸收协程取消，其他异常不能当作正常停机。
  if (UNLIKELY(res.hasException() && !res.hasException<folly::OperationCancelled>())) {
    // 非取消异常继续传播，此路径不会执行下方置位。
    res.throwUnlessValue();
  }
  // 向扫描器发布退出信号，之后才可从按链维护的实例表中移除。
  terminated_.store(true);
}

// 把单步交给共享池并等待它真正结束，区分池内异常与业务错误。
CoTryTask<ResyncAction> runResyncStep(DynamicCoroutinesPool &pool,
                                      CancellationToken cancel,
                                      CoTryTask<ResyncAction> step) {
  // 每次提交拥有独立完成信号，执行方写好结果后才唤醒调用方。
  folly::coro::Baton done;
  // 外层保存协程异常，内层保存阶段动作或业务错误。
  folly::Try<Result<ResyncAction>> result;
  // 入队的协程按引用访问当前帧，排队成功时它可能尚未执行。
  co_await pool.coEnqueue(folly::coro::co_invoke([&]() -> CoTask<void> {
    // 将单步任务移交执行协程并传入实例令牌，取消异常也先写入结果。
    result = co_await folly::coro::co_awaitTry(folly::coro::co_withCancellation(cancel, std::move(step)));
    // 先写结果再通知，等待者醒来后即可读取并释放本步局部对象。
    done.post();
  }));
  // Once admitted, drain the step before destroying its result and completion baton.
  // 入队后用空令牌等待完成，避免取消导致被引用的结果和信号提前销毁。
  co_await folly::coro::co_withCancellation(folly::CancellationToken{}, done);
  // 在调用方取回业务结果，若捕获了取消异常则由启动入口接住。
  co_return std::move(result).value();
}

// 启动时按原链号恢复上次提交的进度，并校准供其他协调器扫描的活动索引。
CoTryTask<ResyncAction> ResyncCoordinator::initialize() {
  // 若排队期间已收到停止请求，跳过状态读取。
  if (cancel_.isCancellationRequested()) co_return ResyncAction::TERMINATE;
  // 使用共享存储读取单链状态，区分查询失败和从未写过记录。
  auto statusRes = co_await utils_.getResync(chainId_);
  // 读取失败时让初始化循环等待重试，防止以默认状态覆盖已有进度。
  CO_RETURN_ON_ERROR(statusRes);
  // 有记录才回填内存，无记录时沿用现有快照或新链默认状态。
  if (statusRes->has_value()) {
    // 读取发生在锁外，锁只串行化本进程接下来的索引回写和快照发布。
    auto writerGuard = co_await impl_->writerMutex_.co_scoped_lock();
    // 复制已解码的状态，作为索引修复与内存恢复的共同来源。
    auto status = **statusRes;

    // Write the status back once to reconcile the resync-active index, so the index is
    // automatically backfilled/cleaned up after an upgrade or restart.
    // 用读出的状态再做一次写事务，为旧记录补建或清理活动键。
    auto reconcileRes =
        co_await impl_->withReadWriteTxn("ResyncActiveReconcile",
                                         chainId_,
                                         [&](kv::IReadWriteTransaction &txn) -> CoTryTask<Void> {
                                           // 复用正常提交逻辑，按是否处于正常阶段决定设置或清除活动键。
                                           return EcWorkerOperatorImpl::persistTargetData(chainId_, txn, status);
                                         });
    // withReadWriteTxn 在重试耗尽时触发 FATAL，不能依赖这里的日志让初始化继续。
    if (reconcileRes.hasError()) {
      XLOGF(CRITICAL, "Reconcile resync active index failed for chain {}: {}", chainId_, reconcileRes.error());
    }

    // 从持久化字段还原一份新的可发布副本。
    EcWorkerChainData data;
    // 决定首次调度从哪个阶段继续。
    data.state = status.state;
    // 恢复未完成源链的顺序，仍从末尾开始处理。
    data.reconstructRemainChains = status.reconstructRemainChains;
    // 恢复分片写入及摘除成员所需的临时链号。
    data.backupChainId = status.backupChainId;
    // TARGET_CREATED 和 RECONSTRUCTED 沿用此编号，NEED_RESYNC 创建时会重新抽取。
    data.backupTargetId = status.backupTargetId;
    // 保留旧记录的零节点号，让后续检查能识别兼容路径。
    data.backupNodeId = status.backupNodeId;
    // 只有已保存节点号时此盘下标才能用于判定同盘错误。
    data.backupDiskIndex = status.backupDiskIndex;
    // 沿用重启前的离线计时基准。
    data.lastServeTime = status.lastServeTime;
    // 沿用换链完成时要比较的旧版本。
    data.ecChainVersion = status.ecChainVersion;
    // 持写锁一次发布全部恢复字段，读者不会见到只填了一半的进度。
    impl_->withMutableData(chainId_, writerGuard, [&](EcWorkerChainData &mutableData) { mutableData = data; });
  }
  // 初始化阶段结束，外层可以开始按链状态调度。
  co_return ResyncAction::CONTINUE;
}

// 将首次读取与常规推进分开重试，等待期间不占用步骤池的执行位置。
CoTask<void> ResyncCoordinator::run() {
  // 初始化未成功时反复读状态，每次入队前检查取消。
  while (!cancel_.isCancellationRequested()) {
    // 初始化也受共享池并发限制，并沿用本实例的停止令牌。
    auto initialized = co_await runResyncStep(impl_->resyncCoordPool_, cancel_.getToken(), initialize());
    // 状态读取失败时留在初始化循环，不进入巡检。
    if (initialized.hasError()) {
      XLOGF(CRITICAL, "Get resync status from FDB error: {}", initialized.error());
      // 按固定配置间隔等待，收到停止请求可提前醒来。
      co_await folly::coro::sleepReturnEarlyOnCancel(impl_->getConfig().ec_resync().resync_progress_wait_time());
    } else {
      // 初始化在池内发现取消时直接结束运行协程。
      if (*initialized == ResyncAction::TERMINATE) co_return;
      // 已恢复进度后只进入一次常规循环，不再逐步回读持久化记录。
      break;
    }
  }
  // 即使上一步要求立即继续，也先确认实例尚未被停止。
  while (!cancel_.isCancellationRequested()) {
    // 等当前步骤交回结果后才会为同一条链提交下一步。
    auto res = co_await runResyncStep(impl_->resyncCoordPool_, cancel_.getToken(), handle());
    // 业务错误和主动等待共用退避路径，成功推进则直接进入下一轮。
    if (res.hasError() || res.value() == ResyncAction::NEED_SLEEP) {
      // 把配置间隔换算为整数毫秒，作为随机等待的基准。
      auto waitTimeMs = impl_->getConfig().ec_resync().resync_progress_wait_time().asMs().count();
      // 在基准上再加小于一个基准的随机毫秒数，错开多条链的重试。
      auto randWaitTime = Duration(std::chrono::milliseconds(waitTimeMs + folly::Random::rand64(waitTimeMs)));
      // 停止请求可提前唤醒等待，随后由循环条件阻止再次入队。
      co_await folly::coro::sleepReturnEarlyOnCancel(randWaitTime);
    // 失去链归属时无需等待下一次扫描才结束运行循环。
    } else if (res.value() == ResyncAction::TERMINATE) {
      // 返回启动入口，由它统一设置终止标志。
      break;
    }
  }
}

// 扫描发现归属变化或服务停机时只发取消信号，不等待屏蔽取消的批次。
void ResyncCoordinator::stop() { cancel_.requestCancellation(); }

// 扫描器按原子标志判断运行循环是否已退出，不能把请求取消等同于退出。
bool ResyncCoordinator::terminated() { return terminated_.load(); }

}  // namespace hf3fs::ec_worker::server
