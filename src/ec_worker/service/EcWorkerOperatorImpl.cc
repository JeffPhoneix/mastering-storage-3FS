#include "EcWorkerOperatorImpl.h"

#include <algorithm>
#include <chrono>
#include <fmt/format.h>
#include <folly/Random.h>
#include <folly/experimental/coro/CurrentExecutor.h>
#include <folly/functional/Partial.h>
#include <folly/synchronization/CallOnce.h>
#include <set>

#include "EcWorkerData.h"
#include "EcWorkerServer.h"
#include "client/storage/blob/Blob.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/monitor/Recorder.h"
#include "common/utils/StatusCode.h"
#include "ec_worker/protocol/Constants.h"
#include "ec_worker/protocol/EventLog.h"
#include "ec_worker/utils/EcScanTracker.h"
#include "fbs/mgmtd/CrEcMappingInfo.h"
#include "fbs/mgmtd/RoutingInfo.h"

namespace hf3fs::ec_worker::server {
namespace {
// 统计本轮通过预检并进入配额计算的源链数。
monitor::ValueRecorder ecEncodeChainCount{"ec_worker.encode.chain_count"};
// 统计生成并尝试提交的任务总数，包含提交被拒的任务。
monitor::ValueRecorder ecEncodeBlobCount{"ec_worker.encode.blob_count"};
// 汇总启用流控时各链实际扫描的样本数。
monitor::ValueRecorder ecEncodeRemainBlobCount{"ec_worker.encode.remain_blob_count"};
// 汇总样本中超过各链时间基准的块数。
monitor::ValueRecorder ecEncodeNewBlobCount{"ec_worker.encode.new_blob_count"};
// 表示当前映射内尚未结束检查的本地源链数。
monitor::ValueRecorder ecValidateRemainingChainsCount{"ec_worker.validate.remaining_chains_count", std::nullopt, false};
// 跟踪当前源链已返回的各类校验结果总数。
monitor::ValueRecorder ecValidateProcessedChunksCount{"ec_worker.validate.processed_chunks_count", std::nullopt, false};
// 每轮发现损坏时置一，多条损坏记录不会在此累加。
monitor::ValueRecorder ecValidateErrorChunksCount{"ec_worker.validate.error_chunks_count", std::nullopt, false};
// 跨链累计本轮尚不能判定完整性的 Blob 数。
monitor::ValueRecorder ecValidateUnverifiedChunksCount{"ec_worker.validate.unverified_chunks_count",
                                                       std::nullopt,
                                                       false};
// 批次调用失败和单页操作失败都会增加此计数。
monitor::CountRecorder ecValidateCheckFailCount{"ec_worker.validate.check_fail_count"};
// Unix seconds of the last time validateBlob covered a CR chain completely: every page
// checked and no blob left unverified. Tagged per CR chain; a stale value flags a chain
// that keeps failing partway.
// 按源链记录最近一次完整覆盖的秒级时间，发现损坏也可能完成覆盖。
monitor::ValueRecorder ecValidateLastFullCheckTime{"ec_worker.validate.last_full_check_time", std::nullopt, false};
// 每次扫描遇到低于转换门槛的块都计一次。
monitor::CountRecorder ecEncodeSmallChunkCount{"ec_worker.encode.small_chunk_count"};
// 记录执行器拒绝提交的次数，运行阶段的编码失败另由任务报告。
monitor::CountRecorder ecEncodeSubmitFailCount{"ec_worker.encode.submit_fail_count"};
// 按被跳过的源链计数，同组目标异常可能影响多条源链。
monitor::CountRecorder ecEncodeUnavailableChainCount{"ec_worker.encode.unavailable_chain_count"};
// 同时记录整条源链不可用和单个 Blob 因依赖链不可用而跳过的次数。
monitor::CountRecorder ecGcUnavailableChainSkipCount{"ec_worker.gc.unavailable_chain_skip_count"};
// 每条源链实际尝试提交的数量在等待执行结果前就已记录。
monitor::ValueRecorder ecEncodeEncodedBlobCount{"ec_worker.encode.encoded_blob_count"};
// 按链保留全局余额与单链上限共同约束下的计划量。
monitor::ValueRecorder ecEncodeExpectedBlobCount{"ec_worker.encode.expected_blob_count"};

// 按节点编号约定减去一万，将工作节点换算成路由中的存储节点。
inline flat::NodeId toStorageNodeId(flat::NodeId nodeId) { return flat::NodeId(nodeId - 10000); }

// 从服务配置和进程身份构造管理请求使用的用户信息。
flat::UserInfo generateUserInfo(const UserConfig &cfg) {
  // 用户号为负一时沿用进程有效用户号。
  auto uid = cfg.uid() != -1 ? cfg.uid() : static_cast<int64_t>(geteuid());
  // 主组号独立回退到进程有效组号。
  auto gid = cfg.gid() != -1 ? cfg.gid() : static_cast<int64_t>(getegid());
  // 附加组与主组分开保存，最后一起交给用户信息对象。
  std::vector<flat::Gid> groups;
  // 仅在配置未指定附加组时查询系统组列表。
  if (cfg.gids().empty()) {
    // 先查询组数作为第二次系统调用的缓冲区容量。
    auto n = getgroups(0, nullptr);
    // 按首次查询返回的数量分配系统组号数组。
    std::vector<gid_t> gs(n);
    // 读取失败只记录错误，后续仍遍历已分配的数组。
    if (getgroups(n, gs.data()) < 0) {
      XLOGF(ERR, "failed to get supplementary groups for uid {}, going with egid {} only", uid, gid);
    }
    // 将数组中的系统组号逐个转换为协议组号。
    for (auto g : gs) groups.emplace_back(g);
  } else {
    // 显式配置的附加组直接取代进程附加组。
    for (auto g : cfg.gids()) groups.emplace_back(g);
  }
  // 连同配置令牌返回完整身份，存储请求另行替换用户号。
  return flat::UserInfo(flat::Uid(uid), flat::Gid(gid), std::move(groups), cfg.token());
}

// 目标分片链按目标详情中的公开状态预检，不额外要求节点心跳。
bool ecEncodeTargetChainAvailable(const flat::RoutingInfo &routingInfo, flat::ChainId chainId) {
  // 在本轮路由快照中定位目标链。
  const auto *chain = routingInfo.getChain(chainId);
  // 缺少链记录或没有目标都无法承接分片。
  if (chain == nullptr || chain->targets.empty()) {
    // 通知上层跳过依赖该链的整个编码组。
    return false;
  }

  // 找到一个可服务的目标即可结束该链检查。
  return std::any_of(chain->targets.begin(), chain->targets.end(), [&](const auto &chainTarget) {
    // 用链成员记录的编号查询目标详情。
    const auto *target = routingInfo.getTarget(chainTarget.targetId);
    // 详情缺失或公开状态不符时，继续尝试同链其他目标。
    return target != nullptr && target->publicState == flat::PublicTargetState::SERVING;
  });
}

// 返回组内首条不可用链，区分无法定位链组与全部通过两种情形。
std::optional<flat::ChainId> getUnavailableEcChain(const flat::RoutingInfo &routingInfo,
                                                   const flat::CrEcMappingInfo &crEcMapping,
                                                   uint32_t groupIdx) {
  // 路由查询把零版本解释为最新版，但编码时 getECChains 会拒绝零版本。
  auto ecChainTable = routingInfo.getChainTable(crEcMapping.ecChainTableId, crEcMapping.ecChainTableVersion);
  // 表不存在或没有链时无法计算任何分片位置。
  if (ecChainTable == nullptr || ecChainTable->chains.empty()) {
    // 用零号表示无法解析链表，保留空可选值表示检查通过。
    return flat::ChainId(0);
  }

  // 每组需要覆盖全部数据分片和校验分片。
  auto ecGroupSize = crEcMapping.getEcGroupSize();
  // 排除空编码组以及连一组分片都容纳不下的链表。
  if (ecGroupSize == 0 || ecChainTable->chains.size() < ecGroupSize) {
    // 组宽非法时无法归因到某一条具体链。
    return flat::ChainId(0);
  }

  // 将源链所在组号转换为目标表中首个分片的下标。
  auto ecChainStart = groupIdx * ecGroupSize;
  // 逐个核对组内分片，任意一条链不可用都会阻塞转换。
  for (uint32_t ecIdx = 0; ecIdx < ecGroupSize; ++ecIdx) {
    // 与客户端解析分片位置一样，越过表尾时按表长取模。
    auto chainIdx = (ecChainStart + ecIdx) % ecChainTable->chains.size();
    // 以表内位置取实际链号，不能将下标当成链号。
    auto ecChainId = ecChainTable->chains[chainIdx];
    // 每条目标链都需至少一个公开服务的目标。
    if (!ecEncodeTargetChainAvailable(routingInfo, ecChainId)) {
      // 只返回首个阻塞链号供扫描日志定位。
      return ecChainId;
    }
  }

  // 空结果表示整组均通过本轮快照预检。
  return std::nullopt;
}

// 供后台操作模板等待并统计 handle 结果，当前四个扫描回调直接注册到 BackgroundRunner。
template <typename BgOp, typename... Args>
CoTask<void> runBg(EcWorkerOperatorImpl &impl, Args &&...args) {
  // 操作对象借用实现，存续到本次协程处理结束。
  BgOp op(impl);
  // 计时范围覆盖处理器内部的异步等待。
  auto guard = op.startRecord();
  // 转发参数并等待处理器，失败时按具体状态码区分统计口径。
  if (auto r = co_await op.handle(std::forward<Args>(args)...); UNLIKELY(!r)) {
    // 非主节点无需执行该操作，按正常跳过处理。
    if (r.error().code() == KvServiceCode::kNotPrimary) {
      // 将非主节点结果计为成功，仅保留调试日志。
      guard.report(true);
      LOG_OP_DBG(op, "Self is not primary");
    } else {
      // 其他错误按原始状态码记录，此包装器不向上返回错误。
      guard.reportWithCode(r.error().code());
      LOG_OP_ERR(op, "Failed: {}", r.error());
    }
  } else {
    // 处理器正常完成后结算本次后台计时。
    guard.report(true);
  }
}
}  // namespace

// 此接口只给出布尔结论，转换扫描直接调用 getUnavailableEcChain 以记录阻塞链号。
bool ecEncodeTargetChainsAvailable(const flat::RoutingInfo &routingInfo,
                                   const flat::CrEcMappingInfo &crEcMapping,
                                   uint32_t groupIdx) {
  // 连零号哨兵也代表不可用，只有空结果才允许转换。
  return !getUnavailableEcChain(routingInfo, crEcMapping, groupIdx).has_value();
}

// 源链必须能找到可服务且宿主心跳连通的副本，供读取和转换提交使用。
bool ecEncodeSourceChainAvailable(const flat::RoutingInfo &routingInfo, flat::ChainId chainId) {
  // 以源链编号从同一份路由中查找副本列表。
  const auto *chain = routingInfo.getChain(chainId);
  // 链缺失或没有副本时无需等待存储客户端重试。
  if (chain == nullptr || chain->targets.empty()) {
    // 此轮将该源链排除，其他同组源链仍可独立检查。
    return false;
  }

  // One usable replica is enough: reads and the conversion commit both go through the
  // normal storage client paths, which only pick SERVING targets and let chain forwarding
  // skip non-serving successors. Requiring every target would stall conversion for the
  // whole cluster whenever a spare replica is offline (site cutover, long disk outage),
  // even though every chunk is still reachable and writable through the surviving replicas.
  // 对每个副本依次核对链内状态、目标归属和节点心跳。
  return std::any_of(chain->targets.begin(), chain->targets.end(), [&](const auto &chainTarget) {
    // 这里先看链成员的公开状态，尚未查询目标详情。
    if (chainTarget.publicState != flat::PublicTargetState::SERVING) {
      // 仅淘汰本副本，继续寻找其他可用副本。
      return false;
    }

    // 通过目标记录查找实际承载副本的节点。
    const auto *target = routingInfo.getTarget(chainTarget.targetId);
    // 目标不存在或尚未分配节点时无法核实心跳。
    if (target == nullptr || !target->nodeId.has_value()) {
      // 此副本不能作为源链可用的依据。
      return false;
    }

    // 沿已确认的节点号查询本轮路由中的节点状态。
    const auto *node = routingInfo.getNode(*target->nodeId);
    // 节点存在且心跳连通才让本副本通过全部检查。
    return node != nullptr && node->status == flat::NodeStatus::HEARTBEAT_CONNECTED;
  });
}

// 回收既要删除分片又要清理源链记录，预先找出第一条无法更新的链。
std::optional<flat::ChainId> getUnservingGcChain(const flat::RoutingInfo &routingInfo,
                                                 flat::ChainId crChainId,
                                                 const storage::client::blob::GcInfo &gcInfo) {
  // 先按链成员的服务状态确认源链能接受回收更新。
  if (!storage::client::blob::chainAvailable(routingInfo, crChainId)) {
    // 源链不可用时直接报告它，省去分片解析。
    return crChainId;
  }
  // 按回收记录保存的表版本、起点、数量与洗牌种子还原原分片链。
  auto ecChains = storage::client::blob::getECChains(routingInfo,
                                                     gcInfo.ecTableId,
                                                     gcInfo.ecTableVersion,
                                                     gcInfo.ecChainStart,
                                                     gcInfo.ecChainCnt,
                                                     gcInfo.shuffleSeed);
  // 表版本无效、表缺失或链数不足都会使解析失败。
  if (!ecChains) {
    // 用零号报告无法定位分片，避免把解析错误当成无需删除分片。
    return flat::ChainId(0);
  }
  // 遍历这条回收记录实际关联的全部分片链。
  for (auto ecChain : *ecChains) {
    // 任一链没有服务中的成员都可能使整次回收只完成部分删除。
    if (!storage::client::blob::chainAvailable(routingInfo, ecChain)) {
      // 把首条阻塞链交给扫描器统计，保留记录供后续轮次重试。
      return ecChain;
    }
  }
  // 所有依赖链均通过预检，实际删除仍需由客户端执行。
  return std::nullopt;
}

// 用映射编号过滤编码任务，回收和校验扫描不经此开关。
bool ecConvertMappingEnabled(const std::vector<uint32_t> &convertMappingIds, flat::CrEcMappingId mappingId) {
  // 把强类型编号转成配置中的整数进行精确匹配，空列表不会命中。
  return std::find(convertMappingIds.begin(), convertMappingIds.end(), mappingId.toUnderType()) !=
         convertMappingIds.end();
}

// 在服务端准备好客户端后建立共享资源，并分别启动四种周期任务。
EcWorkerOperatorImpl::EcWorkerOperatorImpl(EcWorkerServer &server, const EcWorkerConfig &config)
    // 保存服务端引用供异步阶段访问线程池和客户端。
    : server_(server),
      // 保留配置引用，使扫描能读取热更新后的限额与间隔。
      config_(config),
      // 按恢复专用池配置控制各条链的初始化和处理步骤并发度。
      resyncCoordPool_(config_.resync_coordinator_pool(), "ResyncCoordinatorPool"),
      // 单次启动的协调器与周期扫描共用后台线程池，但单独等待退出。
      resyncRunner_(server_.tpg().bgThreadPool()),
      // 四种扫描由另一运行器统一取消并等待。
      backgroundRunner_(server_.tpg().bgThreadPool()),
      // 用工作节点的引擎配置打开重同步状态的读写入口。
      kvEngine_(kv::HybridKvEngine::from(config_.kv_engine(), "ec_worker")),
      // 先生成管理操作所需的原始身份。
      userInfo_(generateUserInfo(config.user_info())),
      // 将多个单块缓冲合并成池项，供协调器整批申请。
      reconstructRdmabufPool_(net::RDMABufPool::create(
          // 单项字节容量等于单块容量乘以每批块数。
          config.ec_resync().reconstruct_buffer_size() * config.ec_resync().reconstruct_batch_size(),
          // 总缓冲数按整批折算为池项数，余数不单独建项。
          config.ec_resync().reconstruct_buffer_num() / config.ec_resync().reconstruct_batch_size())),
      // 使用事件配置初始化编码和回收共用的追踪日志。
      eventTrace_(config.event_trace_log()) {
  // 复制原身份以保留组信息和令牌。
  storageUserInfo_ = userInfo_;
  // 只覆盖存储请求的用户号，使存储侧能够识别纠删工作负载。
  storageUserInfo_.uid = storage::kEcWorkerUid;
  // 在注册扫描前备好编码线程池和转换缓冲池。
  ecExecutor_ = std::make_shared<EcExecutor>(config_.ec_convert(), storageUserInfo_);
  // 运行器串行执行同一回调，从本轮开始计时，结束后读到零间隔就不再调度。
  backgroundRunner_.start("EcScan",
                          // 绑定当前实现以复用逐链进度，停机时须等待该回调退出。
                          folly::partial(&EcWorkerOperatorImpl::scanEcTaskSync, this),
                          // 扫描周期由可热更新的转换配置提供。
                          config_.ec_convert().chunk_scan_interval_getter());
  // 先启动步骤执行池，避免新协调器入队后无人执行。
  resyncCoordPool_.start();
  // 定期按最新路由发现本机应接管或放弃的分片链。
  backgroundRunner_.start("ResyncScan",
                          // 扫描回调只负责维护协调器集合，各链恢复在独立任务中运行。
                          folly::partial(&EcWorkerOperatorImpl::startEcResync, this),
                          // 这里控制归属扫描频率，协调器内部另有重试等待时间。
                          config_.ec_resync().resync_target_scan_interval_getter());
  // 回收独立调度，关闭转换扫描不会停止清理历史记录。
  backgroundRunner_.start("GcScan",
                          // 将本实例的回收逻辑绑定到周期回调。
                          folly::partial(&EcWorkerOperatorImpl::scanGc, this),
                          // 回收扫描间隔与单条记录的保护时间分别配置。
                          config_.ec_convert().gc_scan_interval_getter());
  // 单独调度完整性检查，按本机负责的源链分页执行。
  backgroundRunner_.start("ValidateBlob",
                          // 每次回调重新取得路由并从各链的 Blob 范围起点检查。
                          folly::partial(&EcWorkerOperatorImpl::validateBlob, this),
                          // 使用校验专属间隔决定下一次全量检查时间。
                          config_.ec_validate().validate_interval_getter());
}

// 正常停机已由外层等待完成，默认析构按成员顺序的逆序释放资源。
EcWorkerOperatorImpl::~EcWorkerOperatorImpl() = default;

// 按扫描、协调器和任务池的依赖顺序结束后台工作。
auto EcWorkerOperatorImpl::stop() -> CoTask<void> {
  // reject new submissions and cancel in-flight encode tasks first (non-blocking), so the
  // scan coroutine's blocking join on the executor returns quickly.
  // 先通知已登记的编码任务取消，已通过停止检查的提交仍可能继续启动任务。
  ecExecutor_->requestStop();
  // stop the background scanners before touching resyncCoordMap_: startEcResync runs in
  // the background runner and mutates the map, stopAll() waits it out.
  // 等四种扫描完成，尤其要确保重同步扫描不会再增删协调器。
  co_await backgroundRunner_.stopAll();
  // 此时协调器表已稳定，可以逐链请求停止。
  for (auto &[_, coord] : resyncCoordMap_) {
    // 触发该协调器自己的取消令牌，中断支持取消的等待。
    coord->stop();
  }
  // 等协调器结束已接纳的步骤并退出，再关闭它们依赖的协程池。
  co_await resyncRunner_.stopAll();
  // 停止并等待步骤执行池，避免仍有恢复工作引用本实例。
  resyncCoordPool_.stopAndJoin();
  // 再次请求取消并等待扫描提前退出时未收齐的编码任务。
  ecExecutor_->terminate();
}

// 为每次状态事务配置退避和重试边界。
kv::FDBRetryStrategy EcWorkerOperatorImpl::createRetryStrategy() {
  // 此值限制 FDB 的重试延迟和本地退避基数，本地等待还会在基数上加随机抖动。
  return kv::FDBRetryStrategy({config_.kv_transaction_retry().max_backoff(),
                               // 重试达到配置次数后策略将错误交回事务包装器。
                               config_.kv_transaction_retry().max_retry_count(),
                               // 提交结果不明仍可参与重试判定，重放时按同一份状态重写记录与索引。
                               /*retryMaybeCommitted=*/true});
}

// 在同一事务中维护完整状态和供恢复扫描使用的活跃标记。
CoTryTask<Void> EcWorkerOperatorImpl::persistTargetData(flat::ChainId chainId,
                                                        kv::IReadWriteTransaction &txn,
                                                        const ResyncChainStatus &data) {
  // 将链号拼到状态前缀后，重启时协调器按相同键读取。
  auto key = getResyncStatusKey(chainId);
  // 先写入序列化状态，失败立即返回，包装器不会提交本次尝试。
  CO_RETURN_ON_ERROR(co_await data.store(txn, key));
  // Maintain the resync-active index in the same transaction: the active key exists iff
  // the chain is in a non-NORMAL (resyncing) state, so scanners can list only the
  // resyncing chains instead of the whole status prefix.
  // 使用独立前缀构造同一条链的索引键。
  auto activeKey = getResyncActiveKey(chainId);
  // 正常链保留状态记录，但不应再出现在活跃扫描中。
  if (data.state == ChainResyncState::NORMAL) {
    // 清除索引失败时连同状态写入一起交给事务层处理。
    CO_RETURN_ON_ERROR(co_await txn.clear(activeKey));
  } else {
    // 非正常阶段写入空值，仅凭键存在即可列出正在恢复的链。
    CO_RETURN_ON_ERROR(co_await txn.set(activeKey, {}));
  }
  // 此时只完成事务内的变更，外层仍需等提交成功才发布快照。
  co_return Void{};
}

// 将本机负责的每条 EC 链绑定到一个长期运行的恢复协调器。
void EcWorkerOperatorImpl::checkAndStartResyncCoordinator(flat::ChainId cid,
                                                          flat::CrEcMappingId mid,
                                                          flat::NodeId nid) {
  // 按链号去重，已有条目即使正在退出也要等清理后才能替换。
  if (resyncCoordMap_.find(cid) == resyncCoordMap_.end()) {
    // 传入链号、映射号和存储节点号，供后续反复核对归属。
    auto coord = std::make_shared<ResyncCoordinator>(this, cid, mid, nid);
    // 先登记共享指针，使下轮扫描和停机都能找到该协调器。
    resyncCoordMap_[cid] = coord;
    // 回调按值持有协调器并只启动一次，恢复步骤的重试由内部循环负责。
    resyncRunner_.startOnce(fmt::format("ResyncCoordinator-{}", cid), [coord] { return coord->start(); });
  }
}

// 每轮重新判断链归属，并清掉已确认退出的协调器。
void EcWorkerOperatorImpl::removeTerminatedResyncCoordinator() {
  // 遍历本地登记表，按是否删除当前项选择下一位置。
  for (auto it = resyncCoordMap_.begin(); it != resyncCoordMap_.end();) {
    // 已有协调器只核对映射、链和首个原始目标的归属，启动新实例才要求原始目标唯一。
    if (!it->second->ownsChain()) {
      // 这里只请求取消，已入池的步骤仍需发回完成信号。
      it->second->stop();
    }
    // 等 start 在运行结束后设置原子终止标志才移除登记。
    if (it->second->terminated()) {
      // 用删除操作返回的位置继续遍历，避免使用失效迭代器。
      it = resyncCoordMap_.erase(it);
    } else {
      // 保留运行中和正在退出的条目，下一轮再检查。
      ++it;
    }
  }
}

// 提供管理服务客户端，协调器和扫描器据此取得路由。
std::shared_ptr<::hf3fs::client::MgmtdClient> EcWorkerOperatorImpl::getMgmtdClient() {
  // 复用服务端已完成初始路由刷新的实例。
  return server_.getMgmtdClient();
}

// 对外提供管理客户端的服务端适配接口。
std::shared_ptr<::hf3fs::client::MgmtdClientForServer> EcWorkerOperatorImpl::getMgmtdClientForServer() {
  // 返回服务端保存的共享引用，无需另建心跳连接。
  return server_.getMgmtdClientForServer();
}

// 让扫描器、编码任务和恢复协调器共用存储访问入口。
std::shared_ptr<storage::client::StorageClient> EcWorkerOperatorImpl::getStorageClient() {
  // 服务端在操作对象停机后才关闭该客户端。
  return server_.getStorageClient();
}

// 返回管理请求的身份副本，更新链配置时沿用原用户号。
flat::UserInfo EcWorkerOperatorImpl::getUserInfo() { return userInfo_; }

// 共享重建专用缓冲池，编码执行器另有独立的转换池。
std::shared_ptr<net::RDMABufPool> EcWorkerOperatorImpl::getReconstructRdmabufPool() { return reconstructRdmabufPool_; }

// 选盘阶段读取当前候选节点与盘号，后续筛选使用这份副本。
std::vector<BackupDiskConfig> EcWorkerOperatorImpl::getBackupDisks() { return config_.backup_disks(); }

// 供协调器创建临时恢复链时随机选择链号。
std::pair<uint64_t, uint64_t> EcWorkerOperatorImpl::getResyncChainIdRange() {
  // 按下界、上界顺序交给随机数生成器，上界不取。
  return std::make_pair(config_.ec_resync().min_resync_chain_id(), config_.ec_resync().max_resync_chain_id());
}

// 供创建恢复目标时抽取备用编号。
std::pair<uint64_t, uint64_t> EcWorkerOperatorImpl::getResyncTargetIdRange() {
  // 返回与原始目标判定使用的同一组配置边界。
  return std::make_pair(config_.ec_resync().min_resync_target_id(), config_.ec_resync().max_resync_target_id());
}

// 事件记录使用服务自身的节点号，链归属比较另行换算。
flat::NodeId EcWorkerOperatorImpl::getNodeId() { return server_.appInfo().nodeId; }

// 通过编号区间识别原始 EC 目标，恢复过程中两类目标可能同链共存。
bool EcWorkerOperatorImpl::isEcTargetId(flat::TargetId tid) {
  // 备用区间包含下界且排除上界，只有区间外的编号才算原始目标。
  return tid < config_.ec_resync().min_resync_target_id() || tid >= config_.ec_resync().max_resync_target_id();
}

// 周期检查每个映射的分片链，为原始目标属于本机的链维护协调器。
CoTask<void> EcWorkerOperatorImpl::startEcResync() {
  // 先释放已退出条目的链号，使本轮可以按新归属重新建项。
  removeTerminatedResyncCoordinator();
  // 固定本轮使用的路由视图，后续直接依赖链表、链与目标记录齐全。
  auto ri = getMgmtdClient()->getRoutingInfo()->raw();
  // 将工作节点编号换成目标记录使用的存储节点编号。
  auto storageNodeId = toStorageNodeId(getNodeId());
  // 恢复覆盖路由中的全部映射，不受编码白名单限制。
  for (auto &[_, crEcMapping] : ri->crEcMappings) {
    // 读取映射指定版本的 EC 表，按分片链发现恢复责任。
    auto chainTable = ri->getChainTable(crEcMapping.ecChainTableId, crEcMapping.ecChainTableVersion);
    // 每个映射独立累计原始目标数量异常的链数。
    size_t badChainCount = 0;
    // 零号表示尚未选出用于诊断的异常链。
    flat::ChainId badChainExample{0};
    // 逐链确认应以哪个原始目标判断归属。
    for (auto chainId : chainTable->chains) {
      // 读取链成员，其中可能包含恢复阶段加入的备用目标。
      auto chain = ri->getChain(chainId);
      // 暂存遇到的原始目标号，最终仅在唯一时使用。
      auto ecTargetId = flat::TargetId{0};
      // 每条链重新计数，避免把备用目标误判为第二个原始目标。
      size_t ecTargetCount = 0;
      // 检查所有成员才能发现多个原始目标的异常配置。
      for (auto &target : chain->targets) {
        // 按恢复编号区间过滤临时目标，不以当前是否服务为条件。
        if (isEcTargetId(target.targetId)) {
          // 记住候选编号，稍后据此查询宿主节点。
          ecTargetId = target.targetId;
          // 累计原始目标数以验证归属是否唯一。
          ecTargetCount++;
        }
      }
      // 缺少原始目标或存在多个候选时无法可靠指定恢复节点。
      if (ecTargetCount != 1) {
        // 将该链计入当前映射的配置异常总数。
        badChainCount++;
        // 只保留首个异常样例，避免逐链重复告警。
        if (badChainExample == 0) {
          // 保存实际链号供表级汇总日志使用。
          badChainExample = chainId;
        }
        // 不为归属不明的链启动协调器。
        continue;
      }
      // 从唯一原始目标的详情取得所在节点。
      auto ti = ri->getTarget(ecTargetId);
      // 只让与该存储节点配对的工作节点负责恢复。
      if (ti->nodeId == storageNodeId) {
        // 将映射号一并绑定，协调器启动后会再次检查归属。
        checkAndStartResyncCoordinator(chainId, crEcMapping.crEcMappingId, storageNodeId);
      }
    }
    // 存在异常链时按映射汇总，提示核查恢复目标编号区间。
    if (badChainCount > 0) {
      XLOGF(CRITICAL,
            "startEcResync: {} chains in chain table {} do not have exactly 1 ec target (e.g. chain {}), "
            "check ec_resync target id range config",
            badChainCount,
            crEcMapping.ecChainTableId,
            badChainExample);
    }
  }
  // 本轮只完成归属维护，各链恢复仍可继续运行。
  co_return;
}

// 对每条源链按链号和候选节点号的组合哈希确定转换与校验负责人。
std::optional<flat::NodeId> getOwnerForCrChain(const flat::RoutingInfo &routingInfo, flat::ChainId chainId) {
  // 调用方从映射链表枚举链号，此处假定链记录已存在。
  auto chainInfo = routingInfo.getChain(chainId);
  // 复制成员列表参与归属计算，不以心跳或服务状态筛选。
  auto targets = chainInfo->targets;
  // 从零开始比较无符号哈希值。
  size_t maxHash = 0;
  // 暂存最高分对应的节点号，空成员列表会保留默认值。
  flat::NodeId owner{};
  // 即使已有最高分，只要有成员缺少节点号就放弃本次分配。
  bool hasEmptyNodeId = false;
  // 每个副本的宿主节点都参与同一条链的归属选择。
  for (const auto &target : targets) {
    // 从目标详情读取节点归属，依赖路由中存在该目标。
    auto targetInfo = routingInfo.getTarget(target.targetId);
    // 已分配节点的目标才能计算候选分数。
    if (targetInfo->nodeId) {
      // 将链号纳入哈希，使相同节点集合上的不同链可以分给不同节点。
      auto hash = folly::hash::hash_combine(chainId, targetInfo->nodeId);
      // 分数相同时由遍历顺序靠后的候选替换先前节点。
      if (hash >= maxHash) {
        // 保存当前最高分作为下一轮比较基准。
        maxHash = hash;
        // 同步保存得分所对应的存储节点。
        owner = *targetInfo->nodeId;
      }
    } else {
      // 标记候选集合不完整，后续即使遇到有效节点也不会清除此标志。
      hasEmptyNodeId = true;
    }
  }
  // 有成员缺少节点号才返回空值，空链则返回装有默认节点号的可选值。
  return hasEmptyNodeId ? std::nullopt : std::optional<flat::NodeId>(owner);
}

// 将一页按时间排列的源块元数据转成有序任务，提交和等待由扫描器承担。
std::vector<std::shared_ptr<JobInfo>> EcWorkerOperatorImpl::getEncodeTasks(const storage::ChunkMetaVector &metas,
                                                                           const flat::CrEcMappingInfo &crEcMapping,
                                                                           flat::ChainId chainId,
                                                                           uint32_t groupIdx,
                                                                           int maxQueue) {
  // 只统计达到长度门槛并已生成任务的条目。
  int actualQueued = 0;
  // 任务信息由扫描器和执行器回调共享，以便等待后检查结果。
  std::vector<std::shared_ptr<JobInfo>> jobs;
  // 保持列举顺序，后续据此识别连续成功的任务前缀。
  for (auto &meta : metas) {
    // 块长度达到最小转换字节数才占用本链配额。
    if (meta.length >= config_.ec_convert().min_convert_size()) {
      // 新任务默认尚未成功，只有执行结束回调才会改写结果。
      auto info = std::make_shared<JobInfo>();
      // 源链号与块号共同构成执行器去重键。
      info->chainId = chainId;
      // 沿用源块标识，编码时按此标识读回 CR 数据。
      info->chunkId = meta.chunkId;
      // 指定分片落入的 EC 链表。
      info->ecTableId = crEcMapping.ecChainTableId;
      // 固定扫描所依据的表版本，使执行时按该版解析分片。
      info->ecTableVersion = crEcMapping.ecChainTableVersion;
      // 把组号换算为表内起始位置，组宽含数据和校验分片。
      info->ecChainStart = groupIdx * crEcMapping.getEcGroupSize();
      // 传递编码算法与分片参数给 EcTask 构造编码请求。
      info->encodingArgs = crEcMapping.encodingArgs;
      // 列举所得的块时间戳只用于推进进度，客户端按块号重读数据，提交时匹配重读所得的标签。
      info->timestamp = meta.timestamp;
      // 将共享指针移入当前页任务序列，尚未提交给线程池。
      jobs.push_back(std::move(info));
      // 合格任务才消耗本页可用名额。
      actualQueued++;
      // 调用方传入剩余额度，达到上限即停止取本页条目。
      if (actualQueued == maxQueue) break;
    } else {
      // 小块只记跳过次数，不生成任务或独立推进成功时间。
      ecEncodeSmallChunkCount.addSample(1);
    }
  }
  // 返回候选任务，执行器仍可能因队满或重复而拒绝。
  return jobs;
}

// 为转换扫描选出本机负责的源链，并保留其目标分片组号。
std::vector<std::pair<flat::ChainId, uint32_t>> EcWorkerOperatorImpl::getEcChains(
    const flat::RoutingInfo &routingInfo,
    const flat::CrEcMappingInfo &crEcMapping) {
  // 每项同时携带源链编号和从零开始的组号。
  std::vector<std::pair<flat::ChainId, uint32_t>> chainIds;
  // 按映射版本读取 CR 表，此处依赖表存在且组宽非零。
  auto chainTable = routingInfo.getChainTable(crEcMapping.crChainTableId, crEcMapping.crChainTableVersion);
  // 固定组内位置后跨组遍历，逐轮覆盖各组的同一槽位。
  for (uint32_t inGroupIdx = 0; inGroupIdx < crEcMapping.crGroupSize; inGroupIdx++) {
    // 只处理能组成完整 CR 组的表项。
    for (uint32_t groupIdx = 0; groupIdx < chainTable->chains.size() / crEcMapping.crGroupSize; groupIdx++) {
      // 将组号和组内偏移还原为源链表下标。
      auto chainId = chainTable->chains[groupIdx * crEcMapping.crGroupSize + inGroupIdx];
      // 按所有副本的节点归属计算这条链的负责人。
      auto owner = getOwnerForCrChain(routingInfo, chainId);
      // 节点信息完整且选中本机对应的存储节点才纳入扫描。
      if (owner && *owner == toStorageNodeId(getNodeId())) {
        // 保留组号供可用性预检与编码任务计算相同的分片起点。
        chainIds.push_back(std::make_pair(chainId, groupIdx));
      }
    }
  }
  // 返回仍需检查源链和目标链可用性的本地候选。
  return chainIds;
}

// 为逐链完整性检查构造源链及其应覆盖的全部分片链。
std::vector<std::pair<flat::ChainId, std::vector<flat::ChainId>>> EcWorkerOperatorImpl::getCrEcChainGroups(
    const flat::RoutingInfo &routingInfo,
    const flat::CrEcMappingInfo &crEcMapping) {
  // 每条本地源链持有自己的目标链列表，供分页检查复用。
  std::vector<std::pair<flat::ChainId, std::vector<flat::ChainId>>> chainGroups;
  // 从指定版本的源表确定分组和源链位置。
  auto chainTable = routingInfo.getChainTable(crEcMapping.crChainTableId, crEcMapping.crChainTableVersion);
  // 从配对版本的目标表提取连续分片段。
  auto ecChainTable = routingInfo.getChainTable(crEcMapping.ecChainTableId, crEcMapping.ecChainTableVersion);
  // EC chains of a CR group are a contiguous segment [g*ecGroupSize, (g+1)*ecGroupSize) of the
  // EC chain table: wrap-around must never happen. Blob.h getECChains
  // %-wraps as defense, so an EC chain table too small for the last group would silently yield a
  // different chain set than the one encode used — fail loudly instead of scanning the wrong set.
  // 任一链表缺失都会触发致命日志，不能继续推导校验范围。
  XLOGF_IF(FATAL,
           chainTable == nullptr || ecChainTable == nullptr,
           "getCrEcChainGroups: missing chain table for crEcMapping (cr {}@{}, ec {}@{})",
           crEcMapping.crChainTableId,
           crEcMapping.crChainTableVersion,
           crEcMapping.ecChainTableId,
           crEcMapping.ecChainTableVersion);
  // 目标段长度为数据分片数与校验分片数之和。
  auto ecGroupSize = crEcMapping.getEcGroupSize();
  // 按源组宽计算完整组数，依赖配置的组宽非零。
  auto numGroups = chainTable->chains.size() / crEcMapping.crGroupSize;
  // 目标表必须一次容纳全部组，否则终止以免绕回表头检查错误的链。
  XLOGF_IF(FATAL,
           numGroups * ecGroupSize > ecChainTable->chains.size(),
           "getCrEcChainGroups: crEcMapping (cr {}@{}, ec {}@{}) EC chain table has {} chains, too small for {} CR "
           "groups x ecGroupSize {}",
           crEcMapping.crChainTableId,
           crEcMapping.crChainTableVersion,
           crEcMapping.ecChainTableId,
           crEcMapping.ecChainTableVersion,
           ecChainTable->chains.size(),
           numGroups,
           ecGroupSize);
  // 按与转换扫描相同的组内位置顺序枚举源链。
  for (uint32_t inGroupIdx = 0; inGroupIdx < crEcMapping.crGroupSize; inGroupIdx++) {
    // 每个完整源组都对应一段独立的目标链区间。
    for (uint32_t groupIdx = 0; groupIdx < numGroups; groupIdx++) {
      // 由组号和偏移从源表取得当前 CR 链。
      auto chainId = chainTable->chains[groupIdx * crEcMapping.crGroupSize + inGroupIdx];
      // 校验与转换共用相同的哈希归属规则。
      auto owner = getOwnerForCrChain(routingInfo, chainId);
      // 仅为本机拥有的源链复制分片列表。
      if (owner && *owner == toStorageNodeId(getNodeId())) {
        // 组宽乘以组号得到本组第一个分片在目标表中的下标。
        auto ecStartIdx = groupIdx * ecGroupSize;
        // 下一组的首位置恰为本组不包含的末端。
        auto ecEndIdx = (groupIdx + 1) * ecGroupSize;
        // 从已验证容量的目标表连续复制整组链号。
        std::vector<flat::ChainId> ecChainIds(ecChainTable->chains.begin() + ecStartIdx,
                                              ecChainTable->chains.begin() + ecEndIdx);
        // 按源链保存目标集合，避免每页重新解析分组。
        chainGroups.emplace_back(chainId, std::move(ecChainIds));
      }
    }
  }
  // 将配对结果交给校验扫描逐链消费。
  return chainGroups;
}

// 从链的成功时间起抽样统计 CR 块，供流控调整本轮配额。
CoTryTask<EcWorkerOperatorImpl::ChainStats> EcWorkerOperatorImpl::getStats(flat::ChainId chainId) {
  // 依赖服务端配置的 Blob 客户端实现，借用其按时间列举的接口。
  auto storageClient = reinterpret_cast<storage::client::blob::StorageClientBlobImpl *>(getStorageClient().get());

  // 与转换共用成功进度，但统计本身不推进进度。
  auto startTime = tracker_[chainId].getSuccessTime();
  // 抽样不检查转换年龄和最小字节数，近期写入的块和小块都可能影响配额。
  auto range = storage::TimestampRange{startTime, UtcTime::max()};
  // 分别跟踪剩余样本额度、实际样本总数和晚于比较基准的数量。
  int64_t maxChunksToScan = config_.ec_convert().flow_control_scan(), scanned = 0, numNewChunks = 0;
  // 局部页尾时间只在本次调用内赋值，没有写回逐链基准表。
  UtcTime lastTimestamp;

  // 持续翻页，直到用完样本额度或客户端不再提供续页范围。
  while (true) {
    // 每页最多请求五百一十二项，最后一页再按剩余额度截取。
    auto op = storageClient->createListCRChunksByTimestampOp(chainId, range, 512);
    // 用工作节点存储身份等待此链的一次列举，结果写回操作对象。
    auto res = co_await storageClient->listChunks({&op, 1}, storageUserInfo_);
    // 批量调用或单项失败都会放弃本次统计，不使用部分样本。
    if (res.hasError() || op.failure()) {
      XLOGF(ERR, "error while scan (op): {}", op.status());
      // 以单项状态返回错误，外层保留原先的单链上限。
      co_return makeError(op.status());
    }
    // 客户端过滤非数据块后可能得到空页，空页仍需检查续页游标。
    if (!op.result.chunkMetaVec.empty()) {
      // 按剩余额度截取本页末下标，此计算依赖扫描额度为正。
      auto idx = std::min((int64_t)op.result.chunkMetaVec.size(), maxChunksToScan) - 1;
      // 仅遍历本页落在样本预算内的前缀。
      for (int k = 0; k <= idx; k++) {
        // 基准表只按链取默认值，时间戳大于纪元零点的同一块可在多轮样本中重复计为新增。
        if (op.result.chunkMetaVec[k].timestamp > lastTimestamp_[chainId]) {
          // 同一条链的各页共用新增计数。
          numNewChunks++;
        }
      }
      // 记录最后计入样本的时间，此赋值不会改变下一轮比较基准。
      lastTimestamp = op.result.chunkMetaVec[idx].timestamp;
      // 按实际计入的条目数扣减预算，而非按请求页长扣减。
      maxChunksToScan -= idx + 1;
      // 将相同数量计入该链的积压样本。
      scanned += idx + 1;
    }
    // 样本已满时即使有续页也停止统计。
    if (maxChunksToScan <= 0) {
      // 保留已收集的有限样本用于估算。
      break;
    }
    // 续页由底层在过滤非数据块之前生成，不能据当前页是否为空决定结束。
    if (op.nextTimestampRange) {
      // 沿用页尾时间和块号，避免漏掉相同时间戳下的后续块。
      range = *op.nextTimestampRange;
    } else {
      // 没有后续范围时以实际取得的样本结算。
      break;
    }
  }

  // 将两种计数一起返回，供外层按不同权重计算。
  ChainStats stats;
  // 积压数受抽样上限约束，未必等于链上全部待转块数。
  stats.remainChunks = scanned;
  // 新增数是样本内通过时间比较的子集。
  stats.newChunks = numNewChunks;
  // 仅完整结束本次抽样后才向扫描器提供统计。
  co_return stats;
}

// 按映射和链筛选旧块并并发编码，批次结束后逐链推进成功时间。
CoTask<void> EcWorkerOperatorImpl::scanEcTaskSync() {
  // 此开关只控制转换扫描，其他三个后台任务独立调度。
  if (!config_.ec_convert().enable_scan()) {
    // 本轮不列举也不提交，运行器仍可按间隔再次调用。
    co_return;
  }
  // 在一个扫描间隔内随机延迟，错开各工作节点的列举请求。
  co_await folly::coro::sleep(
      std::chrono::milliseconds(folly::Random::rand32(0, config_.ec_convert().chunk_scan_interval().asMs().count())));
  XLOGF(INFO, "start scanEcTask");
  // 取得运行器传入的取消令牌，供各轮循环在停机时提前退出。
  const auto &cancelToken = co_await folly::coro::co_current_cancellation_token;
  // 借用服务端保留的 Blob 客户端，按时间列举时由它过滤非数据块。
  auto storageClient = reinterpret_cast<storage::client::blob::StorageClientBlobImpl *>(getStorageClient().get());
  // 全轮按同一份路由计算映射、归属及预检结果。
  auto routingInfo = getMgmtdClient()->getRoutingInfo()->raw();
  // 所有映射共用本轮任务上限，另计进入配额计算的链数。
  int queued = 0, expectedQueue = config_.ec_convert().queue_batch_size(), chainCount = 0;
  // 汇总流控样本，未开启流控时两项保持零。
  int64_t remainBlobCount = 0, newBlobCount = 0;
  // 按源链保留提交顺序，执行完成顺序不会改变后续进度判断。
  robin_hood::unordered_map<flat::ChainId, std::vector<std::shared_ptr<JobInfo>>> chainJobs;
  // 本轮固定一份允许转换的映射编号列表。
  auto convertMappingIds = config_.ec_convert().convert_mapping_ids();
  // 逐个处理路由中注册的源表与目标表映射。
  for (auto &[_, crEcMapping] : routingInfo->crEcMappings) {
    // 空白名单或未列出的映射都不能触发编码。
    if (!ecConvertMappingEnabled(convertMappingIds, crEcMapping.crEcMappingId)) {
      XLOGF(INFO, "skip EC encode for mapping {}: not in convert_mapping_ids", crEcMapping.crEcMappingId);
      // 跳过整个映射，不为其创建进度或消耗配额。
      continue;
    }
    // 先按哈希归属缩小到本机负责的源链。
    auto chainIds = getEcChains(*routingInfo, crEcMapping);
    // 组号仅在当前映射内有效，缓存不跨映射复用。
    robin_hood::unordered_map<uint32_t, bool> groupAvailable;
    // 单独收集源链和目标组都可用的候选。
    std::vector<std::pair<flat::ChainId, uint32_t>> availableChainIds;
    // 以本地候选数作为筛选结果的容量上界。
    availableChainIds.reserve(chainIds.size());
    // 同组的多条源链共享目标链预检，但各自检查源副本。
    for (auto &[chainId, groupIdx] : chainIds) {
      // 首次遇到组号才插入占位值，已有组直接复用之前的结论。
      auto [it, inserted] = groupAvailable.try_emplace(groupIdx, true);
      // 每个目标组在本轮路由中只解析一次。
      if (inserted) {
        // 找出阻塞整组的首条目标链，无法解析时返回零号。
        auto unavailableEcChain = getUnavailableEcChain(*routingInfo, crEcMapping, groupIdx);
        // 只有未返回阻塞链号才把该组标为可用。
        it->second = !unavailableEcChain.has_value();
        // 记录首次发现的组级阻塞原因，后续同组源链只累计跳过次数。
        if (unavailableEcChain) {
          XLOGF(INFO,
                "skip EC encode for mapping {}, group {}, unavailable EC chain {}",
                crEcMapping.crEcMappingId,
                groupIdx,
                *unavailableEcChain);
        }
      }
      // 任意目标分片链不可用都会排除本组当前源链。
      if (!it->second) {
        // 统计单位为受影响的源链，而非不可用的分片数。
        ecEncodeUnavailableChainCount.addSample(1);
      // 目标组通过后还要确认本条源链有心跳连通的服务副本。
      } else if (!ecEncodeSourceChainAvailable(*routingInfo, chainId)) {
        XLOGF(INFO,
              "skip EC encode for mapping {}, group {}, source chain {}: no serving target on a "
              "heartbeat-connected node",
              crEcMapping.crEcMappingId,
              groupIdx,
              chainId);
        // 源链无可用副本也计入跳过数，不影响同组其他链。
        ecEncodeUnavailableChainCount.addSample(1);
      } else {
        // 两端预检均通过才保留链号和编码组号。
        availableChainIds.push_back({chainId, groupIdx});
      }
    }
    // 后续流控和列举只遍历预检通过的集合。
    chainIds = std::move(availableChainIds);
    // Avoid favoring the same chains when the scan's queue budget is exhausted.
    // 随机打乱本映射的链顺序，减少有限配额长期偏向前部链的机会。
    std::shuffle(chainIds.begin(), chainIds.end(), folly::ThreadLocalPRNG{});

    // 在流控抽样前为每条候选链准备内存进度。
    for (auto &[chainId, _] : chainIds) {
      // 停机时退出整轮，先前映射已提交的任务由执行器收尾。
      if (cancelToken.isCancellationRequested()) co_return;
      // 已存在的跟踪器保留上轮成功时间，新链从纪元零点开始。
      tracker_.try_emplace(chainId);
    }

    // 按源链缓存本轮最多允许生成的任务数。
    robin_hood::unordered_map<flat::ChainId, int> maxConvertMap;
    // 逐链计算额度，避免将某条链的流控结果用于其他链。
    for (auto &[chainId, _] : chainIds) {
      // 已收到取消请求时不再发起新的采样。
      if (cancelToken.isCancellationRequested()) co_return;
      // 默认采用单链配置上限，关闭流控或统计失败都保留该值。
      maxConvertMap[chainId] = config_.ec_convert().max_queue_per_chain();
      // 仅开启流控时才额外列举近期和历史块。
      if (config_.ec_convert().flow_control()) {
        // 等待当前链的有限样本统计，失败不会中止本轮扫描。
        auto statRes = co_await getStats(chainId);
        // 只用有效样本修订额度，忽略失败时已读取的部分页面。
        if (statRes.hasValue()) {
          // 跨映射累积实际抽样到的块数。
          remainBlobCount += statRes->remainChunks;
          // 单独汇总晚于比较时间的样本数。
          newBlobCount += statRes->newChunks;
          // 用加权积压减去加权新增，转成整数后将负值截为零。
          int expectedConvert =
              std::max(0,
                       (int)(config_.ec_convert().flow_control_remain_coeff() * statRes->remainChunks -
                             config_.ec_convert().flow_control_new_coeff() * statRes->newChunks));
          // 即使积压很高也不能突破配置的单链上限。
          int maxConvert = std::min(config_.ec_convert().max_queue_per_chain(), expectedConvert);
          // 保存该链本轮额度，零额度会阻止后续发起列举。
          maxConvertMap[chainId] = maxConvert;
        }
      }
    }
    // 此处统计计算过额度的链，包含额度为零或没有合格块的链。
    chainCount += maxConvertMap.size();

    // 每个映射只算一次列举截止时间，任务执行时不会用它复查重读数据的年龄。
    UtcTime end = UtcTime::now() - config_.ec_convert().convert_older_than();
    // 依次让打乱后的源链从本轮共享余额领取名额。
    for (auto &[chainId, groupIdx] : chainIds) {
      // 取消时直接离开扫描，未执行本轮末尾的进度更新。
      if (cancelToken.isCancellationRequested()) co_return;
      // 从已连续成功的时间开始，跨轮不会保留页尾块号。
      auto startTime = tracker_[chainId].getSuccessTime();
      // 成功时间已到达截止点时没有可扫描的时间区间。
      if (startTime >= end) continue;
      // 按左闭右开时间范围从旧到新列举，起点同时间戳的块可再次出现。
      auto range = storage::TimestampRange{startTime, end};

      // 单链计划量同时受全局剩余额度和本链流控额度限制。
      int chainQueued = 0, expectedChainQueue = std::min(expectedQueue - queued, maxConvertMap[chainId]);
      // 在当前源链上逐页取任务，页间累计已用名额。
      while (true) {
        // 每次翻页前检查取消，已提交任务的回调仍持有任务信息。
        if (cancelToken.isCancellationRequested()) co_return;
        // 用本链计划量扣除之前各页生成的任务数。
        auto maxQueue = expectedChainQueue - chainQueued;
        // 页长不超过列举配置和当前剩余任务名额。
        auto batchSize = std::min(config_.ec_convert().list_cr_chunks_batch_size(), maxQueue);
        // 无额度时不发送空请求。
        if (batchSize == 0) break;
        // 按本页时间范围和条目上限构造源链查询。
        auto op = storageClient->createListCRChunksByTimestampOp(chainId, range, batchSize);
        // 等待客户端列举并筛掉非数据块，续页信息仍来自过滤前的页尾。
        auto res = co_await storageClient->listChunks({&op, 1}, storageUserInfo_);
        // 批次或单链失败只中止这条链的后续分页。
        if (res.hasError() || op.failure()) {
          XLOGF(ERR, "error while scan (op): {}", op.status());
          // 已提交的前几页仍参与本轮等待和进度结算。
          break;
        } else {
          // 过滤小块并填入当前组的表版本、分片起点和编码参数。
          auto jobs = getEncodeTasks(op.result.chunkMetaVec, crEcMapping, chainId, groupIdx, maxQueue);
          // 原始页可能全是非数据块或小块，任务列表为空也要在下方检查续页游标。
          if (!jobs.empty()) {
            // 按扫描顺序尝试提交，各任务实际执行可以并发。
            for (const auto &job : jobs) {
              // submit 只等登记和调度，EcTask 退出时才通过回调写回这份共享记录。
              auto submitResult = co_await ecExecutor_->submit(this, job);
              // 停机、队列满或链与块组合重复都可能导致提交被拒。
              if (UNLIKELY(!submitResult)) {
                // 这里只计失败，未获回调的任务保留默认失败状态。
                ecEncodeSubmitFailCount.addSample(1);
              }
            }
            // 按生成数扣减配额，提交失败也占用本轮名额。
            chainQueued += jobs.size();
            // 追加整页共享指针，保留失败位置供批次结束后判断进度边界。
            chainJobs[chainId].insert(chainJobs[chainId].end(),
                                      std::make_move_iterator(jobs.begin()),
                                      std::make_move_iterator(jobs.end()));
          }
          // 达到单链计划量或服务端已无后续范围时结束本链。
          if (chainQueued == expectedChainQueue || !op.nextTimestampRange) break;
          // 使用客户端给出的复合游标继续，不能从过滤后的任务列表推算。
          range = *op.nextTimestampRange;
        }
      }
      // 以源链号区分实际尝试量和计划量。
      monitor::TagSet tag{{monitor::TagKey::kTag, std::to_string(chainId)}};
      // 在等待执行结果之前上报生成数，不能据此判断成功数量。
      ecEncodeEncodedBlobCount.getRecoderWithTag(tag)->set(chainQueued);
      // 同时记录本链受全局余额约束后的计划量。
      ecEncodeExpectedBlobCount.getRecoderWithTag(tag)->set(expectedChainQueue);
      // 将本链尝试量计入跨映射共享的已用配额。
      queued += chainQueued;
      // 全局名额耗尽时停止当前映射的链循环。
      if (queued == expectedQueue) {
        // 外层仍会访问后续映射，但剩余名额已为零。
        break;
      }
    }
  }

  // 执行器在锁内取走已登记的任务，再在锁外等各任务结束，join 不汇总编码错误。
  ecExecutor_->join();
  // 任务回调已写回结果，逐链独立计算可推进的时间。
  for (const auto &[chainId, chainJobVec] : chainJobs) {
    // 按提交顺序检查，避免先完成的后续任务把进度推进到失败块之后。
    for (const auto &jobInfo : chainJobVec) {
      // 客户端重读时若源数据已消失也会回报成功，进度推进不代表本次写出了新分片。
      if (jobInfo->success) {
        // 跟踪器只接受更大的时间戳，重启后不会从持久化存储恢复。
        tracker_[chainId].updateSuccessTime(jobInfo->timestamp);
      } else {
        // 提交被拒或编码失败都截断本链进度，下次列举仍包含成功时间戳下的候选块。
        break;
      }
    }
  }

  // 发布本轮成功抽样的积压总量。
  ecEncodeRemainBlobCount.set(remainBlobCount);
  // 发布同一批样本中符合新增条件的总量。
  ecEncodeNewBlobCount.set(newBlobCount);
  // 汇报各映射参与配额计算的源链数。
  ecEncodeChainCount.set(chainCount);
  // 汇报生成并尝试提交的任务数，实际成功另由逐项回调判定。
  ecEncodeBlobCount.set(queued);
  XLOGF(INFO, "end scanEcTask, queued {}, expected {}", queued, expectedQueue);
  // 此轮进度和计数已结算，控制权交回周期运行器。
  co_return;
}

// 依据心跳连通节点上的最大目标号为每条源链选出回收负责人。
std::vector<flat::ChainId> EcWorkerOperatorImpl::getGcChains(const flat::RoutingInfo &routingInfo,
                                                             const flat::CrEcMappingInfo &crEcMapping) {
  // 收集本次路由下归本机负责的 CR 链号。
  std::vector<flat::ChainId> chainIds;
  // 回收记录位于源链，先按映射的源表版本枚举。
  auto chainTable = routingInfo.getChainTable(crEcMapping.crChainTableId, crEcMapping.crChainTableVersion);
  // 路由尚未提供对应版本时无法分配回收任务。
  if (chainTable == nullptr) {
    // 返回空集合，仅跳过这个映射。
    return chainIds;
  }

  // 依次为表中的每条链选择一个目标作为归属依据。
  for (auto chainId : chainTable->chains) {
    // 取链成员列表，回收分工不沿用转换的哈希规则。
    auto chainInfo = routingInfo.getChain(chainId);
    // 表中链号在当前路由没有对应链记录时跳过。
    if (chainInfo == nullptr) {
      // 继续检查其他链，不中断整个映射。
      continue;
    }

    // 每条链从零开始，零表示还没有有效的胜出目标。
    uint64_t maxTargetId = 0;
    // 在全体成员中比较目标号，此处不按目标公开状态筛选。
    for (const auto &target : chainInfo->targets) {
      // 从目标详情读取宿主，依赖路由包含对应目标记录。
      auto targetInfo = routingInfo.getTarget(target.targetId);
      // 未分配节点的成员不参与本轮回收分工。
      if (targetInfo->nodeId) {
        // 按宿主编号取得节点记录以判断心跳状态。
        auto nodeInfo = routingInfo.getNode(*targetInfo->nodeId);
        // 仅心跳连通的宿主有资格承担回收。
        if (nodeInfo->status == flat::NodeStatus::HEARTBEAT_CONNECTED) {
          // 比较的是目标编号，与节点编号的大小无关。
          maxTargetId = std::max(maxTargetId, uint64_t(target.targetId));
        }
      }
    }
    // 没有选出非零目标时本轮不为这条链安排回收。
    if (maxTargetId != 0) {
      // 回查最大编号目标所在的存储节点。
      auto target = routingInfo.getTarget(flat::TargetId(maxTargetId));
      // 只有该节点对应的工作节点才将此链加入扫描。
      if (target->nodeId.has_value() && target->nodeId.value() == toStorageNodeId(getNodeId())) {
        // 记录源链号，具体 Blob 的分片可用性留待取回回收记录后检查。
        chainIds.push_back(chainId);
      }
    }
  }

  // 返回本机应尝试列举的源链集合。
  return chainIds;
}

// 先按 Blob 编号分页列举回收记录，再按记录年龄筛选交给客户端清理的条目。
CoTask<void> EcWorkerOperatorImpl::scanGc() {
  // 在回收间隔内随机错开各工作节点的首批请求。
  co_await folly::coro::sleep(
      std::chrono::milliseconds(folly::Random::rand32(0, config_.ec_convert().gc_scan_interval().asMs().count())));
  XLOGF(INFO, "start scanGc");
  // 使用运行器的取消令牌，在页与页之间响应停机。
  const auto &cancelToken = co_await folly::coro::co_current_cancellation_token;
  // 复用服务端 Blob 客户端的回收记录列举与批量删除接口。
  auto storageClient = reinterpret_cast<storage::client::blob::StorageClientBlobImpl *>(getStorageClient().get());
  // 固定整轮用于回收分工和依赖检查的路由版本。
  auto routingInfo = getMgmtdClient()->getRoutingInfo()->raw();
  // 回收遍历全部映射，避免停转后遗留的历史记录无人清理。
  for (auto &[_, crEcMapping] : routingInfo->crEcMappings) {
    // 普通记录必须早于此截止时间才能开始回收。
    UtcTime end = UtcTime::now() - config_.ec_convert().gc_older_than();
    // 已启动记录还可按另一阈值入选，startGC 改写标志和标签时保留记录创建时间。
    UtcTime startedEnd = UtcTime::now() - config_.ec_convert().gc_started_older_than();

    // 按连通节点上的最大目标号选出归本机扫描的源链。
    auto chainIds = getGcChains(*routingInfo, crEcMapping);
    // 每条源链独立分页，某链列举失败不影响下一条链。
    for (auto chainId : chainIds) {
      // 有回收负责人并不代表源链仍有服务中的目标，列举前再次筛选。
      if (!storage::client::blob::chainAvailable(*routingInfo, chainId)) {
        XLOGF(INFO, "skip GC scan of chain {}: chain is not serving", chainId);
        // 无法列举时按整条链计一次跳过。
        ecGcUnavailableChainSkipCount.addSample(1);
        // 留给后续扫描按新路由重新判断。
        continue;
      }
      // 跨页累计本链因依赖不可用而未提交的记录数。
      size_t skippedBlobs = 0;
      // 保存最后一次阻塞的链号作为汇总日志样例。
      std::optional<flat::ChainId> lastUnservingChain;
      // 从完整 Blob 编号范围开始，每页请求上限为一千零二十四项。
      std::optional range = storage::ChunkIdRange{storage::client::blob::blobIdRange().first,
                                                  storage::client::blob::blobIdRange().second,
                                                  1024};
      // 用可选范围控制翻页，客户端不再提供下一范围时结束。
      while (range) {
        // 停机时不再发起下一页，未清除的记录可在以后重新列举。
        if (cancelToken.isCancellationRequested()) co_return;
        // 将源链、当前起止编号和页长封装成回收记录查询。
        auto listOp =
            storageClient->createListGCInfos(chainId, range->begin, range->end, range->maxNumChunkIdsToProcess);
        // 等待本页记录和下一页范围写入查询对象。
        auto listRes = co_await storageClient->listGCInfos({&listOp, 1}, storageUserInfo_);
        // 批次调用失败时没有可依赖的分页结果。
        if (listRes.hasError()) {
          XLOGF(ERR, "error while list GC (res): {}", listRes.error());
          // 放弃当前链后续页面，下轮从完整范围重扫。
          break;
        // 即使批次调用成功，也要检查该链操作自身的状态。
        } else if (listOp.failure()) {
          XLOGF(ERR, "error while list GC (op): {}", listOp.status());
          // 单链失败同样不能解引用结果取得续页范围。
          break;
        } else {
          // 每页独立收集可提交的回收操作。
          std::vector<storage::client::blob::GCIO> gcios;
          // 每条记录可能引用不同版本的分片布局，需分别判断。
          for (auto &gcInfo : listOp.result->gcInfos) {
            // Entries with started=true are leftovers of an interrupted/failed GC: the protection
            // window has already elapsed (startGC only runs after it), so wait only the shorter
            // gc_started_older_than window before retrying. Entries with started=false still need
            // to wait out the gc_older_than window.
            // 未启动记录必须早于普通截止点，已启动记录只需严格早于两个截止点中的任意一个。
            if ((gcInfo.gcInfo.started && gcInfo.gcInfo.timestamp < startedEnd) || gcInfo.gcInfo.timestamp < end) {
              // 按记录还原并预检源链及全部分片链，减少对已删除分片的重复条件删除。
              if (auto unserving = getUnservingGcChain(*routingInfo, chainId, gcInfo.gcInfo)) {
                // 按被阻塞的 Blob 数量累计，避免把一次失败重复计入多个分片。
                ++skippedBlobs;
                // 同步保留阻塞链号，零号表示布局无法解析。
                lastUnservingChain = unserving;
                // 本轮保留该记录，继续判断同页其他 Blob。
                continue;
              }
              // 携带原记录的布局和条件删除标识，供客户端开始或续做回收。
              auto gcOp = storageClient->createGCIO(chainId, gcInfo.blobId, gcInfo.gcInfo);
              // 将操作加入本页批次，实际结果稍后写回此数组。
              gcios.push_back(gcOp);
              // 提交前记录一次回收尝试，事件不能作为分片已删除的凭据。
              appendTraceLog(EcWorkerEventTrace{
                  // 事件关联发起扫描的工作节点。
                  .nodeId = getNodeId(),
                  // 区分回收尝试和编码任务产生的事件。
                  .eventType = EventType::GC,
                  // 记录持有回收标记的源链号。
                  .chainId = chainId,
                  // 用原 Blob 标识关联后续的分片清理。
                  .blobId = gcInfo.blobId,
              });
            }
          }
          // 全页都未到期或被阻塞时无需发送回收请求。
          if (!gcios.empty()) {
            // 客户端先删分片再按标签清除记录，事务重试时重读记录，若已消失则直接返回成功。
            auto gcRes = co_await storageClient->batchGC({gcios.begin(), gcios.end()}, storageUserInfo_);
            // 批次错误只记录日志，下一页仍按已成功的列举结果推进。
            if (gcRes.hasError()) {
              XLOGF(ERR, "error while GC (res): {}", gcRes.error());
            } else {
              // 批次调用完成后逐项核对，允许同页操作结果不同。
              for (auto &gcio : gcios) {
                // 单项失败不阻塞其他记录，未清除的标记可供后续扫描重试。
                if (gcio.failure()) {
                  XLOGF(ERR, "error while GC (op): {}", gcio.status());
                }
              }
            }
          }
        }
        // 翻页只依赖列举结果，删除失败不会让当前页陷入循环。
        range = listOp.result->nextRange;
      }
      // 只有发生过跳过时才有可解引用的阻塞链样例。
      if (skippedBlobs != 0) {
        XLOGF(INFO,
              "skip GC of {} blobs on chain {}: chains not serving, e.g. {}",
              skippedBlobs,
              chainId,
              *lastUnservingChain);
        // 按该源链跨页跳过的记录总数补记计数。
        ecGcUnavailableChainSkipCount.addSample(skippedBlobs);
      }
    }
  }
  // 所有可遍历的源链已处理，未到期和失败记录留给后续轮次。
  co_return;
}

// 逐页对照源链元数据与分片链，区分已确认损坏和证据不足的 Blob。
CoTask<void> EcWorkerOperatorImpl::validateBlob() {
  XLOGF(INFO, "start validateBlob");
  // 在每页发起前检查运行器取消信号。
  const auto &cancelToken = co_await folly::coro::co_current_cancellation_token;
  // 借用 Blob 客户端核对分片标识，多链模式还会合并数据分片的 CRC 与元数据比对。
  auto storageClient = reinterpret_cast<storage::client::blob::StorageClientBlobImpl *>(getStorageClient().get());
  // 用同一份路由确定每个映射的源链归属与预期分片集合。
  auto routingInfo = getMgmtdClient()->getRoutingInfo()->raw();
  // 每轮先清除损坏标记，发现任一损坏时再置一。
  ecValidateErrorChunksCount.set(0);
  // 上轮未核实数量不计入本轮。
  ecValidateUnverifiedChunksCount.set(0);
  // 跨所有映射累计尚无完整结论的 Blob 数。
  uint64_t totalUnverifiedChunks = 0;
  // 即使映射没有开启新转换，已有分片仍需检查。
  for (auto &[_, crEcMapping] : routingInfo->crEcMappings) {
    // 按源链配齐同组分片链，供客户端核对实际布局。
    auto chainGroups = getCrEcChainGroups(*routingInfo, crEcMapping);
    // 剩余链数只针对当前映射内本机负责的部分。
    auto remainingChains = chainGroups.size();
    // 在首条链开始前发布本映射的初始工作量。
    ecValidateRemainingChainsCount.set(remainingChains);
    // 同一源链各页复用这组目标链，并独立判断覆盖是否完整。
    for (auto &[crChainId, ecChainIds] : chainGroups) {
      // 当前链已分类的总数包含正常、损坏及未核实三类。
      uint64_t processedChunks = 0;
      // 即使各页均成功返回，只要本链仍有未核实项就不能刷新完整检查时间。
      uint64_t unverifiedChunks = 0;
      // 按页累加明确损坏的条目，供完整检查日志汇总。
      uint64_t corruptChunks = 0;
      // 跨页去重列举失败的分片链号，便于定位检查缺口。
      std::set<flat::ChainId> failedEcChains;
      // The chain counts as fully checked only if every page succeeded and no blob was
      // left unverified this round.
      // 初始假定每页都能完成，单页操作错误会撤销该标志。
      bool allPagesChecked = true;
      // 取合法 Blob 编号边界，排除其他内部块的编号范围。
      auto range = storage::client::blob::blobIdRange();
      // 每条源链从完整范围重新开始，每页最多请求一百二十八项。
      auto blobIdRange = storage::ChunkIdRange{storage::ChunkId(range.first), storage::ChunkId(range.second), 128};
      // 换链时重置已处理数，避免沿用上一条链的进度。
      ecValidateProcessedChunksCount.set(processedChunks);
      // 重复请求当前链，直至没有续页或本链操作出错。
      while (true) {
        // 取消会直接结束本轮，未走完的链不会刷新完整检查时间。
        if (cancelToken.isCancellationRequested()) co_return;
        // 将源链、预期分片集合及本页编号范围交给同一个检查操作。
        auto checkOp = storageClient->createCheckBlobsOp(crChainId,
                                                         ecChainIds,
                                                         blobIdRange.begin,
                                                         blobIdRange.end,
                                                         blobIdRange.maxNumChunkIdsToProcess);
        // 等待客户端完成本页分类，批次返回值和单项结果分别检查。
        auto checkRes = co_await storageClient->batchCheckBlobs({&checkOp, 1}, storageUserInfo_);
        // 批量接口失败会中止整轮，保留前面已发布的进度。
        if (checkRes.hasError()) {
          // 按失败调用计一次，不计作已确认损坏。
          ecValidateCheckFailCount.addSample(1);
          XLOGF(ERR, "validateBlob checkBlobs res failed: {}", checkRes.error());
          // 直接返回运行器，不再处理后续链和映射。
          co_return;
        }
        // 单页操作失败只截断当前源链，其他链仍可继续校验。
        if (checkOp.result.hasError()) {
          // 单项失败与批次失败共用检查失败计数。
          ecValidateCheckFailCount.addSample(1);
          XLOGF(ERR, "validateBlob checkBlobs op failed: {}", checkOp.result.error());
          // 标记当前链覆盖不完整，即使已读页都能核实也不能更新时间。
          allPagesChecked = false;
          // 跳出本链分页循环，转入链级收尾。
          break;
        }
        // 对每条有明确损坏证据的记录分别输出诊断。
        for (auto &corrupt : checkOp.result->corruptBlobs) {
          // 该指标仅表示本轮发现过损坏，具体数量另行累加。
          ecValidateErrorChunksCount.set(1);
          // 损坏诊断使用 DFATAL，调试构建可能在此终止。
          XLOGF(DFATAL, "validateBlob found corruption!!! {}", corrupt.message);
        }
        // 累加已确认损坏的数量，不与未核实条目混算。
        corruptChunks += checkOp.result->corruptBlobs.size();
        // 合并本页未能列举的分片链号，同一链多页失败只保留一次。
        failedEcChains.insert(checkOp.result->failedEcChains.begin(), checkOp.result->failedEcChains.end());
        // 本链只要有一个 Blob 无法核实就不算完整覆盖。
        unverifiedChunks += checkOp.result->unverifiedBlobs.size();
        // 将同一批未核实条目纳入本轮跨链总数。
        totalUnverifiedChunks += checkOp.result->unverifiedBlobs.size();
        // Update the metric as the scan goes so an early exit (e.g. a failed
        // batchCheckBlobs) doesn't drop the counts accumulated so far.
        // 每页立即发布累计值，避免后续批次失败时丢失已有统计。
        ecValidateUnverifiedChunksCount.set(totalUnverifiedChunks);
        // 客户端把正常、损坏和未核实三类结果都计入处理量。
        processedChunks += checkOp.numProcessedChunks();
        // 对外展示当前源链的累计已处理条目数。
        ecValidateProcessedChunksCount.set(processedChunks);
        // 客户端若缩小了下一次查询范围，说明本链还有未扫描部分。
        if (checkOp.result->nextRange) {
          // 沿用客户端返回的范围边界，继续检查剩余编号。
          blobIdRange = *checkOp.result->nextRange;
        } else {
          // 没有续页才正常结束本链扫描。
          break;
        }
      }
      // 未核实条目或分片链列举失败均需告警，下一轮会重新扫描。
      if (unverifiedChunks > 0 || !failedEcChains.empty()) {
        XLOGF(WARN,
              "validateBlob crChain {} skipped {} unverified blobs this round (chain set mismatch, unresolvable blob "
              "chains, or failed to list ec chains [{}]), will rescan next round",
              crChainId,
              unverifiedChunks,
              fmt::join(failedEcChains.begin(), failedEcChains.end(), ","));
      }
      // 所有页成功且无未核实项就记为完整覆盖，损坏数和失败链集合不单独参与判定。
      if (allPagesChecked && unverifiedChunks == 0) {
        // 以完成整条链检查的时刻为准，不采用扫描启动时间。
        auto now = UtcTime::now();
        // 按源链号分别维护最近完整覆盖时间。
        monitor::TagSet tag{{monitor::TagKey::kTag, std::to_string(crChainId)}};
        // 以秒记录完成时刻，未完整检查的轮次保留原值。
        ecValidateLastFullCheckTime.getRecoderWithTag(tag)->set(now.toSeconds());
        XLOGF(INFO,
              "validateBlob crChain {} fully checked at {}: {} blobs, {} corrupt",
              crChainId,
              now,
              processedChunks,
              corruptChunks);
      }
      // 即使单页操作失败，本轮也已结束对该链的尝试。
      remainingChains--;
      // 发布当前映射还需尝试的本地源链数。
      ecValidateRemainingChainsCount.set(remainingChains);
    }
  }
  // 本轮检查结束，未核实项没有在此处触发修复写入。
  co_return;
}

}  // namespace hf3fs::ec_worker::server
