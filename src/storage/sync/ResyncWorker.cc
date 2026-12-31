#include "storage/sync/ResyncWorker.h"

#include <folly/ScopeGuard.h>
#include <folly/experimental/coro/Collect.h>

#include "common/monitor/Recorder.h"
#include "common/utils/Duration.h"
#include "common/utils/Result.h"
#include "common/utils/ZSTD.h"
#include "fbs/storage/Common.h"
#include "storage/event/Event.h"
#include "storage/service/Components.h"
#include "storage/update/UpdateJob.h"

namespace hf3fs::storage {
namespace {

// 汇总按链版本标记的同步尝试，校验工作器接管同步时也复用此记录器。
monitor::OperationRecorder resyncRecorder{"storage.resync", std::nullopt, /*recordErrorCode=*/true};
// 单独衡量整表启动请求，成功仅表示已收到响应。
monitor::OperationRecorder resyncSyncStartRpcRecorder{"storage.resync.sync_start_rpc",
                                                      std::nullopt,
                                                      /*recordErrorCode=*/true};
// 区分接收票据收尾失败与启动请求本身失败。
monitor::OperationRecorder resyncRdmaPullFinishRecorder{"storage.resync.rdma_pull_finish",
                                                        std::nullopt,
                                                        /*recordErrorCode=*/true};
// 记录压缩元数据的解压耗时及长度校验错误。
monitor::OperationRecorder resyncDecompressMetadataRecorder{"storage.resync.decompress_metadata",
                                                            std::nullopt,
                                                            /*recordErrorCode=*/true};
// 记录从接收字节还原远端元数据向量的结果。
monitor::OperationRecorder resyncDeserializeMetadataRecorder{"storage.resync.deserialize_metadata",
                                                             std::nullopt,
                                                             /*recordErrorCode=*/true};
// 单列路由换版导致的退出，相关分支撤销普通同步操作计数。
monitor::CountRecorder resyncRoutingVersionMismatch{"storage.resync.routing_version_mismatch"};
// 统计已通过覆盖范围和键序校验的远端扫描页。
monitor::CountRecorder resyncRemotePages{"storage.resync.remote_pages"};
// 统计本地通过校验并复核路由的子页，一页远端数据可对应多页本地数据。
monitor::CountRecorder resyncLocalPages{"storage.resync.local_pages"};
// 记录单块补写经过重试后的结果，包含锁内判定无需再写的成功返回。
monitor::OperationRecorder syncingWriteRecorder{"storage.syncing.write_count", std::nullopt, /*recordErrorCode=*/true};
// 记录单块删除的最终结果，锁内跳过的删除也会计为成功。
monitor::OperationRecorder syncingRemoveRecorder{"storage.syncing.remove_count",
                                                 std::nullopt,
                                                 /*recordErrorCode=*/true};
// 统计直接跳过和复查通过的同名块，复查失败或严重冲突不计入。
monitor::CountRecorder syncingSkipCount{"storage.syncing.skip_count"};
// 记录仅源端扫描到的块数，实际转发前还会重新查块。
monitor::CountRecorder syncingRemoteMissCount{"storage.syncing.remote_miss_count"};
// 统计后继记录链版本落后而需要补写的次数。
monitor::CountRecorder syncingRemoteChainVersionLowCount{"storage.syncing.chain_version_low"};
// 统计本地已提交却落后于后继已提交链版本的冲突。
monitor::CountRecorder syncingRemoteChainVersionHighCount{"storage.syncing.chain_version_high"};
// 统计后继链版本更高且本地尚未提交的跳过情况。
monitor::CountRecorder syncingLocalUncommittedCount{"storage.syncing.local_uncommitted"};
// 统计非当前链版本下已提交记录的版本冲突。
monitor::CountRecorder syncingCommitVersionMismatchCount{"storage.syncing.commit_version_mismatch"};
// 汇总按并发写入处理的版本或校验和差异。
monitor::CountRecorder syncingCurrentChainIsWritingCount{"storage.syncing.current_chain_is_writing"};
// 记录比较时判为后继尚未完成提交的块数。
monitor::CountRecorder syncingRemoteUncommittedCount{"storage.syncing.remote_uncommitted"};
// 沿用轻量全同步指标名，当前比较逻辑在非当前链版本校验和冲突时累加。
monitor::CountRecorder syncingRemoteFullSyncLightCount{"storage.syncing.full_sync_light"};
// 记录因重写策略而跳过校验和判断的块数。
monitor::CountRecorder syncingRemoteFullSyncHeavyCount{"storage.syncing.full_sync_heavy"};
// 保留本地块回收状态计数器，本文件的比较与转发路径未向它采样。
monitor::CountRecorder syncingLocalChunkInRecycleState{"storage.syncing.chunk_in_recycle_state"};
// 记录扫描后源端已有正常块而撤销的删除。
monitor::CountRecorder syncingSkipRemoveAfterUpdate{"storage.syncing.skip_remove_after_update"};
// 记录扫描后源端块已消失而撤销的补写。
monitor::CountRecorder syncingSkipUpdateAfterRemove{"storage.syncing.skip_update_after_remove"};
// 保存最近一次调度快照的待同步链数。
monitor::ValueRecorder syncingRemainingTargetsCount{"storage.syncing.remaining_targets_count", std::nullopt, false};
// 按链版本保存剩余修复数，任务退出时写零。
monitor::ValueRecorder syncingRemainingChunksCount{"storage.syncing.remaining_chunks_count", std::nullopt, false};

// 每次协议尝试独立累计比较原因，减少逐块更新监控记录器的次数。
struct SyncCompareStats {
  // 源端有记录而后继覆盖范围内没有对应键的次数。
  uint64_t remoteMissCount = 0;
  // 同名块中源端链版本更高的次数。
  uint64_t remoteChainVersionLowCount = 0;
  // 后继已提交且链版本高于本地已提交记录的次数。
  uint64_t remoteChainVersionHighCount = 0;
  // 后继更新版本未提交或状态非提交且未先命中版本落后的次数。
  uint64_t remoteUncommittedCount = 0;
  // 后继链版本领先但本地状态尚未提交的次数。
  uint64_t localUncommittedCount = 0;
  // 非当前链版本下本地已提交但更新版本与后继提交版本不同的次数。
  uint64_t commitVersionMismatchCount = 0;
  // 归因于写入过程的差异次数，不含需锁内复查的候选。
  uint64_t currentChainIsWritingCount = 0;
  // 通过前置版本判断后由强制重写策略选中的次数。
  uint64_t remoteFullSyncHeavyCount = 0;
  // 非当前链版本校验和不一致走严重错误分支的次数。
  uint64_t remoteFullSyncLightCount = 0;
  // 跳过总数包含本地未提交和疑似并发写入导致的跳过。
  uint64_t skipCount = 0;

  // 将本轮各项累计值按同一链版本标签分别加入计数器。
  void report(const monitor::TagSet &tag) const {
    // 单边缺块与同名块版本差异分别上报，不能把各项相加当作修复总数。
    syncingRemoteMissCount.addSample(remoteMissCount, tag);
    syncingRemoteChainVersionLowCount.addSample(remoteChainVersionLowCount, tag);
    syncingRemoteChainVersionHighCount.addSample(remoteChainVersionHighCount, tag);
    syncingRemoteUncommittedCount.addSample(remoteUncommittedCount, tag);
    syncingLocalUncommittedCount.addSample(localUncommittedCount, tag);
    syncingCommitVersionMismatchCount.addSample(commitVersionMismatchCount, tag);
    // 写入中和全量策略分别记录，以便区分跳过与主动重写。
    syncingCurrentChainIsWritingCount.addSample(currentChainIsWritingCount, tag);
    syncingRemoteFullSyncHeavyCount.addSample(remoteFullSyncHeavyCount, tag);
    syncingRemoteFullSyncLightCount.addSample(remoteFullSyncLightCount, tag);
    // 单独上报跳过总数，复查成功也归入此项。
    syncingSkipCount.addSample(skipCount, tag);
  }
};

// 两端同名块可直接跳过、排队重写、加锁复查或交给调用方请求下线。
enum class SyncDecision { Skip, Write, Recheck, Fatal };

// 整表与分页元数据共用同一判断顺序，先比较链版本和提交状态，再看校验和。
template <typename Meta>
SyncDecision compareSyncChunks(const TargetPtr &target,
                               VersionedChainId vChainId,
                               const Meta &meta,
                               const Meta &remoteMeta,
                               bool heavyFullSync,
                               SyncCompareStats &stats) {
  // 默认补写，只有确认可跳过或需要特殊处置时才改变决定。
  bool needForward = true;
  // 源端链版本更高时直接以源端为准，无需再解释后继的提交状态。
  if (meta.chainVer > remoteMeta.chainVer) {
    // 将这次补写归入后继版本落后。
    ++stats.remoteChainVersionLowCount;
  // 后继更新尚未提交或状态未到提交态时优先补写，即使其链版本更高。
  } else if (remoteMeta.updateVer != remoteMeta.commitVer || remoteMeta.chunkState != ChunkState::COMMIT) {
    XLOGF(WARNING, "chain {} remote uncommitted {}", vChainId.chainId, remoteMeta);
    // 将未完成提交与单纯版本落后分开计数。
    ++stats.remoteUncommittedCount;
  // 到此后继已经提交，链版本领先时需区分源端是否也已提交。
  } else if (meta.chainVer < remoteMeta.chainVer) {
    // 两端均为提交态时不能用较旧的源端记录覆盖后继。
    if (meta.chunkState == ChunkState::COMMIT) {
      ++stats.remoteChainVersionHighCount;
      XLOGF(DFATAL, "chain {} remote chain version high, local {}, remote {}", vChainId, meta, remoteMeta);
      // 交由上层中止本轮并请求后继下线。
      return SyncDecision::Fatal;
    } else {
      // 本地仍未提交时保留后继现状，不拿中间状态覆盖它。
      needForward = false;
      // 记录此次跳过源于本地尚未提交。
      ++stats.localUncommittedCount;
      XLOGF(CRITICAL, "chain {} local uncommitted, local {}, remote {}", vChainId, meta, remoteMeta);
    }
  // 链版本相同后，用本地更新版本对照后继已经提交的版本。
  } else if (meta.updateVer != remoteMeta.commitVer) {
    // 非当前链版本且本地已提交时，版本分歧不能按当前写入解释。
    if (meta.chainVer != vChainId.chainVer && meta.chunkState == ChunkState::COMMIT) {
      ++stats.commitVersionMismatchCount;
      XLOGF(DFATAL, "chain {} commit version mismatch, local {}, remote {}", vChainId, meta, remoteMeta);
      // 停止归并，避免把有冲突的已提交版本当成普通缺块修复。
      return SyncDecision::Fatal;
    } else {
      // 当前链版本或本地未提交时允许扫描撞上写入，跳过这对记录。
      needForward = false;
      // 统计因可能并发写入而暂不补写的版本差异。
      ++stats.currentChainIsWritingCount;
      XLOGF(CRITICAL, "chain {} chain is writing, local {}, remote {}", vChainId, meta, remoteMeta);
    }
  // HEAVY 只覆盖后续校验和判断，不能推翻前面因版本分歧作出的跳过或下线决定。
  } else if (heavyFullSync) {
    // 只统计由策略决定的补写，先前已判定落后的块不重复计入。
    ++stats.remoteFullSyncHeavyCount;
  // 普通模式下版本相同仍需识别内容差异。
  } else if (meta.checksum != remoteMeta.checksum) {
    // 非当前链版本的校验和冲突直接进入严重错误路径。
    if (meta.chainVer != vChainId.chainVer) {
      // 上报校验和事件并在后续诊断日志作用域内保留抑制对象。
      auto suppressFatalEvent = ImportantEvent::reportAndSuppressFatalNoexcept(
          ImportantEvent::Type::ReadChecksumMismatch,
          "resync_worker",
          [&](ImportantEvent &event) {
            // 同时记录源端、后继和块标识，以本地校验和为期望值。
            event.addField("operation", "resync_metadata_compare")
                .addField("target_id", fmt::format("{}", target->targetId))
                .addField("successor_target_id", fmt::format("{}", target->successor->targetInfo.targetId))
                .addField("chain_id", vChainId.chainId.toUnderType())
                .addField("chain_version", vChainId.chainVer.toUnderType())
                .addField("chunk_id", fmt::format("{}", meta.chunkId))
                .addField("expected_checksum", fmt::format("{}", meta.checksum))
                .addField("actual_checksum", fmt::format("{}", remoteMeta.checksum))
                .addMetricTag(monitor::TagKey::kTag, "resync_metadata_compare");
          });
      XLOGF(DFATAL, "chain {} checksum not equal, local {}, remote {}", vChainId, meta, remoteMeta);
      // 此处沿用轻量全同步计数，但不会把冲突块加入补写列表。
      ++stats.remoteFullSyncLightCount;
      // 让调用方请求下线后继，避免静默覆盖。
      return SyncDecision::Fatal;
    // 当前链上本地已完整提交时，两次扫描之间的删后重建也可能产生同版本差异。
    } else if (meta.chunkState == ChunkState::COMMIT && meta.updateVer == meta.commitVer) {
      // A remove and recreate between scans can reuse both the chunk ID and version.
      // 先锁住源块重读两端，再判断差异是否仍然存在。
      return SyncDecision::Recheck;
    } else {
      // 本地还在变动时不用扫描到的中间校验和安排重写。
      needForward = false;
      // 把这类校验和偏差计入写入中分支。
      ++stats.currentChainIsWritingCount;
      XLOGF(CRITICAL,
            "chain {} checksum not equal because of writing, local {}, remote {}",
            vChainId,
            meta,
            remoteMeta);
    }
  } else {
    // 版本和校验和均匹配且未要求强制重写，可直接跳过。
    needForward = false;
  }
  // 这里只返回普通写入或跳过，复查和严重冲突已提前返回。
  return needForward ? SyncDecision::Write : SyncDecision::Skip;
}

// 判断远端键是否落在当前本地子页的排他上界之前。
bool beforeSyncBoundary(std::string_view chunkId, const SyncChunkBoundary &boundary) {
  // 末尾哨兵覆盖全部剩余键，具体上界按块引擎编码顺序严格比较。
  return boundary.kind == SyncChunkBoundaryKind::End ||
         (boundary.kind == SyncChunkBoundaryKind::ChunkId && compareSyncChunkIds(chunkId, boundary.chunkId) < 0);
}

}  // namespace

// 构造独立调度线程和任务池，并把元数据驻留与块转发分开限流。
ResyncWorker::ResyncWorker(const Config &config, Components &components)
    : config_(config),
      components_(components),
      // 固定一个线程执行定时轮询，链任务交给下方协程池。
      executors_(std::make_pair(1, 1), std::make_shared<folly::NamedThreadFactory>("SyncLoop")),
      pool_(config_.pool(), "Sync"),
      // 按启动配置一次建立可复用的更新通道池。
      updateChannelAllocator_(config_.num_channels()),
      // 两个限流器分别引用各自配置，扫描和转发不会争用同一名额。
      metadataConcurrencyLimiter_(config_.metadata_concurrency_limiter()),
      forwardConcurrencyLimiter_(config_.batch_concurrency_limiter()) {}

// 由存储组件启动同步器，先确保有协程可以消费链任务。
Result<Void> ResyncWorker::start() {
  // 池启动失败直接向组件返回，不投递调度循环。
  RETURN_AND_LOG_ON_ERROR(pool_.start());
  // 投递捕获当前实例的循环，停止流程负责在实例销毁前等它退出。
  executors_.add([this] { loop(); });
  // 标记已经投递，停止方从此需等待循环发出退出信号。
  started_ = true;
  return Void{};
}

// 先停止产生新任务，再等待执行池收尾。
Result<Void> ResyncWorker::stopAndJoin() {
  // 让轮询循环及协程中的停止检查开始拒绝后续工作。
  stopping_ = true;
  // 唤醒可能仍在等待下一轮扫描的线程。
  cond_.notify_one();
  // 仅对已投递的循环等待退出，不能在它仍可能入队时先停池。
  for (int i = 0; started_ && !stopped_; ++i) {
    XLOGF_IF(INFO, i % 5 == 0, "Waiting for ResyncWorker@{}::loop stop...", fmt::ptr(this));
    // 每隔一百毫秒重读退出标志，循环每五次记录一次等待日志。
    std::this_thread::sleep_for(100_ms);
  }
  // 等待池内协程退出，此处未向调用方传播池的停止结果。
  pool_.stopAndJoin();
  return Void{};
}

// 校验工作器执行同步任务时通过此入口取得共享记录器。
monitor::OperationRecorder &ResyncWorker::getResyncRecorder() { return resyncRecorder; }

// 允许接管调度的校验工作器刷新同一待同步链数。
void ResyncWorker::setSyncingRemainingTargetsCount(size_t count) { syncingRemainingTargetsCount.set(count); }

// NOTE: always call set(val, tag) instead of caching the TagRef returned by
// getRecoderWithTag(): a cached ref becomes permanently detached from collection
// once the periodic cleaner erases the inactive sub-recorder (value is 0 for >5min).
// 每次按标签重新定位子记录器，避免长期归零后继续写入已被清理的实例。
void ResyncWorker::setSyncingRemainingChunksCount(size_t count, const monitor::TagSet &tag) {
  syncingRemainingChunksCount.set(count, tag);
}

// 遍历 TargetMap::updateChain 登记的带版本链号，同一链的不同版本共用一个占用标志。
void ResyncWorker::loop() {
  // 每轮开始前检查停止信号，正在遍历的轮次还会逐链检查。
  while (!stopping_) {
    // 此锁供条件变量使用，等待时释放，唤醒后重新持有至本轮结束。
    auto lock = std::unique_lock(mutex_);
    // 最多等待半秒，谓词命中表示停止，超时才继续扫描。
    if (cond_.wait_for(lock, 500_ms, [&] { return stopping_.load(); })) {
      // 停止通知优先于下一轮任务派发。
      break;
    }

    // only one worker is enabled.
    // 校验工作器已接管同步时，本循环不再向池中添加同类任务。
    if (components_.config.verify_worker().enable_resync()) {
      // 候选数也由 VerifyWorker 发布，避免两个循环覆盖同一指标。
      continue;
    }

    // 从一次快照复制带版本链列表，后续打乱顺序不会改动路由表。
    auto syncingChains = components_.targetMap.snapshot()->syncingChains();
    // 统计全部候选，尚未扣除在途或冷却中的链。
    syncingRemainingTargetsCount.set(syncingChains.size());
    // 随机化遍历顺序，避免总由固定前缀先占用执行资源。
    std::shuffle(syncingChains.begin(), syncingChains.end(), std::mt19937{std::random_device{}()});
    // 对每条候选链独立申请占用，排队时携带本轮看到的版本。
    for (auto &vChainId : syncingChains) {
      // 遍历期间收到停止请求就放弃后续候选。
      if (stopping_) {
        break;
      }
      // 在同一分片锁内完成准入检查和占用登记，与任务退出清理互斥。
      bool succ = shards_.withLock(
          [vChainId](TaskStatusMap &syncingChainIds) {
            // 首次遇到链号时创建默认状态，换版后沿用旧链号的占用记录。
            auto &status = syncingChainIds[vChainId.chainId];
            // 要求当前无人占用且距记录时间严格超过三十秒。
            if (!status.isSyncing && RelativeTime::now() - status.lastSyncingTime > 30_s) {
              // 入队前就标为在途，后续轮询也会跳过尚在排队的任务。
              status.isSyncing = true;
              return true;
            } else {
              XLOGF(DBG, "chain id {} is syncing", vChainId.chainId);
              // 在途和冷却未结束都拒绝本次派发。
              return false;
            }
          },
          vChainId.chainId);
      // 只有取得占用的调度方才创建任务，此时分片锁已释放。
      if (succ) {
        // 队列满时入队可能阻塞，分片锁已释放，正在退出的同分片任务仍可清除占用。
        pool_.enqueue(startHandle(this, vChainId));
      }
    }
  }
  // 告知停止方不会再入队，已派发的任务由协程池等待。
  stopped_ = true;
  XLOGF(INFO, "ResyncWorker@{}::loop stopped", fmt::ptr(this));
}

// 适配协程池的任务签名，实例由外层组件持有。
CoTask<void> ResyncWorker::startHandle(ResyncWorker *self, VersionedChainId vChainId) {
  // 等待链任务退出但不向池传递结果，重试取决于后续快照中的候选链和冷却时间。
  co_await self->handleSync(vChainId);
}

// 一次占用可包含分页探测和整表回退，退出时只清理一次链状态。
CoTryTask<void> ResyncWorker::handleSync(VersionedChainId vChainId) {
  // 1. Cancel the syncing state on exit.
  // 默认在退出时更新冷却起点，特定资源忙分支可改写此标志。
  bool retryWithoutDelay = false;
  // 在任何协议提前返回前都已安装清理动作。
  auto guard = folly::makeGuard([&] {
    // 与调度准入使用相同的链号分片，避免新任务看到只更新一半的状态。
    shards_.withLock(
        [&](TaskStatusMap &syncingChainIds) {
          XLOGF(DBG9, "sync exit chain {}", vChainId);
          auto &status = syncingChainIds[vChainId.chainId];
          // 成功和失败都释放链占用，是否仍需同步由后续路由快照决定。
          status.isSyncing = false;
          // 免冷却时保留已通过准入的旧时间，下一轮轮询即可再选。
          if (!retryWithoutDelay) {
            // 普通路径从本次结束时计时，长任务运行时间不抵扣冷却。
            status.lastSyncingTime = RelativeTime::now();
          }
        },
        vChainId.chainId);
  });
  XLOGF(DBG9, "start sync chain {}", vChainId);

  // 按本轮配置决定是否先尝试有界分页。
  if (config_.enable_paged_sync()) {
    // 分页路径借用退出标志，可把资源忙反馈给统一清理动作。
    auto result = co_await handlePagedSync(vChainId, retryWithoutDelay);
    // 仅允许明确的接口不支持信号进入整表路径，成功或其他错误原样结束。
    if (result || result.error().code() != RPCCode::kInvalidMethodID) {
      co_return result;
    }
    XLOGF(INFO, "chain {} source or successor does not support paged sync, use syncStart", vChainId);
  }
  // 未启用分页或首次探测不支持时，仍在当前链占用下读取整表。
  co_return co_await handleLegacySync(vChainId, retryWithoutDelay);
}

// 以远端页划定键区间，在每段内逐页归并本地记录并完成修复。
CoTryTask<void> ResyncWorker::handlePagedSync(VersionedChainId vChainId, bool &retryWithoutDelay) {
  // 按链号和本轮版本区分监控数据，避免新旧路由混在同一标签下。
  const auto tag = monitor::instanceTagSet(fmt::format("{}-{}", vChainId.chainId, vChainId.chainVer));
  // 从路由查找开始计时，退出时按成功、回退或实际错误归类。
  auto recordGuard = resyncRecorder.record(tag);
  // 累加所有已处理子页的比较结果。
  SyncCompareStats stats;
  // 即使中途失败也上报已比较部分，并清除本次尝试的进度值。
  SCOPE_EXIT {
    // 按当前链版本汇总各类差异。
    stats.report(tag);
    // 归零表示本次任务不再持有待办列表，不能据此判断同步成功。
    setSyncingRemainingChunksCount(0, tag);
  };

  // 默认禁止因后续接口报错重走整表，只有首次扫描可授权回退。
  bool allowLegacyFallback = false;
  // 分页路径复查只用带版本的扫描接口，失败不切换旧查询。
  auto recheckMethod = RecheckMethod::SyncScan;
  // 将各处提前返回汇合到外层，统一处理回退资格和操作指标。
  auto run = [&]() -> CoTryTask<void> {
    // 按排队时的链版本取源目标，拒绝沿旧版路由开始扫描。
    auto targetResult = components_.targetMap.getByChainId(vChainId);
    // 查找失败保留原始错误，供外层识别换版。
    CO_RETURN_ON_ERROR(targetResult);
    // 接管指向快照内目标的共享指针，随后提取跨页所需身份。
    auto target = std::move(*targetResult);
    // 后继缺失或已离开同步态时不能把它当成待修复副本。
    if (!target->successor || target->successor->targetInfo.publicState != flat::PublicTargetState::SYNCING) {
      co_return makeError(StorageCode::kSyncSendStartFailed, "paged sync requires a syncing successor");
    }
    // 记住源目标编号，后续每次刷新都须匹配。
    const auto sourceId = target->targetId;
    // 固定接收方编号，后继更换后不能沿用旧页的比较结论。
    const auto destinationId = target->successor->targetInfo.targetId;
    // 单独保留本地存储对象以识别同编号目标卸载后重载的情况。
    const auto sourceStorage = target->storageTarget;
    // 取出本轮扫描、强制下线和完成通知共用的地址列表。
    auto addressesResult = target->getSuccessorAddrs();
    // 无可用后继地址就结束，避免开始无法完成的扫描。
    CO_RETURN_ON_ERROR(addressesResult);
    // 地址按值保存，释放初始路由快照后仍可使用。
    auto addresses = std::move(*addressesResult);
    // A TargetPtr keeps its whole TargetMap snapshot alive, which pins every StorageTarget
    // of this node: an offline target cannot be reloaded until the snapshot is released.
    // A full resync can run for hours, so never hold it across waits or forwarding.
    // 释放整张目标表的引用，避免等待限流期间阻碍无关目标重载。
    target.reset();
    // 各检查点重新核对身份，远端分页、下线和完成通知沿用初始地址，单块复查另取地址。
    auto checkTarget = [&]() -> Result<TargetPtr> {
      // 停止期间不再开启下一段扫描、转发或完成通知。
      if (stopping_) {
        return makeError(RPCCode::kRequestRefused, "resync worker is stopping");
      }
      // 严格按原链版本查找，查找失败直接带回路由错误。
      CHECK_RESULT(current, components_.targetMap.getByChainId(vChainId));
      // 同时核对源编号、存储实例和同步中后继，防止沿用已失效的区间。
      if (current->targetId != sourceId || current->storageTarget != sourceStorage || !current->successor ||
          current->successor->targetInfo.targetId != destinationId ||
          current->successor->targetInfo.publicState != flat::PublicTargetState::SYNCING) {
        // 将身份或状态漂移统一交给外层按路由变化统计。
        return makeError(StorageClientCode::kRoutingVersionMismatch, "paged sync target changed");
      }
      // 返回持有新快照的指针，供调用阶段使用。
      return current;
    };

    // 为本轮内部更新构造可在各批之间复用的客户端身份。
    ClientId clientId{};
    // 编译期确认标识空间恰好容纳版本化链号和源目标号。
    static_assert(sizeof(ClientId::uuid) == sizeof(VersionedChainId) + sizeof(TargetId));
    // 前段写入链号及版本，换版后更新身份随之变化。
    *reinterpret_cast<VersionedChainId *>(clientId.uuid.data) = vChainId;
    // 尾段写入源目标号，区分同链的不同发送方。
    *reinterpret_cast<TargetId *>(clientId.uuid.data + sizeof(VersionedChainId)) = sourceId;
    // 本轮固定强制重写策略，仅最高级别且命中链筛选时生效。
    const bool heavyFullSync =
        config_.full_sync_level() == FullSyncLevel::HEAVY &&
        (config_.full_sync_chains().empty() || config_.full_sync_chains().contains(vChainId.chainId));
    // 复用请求选项，每次远端扫描前刷新超时时间。
    net::UserRequestOptions options;
    // 累计排入补写的块数，锁内跳过不会回减。
    uint64_t writeCount = 0;
    // 累计排入删除的块数，供完成日志使用。
    uint64_t removeCount = 0;
    // 只保留当前本地子页的块号和动作，转发时重新读取块内容。
    std::vector<std::pair<ChunkId, UpdateType>> pending;
    // 借用本轮待办和计数标签，逐批等待全部块任务返回。
    auto flush = [&]() -> CoTryTask<void> {
      // Report all repairs in the current metadata subpage, then count down as
      // forwarding batches finish. The full target's remaining work is not known yet.
      // 分页时无法预知全链差异总量，只展示本子页已知的待办。
      setSyncingRemainingChunksCount(pending.size(), tag);
      // 从尚未转发的首项开始，整批通过后才移动起点。
      for (size_t batchStart = 0; batchStart < pending.size();) {
        // 等待上批期间路由可能变化，每批重新取得目标快照。
        auto currentResult = checkTarget();
        // 复核失败时不再派发剩余动作。
        CO_RETURN_ON_ERROR(currentResult);
        // 当前批次共享此指针，等待所有引用它的协程结束后才离开作用域。
        auto current = std::move(*currentResult);
        // 按热更新批量截取半开区间，尾批最多到待办末尾。
        const auto batchEnd = std::min(pending.size(), batchStart + config_.batch_size());
        // 暂存本批协程，后面一次并发收集结果。
        std::vector<CoTryTask<void>> tasks;
        // 按实际批量预留空间，避免组装时反复扩容。
        tasks.reserve(batchEnd - batchStart);
        // 每个动作创建一个独立转发任务，写删可在同一批内并发。
        for (auto idx = batchStart; idx < batchEnd; ++idx) {
          // 引用待办项，随后只把块号所有权移入任务。
          auto &[id, type] = pending[idx];
          // 任务按值持有块号，目标、标签和客户端身份仍由外层持有。
          tasks.push_back(forward(current, tag, clientId, std::move(id), type));
        }
        // 等齐全批再检查逐块结果，某个块失败时其他块可能已经修复。
        auto results = co_await folly::coro::collectAllRange(std::move(tasks));
        // 按结果顺序查找首个失败，已经完成的动作不会回滚。
        for (auto &result : results) {
          // 任一错误阻止本页推进和最终完成通知。
          CO_RETURN_ON_ERROR(result);
        }
        // 整批成功才把下一个未处理下标移到批尾。
        batchStart = batchEnd;
        // 用尚未处理的项数覆盖当前子页进度。
        setSyncingRemainingChunksCount(pending.size() - batchStart, tag);
      }
      // 全部批次通过后清空动作，保留向量容量供下页使用。
      pending.clear();
      co_return Void{};
    };

    // 从键空间起点哨兵开始，空块号本身仍可作为有效键。
    auto begin = SyncChunkBoundary::start();
    // 标记远端是否尚未成功返回过扫描页。
    bool firstPage = true;
    // 本地能力探测跨远端区间只做一次，不随换页重置。
    bool firstLocalPage = true;
    // 仅在覆盖到末尾哨兵时结束，空页也按覆盖边界续扫。
    while (begin != SyncChunkBoundary::end()) {
      // Retain one remote range and one local subpage. Forwarding applies backpressure
      // before advancing either cursor; pages and repairs never accumulate for the full target.
      // 所有链竞争同一元数据额度，守卫持续到本远端区间全部修复完毕。
      auto metadataGuard = co_await metadataConcurrencyLimiter_.lock(0);
      // 等到名额后再检查停止和路由，避免排队期间身份改变。
      CO_RETURN_ON_ERROR(checkTarget());
      // 每页读取最新超时，超时不会被当作扫描结束。
      options.timeout = config_.sync_start_timeout();
      // 构造带目标身份和排他上界的后继扫描请求。
      SyncScanReq req;
      // 接收方按指定链版本核对路由。
      req.vChainId = vChainId;
      // 指定最初选定的后继，避免同链其他目标返回自己的记录。
      req.targetId = destinationId;
      // 从上页未覆盖的第一个键开始，包含该下界。
      req.begin = begin;
      // 允许扫描至整个键空间末尾，实际页尾由后继返回。
      req.upperBound = SyncChunkBoundary::end();
      // 页长只限制已提交记录数，覆盖区间内的在写记录会替换同名项或额外占一项。
      req.maxCommitted = config_.metadata_page_size();
      // 等待后继完成单页采集和目标复核，不跨页持有远端一致性视图。
      auto remoteResult = co_await components_.syncMessenger.syncScan(addresses, req, &options);
      // 通信或扫描失败都不能把未返回的区间视为缺块。
      if (!remoteResult) {
        // Only an unsupported initial request permits the legacy fallback. An error
        // after partial repair fails this round and cannot be interpreted as EOF.
        // 后续页突然不支持扫描时可能已有修复生效，改报启动失败以禁止回退。
        if (!firstPage && remoteResult.error().code() == RPCCode::kInvalidMethodID) {
          co_return makeError(StorageCode::kSyncSendStartFailed, "syncScan disappeared during resync");
        }
        // 只有第一条远端扫描明确报告方法不存在才允许改用整表。
        allowLegacyFallback = firstPage && remoteResult.error().code() == RPCCode::kInvalidMethodID;
        // 原样带回错误，由外层结合授权标志决定能否降级。
        co_return makeError(std::move(remoteResult.error()));
      }
      // 一旦收到首个成功响应，后续远端扫描不再具有探测资格。
      firstPage = false;
      // 接管本区间的远端记录，供多个本地子页依次消费。
      auto remote = std::move(*remoteResult);
      // 拒绝不前进的页尾、越界键、重复键和乱序键，确保归并前提成立。
      CO_RETURN_ON_ERROR(validateSyncChunkPage(remote, begin, req.upperBound));
      // 只统计结构校验通过的远端页。
      resyncRemotePages.addSample(1, tag);

      // A remote page defines a complete key interval, not a matching number of
      // source records. The source may need many pages, even when the remote is empty.
      // 本地从同一下界开始扫描，不假定两端记录数相等。
      auto localBegin = begin;
      // 远端游标跨本地子页保留，始终指向首条未消费记录。
      size_t remoteIndex = 0;
      // 即使远端页没有记录，也要扫描完其覆盖区间以发现源端独有块。
      while (localBegin < remote.coveredEnd) {
        // 每个本地子页开始前重新获取当前路由。
        auto currentResult = checkTarget();
        // 无法确认原源端和后继时停止归并。
        CO_RETURN_ON_ERROR(currentResult);
        // 从结果中移出共享指针，避免结果对象额外延长快照寿命。
        auto current = std::move(*currentResult);
        // 比较事件和锁内复查共用此指针，复查可以替换它。
        target = std::move(current);
        // 块引擎为本次调用建立新视图，本地覆盖不得越过远端页尾。
        auto localResult =
            sourceStorage->querySyncChunkPage(localBegin, remote.coveredEnd, config_.metadata_page_size());
        // 先前已读过本地页时再遇到不支持，不能重启整表修复。
        if (!localResult && localResult.error().code() == RPCCode::kInvalidMethodID && !firstLocalPage) {
          co_return makeError(StorageCode::kSyncSendStartFailed, "source no longer supports paged sync");
        }
        // 仅为首次本地查询保留兼容分支，当前块引擎把底层扫描错误映射为 kChunkMetadataGetError。
        if (!localResult && firstLocalPage && localResult.error().code() == RPCCode::kInvalidMethodID) {
          // 将探测结论带出内部协程，配合下方返回的错误使用。
          allowLegacyFallback = true;
        }
        // 其他本地读取失败同样终止本轮，不能按空页归并。
        CO_RETURN_ON_ERROR(localResult);
        // 以后即使进入下一个远端区间也不再允许本地回退。
        firstLocalPage = false;
        // 接管本页记录，归并时可把块号移给待办列表。
        auto local = std::move(*localResult);
        // 检查本地键序和覆盖进度，尤其不能越过本次远端上界。
        CO_RETURN_ON_ERROR(validateSyncChunkPage(local, localBegin, remote.coveredEnd));
        // 本地扫描耗时期间可能换版，比较前再确认两端身份。
        CO_RETURN_ON_ERROR(checkTarget());
        // 计入一页已通过校验且路由仍匹配的本地数据。
        resyncLocalPages.addSample(1, tag);
        // 从上次消费位置向前找本子页可比较的远端切片。
        size_t remoteEnd = remoteIndex;
        // 只纳入严格小于本地页尾的键，等于上界的键留给下一页。
        while (remoteEnd < remote.entries.size() &&
               beforeSyncBoundary(remote.entries[remoteEnd].chunkId.data(), local.coveredEnd)) {
          // 扩展排他末端，实际消费游标仍停在切片开头。
          ++remoteEnd;
        }

        // 本地游标在每个新子页从头开始。
        size_t localIndex = 0;
        // 双方任一侧还有未消费记录就继续，每轮至少推进一侧游标。
        while (localIndex < local.entries.size() || remoteIndex < remoteEnd) {
          // 远端切片耗尽或本地键更小时，已覆盖的后继区间缺少该块。
          if (remoteIndex == remoteEnd || (localIndex < local.entries.size() &&
                                           compareSyncChunkIds(local.entries[localIndex].chunkId.data(),
                                                               remote.entries[remoteIndex].chunkId.data()) < 0)) {
            // 只消费本地记录并安排整块补写，保留较大的远端键继续比较。
            pending.emplace_back(std::move(local.entries[localIndex++].chunkId), UpdateType::WRITE);
            // 将单边缺失与同名块版本差异分开统计。
            ++stats.remoteMissCount;
            // 累计本轮已规划的补写数量。
            ++writeCount;
          // 本地耗尽或远端键更小时，当前本地覆盖已足以认定该键只在后继出现。
          } else if (localIndex == local.entries.size() ||
                     compareSyncChunkIds(remote.entries[remoteIndex].chunkId.data(),
                                         local.entries[localIndex].chunkId.data()) < 0) {
            // Only declare a remote ID absent after the local page has covered it.
            // 只消费远端记录并计划删除，实际执行前还会在源块锁下核实。
            pending.emplace_back(std::move(remote.entries[remoteIndex++].chunkId), UpdateType::REMOVE);
            // 删除候选单独计数，不计入后继缺块。
            ++removeCount;
          } else {
            // 键相等时同时消费两端记录，后续按版本和校验和决策。
            auto &localMeta = local.entries[localIndex++];
            auto &remoteMeta = remote.entries[remoteIndex++];
            // 使用两种协议共享的比较规则，避免分页改变修复标准。
            const auto decision = compareSyncChunks(target, vChainId, localMeta, remoteMeta, heavyFullSync, stats);
            // 严重冲突不能继续发送本子页已积累的动作。
            if (decision == SyncDecision::Fatal) {
              // 发送前在源端复核路由，下线请求未带链版本，接收端只按目标号定位。
              CO_RETURN_ON_ERROR(checkTarget());
              // 构造针对本轮接收目标的管理请求。
              OfflineTargetReq offlineReq;
              // 下线对象固定为扫描时的后继编号。
              offlineReq.targetId = destinationId;
              // 强制标志允许接收方跳过最后一个在线目标的下线保护。
              offlineReq.force = true;
              // 等待下线请求结果，失败时优先传回该错误。
              CO_RETURN_ON_ERROR(co_await components_.syncMessenger.offlineTarget(addresses, offlineReq, &options));
              // 即使下线成功也要让同步失败，禁止发送完成通知。
              co_return makeError(StorageCode::kSyncSendStartFailed, "paged sync metadata comparison failed");
            }
            // 当前链同版本校验和异常先排除两次扫描之间的删后重建。
            if (decision == SyncDecision::Recheck) {
              // 复查失败直接终止，不沿用上面的强制下线分支。
              CO_RETURN_ON_ERROR(co_await recheckChunk(target, localMeta.chunkId, recheckMethod));
            }
            // 只有明确的补写决定才加入本页待办。
            if (decision == SyncDecision::Write) {
              // 转移块号即可，转发层在锁内读取最新整块数据。
              pending.emplace_back(std::move(localMeta.chunkId), UpdateType::WRITE);
              // 把同名块补写也计入完成日志。
              ++writeCount;
            } else {
              // 普通跳过和锁内复查通过都不需要额外写入。
              ++stats.skipCount;
            }
            // 及时释放已消费本地记录的动态字段。
            localMeta = SyncChunkMeta{};
            // 远端页可能跨多个本地子页，已消费的记录无需继续占用字符串空间。
            remoteMeta = SyncChunkMeta{};
          }
        }
        // 放开比较阶段的路由快照，转发按批重新取目标。
        target.reset();
        // 等全部修复返回后才允许推进本地覆盖，避免跨页积压任务。
        CO_RETURN_ON_ERROR(co_await flush());
        // 以下一个尚未覆盖的键作为本地扫描起点。
        localBegin = std::move(local.coveredEnd);
      }
      // 本地区间已扫完却仍有远端键未消费，说明覆盖与归并结果矛盾。
      if (remoteIndex != remote.entries.size()) {
        // 报数据损坏并停止，不能把余项直接当作待删除块。
        co_return makeError(StatusCode::kDataCorruption, "paged sync left remote records outside local coverage");
      }
      // 当前区间完全处理后再移动远端游标，离开循环体时归还元数据名额。
      begin = std::move(remote.coveredEnd);
    }

    // 发完成通知前最后核对源实例、后继身份及同步态。
    CO_RETURN_ON_ERROR(checkTarget());
    // 完成通知按版本化链号定位接收方。
    SyncDoneReq done;
    done.vChainId = vChainId;
    // 等待后继将本地状态发布为 UPTODATE，公开服务状态仍由路由决定。
    auto response = co_await components_.syncMessenger.syncDone(addresses, done);
    // 先检查通信和远端方法执行是否成功。
    CO_RETURN_ON_ERROR(response);
    // 后继发布成功后将 lengthInfo 置为零，这里检查的是结果是否成功。
    CO_RETURN_ON_ERROR(response->result.lengthInfo);
    XLOGF(INFO, "paged sync done chain {} target {} update {} remove {}", vChainId, sourceId, writeCount, removeCount);
    co_return Void{};
  };

  // 等待内部流程结束，使各处早退都经过统一的指标与回退判断。
  auto result = co_await run();
  // 非首次扫描产生的方法不存在错误不能泄漏为整表回退信号。
  if (!result && result.error().code() == RPCCode::kInvalidMethodID && !allowLegacyFallback) {
    // 复查、转发或完成通知报方法不存在时，本轮可能已有修复生效，不能再从整表开始。
    result = makeError(StorageCode::kSyncSendStartFailed, "unsupported RPC after starting paged sync");
  }
  // 完成通知也通过才记录整轮成功。
  if (result) {
    recordGuard.succ();
  // 能力探测不支持将转交整表路径，本次探测不计作失败。
  } else if (result.error().code() == RPCCode::kInvalidMethodID) {
    recordGuard.dismiss();
  // 路由换版单列计数，撤销普通操作样本。
  } else if (result.error().code() == StorageClientCode::kRoutingVersionMismatch) {
    recordGuard.dismiss();
    // 记录一次因路由不再匹配而退出的尝试。
    resyncRoutingVersionMismatch.addSample(1);
  } else {
    // 分页路径任一阶段最终返回资源忙都允许下轮免冷却。
    if (result.error().code() == StorageClientCode::kResourceBusy) {
      // 只改变退出时间戳策略，这里不原地重复已完成的批次。
      retryWithoutDelay = true;
    }
    // 其他失败连同资源忙按实际错误码上报。
    recordGuard.reportWithCode(result.error().code());
    XLOGF(ERR, "paged sync {} failed: {}", vChainId, result.error());
  }
  // 将最终结果交给协议选择层，退出守卫随后清零进度。
  co_return result;
}

// 兼容整表协议，先对照两份元数据生成动作列表，再分批删除和补写。
CoTryTask<void> ResyncWorker::handleLegacySync(VersionedChainId vChainId, bool &retryWithoutDelay) {
  // 读取本轮全量策略，后续比较共用这一取值。
  auto fullSyncLevel = config_.full_sync_level();
  // 只有启用全量且链集合为空或命中当前链时才扩大同步范围。
  auto needFullSync = fullSyncLevel != FullSyncLevel::NONE &&
                      (config_.full_sync_chains().empty() || config_.full_sync_chains().contains(vChainId.chainId));
  // 重写级别会让通过版本检查的同名块也进入写列表。
  bool heavyFullSync = needFullSync && fullSyncLevel == FullSyncLevel::HEAVY;

  // 2. find target and routing.
  // 按任务携带的链版本查找本地源目标。
  auto targetResult = components_.targetMap.getByChainId(vChainId);
  // 排队期间路由可能已失效，此时尚未开始记录整表操作。
  if (UNLIKELY(!targetResult)) {
    auto msg = fmt::format("sync start {} get routing failed: {}", vChainId, targetResult.error());
    XLOG(ERR, msg);
    // 将初始路由查找失败包装为同步启动失败。
    co_return makeError(StorageCode::kSyncSendStartFailed, std::move(msg));
  }
  // 接管源目标快照，后续复查和转发批次可替换此指针。
  auto target = std::move(*targetResult);
  // 单独保存源编号供构造请求身份和记录最终结果。
  auto targetId = target->targetId;

  // 构造同一链版本下各块更新共用的客户端标识。
  ClientId clientId{};
  // 校验两个标识字段的总宽度与客户端标识存储空间一致。
  static_assert(sizeof(ClientId::uuid) == sizeof(VersionedChainId) + sizeof(TargetId));
  // 用链号和版本填充前段，避免不同版本共用同一身份。
  *reinterpret_cast<VersionedChainId *>(clientId.uuid.data) = vChainId;
  // 用本地目标号补齐尾段，与分页转发使用相同布局。
  *reinterpret_cast<TargetId *>(clientId.uuid.data + sizeof(VersionedChainId)) = targetId;

  // 以链号和版本标识本轮进度及块操作样本。
  auto tag = monitor::instanceTagSet(fmt::format("{}-{}", vChainId.chainId, vChainId.chainVer));
  // 比较阶段完成后一次性上报各类决定的计数。
  SyncCompareStats stats;
  // 开始记录整表同步，后续失败分支分别登记原始错误。
  auto recordGuard = resyncRecorder.record(tag);

  // 即使只有部分批次成功，退出时也清除本轮剩余数。
  SCOPE_EXIT { setSyncingRemainingChunksCount(0, tag); };

  // 3. sync start.
  // 为整表启动和可能的后继下线请求准备调用选项。
  net::UserRequestOptions options;
  // 此超时不覆盖后面的整轮分批修复。
  options.timeout = config_.sync_start_timeout();
  // 保存源端独有以及同名比较后需重写的块号。
  std::vector<ChunkId> writeList;
  // 保存后继独有的块号，转发前还要确认源端没有重新创建。
  std::vector<ChunkId> removeList;

  // 从初始路由获取后继地址，比较发现严重冲突时也使用此地址。
  auto addrResult = target->getSuccessorAddrs();
  // 后继或地址不可用时无需占用整表扫描额度。
  if (UNLIKELY(!addrResult)) {
    XLOGF(ERR, "sync start get successor addr error: {}", addrResult.error());
    // 操作指标保留地址查找的具体错误码。
    recordGuard.reportWithCode(addrResult.error().code());
    // 原样返回地址错误，退出守卫负责清理进度。
    co_return makeError(std::move(addrResult.error()));
  }
  // A single metadata phase holds complete snapshots from both replicas plus a lookup table. Keep its concurrency
  // independent from the much lighter forward phase so queued jobs do not multiply memory usage.
  // 等待名额时仍持有初始目标表快照，取得名额后用它限制同时驻留的整表份数。
  auto metadataGuard = std::make_optional(co_await metadataConcurrencyLimiter_.lock(0));
  // 两种传输方式最终都把后继记录交给此向量持有。
  std::vector<ChunkMeta> remoteMetas;

  {
    // 提前返回时票据析构会取消登记，已在途的分段仍可持有接收状态直到退出。
    net::RDMAPullReceiver::Ticket ticket;
    // 构造整表请求，默认可直接接收响应内的元数据。
    SyncStartReq syncStartReq;
    // 后继按此链版本查找处于公开同步态且本地在线的目标。
    syncStartReq.vChainId = vChainId;
    // 仅在启用拉取时预先向接收器登记传输状态。
    if (config_.enable_rdma_pull()) {
      // 准备带传输编号和最大字节数的票据，供后继关联本次接收。
      auto ticketResult = components_.syncMessenger.rdmaPullReceiver().prepare();
      // 准备失败直接退出，本分支不会自动重发普通请求。
      if (UNLIKELY(!ticketResult)) {
        // 在整轮指标中记录接收资源准备失败的原因。
        recordGuard.reportWithCode(ticketResult.error().code());
        co_return makeError(std::move(ticketResult.error()));
      }
      // 将票据移入跨越启动请求的作用域，维持接收状态。
      ticket = std::move(*ticketResult);
      // 请求只携带接收参数，本地仍掌握票据的完成和取消权。
      syncStartReq.rdmaPull = ticket.request();
      // 声明能解压压缩元数据，是否压缩由响应标识决定。
      syncStartReq.acceptCompressedRdmaPull = true;
    }

    // 单独统计启动调用，后面的数据校验另行计时。
    auto syncStartRpcGuard = resyncSyncStartRpcRecorder.record();
    // 等后继采集完整元数据，响应可能直接含记录或只给出拉取结果。
    auto syncStartResult = co_await components_.syncMessenger.syncStart(*addrResult, syncStartReq, &options);
    // 未收到成功响应时按错误类型选择冷却和上报策略。
    if (UNLIKELY(!syncStartResult)) {
      // 启动调用始终记录原始错误，即使整轮样本稍后被撤销。
      syncStartRpcGuard.reportWithCode(syncStartResult.error().code());
      // 保存错误码供分类，原错误对象仍可移交调用方。
      auto code = syncStartResult.error().code();
      // 后继取得准入名额时，若请求尚未过期但已用时间不少于剩余时间，可返回资源忙。
      if (code == StorageClientCode::kResourceBusy) {
        // 保留上次冷却时间，使下一轮轮询可重新申请该链。
        retryWithoutDelay = true;
        auto msg = fmt::format("sync start {} throttled by successor, retry without cooldown", vChainId);
        XLOG(WARN, msg);
        // 免去冷却仍要记录本次限流失败。
        recordGuard.reportWithCode(code);
        // 将资源忙原样返回，退出时未完成的票据自动取消。
        co_return makeError(std::move(syncStartResult.error()));
      }
      // 路由版本不符时单独统计，仍按普通退出更新冷却时间。
      if (code == StorageClientCode::kRoutingVersionMismatch) {
        // 撤销整轮样本，避免重复计入一般同步失败。
        recordGuard.dismiss();
        // 累加路由变化导致的退出次数。
        resyncRoutingVersionMismatch.addSample(1);
        auto msg = fmt::format("sync start {} request failed: {}", vChainId, syncStartResult.error());
        XLOG(DBG9, msg);
        // 保留换版错误供上层识别。
        co_return makeError(std::move(syncStartResult.error()));
      }
      // Endpoint failover is handled inside the net layer (per-address health).
      auto msg = fmt::format("sync start {} request failed: {}", vChainId, syncStartResult.error());
      XLOG(ERR, msg);
      // 指标保存底层原因，函数对外统一返回启动失败。
      recordGuard.reportWithCode(syncStartResult.error().code());
      co_return makeError(StorageCode::kSyncSendStartFailed, std::move(msg));
    }
    // 启动调用成功不代表拉取数据已经校验或解码。
    syncStartRpcGuard.succ();

    // 以响应中的有效传输结果决定是否收尾拉取，不能只看本地开关。
    if (syncStartResult->rdmaPull.valid()) {
      // 单独测量接收器核对传输结果并交出数据的过程。
      auto finishGuard = resyncRdmaPullFinishRecorder.record();
      // 票据成功完成后解除接收状态关联，返回对象持有序列化字节。
      auto dataResult = ticket.finish(syncStartResult->rdmaPull);
      // 票据无效或接收结果校验失败时不能继续解析。
      if (UNLIKELY(!dataResult)) {
        // 记录拉取收尾阶段的原始错误。
        finishGuard.reportWithCode(dataResult.error().code());
        auto msg = fmt::format("sync start {} RDMA pull failed: {}", vChainId, dataResult.error());
        XLOG(ERR, msg);
        // 整轮也登记该错误，对外则包装为同步启动失败。
        recordGuard.reportWithCode(dataResult.error().code());
        co_return makeError(StorageCode::kSyncSendStartFailed, std::move(msg));
      }
      // 此时接收字节已可读取，压缩格式仍待判断。
      finishGuard.succ();

      // 为可能的解压结果保留存储，生命周期覆盖反序列化。
      std::string decompressed;
      // 默认直接借用接收字节，避免未压缩响应发生额外复制。
      std::string_view serialized = dataResult->bytes;
      // 仅对明确标为该压缩格式的数据执行解压。
      if (syncStartResult->rdmaPullCompression == SyncStartCompression::ZSTD) {
        // 把解压耗时和格式错误与网络接收分开记录。
        auto decompressGuard = resyncDecompressMetadataRecorder.record();
        // 分配前用本次票据声明的最大字节数约束远端给出的原文长度。
        if (UNLIKELY(syncStartResult->rdmaPullUncompressedBytes > syncStartReq.rdmaPull.maxTotalBytes)) {
          // 超出接收预算按损坏数据计入解压指标。
          decompressGuard.reportWithCode(StatusCode::kDataCorruption);
          auto msg = fmt::format("sync start {} decompressed metadata exceeds receiver limit", vChainId);
          XLOG(ERR, msg);
          // 整轮记录损坏码并停止，避免按异常长度分配。
          recordGuard.reportWithCode(StatusCode::kDataCorruption);
          co_return makeError(StorageCode::kSyncSendStartFailed, std::move(msg));
        }
        // 校验通过后按声明的原文长度分配输出空间。
        decompressed.resize(syncStartResult->rdmaPullUncompressedBytes);
        // 从接收对象持有的压缩字节解压到独立缓冲区。
        auto size = ZSTD_decompress(decompressed.data(),
                                    decompressed.size(),
                                    dataResult->bytes.data(),
                                    dataResult->bytes.size());
        // 解码器报错或实际输出长度不符都不能交给反序列化器。
        if (UNLIKELY(ZSTD_isError(size) || size != decompressed.size())) {
          // 将两种异常统一记作数据损坏。
          decompressGuard.reportWithCode(StatusCode::kDataCorruption);
          auto msg = fmt::format("sync start {} metadata decompression failed: {}",
                                 vChainId,
                                 ZSTD_isError(size) ? ZSTD_getErrorName(size) : "size mismatch");
          XLOG(ERR, msg);
          // 整轮保留损坏原因，对调用者返回启动失败。
          recordGuard.reportWithCode(StatusCode::kDataCorruption);
          co_return makeError(StorageCode::kSyncSendStartFailed, std::move(msg));
        }
        // 只有解码成功且长度完全相符才结束解压计时。
        decompressGuard.succ();
        // 将借用视图切换到原文字节后才能释放压缩输入。
        serialized = decompressed;
        // Deserialization only needs the uncompressed bytes from this point on.
        // 用空字符串交换以提前释放接收缓冲容量。
        std::string{}.swap(dataResult->bytes);
      // 除无压缩和已处理的格式外，其他标识一律拒绝。
      } else if (UNLIKELY(syncStartResult->rdmaPullCompression != SyncStartCompression::NONE)) {
        auto msg = fmt::format("sync start {} returned unsupported compression", vChainId);
        XLOG(ERR, msg);
        // 未知格式按数据损坏上报，不尝试猜测编码。
        recordGuard.reportWithCode(StatusCode::kDataCorruption);
        co_return makeError(StorageCode::kSyncSendStartFailed, std::move(msg));
      }

      // 单独统计序列化字节转换成块记录的耗时和失败。
      auto deserializeGuard = resyncDeserializeMetadataRecorder.record();
      // 在字节所有者离开作用域前还原整份后继向量。
      auto deserializeResult = serde::deserialize(remoteMetas, serialized);
      // 解码失败时不能使用可能只填充了一部分的向量。
      if (UNLIKELY(!deserializeResult)) {
        // 解码阶段保留具体的反序列化错误。
        deserializeGuard.reportWithCode(deserializeResult.error().code());
        auto msg = fmt::format("sync start {} metadata deserialize failed: {}", vChainId, deserializeResult.error());
        XLOG(ERR, msg);
        // 整轮登记同一错误并以启动失败结束。
        recordGuard.reportWithCode(deserializeResult.error().code());
        co_return makeError(StorageCode::kSyncSendStartFailed, std::move(msg));
      }
      // 完整向量已就绪，接收字节随后可随作用域释放。
      deserializeGuard.succ();
    } else {
      // 后继直接返回记录时取消未使用的票据，空票据也可安全取消。
      ticket.cancel();
      // 接管响应内向量，之后与拉取方式共用比较流程。
      remoteMetas = std::move(syncStartResult->metas);
    }
  }

  // 3. syncing.
  // 本地向量拥有后续索引所引用的块元数据。
  ChunkMetaVector chunkMetaVector;
  // 后继采集完成后才读取源端，两份记录可能反映不同时间点。
  auto result = target->storageTarget->getAllMetadata(chunkMetaVector);
  // 本地遍历失败不能把未读出的块视为后继独有。
  if (UNLIKELY(!result)) {
    XLOGF(ERR, "target invalid iterator {}, error {}", targetId, result.error());
    // 记录引擎返回的错误，直接结束本轮。
    recordGuard.reportWithCode(result.error().code());
    co_return makeError(std::move(result.error()));
  }
  // 键视图和记录引用都借用本地向量，移走块号前必须先删除索引项。
  robin_hood::unordered_map<std::string_view, ChunkMeta &> localMetas;
  // 按记录数预留哈希表容量，减少整表建索引时的扩容。
  localMetas.reserve(chunkMetaVector.size());
  // 遍历源端记录，以块号建立供远端逐项查找的索引。
  for (auto &chunkMeta : chunkMetaVector) {
    // 用块号字节视图定位原记录，避免再复制一份整表数据。
    localMetas.insert({std::string_view{chunkMeta.chunkId.data()}, chunkMeta});
  }

  // re-check current chain version.
  {
    // 这里只验证原链版本仍可查到，成功后继续用原快照比较，不替换外层 target。
    auto targetResult = components_.targetMap.getByChainId(vChainId);
    // 当前路由查找失败时放弃已收集的两份记录。
    if (UNLIKELY(!targetResult)) {
      auto msg = fmt::format("sync re-check {} get routing failed: {}", vChainId, targetResult.error());
      XLOG(ERR, msg);
      // 保存路由错误码，返回时包装为同步启动失败。
      recordGuard.reportWithCode(targetResult.error().code());
      co_return makeError(StorageCode::kSyncSendStartFailed, std::move(msg));
    }
  }
  // 扫描成功仍保留探测模式，后续复查若遇到方法不存在，仍可切换到旧查询。
  auto recheckMethod = RecheckMethod::ProbeSyncScan;
  // 标记是否需要在离开比较循环后请求强制下线。
  bool hasFatalEvents = false;
  // 每轮消费一个后继块，匹配成功就从本地索引中移除对应键。
  for (auto &remoteMeta : remoteMetas) {
    // Release per-record strings as the scan advances. The vector storage remains, but dynamic ChunkId/ETag buffers
    // do not stay live while the action lists grow.
    // 正常迭代、跳过和提前退出都会释放当前记录的动态字段。
    SCOPE_EXIT { remoteMeta = ChunkMeta{}; };

    // 1. check exists.
    // 依照后继块号查找本地记录，不依赖两份向量顺序一致。
    auto it = localMetas.find(remoteMeta.chunkId.data());
    // 索引未命中时先记录删除候选，真正删除前还会持锁查询。
    if (it == localMetas.end()) {
      // 转移后继块号，避免清理远端记录时丢失删除依据。
      removeList.push_back(std::move(remoteMeta.chunkId));
      // 单边记录无需执行同名块版本比较。
      continue;
    }

    // 2. check recycle state.
    // 取出本地向量中的原记录，删除索引后该引用仍然有效。
    auto &meta = it->second;

    // 同名块按版本、状态和校验和决策，回收状态只用于转发前判断能否撤销删除。
    auto decision = compareSyncChunks(target, vChainId, meta, remoteMeta, heavyFullSync, stats);
    // 遇到不可接受的已提交版本或校验和冲突就停止构造动作列表。
    if (decision == SyncDecision::Fatal) {
      // 将严重冲突带到循环外统一处理下线。
      hasFatalEvents = true;
      // 此时剩余索引尚未配对，不能按后继缺块处理。
      break;
    }
    // 只有疑似并发删后重建的校验和差异才需要锁内复读。
    if (decision == SyncDecision::Recheck) {
      // 等复查结束后才能清理借出的本地块号，查询方式可被本次探测更新。
      auto result = co_await recheckChunk(target, meta.chunkId, recheckMethod);
      // 复查错误直接退出，不把它转换为下线决定。
      if (UNLIKELY(!result)) {
        // 只有资源忙才允许跳过本次退出冷却。
        retryWithoutDelay = result.error().code() == StorageClientCode::kResourceBusy;
        // 保留复查的具体错误码并向上传播。
        recordGuard.reportWithCode(result.error().code());
        CO_RETURN_ERROR(result);
      }
    }
    // 先移除借用块号的索引，再移动或清空记录以免键视图失效。
    localMetas.erase(it);
    // 同名块只有明确要求写入时才转移到补写列表。
    if (decision == SyncDecision::Write) {
      // 移交源端块号，实际数据由转发层重新读取。
      writeList.emplace_back(std::move(meta.chunkId));
    } else {
      // 将无需补写和复查已通过的块一起计作跳过。
      ++stats.skipCount;
    }
    // 记录已配对且索引已移除，尽早归还动态字段内存。
    meta = ChunkMeta{};
  }

  // 一旦出现严重冲突，放弃已有待办并尝试下线后继。
  if (UNLIKELY(hasFatalEvents)) {
    auto msg = fmt::format("sync {} has fatal events", vChainId);
    XLOG(CRITICAL, msg);

    // 准备向已选后继发送管理请求。
    OfflineTargetReq req;
    // 请求只指定当前快照中的后继编号，仍发往启动时取得的地址，接收端不校验链版本。
    req.targetId = target->successor->targetInfo.targetId;
    // 允许接收方即使只剩最后一个在线目标也执行下线。
    req.force = true;
    // 等待后继应答，下线调用自身失败时优先报告它的错误。
    if (auto offlineResult = co_await components_.syncMessenger.offlineTarget(*addrResult, req, &options);
        UNLIKELY(offlineResult.hasError())) {
      XLOGF(ERR, "error: {}", offlineResult.error());
      // 记录并返回下线错误，不再继续转发。
      recordGuard.reportWithCode(offlineResult.error().code());
      CO_RETURN_ERROR(offlineResult);
    }

    // 下线成功只处置了冲突副本，本轮同步仍以失败结束。
    recordGuard.reportWithCode(StorageCode::kSyncSendStartFailed);
    co_return makeError(StorageCode::kSyncSendStartFailed, std::move(msg));
  }

  // Continue from erase()'s successor instead of rescanning the empty prefix with begin().
  // 遍历未与任何后继键配对的源端记录，每轮从删除返回的位置继续。
  for (auto it = localMetas.begin(); it != localMetas.end();) {
    // 保留对向量元素的引用，哈希表删除不会销毁该元素。
    auto &meta = it->second;
    // 先解除索引对键字节的借用并取得下一位置。
    it = localMetas.erase(it);
    // 后继缺失的源块全部加入补写列表。
    writeList.emplace_back(std::move(meta.chunkId));
    // 移走块号后清理记录中剩余的动态字段。
    meta = ChunkMeta{};
    // 统计通过整表差集发现的后继缺块。
    ++stats.remoteMissCount;
  }

  // 整表路径仅在比较全部完成后汇总差异，转发结果另行记录。
  stats.report(tag);

  // 先释放借用本地记录的索引及其桶空间。
  decltype(localMetas){}.swap(localMetas);
  // 再释放本地元数据向量，待办列表已独立持有块号。
  ChunkMetaVector{}.swap(chunkMetaVector);
  // 归还后继向量的底层容量，避免转发阶段继续占用整表内存。
  std::vector<ChunkMeta>{}.swap(remoteMetas);
  // 两份快照和索引都释放后才交还全局元数据额度。
  metadataGuard.reset();

  // 整表已知全部动作数，删除和写入共用同一个剩余计数。
  auto remainingCount = writeList.size() + removeList.size();
  // 在释放列表前保存计划写入总数供完成日志使用。
  const auto writeCount = writeList.size();
  // 删除总数同样按计划项计，包含随后锁内跳过的操作。
  const auto removeCount = removeList.size();
  // 在首批开始前发布本轮两张列表的总长度。
  setSyncingRemainingChunksCount(remainingCount, tag);
  // 先逐批处理所有删除候选，删除阶段失败就不进入补写阶段。
  for (size_t batchStart = 0; batchStart < removeList.size();) {
    // 将本批排他末端限制在删除列表内，热更新批量只影响后续取值。
    auto batchEnd = std::min(removeList.size(), batchStart + config_.batch_size());
    // 重新按原链版本查路由，避免跨批沿用过期目标。
    auto targetResult = components_.targetMap.getByChainId(vChainId);
    // 无法再定位此链时中止剩余删除和全部补写。
    if (UNLIKELY(!targetResult)) {
      auto msg = fmt::format("sync re-check {} get routing failed: {}", vChainId, targetResult.error());
      XLOG(ERR, msg);
      // 指标记录查找错误，调用方收到同步启动失败。
      recordGuard.reportWithCode(targetResult.error().code());
      co_return makeError(StorageCode::kSyncSendStartFailed, std::move(msg));
    }
    // 用新快照替换旧引用，供整批协程共享。
    target = std::move(*targetResult);
    // 暂存本批删除协程，统一启动并等待。
    std::vector<CoTryTask<void>> batch;
    // 根据尾批实际大小预留任务空间。
    batch.reserve(batchEnd - batchStart);
    // 每个候选只向一个协程移交块号。
    for (auto idx = batchStart; idx < batchEnd; ++idx) {
      // 请求删除后继多出的块，源端若已恢复正常块则在锁内跳过。
      batch.push_back(forward(target, tag, clientId, std::move(removeList[idx]), UpdateType::REMOVE));
    }
    // 等齐本批删除，之后才能替换任务借用的目标指针。
    auto results = co_await folly::coro::collectAllRange(std::move(batch));
    // 逐项检查结果，即使某项失败其余项也可能已经生效。
    for (auto &result : results) {
      // 任一失败都会阻止发送后续批次及完成通知。
      if (UNLIKELY(!result)) {
        XLOGF(ERR, "target {} forward remove failed {}", targetId, result.error());
        // 按单块最终错误上报并返回，不回滚已完成的删除。
        recordGuard.reportWithCode(result.error().code());
        CO_RETURN_ERROR(result);
      }
    }
    // 整批通过才扣除对应候选数，锁内跳过也算处理完毕。
    remainingCount -= results.size();
    // 更新剩余删除与全部待补写的合计数。
    setSyncingRemainingChunksCount(remainingCount, tag);
    // 从本批排他末端继续，不再访问已经移走的块号。
    batchStart = batchEnd;
  }
  // 删除阶段结束即归还列表容量。
  std::vector<ChunkId>{}.swap(removeList);
  // 删除全部通过后再逐批转发补写候选。
  for (size_t batchStart = 0; batchStart < writeList.size();) {
    // 按当前批量和剩余写项确定本批边界。
    auto batchEnd = std::min(writeList.size(), batchStart + config_.batch_size());
    // 补写前也要按原链版本重新定位源目标。
    auto targetResult = components_.targetMap.getByChainId(vChainId);
    // 路由查找失败时中止，已经完成的删除仍然生效。
    if (UNLIKELY(!targetResult)) {
      auto msg = fmt::format("sync re-check {} get routing failed: {}", vChainId, targetResult.error());
      XLOG(ERR, msg);
      // 记录底层路由错误并向外返回同步启动失败。
      recordGuard.reportWithCode(targetResult.error().code());
      co_return makeError(StorageCode::kSyncSendStartFailed, std::move(msg));
    }
    // 后续写任务借用本批最新的目标快照。
    target = std::move(*targetResult);
    // 先收集本批补写协程，再并发等待结果。
    std::vector<CoTryTask<void>> batch;
    // 预留恰好容纳本批写任务的空间。
    batch.reserve(batchEnd - batchStart);
    // 逐一移交候选块号，内容读取留到获得源块锁之后。
    for (auto idx = batchStart; idx < batchEnd; ++idx) {
      // 以整块补写方式转发，源块已删除时会在锁内跳过。
      batch.push_back(forward(target, tag, clientId, std::move(writeList[idx]), UpdateType::WRITE));
    }
    // 等待所有补写返回后再复用批次变量和目标引用。
    auto results = co_await folly::coro::collectAllRange(std::move(batch));
    // 检查每个块的最终状态，不能仅凭批次收集完成判断成功。
    for (auto &result : results) {
      // 任一写失败都要保留未完成状态，不能通知后继已追平。
      if (UNLIKELY(!result)) {
        XLOGF(ERR, "target {} forward write failed {}", targetId, result.error());
        // 上报首个检查到的失败并原样返回。
        recordGuard.reportWithCode(result.error().code());
        CO_RETURN_ERROR(result);
      }
    }
    // 成功整批扣减后只剩尚未尝试的补写候选。
    remainingCount -= results.size();
    // 将新剩余值发布给该链版本的监控指标。
    setSyncingRemainingChunksCount(remainingCount, tag);
    // 游标越过已移交的块号，下轮从首个未处理项开始。
    batchStart = batchEnd;
  }
  // 完成通知前释放补写列表的底层容量。
  std::vector<ChunkId>{}.swap(writeList);

  // 4. sync done.
  {
    // 两类动作全部通过才构造完成请求，空列表也要通知后继。
    SyncDoneReq syncDoneReq;
    // 用原链版本约束后继的本地状态发布。
    syncDoneReq.vChainId = vChainId;

    // 从最后持有的目标快照取地址，无批次时可能仍是初始快照。
    auto addrResult = target->getSuccessorAddrs();
    // 无法取得后继地址时即使待办已清空也不能算同步成功。
    if (UNLIKELY(!addrResult)) {
      XLOGF(ERR, "sync start get successor addr error: {}", addrResult.error());
      // 记录并原样返回地址错误。
      recordGuard.reportWithCode(addrResult.error().code());
      co_return makeError(std::move(addrResult.error()));
    }
    // 等后继按链版本将本地状态发布为 UPTODATE，此调用未传入启动阶段的超时选项。
    auto syncDoneResult = co_await components_.syncMessenger.syncDone(*addrResult, syncDoneReq);
    // 通信或方法执行失败时，源端不能确认完成通知已生效。
    if (UNLIKELY(!syncDoneResult)) {
      auto msg = fmt::format("sync done {} request failed: {}", vChainId, syncDoneResult.error());
      XLOG(ERR, msg);
      // 保留底层错误码，对外归为发送完成通知失败。
      recordGuard.reportWithCode(syncDoneResult.error().code());
      co_return makeError(StorageCode::kSyncSendDoneFailed, std::move(msg));
    }
    // 调用成功后还要检查内层结果，零长度成功值与错误必须区分。
    if (UNLIKELY(!syncDoneResult->result.lengthInfo)) {
      auto msg = fmt::format("sync done {} request failed: {}", vChainId, syncDoneResult->result.lengthInfo.error());
      XLOG(ERR, msg);
      // 按后继返回的操作错误记录失败原因。
      recordGuard.reportWithCode(syncDoneResult->result.lengthInfo.error().code());
      co_return makeError(StorageCode::kSyncSendDoneFailed, std::move(msg));
    }
  }

  // 只有完成通知的外层与内层都成功才标记整轮成功。
  recordGuard.succ();
  XLOGF(INFO, "sync done chain {} target {} update {} remove {}", vChainId, targetId, writeCount, removeCount);
  co_return Void{};
}

// 为一个块的多次尝试共用并发额度和最终结果样本。
CoTryTask<void> ResyncWorker::forward(const TargetPtr &target,
                                      const monitor::TagSet &tag,
                                      const ClientId &clientId,
                                      ChunkId chunkId,
                                      UpdateType updateType) {
  // Charge each chunk rather than each caller batch. Acquire before the chunk lock and update channel so waiters do not
  // pin either resource while the forward path is saturated.
  // 所有链按块竞争同一额度，守卫跨越外层退避，退出时唤醒排队者或归还名额。
  auto concurrencyGuard = co_await forwardConcurrencyLimiter_.lock(0);
  // 按最初计划的删除或补写分类，等到名额后才开始计时。
  auto recordGuard =
      updateType == UpdateType::REMOVE ? syncingRemoveRecorder.record(tag) : syncingWriteRecorder.record(tag);
  // 仅请求被拒、过期或带宽限流触发外层退避，预算用尽返回原错误，重试前还须复核目标。
  auto result = co_await components_.reliableForwarding.retryResyncChunk(*target, stopping_, [&] {
    // 回调每次复制原块号重新尝试，上一次的块锁和通道已随协程退出释放。
    return forwardOnce(target, clientId, chunkId, updateType);
  });
  // 所有尝试合并为一个结果样本，锁内决定无需操作也记成功。
  recordGuard.reportWithCode(result ? StatusCode::kOK : result.error().code());
  // 将最终状态交给等待本批的收集协程。
  co_return result;
}

// 在源块独占锁内验证扫描决定并等待可靠转发返回。
CoTryTask<void> ResyncWorker::forwardOnce(const TargetPtr &target,
                                          const ClientId &clientId,
                                          ChunkId chunkId,
                                          UpdateType updateType) {
  // 等待信号由协程帧持有，声明在锁守卫之前以便解锁时仍然有效。
  folly::coro::Baton baton;
  // 与普通更新的批量锁共用本目标的块号队列，防止查询后到转发结束之间插入同块写入。
  auto lockGuard = target->storageTarget->lockChunk(baton, chunkId, "sync");
  // 未立即取得独占权时已在队列中，不能再次登记同一把锁。
  if (!lockGuard.locked()) {
    XLOGF(WARNING, "target {} chunk {} wait lock, current tag: {}", *target, chunkId, lockGuard.currentTag());
    // 挂起到前序持有者释放并通知本次等待，此时尚未占用更新通道。
    co_await lockGuard.lock();
  }

  // 源端缺块但仍要转发删除时保留此默认容量，存在的块改用实际容量。
  auto chunkSize = 512_KB;
  // 扫描与执行之间可能发生前台更新，持锁后必须重新查源端元数据。
  auto chunkResult = target->storageTarget->queryChunk(chunkId);
  // 查询成功时结合动作和回收状态判断旧计划是否仍适用。
  if (chunkResult) {
    // chunk exists.
    // 计划删除却发现源端已有正常块时取消删除，避免抹掉之后重建的数据。
    if (updateType == UpdateType::REMOVE && chunkResult->recycleState == RecycleState::NORMAL) {
      XLOGF(WARNING, "target {} chunk {} has been updated, skip remove", *target, chunkId);
      // 单独统计因源端更新而撤销的删除。
      syncingSkipRemoveAfterUpdate.addSample(1);
      // 按已处理返回，作用域退出时释放块锁。
      co_return Void{};
    }
    // 用当前内部文件记录的块容量为后续整块读取选择缓冲区。
    chunkSize = chunkResult->innerFileId.chunkSize;  // use latest chunk size.
  // 只有明确的元数据不存在才可按缺块处理，删除仍要传给后继。
  } else if (chunkResult.error().code() == StorageCode::kChunkMetadataNotFound) {
    // chunk does not exist.
    // 计划补写的源块已经消失，不能继续读取旧内容。
    if (updateType == UpdateType::WRITE) {
      XLOGF(WARNING, "target {} chunk {} has been removed, skip updated", *target, chunkId);
      // 记录此次因并发删除而取消的写入。
      syncingSkipUpdateAfterRemove.addSample(1);
      // 正常结束这项待办，不分配更新通道。
      co_return Void{};
    }
  } else {
    // 其他查询错误无法判断块是否存在，传回原始错误并释放锁。
    co_return makeError(std::move(chunkResult.error()));
  }

  // 只有确需转发的动作才占用去重通道。
  UpdateChannel channel;
  // 通道池耗尽时立即失败，避免持块锁等待可复用编号。
  if (UNLIKELY(!updateChannelAllocator_.allocate(channel))) {
    XLOGF(ERR, "no channel to forward sync write");
    // 通道耗尽不重试单块，若整批返回此错误，分页路径免冷却，整表路径仍从退出时计时。
    co_return makeError(StorageClientCode::kResourceBusy);
  }
  // 后续任一路径退出时先归还通道再释放块锁，内层重试期间保持同一通道。
  auto channelGuard = folly::makeGuard([&] { updateChannelAllocator_.release(channel); });

  // 构造内部副本更新，补写的数据和真实版本由可靠转发层读回。
  UpdateReq req;
  // 保留删除或补写动作，删除无需读取整块内容。
  req.payload.updateType = updateType;
  // 使用刚在锁内复核的块号，避免转发对象与持锁对象错位。
  req.payload.key.chunkId = chunkId;
  // 把本轮链版本带到转发层，避免换版后沿用原修复计划。
  req.payload.key.vChainId = target->vChainId;
  // 补写从块首开始覆盖，不沿用前台写入的局部偏移。
  req.payload.offset = 0;
  // 提供读取容量，实际发送长度由整块读取结果决定。
  req.payload.chunkSize = chunkSize;
  // 先填初始版本，向同步中后继补写时由整块读取结果替换。
  req.payload.updateVer = ChunkVer{1};
  // 用链版本和源目标组成的标识区分不同同步发送方。
  req.tag.clientId = clientId;
  // 指定整块读取重算校验和时使用的算法。
  req.payload.checksum.type = ChecksumType::CRC32C;
  // 为新尝试原子分配请求号，同一次内层转发重试复用该请求。
  req.tag.requestId = RequestId{++requestId_};
  // 随请求携带借出的通道及序号，供接收方识别重复更新。
  req.tag.channel = channel;
  // 归入专用同步用户，便于服务端按同步流量执行限速。
  req.userInfo.uid = kResyncWorkerUid;
  // 表明请求来自副本转发，接收端按内部更新路径处理。
  req.options.fromClient = false;
  // 标明同步操作，使补写按整块镜像构造请求。
  req.options.isSyncing = true;
  // 先使用当前链版本，整块读取后转发器会改用读出的提交链版本。
  req.options.commitChainVer = target->vChainId.chainVer;
  // 标识后台同步来源，供转发重试和后继准入逻辑区分普通写入。
  req.options.fromResyncWorker = true;

  // 为单个更新提供提交上下文，源端没有随前台写入准备好的块句柄。
  CommitContext commitCtx;
  // 传入可替换的指针副本，内层刷新路由时不改动同批其他协程借用的指针。
  TargetPtr t = target;
  // 给本次内部转发建立独立的服务请求上下文。
  ServiceRequestContext requestCtx{"resync"};
  // 传 false 要求链版本完全匹配，内层重试仍持锁和通道，准入拒绝则直接返回并释放两者。
  auto forwardResult = co_await components_.reliableForwarding.forwardWithRetry(requestCtx, req, t, commitCtx, false);
  // 以更新结果中的长度或错误判定成败，失败时由作用域守卫归还通道和锁。
  CO_RETURN_ON_ERROR(forwardResult.lengthInfo);

  // 单块只向批次报告成功，无需把字节数带回比较阶段。
  co_return Void{};
}

// 在复查时获取后继单个块的最新元数据，区分确实缺失与查询失败。
CoTryTask<std::optional<SyncChunkMeta>> ResyncWorker::fetchRecheckMetadata(const Target &target,
                                                                           const ChunkId &chunkId,
                                                                           RecheckMethod &method) {
  // 从复查阶段刷新的目标快照重新取后继地址。
  auto addresses = target.getSuccessorAddrs();
  // 地址获取失败时不能把后继当作缺块。
  CO_RETURN_ON_ERROR(addresses);
  // 两种查询方式共用同一组请求选项。
  net::UserRequestOptions options;
  // 使用同步启动超时约束单次远端复查请求。
  options.timeout = config_.sync_start_timeout();

  // 尚未确定只能用旧接口时，优先按版本和目标号精确扫描。
  if (method != RecheckMethod::QueryChunk) {
    // Appending the smallest encoded byte gives the exclusive end of this one ID in sync scan order.
    // 复制块号以构造排他上界，不改动调用方持有的键。
    auto endId = chunkId.data();
    // 空键追加 0x80，有序键追加 0，反码键追加 0xff，使新增字节编码后均为零。
    endId.push_back(endId.empty() ? char(0x80) : chunkId.isOrdered() ? char(0) : char(0xff));
    // 用原链版本和后继编号限定接收目标，并把扫描范围缩到这一个键。
    SyncScanReq req{.vChainId = target.vChainId,
                    .targetId = target.successor->targetInfo.targetId,
                    // 包含候选块号本身，排除刚构造的下一个编码键。
                    .begin = SyncChunkBoundary::fromChunkId(chunkId.data()),
                    .upperBound = SyncChunkBoundary::fromChunkId(endId),
                    // 只需一条已提交记录，仍须校验返回范围。
                    .maxCommitted = 1};

    // 在源块锁仍被持有时等待后继扫描，后继独立核验自身身份和状态。
    auto page = co_await components_.syncMessenger.syncScan(*addresses, req, &options);
    // 方法调用成功后还不能直接把空向量当成缺块。
    if (page) {
      // 核验覆盖进度、键序及范围，单键区间内至多能有一条合法记录。
      CO_RETURN_ON_ERROR(validateSyncChunkPage(*page, req.begin, req.upperBound));
      // 通过校验的空页才表示此刻后继没有该块。
      if (page->entries.empty()) co_return std::nullopt;
      // 移出唯一候选，避免返回指向临时页的引用。
      co_return std::move(page->entries.front());
    }
    // 仅整表探测遇到方法不存在可换接口，分页复查或其他失败都必须上抛。
    if (method != RecheckMethod::ProbeSyncScan || page.error().code() != RPCCode::kInvalidMethodID) {
      // 保留扫描失败原因，不把超时等错误误解为后继缺块。
      co_return makeError(std::move(page.error()));
    }
    // 把兼容方式写回本轮共享变量，后续候选直接使用旧查询。
    method = RecheckMethod::QueryChunk;
  }

  // An empty ID asks legacy queryChunk for target information only.
  // 旧查询把空块号解释为仅查询目标，无法据此判断块是否存在。
  if (chunkId.data().empty()) {
    // 无法可靠复查时结束同步，避免把缺少元数据字段当成正常缺块。
    co_return makeError(StorageCode::kSyncSendStartFailed, "legacy queryChunk cannot recheck an empty chunk ID");
  }
  // 旧请求只携带链号和块号，版本与实际目标必须在响应中补验。
  QueryChunkReq req{.chainId = target.vChainId.chainId, .chunkId = chunkId};
  // 请求后继返回目标身份及单块查询结果。
  auto response = co_await components_.syncMessenger.queryChunk(*addresses, req, &options);
  // 先检查外层调用结果，失败时没有可信的目标信息。
  CO_RETURN_ON_ERROR(response);
  // This RPC routes by unversioned chain ID. Verify the identity in its response before interpreting a miss.
  // 借用响应中的目标描述，核验后才能读取块级结果。
  const auto &peer = response->target;
  // 必须是原后继、原链版本且公开同步中、本地在线，任一变化都会使复查失效。
  if (peer.targetId != target.successor->targetInfo.targetId || peer.vChainId != target.vChainId ||
      peer.publicState != flat::PublicTargetState::SYNCING || peer.localState != flat::LocalTargetState::ONLINE) {
    // 返回路由不匹配，避免采信另一副本的缺块或校验和值。
    co_return makeError(StorageClientCode::kRoutingVersionMismatch, "checksum recheck successor changed");
  }
  // 目标身份通过后再区分引擎返回的缺失和其他错误。
  const auto &meta = response->meta;
  // 只把明确的元数据未找到转换为成功的空值。
  if (!meta && meta.error().code() == StorageCode::kChunkMetadataNotFound) co_return std::nullopt;
  // 其他块级失败原样终止，不能与源端缺失配成两端均空。
  CO_RETURN_ON_ERROR(meta);
  // 将旧接口元数据投影为与扫描路径一致的版本、状态和校验和字段。
  co_return SyncChunkMeta{chunkId,
                          meta->updateVer,
                          meta->commitVer,
                          meta->chainVer,
                          meta->chunkState,
                          meta->checksum()};
}

// 在源块锁内重新配对两端记录，排除跨扫描时刻的删后重建。
CoTryTask<void> ResyncWorker::recheckChunk(TargetPtr &target, const ChunkId &chunkId, RecheckMethod &method) {
  // TargetPtr owns a whole routing snapshot. Replace the caller's pointer before waiting on each candidate.
  // 每次刷新都对照调用方当前快照，只有同一对目标才允许继续复查。
  auto refreshTarget = [&]() -> Result<Void> {
    // 收到停止请求时放弃后续锁等待或远端结果判读。
    if (stopping_) {
      return makeError(RPCCode::kRequestRefused, "resync worker is stopping");
    }
    // 按原链版本重新取目标，不允许自动改用新版本。
    CHECK_RESULT(current, components_.targetMap.getByChainId(target->vChainId));
    // 源目标、存储实例、源端状态及同步中后继必须保持一致，否则旧锁或比较对象已不适用。
    if (current->targetId != target->targetId || current->storageTarget != target->storageTarget ||
        current->localState != target->localState || current->publicState != target->publicState ||
        !current->successor || !target->successor ||
        current->successor->targetInfo.targetId != target->successor->targetInfo.targetId ||
        current->successor->targetInfo.publicState != flat::PublicTargetState::SYNCING) {
      // 以路由变化结束复查，不将身份漂移上报为内容损坏。
      return makeError(StorageClientCode::kRoutingVersionMismatch, "checksum recheck target changed");
    }
    // 通过引用替换调用方指针，避免继续持有旧快照内所有目标。
    target = std::move(current);
    return Void{};
  };
  // 排队等块锁前先验证本次复查仍有意义。
  CO_RETURN_ON_ERROR(refreshTarget());

  // 保持等待信号存活至锁守卫析构之后。
  folly::coro::Baton baton;
  // 与前台更新共用源端单块独占锁，把本地读取和远端复查置于同一持锁区间。
  auto lock = target->storageTarget->lockChunk(baton, chunkId, "resync checksum recheck");
  // 已有同块持有者时等待交接，不能先读取可能变化的本地版本。
  if (!lock.locked()) {
    // 等锁管理器通知取得独占权，等待期间路由仍可能变化。
    co_await lock.lock();
  }
  // 获锁后复核存储实例，防止用旧目标上的锁保护新目标的记录。
  CO_RETURN_ON_ERROR(refreshTarget());
  // 本地向量保留候选记录，直到远端调用和校验和比较完成。
  ChunkMetaVector local;
  // 从候选键开始最多读取一条，沿用整表元数据的版本与校验和表示。
  CO_RETURN_ON_ERROR(target->storageTarget->getAllMetadata(local, &chunkId, 1));
  // 下界查询可能返回下一个更大的键，只有精确命中才视为源块存在。
  const auto *source = !local.empty() && local.front().chunkId == chunkId ? &local.front() : nullptr;

  // 保持源块锁等待后继复读，该锁不阻止远端独立换版。
  auto remoteResult = co_await fetchRecheckMetadata(*target, chunkId, method);
  // 查询失败直接退出并释放源锁，不能当作后继记录消失。
  CO_RETURN_ON_ERROR(remoteResult);
  // 借用可选记录，空值专门表示已确认的后继缺块。
  const auto &remote = *remoteResult;
  // 远端等待结束后再次核对身份，避免解释已过期的响应。
  CO_RETURN_ON_ERROR(refreshTarget());

  // 两端复读都未命中时直接跳过，无需按初次扫描的记录补写或删除。
  if (!source && !remote) {
    co_return Void{};
  }
  // 定义可稳定比较的提交条件，状态和版本必须同时满足。
  auto committed = [](const auto &meta) {
    // 仅有提交标志还不够，最新更新也必须已提交。
    return meta.chunkState == ChunkState::COMMIT && meta.updateVer == meta.commitVer;
  };
  // 单边缺失、任一端尚未提交或两端版本不一致，都无法确认同版本内容冲突。
  if (!source || !remote || !committed(*source) || !committed(*remote) || source->commitVer != remote->commitVer ||
      source->chainVer != remote->chainVer) {
    // 中止本轮留待重新扫描，不用变化中的记录触发强制下线。
    co_return MAKE_ERROR_F(StorageCode::kSyncSendStartFailed,
                           "chunk {} changed during checksum recheck on chain {}",
                           chunkId,
                           target->vChainId);
  }
  // 只要求复读时两端相符，即使都已推进到与初次扫描不同的版本也可通过。
  if (source->checksum == remote->checksum) {
    // 告知比较循环跳过此块，无需另发补写。
    co_return Void{};
  }
  // 持锁复查仍有差异时上报读校验和冲突，区别于初次扫描异常。
  ImportantEvent::reportNoexcept(ImportantEvent::Type::ReadChecksumMismatch,
                                 "resync_worker",
                                 [&](ImportantEvent &event) {
                                   // 记录两端身份、提交版本及期望和实际校验和，便于定位同版本内容分歧。
                                   event.addField("operation", "resync_checksum_recheck")
                                       .addField("target_id", fmt::format("{}", target->targetId))
                                       .addField("successor_target_id",
                                                 fmt::format("{}", target->successor->targetInfo.targetId))
                                       .addField("chain_id", target->vChainId.chainId.toUnderType())
                                       .addField("chain_version", target->vChainId.chainVer.toUnderType())
                                       .addField("chunk_id", fmt::format("{}", chunkId))
                                       .addField("commit_version", source->commitVer.toUnderType())
                                       .addField("expected_checksum", fmt::format("{}", source->checksum))
                                       .addField("actual_checksum", fmt::format("{}", remote->checksum))
                                       .addMetricTag(monitor::TagKey::kTag, "resync_checksum_recheck");
                                 });
  // 将两端复读记录带入错误信息，保留复查时的版本现场。
  auto msg = fmt::format("chain {} committed checksum mismatch under chunk lock, source {}, successor {}",
                         target->vChainId,
                         *source,
                         *remote);
  XLOG(CRITICAL, msg);
  // 返回校验和不匹配并释放块锁，调用方终止本轮而不进入比较阶段的强制下线分支。
  co_return makeError(StorageCode::kChecksumMismatch, std::move(msg));
}

}  // namespace hf3fs::storage
