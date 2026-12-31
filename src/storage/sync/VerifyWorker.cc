#include "storage/sync/VerifyWorker.h"

#include <folly/ScopeGuard.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/Sleep.h>

#include "common/monitor/Recorder.h"
#include "common/utils/Duration.h"
#include "common/utils/ExponentialBackoffRetry.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/Result.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/storage/Common.h"
#include "storage/event/Event.h"
#include "storage/service/Components.h"
#include "storage/service/TargetMap.h"
#include "storage/sync/ResyncWorker.h"
#include "storage/update/UpdateJob.h"

namespace hf3fs::storage {
namespace {

// 按任务标签记录整链校验的耗时和最终状态码，重同步另用自己的记录器。
monitor::OperationRecorder verifyRecorder{"storage.verify", std::nullopt, /*recordErrorCode=*/true};
// 统计一批块从等待本地锁到汇总所有副本结果的开销。
monitor::OperationRecorder getAllChunkMetasRecorder{"storage.get_all_chunk_metas",
                                                    std::nullopt,
                                                    /*recordErrorCode=*/true};
// 单独记录向一个副本批读和解析逐块结果的开销。
monitor::OperationRecorder getChunkMetasRecorder{"storage.get_chunk_metas", std::nullopt, /*recordErrorCode=*/true};
// 记录整批修复等待的结果，便于与前面的扫描阶段区分。
monitor::OperationRecorder waitBatchForwardRecorder{"storage.wait_batch_forward",
                                                    std::nullopt,
                                                    /*recordErrorCode=*/true};
// 按任务报告尚未比较的块数，退出时清零。
monitor::ValueRecorder verifyRemainingChunksCount{"storage.verify.remaining_chunks_count", std::nullopt, false};

// 在已知元数据不同的前提下，判断差异能否按后继落后来修复。
inline bool chunkMetaLag(const VerifyWorker::Meta &remote, const VerifyWorker::Meta &local) {
  // 只有一侧存在该块时，后续按本地是否存在决定补写还是删除。
  if (remote.hasChunk ^ local.hasChunk) {
    return true;
  }

  // chain version lag.
  // 后继提交时的链版本较旧，允许用本地内容覆盖。
  if (remote.chainVer < local.chainVer) {
    return true;
  }

  // remote uncommitted.
  // 即使后继的提交链版本不低于本地，更新版本与提交版本不同也允许补写。
  if (remote.updateVer != remote.commitVer) {
    return true;
  }

  // 例如双方均已提交且链版本相同，单凭后继的块版本较小不能判为可修复。
  return false;
}

// 判断排除块标签后是否仍有差异，避免忽略版本或内容校验信息的变化。
inline bool chunkMetaEqExceptEtag(const VerifyWorker::Meta &remote, const VerifyWorker::Meta &local) {
  // 按反射字段顺序比较，遇到首个不相等的字段就终止。
  return refl::Helper::iterate<VerifyWorker::Meta>([&](auto type) {
    // 编译时只为标签字段跳过取值比较。
    if constexpr (type.name == "etag") {
      // 让遍历继续检查标签以外的字段。
      return true;
    } else {
      // 用同一成员指针读取两边的值，新加入的反射字段也会参与。
      return remote.*(type.getter) == local.*(type.getter);
    }
  });
}

}  // namespace

// 绑定组件生命周期内的配置和服务，预先分开调度线程与两类任务池。
VerifyWorker::VerifyWorker(const Config &config, Components &components)
    // 保存配置引用，使执行中的任务能在检查点读取热更新值。
    : config_(config),
      // 通过所属组件访问同一份目标表和转发服务。
      components_(components),
      // 固定一个线程运行轮询，避免条件变量等待占用任务池工作线程。
      executors_(std::make_pair(1, 1), std::make_shared<folly::NamedThreadFactory>("VerifyLoop")),
      // 校验池负责需要重算校验和的整链扫描。
      verifyPool_(config_.verify_pool(), "Verify"),
      // 同步池独立排队，避免与周期校验共用队列。
      resyncPool_(config_.resync_pool(), "Resync"),
      // 按通道配置建立供并发修复复用的编号池。
      updateChannelAllocator_(config_.num_channels()),
      // 用校验批次上限约束并发持锁读取的规模。
      verifyConcurrencyLimiter_(config_.verify_concurrency_limiter()),
      // 重同步只查元数据，单独控制其并发批数。
      resyncConcurrencyLimiter_(config_.resync_concurrency_limiter()),
      // 转发另有限额，扫描完成后不再占用扫描额度。
      forwardConcurrencyLimiter_(config_.forward_concurrency_limiter()) {}

// 由组件启动两个消费池，再让轮询线程提交任务。
Result<Void> VerifyWorker::start() {
  // 先启动校验消费者，此处未向调用方传播池的启动结果。
  verifyPool_.start();
  // 即使未启用重同步调度也启动该池，返回值同样未检查。
  resyncPool_.start();
  // 回调捕获工作器指针，停机时须等待轮询结束。
  executors_.add([this] { loop(); });
  // 标记轮询已提交，供停机路径决定是否等待。
  started_ = true;
  // 返回只表示执行完启动步骤，不代表任务已被消费。
  return Void{};
}

// 先阻止继续调度，再等待两个任务池停止。
Result<Void> VerifyWorker::stopAndJoin() {
  // 发布停机请求，轮询和外层修复重试都读取此标志。
  stopping_ = true;
  // 唤醒可能正在定时等待的单个轮询线程。
  cond_.notify_one();
  // 只在已启动且轮询尚未确认退出时等待，未启动则跳过。
  for (int i = 0; started_ && !stopped_; ++i) {
    // 每五次检查输出一次等待日志，首次检查也会输出。
    XLOGF_IF(INFO, i % 5 == 0, "Waiting for VerifyWorker@{}::loop stop...", fmt::ptr(this));
    // 间隔一百毫秒再检查退出标志，避免忙等。
    std::this_thread::sleep_for(100_ms);
  }
  // 轮询不再投递后等待校验池收尾，设置停止标志不会取消在途批读。
  verifyPool_.stopAndJoin();
  // 接着等待重同步池停机，此处也不转交池的返回值。
  resyncPool_.stopAndJoin();
  // 两次停机调用返回后向组件报告成功。
  return Void{};
}

// 周期读取路由快照，合并同链候选并在投递前预占任务状态。
void VerifyWorker::loop() {
  // 每轮开始前检查停机请求，避免退出后再扫描目标。
  while (!stopping_) {
    // 此锁配合条件变量等待，任务占位另由链号对应的分片锁保护。
    auto lock = std::unique_lock(mutex_);
    // 每轮先等待五百毫秒，停机通知可提前唤醒，超时后才取目标表快照。
    if (cond_.wait_for(lock, 500_ms, [&] { return stopping_.load(); })) {
      // 直接进入循环后的退出确认。
      break;
    }

    // 保留本轮目标表快照，避免筛选过程中混用不同版本的成员信息。
    auto snapshot = components_.targetMap.snapshot();
    // 以链号合并候选，本轮每条链最多投递一种任务。
    robin_hood::unordered_map<ChainId, Job> jobs;

    // 热开关关闭时跳过校验候选，仍可处理重同步。
    if (config_.enable_verify()) {
      // 遍历本机管理的目标，从中找出可发起校验的链头。
      for (auto &[targetId, target] : snapshot->getTargets()) {
        // 要求本地状态为最新且承担链头角色，避免每个副本都发起校验。
        if (target.upToDate() && target.isHead) {
          // 默认跳过含同步中成员的链，显式允许时才放宽筛选。
          if (std::all_of(target.chainAddresses.begin(),
                          target.chainAddresses.end(),
                          [](auto &a) { return a.publicState != flat::PublicTargetState::SYNCING; }) ||
              config_.verify_syncing_chain()) {
            // 保存选中时的链版本，执行时再查表核实。
            jobs[target.vChainId.chainId] = Job{.type = JobType::Verify, .vChainId = target.vChainId};
          }
        }
      }
    }

    // 启用后原重同步工作器跳过调度，由这里接管候选链。
    if (config_.enable_resync()) {
      // 目标表在本地服务目标选中同步中的后继时记下这些链。
      auto syncingChains = snapshot->syncingChains();
      // 同步任务由此处接管后仍更新原有的剩余目标指标。
      ResyncWorker::setSyncingRemainingTargetsCount(syncingChains.size());
      // 逐条加入需要向后继补数据的链。
      for (auto &vChainId : syncingChains) {
        // 先覆盖同链校验候选，即使重同步随后因冷却或在途被跳过，本轮也不补投校验。
        jobs[vChainId.chainId] = Job{.type = JobType::Resync, .vChainId = vChainId};
      }
    }

    // 按候选表逐条尝试投递，各链独立判断间隔和在途状态。
    for (auto &pair : jobs) {
      // 遍历期间也响应停机，减少停止后继续入队的任务。
      if (stopping_) {
        // 放弃本轮其余候选，已投递的任务由池负责收尾。
        break;
      }
      // 读取本次校验所需的最短完整扫描间隔。
      auto verifyTaskInterval = config_.verify_task_interval();
      // 引用候选中的任务，获准后再移动给协程。
      auto &job = pair.second;
      // 在同一分片锁内检查时间和占位，避免与协程退出清理交错。
      bool succ = shards_.withLock(
          [&job, verifyTaskInterval](TaskStatusMap &taskStatusMap) {
            // 首次看到链号时建立默认记录，后续版本复用该记录。
            auto &status = taskStatusMap[job.vChainId.chainId];
            // 只检查同类型的在途标记，不排斥另一类型此前已入队的任务。
            if (job.isResync() ? status.inResyncProgress : status.inVerifyProgress) {
              XLOGF(DBG, "{} is in progress", job);
              // 同类任务尚未退出，保留原占位并跳过本轮。
              return false;
            // 重同步距上次退出或投递失败至少三十秒才可重试。
            } else if (job.isResync() && RelativeTime::now() - status.lastResyncTime >= 30_s) {
              // 锁内预占重同步名额，返回真让锁外代码尝试入队。
              return status.inResyncProgress = true;
            // 校验既要满足三十秒冷却，也要满足距上次完整扫描的配置间隔。
            } else if (job.isVerify() && RelativeTime::now() - status.lastVerifyTime >= 30_s &&
                       RelativeTime::now() - status.lastVerifySuccTime >= verifyTaskInterval) {
              // 在释放分片锁前标记校验在途，覆盖排队和执行两个阶段。
              return status.inVerifyProgress = true;
            }
            // 时间条件未满足，不修改标记，下轮再判断。
            return false;
          },
          job.vChainId.chainId);
      // 只有成功占位的任务才进入非阻塞投递路径。
      if (succ) {
        // 先保存链号，入队移动任务后仍能准确撤销占位。
        auto chainId = job.vChainId.chainId;
        // 根据任务类型选择对应的队列和失败清理字段。
        if (job.isVerify()) {
          // 校验池拒收时协程不会执行，调度线程必须自行清理。
          if (!verifyPool_.tryEnqueue(startHandle(this, std::move(job)))) {
            // 重新锁住同一分片，将释放占位与更新时间作为一次操作。
            shards_.withLock(
                [chainId](TaskStatusMap &taskStatusMap) {
                  // 通过移动前保存的链号找回预占记录。
                  auto &status = taskStatusMap[chainId];
                  // 允许之后的轮询重新选择这条链校验。
                  status.inVerifyProgress = false;
                  // 把投递失败也计入冷却，避免队列满时每轮立即重投。
                  status.lastVerifyTime = RelativeTime::now();
                },
                chainId);
          }
        } else {
          // 重同步池拒收时同样没有执行退出回调来释放名额。
          if (!resyncPool_.tryEnqueue(startHandle(this, std::move(job)))) {
            // 在链号对应的锁内撤销重同步占位，不触碰校验记录。
            shards_.withLock(
                [chainId](TaskStatusMap &taskStatusMap) {
                  // 找回本次重同步预占的状态项。
                  auto &status = taskStatusMap[chainId];
                  // 清除重同步标记，使后续轮次可以重新投递。
                  status.inResyncProgress = false;
                  // 从拒收时开始计算重同步的三十秒冷却。
                  status.lastResyncTime = RelativeTime::now();
                },
                chainId);
          }
        }
      }
    }
  }
  // 这里只确认轮询不再投递，批读会在重试或比较前检查此标志，两个池尚待停机。
  stopped_ = true;
  XLOGF(INFO, "VerifyWorker@{}::loop stopped", fmt::ptr(this));
}

// 池中协程按值持有任务，等待整链处理结束后统一报告结果。
CoTask<void> VerifyWorker::startHandle(VerifyWorker *self, Job job) {
  XLOGF(INFO, "{} started!", job);
  // 将链号和版本组成实例标识，再以任务类型区分指标。
  job.tag = monitor::instanceTagSet(fmt::format("{}-{}", job.vChainId.chainId, job.vChainId.chainVer),
                                    std::string{magic_enum::enum_name(job.type)});
  // 校验使用本地记录器，重同步复用原工作器的记录器。
  auto recordGuard = (job.isVerify() ? verifyRecorder : ResyncWorker::getResyncRecorder()).record(job.tag);
  // 借出协程帧中的任务，直到所有批次和后处理返回。
  auto result = co_await self->handleJob(job);
  // 将最终错误码或成功码交给整链指标，保留失败原因。
  recordGuard.reportWithCode(result.hasError() ? result.error().code() : StatusCode::kOK);
  // 按结果有无值分别记录完成或失败，重投由轮询决定。
  if (result.hasValue()) {
    XLOGF(INFO, "{} finished!", job);
  } else {
    XLOGF(INFO, "{} failed: {}", job, result.error());
  }
}

// 扫描各副本块号的并集，在整链扫描完成后集中处理差异。
CoTryTask<Void> VerifyWorker::handleJob(Job &job) {
  // 在首次可能返回错误前注册退出清理，确保失败也释放占位。
  auto chainIdSyncGuard = folly::makeGuard([&] {
    // 与调度方共用分片锁，防止看到已释放却未更新时间的中间状态。
    shards_.withLock(
        [&](TaskStatusMap &syncingChainIds) {
          XLOGF(DBG9, "sync exit chain {}", job.vChainId);
          // 按任务最初的链号更新状态，即使执行时路由已换版。
          auto &status = syncingChainIds[job.vChainId.chainId];
          // 重同步只维护最近尝试时间，不受周期校验间隔影响。
          if (job.isResync()) {
            // 清除重同步执行标记，保留独立的校验占位。
            status.inResyncProgress = false;
            // 从本次退出时刻开始计算下一次重同步等待时间。
            status.lastResyncTime = RelativeTime::now();
          } else {
            // 校验成功和失败均须释放同类任务的占位。
            status.inVerifyProgress = false;
            // 记录本次退出时间，限制未扫完时的重试频率。
            status.lastVerifyTime = RelativeTime::now();
            // 以扫描完成为准，后续发现差异或更新目标表失败也会进入此分支。
            if (job.scanCompleted) {
              // 刷新长间隔的起点，与目标表中的校验时间戳分开维护。
              status.lastVerifySuccTime = RelativeTime::now();
            }
          }
        },
        job.vChainId.chainId);
  });

  // 1. get all addresses.
  // 确认任务版本并选出参与副本，失败时只需执行已注册的状态清理。
  CO_RETURN_AND_LOG_ON_ERROR(getAllAddresses(job));

  // NOTE: always call set(val, tag) instead of caching the TagRef returned by
  // getRecoderWithTag(): a cached ref becomes permanently detached from collection
  // once the periodic cleaner erases the inactive sub-recorder (value is 0 for >5min).
  // 之后任一路径退出都将本任务的未扫描块数归零。
  SCOPE_EXIT { verifyRemainingChunksCount.set(0, job.tag); };

  // 2. get all chunk ids.
  // 逐副本列举可发现只在后继存在的块，列举时尚未加块锁，各列表可能来自不同时刻。
  auto chunkIdsResult = co_await getAllChunkIds(job);
  // 任一列表不完整都停止扫描，避免用残缺的并集判断一致性。
  CO_RETURN_AND_LOG_ON_ERROR(chunkIdsResult);
  // 接管去重后的块号集合，后续各批从这里取块。
  auto chunkIds = std::move(chunkIdsResult.value());
  // 以唯一块数作为进度起点，同一块的多个副本只计一次。
  auto remainingChunksCount = chunkIds.size();
  // 开始比较前发布本轮待扫描总量。
  verifyRemainingChunksCount.set(remainingChunksCount, job.tag);

  // 3. handle batch.
  // 按任务类型一次选定批大小，控制本轮每次同时锁住的块数。
  const auto batchSize = job.isVerify() ? config_.verify_batch_size() : config_.resync_batch_size();
  // 有序集合统一批内加锁次序，也决定响应行对应的块号。
  std::set<ChunkId> batch{};
  // 遍历无序并集，每个块号只分配到一个批次。
  for (auto &chunkId : chunkIds) {
    // 插入后按块号排序，批内各副本沿用同一顺序。
    batch.insert(chunkId);
    // 达到阈值立即处理，未满部分留给后续块或尾批。
    if (batch.size() >= batchSize) {
      // 按任务类型共享键零的额度，守卫跨越整批读取、退避和比较。
      auto guard = co_await (job.isVerify() ? verifyConcurrencyLimiter_ : resyncConcurrencyLimiter_).lock(0);
      // 读取失败就结束本轮，已累计的差异不会进入后处理。
      CO_RETURN_AND_LOG_ON_ERROR(co_await handleBatch(job, batch));
      // 仅在整批比较完毕后按实际块数扣减进度。
      verifyRemainingChunksCount.set(remainingChunksCount -= batch.size(), job.tag);
      // 复用集合装下一批，跨批差异仍保存在任务内。
      batch.clear();
    }
  }
  // 只在还有不足一批的块时补做最后一次读取。
  if (!batch.empty()) {
    // 尾批同样占用一份并发额度，离开此作用域自动归还。
    auto guard = co_await (job.isVerify() ? verifyConcurrencyLimiter_ : resyncConcurrencyLimiter_).lock(0);
    // 尾批失败也不能把整轮标为已扫描。
    CO_RETURN_AND_LOG_ON_ERROR(co_await handleBatch(job, batch));
    // 扣除最后一批实际块数，完成扫描进度上报。
    verifyRemainingChunksCount.set(remainingChunksCount -= batch.size(), job.tag);
  }
  // 空并集也算扫描完成，此时还没有判定校验是否通过。
  job.scanCompleted = true;

  // 4. post-processing.
  // 存在读端校验和错误时先汇总事件，再决定是否请求下线。
  if (!job.checksumMismatched.empty()) {
    // 复用同一组事件字段，使两种日志策略携带相同的定位信息。
    auto addEventDetails = [&](ImportantEvent &event) {
      // 标明任务来源、目标和链版本，计数按块与副本的错误记录计算。
      event.addField("operation", job.isVerify() ? "verify" : "resync_verify")
          .addField("target_id", fmt::format("{}", job.targetId))
          .addField("chain_id", job.vChainId.chainId.toUnderType())
          .addField("chain_version", job.vChainId.chainVer.toUnderType())
          .addField("mismatch_count", static_cast<int64_t>(job.checksumMismatched.size()))
          .addField("first_chunk_id", fmt::format("{}", job.checksumMismatched.front().first))
          .addMetricTag(monitor::TagKey::kTag, job.isVerify() ? "verify" : "resync_verify");
    };
    // 该开关只选择本次汇总的日志策略，后面仍有独立的严重告警。
    if (config_.enable_fatal_log()) {
      // 先报告读校验和事件，用作用域守卫抑制对应的重复致命事件。
      auto suppressFatalEvent =
          ImportantEvent::reportAndSuppressFatalNoexcept(ImportantEvent::Type::ReadChecksumMismatch,
                                                         "verify_worker",
                                                         addEventDetails);
      XLOGF(DFATAL, "{} {} chunks checksum mismatched!", job, job.checksumMismatched.size());
    } else {
      // 非致命汇总路径也要报告事件，随后记录严重日志。
      ImportantEvent::reportNoexcept(ImportantEvent::Type::ReadChecksumMismatch, "verify_worker", addEventDetails);
      XLOGF(CRITICAL, "{} {} chunks checksum mismatched!", job, job.checksumMismatched.size());
    }
    // 用副本下标去重，避免同一目标因多个坏块被重复请求下线。
    std::set<size_t> corruptedTargetIndexes;
    // 保留逐块日志，同时把同一副本的多次错误归为一项。
    for (auto &[chunkId, idx] : job.checksumMismatched) {
      XLOGF(ERR, "{} chunk id {} idx {}", job, chunkId, idx);
      // 下标与任务地址列表一一对应，不能按单个网络端点计数。
      corruptedTargetIndexes.insert(idx);
    }
    // 各副本即使在不同块上报错，也算全部受影响，此时告警并跳过下线。
    if (corruptedTargetIndexes.size() == job.addresses.size()) {
      XLOGF(DFATAL, "{} all available replicas are corrupted!", job);
    // 只有部分副本报错且配置允许时才逐个请求下线。
    } else if (config_.offline_corrupted_target()) {
      // 每个受影响的副本最多发起一次请求，失败也继续处理下一个。
      for (auto corruptedIdx : corruptedTargetIndexes) {
        // 从取样时的副本列表找回出错节点的全部端点。
        const auto &address = job.addresses[corruptedIdx];
        // 按链版本请求下线，默认不强制，接收端会拒绝撤下同时为链头和链尾的目标。
        OfflineTargetReq req{.vChainId = job.vChainId};
        XLOGF(CRITICAL, "{} offline corrupted target {}!", job, address);
        // 等待对端更新本地目标状态，不在发起端直接改动远端路由。
        auto result = co_await components_.syncMessenger.offlineTarget(address, req);
        // 单次下线失败只记日志，最终仍报告原始校验和错误。
        if (result.hasError()) {
          XLOGF(ERR, "{} offline corrupted target {} failed: {}", job, address, result.error());
        }
      }
      // 无论下线请求成败都返回校验和错误，未进入此分支时日志之后仍可继续后处理。
      co_return makeError(StorageCode::kChecksumMismatch);
    }
  }
  // 即便允许忽略纯标签差异，仍会在这里触发汇总告警。
  if (!job.etagMismatched.empty()) {
    XLOGF(DFATAL, "{} {} chunks etag mismatched!", job, job.etagMismatched.size());
    // 按记录输出块号，同一块在多个副本上不同可出现多次。
    for (auto &chunkId : job.etagMismatched) {
      XLOGF(ERR, "{} {} etag mismatched!", job, chunkId);
    }
  }
  // 校验只发布检查结果，重同步另走转发流程。
  if (job.isVerify()) {
    // 任一未被忽略的元数据差异都会阻止刷新目标校验时间。
    if (!job.metaMismatchd.empty()) {
      // 统计的是所有不匹配记录，未按块号去重。
      auto msg = fmt::format("{} found {} meta mismatched!", job, job.metaMismatchd.size());
      XLOGF(DFATAL, msg);
      // 校验沿用同步启动失败码上报元数据差异，此处没有发送同步请求。
      co_return makeError(StorageCode::kSyncSendStartFailed, std::move(msg));
    }
    // 若只有校验和告警且执行到这里，仍会按目标编号写入当前 UTC 时间，不再核对链版本。
    CO_RETURN_ON_ERROR(components_.targetMap.completeVerification(job.targetId));
  } else {
    // 重同步必须等转发和后继确认都成功才返回。
    CO_RETURN_ON_ERROR(co_await handleForward(job));
  }

  // 该路径没有返回错误，先前仅记录告警的分支也可能到达这里。
  co_return Void{};
}

// 将扫描差异转成整块写入和删除，最后向后继发送完成通知。
CoTryTask<Void> VerifyWorker::handleForward(Job &job) {
  XLOGF(INFO,
        "{} start forward chunks: legal data lag {}, remote excess {}",
        job,
        job.legalDataLag.size(),
        job.remoteExcess.size());

  // 只要存在不能解释的差异，就在任何修复发出前拒绝整轮转发。
  if (!job.illegalDataLag.empty()) {
    auto msg = fmt::format("{} found illegal data behind {}", job, job.illegalDataLag.size());
    // 保留异常记录数并返回失败，不发送同步完成通知。
    co_return makeError(StorageCode::kSyncSendStartFailed, std::move(msg));
  }

  // 为这一源目标和链版本构造修复请求共用的客户端身份。
  ClientId clientId{};
  // 编译期确认两个标识的大小之和恰好填满客户端标识。
  static_assert(sizeof(ClientId::uuid) == sizeof(VersionedChainId) + sizeof(TargetId));
  // 前段写入链号及版本，区分同链不同路由下的请求。
  *reinterpret_cast<VersionedChainId *>(clientId.uuid.data) = job.vChainId;
  // 后段写入本地源目标编号，区分不同发送方。
  *reinterpret_cast<TargetId *>(clientId.uuid.data + sizeof(VersionedChainId)) = job.targetId;

  // 进入转发阶段后无论成功或失败都清除剩余修复量。
  SCOPE_EXIT { ResyncWorker::setSyncingRemainingChunksCount(0, job.tag); };
  // 待处理总数由补写和删除组成，不再包含已排除的异常差异。
  auto remainingCount = job.legalDataLag.size() + job.remoteExcess.size();

  // 固定本轮并发收集的批大小，独立于元数据扫描批次。
  const auto batchSize = config_.forward_batch_size();
  // 容器保存待启动的单块协程，直到凑满一批或遍历结束。
  std::vector<CoTryTask<void>> batch;
  // 按配置预留容量，避免装入首批任务时反复扩容。
  batch.reserve(batchSize);
  // 扫描结束后重新核对链版本，不能直接沿用扫描时的目标。
  auto targetResult = checkChainVer(job);
  // 路由已变化时放弃本轮修复，留给后续调度重新扫描。
  CO_RETURN_ON_ERROR(targetResult);
  // 在批次等待期间持有源目标快照，单块协程借用这个指针变量。
  auto target = std::move(*targetResult);
  // 先遍历允许补齐的块，本地内容可能在扫描解锁后被更新。
  for (auto &chunkId : job.legalDataLag) {
    // 只创建写任务，执行时会重新锁块并读取最新状态。
    batch.push_back(forward(target, clientId, chunkId, UpdateType::WRITE));
    // 写任务装满一批才启动等待，未满的部分可与删除合批。
    if (batch.size() >= batchSize) {
      // 按批占用转发额度，批内多个块可并发执行。
      auto guard = co_await forwardConcurrencyLimiter_.lock(0);
      // 等待整批结束并清空容器，之后才能替换协程引用的目标。
      auto waitResult = co_await waitBatchForward(job, batch);
      // 有任务失败就终止后续批次，已经成功的更新不会回滚。
      CO_RETURN_AND_LOG_ON_ERROR(waitResult);
      // 满批成功后按配置批大小扣减待修复量。
      remainingCount -= batchSize;
      // 发布剩余的写入和删除总数。
      ResyncWorker::setSyncingRemainingChunksCount(remainingCount, job.tag);
      // 等待期间链可能换版，满批结束后再查一次。
      auto targetResult = checkChainVer(job);
      // 检查失败就跳过其余修复及完成通知。
      CO_RETURN_ON_ERROR(targetResult);
      // 上批协程已结束，可以安全替换下一批借用的目标指针。
      target = std::move(*targetResult);
    }
  }
  // 接着处理只在后继出现的块，首批可能还带有未发出的写任务。
  for (auto &chunkId : job.remoteExcess) {
    // 安排删除，执行前仍需确认源端没有重新出现正常块。
    batch.push_back(forward(target, clientId, chunkId, UpdateType::REMOVE));
    // 合计写入与删除的任务数达到上限时一起执行。
    if (batch.size() >= batchSize) {
      // 删除和补写共享同一个转发并发上限。
      auto guard = co_await forwardConcurrencyLimiter_.lock(0);
      // 收齐本批所有结果后再决定是否继续生成删除任务。
      auto waitResult = co_await waitBatchForward(job, batch);
      // 部分删除失败时保留已生效的更新，停止后续通知。
      CO_RETURN_AND_LOG_ON_ERROR(waitResult);
      // 整批完成才扣减进度，包含同批的补写任务。
      remainingCount -= batchSize;
      // 让监控看到当前仍需处理的修复数量。
      ResyncWorker::setSyncingRemainingChunksCount(remainingCount, job.tag);
      // 删除执行期间也可能变更路由，满批后再次验证。
      auto targetResult = checkChainVer(job);
      // 目标失效时不能把先前的修复当作当前链已同步。
      CO_RETURN_ON_ERROR(targetResult);
      // 接下来创建的任务使用重新查得的目标快照。
      target = std::move(*targetResult);
    }
  }
  // 还有未满批的写入或删除时，必须在通知后继前完成它们。
  if (!batch.empty()) {
    // 尾批仍受并发限制，离开分支时释放额度。
    auto guard = co_await forwardConcurrencyLimiter_.lock(0);
    // 等待最后一批任务，剩余数量由函数退出守卫归零。
    auto waitResult = co_await waitBatchForward(job, batch);
    // 尾批失败同样阻止发送完成通知。
    CO_RETURN_AND_LOG_ON_ERROR(waitResult);
  }

  // sync done!
  // 空修复列表也发通知，尾批后不再本地查表，接收端会复查通知携带的链版本。
  auto result = co_await sendSyncDone(job);
  // 后继未确认时将错误交给整链任务，之后可由轮询重新选链。
  CO_RETURN_AND_LOG_ON_ERROR(result);

  // 后继已确认，退出时清零剩余修复量并把成功交回整链任务。
  co_return Void{};
}

// 以一批块为单位重试读取，成功后逐块归类各副本差异。
CoTryTask<Void> VerifyWorker::handleBatch(Job &job, const std::set<ChunkId> &chunkIds) {
  // 1. get chunk metas of all replicas.
  // 外层每行对应一个有序块号，内层按入选副本顺序排列。
  std::vector<std::vector<Meta>> allChunkMetas;

  // 每批单独建立指数退避器，等待上限和总预算都以毫秒传入。
  ExponentialBackoffRetry retry(config_.retry_first_wait().asMs(),
                                config_.retry_max_wait().asMs(),
                                config_.retry_total_time().asMs());
  // 检查轮询退出标记，停机请求发出到轮询退出之间仍可能尝试。
  while (!stopped_) {
    // 每次重试前重新查表，防止超时后继续使用旧版本目标。
    auto targetResult = checkChainVer(job);
    // 配置关闭或目标失效直接返回，不进入批读的超时重试。
    CO_RETURN_ON_ERROR(targetResult);
    // 读前预取退避时长，取到零仍执行本次批读，若超时则直接返回。
    auto waitTime = retry.getWaitTime();

    // 本次尝试重新锁住整批块并收齐副本结果，返回后不再持有块锁。
    auto result = co_await getAllChunkMetas(job, *targetResult, chunkIds);
    // 只有所有副本读取成功才使用这一次的完整结果。
    if (LIKELY(result.hasValue())) {
      // 接管本次结果，避免拼接不同重试轮次的元数据。
      allChunkMetas = std::move(result.value());
      // 离开重试循环，转入停机检查和差异比较。
      break;
    // 仅调用超时或连接超时且仍有等待预算时允许重读整批。
    } else if ((result.error().code() != RPCCode::kTimeout && result.error().code() != RPCCode::kConnectTimeout) ||
               waitTime.count() == 0) {
      // 原样返回本次错误，调用方不会把该批计为已完成。
      co_return makeError(std::move(result.error()));
    }

    // 不扣除刚才的读耗时，每次最多睡一百毫秒就复查轮询退出标志。
    constexpr auto checkInterval = 100_ms;
    // 累计本次已等待的时长，达到退避值或轮询停止即结束等待。
    for (auto elapsed = 0_ms; elapsed < waitTime && !stopped_; elapsed += checkInterval) {
      // 最后一段按剩余时间休眠，挂起协程时仍占用扫描额度。
      co_await folly::coro::sleep(std::min(checkInterval, Duration{waitTime - elapsed}));
    }
  }
  // 即使刚取回数据，观察到轮询已退出也放弃比较。
  if (stopped_) {
    // 返回中断使上层退出并释放任务占位。
    co_return makeError(StatusCode::kInterrupted, "verify_worker stopped");
  }

  // 2. compare meta info of all replicas.
  // 本批共用一次配置读取，避免比较到一半改变标签处理规则。
  auto ignoreEtagMismatches = config_.ignore_etag_mismatches();
  // 行号从零开始，与请求构造时的有序块集对齐。
  auto i = 0ul;
  // 按请求顺序逐块检查，先排除读端发现损坏的块。
  for (auto &chunkId : chunkIds) {
    // 每轮取一整行副本结果，行号推进到下一个块。
    auto &chunkMetas = allChunkMetas[i++];

    // verify checksum.
    // 每个块都从首个副本重新编号，编号可直接索引地址列表。
    auto j = 0ul;
    // 只要任一副本报告校验和错误，就不再用该行判断落后关系。
    bool checksumMismatch = false;
    // 扫完该块的全部副本，不能在发现首个错误时停止。
    for (auto &chunkMeta : chunkMetas) {
      // 此标志来自副本读操作的错误码，区别于两个副本校验值不同。
      if (chunkMeta.checksumMismatched) {
        // 记录块号和报错副本位置，供整链扫描结束后定位目标。
        job.checksumMismatched.push_back(std::make_pair(chunkId, j));
        // 标记本行不可继续比较，同时保留收集其余错误的机会。
        checksumMismatch = true;
      }
      // 正常副本也占一列，必须同步推进地址下标。
      ++j;
    }
    // 当前块存在不可信的读结果，不能据此安排补写或删除。
    if (checksumMismatch) {
      // 其他副本之间即使另有差异也不计入 metaMismatchd，重同步也不为此块生成修复任务。
      continue;
    }

    // check chunk metas.
    // 以首个入选副本为基准，重同步时地址筛选确保它是本地源。
    auto &localMeta = chunkMetas.front();
    // 逐列与基准比较，同一块允许产生多条副本差异记录。
    for (auto &chunkMeta : chunkMetas) {
      // 完全一致时无需分类，基准列自身也在这里通过。
      if (chunkMeta == localMeta) {
        continue;
      }
      // 仅在开关开启且除标签外全部字段相等时放宽比较。
      if (ignoreEtagMismatches && chunkMetaEqExceptEtag(chunkMeta, localMeta)) {
        // 留下纯标签差异用于告警，不计作普通元数据不一致。
        job.etagMismatched.push_back(chunkId);
        // 不为纯标签差异创建修复任务。
        continue;
      }

      // 校验与重同步对剩余差异采取不同动作。
      if (job.isVerify()) {
        // 先累计不一致，等全链扫完再决定校验结果。
        job.metaMismatchd.push_back(chunkId);
      } else {
        // 后继差异不符合可修复条件时，不能盲目以本地内容覆盖。
        if (UNLIKELY(!chunkMetaLag(chunkMeta, localMeta))) {
          XLOGF(DFATAL,
                "{} found illegal meta lag, chunkId: {}, local: {}, remote: {}",
                job,
                chunkId,
                localMeta,
                chunkMeta);
          // 记下异常块，转发阶段将据此拒绝整个任务。
          job.illegalDataLag.push_back(chunkId);
        // 只有后继还保留该块时，修复方向是删除后继多余数据。
        } else if (!localMeta.hasChunk && chunkMeta.hasChunk) {
          // 先保留块号，真正删除前会再核实本地状态。
          job.remoteExcess.push_back(chunkId);
        } else {
          // 后继缺块、提交链版本落后或更新未提交时安排整块补写。
          job.legalDataLag.push_back(chunkId);
        }
      }
    }
  }

  // 批次成功仅表示完成比较，差异是否导致失败由整链后处理判断。
  co_return Void{};
}

// 从当前链快照筛选读端点，保持成员顺序供后续按列比较。
Result<Void> VerifyWorker::getAllAddresses(Job &job) {
  // 任务可能已排队一段时间，先确认原链版本仍可用。
  auto targetResult = checkChainVer(job);
  // 查表失败就结束，不能用不匹配的成员列表扫描。
  RETURN_ON_ERROR(targetResult);
  // 持有快照引用，遍历成员期间目标对象保持有效。
  auto target = std::move(*targetResult);
  // 保存源目标编号，用于事件定位、校验时间更新和修复身份构造。
  job.targetId = target->targetId;

  // 只有重同步需要额外保存接收完成通知的后继端点。
  if (job.isResync()) {
    // 从后继节点的首个服务组提取可用地址。
    auto addrResult = target->getSuccessorAddrs();
    // 缺后继、服务组或端点时无法可靠通知同步完成。
    if (UNLIKELY(!addrResult)) {
      XLOGF(ERR, "sync start get successor addr error: {}", addrResult.error());
      // 保留具体的后继解析错误，交由整链任务报告。
      return makeError(std::move(addrResult.error()));
    }
    // 把通知地址复制到任务中，脱离本次目标快照继续使用。
    job.successorAddr = *addrResult;
  }

  // 先在局部列表筛选，所有检查通过后再交给任务。
  std::vector<net::AddressList> addresses{};
  // 依链上顺序遍历成员，以便重同步时先放源再放后继。
  for (auto &ra : target->chainAddresses) {
    // 用成员目标编号识别本地源并定位地址配置错误。
    auto &targetId = ra.targetId;
    // 依据成员的公开状态决定其是否参与本次比较。
    auto &state = ra.publicState;
    // All addresses of the replica's node; the net layer handles failover.
    // 有多地址时交给网络层选路，旧条目没有地址数组时回退到单地址。
    auto address = ra.addresses.empty() ? net::AddressList(ra.address) : net::AddressList::from(ra.addresses);
    // 校验要比较链上全部正在服务的成员。
    if (job.isVerify()) {
      // 即使允许校验同步中的链，也不向同步中的成员发起校验读。
      if (state == flat::PublicTargetState::SERVING) {
        // 入选成员缺地址时整轮失败，不能静默缩小比较范围。
        RETURN_ON_ERROR(checkAddress(job, targetId, address));
        // 按成员顺序追加一组端点，同节点的多个地址只占一列。
        addresses.push_back(address);
      }
    } else {
      // 重同步只选本地服务目标作为源，跳过其他服务成员。
      if (state == flat::PublicTargetState::SERVING && targetId == target->targetId) {
        // 源端也要经消息接口读取，必须能构造有效的地址组。
        RETURN_ON_ERROR(checkAddress(job, targetId, address));
        // 先放源端，确保后面以第一列作为修复基准。
        addresses.push_back(address);
      // 遇到首个正在同步的成员时尝试将其作为第二列。
      } else if (state == flat::PublicTargetState::SYNCING) {
        // 必须已经选中一个源，不能把同步中的成员放到基准列。
        if (addresses.size() == 1) {
          // 检查后继读端点，不能仅依赖前面保存的通知地址。
          RETURN_ON_ERROR(checkAddress(job, targetId, address));
          // 后继结果固定落在源端之后，供单向差异判断。
          addresses.push_back(address);
        }
        // 到首个同步成员即停止，源缺失时由后面的数量检查报错。
        break;
      }
    }
  }

  // 只有重同步要求精确的两方关系。
  if (job.isResync()) {
    // 要求恰有源和后继两个地址组，组内端点数量不限。
    if (addresses.size() != 2) {
      auto msg = fmt::format("{} invalid addresses length: [{}]", job, fmt::join(addresses, ", "));
      XLOG(ERR, msg);
      // 将缺少有效配对报告为无后继地址，不发起扫描。
      return makeError(StorageCode::kNoSuccessorAddr, std::move(msg));
    }
  }

  // 移交筛选结果，后续错误记录的副本下标以此顺序为准。
  job.addresses = std::move(addresses);
  // 校验路径没有额外的副本数量检查，后续按实际入选列表列举块。
  return Void{};
}

// 检查入选副本是否有端点，实际连接留给消息层。
Result<Void> VerifyWorker::checkAddress(Job &job, TargetId targetId, const net::AddressList &addresses) {
  // 空地址组无法发起列举或批读，错误信息带上任务和目标。
  if (addresses.empty()) {
    auto msg = fmt::format("{} target {} address is empty", job, targetId);
    XLOG(ERR, msg);
    // 源端或其他服务成员地址为空时也沿用这一错误码。
    return makeError(StorageCode::kNoSuccessorAddr, std::move(msg));
  }
  // 非空只表示有候选端点，尚未验证可达性。
  return Void{};
}

// 逐副本收集块号并集，任一副本最终失败就丢弃部分列表。
CoTryTask<robin_hood::unordered_set<ChunkId>> VerifyWorker::getAllChunkIds(const Job &job) {
  // 每个副本总共最多尝试两次，含首次调用。
  constexpr auto MAX_RETRIES = 2;
  // 用集合合并重复块号，也保留仅一个副本拥有的块。
  robin_hood::unordered_set<ChunkId> chunkIds;
  // 顺序列举每个副本，每轮独立计算超时和重试次数。
  for (auto &address : job.addresses) {
    // 按链版本全量列举，允许同步中目标参与，服务端仍要查表定位目标。
    GetAllChunkMetadataReq req{.vChainId = job.vChainId, .ignoreTargetState = true};
    // 从第一次尝试开始计数，成功后提前转到下一个副本。
    for (auto i = 1; i <= MAX_RETRIES; ++i) {
      // 每次请求单独设置调用选项，生命周期覆盖下方异步调用。
      net::UserRequestOptions options;
      // 重试时重新读取热配置并乘二，两次调用之间配置可能已变。
      options.timeout = config_.get_chunk_ids_timeout() * i;
      // 服务端按目标前缀向块引擎查询元数据，此处未请求分页。
      auto result = co_await components_.messenger.getAllChunkMetadata(address, req, &options);
      // 只有完整响应才能贡献本副本的块号。
      if (LIKELY(result.hasValue())) {
        // 遍历返回的元数据，扫描阶段仅提取标识，实际比较时会重新读取。
        for (auto &chunk : result->chunkMetaVec) {
          // 插入集合自动合并此前副本已经列出的块。
          chunkIds.insert(chunk.chunkId);
        }
        // 本副本已收集完毕，不再消耗剩余尝试次数。
        break;
      } else {
        XLOGF(ERR, "{} get all chunk ids failed: {}, addr: {}, retry: {}", job, result.error(), address, i);
        // 末次失败或非连接超时、非调用超时的错误都直接结束任务。
        if (i == MAX_RETRIES ||
            (result.error().code() != RPCCode::kTimeout && result.error().code() != RPCCode::kConnectTimeout)) {
          // 保留最后一次错误，避免把未列举成功的副本当成空副本。
          co_return makeError(std::move(result.error()));
        } else {
          // 首次超时固定等待五秒，再对同一副本重发请求。
          co_await folly::coro::sleep(5_s);
        }
      }
    }
  }
  // 所有入选副本均列举成功后才交出块号并集。
  co_return chunkIds;
}

// 在本地批量块锁保护下并发取样，把按副本返回的结果转成按块排列。
CoTryTask<std::vector<std::vector<VerifyWorker::Meta>>>
VerifyWorker::getAllChunkMetas(const Job &job, TargetPtr &target, const std::set<ChunkId> &chunkIds) {
  // 计时从申请本地锁之前开始，包含等锁和等待副本响应的时间。
  auto recordGuard = getAllChunkMetasRecorder.record(job.tag);

  // 1. lock all chunks.
  // 按块号顺序取得本地独占锁，等待对象与守卫一起保留到返回，阻止同块更新插入取样过程。
  auto [baton, lockGuards] =
      co_await target->storageTarget->lockChunks(chunkIds, job.isVerify() ? "verify_get_meta" : "resync_get_meta");

  // 2. get meta info of all replicas.
  // this phase will block the update operation of the chunks.
  // 每个请求块都要保留一行，包括部分副本缺失的块。
  const auto batchSize = chunkIds.size();
  // 先分配块行，再按副本顺序向每行追加一列。
  std::vector<std::vector<Meta>> allChunkMetas{batchSize};
  // 子协程共用任务和块集引用，外层等待全部完成后才退出。
  std::vector<CoTryTask<std::vector<Meta>>> batch;
  // 每个副本安排一次批读，端点数不会增加任务数。
  batch.reserve(job.addresses.size());
  // 按地址列表顺序构造协程，返回位置据此对应副本下标。
  for (auto &address : job.addresses) {
    // 地址按值交给子协程，各副本使用相同的有序块号。
    batch.push_back(getChunkMetas(job, chunkIds, address));
  }
  // 并发等待所有副本，结果按输入顺序排列，不按响应先后排列。
  auto results = co_await folly::coro::collectAllRange(std::move(batch));
  // 逐副本检查返回值并填充对应列。
  for (auto &chunkMetasResult : results) {
    // 任一副本失败都无法形成可比较的完整矩阵。
    if (UNLIKELY(chunkMetasResult.hasError())) {
      // 批次指标采用按输入顺序遇到的首个错误码。
      recordGuard.reportWithCode(chunkMetasResult.error().code());
      // 放弃已填充的部分行并返回错误，作用域退出释放整批本地锁。
      CO_RETURN_ERROR(chunkMetasResult);
    }
    // 每个副本都从首个块开始填列。
    auto i = 0ul;
    // 依赖服务端按请求顺序为每个块返回一个结果，此处未另验长度。
    for (auto &chunkMeta : *chunkMetasResult) {
      // 将本副本当前块的结果追加到对应行，下一项转到下一行。
      allChunkMetas[i++].push_back(chunkMeta);
    }
  }

  // 收齐矩阵即记取样成功，副本差异留给调用方判断。
  recordGuard.succ();
  // 返回时释放本地锁，后续比较只读取已复制的元数据。
  co_return allChunkMetas;
}

// 向单个副本构造批读，把逐项成功、缺块和校验和错误转换为统一表示。
CoTryTask<std::vector<VerifyWorker::Meta>> VerifyWorker::getChunkMetas(const Job &job,
                                                                       const std::set<ChunkId> &chunkIds,
                                                                       net::AddressList address) {
  // 单副本计时覆盖请求构造、调用与逐项错误解析。
  auto recordGuard = getChunkMetasRecorder.record(job.tag);

  // 为当前副本准备一组按块号排序的读操作。
  std::vector<ReadIO> payloads;
  // 每个块对应一项，预留空间避免追加时反复分配。
  payloads.reserve(chunkIds.size());
  // 沿用有序集合顺序，响应不再通过块号查找位置。
  for (auto &chunkId : chunkIds) {
    // 每个读项从块首请求 64 MiB，键中携带选链时的版本。
    payloads.emplace_back(ReadIO{0, 64_MB, GlobalKey{job.vChainId, chunkId}});
  }

  // 将所有读项移入同一请求，保持返回下标与输入一致。
  BatchReadReq req{.payloads = std::move(payloads)};
  // 使用后台校验专用用户标识，重同步的元数据读也走此身份。
  req.userInfo.uid = kVerifyWorkerUid;
  // 两种任务都不需要经远程直接内存访问回传块内容。
  BITFLAGS_SET(req.featureFlags, FeatureFlags::BYPASS_RDMAXMIT);
  // 校验需要检查数据本身，重同步扫描只需要版本等元数据。
  if (job.isVerify()) {
    // 要求读端复核分片或整块校验和，非分片路径的整块复核要求读满有效数据。
    BITFLAGS_SET(req.featureFlags, FeatureFlags::FORCE_VERIFY_CHECKSUM);
  } else {
    // 同时跳过磁盘读取和数据传输，服务端可返回未提交版本的信息。
    BITFLAGS_SET(req.featureFlags, FeatureFlags::BYPASS_DISKIO);
    // 放宽读端对本地最新状态的要求，允许读取同步中的后继。
    BITFLAGS_SET(req.featureFlags, FeatureFlags::IGNORE_TARGET_STATE);
  }
  // 指定响应校验算法为 CRC32C，重同步旁路数据读取时不会据此重算块内容。
  req.checksumType = ChecksumType::CRC32C;

  // 直接等待存储消息接口的批读响应，调用返回后再检查逐项状态。
  auto batchReadResult = co_await components_.messenger.batchRead(address, req);
  // 整次批读失败时没有可用于比较的完整结果。
  if (UNLIKELY(batchReadResult.hasError())) {
    XLOGF(ERR, "{} get chunk metas {} failed: {}", job, address, batchReadResult.error());
    // 将调用层错误记入单副本指标，供上层区分超时等原因。
    recordGuard.reportWithCode(batchReadResult.error().code());
    // 把原错误交给整批重试逻辑判断。
    co_return makeError(std::move(batchReadResult.error()));
  }

  // 每个请求项保留一个位置，不能因缺块而错开后续行。
  std::vector<Meta> metas;
  // 按期望的响应项数预留元数据空间。
  metas.reserve(chunkIds.size());
  // 依响应原序转换，逐块错误和整次请求失败分开处理。
  for (auto &result : batchReadResult->results) {
    // 只用长度结果判断成败，旁路磁盘时服务端在成功项中填的是请求长度。
    auto code = result.lengthInfo ? 0 : result.lengthInfo.error().code();
    // 成功项使用块总长和提交链版本，避免混入本次读长和路由版本。
    if (code == 0) {
      // 保存存在状态、更新与提交版本、校验信息和标签用于逐字段比较。
      metas.push_back(Meta{.hasChunk = true,
                           .checksumMismatched = false,
                           .chunkLen = result.chunkTotalLen,
                           .updateVer = result.updateVer,
                           .commitVer = result.commitVer,
                           .chainVer = result.commitChainVer,
                           .checksum = result.checksum,
                           .etag = result.etag});
    // 元数据不存在是合法差异，后续结合另一侧决定修复方向。
    } else if (code == StorageCode::kChunkMetadataNotFound) {
      // 用默认不存在的元数据占位，保持块下标对齐。
      metas.emplace_back();
    // 读端发现校验和错误时保留坏块位置，继续收集其他块。
    } else if (code == StorageCode::kChecksumMismatch) {
      // 只标明块存在且校验失败，不把其他默认字段当作有效版本。
      metas.push_back(Meta{.hasChunk = true, .checksumMismatched = true});
    // 其余逐项错误不能解释为缺块或损坏，整个副本取样失败。
    } else {
      XLOGF(ERR, "{} get chunk metas {} failed: {}", job, address, result.lengthInfo.error());
      // 以失败读项的状态码结束本次单副本计时。
      recordGuard.reportWithCode(result.lengthInfo.error().code());
      // 将该项错误直接传回，舍弃之前已经转换的结果。
      co_return result.lengthInfo;
    }
  }

  // 缺块和校验和异常均可成功转换，实际异常由上层汇总。
  recordGuard.succ();
  // 按原请求顺序交出元数据列，交给调用方按块转置。
  co_return std::move(metas);
}

// 把单块修复包装为可重试操作，等待重试期间不占用本次尝试的块锁和通道。
CoTryTask<Void> VerifyWorker::forward(const TargetPtr &target,
                                      const ClientId &clientId,
                                      ChunkId chunkId,
                                      UpdateType updateType) {
  // 外层只对请求拒收、请求过期和带宽限流退避，重试前复查源实例及后继编号和状态。
  co_return co_await components_.reliableForwarding.retryResyncChunk(*target, stopping_, [&] {
    // 回调每次重新创建尝试协程，借用的目标和客户端标识由外层批次持有。
    return forwardOnce(target, clientId, chunkId, updateType);
  });
}

// 单次修复在本地独占锁内重查块状态，并持锁等到内层可靠转发返回。
CoTryTask<void> VerifyWorker::forwardOnce(const TargetPtr &target,
                                          const ClientId &clientId,
                                          ChunkId chunkId,
                                          UpdateType updateType) {
  // 等锁用的唤醒对象放在协程帧中，生命周期覆盖锁守卫。
  folly::coro::Baton baton;
  // 与本地更新竞争同一块的独占锁，防止核实状态后到转发期间再发生修改。
  auto lockGuard = target->storageTarget->lockChunk(baton, chunkId, "sync");
  // 未立即获得锁时先记录当前持有者，再挂起等待。
  if (!lockGuard.locked()) {
    XLOGF(WARNING, "target {} chunk {} wait lock, current tag: {}", *target, chunkId, lockGuard.currentTag());
    // 等待锁交接后才读取块状态，不能沿用扫描时的判断。
    co_await lockGuard.lock();
  }

  // 通过存储目标按前缀和块号重新查询块引擎，确认扫描解锁后的现状。
  auto chunkResult = target->storageTarget->queryChunk(chunkId);
  // 源端查无元数据时，删除请求沿用 512 KiB 的默认块容量。
  auto chunkSize = 512_KB;
  // 本地仍有元数据时检查回收状态并采用最新的块大小。
  if (chunkResult) {
    // chunk exists.
    // 原计划删除后继多余块，但本地现有正常块时不能再按旧结论删除。
    if (updateType == UpdateType::REMOVE && chunkResult->recycleState == RecycleState::NORMAL) {
      XLOGF(WARNING, "target {} chunk {} has been updated, skip remove", *target, chunkId);
      // 将过时的删除视为已处理，不分配通道也不下发删除。
      co_return Void{};
    }
    // 使用内部文件记录的块容量，区别于当前有效数据长度。
    chunkSize = chunkResult->innerFileId.chunkSize;  // use latest chunk size.
  // 只有明确查无元数据才能按块不存在处理。
  } else if (chunkResult.error().code() == StorageCode::kChunkMetadataNotFound) {
    // chunk does not exist.
    // 原计划补写的源块已经消失，无法再从本地读取内容。
    if (updateType == UpdateType::WRITE) {
      XLOGF(WARNING, "target {} chunk {} has been removed, skip updated", *target, chunkId);
      // 跳过失效补写并返回成功，删除任务则继续向后继发送。
      co_return Void{};
    }
  } else {
    // 其他引擎查询错误直接向上传递，退出时释放本地锁。
    co_return makeError(std::move(chunkResult.error()));
  }

  // 为这次尝试准备更新去重所需的通道和序号。
  UpdateChannel channel;
  // 通道分配失败时没有可用的去重标识，不能发出请求。
  if (UNLIKELY(!updateChannelAllocator_.allocate(channel))) {
    XLOGF(ERR, "no channel to forward sync write");
    // 返回资源忙并释放块锁，该错误不属于外层的限流重试条件。
    co_return makeError(StorageClientCode::kResourceBusy);
  }
  // 成功分配后立即登记归还动作，转发出错也会先归还通道再解锁。
  auto channelGuard = folly::makeGuard([&] { updateChannelAllocator_.release(channel); });

  // 构造内部同步更新，写入内容由可靠转发层从源块读取。
  UpdateReq req;
  // 沿用扫描分类和锁内复查后仍有效的写入或删除动作。
  req.payload.updateType = updateType;
  // 指定本次持锁的块，避免转发和查验针对不同对象。
  req.payload.key.chunkId = chunkId;
  // 请求携带源目标的链版本，供转发层严格复核路由。
  req.payload.key.vChainId = target->vChainId;
  // 同步写从块首开始，后续按整块读结果确定实际长度。
  req.payload.offset = 0;
  // 填入锁内确定的块容量，缺块删除沿用默认值。
  req.payload.chunkSize = chunkSize;
  // 初始更新版本设为一，同步整块写会以源端读取的版本覆盖它。
  req.payload.updateVer = ChunkVer{1};
  // 同一链版本和源目标的修复使用相同客户端身份。
  req.tag.clientId = clientId;
  // 初始化校验算法，整块读取后转发层会带上实际校验信息。
  req.payload.checksum.type = ChecksumType::CRC32C;
  // 原子递增生成本次请求号，重新进入此函数会分配新号。
  req.tag.requestId = RequestId{++requestId_};
  // 把已占用的通道信息复制进请求标签，内层转发期间保持占用。
  req.tag.channel = channel;
  // 标明重同步专用用户，供接收端识别后台流量。
  req.userInfo.uid = kResyncWorkerUid;
  // 以副本间更新身份转发，区别于从客户端进入链头的写入。
  req.options.fromClient = false;
  // 告知转发层这是同步操作，向同步中的后继补写时需读取整块。
  req.options.isSyncing = true;
  // 先以当前链版本初始化，整块补写时改用源块的提交链版本。
  req.options.commitChainVer = target->vChainId.chainVer;
  // 标出重同步来源，让转发层按后台修复规则处理限流和版本信息。
  req.options.fromResyncWorker = true;

  // 为内层转发保留本次提交上下文，跨越异步等待。
  CommitContext commitCtx;
  // 传入可被刷新替换的指针副本，不修改同批其他任务借用的目标。
  TargetPtr t = target;
  // 用重同步名称标记这次内部服务调用。
  ServiceRequestContext requestCtx{"resync"};
  // 禁止接受过期链版本，持锁等待内层转发完成后才允许外层退避。
  auto forwardResult = co_await components_.reliableForwarding.forwardWithRetry(requestCtx, req, t, commitCtx, false);
  // 检查更新结果中的长度状态，错误经退出守卫释放资源后传给重试层。
  CO_RETURN_ON_ERROR(forwardResult.lengthInfo);

  // 本次转发成功，返回时归还通道并解除本地块锁。
  co_return Void{};
}

// 向预先选定的后继确认同步完成，区分调用失败与对端操作失败。
CoTryTask<Void> VerifyWorker::sendSyncDone(const Job &job) {
  // 完成通知只需标明所同步的链版本，无需重传块列表。
  SyncDoneReq syncDoneReq;
  // 使用扫描时的链号和版本，后继据此复查目标并更新本地状态。
  syncDoneReq.vChainId = job.vChainId;

  // 后继发布本地 UPTODATE 后才应答成功，公开状态转为 SERVING 还要等管理端更新链。
  auto syncDoneResult = co_await components_.syncMessenger.syncDone(job.successorAddr, syncDoneReq);
  // 调用本身失败时没有可检查的响应内容。
  if (UNLIKELY(!syncDoneResult)) {
    auto msg = fmt::format("{} sync done failed: {}", job, syncDoneResult.error());
    XLOG(ERR, msg);
    // 统一返回同步完成通知失败，消息中保留原调用错误。
    co_return makeError(StorageCode::kSyncSendDoneFailed, std::move(msg));
  }
  // 收到响应还要检查内层操作是否成功，长度为零也可表示确认。
  if (UNLIKELY(!syncDoneResult->result.lengthInfo)) {
    auto msg = fmt::format("{} sync done request failed: {}", job, syncDoneResult->result.lengthInfo.error());
    XLOG(ERR, msg);
    // 对端操作失败也阻止整链成功，向上保留具体错误描述。
    co_return makeError(StorageCode::kSyncSendDoneFailed, std::move(msg));
  }
  XLOGF(INFO, "{} send sync done {}", job, job.successorAddr);
  // 只有调用和操作均成功才把确认结果交给转发阶段。
  co_return Void{};
}

// 在执行检查点重新解析目标，避免旧任务沿过期路由继续工作。
Result<TargetPtr> VerifyWorker::checkChainVer(const Job &job) {
  // 热关闭校验只中断校验任务，重同步继续使用独立的启用策略。
  if (job.isVerify() && !config_.enable_verify()) {
    auto msg = fmt::format("{} is disabled by config!", job);
    XLOG(ERR, msg);
    // 向调用方报告主动中断，避免进入超时重试。
    return makeError(StatusCode::kInterrupted, std::move(msg));
  }
  // 从最新目标表按链号精确匹配版本，同时检查目标是否可用。
  auto targetResult = components_.targetMap.getByChainId(job.vChainId);
  // 版本变化、目标缺失或离线都会使本次查询失败。
  if (UNLIKELY(!targetResult)) {
    auto msg = fmt::format("{} get target failed: {}", job, targetResult.error());
    XLOG(ERR, msg);
    // 将查表错误统一映射为路由版本不匹配，原始原因保留在消息中。
    return makeError(StorageClientCode::kRoutingVersionMismatch, std::move(msg));
  }
  // 返回与目标表快照共享所有权的目标指针，后续换表不使该对象失效。
  return targetResult.value();
}

// 并发等待一批修复并按输入顺序检查结果，退出后容器可接收下一批。
CoTryTask<Void> VerifyWorker::waitBatchForward(const Job &job, std::vector<CoTryTask<Void>> &batch) {
  // 记录本批等待耗时和首个检查到的失败码。
  auto recordGuard = waitBatchForwardRecorder.record(job.tag);
  // 即便中途返回错误也清空调用方容器，避免保留已消费的协程。
  SCOPE_EXIT { batch.clear(); };
  // 一起启动并等待所有单块操作，收齐结果后才检查业务错误。
  auto results = co_await folly::coro::collectAllRange(std::move(batch));
  // 按任务加入顺序检查，不以网络响应先后决定上报哪个错误。
  for (auto &result : results) {
    // 任一块失败即判整批失败，其他已完成修复不会撤销。
    if (UNLIKELY(!result)) {
      XLOGF(ERR, "{} forward write failed {}", job, result.error());
      // 指标记录与调用方看到的同一个单块错误码。
      recordGuard.reportWithCode(result.error().code());
      // 只向上传递首个失败，阻止后续批次和完成通知。
      CO_RETURN_ERROR(result);
    }
  }
  // 所有结果均成功才将这一批记为成功。
  recordGuard.succ();
  // 返回后调用方可以更新进度并重新获取目标。
  co_return Void{};
}

}  // namespace hf3fs::storage
