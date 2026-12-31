#pragma once

#include <atomic>
#include <condition_variable>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <mutex>

#include "client/storage/UpdateChannelAllocator.h"
#include "common/monitor/Sample.h"
#include "common/serde/Serde.h"
#include "common/utils/ConcurrencyLimiter.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Duration.h"
#include "common/utils/DynamicCoroutinesPool.h"
#include "common/utils/Shards.h"
#include "fbs/storage/Common.h"
#include "storage/service/TargetMap.h"

namespace hf3fs::storage {

// 由存储服务组件持有同步器，构造时再把组件引用传回供任务访问。
struct Components;

// 从本机目标表选出紧邻后继为 SYNCING 的链，在源端比较元数据并向后继转发修复请求。
class ResyncWorker {
 public:
  // 控制两端版本可比时是否仍要重写同名块。
  enum FullSyncLevel {
    // 默认按版本、提交状态和校验和选择修复动作。
    NONE,
    // 命中配置的链即使版本与校验和一致也重写，前置版本冲突仍单独处理。
    HEAVY,  // sync all.
  };
  // 同步器构造时绑定通道和限流配置，各轮扫描再读取可热更新的策略。
  struct Config : ConfigBase<Config> {
    // 通道池最多容纳 65535 个非零编号，配置为零时所有需要领号的转发都返回资源忙。
    CONFIG_ITEM(num_channels, 1024u);
    // 每条链每批最多发起的块任务数，整批返回后才会发起下一批。
    CONFIG_HOT_UPDATED_ITEM(batch_size, 16u, ConfigCheckers::checkPositive);
    // 开启后优先按键区间扫描，首次远端或本地扫描明确不支持时才可回退整表协议。
    CONFIG_HOT_UPDATED_ITEM(enable_paged_sync, false);
    // Limits committed records per scan; retained writing records can exceed this limit.
    // 每次分页扫描最多读取的已提交记录数，区间内的在写记录可覆盖同名项或增加返回条数。
    CONFIG_HOT_UPDATED_ITEM(metadata_page_size, 1u << 20, ConfigCheckers::checkPositive);
    // 仅在整表路径向后继提供拉取元数据的接收票据。
    CONFIG_HOT_UPDATED_ITEM(enable_rdma_pull, false);
    // 分别约束远端扫描、整表启动、复查和下线请求的超时，整轮同步没有共用这份时间预算。
    CONFIG_HOT_UPDATED_ITEM(sync_start_timeout, 10_s);
    // 集合非空时仅对列出的链启用所选全量策略，空集表示不筛链。
    CONFIG_HOT_UPDATED_ITEM(full_sync_chains, std::set<uint32_t>{});  // full sync all chains if it is empty.
    // 与链集合共同决定是否跳过校验和比较而直接重写。
    CONFIG_HOT_UPDATED_ITEM(full_sync_level, FullSyncLevel::NONE);
    // 配置执行链任务的协程池，调度循环使用独立线程。
    CONFIG_OBJ(pool, DynamicCoroutinesPool::Config);
    // Bound concurrent retained metadata: a remote range and one local subpage, or legacy full snapshots.
    // 限制同时保留扫描区间或整表快照的任务数，所有链共用额度。
    CONFIG_OBJ(metadata_concurrency_limiter, ConcurrencyLimiterConfig, [](auto &c) { c.set_max_concurrency(16); });
    // Historical name: the limit is charged per forwarded chunk, not per batch.
    // 每个在途块占一个名额，跨批次和链共享，退避期间仍计入。
    CONFIG_OBJ(batch_concurrency_limiter, ConcurrencyLimiterConfig, [](auto &c) { c.set_max_concurrency(64); });
  };
  // 借用组件及其配置，二者须覆盖调度线程与链协程的运行期。
  ResyncWorker(const Config &config, Components &components);

  // start resync worker.
  // 先启动协程池再投递轮询循环，返回成功时尚未要求任何链完成。
  Result<Void> start();

  // stop resync worker. End all sync tasks immediately.
  // 请求停止派发并等待循环退出，再等待协程池收尾，在途操作按各自检查点退出。
  Result<Void> stopAndJoin();

  // 供校验工作器接管同步时沿用同一套按链统计的操作指标。
  static monitor::OperationRecorder &getResyncRecorder();

  // 发布当前快照中后继待同步的链数，包括暂未获准运行的链。
  static void setSyncingRemainingTargetsCount(size_t count);

  // 按标签覆盖剩余块数，分页模式只统计当前本地子页。
  static void setSyncingRemainingChunksCount(size_t count, const monitor::TagSet &tag);

 protected:
  // 定期读取路由快照，在分片锁内为符合条件的链登记任务。
  void loop();

  // 将带结果的链任务适配为协程池接收的无返回值任务，链版本按值保存。
  static CoTask<void> startHandle(ResyncWorker *self, VersionedChainId vChainId);

  // handle sync job.
  // 在同一次链占用期内选择协议，退出时统一释放占用并决定是否冷却。
  CoTryTask<void> handleSync(VersionedChainId vChainId);

  // 按远端区间归并本地子页，任一阶段最终返回资源忙都免去本轮冷却。
  CoTryTask<void> handlePagedSync(VersionedChainId vChainId, bool &retryWithoutDelay);
  // 整表比较后先删后写，仅 syncStart 或锁内复查返回资源忙时免冷却，转发失败仍需冷却。
  CoTryTask<void> handleLegacySync(VersionedChainId vChainId, bool &retryWithoutDelay);

  // forward sync request.
  // 为单块修复持有并发名额，调用方须让目标、指标标签和客户端标识活到任务结束。
  CoTryTask<void> forward(const TargetPtr &target,
                          const monitor::TagSet &tag,
                          const ClientId &clientId,
                          ChunkId chunkId,
                          UpdateType updateType);

 private:
  // 分页复查只用 SyncScan，整表复查保留探测模式，直到遇到方法不支持才改用 QueryChunk。
  enum class RecheckMethod { SyncScan, ProbeSyncScan, QueryChunk };
  // 持源块锁复读两端，只有双方均缺块，或均已提交且链版本、提交版本和校验和分别相同，才可跳过。
  CoTryTask<void> recheckChunk(TargetPtr &target, const ChunkId &chunkId, RecheckMethod &method);
  // 成功的空值表示后继缺块，通信或身份校验失败通过外层错误返回。
  CoTryTask<std::optional<SyncChunkMeta>> fetchRecheckMetadata(const Target &target,
                                                               const ChunkId &chunkId,
                                                               RecheckMethod &method);
  // 每次尝试重新锁块并核实操作仍适用，返回前归还通道并解锁。
  CoTryTask<void> forwardOnce(const TargetPtr &target,
                              const ClientId &clientId,
                              ChunkId chunkId,
                              UpdateType updateType);

  // 随同步器构造和析构记录实例生命周期。
  ConstructLog<"storage::ResyncWorker"> constructLog_;
  // 引用组件提供的配置，热更新项在具体使用点读取。
  const Config &config_;
  // 借用目标映射、同步通信器和可靠转发器，不接管它们的所有权。
  Components &components_;
  // 单线程运行轮询循环，避免等待条件变量占用链任务协程。
  folly::CPUThreadPoolExecutor executors_;
  // 接收按链排队的任务，停止派发后由停止流程等待其退出。
  DynamicCoroutinesPool pool_;
  // 单次 forwardOnce 借用一个去重通道，外层退避前归还，重试时重新领号。
  client::UpdateChannelAllocator updateChannelAllocator_;
  // 以固定键零限制同时保留元数据的任务数，分页时持有到该远端区间修复结束。
  ConcurrencyLimiter<uint32_t> metadataConcurrencyLimiter_;
  // 以固定键零限制单块转发，等待名额时尚未获取块锁和通道。
  ConcurrencyLimiter<uint32_t> forwardConcurrencyLimiter_;

  // 配合条件变量等待，链任务状态由各分片的锁另行保护。
  std::mutex mutex_;
  // 停止方通知轮询线程提前结束定时等待，实际退出由原子标志决定。
  std::condition_variable cond_;
  // 停止方置位，轮询、分页检查、复查和单块重试路径读取。
  std::atomic<bool> stopping_ = false;
  // 循环投递后置位，避免启动失败时等待不存在的循环。
  std::atomic<bool> started_ = false;
  // 轮询线程结束派发后置位，此时协程池中仍可能有任务。
  std::atomic<bool> stopped_ = false;

  // 记录一条链跨版本共享的占用与冷却状态。
  struct TaskStatus {
    // 从准许入队起占用，直到链处理协程退出时清除。
    SERDE_STRUCT_FIELD(isSyncing, false);
    // 默认时间点参与首次准入判断，普通退出写入当前相对时间，免冷却时保留旧值。
    SERDE_STRUCT_FIELD(lastSyncingTime, RelativeTime{});
  };
  // 只按链号建表，路由换版也不能绕开同链任务的占用检查。
  using TaskStatusMap = robin_hood::unordered_map<ChainId, TaskStatus>;
  // 按链号分到三十二个分片，登记和退出用同一分片锁串行修改状态。
  Shards<TaskStatusMap, 32> shards_;
  // 所有链共用的原子请求序号，每次组装新的单块请求时递增。
  std::atomic_uint64_t requestId_;
};

}  // namespace hf3fs::storage
