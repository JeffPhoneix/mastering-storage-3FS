#pragma once

#include <atomic>
#include <condition_variable>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <mutex>

#include "client/storage/UpdateChannelAllocator.h"
#include "common/serde/Serde.h"
#include "common/utils/Address.h"
#include "common/utils/ConcurrencyLimiter.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Duration.h"
#include "common/utils/DynamicCoroutinesPool.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/RobinHood.h"
#include "common/utils/Shards.h"
#include "fbs/storage/Common.h"
#include "storage/service/TargetMap.h"

namespace hf3fs::test {
// 这里只前置声明停机测试助手，供下方友元声明引用。
struct StorageShutdownTestHelper;
}

namespace hf3fs::storage {

// 工作器借用服务组件，头文件只需知道其类型。
struct Components;

// 从本地目标表挑选链，周期校验服务副本或为同步中的后继补齐差异。
class VerifyWorker {
  // 允许停机测试助手检查私有调度状态。
  friend struct hf3fs::test::StorageShutdownTestHelper;

 public:
  // 任务类型决定副本范围、读请求标志和扫描后的动作。
  enum class JobType {
    // 从链头检查所有提供服务的副本，发现差异时不自动补写。
    Verify,
    // 从提供服务的前驱比较同步中的后继，并转发允许修复的差异。
    Resync,
  };
  // 调度时只填类型和链版本，入队后由协程持有本次扫描的地址和累计结果。
  struct Job {
    // 值初始化对应枚举首项，调度时显式指定本轮用途。
    JobType type{};
    // 固定选链时的链号和版本，后续重新查表时据此拒绝过期任务。
    VersionedChainId vChainId;

    // 解析地址时记录本地目标，校验完成后按此编号更新时间戳。
    TargetId targetId{};
    // 单独保存后继服务端点，补齐后向这里发送同步完成通知。
    net::AddressList successorAddr{};
    // 按链号、版本和任务类型区分耗时、错误和剩余块数。
    monitor::TagSet tag{};
    // one AddressList per replica: all equivalent addresses of the replica's node.
    // 保留入选副本的链上顺序，首项作为比较基准，每项可含多个等价端点。
    std::vector<net::AddressList> addresses{};
    // 每次校验和错误记录块号及副本下标，同一块可在多个副本上报错。
    std::vector<std::pair<ChunkId, size_t>> checksumMismatched{};
    // 忽略纯标签差异时仍按不匹配的副本追加块号，供扫描后告警。
    std::vector<ChunkId> etagMismatched{};
    // for verify.
    // 校验时按不一致的副本追加块号，非空会阻止更新目标校验时间。
    std::vector<ChunkId> metaMismatchd{};
    // for resync.
    // 后继缺块、提交链版本较旧或有未提交更新时，记录待补写的块号。
    std::vector<ChunkId> legalDataLag{};
    // 无法用缺块、旧链版本或未提交解释的差异会阻止整次转发。
    std::vector<ChunkId> illegalDataLag{};
    // 本地没有而后继仍有的块要在重新加锁核实后删除。
    std::vector<ChunkId> remoteExcess{};

    // 扫完块号并集就置位，校验任务退出时据此重算周期间隔，无需等校验通过。
    bool scanCompleted{};

    // 校验任务使用强制重算校验和的读路径。
    inline bool isVerify() const { return type == JobType::Verify; }
    // 重同步任务只比较源和后继，再按差异生成更新。
    inline bool isResync() const { return type == JobType::Resync; }
  };
  // 统一表示一个副本对一个块的读结果，缺块也要占据对应位置。
  struct Meta {
    // 默认缺块，借此区分查无元数据与实际存在的零长度块。
    SERDE_STRUCT_FIELD(hasChunk, false);
    // 标记读端报告的校验和错误，此时其余元数据不能作为修复依据。
    SERDE_STRUCT_FIELD(checksumMismatched, false);
    // 记录整个块的字节长度，取自响应的总长字段。
    SERDE_STRUCT_FIELD(chunkLen, 0u);
    // 最近更新版本，与提交版本不同表示仍有未提交的更新。
    SERDE_STRUCT_FIELD(updateVer, ChunkVer{});
    // 已提交的块版本，参与完整比较和后继落后判定。
    SERDE_STRUCT_FIELD(commitVer, ChunkVer{});
    // 取块提交时的链版本，不能用任务当前的路由版本代替。
    SERDE_STRUCT_FIELD(chainVer, ChainVer{});
    // 保存批读返回的校验类型和值，供副本之间比较。
    SERDE_STRUCT_FIELD(checksum, ChecksumInfo{});
    // 块标签默认参与比较，按配置可将仅此字段不同的情况单列。
    SERDE_STRUCT_FIELD(etag, ETag{});

   public:
    // 默认逐成员比较，包含存在标志、各版本、校验信息和标签。
    bool operator==(const Meta &other) const = default;
  };

  // 区分启动时选定的同步执行方和运行中可调整的扫描、限流及告警参数。
  struct Config : ConfigBase<Config> {
    // Whether to enable resync tasks in the VerifyWorker.
    // ​​Only one Worker​​ will handle resync tasks across both ResyncWorker and VerifyWorker.
    // 启用后由本工作器调度重同步，原有同步工作器在轮询时跳过。
    CONFIG_ITEM(enable_resync, false);
    // Whether to enable verify tasks in the VerifyWorker.
    // 关闭后停止选择新校验任务，已入队任务在下次检查链版本时感知。
    CONFIG_HOT_UPDATED_ITEM(enable_verify, false);
    // 从上次扫完整条链的校验任务退出时算起，默认间隔一天，另有三十秒冷却。
    CONFIG_HOT_UPDATED_ITEM(verify_task_interval, 1_d);
    // The batch size when performing the verify task. All chunks within the batch will be locked, and read operations
    // will be performed after locking. As a result, using smaller batch sizes is recommended.
    // 校验每批默认最多锁八个本地块，收齐副本结果后先解锁再比较。
    CONFIG_HOT_UPDATED_ITEM(verify_batch_size, 8u);
    // Whether to verify a chain in syncing state.
    // 允许选择含同步中成员的链，校验读仍只发给服务中的副本。
    CONFIG_HOT_UPDATED_ITEM(verify_syncing_chain, false);
    // The batch size when performing the resync task. All chunks within the batch will be locked, but there is no need
    // to read the chunk contents. Therefore, using larger batch sizes is recommended to minimize RPC calls.
    // 重同步每批默认比较六十四个块的元数据，无需读取块内容。
    CONFIG_HOT_UPDATED_ITEM(resync_batch_size, 64u);
    // The batch size for forward operations triggered during resync task execution.
    // 限制一次并发等待的转发任务数，写入和删除可共用一批。
    CONFIG_HOT_UPDATED_ITEM(forward_batch_size, 16u);
    // Whether to perform offline target operations when encountering checksum mismatches.
    // 仅部分副本报告校验和错误时，允许请求这些副本下线。
    CONFIG_HOT_UPDATED_ITEM(offline_corrupted_target, false);
    // Whether to enable fatal log for checksum mismatched.
    // 选择校验和错误汇总日志的级别，不控制其他差异的告警。
    CONFIG_HOT_UPDATED_ITEM(enable_fatal_log, true);
    // Timeout for obtaining the list of all chunk ids of the target. A duration of 30s is expected when the number of
    // chunks is extremely large.​​
    // 每次列举都读取当前超时配置，首次用原值，第二次用两倍。
    CONFIG_HOT_UPDATED_ITEM(get_chunk_ids_timeout, 30_s);
    // Whether to ignore etag mismatches. In earlier versions, etag mismatches would occur, which need to be located and
    // fixed manually.
    // 只放过其余字段全相等的标签差异，扫描结束仍会汇总记录。
    CONFIG_HOT_UPDATED_ITEM(ignore_etag_mismatches, false);

    // 批读超时后首次退避的时长，列举块使用独立的固定等待。
    CONFIG_HOT_UPDATED_ITEM(retry_first_wait, 100_ms);
    // 批读退避间隔逐次翻倍，上限至少为首次等待时长。
    CONFIG_HOT_UPDATED_ITEM(retry_max_wait, 30_s);
    // 每批从创建退避器起计时，预算只约束后续退避，不给批读设置截止时间。
    CONFIG_HOT_UPDATED_ITEM(retry_total_time, 1_min);

    // 本工作器可分配的更新通道数，单次转发结束后归还。
    CONFIG_ITEM(num_channels, 1024u);
    // 配置接收整链校验任务的协程池。
    CONFIG_OBJ(verify_pool, DynamicCoroutinesPool::Config);
    // 配置独立接收整链重同步任务的协程池。
    CONFIG_OBJ(resync_pool, DynamicCoroutinesPool::Config);
    // 所有链共享校验批次额度，默认最多八批同时取元数据和比较。
    CONFIG_OBJ(verify_concurrency_limiter, ConcurrencyLimiterConfig, [](auto &c) { c.set_max_concurrency(8); });
    // 限制重同步扫描的并发批数，额度与校验扫描分开。
    CONFIG_OBJ(resync_concurrency_limiter, ConcurrencyLimiterConfig, [](auto &c) { c.set_max_concurrency(64); });
    // 限制同时等待转发的批数，每批内部还能并发处理多个块。
    CONFIG_OBJ(forward_concurrency_limiter, ConcurrencyLimiterConfig, [](auto &c) { c.set_max_concurrency(64); });
  };
  // 构造时借用配置和服务组件，调用方须让两者覆盖工作器运行期。
  VerifyWorker(const Config &config, Components &components);

  // start verify worker.
  // 启动两个任务池并提交轮询入口，返回时无需等首轮扫描结束。
  Result<Void> start();

  // stop verify worker. End all tasks immediately.
  // 停机请求不取消在途批读，轮询停止投递后还需依次等待两个池收尾。
  Result<Void> stopAndJoin();

 protected:
  // 在专用线程上从目标表快照筛选任务，按链和类型限制重复入队。
  void loop();

  // start handle job.
  // 按值接管任务并上报整链结果，底层工作器由组件持有。
  static CoTask<void> startHandle(VerifyWorker *self, Job job);

  // handle verify/resync job.
  // 串行扫描各批块，按任务类型更新校验时间或启动修复。
  CoTryTask<Void> handleJob(Job &job);

  // handle a batch of chunks.
  // 对有序块集并发读取各副本，将逐块差异累计到任务中。
  CoTryTask<Void> handleBatch(Job &job, const std::set<ChunkId> &chunkIds);

  // handle forward task for resync job.
  // 检查能否修复，分批转发写入和删除，全部成功后通知后继。
  CoTryTask<Void> handleForward(Job &job);

  // get address list for all replica.
  // 按链上成员状态构造副本列表，重同步还要求源和后继成对出现。
  Result<Void> getAllAddresses(Job &job);

  // check the validity of the address.
  // 拒绝空地址组，目标编号用于定位出错的链成员。
  Result<Void> checkAddress(Job &job, TargetId targetId, const net::AddressList &addresses);

  // get all the chunk ids that have appeared.
  // 合并各副本列出的块号，任一副本列举失败就放弃本轮扫描。
  CoTryTask<robin_hood::unordered_set<ChunkId>> getAllChunkIds(const Job &job);

  // get chunk metas of all replicas for the batch of chunks.
  // 持有本地批量块锁收集结果，外层按块排序，内层按副本排列。
  CoTryTask<std::vector<std::vector<Meta>>> getAllChunkMetas(const Job &job,
                                                             TargetPtr &target,
                                                             const std::set<ChunkId> &chunkIds);

  // get chunk metas for the batch of chunks.
  // 向一个副本批读并按请求顺序返回元数据，缺块和校验和错误保留占位。
  CoTryTask<std::vector<Meta>> getChunkMetas(const Job &job,
                                             const std::set<ChunkId> &chunkIds,
                                             net::AddressList address);

  // forward update io for resync.
  // 将一次块修复交给可靠转发层，在允许重试时重新执行单次操作。
  CoTryTask<Void> forward(const TargetPtr &target, const ClientId &clientId, ChunkId chunkId, UpdateType updateType);

  // notify successor that sync is done.
  // 等待后继确认同步完成，分别检查调用和响应内的操作结果。
  CoTryTask<Void> sendSyncDone(const Job &job);

  // check chain version.
  // 复查校验开关和链版本，成功时返回持有目标表快照的指针。
  Result<TargetPtr> checkChainVer(const Job &job);

  // wait batch forward.
  // 等整批转发结束后检查各项结果，无论成败都清空任务容器。
  CoTryTask<Void> waitBatchForward(const Job &job, std::vector<CoTryTask<Void>> &batch);

 private:
  // 每次外层重试都重新锁块核实，已分配的通道与块锁跨越内层转发重试。
  CoTryTask<void> forwardOnce(const TargetPtr &target,
                              const ClientId &clientId,
                              ChunkId chunkId,
                              UpdateType updateType);

  // 对象构造和析构时标识工作器的生命周期。
  ConstructLog<"storage::VerifyWorker"> constructLog_;
  // 借用组件配置，热更新项在相应调度或执行阶段读取。
  const Config &config_;
  // 经所属组件访问目标表、消息客户端和可靠转发服务。
  Components &components_;
  // 单线程执行阻塞式定时轮询，实际扫描交给协程池。
  folly::CPUThreadPoolExecutor executors_;
  // 承接校验任务，队列拒绝时由调度线程撤回在途标记。
  DynamicCoroutinesPool verifyPool_;
  // 承接重同步任务，队列容量与校验任务分开。
  DynamicCoroutinesPool resyncPool_;
  // 在并发修复之间分配更新去重通道及序号。
  client::UpdateChannelAllocator updateChannelAllocator_;
  // 校验批次统一使用键零，限制整个工作器的并发扫描量。
  ConcurrencyLimiter<uint32_t, 1> verifyConcurrencyLimiter_;
  // 重同步批次共用另一份额度，等待退避期间仍占用额度。
  ConcurrencyLimiter<uint32_t, 1> resyncConcurrencyLimiter_;
  // 每个转发批次占一份额度，持续到该批等待作用域结束。
  ConcurrencyLimiter<uint32_t, 1> forwardConcurrencyLimiter_;

  // 配合条件变量等待，链任务状态另由分片锁保护。
  std::mutex mutex_;
  // 停机方唤醒定时等待中的轮询线程，避免等满轮询周期。
  std::condition_variable cond_;
  // 停机请求同时供调度循环和单块转发重试检查。
  std::atomic<bool> stopping_ = false;
  // 记录轮询已提交，未启动时停机方无需等待退出标志。
  std::atomic<bool> started_ = false;
  // 轮询退出时置位，批读重试也据此返回中断。
  std::atomic<bool> stopped_ = false;

  // 两类任务按链号分别计时，首次调度也用单调时钟当前值减去默认零值检查间隔。
  struct TaskStatus {
    // 从重同步获准入队到拒绝入队或执行退出期间为真。
    SERDE_STRUCT_FIELD(inResyncProgress, false);
    // 校验单独占位，不与另一类型共用一个排他标记。
    SERDE_STRUCT_FIELD(inVerifyProgress, false);
    // 上次重同步退出或入队失败的相对时间，用于三十秒间隔检查。
    SERDE_STRUCT_FIELD(lastResyncTime, RelativeTime{});
    // 上次校验退出或入队失败的相对时间，失败后也要等待。
    SERDE_STRUCT_FIELD(lastVerifyTime, RelativeTime{});
    // 记录最近一次扫完全部块的校验任务退出时间，后处理失败也计入。
    SERDE_STRUCT_FIELD(lastVerifySuccTime, RelativeTime{});
  };
  // 以链号为键，路由换版后仍沿用同一条链的调度记录。
  using TaskStatusMap = robin_hood::unordered_map<ChainId, TaskStatus>;
  // 按链号分至三十二个分片，调度占位和协程退出更新共用分片锁。
  Shards<TaskStatusMap, 32> shards_;
  // 并发转发共用递增请求号，每次构造更新请求时原子取新值。
  std::atomic<uint64_t> requestId_{};
};

}  // namespace hf3fs::storage

FMT_BEGIN_NAMESPACE

// 为任务提供统一日志格式，便于按链和版本追踪一次执行。
template <>
struct formatter<hf3fs::storage::VerifyWorker::Job> : formatter<std::string_view> {
  // 将任务类型和带版本的链号写入调用方提供的格式化上下文。
  template <typename FormatContext>
  auto format(const hf3fs::storage::VerifyWorker::Job &job, FormatContext &ctx) const {
    // 直接写到输出迭代器，不展开可能很大的差异列表。
    return fmt::format_to(ctx.out(),
                          "{} {}@{}",
                          magic_enum::enum_name(job.type),
                          job.vChainId.chainId,
                          job.vChainId.chainVer);
  }
};

FMT_END_NAMESPACE
