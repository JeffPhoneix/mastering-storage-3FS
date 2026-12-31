#pragma once

#include <algorithm>
#include <folly/concurrency/ConcurrentHashMap.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <set>
#include <span>
#include <string_view>
#include <vector>

#include "analytics/StructuredTraceLog.h"
#include "client/mgmtd/IMgmtdClientForServer.h"
#include "client/mgmtd/RoutingInfo.h"
#include "client/storage/StorageMessenger.h"
#include "common/net/Server.h"
#include "common/net/Transport.h"
#include "common/net/ib/IBSocket.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/Address.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/LockManager.h"
#include "common/utils/NicBandwidthLimiter.h"
#include "common/utils/Semaphore.h"
#include "fbs/storage/Common.h"
#include "storage/aio/AioReadWorker.h"
#include "storage/service/BufferPool.h"
#include "storage/service/ReliableForwarding.h"
#include "storage/service/ReliableUpdate.h"
#include "storage/service/StorageAdminAuthConfig.h"
#include "storage/service/UserQosFairQueue.h"
#include "storage/service/UserQosLimiter.h"
#include "storage/store/StorageTargets.h"
#include "storage/update/UpdateWorker.h"

namespace hf3fs::storage {

// 由组件集合持有目标图、缓冲池和复制服务，执行器只借用它们。
struct Components;
// 单盘额度按字节和操作次数分别计算。
struct QosDiskCharge;
// 在限速和真正调度之间保存请求账单与等待状态。
struct PendingFairDispatch;

// 承接存储服务请求，协调本地块引擎、网络传输和副本更新。
class StorageOperator {
 public:
  // 集中声明执行阶段使用的限额、路由策略与校验选项。
  class Config : public ConfigBase<Config> {
    // 控制目标管理操作的身份校验、超时和并发预算。
    CONFIG_OBJ(admin_auth, StorageAdminAuthConfig);
    // 配置本地块更新及元数据批处理工作线程。
    CONFIG_OBJ(write_worker, UpdateWorker::Config);
    // 指定逐操作追踪记录的输出配置。
    CONFIG_OBJ(event_trace_log, analytics::StructuredTraceLog<StorageEventTrace>::Config);
    // 范围删除每页最多查询的块数，须大于零，满页时要用末键推进游标。
    CONFIG_HOT_UPDATED_ITEM(max_num_results_per_query, uint32_t{100});
    // 按原请求下标切分入队区间，步长为读项数，须大于零。
    CONFIG_HOT_UPDATED_ITEM(batch_read_job_split_size, uint32_t{1024});
    // 每个元数据准备任务最多处理的目标组数，用作除数，须大于零。
    CONFIG_HOT_UPDATED_ITEM(batch_read_prepare_batch_size, uint32_t{4096});
    // 保留按字节配置的缓冲参数，本执行器当前未读取该值。
    CONFIG_HOT_UPDATED_ITEM(post_buffer_per_bytes, 64_KB);
    // 允许批量读查找目标时忽略链版本，目标状态另行检查。
    CONFIG_HOT_UPDATED_ITEM(batch_read_ignore_chain_version, false);
    // Install the chain routing a storage peer sends with a forwarded update or its rejection,
    // ahead of the next routing snapshot. When disabled, the node only schedules a refresh.
    // 控制落后时是否跟随对端路由，关闭后仅触发刷新。
    CONFIG_HOT_UPDATED_ITEM(follow_peer_chain_routing, true);
    // 每张网卡上读响应写回与拉取共用的并发上限。
    CONFIG_HOT_UPDATED_ITEM(max_concurrent_rdma_writes, 256U);
    // 每张网卡从写请求发送端读取数据的并发上限。
    CONFIG_HOT_UPDATED_ITEM(max_concurrent_rdma_reads, 256U);
    // 只读模式在更新入口拦截客户端来源的变更。
    CONFIG_HOT_UPDATED_ITEM(read_only, false);
    // 非零时为启用传输控制的读响应设置申请等待时间。
    CONFIG_HOT_UPDATED_ITEM(rdma_transmission_req_timeout, 0_ms);
    // Timeout for the RDMA transmissions posted by batchRead (RDMA write) and batchWrite
    // (RDMA read). Passed to IBSocket::RDMAReqBatch::post: if the post does not complete
    // within this duration, IBSocketManager's periodic sweep (~200ms resolution) calls
    // forceQpError() on the IBSocket to flush a stuck hardware operation. Submitted WRs
    // are still awaited until terminal completions are consumed, so permanent device/CQ
    // failures can prevent completion even after this timeout.
    // 批量传输提交超时可触发连接故障处理，不保证届时缓冲已经可复用。
    CONFIG_HOT_UPDATED_ITEM(rdma_write_post_timeout, 0_s);
    // 启用后客户端更新的每项都须携带对象客户端标志。
    CONFIG_HOT_UPDATED_ITEM(reject_non_blob_client, false);
    // 控制启用目标时是否还要等待公开状态符合条件。
    CONFIG_HOT_UPDATED_ITEM(wait_for_public_state_in_enable_target, false);
    // 走分片校验时也重算读区间内完整覆盖的分片，重试会自动提出相同要求。
    CONFIG_HOT_UPDATED_ITEM(verify_all_fragments, false);
    // 控制读作业是否检查分片校验值。
    CONFIG_HOT_UPDATED_ITEM(check_fragment_checksums, true);
    // 链头可据此让可靠更新层直接执行而不查通道记录。
    CONFIG_HOT_UPDATED_ITEM(skip_deduplication, false);
    // 全量同步、分页同步与元数据导出共用的并发上限。
    CONFIG_HOT_UPDATED_ITEM(sync_start_max_concurrency, 16u);
    // 同步清单拉取使用的压缩级别，零表示不压缩。
    CONFIG_HOT_UPDATED_ITEM(sync_start_compression_level, 1);
    // 客户端写入口并发额度，用尽立即拒绝。
    CONFIG_HOT_UPDATED_ITEM(write_max_concurrency, 4096u);
    // 登记已废弃的传输控制和重同步带宽配置名。
    CONFIG_DEPRECATED(apply_transmission_before_getting_semaphore,
                      resync_bandwidth_per_disk,
                      resync_bandwidth_burst_seconds,
                      resync_bandwidth_unlimited_disks);
    // Maximum outbound RDMA-write bandwidth per NIC for batchRead responses, expressed as
    // a fraction (0..1) of the NIC's physical line rate. When a read response's RDMA-write
    // would push the NIC over (line_rate x ratio), batchRead is refused (kRequestRefused)
    // and the client retries. Reads that do not transmit over RDMA (BYPASS_RDMAXMIT) are
    // never limited. A value of 0 disables the limit; for example, 0.8 caps each NIC
    // at 80% of its line rate.
    // 以线速比例限制写回和拉取的有效字节，比例为零或线速未知时放行，超额返回 kBandwidthThrottled。
    CONFIG_HOT_UPDATED_ITEM(max_rdma_read_bandwidth_ratio, 0.0);
    // Burst tolerance (seconds) for the NIC read bandwidth limiter: bucket capacity =
    // (line_rate x ratio) x burst_seconds. Smaller values smooth the traffic.
    // 用允许突发的秒数确定出口令牌桶容量。
    CONFIG_HOT_UPDATED_ITEM(max_rdma_read_bandwidth_burst_seconds, 0.1);
    // Per-disk QoS for IOPS/bandwidth-bound disks (HDD) uses cascaded token buckets.
    // High uids bypass rate throttling but charge the shared per-disk budgets.
    // Medium uids queue for capacity left over by high and charge the low-class buckets.
    // All other uids queue for capacity left over by high and medium. Queueing is bounded per class
    // (medium/low_max_wait_time), beyond which the request is refused with
    // kBandwidthThrottled. Disk budgets come from disk_rules.
    // 按用户等级和逐盘规则限制流量，并配置低优先级公平排队。
    CONFIG_OBJ(user_qos, UserQosLimiter::Config);
  };

  // 借用配置和组件，按已发现的网卡建立双向并发控制并订阅热更新。
  StorageOperator(const Config &config, Components &components)
      : config_(config),
        components_(components),
        // 更新线程由成员持有，实际启动要等初始化取得磁盘数。
        updateWorker_(config_.write_worker()),
        // 用追踪配置构造日志对象，初始化时再打开输出。
        storageEventTrace_(config.event_trace_log()),
        // 客户端写独占一组请求名额，覆盖可靠更新的整个等待过程。
        writeSemaphore_(config_.write_max_concurrency()),
        // 扫描名额与普通写名额独立，多个元数据入口共用。
        syncStartSemaphore_(config_.sync_start_max_concurrency()),
        // 单独限制等待管理服务验证身份的请求数。
        adminAuthSemaphore_(config_.admin_auth().max_concurrency()) {
    // 临时收集设备编号与每秒字节率，供出口限速器初始化。
    std::vector<NicBandwidthLimiter::DeviceRate> nicRates;
    // 遍历启动时已发现的设备，同一设备的连接共享额度。
    for (const auto &ibdev : net::IBDevice::all()) {
      // 网卡写方向负责读结果回传，令牌总容量设为一万。
      concurrentRdmaWriteSemaphore_.try_emplace(ibdev->id(), config.max_concurrent_rdma_writes(), 10000);
      // 网卡读方向负责取回写入数据，独立于出口额度。
      concurrentRdmaReadSemaphore_.try_emplace(ibdev->id(), config.max_concurrent_rdma_reads(), 10000);
      // linkSpeedGbps() may be 0 if it cannot be determined; the limiter treats such a NIC
      // as fail-open. Convert Gbit/sec to bytes/sec (1Gbps = 1e9 bits / 8).
      // 将十进制千兆比特每秒换成字节每秒，未知线速按零传入。
      nicRates.push_back({ibdev->id(), ibdev->linkSpeedGbps() * 1'000'000'000ull / 8});
    }
    // 用物理线速建立各网卡预算基准，实际比例在请求时读取。
    nicReadBandwidthLimiter_.init(nicRates);

    // 保存回调守卫，使配置变更能调整已有信号量。
    onConfigUpdated_ = config_.addCallbackGuard([this]() {
      // 逐张网卡调整读响应可占用的发送名额。
      for (auto &[_, semaphore] : concurrentRdmaWriteSemaphore_) {
        // 缩容先收回空闲令牌，不足部分等在途请求归还。
        semaphore.changeUsableTokens(config_.max_concurrent_rdma_writes());
      }
      // 对已登记的网卡分别刷新远程读额度。
      for (auto &[_, semaphore] : concurrentRdmaReadSemaphore_) {
        // 批量和单项取数共用更新后的上限。
        semaphore.changeUsableTokens(config_.max_concurrent_rdma_reads());
      }
      // 调整写请求准入容量，不取消已取得名额的请求。
      writeSemaphore_.changeUsableTokens(config_.write_max_concurrency());
      // 同时调整全量与分页元数据扫描的共享额度。
      syncStartSemaphore_.changeUsableTokens(config_.sync_start_max_concurrency());
      // 将管理鉴权并发限制同步到非阻塞准入点。
      adminAuthSemaphore_.changeUsableTokens(config_.admin_auth().max_concurrency());
    });
  }

  // 在磁盘清单就绪后打开追踪、初始化限速并启动更新线程。
  Result<Void> init(uint32_t numberOfDisks);

  // 撤销平均读采样、等待更新线程退出并关闭追踪日志。
  Result<Void> stopAndJoin();

  // 记录管理操作的审计身份，关闭鉴权时直接沿用请求自报的用户号。
  struct AdminIdentity {
    // 普通鉴权保存用户标识，节点身份路径将其置为默认值。
    flat::Uid uid{};
    // 仅匹配到已登记的存储对端时携带节点号。
    std::optional<flat::NodeId> storageNode;

    // 为管理日志生成能区分节点和用户的身份文本。
    std::string describe() const {
      // 节点号存在时优先展示节点，否则使用用户标识。
      return storageNode ? fmt::format("storage_node={}", *storageNode) : fmt::format("uid={}", uid);
    }
  };

  // 启用鉴权时先匹配已登记的存储对端，未命中才占用名额向管理服务校验用户令牌。
  CoTryTask<AdminIdentity> validateAdmin(const flat::UserInfo &user, serde::CallContext &ctx);

  // 返回与输入等长的读结果，选路和准入失败可直接结束整批。
  CoTryTask<BatchReadRsp> batchRead(const BatchReadReq &req, serde::CallContext &ctx);

  // 首次选路或写准入失败直接返回错误，取得 WriteRsp 后仍须检查结果链中各项的 lengthInfo。
  CoTryTask<WriteRsp> write(ServiceRequestContext &requestCtx, const WriteReq &req, const net::TransportPtr &tr);

  // 接收同版本链内更新，批内实际错误会提升为请求失败。
  CoTryTask<UpdateRsp> update(ServiceRequestContext &requestCtx, const UpdateReq &req, const net::TransportPtr &tr);

  // 逐范围汇总已处理块的最大键、长度和是否还有后续块。
  CoTryTask<QueryLastChunkRsp> queryLastChunk(ServiceRequestContext &requestCtx, const QueryLastChunkReq &req);

  // 顺序执行截断或只扩展操作，调用方逐项检查结果。
  CoTryTask<TruncateChunksRsp> truncateChunks(ServiceRequestContext &requestCtx, const TruncateChunksReq &req);

  // 分页删除每个范围，返回已删除数量、状态与续查标记。
  CoTryTask<RemoveChunksRsp> removeChunks(ServiceRequestContext &requestCtx, const RemoveChunksReq &req);

  // 为同步方提供完整元数据清单或协商后的拉取结果。
  CoTryTask<TargetSyncInfo> syncStart(serde::CallContext &ctx, const SyncStartReq &req);

  // 返回一页经边界和目标身份校验的同步记录。
  CoTryTask<SyncChunkPage> syncScan(serde::CallContext &ctx, const SyncScanReq &req);

  // 将接收目标的本地状态改为已追平，有上下文时发布前检查过期。
  CoTryTask<SyncDoneRsp> syncDone(const SyncDoneReq &req, const serde::CallContext *ctx = nullptr);

  // 查询逐盘空间并附加各盘匹配的限速规则下标。
  CoTryTask<SpaceInfoRsp> spaceInfo(const SpaceInfoReq &req);

  // 委托本机目标集合创建目标，失败保留底层错误。
  CoTryTask<CreateTargetRsp> createTarget(const CreateTargetReq &req);

  // 按链或目标号下线，非强制请求不能下线同时为首尾的目标。
  CoTryTask<OfflineTargetRsp> offlineTarget(const OfflineTargetReq &req, const serde::CallContext *ctx = nullptr);

  // 仅移除已不可恢复离线且无存储实例引用的目标，仍属链时需强制。
  CoTryTask<RemoveTargetRsp> removeTarget(const RemoveTargetReq &req);

  // 返回目标图快照的副本，去除本地存储实例引用。
  CoTryTask<QueryTargetsRsp> queryTargets(const QueryTargetsReq &req);

  // 发起启用后最多轮询千次，检查本地状态、禁用时间戳是否已持久化及可选的公开状态和迁链结果。
  CoTryTask<EnableTargetRsp> enableTarget(const EnableTargetReq &req);

  // 按盘和块规格列出分配、预留和分组使用量。
  CoTryTask<ChunkEngineUsageRsp> chunkEngineUsage(const ChunkEngineUsageReq &req);

  // 仅按链号查目标，指定块号时把元数据查询结果放在响应内。
  CoTryTask<QueryChunkRsp> queryChunk(const QueryChunkReq &req);

  // 页长为零导出全部，否则返回一页及首个未返回的块号。
  CoTryTask<GetAllChunkMetadataRsp> getAllChunkMetadata(const GetAllChunkMetadataReq &req,
                                                        const serde::CallContext *ctx = nullptr);

  // 支持时间索引和块键范围，结果位置与输入逐项对应。
  CoTryTask<ListChunksRsp> listChunks(ServiceRequestContext &requestCtx, const ListChunksReq &req);

  // 合并多条不同链的有序键范围，为每个块补回来源链号。
  CoTryTask<MergeQueryChunksRsp> mergeQueryChunks(ServiceRequestContext &requestCtx, const MergeQueryChunksReq &req);

  // 顺序复制多个目标块，出现通道锁冲突后剩余项直接报告冲突。
  CoTryTask<BatchCopyRsp> batchCopy(ServiceRequestContext &requestCtx,
                                    const BatchCopyReq &req,
                                    const net::TransportPtr &tr);

  // Used by StorageService to decide whether to break down read metrics by priority.
  // 供服务层判断当前是否需按用户优先级拆分读指标。
  bool readUserQosEnabled() const {
    // 从当前磁盘快照判断是否存在生效的读速率限制。
    return UserQosLimiter::rateEnabled(UserQosLimiter::Op::kRead, userQosLimiter_.diskRatesSnapshot());
  }

  // Priority class of the uid under the current (hot-updatable) user QoS config.
  // 根据当前热配置返回指定用户的限速等级。
  UserQosLimiter::Priority classifyUserQosPriority(uint32_t uid) const {
    // 与请求准入共用分类逻辑，避免指标使用另一套用户规则。
    return UserQosLimiter::classify(config_.user_qos(), uid);
  }

 protected:
  // 链头可接收旧版本客户端请求，传入原目标时还会复核存储实例。
  Result<TargetPtr> getHeadForWrite(VersionedChainId requested, const Target *admitted = nullptr);

  // Strict lookup for a forwarded update. It never waits: the update carries the predecessor's
  // chain routing, which this node follows when it is behind. Otherwise the predecessor retries.
  // 严格查找转发目标，本机落后时尝试跟随可信路由并立即复查。
  Result<TargetPtr> getTargetForUpdate(const ServiceRequestContext &requestCtx, const UpdateReq &req);

  // 回调借用当前页的键和元数据，返回错误即停止该范围遍历。
  using ChunkMetadataProcessor = std::function<CoTryTask<void>(const ChunkId &, const ChunkMetadata &)>;

  // Prepare read segments and charge rate limits. Client requests can defer fair
  // dispatch until their buffers are ready. Internal sync-forward reads use rate limits only.
  // 按实际读段计费，内部同步读传空指针跳过公平排队。
  CoTryTask<void> admitReadBatch(BatchReadJob &batch,
                                 const flat::UserInfo &userInfo,
                                 PendingFairDispatch *pending,
                                 UserQosLimiter::DiskRatesSnapshot diskRates,
                                 const serde::CallContext *callContext = nullptr);

  // Charge only disks participating in QoS under the request's snapshot.
  // 预约参与限速的盘，按需把低优先级调度状态交还调用方。
  CoTryTask<void> userQosAdmission(UserQosLimiter::Op op,
                                   const flat::UserInfo &userInfo,
                                   std::span<const QosDiskCharge> charges,
                                   PendingFairDispatch *pending,
                                   UserQosLimiter::DiskRatesSnapshot diskRates,
                                   const serde::CallContext *callContext);

  // 按盘申请在途名额后再扣等级共享额度，成功时将归还名额的责任移交给调用方。
  CoTryTask<UserQosFairQueue::Permit> dispatchUserQos(UserQosLimiter::Op op,
                                                      const flat::UserInfo &userInfo,
                                                      PendingFairDispatch &pending,
                                                      const serde::CallContext *callContext);

  // Returns a chained batch response with same length if the chained batch request succeeds;
  // otherwise returns an error result with length 1.
  // 持有整批块锁直至更新结束，失败也按载荷逐项返回，调用方用 findBatchError 查找具体原因。
  CoTask<IOResult> handleUpdate(ServiceRequestContext &requestCtx,
                                UpdateReq &req,
                                const net::TransportPtr &tr,
                                TargetPtr &target,
                                std::span<const SourceChunk> sourceChunks = {},
                                WriteAdmissionContext *writeAdmission = nullptr);

  // 执行单项本地更新，已批量取数时可跳过重复远程读。
  CoTask<IOResult> doUpdate(ServiceRequestContext &requestCtx,
                            UpdateIO &updateIO,
                            CommitContext &commitCtx,
                            const UpdateOptions &updateOptions,
                            uint32_t featureFlags,
                            const std::shared_ptr<StorageTarget> &target,
                            const net::TransportPtr &tr,
                            net::RDMABuf rdmaBuf,
                            std::span<const SourceChunk> sourceChunks,
                            bool rdmaDataReady = false);

  // 暂存时引擎只借用写块，成功后提交上下文仍须持有它们供转发、提交或丢弃。
  CoTask<IOResult> doPersist(ServiceRequestContext &requestCtx,
                             CommitContext &commitCtx,
                             const UpdateOptions &updateOptions,
                             uint32_t featureFlags,
                             const std::shared_ptr<StorageTarget> &target);

  // 提交非读锁项并取得各项版本和标签，数据长度由上层合并。
  CoTask<IOResult> doCommit(ServiceRequestContext &requestCtx,
                            CommitContext &commitCtx,
                            const UpdateOptions &updateOptions,
                            uint32_t featureFlags,
                            const std::shared_ptr<StorageTarget> &target);

  // 按指定链版本查询一个范围，空结果与查询失败分开表示。
  Result<std::vector<std::pair<ChunkId, ChunkMetadata>>> doQuery(ServiceRequestContext &requestCtx,
                                                                 const VersionedChainId &vChainId,
                                                                 const ChunkIdRange &chunkIdRange);

  // 逐页等待回调，返回处理数并通过引用报告是否探测到更多块。
  CoTryTask<uint32_t> processQueryResults(ServiceRequestContext &requestCtx,
                                          const VersionedChainId &vChainId,
                                          const ChunkIdRange &chunkIdRanges,
                                          ChunkMetadataProcessor processor,
                                          bool &moreChunksInRange);

  // 将一次截断或扩展转换为不需要远程数据的可靠更新。
  CoTask<IOResult> doTruncate(ServiceRequestContext &requestCtx,
                              const TruncateChunkOp &op,
                              flat::UserInfo userInfo,
                              uint32_t featureFlags);

  // 删除回调已选定的单个块，保留标签与访问时间条件。
  CoTask<IOResult> doRemove(ServiceRequestContext &requestCtx,
                            const RemoveChunksOp &op,
                            flat::UserInfo userInfo,
                            uint32_t featureFlags);

  // 借用源块列表拼成一次目标写入，读取源数据时核对版本。
  CoTask<IOResult> doCopy(ServiceRequestContext &requestCtx,
                          const CopyIO &copyIO,
                          const net::TransportPtr &tr,
                          flat::UserInfo userInfo,
                          uint32_t featureFlags);

 private:
  // 允许同步转发读取复用本执行器的磁盘准入和限速快照。
  friend class ReliableForwarding;
  // 允许通道去重完成后调用受保护的实际更新入口。
  friend class ReliableUpdate;

  // 汇合链头配置和请求标志，将跳过去重的选择写入更新选项。
  void applyHeadDeduplicationPolicy(UpdateReq &req, const Target &target) const;
  // 按连接对端地址匹配管理路由中登记的存储节点，缺少依据时返回空。
  std::optional<flat::NodeId> registeredStoragePeer(const serde::CallContext &ctx) const;

  // 仅将可归因本地存储的更新错误升级为磁盘下线，并记录失败阶段。
  void offlineDiskOnWriteError(const std::shared_ptr<StorageTarget> &target,
                               const Status &error,
                               std::string_view phase,
                               UpdateChecksumMismatchSource checksumMismatchSource);

  // 跟踪执行器对象的构造和销毁。
  ConstructLog<"storage::StorageOperator"> constructLog_;
  // 引用组件提供的配置，跨请求读取热更新项。
  const Config &config_;
  // 借用服务组件以访问目标、网络、缓存和复制设施。
  Components &components_;
  // 拥有处理块数据和批量元数据作业的工作线程。
  UpdateWorker updateWorker_;
  // 持有为各更新项生成追踪记录的日志设施。
  analytics::StructuredTraceLog<StorageEventTrace> storageEventTrace_;
  // 守卫析构时注销捕获本对象的配置回调。
  std::unique_ptr<ConfigCallbackGuard> onConfigUpdated_;
  // 以网卡编号索引读响应的发送并发额度。
  std::map<uint8_t, hf3fs::Semaphore> concurrentRdmaWriteSemaphore_;
  // 以网卡编号索引从发送端取回写数据的并发额度。
  std::map<uint8_t, hf3fs::Semaphore> concurrentRdmaReadSemaphore_;
  // 仅 write 入口占用，通道去重前尝试获取，满额即拒绝，命中缓存也要归还。
  hf3fs::Semaphore writeSemaphore_;
  // 控制同步清单、同步分页和元数据导出共同占用的扫描资源。
  hf3fs::Semaphore syncStartSemaphore_;
  // 管理身份交由管理服务验证前尝试取得的独立名额。
  hf3fs::Semaphore adminAuthSemaphore_;
  // 按网卡物理速率约束读响应出口字节量。
  NicBandwidthLimiter nicReadBandwidthLimiter_;
  // 保存按盘速率规则和分级令牌桶，供读写共享。
  UserQosLimiter userQosLimiter_;
  // 为低优先级用户分配公平调度许可，许可析构后归还额度。
  UserQosFairQueue userQosFairQueue_;
  // 原子累计采样区间内最终读成功的字节数，采样后归零。
  std::atomic<uint64_t> totalReadBytes_{};
  // 原子累计非旁路批次的操作数，包含批内失败项。
  std::atomic<uint64_t> totalReadIOs_{};
};

}  // namespace hf3fs::storage
