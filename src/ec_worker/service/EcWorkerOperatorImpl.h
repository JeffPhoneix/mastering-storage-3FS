#pragma once

#include "EcWorkerData.h"
#include "EcWorkerOperation.h"
#include "EcWorkerOperator.h"
#include "analytics/StructuredTraceLog.h"
#include "client/storage/blob/Blob.h"
#include "common/kv/IKVEngine.h"
#include "common/kv/WithTransaction.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/DynamicCoroutinesPool.h"
#include "common/utils/TokenBucketRateLimiter.h"
#include "ec_worker/background/EcExecutor.h"
#include "ec_worker/background/ResyncCoordinator.h"
#include "ec_worker/protocol/EventLog.h"
#include "ec_worker/utils/EcScanTracker.h"
#include "fbs/mgmtd/ChainTable.h"
#include "fbs/mgmtd/CrEcMappingInfo.h"
#include "fbs/mgmtd/RoutingInfo.h"
#include "fdb/FDBRetryStrategy.h"
#include "fdb/HybridKvEngine.h"

namespace hf3fs::ec_worker::server {

// Returns true if every mapped EC chain has at least one SERVING target according to
// admin_cli's TargetInfo publicState rule. Missing chain/target metadata is unavailable.
// 按映射版本和组号检查全部分片链，每条链至少要有一个公开服务的目标。
bool ecEncodeTargetChainsAvailable(const flat::RoutingInfo &routingInfo,
                                   const flat::CrEcMappingInfo &crEcMapping,
                                   uint32_t groupIdx);

// Returns true if at least one target in the source CR chain is currently serving on a
// heartbeat-connected storage node, i.e. the chain still has a usable replica to read the
// chunk from and to commit the CR->EC conversion to. Only chains without any usable target
// are skipped, so a background conversion never waits through client retry budgets for an
// already-known-unavailable target while a healthy spare replica exists.
// 源链只需一个处于服务状态且所属节点心跳连通的副本即可进入转换候选。
bool ecEncodeSourceChainAvailable(const flat::RoutingInfo &routingInfo, flat::ChainId chainId);

// Returns the first chain that GC of `gcInfo` on CR chain `crChainId` would update but that has
// no SERVING target: the CR chain itself or one of the blob's EC fragment chains (ChainId(0) if
// the EC chains cannot be resolved). Such a GC can only fail, and each retry re-sends ETag
// conditional removes to the fragments already deleted on the other EC chains, so scanGc skips
// the blob until the chain serves again.
// 按回收记录还原分片位置，返回阻塞回收的链号，零表示无法解析，空值表示通过预检。
std::optional<flat::ChainId> getUnservingGcChain(const flat::RoutingInfo &routingInfo,
                                                 flat::ChainId crChainId,
                                                 const storage::client::blob::GcInfo &gcInfo);

// Returns true if the CR-EC mapping is in the `convertMappingIds` whitelist.
// An empty `convertMappingIds` list means no mapping is converted.
// 仅显式列出的映射允许转换，空列表关闭全部映射的转换。
bool ecConvertMappingEnabled(const std::vector<uint32_t> &convertMappingIds, flat::CrEcMappingId mappingId);

// 汇集本节点的周期扫描、编码执行和逐链重同步状态，供后台协程共用。
struct EcWorkerOperatorImpl {
  /**
   * @brief Constructs an EC worker operator implementation
   * @param server Reference to the EC worker server
   * @param config EC worker configuration
   */
  // 借用已具备路由和存储客户端的服务端，并按配置启动后台任务。
  EcWorkerOperatorImpl(EcWorkerServer &server, const EcWorkerConfig &config);

  /**
   * @brief Destructor for EC worker operator implementation
   */
  // 析构释放成员，异步停机由外层在析构前等待。
  ~EcWorkerOperatorImpl();

  /**
   * @brief Stops the EC worker operator and cleans up resources
   * @return CoTask that completes when stop operation is finished
   */
  // 先通知编码任务取消，等扫描不再提交任务或修改协调器表后再逐项收尾。
  CoTask<void> stop();

  /**
   * @brief Persists target data for resync chain status
   * @param chainId The chain ID to persist data for
   * @param txn Read-write transaction for database operations
   * @param data Resync chain status data to persist
   * @return CoTryTask that completes when persistence is done
   */
  // 在调用者的事务内同时更新链状态和活跃索引，提交由事务包装器负责。
  static CoTryTask<Void> persistTargetData(flat::ChainId chainId,
                                           kv::IReadWriteTransaction &txn,
                                           const ResyncChainStatus &data);

  /**
   * @brief Executes a handler within a read-write transaction with retry logic
   * @tparam Handler Handler type that operates on a transaction
   * @tparam Result Result type of the handler
   * @param desc Description for logging purposes
   * @param chainId Chain ID for transaction context
   * @param handler Handler function to execute within transaction
   * @return Result of the handler execution
   */
  // 初始化和阶段切换都在写锁内调用，事务重试会重放状态及索引写入。
  template <typename Handler, typename Result = std::invoke_result_t<Handler, kv::IReadWriteTransaction &>>
  Result withReadWriteTxn(std::string_view desc, flat::ChainId chainId, Handler &&handler) {
    // 每次事务独立计算重试次数和退避时间。
    auto strategy = createRetryStrategy();
    // 处理器成功后才提交，执行或提交失败均交给策略判定能否重试。
    auto res = co_await kv::WithTransaction(strategy).run(
        // 将读写事务所有权交给包装器，覆盖全部重试轮次。
        kvEngine_->createReadWriteTransaction(),
        // 每次尝试都把当前事务借给同一处理器，状态写入须允许重放。
        [&](kv::IReadWriteTransaction &txn) -> Result { co_return co_await handler(txn); });
    // 最终失败以操作描述和链号定位并触发致命日志，阻止继续发布内存状态。
    if (!res) {
      XLOGF(FATAL, "Fail to run read write txn: {}. desc={}, chainId={}", res.error(), desc, chainId);
    }
    // 只有提交成功才把处理结果交回协调器。
    co_return res;
  }

  /**
   * @brief Executes a function with read-only access to chain data
   * @tparam F Function type that operates on const chain data
   * @param cid Chain ID to access data for
   * @param f Function to execute with const chain data
   * @return Result of the function execution
   */
  // handle 从不可变快照复制本步起始状态，未登记的链读到临时的 NORMAL 状态。
  template <typename F>
  auto withConstData(flat::ChainId cid, F &&f) {
    // 与写侧的释放存储配对，局部共享指针让旧快照在回调期间仍然有效。
    auto dataPtr = state_.getChain(cid)->sharedData.load(std::memory_order_acquire);
    // 只借出快照内容，回调若需长期使用应自行复制。
    return std::forward<F>(f)(*dataPtr);
  }

  /**
   * @brief Executes a function with read-only access to chain data with writer guard
   * @tparam F Function type that operates on const chain data
   * @param cid Chain ID to access data for
   * @param writerGuard Writer mutex guard for synchronization
   * @param f Function to execute with const chain data
   * @return Result of the function execution
   */
  // 持有写锁的调用方可直接查看已登记链的工作副本，此重载不会自行加锁。
  template <typename F>
  auto withConstData(flat::ChainId cid, std::unique_lock<folly::coro::Mutex> &writerGuard [[maybe_unused]], F &&f) {
    // 未登记时 getChain 返回的临时对象会在本句结束时销毁，写锁本身不能保活它。
    const auto &data = state_.getChain(cid)->mutableData;
    // 以常量引用调用读取逻辑，避免绕过发布步骤修改工作副本。
    return std::forward<F>(f)(data);
  }

  /**
   * @brief Executes a coroutine handler with mutable access to chain data
   * @tparam F Coroutine handler type that operates on mutable chain data
   * @tparam R Result type of the coroutine handler
   * @tparam RR Non-coroutine result type
   * @param cid Chain ID to access data for
   * @param writerGuard Writer mutex guard for synchronization
   * @param f Coroutine handler to execute with mutable chain data
   * @return CoTask that completes when handler execution is done
   */
  // 异步回调要求调用者跨挂起点持有写锁，协调器当前用下方同步重载发布已提交的状态。
  template <typename F,
            typename R = std::invoke_result_t<F, EcWorkerChainData &>,
            typename RR = typename RemoveCoroutine<R>::type>
  auto withMutableData(flat::ChainId cid,
                       std::unique_lock<folly::coro::Mutex> &writerGuard [[maybe_unused]],
                       F &&f) -> CoTask<RR>
    requires(IsCoTaskV<R>)
  {
    // 缺失时先登记链，否则 getChain 返回的临时默认状态不会留在表内。
    state_.ensureChainExist(cid);
    // 将回调修改和快照复制指向同一条链的工作副本。
    auto &state = *state_.getChain(cid);
    // 按协程解包后的类型区分是否需要向调用方传回值。
    if constexpr (std::is_void_v<RR>) {
      // 等待无返回值的修改完成，让并发读者在此期间继续看到旧快照。
      co_await std::forward<F>(f)(state.mutableData);
      // 复制完成后以释放语义替换指针，读者不会直接访问正在修改的字段。
      state.sharedData.store(std::make_shared<const EcWorkerChainData>(state.mutableData), std::memory_order_release);
    } else {
      // 保留回调结果，待发布完成后再结束本次写入。
      auto r = co_await std::forward<F>(f)(state.mutableData);
      // 正常返回即发布副本，此处不会检查返回值中的业务错误或回滚修改。
      state.sharedData.store(std::make_shared<const EcWorkerChainData>(state.mutableData), std::memory_order_release);
      // 将回调结果交回仍持有写锁的调用者。
      co_return r;
    }
  }

  /**
   * @brief Executes a non-coroutine handler with mutable access to chain data
   * @tparam F Handler type that operates on mutable chain data
   * @tparam R Result type of the handler
   * @param cid Chain ID to access data for
   * @param writerGuard Writer mutex guard for synchronization
   * @param f Handler to execute with mutable chain data
   * @return Result of the handler execution
   */
  // 同步修改由调用方的写锁串行化，协调器用此重载安装已持久化的状态。
  template <typename F, typename R = std::invoke_result_t<F, EcWorkerChainData &>>
  auto withMutableData(flat::ChainId cid, std::unique_lock<folly::coro::Mutex> &writerGuard [[maybe_unused]], F &&f)
    requires(!IsCoTaskV<R>)
  {
    // 确保首次恢复的链在状态表中有可供后续读取的条目。
    state_.ensureChainExist(cid);
    // 取出该链的工作副本及与它配套的原子快照指针。
    auto &state = *state_.getChain(cid);
    // 无返回值的回调只需完成修改并发布。
    if constexpr (std::is_void_v<R>) {
      // 协调器在此用恢复或提交后的完整数据替换旧状态。
      std::forward<F>(f)(state.mutableData);
      // 发布独立副本，下一次写入不会改变已交给读者的内容。
      state.sharedData.store(std::make_shared<const EcWorkerChainData>(state.mutableData), std::memory_order_release);
    } else {
      // 有返回值时先保存结果，避免提前返回漏掉快照更新。
      auto r = std::forward<F>(f)(state.mutableData);
      // 发布只取决于回调正常返回，不根据结果值决定是否撤销写入。
      state.sharedData.store(std::make_shared<const EcWorkerChainData>(state.mutableData), std::memory_order_release);
      // 读者已可取得新快照，此时才将结果交回写入方。
      return r;
    }
  }

  /**
   * @brief Checks and starts resync coordinator for a chain if needed
   * @param cid Chain ID to start resync coordinator for
   * @param mid CR-EC mapping ID
   * @param nid Node ID
   */
  // 以 EC 链号去重，首次登记时绑定映射和负责该链的存储节点。
  void checkAndStartResyncCoordinator(flat::ChainId cid, flat::CrEcMappingId mid, flat::NodeId nid);

  // 请求不再归本机的协调器退出，仅移除已发出终止信号的条目。
  void removeTerminatedResyncCoordinator();

  /**
   * @brief Appends an event trace to the trace log
   * @param trace Event trace to append
   */
  // 追加编码或回收的尝试记录，事件本身不能证明存储操作成功。
  void appendTraceLog(const EcWorkerEventTrace &trace) { eventTrace_.append(trace); }

  /**
   * @brief Gets the management client
   * @return Shared pointer to management client
   */
  // 供扫描读取路由，也供协调器向管理服务提交链变更。
  std::shared_ptr<::hf3fs::client::MgmtdClient> getMgmtdClient();

  /**
   * @brief Gets the management client for server operations
   * @return Shared pointer to management client for server
   */
  // 取服务端持有的管理客户端适配器，与存储客户端共用路由来源。
  std::shared_ptr<::hf3fs::client::MgmtdClientForServer> getMgmtdClientForServer();

  /**
   * @brief Gets the storage client
   * @return Shared pointer to storage client
   */
  // 共享服务端创建的存储客户端，后台扫描依赖其 Blob 实现。
  std::shared_ptr<storage::client::StorageClient> getStorageClient();

  /**
   * @brief Gets user information for operations
   * @return User information structure
   */
  // 按值返回管理操作使用的身份，保留配置或进程提供的用户号。
  flat::UserInfo getUserInfo();

  /**
   * @brief Gets user information for storage requests
   * @return User information carrying the fixed EC worker uid
   */
  // 存储请求借用覆盖了专用用户号的身份，生命周期随本实现结束。
  const flat::UserInfo &getStorageUserInfo() const { return storageUserInfo_; }

  /**
   * @brief Gets the RDMA buffer pool for reconstruction operations
   * @return Shared pointer to RDMA buffer pool
   */
  // 协调器从共享池按批申请重建缓冲区，再切分给各个 Blob。
  std::shared_ptr<net::RDMABufPool> getReconstructRdmabufPool();

  /**
   * @brief Gets the token bucket shared by all resync coordinators to cap reconstruct bandwidth
   * @return Reference to the reconstruct rate limiter
   */
  // 启用限速时，各链按批内 Blob 的原文总字节数申请额度，单片写入量不参与计费。
  TokenBucketRateLimiter &getReconstructLimiter() { return reconstructLimiter_; }

  /**
   * @brief Gets backup disk configurations
   * @return Vector of backup disk configurations
   */
  // 返回当前候选备盘列表副本，供选盘时结合预留空间筛选。
  std::vector<BackupDiskConfig> getBackupDisks();

  /**
   * @brief Gets the resync chain ID range
   * @return Pair of start and end chain IDs for resync
   */
  // 为随机分配恢复链号提供含下界、不含上界的区间。
  std::pair<uint64_t, uint64_t> getResyncChainIdRange();

  /**
   * @brief Gets the resync target ID range
   * @return Pair of start and end target IDs for resync
   */
  // 提供备用目标号区间，原始 EC 目标应落在区间外。
  std::pair<uint64_t, uint64_t> getResyncTargetIdRange();

  /**
   * @brief Gets the key-value engine
   * @return Shared pointer to key-value engine
   */
  // 协调器用同一引擎读取链状态和活跃索引，写入也经此引擎提交。
  std::shared_ptr<kv::IKVEngine> getKvEngine() { return kvEngine_; }

  /**
   * @brief Gets the current node ID
   * @return Current node ID
   */
  // 返回工作节点自身编号，参与存储归属比较前还需换算。
  flat::NodeId getNodeId();

  /**
   * @brief Checks if a target ID is an EC target
   * @param tid Target ID to check
   * @return True if the target ID is an EC target, false otherwise
   */
  // 按恢复目标的保留区间区分原始目标和重建期间加入的备用目标。
  bool isEcTargetId(flat::TargetId tid);

  /**
   * @brief Gets the EC worker configuration
   * @return Reference to EC worker configuration
   */
  // 让协调器在每个恢复阶段读取当前限速、等待时间等配置。
  const EcWorkerConfig &getConfig() { return config_; }

  // 每个实现实例独立生成随机标识，链归属另由路由决定。
  Uuid id_ = Uuid::random();
  // 按链号保存重同步工作副本及供并发读取的快照。
  EcWorkerState state_;

  // 所有链共用这把进程内写锁，协调器持锁跨越事务提交和快照发布。
  folly::coro::Mutex writerMutex_;
  // serializes backup disk selection and recovery target creation across resync coordinators.
  // 本进程先锁住选盘和建目标流程，再取写锁提交预留，其他进程只能从共享存储读取已提交的预留。
  folly::coro::Mutex resyncDiskSelectMutex_;

  // 借用服务端以访问线程池和客户端，停机期间由服务端维持其生命期。
  EcWorkerServer &server_;
  // 借用服务配置，周期回调通过配置读取器取得更新后的间隔。
  const EcWorkerConfig &config_;
  // 限制并发执行的恢复步骤，协调器等步骤发出完成信号再继续。
  DynamicCoroutinesPool resyncCoordPool_;
  // 单独跟踪各链协调器的运行期，使停机时能先等扫描退出。
  BackgroundRunner resyncRunner_;
  // 以 EC 链号保留协调器，扫描负责增删，停机在扫描结束后遍历。
  std::unordered_map<flat::ChainId, std::shared_ptr<ResyncCoordinator>> resyncCoordMap_;

 public:
  /**
   * @brief Creates a retry strategy for database operations
   * @return FDB retry strategy
   */
  // 为状态读写创建独立的重试策略，允许重放提交结果不明的事务。
  kv::FDBRetryStrategy createRetryStrategy();

 private:
  /**
   * @brief Starts EC resync operations
   * @return CoTask that completes when resync is started
   */
  // 定期按原始 EC 目标的节点归属调整协调器集合。
  CoTask<void> startEcResync();

  /**
   * @brief Scans for EC tasks to process
   * @return CoTask that completes when scan is done
   */
  // 在全局和单链配额内列举旧块，等待编码后按链更新进度。
  CoTask<void> scanEcTaskSync();

  // 仅统计受扫描上限约束的样本，供本轮计算单链转换配额。
  struct ChainStats {
    // 从成功时间起抽到的 CR 块数，包含尚未到龄或小于转换门槛的块。
    uint64_t remainChunks;
    // 样本中时间戳严格晚于该链基准的块数，不能据此判断两轮之间新增了多少块。
    uint64_t newChunks;
  };
  // 分页估算指定源链的积压和新增量，失败时扫描沿用默认配额。
  CoTryTask<ChainStats> getStats(flat::ChainId chainId);

  /**
   * @brief Scans for garbage collection tasks
   * @return CoTask that completes when GC scan is done
   */
  // 遍历本机负责的回收记录，按启动状态和年龄筛选可重试的删除。
  CoTask<void> scanGc();

  // 逐页核验本机负责的 Blob，按源链记录完整检查时间。
  CoTask<void> validateBlob();

  /**
   * @brief Gets EC chains that this node owns from routing information
   * @param routingInfo Routing information containing chain tables
   * @param crEcMapping CR-EC mapping information
   * @return Vector of chain ID and group index pairs that this node owns
   */
  // 返回本机负责的 CR 源链及其组号，编码时用组号推导目标链段。
  std::vector<std::pair<flat::ChainId, uint32_t>> getEcChains(const flat::RoutingInfo &routingInfo,
                                                              const flat::CrEcMappingInfo &crEcMapping);
  // 为校验配对每条本地源链和对应的完整 EC 分片链列表。
  std::vector<std::pair<flat::ChainId, std::vector<flat::ChainId>>> getCrEcChainGroups(
      const flat::RoutingInfo &routingInfo,
      const flat::CrEcMappingInfo &crEcMapping);

  /**
   * @brief Gets GC chains that this node owns from routing information
   * @param routingInfo Routing information containing chain tables
   * @param crEcMapping CR-EC mapping information
   * @return Vector of chain IDs that this node owns for GC operations
   */
  // 由心跳连通节点中目标号最大的目标所在节点负责该链回收。
  std::vector<flat::ChainId> getGcChains(const flat::RoutingInfo &routingInfo,
                                         const flat::CrEcMappingInfo &crEcMapping);

  /**
   * @brief Submits encode tasks for processing
   * @param metas Chunk metadata vector
   * @param crEcMapping CR-EC mapping information
   * @param chainId Chain ID for the tasks
   * @param groupIdx Group index for the tasks
   * @param maxQueue Maximum queue size for task submission
   * @return CoTask that returns the number of tasks actually queued
   */
  // 按最小长度和剩余额度组装任务列表，实际提交由扫描协程逐项执行。
  std::vector<std::shared_ptr<JobInfo>> getEncodeTasks(const storage::ChunkMetaVector &metas,
                                                       const flat::CrEcMappingInfo &crEcMapping,
                                                       flat::ChainId chainId,
                                                       uint32_t groupIdx,
                                                       int maxQueue);

  // 同一转换循环串行执行各轮，只有扫描协程在等待任务结束后才推进逐链时间下界。
  robin_hood::unordered_map<flat::ChainId, EcScanTracker> tracker_;
  // 按源链保存新增量比较基准，当前统计路径未把页尾时间写回此表。
  robin_hood::unordered_map<flat::ChainId, UtcTime> lastTimestamp_;
  // 统一管理四个周期任务的取消令牌和退出等待。
  BackgroundRunner backgroundRunner_;
  // 读写重同步状态和活跃链索引所用的共享存储引擎。
  std::shared_ptr<kv::HybridKvEngine> kvEngine_;
  // 构造时确定的管理请求身份，供更新链和目标等操作使用。
  flat::UserInfo userInfo_;
  // 从管理身份复制组和令牌，仅将用户号替换为存储侧专用值。
  flat::UserInfo storageUserInfo_;
  // 跟踪按源链与块号去重的编码任务，提供取消与批次等待。
  std::shared_ptr<EcExecutor> ecExecutor_;
  // 各恢复步骤共用的 RDMA 池，每个池项容纳一批重建数据。
  std::shared_ptr<net::RDMABufPool> reconstructRdmabufPool_;
  // 以字节为单位在本实例的各条重建链间共享限速额度。
  TokenBucketRateLimiter reconstructLimiter_;
  // 接收带节点号、链号和 Blob 标识的结构化操作事件。
  analytics::StructuredTraceLog<EcWorkerEventTrace> eventTrace_;
};
}  // namespace hf3fs::ec_worker::server
