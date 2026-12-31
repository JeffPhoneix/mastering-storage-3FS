#pragma once

#include <folly/Likely.h>
#include <folly/Random.h>
#include <folly/ThreadLocal.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <mutex>
#include <optional>

#include "common/net/Network.h"
#include "common/net/Transport.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/RobinHood.h"
#include "common/utils/Shards.h"
#include "common/utils/Status.h"

namespace hf3fs::net {

// 连接协程借用工作线程的执行器、事件循环和 RDMA 运行状态。
class IOWorker;

// A set of transports to the same endpoint for load balancing.
// Only holds *connected* (ready) transports.
// 同一端点的连接按槽位复用，调用方持有出站分片锁时才能改动两套索引。
class TransportSet {
 public:
  // 默认只用零号槽，反向索引初始也只有这一项。
  static constexpr uint32_t kDefaultMaxConnections = 1;

  // Return a transport at the given index (or nullptr if slot is empty).
  // 按零起始槽号取共享引用，调用方还需判断连接是否已失效。
  TransportPtr acquire(uint32_t idx);

  // Add a transport to this set at the given index.
  // If the slot is already occupied by a different transport, the old one is
  // removed from the set and returned so that the caller can dispose of it
  // (otherwise it would be leaked: kept alive in the set but unreachable).
  // 让连接独占指定槽并交回被替换的对象，留给管理器在锁外关闭。
  TransportPtr add(TransportPtr tr, uint32_t idx);

  // Find the first slot in [0, maxConnections) that is empty or holds an
  // invalidated transport. Returns std::nullopt if all slots hold valid transports.
  // 只在当前配置允许的槽位内找空缺，返回值不代表已预订该槽。
  std::optional<uint32_t> findAvailableSlot(uint32_t maxConnections);

  // Remove a transport from this set.
  // 按对象身份摘除，返回值决定管理器是否扣减连接数。
  bool remove(TransportPtr tr);

  // Get all transports.
  // 将成员表借给持锁的巡检、快照和选路代码遍历。
  auto &transports() { return transports_; }

  // Check all transports, remove expired/failed ones.
  // 清除空闲超时或 RDMA 检查失败的成员并报告实际移除数。
  uint32_t checkAll(Duration expiredTime);

  // Drop all transports.
  // 释放本组持有的全部连接引用，其他调用方可能仍持有连接。
  uint32_t dropAll();

 protected:
  // 用连接的共享指针反查所属槽，删除单个节点不会破坏其余节点的迭代器。
  using TransportMap = std::map<TransportPtr, uint32_t>;

  // 保证索引覆盖指定槽号，尚未建连的槽以成员表末尾表示。
  void ensureSize(uint32_t idx);

  // 同步清理槽位后返回下一成员，供批量清理继续遍历。
  TransportMap::iterator erase(TransportMap::iterator it);

 private:
  // 成员表持有连接，失效回调可凭共享指针直接定位节点。
  TransportMap transports_{};
  // 每个槽保存成员表迭代器，空槽不额外持有连接。
  std::vector<TransportMap::iterator> idxToTransport_{kDefaultMaxConnections, transports_.end()};
};

// 线程缓存按完整端点和槽号区分同一服务器的多条连接。
struct TransportCacheKey {
  // 地址列表已排序去重，部分重叠的组仍使用不同缓存项。
  AddressList addr;
  // 槽号只在对应地址组内有意义。
  uint32_t idx;
  // 即使哈希冲突也必须同时匹配组和槽才能复用。
  bool operator==(const TransportCacheKey &o) const { return addr == o.addr && idx == o.idx; }
};

}  // namespace hf3fs::net

// 为线程本地的弱引用表提供与键相等规则对应的哈希。
template <>
struct std::hash<hf3fs::net::TransportCacheKey> {
  // 将组内不同槽号混入同一份地址列表哈希。
  auto operator()(const hf3fs::net::TransportCacheKey &key) const {
    return std::hash<hf3fs::net::AddressList>{}(key.addr) ^ key.idx;
  }
};

namespace hf3fs::net {

// ConnectionManager unifies connection pooling and connection establishment.
// It replaces the old TransportPool + IOWorker getTransport/startConnect flow.
//
// Responsibilities:
//   1. Maintain pools of *ready* (connected) transports keyed by endpoint address group.
//   2. Maintain incoming (server-accepted) transports.
//   3. Provide getOrConnect() for the fire-and-forget sendAsync path (backwards compat).
//   4. Provide acquire() coroutine that guarantees a connected transport.
//   5. Exponential backoff retry on connect failure.
//   6. drop/check connections.
//
// Key invariant: only fully connected transports are stored in the outcome pool.
// During connection establishment, transports live only in the connect coroutine's
// local scope until they are ready, then they are inserted into the pool.
// 每个 IOWorker 的管理器分别维护接入连接、出站就绪连接和正在等待建连的请求。
class ConnectionManager {
 public:
  // 热更新可改变后续选槽、重试预算和故障切换策略。
  struct Config : public ConfigBase<Config> {
    // Max connections per RDMA address group (per address for TCP) for load balancing.
    // 纯 RDMA 组共用槽位，逐地址轮询时各地址独立计数，配置为零仍使用零号槽。
    CONFIG_HOT_UPDATED_ITEM(max_connections, TransportSet::kDefaultMaxConnections);
    // After the first connection to an RDMA address group is established, proactively fill
    // the remaining slots (up to max_connections) in the background. Combined with the
    // slot -> remote-NIC striping this keeps a standby connection per remote NIC, so a
    // NIC failure fails over to an already-established connection instead of paying a
    // reconnect. No effect when max_connections == 1.
    // 控制建连成功后的补槽，关闭后仍可并行握手，但已有健康结果时会丢弃后到的连接。
    CONFIG_HOT_UPDATED_ITEM(prefill_connections, true);
    // Maximum connect timeout per attempt (caps exponential backoff).
    // 限制翻倍后的单地址建连时限和预填失败后的退避间隔。
    CONFIG_HOT_UPDATED_ITEM(connect_retry_max_wait, 30_s);
    // Maximum total time to keep retrying connection establishment for one batch of waiters.
    // 建连循环和预填各自计算重试期限，预填等到目标网卡重新出现后会重算期限。
    CONFIG_HOT_UPDATED_ITEM(connect_retry_max_time, 60_s);

    // ===== Multi-address failover =====
    // An address is "suppressed" for this duration after a failure (connect failure or an
    // RPC-timeout-triggered connection close). Suppression only deprioritizes the address
    // when acquiring a connection for a multi-address endpoint; it never excludes the
    // address entirely, and it has no effect on single-address endpoints.
    // 地址降级和后台建连失败后的整组冷却共用此时长，网卡路径另有配置。
    CONFIG_HOT_UPDATED_ITEM(failover_cooldown, 5_s);
    // Per-address wait slice when acquiring a connection for a multi-address endpoint:
    // if an address cannot produce a ready connection within its slice, move on to the
    // next address. RDMA groups apply this cap only to the first waiter-driven
    // round; later retries use growing per-address budgets, and background work
    // uses the full single-address timeout within its retry budget.
    // 逐地址轮询每轮都用此值，纯 RDMA 多地址组仅在首轮有等待者时使用，分配后还会应用时间片下限。
    CONFIG_HOT_UPDATED_ITEM(failover_slice, 1_s);
  };

  // 借用工作线程提供的配置，并在创建时固定是否记录接入连接的调试信息。
  ConnectionManager(const Config &config, bool logDebugInfo = false)
      : config_(config),
        logDebugInfo_(logDebugInfo) {}

  // 析构释放两类池引用，异步任务应先由工作线程调用 stopAndJoin 收尾。
  ~ConnectionManager();

  // Signal to stop, wake all waiters, and wait for all in-flight async
  // tasks (connectLoop, timeoutTask) to complete.
  // 拒绝新建连并唤醒登记中的调用方，等建连和超时任务退出后才能停事件循环。
  void stopAndJoin();

  // ===== Pool management (for both incoming and connected outgoing transports) =====

  // Add an incoming (server-accepted) transport. [thread-safe]
  // 接收侧先持有连接，事件注册失败由 IOWorker 调用 remove 回滚。
  void addIncome(TransportPtr tr);

  // Publish a connected outgoing transport at the given slot. [thread-safe]
  // If another connect already published a valid transport there, that transport
  // wins and is returned; otherwise `tr` is inserted and returned. Any redundant
  // or displaced transport is invalidated administratively. Returns nullptr and
  // closes `tr` if hot shrink removed the target slot.
  // 调用方须传入已连接的新对象，槽内已有有效连接时返回原成员，槽号超限时返回空。
  TransportPtr addOutcome(TransportPtr tr, uint32_t idx);

  // Remove a transport from the pool. [thread-safe]
  // 按端点是否为空区分接入与出站，重复移除不会重复扣数。
  void remove(TransportPtr tr);

  // Drop all connections.
  // 只有 dropAll 为真才清空出站池，此时 dropIncome 决定是否同时清空接入池。
  void dropConnections(bool dropAll = true, bool dropIncome = false);

  // Drop all connections in any group containing this address.
  // 零地址按接入协议匹配，普通地址会清空所有包含它的出站组。
  void dropConnections(Address addr);

  // Drop outgoing connections in this exact group with a single pool lookup.
  // 用完整组键清空出站连接，避免误删与它共享部分地址的组。
  void dropConnections(const AddressList &endpoint);

  // Check and remove expired/failed connections in any group containing this address.
  // 零地址检查全部接入连接，普通地址检查包含该地址的各组成员。
  void checkConnections(Address addr, Duration expiredTime);

  // Check only this exact outgoing group with a single pool lookup.
  // 仅巡检指定出站组，时长为零时仍检查 RDMA 存活状态。
  void checkConnections(const AddressList &endpoint, Duration expiredTime);

  // 探测任务凭此快照识别原连接，避免把旧连接的失败次数转给替代者。
  struct OutcomeTransportRef {
    // 记录连接实际使用的服务地址，供探测器筛选 RDMA 连接。
    Address addr;
    // 等待探测期间不阻止连接随池清理而释放。
    std::weak_ptr<Transport> transport;
  };

  // Snapshot every valid outgoing transport, including standby slots. [thread-safe]
  // Weak references let idle/drop cleanup release transports before they are used.
  // 逐分片收集包括备用槽在内的有效出站连接，使用前还要复查。
  std::vector<OutcomeTransportRef> snapshotOutcomeTransports();

  // Lock a snapshot reference only if that exact transport remains valid and pooled.
  // Never acquires a replacement or starts a new connection. [thread-safe]
  // 探测前后只认仍在池内的原对象，失效或已移除时返回空。
  TransportPtr acquireOutcomeTransport(const OutcomeTransportRef &ref);

  // ===== Address health (multi-address failover) =====

  // Record a failure on this address (connect failure / RPC-timeout close). [thread-safe]
  // 建连失败或请求超时关闭后，按具体地址记录最近失败时间。
  void markAddressFailure(Address addr);

  // Reset the failure state of this address after a successful connect. [thread-safe]
  // 成功后只清除给定地址的历史，协商用的 TCP 地址需单独恢复。
  void markAddressSuccess(Address addr);

  // An address is suppressed if it failed recently (within failover_cooldown).
  // RDMA negotiation also respects failures of the corresponding TCP address.
  // Suppressed addresses are deprioritized by the multi-address acquire. [thread-safe]
  // 检查地址及其 TCP 协商入口是否在冷却期，供候选排序和后台限流使用。
  bool addressSuppressed(Address addr);

  // ===== Connection acquisition =====

  // Get an existing ready transport for sendAsync path. [thread-safe]
  // Returns a connected transport if one exists, or nullptr.
  // If no ready transport exists, starts a background connect and returns nullptr.
  // The sendAsync path handles nullptr by queuing messages for retry.
  // Optional cache reads can respect failed-address cooldown without waiting.
  // 按传入的完整端点查池，冷却选项只限制未命中后的后台建连，命中可疑路径仍可返回。
  TransportPtr getReady(AddressList addr, IOWorker &ioWorker, bool respectCooldown = false);

  // Acquire a ready (connected) transport. [coroutine, thread-safe]
  // Waits until a connection is established or the timeout expires.
  // On timeout, returns kConnectTimeout error without killing the in-progress connection.
  // TCP retries timeouts and kConnectRetryable. RDMA retries all errors except
  // exhausted TCP negotiation retries, uninitialized devices,
  // or invalid parameters/configuration.
  // Three kConnectRetryable failures end a TCP connect loop with kConnectFailed
  // and the last error's message. Timeouts do not count; a new loop resets the count.
  // Non-retryable failures wake all waiters with the original status.
  // If failFast is set, the waiter is woken with an error as soon as a connect attempt
  // fails instead of waiting for the retry loop (used by the multi-address acquire to
  // move on to the next address immediately).
  // 逐地址轮询用 failFast 尽早换址，普通等待者收到错误后还会查池尝试复用。
  CoTryTask<TransportPtr> acquire(Address addr, IOWorker &ioWorker, Duration timeout, bool failFast = false);

  // Acquire a ready (connected) transport for a multi-address endpoint. [coroutine, thread-safe]
  // All addresses must point to the same server. All-RDMA lists share a canonical
  // sorted address-list pool and connect loop, independent of insertion order.
  // Different groups (including overlapping groups) remain independent; callers
  // must consistently supply the complete group for each server.
  // TCP lists retain per-address pooling. Connection selection order:
  //   1. A ready pooled connection to a non-suppressed address (in canonical order).
  //   2. Round-robin over all addresses (non-suppressed first) with a bounded time
  //      slice per address, until a connection is ready or the timeout expires.
  // Addresses with non-retryable connect failures are not retried within this acquire;
  // if no retryable addresses remain, return the last error immediately.
  // Three TCP kConnectRetryable failures across all addresses end this acquire
  // with kConnectFailed and the last error's message.
  // 同一服务器的纯 RDMA 地址共用池和等待队列，其余多地址逐个取连接，空列表返回 kSendFailed。
  CoTryTask<TransportPtr> acquire(AddressList addrs, IOWorker &ioWorker, Duration timeout);

 private:
  // 工作线程可在失效清理后直接请求补回缺失的 RDMA 路径。
  friend class IOWorker;

  // Per-endpoint connection state for the acquire path.
  // 建连状态只描述当前组是否有循环负责唤醒，池里可以同时已有就绪连接。
  enum class ConnState : uint8_t {
    // 首个排队者或后台请求可取得启动权。
    kIdle,        // No active connect attempt.
    // 同组未命中的请求加入现有循环，首条并行连接发布后仍要等其他尝试收尾才让出启动权。
    kConnecting,  // A connect attempt is in progress.
  };

  // 每次慢路径获取独立持有一份结果，超时不直接取消共享建连。
  struct WaiterEntry {
    // 结果写完后才发信号，获取协程等到信号再读结果。
    folly::coro::Baton baton;
    // 置真只表示某条路径取得了写入权，结果要等 baton 通知后才能读取。
    std::atomic<bool> fulfilled{false};
    // 成功时保留强引用，等待者恢复后仍须检查是否失效。
    TransportPtr transport;
    // 登记前用相对时钟加本次等待预算得到绝对截止点。
    RelativeTime deadline = RelativeTime::zero();
    // 超时或失败由获胜的完成路径填入，成功时保持空值。
    std::optional<Status> error;
    // Wake with an error as soon as a single connect attempt fails (multi-address acquire).
    // 多地址轮询置真，允许单次失败只唤醒这部分等待者。
    bool failFast{false};
  };
  // 状态表、超时协程和调用方共享条目，使任一方退出后其余路径仍能检查完成标志。
  using WaiterEntryPtr = std::shared_ptr<WaiterEntry>;

  // 每个端点在状态分片锁下同时管理建连资格和待通知集合。
  struct AddrState {
    // 新建条目默认空闲，首个启动者在解锁前切换到建连中。
    ConnState state = ConnState::kIdle;
    // 按条目身份删除独立超时的请求，保留同组其他等待者。
    robin_hood::unordered_set<WaiterEntryPtr> waiters;
  };

  // 使用与出站池相同的组键合并并发建连。
  using ConnStateMap = robin_hood::unordered_map<AddressList, AddrState>;

  // 先查就绪池，再在状态锁内复查并登记，以免错过并行建连的首次通知。
  CoTryTask<TransportPtr> acquireEndpoint(AddressList addr,
                                          IOWorker &ioWorker,
                                          Duration timeout,
                                          bool failFast = false);

  // Try to get a ready transport from the outcome pool (non-blocking).
  // The single-argument overload scans all slots starting at a random one and
  // returns the first valid transport (regardless of path health).
  // 从随机槽开始环扫，允许返回路径可疑但尚未失效的连接。
  TransportPtr tryGetReadyFromPool(const AddressList &addr);
  // 按槽先查线程缓存，未命中才锁住对应出站分片。
  TransportPtr tryGetReadyFromPool(const AddressList &addr, uint32_t idx);

  // Like tryGetReadyFromPool(addr), but skips transports whose RDMA path (remote NIC)
  // is currently suppressed. Returns nullptr if no healthy transport is pooled.
  // 跳过远端网卡仍受抑制的连接，给健康路径优先权。
  TransportPtr tryGetReadyHealthy(const AddressList &addr, IOWorker &ioWorker);

  // Whether the address has a slot that is empty or holds an invalidated transport.
  // 检查当前宽度内是否还有可发布新连接的位置。
  bool hasAvailableSlot(const AddressList &addr);

  // Start the background connect loop for the address if none is running.
  // 按组抢占后台建连资格，可要求跳过近期后台失败的 RDMA 组。
  void startConnectIfIdle(const AddressList &addr, IOWorker &ioWorker, bool respectCooldown);

  // If a slot is free, fire a background connect to restore the configured pool width.
  // Address failure cooldown throttles repeated attempts.
  // 有空位且至少一个协商地址未被抑制时尝试启动后台修复。
  void repairPathInBackground(const AddressList &addr, IOWorker &ioWorker);

  // Pick the target slot for a new outgoing connection: prefer the first slot
  // that is empty or holds an invalidated transport; if all slots are valid,
  // fall back to a random slot (doConnect will then reuse the existing transport).
  // 选定本轮复查和发布共用的目标槽，满池时随机挑一条复用。
  uint32_t pickOutcomeSlot(const AddressList &addr);

  // Start the background connect loop for an address.
  // 代表整个地址组执行重试，后台模式允许没有等待者时先尝试一轮。
  CoTask<void> connectLoop(AddressList addr, IOWorker &ioWorker, bool background = false);

  // Fill the remaining empty slots of an RDMA address in the background (see the
  // prefill_connections config). Runs at the tail of connectLoop. Failed slots are
  // retried with exponential backoff within connect_retry_max_time as long as at
  // least one valid connection to the address remains. Explicit device/port absence
  // switches to query-only probing at the IBSocket query-cache interval. At most one
  // prefill runs per address; duplicates return immediately.
  // 并行建连已有成功路径时，把另一条被拒绝的路径交给预填协程处理。
  struct FailedStandby {
    // 远端网卡标识用于恢复空槽与故障路径的对应关系。
    uint64_t remoteNic;
    // 原始失败状态决定延迟重试还是改查远端设备列表。
    Status error;
  };
  // 在已有可用连接的前提下补齐 RDMA 槽，同组只允许一份预填任务。
  CoTask<void> prefillConnections(AddressList addr, IOWorker &ioWorker, std::optional<FailedStandby> failedStandby);

  // Try up to two distinct local ports through one negotiation address. Ready
  // transports are published as they finish while the connect loop owns the round.
  // 经同一协商地址并发尝试本地端口，回传设备查询进度、失败路径和备用连接错误。
  CoTryTask<TransportPtr> connectLocalPorts(const AddressList &endpoint,
                                            Address addr,
                                            IOWorker &ioWorker,
                                            Duration timeout,
                                            uint32_t slot,
                                            bool &rdmaSetupStarted,
                                            RDMAConnectHistory &history,
                                            std::optional<FailedStandby> &failedStandby);

  // 未指定槽时在锁内找空位，传入运行状态时还要复核 RDMA 就绪并登记路径。
  TransportPtr addOutcome(TransportPtr tr, std::optional<uint32_t> slot, IBSocketRuntime *runtime);

  // Try candidate negotiation addresses for slot idx within roundTimeout.
  // connectTimeout is the normal per-address allowance before client-budget clipping.
  // Prefill preserves NIC failures for backoff/probing instead of changing aliases.
  // Returns {transport, true} if newly created, {transport, false} if found in pool.
  // 前台为等待者分配时限，后台主动建连，预填则保留目标网卡的失败信息。
  enum class ConnectMode { Foreground, Background, Prefill };
  // 按轮次预算尝试可变候选列表，结果中的真值表示调用者还需发布连接。
  CoTryTask<std::pair<TransportPtr, bool>> doConnect(const AddressList &addr,
                                                     std::vector<Address> &candidates,
                                                     IOWorker &ioWorker,
                                                     Duration connectTimeout,
                                                     Duration roundTimeout,
                                                     uint32_t idx,
                                                     bool fastFailover = false,
                                                     ConnectMode mode = ConnectMode::Foreground,
                                                     RDMAConnectHistory *history = nullptr,
                                                     std::optional<FailedStandby> *failedStandby = nullptr);

  // Wake all waiters with a successful transport.
  // 可在并行轮次结束前交付首条就绪连接，只有最终通知才释放建连资格。
  void wakeWaitersSuccess(const AddressList &addr, TransportPtr transport, bool roundFinished = true);

  // Wake all waiters with an error.
  // 终止整组等待并移除状态，使后续获取能启动新循环。
  void wakeWaitersError(const AddressList &addr, Status error);

  // Wake (and remove) only the fail-fast waiters with an error.
  // 单轮失败仅摘出要求快速失败的条目，普通等待者可继续重试。
  void wakeFailFastWaiters(const AddressList &addr, const Status &error);

  // Remove a waiter that completed through its own timeout task.
  // 独立超时任务赢得完成权后只摘除自己的条目。
  void removeWaiter(const AddressList &addr, const WaiterEntryPtr &waiter);

 private:
  // 配置由外部持有，生命周期需覆盖所有使用它的协程。
  const Config &config_;

  // ===== Outcome (outgoing) transport pool =====
  // Only holds *connected* transports.
  // 出站和接入各用独立的三十二个互斥分片。
  static constexpr auto kPoolShards = 32u;
  // 完整端点映射到可按槽复用的就绪连接集合。
  using OutcomeMap = robin_hood::unordered_map<AddressList, TransportSet>;
  // 同组发布、清理和共享池查询在同一把分片锁下串行。
  Shards<OutcomeMap, kPoolShards> outcomeShards_;

  // ===== Income (incoming) transport pool =====
  // 接入连接没有出站组键，改用对象地址索引强引用。
  using IncomeMap = robin_hood::unordered_map<void *, TransportPtr>;
  // 接入分片按对象地址加锁，允许同一对端建立多条独立连接。
  Shards<IncomeMap, kPoolShards> incomeShards_;

  // Thread-local cache for fast outcome lookups.
  // 每个线程独立缓存出站连接，避免热路径频繁争用共享池锁。
  struct TransportCache {
    // 记录本线程上次同步的池版本，版本变化时整表失效。
    uint64_t version{0};
    // 弱引用避免空闲清理后缓存继续持有连接。
    robin_hood::unordered_map<TransportCacheKey, std::weak_ptr<Transport>> transports;
  };
  // 同一管理器的各线程分别维护自己的槽位查询结果。
  folly::ThreadLocal<TransportCache> tlsCache_;
  // Administrative removal can leave a valid transport alive in another caller.
  // Invalidate cached membership whenever an outgoing transport is removed.
  // 显式移除和巡检摘除会推进版本，同槽替换的旧成员已失效，缓存命中时另查失效位。
  std::atomic<uint64_t> poolVersion_{0};

  // ===== Connection state for acquire path =====
  // 建连状态、地址健康、重试历史和预填资格分别按此数量分片。
  static constexpr size_t kStateShards = 32u;
  // 保护等待集合与建连状态切换，登记任务计数也在该锁内完成。
  Shards<ConnStateMap, kStateShards> stateShards_;

  // ===== Address health state (multi-address failover) =====
  // 单个协商地址的失败记录独立于整组和网卡路径状态。
  struct AddrHealth {
    // 每次失败累加，成功直接删掉记录，冷却判断只区分是否有失败。
    uint32_t consecutiveFailures{0};
    // 最近失败的相对时钟读数决定冷却终点。
    RelativeTime lastFailure = RelativeTime::zero();
  };
  // 以含协议类型的单地址为键，RDMA 与 TCP 各有一份记录。
  using HealthMap = robin_hood::unordered_map<Address, AddrHealth>;
  // 同一地址的失败刷新、成功清除与冷却读取互斥。
  Shards<HealthMap, kStateShards> healthShards_;

  // Retain RDMA candidate progress across connect loops. Only failed background
  // rounds start the endpoint cooldown.
  // 端点级历史让新循环能避开先前试过的失败组合。
  struct RDMAConnectRetryState {
    // 最后一次保存历史的时间用于判定记录是否过旧。
    RelativeTime historyAt = RelativeTime::zero();
    // 仅后台轮次失败时写入，前台更新不会重启整组冷却。
    std::optional<RelativeTime> backgroundFailureAt;
    // 记录超时网卡和握手失败的本地、远端网卡对。
    RDMAConnectHistory history;
  };
  // 历史过期阈值取十分钟和地址冷却时长的较大值，建连成功可提前清除整组记录。
  static constexpr auto kRDMAConnectHistoryMaxAge = 10_min;
  // 同一完整 RDMA 组跨循环共享候选进度。
  using RDMAConnectRetryMap = robin_hood::unordered_map<AddressList, RDMAConnectRetryState>;
  // 分片锁保护历史复制、失败更新和成功后的删除。
  Shards<RDMAConnectRetryMap, kStateShards> rdmaConnectRetries_;

  // Addresses with prefill or a parallel connect round in progress.
  // 按组记录已取得并行尝试或预填资格的任务。
  using PrefillingSet = robin_hood::unordered_set<AddressList>;
  // 插入成功者负责退出时删除标记，避免同时重复探测同组。
  Shards<PrefillingSet, kStateShards> prefillingShards_;

  // 控制接入对象加入和移除时是否输出文件描述符。
  bool logDebugInfo_{false};

  // ===== Async task lifecycle management =====
  // 停机时置位，供登记路径和后台轮询判断是否停止。
  std::atomic<bool> stopped_{false};
  // 统计已预留的建连循环与超时任务，建连计数覆盖其等待的预填和并行子任务。
  std::atomic<uint32_t> pendingTasks_{0};
};

}  // namespace hf3fs::net
