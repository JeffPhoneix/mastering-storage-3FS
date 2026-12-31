#pragma once

#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <unordered_map>
#include <vector>

#include "common/monitor/Sample.h"
#include "meta_cache_directory/common/ControlStore.h"

namespace hf3fs::meta_cache_directory::server {

// One physical table and the CPU state machine that serializes updates to it.
// The table is registered read-only for peers on every local RDMA device, and
// the instance identity must never be reused after losing the private
// registrations. Tests attach an unregistered table instead.
//
// A table serves one or more logical shards (the multi-shard form is a test
// facility: it lets one 512 MiB table back every shard a node hosts). The served
// shards share this state machine, so their buckets alias: a word locked by a
// writer of one shard also locks the same local bucket of its siblings, and the
// published upper bound is the maximum over all of them. That is conservative
// (readers may wait longer and see a larger bound) but never unsafe. Shards of
// one table also share the registration and client-identity budgets. Each shard
// has its own serving identity and can rearm without resetting shared state.
// 一张远程只读的版本表配一套本地写者状态，多个逻辑分片可共享同一组桶。
class DirectoryShard {
 public:
  // Allocates the table, registers it, and builds the state machine. Every
  // served shard initially shares the instance, addresses and memory; later
  // rearming changes only that logical shard's instance identity.
  // 以监听地址和分片清单创建注册内存，两个容量参数限制整张表的新登记及新客户端。
  static Result<std::shared_ptr<DirectoryShard>> create(const net::AddressList &addresses,
                                                        std::vector<uint32_t> shards,
                                                        size_t maxRegistrations = 1000000,
                                                        size_t maxClients = 65536);
  // Attaches an externally owned table (tests); nothing is registered.
  DirectoryShard(std::vector<ShardDescriptor> descriptors,
                 std::span<uint64_t> words,
                 size_t maxRegistrations = 1000000,
                 size_t maxClients = 65536);

  // Immutable snapshots: rearming never changes descriptors already held by callers.
  // 在表锁下复制指定分片的描述符，调用方应已确认该片归本表。
  ShardDescriptor descriptor(uint32_t shard) const;
  // 检查物理表是否包含给定逻辑编号，不判断控制库是否允许读取缓存。
  bool serves(uint32_t shard) const;
  // 为探测和会话操作核对实例，拒绝旧描述符对应的请求。
  Result<Void> checkInstance(uint32_t shard, const Uuid &instanceId) const;
  // The lifecycle must confirm the previous identity's safe retirement first.
  // Keep the MR, published words and all registrations, including in-flight recovery.
  // 退役确认后只换本片实例标识，旧登记仍可由正在执行或后续的扫描收尾。
  ShardDescriptor rearm(uint32_t shard);
  // New admissions use the latest limits; reducing them never evicts existing state.
  // 同步更新两项准入限制，不驱逐已有写者或保留关闭记录的客户端。
  void setLimits(size_t maxRegistrations, size_t maxClients);
  // The CPU-visible words; tests publish into them directly.
  std::span<uint64_t> words() { return words_; }

  // 为一次尝试登记本片的全局桶集合及恢复依据，成功返回前逐桶发布锁定标记。
  Result<Void> begin(uint32_t shard,
                     const Uuid &instanceId,
                     const AttemptId &attempt,
                     std::vector<uint64_t> buckets,
                     const CommitFence &commitFence);
  // upperBound is a definite commit version or a bound obtained from the
  // registration's CommitFence; the caller guarantees its legality. Empty
  // means not committed. A completion names its shard because one attempt may
  // hold one registration per served shard. Distinct finishes with a bound
  // equal to the bucket's current upper bound raise it by one (saturating at
  // INT64_MAX); duplicate finishes are tombstones and never merge again.
  // 先验证当前实例，再按客户端、序号和分片查登记，未命中时只记关闭键，不合并上界。
  Result<Void> finish(const Uuid &instanceId,
                      uint32_t shard,
                      const AttemptId &attempt,
                      std::optional<uint64_t> upperBound);

  // Rotates tombstones, then detaches this shard's possibly expired one-second
  // buckets into a fixed list of identities. Each worker batch checks active,
  // completes Version fences locally and sends only Token fences to FDB.
  // `batch` bounds candidates per FDB batch and registrations per lock hold.
  // All workers are joined.
  // Entries still active at the end (fresh, failed or stopped) are requeued.
  // No active-table scan or persistent recovery cursor is needed.
  // Tombstone generations rotate at least closedRetention apart and are freed
  // outside the mutex. Client cleanup checks at most clientCleanupBatch clients
  // per lock hold and yields between batches. Empty clients are removed after
  // clientIdleRetention.
  // Stop prevents new work, joins in-flight fences and returns kInterrupted.
  // The optional stop flag must outlive this call. One caller per logical shard.
  // 按固定年龄界限恢复一个逻辑分片，返回前等待并发批次并重新索引尚未关闭的登记。
  CoTryTask<void> recover(ControlStore &store,
                          uint32_t shard,
                          Duration staleFor,
                          Duration closedRetention,
                          size_t batch,
                          size_t concurrency = 4,
                          Duration clientIdleRetention = 5_min,
                          const std::atomic<bool> *stopping = nullptr,
                          size_t clientCleanupBatch = 512);

 private:
  // Private state for a bucket with active writers, indexed by local bucket so
  // that served shards aliasing the same word share one entry. The published
  // word is overwritten with LOCKED by begin(), so the safe upper bound must be
  // kept here: seeded from the published word when the bucket becomes active,
  // merged with every finish, and written back when the last writer leaves.
  // 发布字被锁定标记覆盖期间，本地桶保留恢复可读状态所需的信息。
  struct Bucket {
    // 从首次写入前的公开版本起累积安全上界，最后一个写者退出才重新发布。
    uint64_t upperBound = 0;
    // 共表分片在同一本地位置尚未完成的登记数，归零即可移除私有状态。
    uint32_t writers = 0;
  };
  // 每笔活动登记保留正常完成和超龄恢复共用的写入范围与依据。
  struct Registration {
    // 排序去重后的全局编号，保证一次登记对同一桶只增减一次计数。
    std::vector<uint64_t> buckets;  // global bucket ids
    // 记录约定的版本上界或令牌，提交结果未知时据此安全解锁。
    CommitFence commitFence;
    // 首次接纳时的启动时钟时间，重复登记不刷新恢复期限。
    BootTime startedAt{};
  };
  // One attempt may hold at most one registration per logical shard, and
  // closing it covers that shard only; within a client an attempt is its
  // sequence number.
  // 客户端内用序号和逻辑分片共同定位，避免完成一片时误删另一片。
  using AttemptKey = std::pair<uint64_t, uint32_t>;  // (sequence, shard)
  // Sequence numbers only have to be unique, never ordered. Tombstones in
  // either generation reject late begins; duplicate finishes do not renew them.
  // 每个客户端身份独立保存进行中的写入和两代已结束尝试。
  struct Client {
    // 最近一次 begin 或 finish 取得该身份的时间，后台恢复关闭登记不刷新它。
    BootTime lastActivity = BootClock::now();
    // 持有登记正文，恢复索引中的键需要回到这里确认仍有效。
    std::map<AttemptKey, Registration> active;
    // 关闭集合只保存尝试键，足以拦截乱序到达的登记。
    using Closed = std::set<AttemptKey>;
    // 前者接收本代关闭键，后者在下次轮换前继续拦截迟到请求。
    Closed closed, oldClosed;
    // A rotation seals the current generation. Wait a full retention interval
    // from the actual rotation time before discarding it, even after scan delays.
    // 记录实际轮换时间，防止扫描积压后连续淘汰两代。
    BootTime closedRotatedAt = lastActivity;

    // 两代中任一命中均说明本次尝试已结束，无需假设序号有序到达。
    bool isClosed(const AttemptKey &key) const { return closed.contains(key) || oldClosed.contains(key); }
  };
  // 在尝试键前加客户端身份，使跨客户端恢复批次可以唯一定位登记。
  using RegistrationKey = std::pair<Uuid, AttemptKey>;
  // Bucket keys are BootClock times rounded down to seconds. Sets contain
  // identities only; active remains the owner of registration state.
  // 按向下取整的启动时钟秒分组，扫描边界秒还要复查精确时间。
  using ExpiryBuckets = std::map<BootTime, std::set<RegistrationKey>>;
  // 分批轮换关闭记录并按独立空闲期限删除空客户端，停机时在批次之间退出。
  CoTask<void> cleanupClients(BootTime closedCutoff,
                              BootTime clientCutoff,
                              size_t batch,
                              const std::atomic<bool> *stopping);
  // 在锁内摘走本片截至边界秒的全部候选键，登记正文仍留在客户端的活动表中。
  ExpiryBuckets takeExpired(uint32_t shard, BootTime cutoff);
  // 按批重查活动表，只为尚未完成的登记恢复年龄索引。
  void requeueActive(const ExpiryBuckets &expired, size_t batch);
  // 处理一个候选片段，版本上界本地生效，令牌等屏障提交后复核身份。
  CoTryTask<void> recoverBatch(ControlStore &store,
                               std::span<const RegistrationKey> keys,
                               BootTime cutoff,
                               const std::atomic<bool> *stopping);
  // 按并发和批量限制分发不可变键列表，所有协程结束后才返回错误。
  CoTryTask<void> recoverRegistrations(ControlStore &store,
                                       const std::vector<RegistrationKey> &keys,
                                       BootTime cutoff,
                                       size_t batch,
                                       size_t concurrency,
                                       const std::atomic<bool> *stopping);

  // 生产构造入口接管已注册的内存并建立覆盖整表的本地字视图。
  DirectoryShard(net::RDMABuf table,
                 std::vector<ShardDescriptor> descriptors,
                 size_t maxRegistrations,
                 size_t maxClients);

  // 调用者已持表锁，统一校验表布局、请求实例和客户端尝试身份。
  Result<Void> validateLocked(uint32_t shard, const Uuid &instanceId, const AttemptId &attempt) const;
  // 锁外规范化桶集，锁内检查重试、预检全部桶并逐个发布锁定标记。
  Result<Void> beginImpl(uint32_t shard,
                         const Uuid &instanceId,
                         const AttemptId &attempt,
                         std::vector<uint64_t> buckets,
                         const CommitFence &commitFence);
  // 检查可选版本范围，把迟到、重复和正常完成分别归入关闭记录。
  Result<Void> finishImpl(const Uuid &instanceId,
                          uint32_t shard,
                          const AttemptId &attempt,
                          std::optional<uint64_t> upperBound);
  // 持锁复用或创建客户端，达到身份上限仍允许老客户端完成写入。
  Result<Client *> admitClient(const Uuid &clientId);
  // 记住已结束的尝试，重复完成不能延长旧代的保留期。
  void rememberClosed(Client &client, const AttemptKey &key);
  // 在表锁内消费一个有效登记迭代器，正常应答与超龄恢复共用此释放路径。
  void finishLocked(const Uuid &clientId,
                    Client &client,
                    std::map<AttemptKey, Registration>::iterator it,
                    std::optional<uint64_t> upperBound);
  // 按全局编号找到本地桶，首次激活时从公开字保存原上界。
  Bucket &state(uint64_t bucket);
  // 根据剩余写者数发布锁定标记或合并上界，空桶随后释放。
  void publish(uint64_t bucket);
  // 对指定位置做单次原子写入，远程读者不参与本地加锁。
  void publish(uint64_t bucket, uint64_t value);
  // Publishes the private state sizes as gauges; called under mutex_ whenever
  // a client, registration or bucket is added or removed.
  // 构造期间或持锁时采集同一张表的登记、身份和活跃桶数量。
  void reportState() const;

  // Owns the registered table; empty when the words are externally owned.
  // 拥有网络设备注册的缓冲区，最后一个底层引用释放时注销内存。
  net::RDMABuf table_;
  // 按逻辑编号维护实例和远程访问信息，重新装配只修改目标项。
  std::map<uint32_t, ShardDescriptor> descriptors_;
  // 直接指向公开内存的定长视图，下标是去掉分片位的本地桶号。
  const std::span<uint64_t> words_;
  // 全部共表分片合计可接纳的活动登记上限。
  size_t maxRegistrations_;
  // 同一张表可保留的客户端身份上限，含仍有关闭记录的身份。
  size_t maxClients_;
  // Gauge tag of this table: instance = the lowest served shard.
  // 用最小逻辑编号标识物理表，轮换实例不会改变该标签。
  const monitor::TagSet gaugeTag_;
  // 串行化描述符变更、准入、登记和恢复回填，等待数据库期间必须解锁。
  mutable std::mutex mutex_;
  // Per-shard age index, updated together with active under mutex_.
  // 外层按逻辑分片隔离扫描范围，内层按秒查找可能过期的登记键。
  std::map<uint32_t, ExpiryBuckets> expiry_;
  // Client identities with active registrations, retained closed-attempt
  // tombstones or recent activity. maxClients_ limits new admissions; a lowered
  // limit does not evict existing clients. Empty identities are reclaimed after
  // their idle window.
  // 以客户端标识排序，清理协程可在重新加锁后按上次键继续。
  std::map<Uuid, Client> clients_;
  // 已接纳且未关闭的登记总量，单笔覆盖多个桶仍只占一份。
  size_t activeRegistrations_ = 0;                // over all clients; maxRegistrations_ limits new admissions
  // 用本地下标共享写者数和版本上界，最后一个写者离开即删项。
  std::unordered_map<uint64_t, Bucket> buckets_;  // keyed by local bucket
};

}  // namespace hf3fs::meta_cache_directory::server
