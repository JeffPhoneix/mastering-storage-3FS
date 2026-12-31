#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <folly/Synchronized.h>
#include <folly/concurrency/AtomicSharedPtr.h>
#include <folly/experimental/coro/Mutex.h>
#include <utility>
#include <vector>

#include "HotData.h"
#include "LeaseInfo.h"
#include "MgmtdData.h"
#include "RoutingInfoRelay.h"
#include "common/monitor/Recorder.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/CoroSynchronized.h"
#include "common/utils/DefaultRetryStrategy.h"
#include "core/app/ServerEnv.h"
#include "core/user/UserStoreEx.h"
#include "fbs/mgmtd/NodeInfo.h"
#include "fbs/mgmtd/PersistentNodeInfo.h"
#include "fbs/mgmtd/RoutingInfo.h"
#include "fdb/FDBRetryStrategy.h"
#include "mgmtd/store/MgmtdStore.h"

namespace hf3fs::mgmtd {
// 服务配置由外层持有，状态只保存引用供请求与后台任务读取。
struct MgmtdConfig;

// 每个分片按客户端编号保存会话及其本地续期进度。
using ClientSessionMap = RHStringHashMap<ClientSession>;

// RecordLatency policy for CoroSynchronized lock-hold monitoring.
// Each <MetricPrefix, Method, Exclusive> combination gets its own set of static recorders,
// initialized thread-safely by the compiler (C++11 magic statics). After init, only addSample
// is called, which is already thread-safe. Zero runtime locking.
// 会话锁守卫析构时按操作名和读写模式统计持锁开销。
template <NameWrapper MetricPrefix>
struct MgmtdCoLockRecorder {
  // Method 标识请求或后台任务，Exclusive 区分独占修改与共享读取。
  template <NameWrapper Method, bool Exclusive>
  static void record(std::chrono::nanoseconds latency) {
    // 每种操作和锁模式只构造一次标签，后续释放锁时复用。
    static auto tags = [] {
      monitor::TagSet t;
      // 以调用方的方法名区分续期、查询和清理等路径。
      t.addTag(monitor::TagKey::kInstance, String(std::string_view(Method)));
      // 同一清理任务的初筛读锁与复查写锁分别计量。
      t.addTag(monitor::TagKey::kTag, Exclusive ? "Exclusive" : "Shared");
      return t;
    }();
    // 以锁类别作为指标前缀，分别记录时长分布、次数和累计占用。
    static monitor::LatencyRecorder lr(fmt::format("MgmtdService.{}.Latency", std::string_view(MetricPrefix)), tags);
    static monitor::CountRecorder cr(fmt::format("MgmtdService.{}.Count", std::string_view(MetricPrefix)), tags);
    static monitor::CountRecorder ur(fmt::format("MgmtdService.{}.Usage", std::string_view(MetricPrefix)), tags);
    // 记录从取得锁到守卫报告之间的时长，不含排队时间。
    lr.addSample(Duration(latency));
    // 每个最终持锁的守卫贡献一次计数。
    cr.addSample(1);
    // 按纳秒累加实际占用，便于比较不同操作的持锁总量。
    ur.addSample(latency.count());
  }
};

// 客户端会话按编号分片，使不同分片的续期可以并行。
class ShardedClientSessionMap {
 public:
  // 每片拥有独立的协程读写锁，锁守卫同时提供表访问权限。
  using Shard = CoroSynchronized<ClientSessionMap, MgmtdCoLockRecorder<"SessionLock">>;
  // 单键定位和全表扫描共用固定的分片数。
  static constexpr size_t kShardCount = 64;
  // 每个分片预留的会话条目数，不限制后续增长。
  static constexpr size_t kInitialShardCapacity = 256;
  // 列举会话时据此预留结果向量，实际条数取决于各分片内容。
  static constexpr size_t kInitialTotalCapacity = kShardCount * kInitialShardCapacity;

  // 构造时一次初始化所有分片及各自的哈希表。
  ShardedClientSessionMap();

  // 续期用客户端编号独占所在分片，版本检查和记录更新在同一锁内完成。
  template <NameWrapper method>
  CoTask<typename Shard::MonitoredLockPtr> coLock(std::string_view clientId) {
    // 先定位分片再等待写锁，同片的清理任务不能同时删除该会话。
    auto lock = co_await coLockShard<method>(shardIndex(clientId));
    // 把锁移交给调用者，早退时也由最终守卫解锁。
    co_return std::move(lock);
  }

  // 单会话查询取得所属分片的共享锁，可与同片其他读者并行。
  template <NameWrapper method>
  CoTask<typename Shard::MonitoredSharedLockPtr> coSharedLock(std::string_view clientId) {
    // 与续期使用相同的哈希规则，等写方完成后再复制协议记录。
    auto lock = co_await coSharedLockShard<method>(shardIndex(clientId));
    // 返回只读守卫，分片内的引用应在释放前使用。
    co_return std::move(lock);
  }

  // 清理任务按分片编号取写锁，在删除前复查候选会话是否已续期。
  template <NameWrapper method>
  CoTask<typename Shard::MonitoredLockPtr> coLockShard(size_t shard) {
    // 调用方传入有效数组下标，操作名只用于归属持锁统计。
    auto lock = co_await shards_[shard].template coLock<method>();
    // 将独占权交给清理或全表重置流程决定释放时机。
    co_return std::move(lock);
  }

  // 列表和超时初筛逐片读取，各片内容可能来自不同时刻。
  template <NameWrapper method>
  CoTask<typename Shard::MonitoredSharedLockPtr> coSharedLockShard(size_t shard) {
    // 等待该片的共享权限，其他分片仍可接受续期。
    auto lock = co_await shards_[shard].template coSharedLock<method>();
    // 调用方扫描完本片即可销毁守卫，无须等整张表遍历完毕。
    co_return std::move(lock);
  }

  // 新任期发布数据后，在解除租约装载标志前清空旧会话。
  template <NameWrapper method>
  CoTask<void> clear() {
    // 保存所有已获得的独占守卫，后续等待期间不放开先前分片。
    std::vector<typename Shard::MonitoredLockPtr> locks;
    // 按固定分片数预留位置，取锁过程中无需扩容。
    locks.reserve(kShardCount);
    // 多片清空按下标递增取锁，避免各自持有不同分片再反向等待。
    for (size_t shard = 0; shard < kShardCount; ++shard) {
      // 让当前分片正在进行的查询或续期先退出。
      auto lock = co_await coLockShard<method>(shard);
      // 延长本片写锁的持有期，直至所有分片都清空。
      locks.emplace_back(std::move(lock));
    }
    // 全部写锁到手后才开始删除，已通过主节点检查但仍在等锁的续期可能在解锁后插入。
    for (auto &lock : locks) {
      // 销毁分片内的会话及其版本和计时记录。
      lock->clear();
    }
    // 离开协程作用域时守卫集合释放各片写锁。
    co_return;
  }

 private:
  // 同一客户端编号始终映射到同一分片，哈希冲突只会共享锁和表。
  static size_t shardIndex(std::string_view clientId) { return StringHash{}(clientId) % kShardCount; }

  // 分片随管理状态常驻，换主只清理表项。
  std::array<Shard, kShardCount> shards_;
};

// 一个管理操作器持有一份状态，供请求处理和后台任务共同访问。
struct MgmtdState {
  // 共享服务环境并借用配置，配置对象需要覆盖状态的整个使用期。
  MgmtdState(std::shared_ptr<core::ServerEnv> env, const MgmtdConfig &config);
  // 后台任务由操作器先行停止，成员再随状态析构释放。
  ~MgmtdState();

  // 通过服务环境取得租约和心跳比较所用的 UTC 时间。
  UtcTime utcNow();
  // 核对请求集群标识，不匹配时通过操作上下文报告错误。
  Result<Void> validateClusterId(const core::ServiceOperation &ctx, std::string_view clusterId);
  // 开启认证时要求令牌有效、用户为管理员且令牌允许写入。
  CoTryTask<void> validateAdmin(const core::ServiceOperation &ctx, const flat::UserInfo &userInfo);
  // 仅返回剩余期限充足且不在装载中的租约，持有者可以是其他节点。
  CoTask<std::optional<flat::MgmtdLeaseInfo>> currentLease(UtcTime now);
  // 从服务身份取本机编号，用于比较租约归属。
  flat::NodeId selfId() const;
  // 为每次事务执行构造独立的重试策略，允许重试提交结果未知的错误。
  kv::FDBRetryStrategy createRetryStrategy();

  // 共享环境为状态提供节点身份、时钟、配置回调和键值引擎。
  const std::shared_ptr<core::ServerEnv> env_;
  // 本机加入主节点路由时使用的运行信息，包含当前配置版本。
  flat::NodeInfo selfNodeInfo_;
  // 申请租约和登记本机时使用的持久字段，修改本机标签时同步更新。
  flat::PersistentNodeInfo selfPersistentNodeInfo_;
  // 请求与后台任务共用服务配置，按需读取可热更新项。
  const MgmtdConfig &config_;

  // 封装管理数据的键值读写，事务由外层操作提供。
  MgmtdStore store_;
  // 按令牌查找用户并验证权限，存储管理员验证还可显式绕过缓存。
  core::UserStoreEx userStore_;

  // 写操作跨协程等待持有此守卫，使读旧值、提交和发布串行完成。
  class WriterMutexGuard {
   public:
    // 接管已取得的锁并借用操作名，从取得锁后开始计时。
    WriterMutexGuard(std::unique_lock<folly::coro::Mutex> mu, std::string_view m)
        : mu_(std::move(mu)),
          method_(m) {}
    // 移动时同时转交解锁责任和计时起点。
    WriterMutexGuard(WriterMutexGuard &&other) = default;
    // 仅最终持有者报告时长，随后由锁成员析构解锁。
    ~WriterMutexGuard();

   private:
    // 独占当前管理状态的写互斥量，等待事务期间仍持有。
    std::unique_lock<folly::coro::Mutex> mu_;
    // 方法名来自编译期模板参数，供析构时标记持锁来源。
    std::string_view method_;
    // 采用单调时间计算写操作占用，避免墙上时钟调整影响统计。
    SteadyTime start_ = SteadyClock::now();
  };

  // 快照写方在锁内读取当前版本，锁外已选好候选项的任务还需复查，例如目标回填会核对重载时刻。
  template <NameWrapper method>
  CoTask<WriterMutexGuard> coScopedLock() {
    // 等待前一写方完成发布，读快照和仅改热字段的心跳不排队。
    auto mu = co_await writerMu_.co_scoped_lock();
    // 返回可移动守卫，由业务作用域决定何时结束本轮写入。
    co_return WriterMutexGuard(std::move(mu), method);
  }

  // ---- RCU-based MgmtdData access ----
  //
  // Readers: call loadData() to atomically load a shared_ptr snapshot.
  //   No lock needed. The returned shared_ptr keeps the data alive.
  //
  // Writers: must hold writerMu_ (via coScopedLock). Then call
  //   rcuUpdateData(handler) which copies the current data, applies the
  //   handler to the copy, and atomically publishes the new version.
  //
  // This eliminates the CoroSynchronized reader/writer lock entirely;
  // readers never block writers and vice versa.

  /// Load a read-only snapshot of MgmtdData. Lock-free for readers.
  // 每次加载固定一份只读数据，旧快照由仍在使用它的读者保活。
  std::shared_ptr<const MgmtdData> loadData() const { return data_.load(); }

  /// Store a new MgmtdData snapshot. Must be called under writerMu_.
  // 持写锁一次替换整份数据，之后加载的读者才能看到本轮修改。
  void storeData(std::shared_ptr<const MgmtdData> newData) { data_.store(std::move(newData)); }

  /// RCU update: copy current data, apply handler, publish new version.
  /// Must be called under writerMu_.
  // 调用方持写锁同步修改副本，回调返回后无条件发布，可能失败的提交应事先完成。
  template <typename Handler>
  void rcuUpdateData(Handler &&handler) {
    // 以锁内最新快照为基础，避免覆盖前一写方刚发布的变动。
    auto oldData = loadData();
    // 复制外层数据，节点表按写时复制分离，链和目标可共享未变结构。
    auto newData = std::make_shared<MgmtdData>(*oldData);
    // 回调仅获得待发布副本的可写引用，不能依靠返回值取消发布。
    handler(*newData);
    // 完成所有关联字段更新后再原子替换，已有读者仍可使用旧版。
    storeData(std::move(newData));
  }

  /// Lease: lives outside MgmtdData so publishing an extension never waits on writerMu_
  /// (a delayed publish falsely demotes the primary). Single writer (the serial
  /// ExtendLease task), lock-free readers.
  // 一次读取租约内容及其装载标志，这次加载与数据快照加载彼此独立。
  std::shared_ptr<const LeaseInfo> loadLease() const { return lease_.load(); }
  // 续租任务发布独立的不可变对象，普通续期不必等待数据写锁。
  void storeLease(LeaseInfo lease) { lease_.store(std::make_shared<const LeaseInfo>(std::move(lease))); }
  // 备用模式或本机被禁用时撤销本地租约，不在此处写入存储。
  void resetLease() {
    // 复制当前槽内容，保持并发读者手里的对象不变。
    auto leaseInfo = *loadLease();
    // 只清除可选租约，下一次取得租约时会按此前无租约处理。
    leaseInfo.lease.reset();
    // 原子发布空租约，让新的主节点检查无法继续放行。
    storeLease(std::move(leaseInfo));
  }

  /// Hot data: updated by heartbeat, lives outside RCU. Protected by writerMu_ for writes,
  /// but reads are lock-free (all fields are atomic).
  // 心跳快路径也会绕过写锁直接更新原子字段，跨字段读取不保证来自同一轮。
  HotData hotData_;

  /// Cache for getRoutingInfo responses.
  /// Lives outside MgmtdData to avoid deep-copy on every rcuUpdateData().
  // 重载先清空缓存再发布数据，仍持旧快照的查询可能回填旧版，读缓存时还要与所持快照比版本。
  mutable RoutingInfoCaches routingInfoCaches_;

  /// What this node answers GetRoutingInfo from while it is not the primary.
  // 从节点用它向主节点确认版本，再回答允许转发确认的非零版本查询。
  RoutingInfoRelay routingInfoRelay_;

  // 续期先从快照取配置和标签，再锁定会话分片，响应中的标签和会话更新并非同一时刻的快照。
  ShardedClientSessionMap clientSessionMap_;

 private:
  // RCU data: readers load atomically, writers copy-modify-store under writerMu_.
  // 写方替换共享指针后，旧数据在最后一份读引用释放时才能回收。
  folly::atomic_shared_ptr<const MgmtdData> data_;

  // Lease slot: single writer (ExtendLease bg task), lock-free readers. See loadLease().
  // 普通续租可直接更新此槽，长事务持有数据写锁时请求方也能看到新期限。
  folly::atomic_shared_ptr<const LeaseInfo> lease_;

  // logical lock for protecting the whole processing of a writer operation
  // during which read-modify-write will be performed on `data_`
  // 串行化本进程的快照写方，跨主节点的失效写入仍须靠事务内租约检查拦截。
  folly::coro::Mutex writerMu_;
};
}  // namespace hf3fs::mgmtd
