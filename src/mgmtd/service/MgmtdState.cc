#include "MgmtdState.h"

#include "MgmtdConfig.h"
#include "fbs/mgmtd/NodeConversion.h"
#include "helpers.h"

namespace hf3fs::mgmtd {
namespace {
// 为一个会话分片准备空表，构造后交给该片的协程锁包装器。
ClientSessionMap initClientSessionShard() {
  ClientSessionMap map;
  // 按单片容量预留哈希空间，减少开始接收续期时的扩容。
  map.reserve(ShardedClientSessionMap::kInitialShardCapacity);
  // 返回独立的表，让各片分别拥有自己的会话记录。
  return map;
}

// 利用索引序列逐个就地构造带读写锁的分片。
template <size_t... Indexes>
std::array<ShardedClientSessionMap::Shard, ShardedClientSessionMap::kShardCount> initClientSessionShards(
    std::index_sequence<Indexes...>) {
  // 每个索引触发一次空表初始化，索引值本身不作为客户端键。
  return {((void)Indexes, ShardedClientSessionMap::Shard(initClientSessionShard()))...};
}

// 根据服务环境准备本机取得租约后写入路由的节点信息。
flat::NodeInfo initSelfNodeInfo(core::ServerEnv &env) {
  flat::NodeInfo selfNodeInfo;
  // 使用服务启动时登记的身份和服务地址。
  const auto &appInfo = env.appInfo();
  // 将应用信息复制到节点记录，供路由和持久字段转换使用。
  selfNodeInfo.app = appInfo;
  // 本机以管理节点类型参与租约和节点注册。
  selfNodeInfo.type = flat::NodeType::MGMTD;
  // 预设成为主节点时的路由状态，实际请求准入仍由租约决定。
  selfNodeInfo.status = flat::NodeStatus::PRIMARY_MGMTD;
  // 返回本机记录，尚未写入节点表或持久存储。
  return selfNodeInfo;
}

// 按操作名记录全局写锁持有时长，区别于会话分片的读写锁统计。
void recordWriterLatency(std::string_view method, Duration latency) {
  // Shared by every MgmtdState in the process (tests run several), so the per-method series
  // live in the recorders' own concurrent tag map instead of a map guarded by one writer lock.
  static monitor::LatencyRecorder latencyRecorder("MgmtdService.WriterLatency");
  static monitor::CountRecorder usageRecorder("MgmtdService.WriterUsage");
  // 将写操作名作为标签，区分后台重载与请求更新的耗时。
  auto tags = monitor::instanceTagSet(String(method));
  // 单次持锁时长进入延迟分布。
  latencyRecorder.addSample(latency, tags);
  // 同时按纳秒累计该操作占用写锁的总时长。
  usageRecorder.addSample(latency.count(), tags);
}

}  // namespace

// 构造所有固定分片，单次查询无需再惰性初始化锁。
ShardedClientSessionMap::ShardedClientSessionMap()
    // 生成与数组长度一致的索引序列，确保每片都独立预留容量。
    : shards_(initClientSessionShards(std::make_index_sequence<kShardCount>{})) {}

// 操作器创建状态时先放入可读取的空快照，等待后台首轮续租。
MgmtdState::MgmtdState(std::shared_ptr<core::ServerEnv> env, const MgmtdConfig &config)
    // 接管环境的共享引用，使用户查询及事务可持续访问键值引擎。
    : env_(std::move(env)),
      // 借用服务配置，后续操作可读取更新后的参数。
      config_(config),
      // 用户存储复用环境的键值引擎，并采用服务配置的事务重试和缓存策略。
      userStore_(*env_->kvEngine(), config_.retry_transaction(), config_.user_cache()),
      // 即使尚未取得租约，加载数据也能获得有效对象。
      data_(std::make_shared<const MgmtdData>()),
      // 初始租约槽有对象但不含租约，主节点检查会拒绝请求。
      lease_(std::make_shared<const LeaseInfo>()) {
  // 先准备包含运行状态的完整本机信息。
  selfNodeInfo_ = initSelfNodeInfo(*env_);
  // 提取可持久化字段，供续租和新任期登记本机时使用。
  selfPersistentNodeInfo_ = flat::toPersistentNode(selfNodeInfo_);
}

// 操作器负责停止后台任务，这里只依赖各成员自身的析构。
MgmtdState::~MgmtdState() {}

// 从环境注入的时间源采样，供租约有效性和心跳偏差判断使用。
UtcTime MgmtdState::utcNow() { return env_->utcTimeGenerator()(); }

// 请求处理入口先核对集群归属，防止对其他集群的数据执行操作。
Result<Void> MgmtdState::validateClusterId(const core::ServiceOperation &ctx, std::string_view clusterId) {
  // 请求中的标识必须与本机启动信息逐字相同。
  if (clusterId != env_->appInfo().clusterId) {
    // 将不匹配关联到当前操作并返回专用错误，调用方据此提前结束。
    RETURN_AND_LOG_OP_ERR(ctx, MgmtdCode::kClusterIdMismatch, "Cluster id mismatch");
  }
  // 匹配只确认集群归属，管理员权限和主节点身份另行检查。
  return Void{};
}

// 为需要修改集群状态的管理请求校验令牌持有者和令牌权限。
CoTryTask<void> MgmtdState::validateAdmin(const core::ServiceOperation &ctx, const flat::UserInfo &userInfo) {
  // 服务未开启此项认证时跳过用户查询。
  if (config_.authenticate()) {
    // 由令牌校验结果回填是否为只读派生令牌。
    bool readonly = false;
    // 用请求令牌查询并验证所属用户，管理员标志取自查得的用户属性。
    auto ret = co_await userStore_.getUser(userInfo.token, &readonly);
    // 用户读取或令牌验证失败时原样返回错误，不再检查权限。
    CO_RETURN_ON_ERROR(ret);
    // 普通用户即使拥有可写令牌也不能执行管理操作。
    if (!ret->admin) {
      // 以非管理员错误拒绝本次请求。
      CO_RETURN_AND_LOG_OP_ERR(ctx, MgmtdCode::kNotAdmin, "");
    }
    // 管理员身份也不能把只读令牌提升为写权限。
    if (readonly) {
      // all operations guarded by validateAdmin mutate cluster state
      // 返回相同权限错误并说明受限的是令牌。
      CO_RETURN_AND_LOG_OP_ERR(ctx, MgmtdCode::kNotAdmin, "read-only token cannot perform admin operations");
    }
    XLOG_OP_INFO(ctx, "Act as admin user {}({})", ret->name, ret->uid.toUnderType());
  }
  // 校验通过或关闭本项认证时允许调用方继续后续检查。
  co_return Void{};
}

// 以调用方给出的 UTC 时刻判断本机记录是否可用于当前主节点决策。
CoTask<std::optional<flat::MgmtdLeaseInfo>> MgmtdState::currentLease(UtcTime now) {
  // 保留共享引用，避免并发续租替换槽后本次读取的对象失效。
  auto leasePtr = loadLease();
  const auto &lease = *leasePtr;
  // 本地准入要求剩余租期严格大于安全余量，事务内的 ensureLeaseValid 只在截止时间早于采样时刻时判过期。
  bool canTrustLease =
      lease.lease.has_value() && now + config_.suspicious_lease_interval().asUs() < lease.lease->leaseEnd;
  // 装载期间拒绝新的主节点检查，已通过检查的协程不会因此被取消。
  if (canTrustLease && !lease.bootstrapping) {
    // 返回租约副本，调用方可核对本机身份或取得远端主节点地址。
    co_return lease.lease;
  }
  // 缺失、临近到期或装载未完成均以无可用租约表示。
  co_return std::nullopt;
}

// 读取服务环境的固定节点身份，不依赖可能还未装载的路由。
flat::NodeId MgmtdState::selfId() const {
  // 零是无效节点编号，服务初始化应已分配有效身份。
  assert(env_->appInfo().nodeId != 0);
  // 使用与租约主节点字段相同的编号类型进行比较。
  return flat::NodeId{env_->appInfo().nodeId};
}

// 写操作离开作用域时统计实际持锁时间，包括持锁等待事务的时间。
MgmtdState::WriterMutexGuard::~WriterMutexGuard() {
  // coScopedLock hands the guard out by move. Only the final owner still holds the lock; the
  // moved-from temporaries must stay silent, or each acquisition reports extra near-zero samples.
  // 已转交锁的临时对象直接退出，避免同一次加锁重复计时。
  if (!mu_.owns_lock()) return;
  // 在锁成员自动释放前按操作名报告本轮占用。
  recordWriterLatency(method_, Duration(SteadyClock::now() - start_));
}

// 事务封装每次创建策略时从当前服务配置取得内部重试限制。
kv::FDBRetryStrategy MgmtdState::createRetryStrategy() {
  // 限定事务退避的最大等待时长。
  return kv::FDBRetryStrategy({config_.retry_transaction().max_backoff(),
                               // 单轮内部重试耗尽后由外层读写事务逻辑决定是否新建事务。
                               config_.retry_transaction().max_retry_count(),
                               // 允许重试提交结果未知的事务，因此业务回调可能再次执行。
                               /*retryMaybeCommitted=*/true});
}

}  // namespace hf3fs::mgmtd
