#include "DirectoryShard.h"

#include <algorithm>
#include <atomic>
#include <cstring>
#include <folly/ScopeGuard.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/CurrentExecutor.h>
#include <limits>

#include "common/monitor/Recorder.h"

namespace hf3fs::meta_cache_directory::server {
namespace {
// 空指针表示调用方没有提供停止信号，扫描只需观察布尔值而不借它同步表内容。
bool stopRequested(const std::atomic<bool> *stopping) { return stopping && stopping->load(std::memory_order_relaxed); }

// 把登记时间映射到秒级索引位置，过期判定仍使用原始时间。
BootTime expirySlot(BootTime time) {
  // 向下取整使边界秒内的候选一并入选，避免遗漏本秒较早的登记。
  return BootTime(std::chrono::floor<std::chrono::seconds>(time.time_since_epoch()));
}

// Publication must be one lock-free store: a reader may sample the word at any
// time, and a non-lock-free atomic_ref would be a read-modify-write.
// 远程读取可随时发生，编译期要求一次发布无需借助进程内锁。
static_assert(std::atomic_ref<uint64_t>::is_always_lock_free,
              "cache directory public words must be published with a lock-free store");
// 字数组按八字节步进，每个位置都必须满足原子访问的对齐要求。
static_assert(std::atomic_ref<uint64_t>::required_alignment == sizeof(uint64_t),
              "cache directory public words must be naturally aligned");

// 将描述符列表改为按逻辑分片编号查找的有序索引。
std::map<uint32_t, ShardDescriptor> indexDescriptors(std::vector<ShardDescriptor> descriptors) {
  std::map<uint32_t, ShardDescriptor> indexed;
  // 逐项转移地址和远程内存信息，后续按分片取快照或单独换身份。
  for (auto &descriptor : descriptors) indexed.emplace(descriptor.shard, std::move(descriptor));
  // 有序索引的首项也将用作整张表的统计标识。
  return indexed;
}

// Registration traffic of this table, and the stale registrations its recovery
// scan reclaimed from commit fences.
// 按登记调用结果计数，幂等重试成功也计入。
monitor::CountRecorder beginAccepted("meta_cache_directory.server.begin");
// 记录进入表后被拒绝的登记，不包含服务层路由失败。
monitor::CountRecorder beginRejected("meta_cache_directory.server.begin_rejected");
// 完成已关闭的尝试也按成功调用计数。
monitor::CountRecorder finishAccepted("meta_cache_directory.server.finish");
// 统计完成路径的参数、身份或容量错误。
monitor::CountRecorder finishRejected("meta_cache_directory.server.finish_rejected");
// 只在后台实际释放一份活动登记时累加。
monitor::CountRecorder recoveredRegistrations("meta_cache_directory.server.recovered");
// 统计整轮客户端清理耗时，包含批次之间的调度等待。
monitor::LatencyRecorder tombstoneCleanupLatency("meta_cache_directory.server.tombstone_cleanup_latency");
// Private state size, tagged by instance (the lowest served shard): active
// registrations, client identities and buckets with writers (LOCKED words).
// Reported until changed, including zero.
// 记录仍需完成的登记数量，同一登记覆盖多桶只计一次。
monitor::ValueRecorder activeRegistrationsGauge("meta_cache_directory.server.active_registrations",
                                                std::nullopt,
                                                /*resetWhenCollect=*/false,
                                                /*reportZero=*/true);
// 记录所有保留的客户端，包括只剩关闭键的身份。
monitor::ValueRecorder clientsGauge("meta_cache_directory.server.clients",
                                    std::nullopt,
                                    /*resetWhenCollect=*/false,
                                    /*reportZero=*/true);
// 记录本地有写者的桶数，共用同一字的写者不重复计桶。
monitor::ValueRecorder activeBucketsGauge("meta_cache_directory.server.active_buckets",
                                          std::nullopt,
                                          /*resetWhenCollect=*/false,
                                          /*reportZero=*/true);

// 把登记或完成的返回状态归入对应计数器，不改动调用者收到的错误。
Result<Void> counted(monitor::CountRecorder &accepted, monitor::CountRecorder &rejected, Result<Void> result) {
  // 每次调用只更新成功与失败中的一项。
  (result ? accepted : rejected).addSample(1);
  // 保留具体错误码，供服务层写入逐项应答。
  return result;
}

// 为物理表构造稳定标签，避免多片共表时重复上报同一份状态。
monitor::TagSet gaugeTagFor(const std::map<uint32_t, ShardDescriptor> &descriptors) {
  // 有序映射的首键是最小分片号，空映射使用零作兜底。
  const auto lowest = descriptors.empty() ? 0u : descriptors.begin()->first;
  // 将分片号放入实例维度，后续更换实例标识不改变这组统计。
  return monitor::TagSet{{monitor::TagKey::kInstance, std::to_string(lowest)}};
}
}  // namespace

// 服务器为每个物理分组调用一次，创建可供客户端直接读取的版本表。
Result<std::shared_ptr<DirectoryShard>> DirectoryShard::create(const net::AddressList &addresses,
                                                               std::vector<uint32_t> shards,
                                                               size_t maxRegistrations,
                                                               size_t maxClients) {
  // 对分片清单排序，使重复编号相邻。
  std::sort(shards.begin(), shards.end());
  // 同一逻辑编号只生成一份初始描述符。
  shards.erase(std::unique(shards.begin(), shards.end()), shards.end());

  // The served shards and listen addresses come from this process's own
  // configuration, so a bad value is a bug rather than a runtime condition.
  // 缺少服务对象或入口地址属于本机装配错误，直接触发致命检查。
  XLOGF_IF(FATAL, shards.empty() || addresses.empty(), "directory requires a valid shard and RDMA addresses");
  // 逐片核对协议布局上限，越界编号无法由全局桶合法路由。
  for (auto shard : shards) XLOGF_IF(FATAL, shard >= Layout::shardCount(), "cache shard {} is out of range", shard);
  // 检查所有拟发布端点，不能混入只支持普通网络请求的地址。
  for (const auto &address : addresses)
    // 任一地址不支持远程内存访问都违反建表前提。
    XLOGF_IF(FATAL, !address.isRDMA(), "directory requires RDMA addresses, got {}", address);
  // 本机没有可注册设备时向启动流程返回设备缺失错误。
  if (net::IBDevice::all().empty()) return makeError(RPCCode::kIBDeviceNotFound);

  // 按协议固定字节数分配内存，并在本机设备上授予远端读取权限。
  net::RDMABuf table = net::RDMABuf::allocate(Layout::shardBytes(), net::RDMABuf::kRemoteReadFlags);
  // 分配或注册未取得有效缓冲区时按内存不足返回，不发布描述符。
  if (!table) return makeError(StatusCode::kNotEnoughMemory, "cannot allocate cache directory table");
  // RDMABuf::allocate uses memalign, which does not zero memory; the public
  // words must start as version 0.
  // 在生成任何远程描述符之前把所有桶置为初始上界零。
  std::memset(table.ptr(), 0, Layout::shardBytes());

  // Served shards share a table and start with the same identity. Each logical
  // shard can later change its identity without resetting the shared state.
  // 收集同一张表对应的各逻辑分片描述符。
  std::vector<ShardDescriptor> descriptors;
  // 整组初始共用一个随机实例标识，仍需用分片号区分登记。
  const auto instance = Uuid::random();
  // 每个逻辑分片的控制记录都要能独立描述这张表。
  for (auto shard : shards) {
    ShardDescriptor descriptor;
    // 绑定本次建表身份，进程重建后旧请求不能沿用此前的实例。
    descriptor.instanceId = instance;
    // 保留逻辑编号供远程端检查桶的分片归属。
    descriptor.shard = shard;
    // 复制实际监听端点，客户端据此分组发送请求。
    descriptor.addresses.assign(addresses.begin(), addresses.end());
    // 导出内存地址、长度和设备访问密钥，底层缓冲区仍由本表持有。
    descriptor.memory = table.toRemoteBuf();
    // 声明支持提交值缓存，写入方还需核对每个分片的读取许可。
    descriptor.commitValueCache = true;
    // 在交给控制循环前检查格式、实例、内存对齐、大小和地址等约束。
    descriptor.check();
    // 保存该片描述符，下一片仍指向同一块内存。
    descriptors.push_back(std::move(descriptor));
  }

  // The constructor is private so tests must go through the public factories.
  // 将表和描述符一并交给共享对象，由请求服务和各片生命周期共同持有。
  return std::shared_ptr<DirectoryShard>(
      new DirectoryShard(std::move(table), std::move(descriptors), maxRegistrations, maxClients));
}

// 接管已成功注册的内存，用同一块存储建立本地版本字视图。
DirectoryShard::DirectoryShard(net::RDMABuf table,
                               std::vector<ShardDescriptor> descriptors,
                               size_t maxRegistrations,
                               size_t maxClients)
    // 先取得缓冲区所有权，后续视图直接引用它。
    : table_(std::move(table)),
      // 为请求校验和单片重新安装建立按编号查找的索引。
      descriptors_(indexDescriptors(std::move(descriptors))),
      // 按八字节版本字解释内存，元素数量固定为一片的桶数。
      words_{reinterpret_cast<uint64_t *>(table_.ptr()), Layout::bucketsPerShard()},
      // 保存所有分片共用的活动登记配额。
      maxRegistrations_(maxRegistrations),
      // 客户端配额单独计算，避免大量空身份挤占内存。
      maxClients_(maxClients),
      // 统计标签只在构造时生成一次。
      gaugeTag_(gaugeTagFor(descriptors_)) {
  // 对象尚未共享，此时可直接上报初始空表状态。
  reportState();
}

DirectoryShard::DirectoryShard(std::vector<ShardDescriptor> descriptors,
                               std::span<uint64_t> words,
                               size_t maxRegistrations,
                               size_t maxClients)
    : descriptors_(indexDescriptors(std::move(descriptors))),
      words_(words),
      maxRegistrations_(maxRegistrations),
      maxClients_(maxClients),
      gaugeTag_(gaugeTagFor(descriptors_)) {
  reportState();
}

// 在状态稳定时发布整表规模，多个逻辑分片共用这组数值。
void DirectoryShard::reportState() const {
  // 统计仍未通过完成通知或恢复关闭的登记。
  activeRegistrationsGauge.set(static_cast<int64_t>(activeRegistrations_), gaugeTag_);
  // 即使没有活跃写入，保留关闭记录的客户端也占用身份名额。
  clientsGauge.set(static_cast<int64_t>(clients_.size()), gaugeTag_);
  // 以本地桶索引大小统计有写者的公开字数。
  activeBucketsGauge.set(static_cast<int64_t>(buckets_.size()), gaugeTag_);
}

// 为生命周期提供按值复制的分片描述符，后续换身份不影响已取快照。
ShardDescriptor DirectoryShard::descriptor(uint32_t shard) const {
  // 与重新安装共用表锁，复制期间实例标识不会被替换。
  std::lock_guard lock(mutex_);
  // 只查指定逻辑编号，不从共表的其他分片借用描述符。
  auto it = descriptors_.find(shard);
  // 内部调用者必须传入本表负责的编号，找不到说明装配不一致。
  XLOGF_IF(FATAL, it == descriptors_.end(), "cache shard {} is not served by this directory instance", shard);
  // 在释放锁前完成副本构造，调用方可以跨异步操作保留它。
  return it->second;
}

// 恢复入口用此方法拒绝对未托管分片的扫描。
bool DirectoryShard::serves(uint32_t shard) const {
  // 按描述符访问约定持锁检查本表覆盖范围。
  std::lock_guard lock(mutex_);
  // 只返回编号是否存在，不检查当前控制模式。
  return descriptors_.contains(shard);
}

// 探测和读会话共用本地身份核对，不要求提供写入尝试。
Result<Void> DirectoryShard::checkInstance(uint32_t shard, const Uuid &instanceId) const {
  // 与换身份互斥，检查结论仅对应本次持锁期间的描述符。
  std::lock_guard lock(mutex_);
  // 同一张表内的不同逻辑分片可能已经分别轮换身份。
  auto it = descriptors_.find(shard);
  // 未托管或实例已变更都不能认可传入的描述符。
  if (it == descriptors_.end() || it->second.instanceId != instanceId)
    // 此接口返回参数错误，写入准入路径对旧实例另用请求拒绝。
    return makeError(StatusCode::kInvalidArg, "cache directory instance mismatch");
  // 匹配只证明本地身份一致，节点健康由探测入口另查。
  return Void{};
}

// 生命周期已确认原候选退役，此处生成下一轮安装所用的描述符。
ShardDescriptor DirectoryShard::rearm(uint32_t shard) {
  // 与登记和完成共用表锁，换代后旧实例的 finish 会被拒绝，遗留登记由扫描收尾。
  std::lock_guard lock(mutex_);
  // 仅定位本次重新安装的逻辑分片。
  auto it = descriptors_.find(shard);
  // 未托管的编号不能通过重新安装临时加入物理表。
  XLOGF_IF(FATAL, it == descriptors_.end(), "cache shard {} is not served by this directory table", shard);
  // 替换身份而保留地址、版本字及活动登记，其他共表分片继续工作。
  it->second.instanceId = Uuid::random();
  // 返回新快照供控制循环固定本轮候选。
  return it->second;
}

// 控制循环把最新整表容量同步给后续准入检查。
void DirectoryShard::setLimits(size_t maxRegistrations, size_t maxClients) {
  // 零容量违反配置正值约束，不能当作暂停服务的开关。
  XLOGF_IF(FATAL, !maxRegistrations || !maxClients, "directory limits must be positive");
  // 与准入共用表锁，使两个限制在同一次检查中一致生效。
  std::lock_guard lock(mutex_);
  // 只修改新登记的门槛，已有计数即使超限仍可完成。
  maxRegistrations_ = maxRegistrations;
  // 既有客户端可继续使用原记录，新身份才检查该上限。
  maxClients_ = maxClients;
}

// 登记和完成持锁后共用此校验，防止换代请求修改当前表。
Result<Void> DirectoryShard::validateLocked(uint32_t shard, const Uuid &instanceId, const AttemptId &attempt) const {
  // 完全没有描述符表明本地装配无效。
  if (descriptors_.empty()) return makeError(StatusCode::kInvalidConfig, "invalid directory shard");
  // 以请求分片选择预期实例，不能仅比较组内共享的初始身份。
  auto descriptor = descriptors_.find(shard);
  // 编号不属于已装配的表时报告请求参数错误。
  if (descriptor == descriptors_.end()) return makeError(StatusCode::kInvalidArg, "bucket outside directory shard");
  // 校验非零身份、完整字视图、原子对齐及两项容量，防止越界或非法发布。
  if (descriptor->second.instanceId == Uuid::zero() || !words_.data() || words_.size() != Layout::bucketsPerShard() ||
      reinterpret_cast<uintptr_t>(words_.data()) % std::atomic_ref<uint64_t>::required_alignment ||
      !maxRegistrations_ || !maxClients_) {
    // 表自身不可用时报告配置错误，不继续接纳客户端。
    return makeError(StatusCode::kInvalidConfig, "invalid directory shard");
  }
  // 客户端可能仍持有重新安装前取得的描述符。
  if (instanceId != descriptor->second.instanceId)
    // 拒绝旧实例写请求，遗留登记仍可由后台按原恢复依据处理。
    return makeError(RPCCode::kRequestRefused, "directory instance mismatch");
  // 客户端标识和尝试序号都必须非零，才能构造可去重的登记键。
  if (!attempt.valid()) return makeError(StatusCode::kInvalidArg, "invalid attempt identity");
  // 调用者仍持有表锁，可以继续查询和修改登记。
  return Void{};
}

// 持锁取得客户端状态，乱序先到的完成请求也需要身份来保存关闭键。
Result<DirectoryShard::Client *> DirectoryShard::admitClient(const Uuid &clientId) {
  // 先复用旧身份，避免缩容时阻止已有写者收尾。
  auto it = clients_.find(clientId);
  // 只有首次出现的客户端需要占用新名额。
  if (it == clients_.end()) {
    // 保留关闭键或尚未空闲到期的身份也计入总数。
    if (clients_.size() >= maxClients_)
      // 身份耗尽时直接返回容量错误，不丢弃其他客户端的去重记录。
      return makeError(StatusCode::kTooManyTokens, "directory client identity capacity exhausted");
    // 创建空活动表和两代关闭集合，初始化轮换时间。
    it = clients_.emplace(clientId, Client{}).first;
    // 身份数量已变，即使后续登记被拒也要更新统计。
    reportState();
  }
  // 每次成功取得身份就刷新空闲时间，包括重复请求。
  it->second.lastActivity = BootClock::now();
  // 返回仅供当前持锁路径使用的客户端指针。
  return &it->second;
}

// 记下某片尝试已结束，阻止先完成后到达的登记重新加锁。
void DirectoryShard::rememberClosed(Client &client, const AttemptKey &key) {
  // A duplicate finish must not move an old tombstone into the current generation.
  // 已在旧代的键不续期，当代重复键由集合自然去重。
  if (!client.oldClosed.contains(key)) client.closed.insert(key);
}

// 取得本地桶私有状态，首次激活前保存尚未被锁定标记覆盖的版本。
DirectoryShard::Bucket &DirectoryShard::state(uint64_t bucket) {
  // Private state is per local bucket: served shards alias the same word, so
  // they must also share one writer count and one upper bound.
  // 去掉全局编号的分片位，使映射到同一公开字的请求共用计数。
  const auto local = Layout::localBucket(bucket);
  // 尝试建立零写者的临时条目，已活跃的桶保留原状态。
  auto [it, inserted] = buckets_.try_emplace(local);
  // 只有新条目需要读取公开字，已有写者时公开内容只是锁定标记。
  if (inserted) {
    // 原子读取最近一次发布的上界，异常值由整批预检处理。
    it->second.upperBound = std::atomic_ref<uint64_t>(words_[local]).load(std::memory_order_acquire);
  }
  // 返回锁内引用，后续登记预检和计数操作都在同一临界区完成。
  return it->second;
}

// 将一个锁定标记或安全版本写入远端可读的位置。
void DirectoryShard::publish(uint64_t bucket, uint64_t value) {
  // Atomic aligned publication and the RPC response order are necessary. The
  // deployment must also guarantee CPU-store visibility and non-tearing RDMA
  // reads on its NIC/PCIe platform; the C++ memory model alone cannot prove it.
  // 按本地下标做一次释放存储，远端能否无撕裂地读到还依赖部署平台。
  std::atomic_ref<uint64_t>(words_[Layout::localBucket(bucket)]).store(value, std::memory_order_release);
}

// 完成一名写者后按剩余计数决定该桶能否恢复可读。
void DirectoryShard::publish(uint64_t bucket) {
  // 取所有共表分片共同使用的本地位置。
  const auto local = Layout::localBucket(bucket);
  // 完成路径只处理已有登记，因此必须存在对应私有状态。
  const auto &current = buckets_.at(local);
  // 尚有任何写者时继续锁定，最后一名退出才公开累积的安全上界。
  publish(bucket, current.writers ? kLocked : current.upperBound);
  // 公开字已承接上界后回收空闲私有条目。
  if (!current.writers) buckets_.erase(local);
}

// 服务按项调用登记入口，返回值同时供统计和批量应答使用。
Result<Void> DirectoryShard::begin(uint32_t shard,
                                   const Uuid &instanceId,
                                   const AttemptId &attempt,
                                   std::vector<uint64_t> buckets,
                                   const CommitFence &commitFence) {
  // 转移可排序的桶列表，由实际准入结果决定本次调用的计数。
  return counted(beginAccepted, beginRejected, beginImpl(shard, instanceId, attempt, std::move(buckets), commitFence));
}

// 先在锁外验证并规范化请求，再持锁一次性检查登记条件和发布写者状态。
Result<Void> DirectoryShard::beginImpl(uint32_t shard,
                                       const Uuid &instanceId,
                                       const AttemptId &attempt,
                                       std::vector<uint64_t> buckets,
                                       const CommitFence &commitFence) {
  // 只接受范围合法的令牌或正的版本上界，确保失去完成通知后仍有恢复依据。
  RETURN_ON_ERROR(commitFence.validate());
  // 无桶可锁的登记没有写入范围，直接拒绝。
  if (buckets.empty()) return makeError(StatusCode::kInvalidArg, "empty registration");
  // Validate the requested logical shard, not just agreement among its buckets:
  // different shards may share the same table and initial instance identity.
  // 先验证请求分片编号在协议布局内，避免共表掩盖错误路由。
  if (shard >= Layout::shardCount()) return makeError(StatusCode::kInvalidArg, "invalid directory shard");
  // 逐个核对全局桶号，任何一项失败都不进入准入阶段。
  for (auto bucket : buckets)
    // 桶既不能越过全局上限，也不能落在请求指定片之外。
    if (bucket >= Layout::bucketCount() || Layout::shardFor(bucket) != shard)
      // 即便两个分片共享内存，也不允许一次登记跨越它们。
      return makeError(StatusCode::kInvalidArg, "bucket does not belong to requested shard");
  // 按全局编号排序，使不同排列的重发请求可直接比较。
  std::sort(buckets.begin(), buckets.end());
  // 相同桶只保留一次，完成时也只会释放一个写者计数。
  buckets.erase(std::unique(buckets.begin(), buckets.end()), buckets.end());

  // One attempt may hold one registration per shard; a transaction that touches
  // several shards of this instance registers once for each of them.
  // 同一客户端下用尝试序号和分片号区分独立完成的登记。
  const AttemptKey key{attempt.sequence, shard};
  // 从身份复核直到所有桶发布都持表锁，避免完成或扫描看到半份登记。
  std::lock_guard lock(mutex_);
  // 复核当前实例及表布局，防止锁外整理期间发生换代。
  RETURN_ON_ERROR(validateLocked(shard, instanceId, attempt));
  // 在身份对应的活动表中检查重试，必要时先创建客户端记录。
  auto client = admitClient(attempt.clientId);
  // 客户端配额不足时尚未修改任何桶。
  RETURN_ON_ERROR(client);
  // 同键仍活动说明可能是应答丢失后的重发。
  if (auto it = (*client)->active.find(key); it != (*client)->active.end()) {
    // 同一尝试必须绑定同一规范化桶集和恢复依据。
    if (it->second.buckets != buckets || it->second.commitFence != commitFence)
      // 重发内容冲突时保留原登记，拒绝覆盖。
      return makeError(StatusCode::kInvalidArg, "attempt already binds another registration");
    // A retried begin re-confirms LOCKED visibility without recounting.
    // 重发锁定标记，保留原写者数和首次登记时间，即使客户端的空闲计时已刷新。
    for (auto bucket : buckets) publish(bucket, kLocked);
    // 已有登记在容量缩减后仍能幂等确认。
    return Void{};
  }
  // Only attempts that were actually closed are rejected; a begin that merely
  // arrives out of order is still admitted.
  // 只拒绝两代中确实已结束的键，序号较小不能单独证明过期。
  if ((*client)->isClosed(key)) return makeError(RPCCode::kRequestRefused, "attempt is already closed");
  // 新尝试才检查所有共表分片累计的登记数。
  if (activeRegistrations_ >= maxRegistrations_)
    // 配额不足时保留已接纳的客户端身份，但不会建立活动登记。
    return makeError(RPCCode::kRequestRefused, "directory registration capacity reached");

  // Validate and seed the complete batch before changing any writer count.
  // state() seeds a new bucket from the published word, so the bound is read
  // once. A rejected batch changes no writer count and no registration; the
  // private entries it seeded for otherwise idle buckets are dropped again so
  // that rejections cannot accumulate state.
  // 为预检失败准备回滚，只撤销尚未增加写者的临时桶状态。
  auto seeded = [&](Result<Void> error) {
    // 遍历整份请求，兼容预检在任一位置提前中止。
    for (auto bucket : buckets) {
      // 用相同的本地编号找到可能刚创建的条目。
      auto it = buckets_.find(Layout::localBucket(bucket));
      // 未预检的桶可能不存在，其他登记仍占用的桶必须保留。
      if (it != buckets_.end() && it->second.writers == 0) buckets_.erase(it);
    }
    // 清理完临时状态后返回触发回滚的原始错误。
    return error;
  };
  // 先确保全部桶都可加入写者，再统一修改计数。
  for (auto bucket : buckets) {
    // 首次使用从公开字取上界，已有写者则沿用锁内私有上界。
    auto &current = state(bucket);
    // 私有上界必须是合法版本，不能把公开锁定标记当成历史版本。
    if (!isCacheVersion(current.upperBound))
      // 发现无法解释的公开字时撤销临时条目并报告数据损坏。
      return seeded(makeError(StatusCode::kDataCorruption, "public bucket has no matching private state"));
    // 在增加计数前防止无符号溢出把仍有写者的桶误判为空闲。
    if (current.writers == std::numeric_limits<uint32_t>::max())
      // 计数饱和时拒绝整笔登记，其他桶也不新增写者。
      return seeded(makeError(RPCCode::kRequestRefused, "bucket writer count exhausted"));
  }

  // 预检全部通过后移交桶集，连同恢复依据和首次接纳时间保存到活动表。
  const auto &registration =
      (*client)->active.emplace(key, Registration{std::move(buckets), commitFence, BootClock::now()}).first->second;
  // 同步按逻辑分片和起始秒登记恢复键，后台无需扫描整张活动表。
  expiry_[shard][expirySlot(registration.startedAt)].emplace(attempt.clientId, key);
  // 一次尝试在本片只占一个登记名额，与桶数无关。
  ++activeRegistrations_;
  // 表锁串行化本地修改，远端可在逐桶发布期间读到部分桶已锁、其余桶尚未锁的状态。
  for (auto bucket : registration.buckets) {
    // 共表其他分片若占用同一位置，计数会在原值上继续增加。
    ++buckets_.at(Layout::localBucket(bucket)).writers;
    // 客户端校验读到该标记时不能使用缓存候选。
    publish(bucket, kLocked);
  }
  // 所有桶都完成发布后更新表级统计。
  reportState();
  // 写端等各片登记成功后还会复查许可，过期则放弃提交并发送空上界的完成通知。
  return Void{};
}

// 正常完成和后台恢复都在表锁内消费仍有效的登记，确保每笔只释放一次。
void DirectoryShard::finishLocked(const Uuid &clientId,
                                  Client &client,
                                  std::map<AttemptKey, Registration>::iterator it,
                                  std::optional<uint64_t> upperBound) {
  // Merge the bound first, then release this attempt's single count.
  // 遍历登记保存的规范化桶集，逐桶合并版本并交还一份计数。
  for (auto bucket : it->second.buckets) {
    // 从共享本地位置取状态，其他分片可能仍有写者。
    auto &current = buckets_.at(Layout::localBucket(bucket));
    // 确认未提交时上界为空，直接保留当前历史版本。
    if (upperBound) {
      // 较新的提交或恢复上界必须覆盖旧值，较小值不能让版本倒退。
      if (*upperBound > current.upperBound) {
        // 先在私有状态中保存较大值，暂不让读者绕过其他写者。
        current.upperBound = *upperBound;
      // 上界相等且未达最大合法版本时再加一，同一屏障恢复同桶的两份登记也适用。
      } else if (*upperBound == current.upperBound && current.upperBound < kVersionLimit - 1) {
        // Different transactions can share one FDB commit version. Neither
        // mutation payload is a snapshot of their combined effects, so reject
        // candidates tagged with that version once both registrations finish.
        // Saturate at the largest legal word; direct commit-value candidates
        // at that version are forbidden, while real snapshots remain usable.
        // 例如两份登记都报 80，桶上界从 79 升到 80 再升到 81，读版本 80 就会被判旧。
        ++current.upperBound;
      }
    }
    // 每份登记对一个去重后的桶只释放一名写者。
    --current.writers;
    // 根据剩余计数维持锁定或发布最终上界，并在空闲时移除私有桶。
    publish(bucket);
  }
  // 按登记键中的逻辑分片选择年龄索引，共表其他片的索引不变。
  auto &index = expiry_[it->first.second];
  // 用最初登记的秒槽定位候选，不能以完成时刻删除。
  auto slot = index.find(expirySlot(it->second.startedAt));
  // 恢复任务可能已经摘走这一秒的集合，此时无需操作其快照。
  if (slot != index.end()) {
    // 只删除当前客户端在该片的尝试，其他同秒登记继续待查。
    slot->second.erase({clientId, it->first});
    // 清除不再包含候选的秒槽，避免索引随时间空增长。
    if (slot->second.empty()) index.erase(slot);
  }
  // A detached bucket belongs to recover(); finish never touches that snapshot.
  // 在活动迭代器失效之前记下已关闭键，阻止迟到登记重开。
  rememberClosed(client, it->first);
  // 删除登记正文，此后的重复完成不会再次合并版本。
  client.active.erase(it);
  // 把一份整表登记配额归还给后续写入。
  --activeRegistrations_;
}

// 服务传入客户端报告的完成结果，此入口按调用统计成功或拒绝。
Result<Void> DirectoryShard::finish(const Uuid &instanceId,
                                    uint32_t shard,
                                    const AttemptId &attempt,
                                    std::optional<uint64_t> upperBound) {
  // 透传可选版本上界，重复完成也按实际返回状态计数。
  return counted(finishAccepted, finishRejected, finishImpl(instanceId, shard, attempt, upperBound));
}

// 定位本片的一次尝试，处理正常完成、重发以及完成先于登记到达的情况。
Result<Void> DirectoryShard::finishImpl(const Uuid &instanceId,
                                        uint32_t shard,
                                        const AttemptId &attempt,
                                        std::optional<uint64_t> upperBound) {
  // 非空值必须可编码成公开版本，不能传入锁定标记。
  if (upperBound && !isCacheVersion(*upperBound))
    // 无法发布的上界直接拒绝，原活动登记仍可由扫描恢复。
    return makeError(StatusCode::kInvalidArg, "invalid version upper bound");
  // 以与登记时相同的序号和分片号定位完成对象。
  const AttemptKey key{attempt.sequence, shard};
  // 与登记和恢复共用一把锁，使查找和释放之间不会被另一条路径抢先关闭。
  std::lock_guard lock(mutex_);
  // 换代后不允许旧实例的完成请求修改当前表。
  RETURN_ON_ERROR(validateLocked(shard, instanceId, attempt));
  // 即使还没收到登记，也要取得客户端状态保存先到的关闭键。
  auto client = admitClient(attempt.clientId);
  // 无法保存身份时返回错误，不能谎报已记录关闭。
  RETURN_ON_ERROR(client);
  // 只在该客户端的活动登记中查找本片尝试。
  auto it = (*client)->active.find(key);
  // 未命中可能是重复完成、恢复已完成或原登记尚未到达。
  if (it == (*client)->active.end()) {
    // Unknown or already closed: close the attempt so a late begin cannot
    // reopen it, and answer idempotently. A finish may overtake its begin.
    // 即使 finish 抢在 begin 前到达，只要关闭键还在任一代集合中，迟到的 begin 就会被拒绝。
    rememberClosed(**client, key);
    // 没有活动写者可释放时也幂等应答，不合并传来的上界。
    return Void{};
  }
  // 仍活动时才允许合并上界并从活动表和年龄索引移除。
  finishLocked(attempt.clientId, **client, it, upperBound);
  // 在同一临界区记录释放后的登记和桶数量。
  reportState();
  // 该登记已关闭，桶是否可读还取决于其他写者。
  return Void{};
}

// 每轮按固定时间边界清理客户端并恢复指定片超龄登记，结束前回填未完成项。
CoTryTask<void> DirectoryShard::recover(ControlStore &store,
                                        uint32_t shard,
                                        Duration staleFor,
                                        Duration closedRetention,
                                        size_t batch,
                                        size_t concurrency,
                                        Duration clientIdleRetention,
                                        const std::atomic<bool> *stopping,
                                        size_t clientCleanupBatch) {
  // 保留时间不能为负，两个批量和并发数必须非零才能推进扫描。
  if (staleFor < 0_ns || closedRetention < 0_ns || clientIdleRetention < 0_ns || !batch || !concurrency ||
      !clientCleanupBatch)
    // 参数非法时直接返回，尚未摘取任何候选。
    co_return makeError(StatusCode::kInvalidArg);
  // 限制扫描范围在本表托管的逻辑分片内。
  if (!serves(shard)) co_return makeError(StatusCode::kInvalidArg, "cache shard is not served by this directory table");

  // 停止已开始时不再进入客户端清理。
  if (stopRequested(stopping)) co_return makeError(StatusCode::kInterrupted);
  // 取同一时间基准，避免扫描越久越多新登记被纳入本轮。
  const auto now = BootClock::now();
  // 首次登记时刻不晚于此界限的记录才允许恢复。
  const auto cutoff = now - std::chrono::nanoseconds(staleFor);
  // 用关闭保留期和身份空闲期分别计算两条界限，按客户端批量分段清理。
  co_await cleanupClients(now - std::chrono::nanoseconds(closedRetention),
                          now - std::chrono::nanoseconds(clientIdleRetention),
                          clientCleanupBatch,
                          stopping);
  // 清理可能多次让出执行权，回来后先检查是否需要中断。
  if (stopRequested(stopping)) co_return makeError(StatusCode::kInterrupted);

  // 只在摘取本片到期秒槽时持表锁，后续列表整理放在锁外。
  auto expired = takeExpired(shard, cutoff);
  // Anything still active at exit (fresh, failed or stopped) remains recoverable.
  // 所有出口均重查仍活动的登记，含屏障失败、边界秒未过期和停止中断。
  SCOPE_EXIT { requeueActive(expired, batch); };
  // The detached sets are immutable. Copy only identities, without the state
  // lock or an extra active lookup; recoverBatch owns classification and finish.
  // 先统计候选键总数，避免平铺列表时反复扩容。
  size_t count = 0;
  // 每个已摘取的秒槽只贡献其中的身份数量。
  for (const auto &[slot, entries] : expired) count += entries.size();
  // 连续键数组供并发协程按下标领取互不重叠的区间。
  std::vector<RegistrationKey> keys;
  // 一次预留整轮候选空间，不复制登记中的桶列表。
  keys.reserve(count);
  // 按秒槽顺序展开键，正常完成可以同时删除活动表中的原登记。
  for (const auto &[slot, entries] : expired) keys.insert(keys.end(), entries.begin(), entries.end());
  // 等待所有工作协程后才退出，保证键数组及回填守卫在挂起期间有效。
  co_return co_await recoverRegistrations(store, keys, cutoff, batch, concurrency, stopping);
}

// 分批轮换全表客户端的关闭集合，并回收不再承担去重职责的空闲身份。
CoTask<void> DirectoryShard::cleanupClients(BootTime closedCutoff,
                                            BootTime clientCutoff,
                                            size_t batch,
                                            const std::atomic<bool> *stopping) {
  // 用单调时钟测量整个清理过程。
  const auto started = std::chrono::steady_clock::now();
  // 无论空表、停止或遍历完毕都记录耗时。
  SCOPE_EXIT { tombstoneCleanupLatency.addSample(std::chrono::steady_clock::now() - started); };
  {
    // 与准入和其他共表扫描互斥地读取当前客户端数量。
    std::lock_guard lock(mutex_);
    // 首批预留量不超过现有身份数，避免为空表分配大批临时集合。
    batch = std::min(batch, clients_.size());
  }
  // 初始没有客户端时无需创建迭代状态。
  if (!batch) co_return;
  // Allocate only one batch, outside the state lock. New clients may be visited
  // later in this pass but cannot be expired by its fixed cutoffs.
  // 暂存本批淘汰的旧代集合，把逐项析构移出表锁。
  std::vector<Client::Closed> retired;
  // 在进入循环前一次预留临时空间，后续各批复用。
  retired.reserve(batch);
  // 仅跨批保存最后检查的身份值，不保存可能被并发清理的迭代器。
  std::optional<Uuid> last;
  // 保存当前执行器，便于批次之间主动让出调度机会。
  const auto executor = co_await folly::coro::co_current_executor;
  // 每批开始前查看停止请求，已开始的一批在锁内做完。
  while (!stopRequested(stopping)) {
    // 解锁前保存是否还有客户端需要检查。
    bool more;
    {
      // 一次持锁只检查有限数量的身份，与登记、完成及共表清理串行。
      std::lock_guard lock(mutex_);
      // 重入后从严格大于上次键的位置继续，即使原客户端已被删除也可推进。
      auto client = last ? clients_.upper_bound(*last) : clients_.begin();
      // 只有实际删除身份才会改变表级客户端数。
      bool clientsChanged = false;
      // Count every examined client, including active and not-yet-expired ones.
      // 每检查一个身份都消耗本批预算，活跃身份也不能无限延长持锁。
      for (size_t checked = 0; client != clients_.end() && checked < batch; ++checked) {
        // 先复制当前键，后面的删除操作可能让迭代器失效。
        last = client->first;
        // 在本次临界区内直接访问该客户端的两代关闭集合。
        auto &state = client->second;
        // 上一次轮换已满保留期才允许淘汰旧代。
        if (state.closedRotatedAt <= closedCutoff) {
          // 非空旧代需要转移到锁外释放，空集合无需占临时位置。
          if (!state.oldClosed.empty()) {
            // 先准备空集合接管旧代节点。
            retired.emplace_back();
            // 交换所有权而不在临界区逐个释放关闭键。
            retired.back().swap(state.oldClosed);
          }
          // 把本代封存为旧代，新的完成请求将写入腾空的当代集合。
          state.oldClosed.swap(state.closed);
          // Retain the sealed generation from its actual rotation, not the
          // beginning of a potentially slow multi-batch pass.
          // 从实际封存时刻重新计时，避免慢扫描缩短新旧代的保护窗口。
          state.closedRotatedAt = BootClock::now();
        }
        // 仅当没有活动登记、两代关闭键均为空且空闲足够久时才可删除身份。
        if (state.active.empty() && state.closed.empty() && state.oldClosed.empty() &&
            state.lastActivity <= clientCutoff) {
          // 删除后使用容器返回的下一位置继续遍历。
          client = clients_.erase(client);
          // 标记本批需要刷新客户端数量。
          clientsChanged = true;
        } else {
          // 仍需保留的身份直接前进到下一项。
          ++client;
        }
      }
      // 在释放锁前完成迭代器判断，跨批只带出布尔值和身份副本。
      more = client != clients_.end();
      // 汇总本批删除造成的规模变化，避免每删一项重复上报。
      if (clientsChanged) reportState();
    }
    // Never carry a map iterator/reference across unlock. Destruction and the
    // scheduling handoff both happen outside the RPC state lock.
    // 释放旧代集合的节点时不占用登记请求需要的表锁。
    retired.clear();
    // 到达尾部即完成清理，不必再调度空批次。
    if (!more) co_return;
    // 有执行器且仍有身份待查时让出一次执行机会，恢复后重新定位。
    if (executor) co_await folly::coro::co_reschedule_on_current_executor;
  }
}

// 将可能过期的秒槽从本片索引移交扫描协程，活动登记仍归客户端所有。
DirectoryShard::ExpiryBuckets DirectoryShard::takeExpired(uint32_t shard, BootTime cutoff) {
  // 摘取期间禁止登记插入或完成路径删除同一索引节点。
  std::lock_guard lock(mutex_);
  // 按逻辑编号隔离索引，共表不会拿走其他分片的候选。
  auto &index = expiry_[shard];
  // 用独立有序容器保留原秒槽及键集合。
  ExpiryBuckets expired;
  // 从最早秒槽依次取到截止点，最后一秒可能包含尚未超龄的登记。
  while (!index.empty() && index.begin()->first <= cutoff) {
    // 直接转移节点，避免在表锁内复制大量身份键。
    expired.insert(index.extract(index.begin()));
  }
  // 返回独占的候选快照，后续完成路径不会直接修改它。
  return expired;
}

// 扫描退出时把未关闭项重新放回年龄索引，确保后续轮次还能发现它们。
void DirectoryShard::requeueActive(const ExpiryBuckets &expired, size_t batch) {
  // 遍历所有摘取的秒槽，实际回填时间以活动登记为准。
  for (const auto &[slot, keys] : expired) {
    // 游标只指向扫描独占的不可变集合，跨批解锁仍有效。
    auto next = keys.begin();
    // 当前秒槽尚有键时继续分批处理，停机也要完成回填。
    while (next != keys.end()) {
      // 每批重新加锁，使活动状态复核与索引插入之间不会插入完成请求。
      std::lock_guard lock(mutex_);
      // 每个检查过的键都占用本批预算，跳过失效项也会推进游标。
      for (size_t count = 0; next != keys.end() && count < batch; ++next, ++count) {
        // 拆出客户端和包含分片号的尝试键。
        const auto &[clientId, attempt] = *next;
        // 扫描期间其他共表任务可能已回收空身份。
        auto client = clients_.find(clientId);
        // 已回收的客户端没有需要恢复的活动登记。
        if (client == clients_.end()) continue;
        // 按完整尝试键重查，不能把旧快照当作当前活动状态。
        auto it = client->second.active.find(attempt);
        // 正常完成或恢复已经关闭的登记不再入队。
        if (it == client->second.active.end()) continue;
        // Set insertion is idempotent, including a finish/new begin racing the
        // detached snapshot. No pointer or iterator into a retired set is kept.
        // 用当前登记的真实起始秒重新索引，集合去重避免并发新登记被重复加入。
        expiry_[attempt.second][expirySlot(it->second.startedAt)].insert(*next);
      }
    }
  }
}

// 一批候选先在锁内分类，令牌屏障在锁外提交，返回后复核再释放。
CoTryTask<void> DirectoryShard::recoverBatch(ControlStore &store,
                                             std::span<const RegistrationKey> keys,
                                             BootTime cutoff,
                                             const std::atomic<bool> *stopping) {
  // Only Token registrations need a snapshot across the FDB await.
  // 仅为需要跨越异步屏障的登记保存值副本，避免持有会失效的引用。
  struct Pending {
    // 凭客户端和尝试键重新定位活动登记。
    RegistrationKey key;
    // 复核恢复依据，防止旧屏障被用于不同令牌。
    CommitFence fence;
    // 记录本次登记的精确起始时刻，用于识别同键后续登记。
    BootTime startedAt;
  };
  // 保存等待同一屏障的登记快照。
  std::vector<Pending> pending;
  // 单独收集提交给控制库的令牌编号，由存储层按冲突键去重。
  std::vector<uint32_t> tokens;
  // 在表锁外按候选总数预留最坏情况下的快照空间。
  pending.reserve(keys.size());
  // 令牌最多每个候选一个，避免分类时扩容。
  tokens.reserve(keys.size());
  // 已要求停止时不再开始本批本地恢复。
  if (stopRequested(stopping)) co_return makeError(StatusCode::kInterrupted);
  {
    // 持锁核对活动表并完成版本型登记，正常完成无法同时消费它们。
    std::lock_guard lock(mutex_);
    // 本地没有实际关闭登记时不需要刷新表规模。
    bool changed = false;
    // 候选来自较早摘取的秒槽，逐个检查是否仍有恢复必要。
    for (const auto &key : keys) {
      // 使用复合键定位客户端及其分片尝试。
      const auto &[clientId, attempt] = key;
      // 重新查客户端，摘取索引并不延长身份寿命。
      auto client = clients_.find(clientId);
      // 已被清理的身份无需再恢复。
      if (client == clients_.end()) continue;
      // 从仍拥有登记正文的活动表查找最新记录。
      auto it = client->second.active.find(attempt);
      // 跳过已经关闭或精确起始时间晚于截止点的登记，后者退出时回填。
      if (it == client->second.active.end() || it->second.startedAt > cutoff) continue;
      // 复制登记时绑定的恢复依据，释放登记后仍可安全使用该值。
      const auto fence = it->second.commitFence;
      // 版本型上界来自事务读版本加配置的最大版本跨度，超龄本身不能证明事务未提交。
      if (fence.isVersion()) {
        // A future U is already safe: caches with readVersion < U are rejected.
        // 直接按约定上界关闭，即使上界在未来也会使较旧缓存校验失败。
        finishLocked(clientId, client->second, it, fence.value);
        // 每实际关闭一份登记只计一次恢复。
        recoveredRegistrations.addSample(1);
        // 标明本批锁内已改变活动登记数。
        changed = true;
      } else {
        // 只复制复核所需的字段，稍后在锁外等屏障时，正常 finish 仍可抢先关闭登记。
        pending.push_back({key, fence, it->second.startedAt});
        // 登记时已检查令牌范围，此处转换为屏障接口要求的编号。
        tokens.push_back(static_cast<uint32_t>(fence.value));
      }
    }
    // 释放表锁之前汇总本批本地完成的变化。
    if (changed) reportState();
  }
  // 停止时不再发起新屏障，尚未处理的令牌登记会由外层回填。
  if (stopRequested(stopping)) co_return makeError(StatusCode::kInterrupted);
  // 本批没有待恢复令牌时无需创建控制事务。
  if (pending.empty()) co_return Void{};
  // 屏障的写冲突与写端在令牌键上声明的读冲突配对，屏障提交版本可作这批登记的共同上界。
  auto bound = co_await store.fenceTokens(tokens);
  // 屏障失败或结果未知时不猜测版本，保留仍活动的令牌登记等待重试。
  CO_RETURN_ON_ERROR(bound);

  // A successful in-flight barrier is applied even if stop was requested.
  // 重新持锁核对挂起期间的变化，已成功的屏障即使遇到停机也继续应用。
  std::lock_guard lock(mutex_);
  // 单独记录屏障返回后实际关闭的条目，避免重复上报。
  bool changed = false;
  // 对每份快照独立确认，不能假定整批仍处于原状态。
  for (const auto &entry : pending) {
    // 从快照恢复客户端和尝试身份，避免使用挂起前的迭代器。
    const auto &[clientId, attempt] = entry.key;
    // 客户端可能已由完成路径清空并被其他扫描回收。
    auto client = clients_.find(clientId);
    // 目标身份已不存在时无需应用该屏障。
    if (client == clients_.end()) continue;
    // 在当前活动表重新定位对应尝试。
    auto it = client->second.active.find(attempt);
    // 登记必须仍存在且起始时间和恢复依据均与屏障前一致。
    if (it == client->second.active.end() || it->second.startedAt != entry.startedAt ||
        it->second.commitFence != entry.fence)
      // 已关闭或已被替换时跳过，不能对新登记使用旧上界。
      continue;
    // 以确认的屏障提交版本合并上界并释放这份登记的写者。
    finishLocked(clientId, client->second, it, *bound);
    // 记下有状态变化，供本批结束时统一上报。
    changed = true;
    // 并发完成已抢先关闭的项不会计入恢复数量。
    recoveredRegistrations.addSample(1);
  }
  // 仅在确有释放时更新表级统计。
  if (changed) reportState();
  // 所有仍匹配的登记已应用屏障，外层负责汇总停止和错误状态。
  co_return Void{};
}

// 将固定候选数组切成批次，由有限数量的协程共享领取进度。
CoTryTask<void> DirectoryShard::recoverRegistrations(ControlStore &store,
                                                     const std::vector<RegistrationKey> &keys,
                                                     BootTime cutoff,
                                                     size_t batch,
                                                     size_t concurrency,
                                                     const std::atomic<bool> *stopping) {
  // 停机先于空列表判断，使调用方能区分中断与正常空轮次。
  if (stopRequested(stopping)) co_return makeError(StatusCode::kInterrupted);
  // 没有候选时不创建工作协程，也避免后面批次数计算下溢。
  if (keys.empty()) co_return Void{};
  // 原子下标指向下一批起点，只分配区间，不承担表状态同步。
  std::atomic<size_t> next = 0;
  // 工作协程借用本轮数组、控制库和游标，外层必须等待全部退出。
  auto worker = [&]() -> CoTryTask<void> {
    // 每个协程独立保留遇到的最近错误，后续成功不会把它抹掉。
    Status error = Status::OK;
    // 获取执行器供批次之间让出线程。
    const auto executor = co_await folly::coro::co_current_executor;
    // 仅在未收到停止请求时继续争取下一批。
    while (!stopRequested(stopping)) {
      // 原子递增一个批量，确保不同协程领取的下标区间不重叠。
      const auto first = next.fetch_add(batch, std::memory_order_relaxed);
      // 已无候选或领到后发现停机时退出，未做的登记由外层重新索引。
      if (first >= keys.size() || stopRequested(stopping)) break;
      // 最后一批截到数组末尾，避免构造越界视图。
      const auto count = std::min(batch, keys.size() - first);
      // 借用连续子区间完成本批，等待期间其他协程可并行处理其余批次。
      auto recovered = co_await recoverBatch(store, std::span(keys).subspan(first, count), cutoff, stopping);
      // 遇到失败先记录错误，继续尝试未领取的独立批次。
      if (!recovered) error = recovered.error();
      // 仍有未分配候选且存在执行器时才有必要重新调度。
      if (next.load(std::memory_order_relaxed) < keys.size() && executor)
        // 让出当前执行机会，不额外等待一个扫描周期。
        co_await folly::coro::co_reschedule_on_current_executor;
    }
    // 所有可领批次处理后再返回该协程保存的错误。
    if (!error.isOK()) co_return makeError(error);
    // 本协程未观察到批次错误，停止状态由汇合方统一检查。
    co_return Void{};
  };

  // 先收集工作任务，再统一等待，防止局部引用提前失效。
  std::vector<CoTryTask<void>> tasks;
  // 并发度取配置值与向上取整批次数中的较小者。
  const auto workers = std::min(concurrency, (keys.size() - 1) / batch + 1);
  // 按实际协程数预留容器空间。
  tasks.reserve(workers);
  // 每个工作协程共享同一游标，快的可以连续领取多批。
  for (size_t i = 0; i < workers; ++i) tasks.push_back(worker());
  // 等全部在途屏障和本地收尾完成后再检查结果，单批失败不会提前返回。
  auto results = co_await folly::coro::collectAllRange(std::move(tasks));
  // 停机中断优先于各工作协程的批次错误，退出仍会执行回填。
  if (stopRequested(stopping)) co_return makeError(StatusCode::kInterrupted);
  // 按结果数组顺序传播首个失败，已经释放的写者无需回滚。
  for (auto &result : results) CO_RETURN_ON_ERROR(result);
  // 全部任务成功后交还调用方，由作用域守卫补回仍活动的键。
  co_return Void{};
}

}  // namespace hf3fs::meta_cache_directory::server
