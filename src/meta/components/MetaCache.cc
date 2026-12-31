#include "meta/components/MetaCache.h"

#include <algorithm>
#include <array>
#include <cstring>
#include <folly/Random.h>
#include <folly/ScopeGuard.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/hash/SpookyHashV2.h>

#include "common/kv/KeyPrefix.h"
#include "common/monitor/Recorder.h"
#include "common/serde/Serde.h"
#include "common/utils/StringUtils.h"
#include "common/utils/UtcTime.h"
#include "meta/base/Config.h"
#include "meta/store/Utils.h"

namespace hf3fs::meta::server {

namespace {

// 点依赖和前缀依赖把元数据读写映射到相同的目录桶。
using meta_cache_directory::Dependency;
// 根据桶编号确定负责提供读取许可的分片。
using meta_cache_directory::Layout;
// 校验探针携带候选所属桶及其读版本。
using meta_cache_directory::client::Probe;
// 目录校验器负责读取桶状态并判断副本是否可用。
using meta_cache_directory::client::Validator;
// 校验结论区分可用、过旧、写锁定与不可访问。
using meta_cache_directory::client::Verdict;

// What the caches retain and their budgets.
// 汇总本进程点查缓存的驻留量和预算。
ValueCache::Metrics valueMetrics("meta_cache");
// 目录区间单独计费，避免与单键副本混算。
ListRangeCache::Metrics listMetrics("meta_cache");

// Latency of each directory validation call (one RDMA batch at most).
// 统计一次目录校验调用的等待耗时，批量调用只记一笔。
monitor::LatencyRecorder validateLatency("meta_cache.validate_latency");

// Latency of the audits of each kind of cached value; the sample count is the
// number of audits. A mismatch is reported by a DFATAL log, not a metric.
// 复制审计类别名称作为标签，使计时器不依赖传入视图的寿命。
monitor::TagSet tagged(std::string_view tag) { return {{monitor::TagKey::kTag, String(tag)}}; }
// 记录存在的 inode 副本被抽查的耗时。
monitor::LatencyRecorder inodeAudits("meta_cache.audit_latency", tagged("inode"));
// 记录含实际值的目录项被抽查的耗时。
monitor::LatencyRecorder dentryAudits("meta_cache.audit_latency", tagged("dentry"));
// 单独统计确认目录项不存在的抽查成本。
monitor::LatencyRecorder negativeAudits("meta_cache.audit_latency", tagged("negative"));
// 目录页审计包含必要时额外探查下一项的时间。
monitor::LatencyRecorder listAudits("meta_cache.audit_latency", tagged("list"));

// 名称按调用来源枚举排列，供计数器把紧凑编号还原为标签。
constexpr std::array kCallerNames{"stat_getattr", "stat_lookup", "batchStat", "list", "list_status", "data_sync"};
// 结果名称下标与访问结果枚举一致，末尾的计数哨兵不参与映射。
constexpr std::array
    kOutcomeNames{"client", "hit", "negative", "absent", "stale", "locked", "unavailable", "unusable", "bypass"};

// Lookups: instance=caller, tag=outcome, uid. The key packs the caller and
// the outcome above the uid, as the per-user op counters do.
// 采集时从复合整数键拆出调用来源、访问结果和请求用户。
monitor::TagSet accessTags(monitor::KeyedCountRecorder::Key key) {
  // 第 40 位起的八位记录调用路径。
  return {{monitor::TagKey::kInstance, kCallerNames[(key >> 40) & 0xff]},
          // 第 32 位起的八位记录命中或回源原因。
          {monitor::TagKey::kTag, kOutcomeNames[(key >> 32) & 0xff]},
          // 低 32 位按有符号用户编号格式化。
          {monitor::TagKey::kUid, folly::to<std::string>(int32_t(uint32_t(key)))}};
}

// 按线程累计属性读取次数，采集时再展开标签。
monitor::KeyedCountRecorder inodeAccess("meta_cache.inode_access", &accessTags, /*perThread=*/true);
// 名称查找与其后读取的 inode 分开计数。
monitor::KeyedCountRecorder dentryAccess("meta_cache.dentry_access", &accessTags, /*perThread=*/true);
// 目录页按一次访问计数，不按块数或目录项数展开。
monitor::KeyedCountRecorder listAccess("meta_cache.list_access", &accessTags, /*perThread=*/true);

// 检查编码键的四字节类型前缀，短键不能匹配。
bool hasPrefix(std::string_view key, kv::KeyPrefix prefix) {
  // 长度足够后再比较二进制前缀，避免把不完整的键归入缓存。
  return key.size() >= 4 && key.substr(0, 4) == kv::toStr(prefix);
}

// The cached key families: [prefix(4)][InodeId(8)] and [prefix(4)][parent(8)][name].
// 区分两类可跟踪的点查键，其他类型不参与本策略。
enum class Family { None, Inode, Dentry };
// 同时核对前缀和键长，避免后续从非法位置读取编号。
Family familyOf(std::string_view key) {
  // 属性键只含类型和八字节编号，不允许附加名称。
  if (hasPrefix(key, kv::KeyPrefix::Inode)) return key.size() == 12 ? Family::Inode : Family::None;
  // 目录项键必须在父编号之后带名字，空名前缀只用作区间依赖。
  if (hasPrefix(key, kv::KeyPrefix::Dentry)) return key.size() > 12 ? Family::Dentry : Family::None;
  // 其他键族不产生元数据缓存依赖。
  return Family::None;
}

// 用完整编码键计算点依赖桶，与写端登记的点依赖对应。
uint64_t bucketOf(std::string_view key) { return Dependency::bucketFor(Dependency::Kind::Point, key); }

// The cache key of an INOD or DENT key.
// 将已识别的数据库键拆成点查缓存使用的编号和可选名称。
ValueCache::Key cacheKey(std::string_view key) {
  // 先接收编码形式的编号，再按键编码规则解包。
  InodeId::Key id;
  // 跳过类型前缀并复制编号，避免对原字节地址作对齐假设。
  std::memcpy(&id, key.data() + 4, sizeof(id));
  // 属性键直接按 inode 编号定位副本。
  if (familyOf(key) == Family::Inode) return ValueCache::Key::inode(InodeId::unpackKey(id));
  // 目录项键使用父编号和剩余的名称字节共同定位。
  return ValueCache::Key::entry(InodeId::unpackKey(id), key.substr(12));
}

// 把可选字符串转换为借用视图，保留不存在和零字节值的区别。
std::optional<std::string_view> viewOf(const std::optional<String> &value) {
  // 缺失值保持为空，目录项可据此生成负缓存。
  if (!value) return std::nullopt;
  // 已有值只借用原存储，由缓存构造条目时复制。
  return *value;
}

// Only directory entries cache absence.
// 在已筛选的键族中判断快照或提交值是否适合驻留。
bool cacheable(std::string_view key, const std::optional<String> &value, int64_t version) {
  // 排除负版本和不存在的 inode，允许目录项用空值记录名称不存在。
  return version >= 0 && (value || familyOf(key) != Family::Inode);
}

// 为审计差异生成长度、摘要及有限前缀，便于对照两份原始数据。
String valueEvidence(std::optional<std::string_view> value) {
  // 键不存在时单独标记，避免和空字符串混淆。
  if (!value) return "absent";
  // 对全部字节计算摘要，只展开前 64 字节的十六进制内容。
  return fmt::format("bytes={}, hash={:016x}, prefix={}",
                     value->size(),
                     folly::hash::SpookyHashV2::Hash64(value->data(), value->size(), 0),
                     toHexString(value->substr(0, 64)));
}

// 将点查句柄还原为带版本和来源的可选元数据对象。
template <typename T>
Result<MetaCache::Cached<std::optional<T>>> unpack(std::string_view key, Result<ValueCache::Handle> value, bool hit) {
  // 读取错误原样交给上层，不能解释为键不存在。
  RETURN_ON_ERROR(value);
  // 即使没有值也保留读取版本和命中信息。
  MetaCache::Cached<std::optional<T>> result{std::nullopt, (*value)->readVersion(), hit};
  // 只有实际存在的字节才需要解码，负结果直接保留空值。
  if (auto bytes = (*value)->value()) {
    // 用完整键补回值中省略的标识信息，按目标类型解包。
    auto unpacked = T::newUnpacked(key, *bytes);
    // 编码不合法时返回解码错误，不能构造部分属性。
    RETURN_ON_ERROR(unpacked);
    // 转移已解码对象，使返回值脱离缓存句柄独立存活。
    result.value = std::move(*unpacked);
  }
  return result;
}

// 按切片顺序把选中的目录项解码并追加到同一页。
Result<Void> appendListEntries(InodeId parent,
                               const ListRangeCache::Range &range,
                               size_t first,
                               size_t count,
                               std::vector<DirEntry> &out) {
  // 只遍历此次选择的连续下标，跳过游标之前和超出页长的项。
  for (auto index = first; index < first + count; ++index) {
    // 块内只存名字，用父目录补回完整键后再解包原始值。
    auto decoded = DirEntry::newUnpacked(DirEntry::packKey(parent, range.name(index)), range.value(index));
    // 首个失败立即交回调用方，由整页回源替换已追加的部分结果。
    RETURN_ON_ERROR(decoded);
    // 依次移入输出向量，保持跨块的名称顺序。
    out.push_back(std::move(*decoded));
  }
  // 空尾块无需解码也能成功完成。
  return Void{};
}

}  // namespace

// 跟踪事务写入时将元数据键展开为目录需要保护的依赖。
void MetaKeyPolicy::dependenciesOf(std::string_view key, std::vector<Dependency> &out) {
  // 先按编码格式区分属性、目录项和不相关的键。
  const auto family = familyOf(key);
  // 不参与缓存的键无需为本策略登记写依赖。
  if (family == Family::None) return;
  // 两类键都登记完整点依赖，使单键读能察觉对应写入。
  out.push_back(Dependency::point(key));
  // The parent prefix is what a listing of the parent depends on (see listing()).
  // 目录项另登记不含名称的父前缀，任一名称变化都会影响列目录。
  if (family == Family::Dentry) out.push_back(Dependency::prefix(key.substr(0, 12)));
}

// 用空名编码出与写端截取的前十二字节相同的父目录前缀。
Dependency MetaKeyPolicy::listing(InodeId parent) { return Dependency::prefix(DirEntry::packKey(parent, "")); }

// 建立独立预算的点查和区间缓存，共用服务端提供的目录校验器。
MetaCache::MetaCache(Validator &validator, const MetaCacheConfig &config, kv::IKVEngine *refreshEngine)
    // 校验器由外部持有，所有缓存读取共用它观察桶状态。
    : validator_(validator),
      // 保留可选控制引擎，重新启用时用它取得新的版本下限。
      refreshEngine_(refreshEngine),
      unsafeSkipValidationForBenchmark_(config.unsafe_skip_validation_for_benchmark()),
      // 让目录查询对齐粒度与区间拆块大小使用同一配置。
      listPageSize_(config.list_page_size()),
      // 点查缓存按配置选择淘汰策略、分片数和字节容量。
      values_(config.capacity_bytes(), config.shards(), &valueMetrics, config.eviction().policy()),
      // 目录块使用单独的容量、分片与共享指标。
      ranges_(config.list_capacity_bytes(), config.list_shards(), config.list_page_size(), &listMetrics) {
  // 把配置中的队列参数应用到点查缓存。
  values_.setS3Fifo(config.eviction().s3fifo());
}

// 将当前读状态转换为可选下限，调用方据此决定是否查缓存。
std::optional<uint64_t> MetaCache::readFloor() const {
  // 先获取已发布的下限，包括等待刷新时的禁读标记。
  const auto floor = readVersionFloor();
  // 配置禁读、尚未刷新或审计熔断都要求绕过缓存。
  if (floor == kReadDisabled || auditFused()) return std::nullopt;
  // 零也是有效下限，表示无需因进程刷新排除旧版本。
  return floor;
}

// 在回填前检查桶所在分片是否有读取许可，不据此判断具体版本有效。
bool MetaCache::readable(uint64_t bucket) const {
  // 正常路径由桶布局找到分片，再询问校验器当前是否可读。
  return unsafeSkipValidationForBenchmark_ || validator_.readable(Layout::shardFor(bucket));
}

// 配置回调分别更新两类事务钩子的回填策略。
void MetaCache::setFillOptions(bool onRead, bool onCommit) {
  // 控制普通读取是否把快照值带入点查缓存。
  fillOnRead_.store(onRead, std::memory_order_relaxed);
  // 控制已提交的确定写入值是否可直接发布。
  fillOnCommit_.store(onCommit, std::memory_order_relaxed);
}

// 判断事务是否值得为这次读取或写入保留回填材料。
bool MetaCache::fills(FillSource source, std::string_view key) const {
  // 根据来源选择对应开关，提交回填不依赖读回填开关。
  const auto &enabled = source == FillSource::Read ? fillOnRead_ : fillOnCommit_;
  // 先检查开关、读状态和键族，再为有效键计算依赖桶。
  return enabled.load(std::memory_order_relaxed) && readReady() && familyOf(key) != Family::None &&
         // 缺少分片读取许可时即使填入也无法正常校验。
         readable(bucketOf(key));
}

// 事务钩子交回值后再次检查准入，防止等待期间配置或版本门槛变化。
void MetaCache::fill(FillSource source, std::string_view key, const std::optional<String> &value, int64_t version) {
  // Admission is checked again: the switch may have been turned off since.
  // 任一策略不满足、版本无效或已落后于当前下限都放弃回填。
  if (!fills(source, key) || !cacheable(key, value, version) || uint64_t(version) < readVersionFloor()) return;
  // 先标记点缓存可能已有数据，使提交失效路径开始按键删除。
  populated_.store(true, std::memory_order_relaxed);
  // 复制原始值并按版本尝试驻留，较晚到达的旧值不能覆盖更新副本。
  values_.put(cacheKey(key), uint64_t(version), viewOf(value));
}

// 将同一类访问按来源、结果和用户压成一个计数键。
void MetaCache::recordAccess(Kind kind, const std::optional<Access> &access, Outcome outcome, int64_t count) {
  // 没有有效次数或调用上下文时不产生样本。
  if (count <= 0 || !access) return;
  // 依据查询对象选择属性、目录项或整页计数器。
  auto &recorder = kind == Kind::Inode ? inodeAccess : kind == Kind::Dentry ? dentryAccess : listAccess;
  // 将用户保留在低位，两个枚举放到高位以便采集时分解。
  recorder.addSample((uint64_t(access->caller) << 40) | (uint64_t(outcome) << 32) | access->uid.toUnderType(), count);
}

// 先统计批内每类结果出现的次数，再按类别上报。
void MetaCache::recordAccess(Kind kind, const std::optional<Access> &access, std::span<const Outcome> outcomes) {
  // One sample per distinct outcome: a batch rarely has more than a few.
  // 调用方未要求统计时跳过整个批次的计数工作。
  if (!access) return;
  // 为每个实际结果类型准备从零开始的计数槽。
  std::array<int64_t, size_t(Outcome::kCount)> counts{};
  // 每个输入键按最终分类贡献一次访问。
  for (auto outcome : outcomes) ++counts[size_t(outcome)];
  // 逐类提交合计，零次数由单类接口过滤。
  for (size_t index = 0; index < counts.size(); ++index) recordAccess(kind, access, Outcome(index), counts[index]);
}

// 缓存无法体现当前事务尚未提交的写入，读取前必须满足事务约束。
void MetaCache::checkCacheUsable(IReadOnlyTransaction &txn) {
  // 跟踪事务一旦发生写入或已结束，继续调用缓存读接口会触发致命错误。
  XLOGF_IF(FATAL,
           !txn.cacheUsable(),
           "Meta cache read on a transaction that has written or ended; cached values cannot serve "
           "read-your-writes");
}

// 发现可复现的副本差异时先熔断，再向操作层返回重试信号。
Status MetaCache::auditMismatch(std::string_view message) {
  // 本实例此后不再通过就绪检查，重新切换读开关也不会解除熔断。
  auditFused_.store(true, std::memory_order_release);
  // Tests that provoke a mismatch must not abort; production logs DFATAL.
  if (expectedMismatches_.load(std::memory_order_relaxed) > 0) {
    XLOG(CRITICAL, message);
  } else {
    XLOG(DFATAL, message);
  }
  // The retried operation reads FDB: the fuse now bypasses the cache.
  // 向上传递此错误时由操作驱动决定能否重试，tryInode 则直接放弃快速应答。
  return Status(TransactionCode::kRetryable, "meta cache audit mismatch");
}

// 写入器完成目录收尾后，按实际提交版本处理跟踪层保留的确定值。
void MetaKeyPolicy::committedValues(CommittedValues values, int64_t version) const noexcept {
  // At the largest encodable version a collision cannot raise the bound; do
  // not admit direct mutation values there. Real snapshots remain admissible.
  // 达到最大可编码版本后，桶的写入上界无法再抬高以排除同版本冲突，故跳过直接回填。
  if (version == std::numeric_limits<int64_t>::max()) return;
  // 逐键按提交来源复核策略，允许目录项删除形成负缓存。
  for (const auto &[key, value] : values) cache_.fill(MetaCache::FillSource::Commit, key, value, version);
}

// 更新命中抽查的概率和并发限制，不等待已有审计结束。
void MetaCache::setAuditOptions(double sampleRate, size_t maxConcurrent) {
  // NaN and nonpositive rates disable sampling. Config validation additionally
  // rejects out-of-range settings before reaching this standalone API.
  // 将正概率限制在一以内，非正数或非数值关闭抽样。
  auditSampleRate_.store(sampleRate > 0 ? std::min(sampleRate, 1.0) : 0.0, std::memory_order_relaxed);
  // 零上限会让新审计无法取得名额。
  auditMaxConcurrent_.store(maxConcurrent, std::memory_order_relaxed);
}

// 配置切换时先关闭缓存读取，重新启用交给后台刷新完成。
void MetaCache::setReadEnabled(bool enabled) {
  // 与刷新任务共用状态锁，避免在切换代次之间发布旧版本。
  std::lock_guard lock(readStateMutex_);
  // 同一配置重复通知不改变代次，也不会使已就绪的读取再次暂停。
  if (readEnabled_ == enabled) return;
  // 记录期望状态，实际能否读取还取决于发布的下限。
  readEnabled_ = enabled;
  // 每次开关变化都使先前发出的刷新请求失去发布资格。
  ++readGeneration_;
  // Both transitions close the gate. A true transition needs a fresh GRV
  // before hits or admission resume; neither transition walks the caches.
  // 两个切换方向都发布禁读哨兵，无需同步遍历存量副本。
  minReadVersion_.store(kReadDisabled, std::memory_order_release);
}

// 后台任务仅在已请求开启且尚无新下限时读取控制事务版本。
CoTryTask<void> MetaCache::refreshReadVersion() {
  // 保存本轮发起刷新时的开关代次，跨等待后用于复查。
  uint64_t generation;
  {
    // 在状态锁内一起读取期望开关、当前门槛和代次。
    std::lock_guard lock(readStateMutex_);
    // 仍然禁用或已经就绪时无需访问数据库。
    if (!readEnabled_ || minReadVersion_.load(std::memory_order_relaxed) != kReadDisabled) co_return Void{};
    // 记下当前代次后退出锁作用域，避免阻塞配置变更。
    generation = readGeneration_;
  }
  // 缺少安全刷新引擎就保持禁读并向后台任务报告配置错误。
  if (!refreshEngine_) co_return makeError(StatusCode::kInvalidConfig, "cache refresh requires a safe control engine");
  // Never use a business transaction: it may have fixed an old snapshot or
  // inherited risky/cached GRV options, and this floor must follow every
  // commit acknowledged before the enable.
  // 控制事务须取得覆盖重新开启前所有已确认提交的读版本，不能沿用业务事务的旧快照。
  auto txn = refreshEngine_->createReadonlyTransaction();
  // 不持状态锁等待新鲜读版本，期间允许再次切换开关。
  auto version = co_await txn->getReadVersion();
  // 获取失败时不发布任何下限，后台下一轮仍可重试。
  CO_RETURN_ON_ERROR(version);
  // 拒绝负版本，避免转换后变成极大的无符号门槛。
  if (*version < 0) co_return makeError(StatusCode::kDataCorruption, "negative cache refresh read version");
  // 在锁内复制最终下限供锁外记录。
  uint64_t published;
  {
    // 重新取得状态锁，使代次复查和下限发布不能被开关切换打断。
    std::lock_guard lock(readStateMutex_);
    // A GRV started for an earlier enable must never open a later generation.
    // 即使开关又回到开启，代次不同也必须舍弃旧请求的结果。
    if (!readEnabled_ || readGeneration_ != generation) co_return Void{};
    // 保留历次最大读版本，防止同代刷新乱序完成时下限回退。
    lastReadVersion_ = std::max(lastReadVersion_, uint64_t(*version));
    // 发布下限只解除等待刷新状态，若审计已熔断，readFloor 仍返回空。
    minReadVersion_.store(lastReadVersion_, std::memory_order_release);
    // 保存本轮实际发布值，解锁后不再读取受保护成员。
    published = lastReadVersion_;
  }
  XLOGF(INFO, "Meta cache minimum read version refreshed: {}", published);
  co_return Void{};
}

// 按概率选出需要进一步核对的缓存命中。
bool MetaCache::sampleAudit() const {
  // 未做目录验证或已经熔断时不再发起抽查。
  if (unsafeSkipValidationForBenchmark_ || auditFused()) return false;
  // 为此次决定读取一次抽样率，避免多个判断看到不同配置。
  const auto rate = auditSampleRate_.load(std::memory_order_relaxed);
  // 零概率跳过，满概率直接选中，其余按均匀随机数抽样。
  return rate > 0 && (rate >= 1 || folly::Random::randDouble01() < rate);
}

// 以原子计数限制所有类型审计共享的并发量。
bool MetaCache::acquireAudit() {
  // 读取在途数作为首次比较交换的期望值。
  auto current = auditsInFlight_.load(std::memory_order_relaxed);
  // 本次申请沿用读取时的并发上限。
  const auto limit = auditMaxConcurrent_.load(std::memory_order_relaxed);
  // 仅在尚有余量时重试，竞争失败会更新当前计数。
  while (current < limit) {
    // 成功递增才取得名额，避免多条协程占用同一余额。
    if (auditsInFlight_.compare_exchange_weak(current, current + 1, std::memory_order_relaxed)) return true;
  }
  // 已达上限时放弃抽查，不阻塞原请求。
  return false;
}

// 用调用方事务重新读取原始点值，只有目录复核仍有效时才比较差异。
CoTryTask<void> MetaCache::auditValue(IReadOnlyTransaction &txn,
                                      std::string_view key,
                                      uint64_t bucket,
                                      ValueCache::Handle value) {
  // 没有空闲名额就保留原命中，本轮不再查数据库。
  if (!acquireAudit()) co_return Void{};
  // 按键族选择属性或目录项的审计分类。
  const bool inode = familyOf(key) == Family::Inode;
  // 值视图由传入的拥有型句柄支撑，跨等待不会因淘汰失效。
  const auto bytes = value->value();
  // 区分属性、已有目录项和不存在的名称以定位异常。
  const std::string_view kind = inode ? "inode" : bytes ? "dentry" : "negative";
  // 将本轮耗时计入与证据类型相同的指标。
  auto &latency = inode ? inodeAudits : bytes ? dentryAudits : negativeAudits;
  // 从取得名额后开始计时，覆盖快照读取与再次校验。
  const auto begin = SteadyClock::now();
  // 退出守卫覆盖后续所有早退和错误路径。
  auto release = folly::makeGuard([&] {
    // 归还占用的审计名额，让其他请求可继续抽查。
    auditsInFlight_.fetch_sub(1, std::memory_order_relaxed);
    // 记录实际占用时间，无法形成结论的抽查也计入。
    latency.addSample(SteadyClock::now() - begin);
  });
  // The caller's transaction: an unfixed read version is fixed here, after the
  // immutable handle was selected, and later reads of the request reuse it.
  // Any snapshot at or after the cached read version is a sound comparison,
  // even a risky or cached GRV: a write committed after the cached version is
  // caught by the revalidation below. An older snapshot proves nothing.
  // 获取调用方事务的快照版本，后续读取沿用该快照。
  auto version = co_await txn.getReadVersion();
  // 版本获取失败、非法或早于候选时无法证明不一致，跳过本次比较。
  if (!version || *version < 0 || uint64_t(*version) < value->readVersion()) co_return Void{};
  // Never admit what the audit reads: it is compared, not served.
  // 绕过回填钩子读取同一键，防止审计本身改写缓存。
  auto actual = co_await txn.snapshotGetNoFill(key);
  // 回源失败只表示缺少证据，不据此判定缓存错误。
  if (!actual) co_return Void{};
  // Only an unchanged directory can make disagreement evidence of a bug.
  // Checking the original read version also catches a completed concurrent
  // write, even when the new FDB snapshot has already observed that write.
  // 用原候选版本复查桶，期间发生写入或失去许可时不能归咎于缓存。
  if (co_await validator_.validateOne(Probe{bucket, value->readVersion()}) != Verdict::Valid ||
      // 原始字节及存在性都相同时也无需触发熔断。
      bytes == viewOf(*actual))
    co_return Void{};
  // 仅在目录仍认可候选而两份内容不同的情况下记录证据并请求重试。
  co_return makeError(auditMismatch(fmt::format(
      "Meta cache audit mismatch; local cache reads disabled until restart: kind={}, key={}, cached_version={}, "
      "audit_version={}, cached=[{}], fdb=[{}]",
      kind,
      toHexString(key),
      value->readVersion(),
      *version,
      valueEvidence(bytes),
      valueEvidence(viewOf(*actual)))));
}

// 用同一事务快照复核整页切片的顺序、原始值和目录结束标记。
CoTryTask<void> MetaCache::auditList(IReadOnlyTransaction &txn,
                                     InodeId parent,
                                     std::string_view prev,
                                     int32_t limit,
                                     std::span<const ListSlice> slices,
                                     uint64_t cacheStamp,
                                     bool more,
                                     bool definiteMore) {
  // 审计并发已满时不额外读取目录，也不阻塞本页返回。
  if (!acquireAudit()) co_return Void{};
  // 计时范围包括读取整页、必要的尾项探查和目录复核。
  const auto begin = SteadyClock::now();
  // 用退出守卫覆盖快照过旧、读取失败和差异上报等路径。
  auto release = folly::makeGuard([&] {
    // 无论是否形成比较结论，都释放本页占用的一个名额。
    auditsInFlight_.fetch_sub(1, std::memory_order_relaxed);
    // 将整页抽查的总耗时记为一个样本。
    listAudits.addSample(SteadyClock::now() - begin);
  });
  // 先以目录戳作为审计快照必须达到的最低版本。
  uint64_t cachedVersion = cacheStamp;
  // 统计切片真正用于本页的条数，不计未选择的块内条目。
  size_t count = 0;
  // 遍历所有保留的切片，包括只证明结束的空块。
  for (const auto &slice : slices) {
    // 比较快照不能早于任何一个块实际读取数据的时刻。
    cachedVersion = std::max(cachedVersion, slice.range->readVersion);
    // 累加本页条目数，用于判断回源结果是否有额外记录。
    count += slice.count;
  }
  // The caller's transaction, under the same rules as auditValue().
  // 取得同一业务事务的版本，确定能否与各块同时比较。
  auto version = co_await txn.getReadVersion();
  // 取不到合法且足够新的版本时放弃本轮审计。
  if (!version || *version < 0 || uint64_t(*version) < cachedVersion) co_return Void{};
  // 编码父目录前缀，限制审计扫描不能越过该目录。
  const auto prefix = DirEntry::packKey(parent, "");
  // 从原请求游标对应的完整键之后开始复查。
  const auto beginKey = DirEntry::packKey(parent, prev);
  // 使用父前缀的排他上界限定目录末端。
  const auto endKey = kv::TransactionHelper::prefixListEndKey(prefix);
  // 按相同页长读取两端都不包含的区间，保留原始键值供逐项比较。
  auto actual = co_await DirEntryList::snapshotLoadRaw(txn, {beginKey, false}, {endKey, false}, limit);
  // 范围读取出错时无法证明缓存有误，继续原请求。
  if (!actual) co_return Void{};
  // 先取得数据库报告的续页标记，必要时还要验证是否真有后继。
  bool actualMore = actual->hasMore;
  // 单独保留缓存错误宣称已结束时发现的第一条尾项证据。
  String unexpectedTail;
  // 正好达到条数上限也可能报告还有数据，因此需要再读一项。
  if (actualMore) {
    // FDB can stop exactly at the row limit without proving EOF. One extra
    // read on this same snapshot distinguishes that case from a real tail.
    // 有结果时从末键续读，否则仍以原始起点为游标。
    const auto &cursor = actual->kvs.empty() ? beginKey : actual->kvs.back().key;
    // 在相同事务和目录边界内最多取一个后继，排除恰好读满的歧义。
    auto tail = co_await DirEntryList::snapshotLoadRaw(txn, {cursor, false}, {endKey, false}, 1);
    // 额外读取失败时不对目录末端作结论。
    if (!tail) co_return Void{};
    // 只有实际取得后继条目才认定数据库中仍有数据。
    actualMore = !tail->kvs.empty();
    // 数据库存在后继但缓存声称结束时，保留该反例。
    if (actualMore && !more) {
      // 记录首个尾项的完整键和有限值摘要。
      unexpectedTail = fmt::format("unexpected tail key={}, value=[{}]",
                                   toHexString(tail->kvs.front().key),
                                   valueEvidence(tail->kvs.front().value));
    }
  }
  // 范围读取完成后重新观察父目录依赖，排除比较期间的并发修改。
  const auto observed = co_await validator_.observe(MetaKeyPolicy::listing(parent).bucket());
  // 桶被锁、不可用或戳变化时，两次读取的差异不足以证明错误。
  if (observed.verdict != Verdict::Valid || observed.cacheStamp != cacheStamp) co_return Void{};
  // 在数据库结果中持续推进同一个下标，跨缓存块时不归零。
  size_t index = 0;
  // 保存第一个能解释不一致的条目，避免输出整页。
  String difference;
  // 按原拼页顺序逐块核对，空切片不消费数据库条目。
  for (const auto &slice : slices) {
    // 只比较选中区间内的条目，不把块内剩余项当成本页内容。
    for (auto position = slice.first; position < slice.first + slice.count; ++position) {
      // 将缓存中的名称恢复成包含父编号的完整数据库键。
      const auto key = DirEntry::packKey(parent, slice.range->name(position));
      // 直接借用原始序列化值，避免解码后遗漏字节差异。
      const auto value = slice.range->value(position);
      // 数据库提前结束、同位置键不同或原始值不同都算首个差异。
      if (index >= actual->kvs.size() || key != actual->kvs[index].key || value != actual->kvs[index].value) {
        // 同时记录两侧证据，数据库已无对应项时标明缺失。
        difference = fmt::format(
            "index={}, cached_key={}, fdb_key={}, cached=[{}], fdb=[{}]",
            index,
            toHexString(key),
            index < actual->kvs.size() ? toHexString(actual->kvs[index].key) : "absent",
            valueEvidence(value),
            valueEvidence(index < actual->kvs.size() ? std::optional<std::string_view>(actual->kvs[index].value)
                                                     : std::nullopt));
        // 找到首个不匹配项后结束当前块的比较。
        break;
      }
      // 只有当前条目完全一致才推进数据库下标。
      ++index;
    }
    // 已有差异时不再检查后续块，以免覆盖首个反例。
    if (!difference.empty()) break;
  }
  // 公共部分相同但数据库页更长，说明缓存漏掉了页内条目。
  if (difference.empty() && count < actual->kvs.size()) {
    // 取紧接缓存末项的第一条额外记录作为证据。
    difference = fmt::format("unexpected entry index={}, key={}, value=[{}]",
                             count,
                             toHexString(actual->kvs[count].key),
                             valueEvidence(actual->kvs[count].value));
  }
  // 页内没有差异时再采用额外探查得到的尾项证据。
  if (difference.empty()) difference = std::move(unexpectedTail);
  // An unfinished cached scan can conservatively report more=true even at
  // EOF. Require a real tail only when the pinned slice contains a successor;
  // a cached EOF claim, by contrast, must always be proved by the fresh read.
  // 条数和内容须一致，缓存声明结束或确定还有后继时还须符合真实尾部状态。
  if (difference.empty() && count == actual->kvs.size() && (!actualMore || more) && (!definiteMore || actualMore))
    // 恰好在非 EOF 块末读满一页时，缓存虽提示续读，数据库没有后继也可通过。
    co_return Void{};
  // 目录戳未变却无法满足上述条件，熔断本机缓存并让操作重试。
  co_return makeError(auditMismatch(
      fmt::format("Meta cache list audit mismatch; local cache reads disabled until restart: parent={}, prev={}, "
                  "cached_version={}, audit_version={}, stamp={}, cached_count={}, fdb_count={}, cached_more={}, "
                  "definite_more={}, fdb_more={}, difference=[{}]",
                  parent,
                  toHexString(prev),
                  cachedVersion,
                  *version,
                  cacheStamp,
                  count,
                  actual->kvs.size(),
                  more,
                  definiteMore,
                  actualMore,
                  difference)));
}

// 批量检查客户端给出的版本能否直接答复条件属性查询，不要求服务端有同一副本。
CoTask<std::vector<bool>> MetaCache::clientCopies(std::span<const String> keys, std::span<const uint64_t> versions) {
  // 所有位置先按不可复用处理，只有校验通过才改为真。
  std::vector<bool> current(keys.size(), false);
  // 客户端副本也受本机重新启用后的版本下限约束。
  const auto floor = readFloor();
  // 键与版本不配对、没有正常校验或缓存读关闭时，整批保留否定结论。
  if (versions.size() != keys.size() || unsafeSkipValidationForBenchmark_ || !floor) co_return current;
  // One directory read judges every copy, without the local cache. A copy is
  // judged by its own version: its client received it after the writes
  // labeling it had finished.
  // 为每个客户端键保留相同位置的依赖桶编号。
  std::vector<uint64_t> buckets;
  // 按输入规模一次预留批量观察的位置。
  buckets.reserve(keys.size());
  // 全键参与点依赖计算，目录项和属性各自校验。
  for (const auto &key : keys) buckets.push_back(bucketOf(key));
  // 从发起批量观察前开始计时。
  const auto begin = SteadyClock::now();
  // 一次提交全部桶观察请求，随后用每份副本自己的版本作判断。
  const auto observed = co_await validator_.observe(buckets);
  // 将整批目录观察的等待计为一次校验。
  validateLatency.addSample(SteadyClock::now() - begin);
  // The process floor rejects copies as it rejects local entries.
  // 沿原始下标分别判定，允许同批中只有部分副本可用。
  for (size_t index = 0; index < keys.size(); ++index) {
    // 取出当前键由客户端携带的版本标签。
    const auto version = versions[index];
    // 零版本没有复用依据，非零版本还必须达到进程下限且通过桶校验。
    current[index] = version && version >= *floor && Validator::verdictOf(observed[index], version) == Verdict::Valid;
  }
  // 按名查询若只有目录项有效，可沿用目标编号再查属性，反过来则必须重新查名。
  co_return current;
}

// 按实际用于应答的键计数，避免把校验通过但未采用的副本算入。
void MetaCache::countClientCopies(std::span<const String> keys, const Access &access) {
  // 属性和目录项分别累计，同一名称查询可能同时用到两类副本。
  int64_t inodes = 0, entries = 0;
  // 遍历调用方确认已采用的键集合。
  for (const auto &key : keys) {
    // 按编码键识别应归属的统计类型。
    const auto family = familyOf(key);
    // 属性副本减少一次 inode 加载。
    if (family == Family::Inode) ++inodes;
    // 名称映射副本减少一次目录项加载。
    if (family == Family::Dentry) ++entries;
  }
  // 按调用来源和用户汇总复用的属性数。
  recordAccess(Kind::Inode, access, Outcome::Client, inodes);
  // 用相同上下文独立上报复用的目录项数。
  recordAccess(Kind::Dentry, access, Outcome::Client, entries);
}

// 压缩批内有效候选进行目录校验，再把结果和回填建议散回原位置。
CoTask<void> MetaCache::validate(std::span<const String> keys,
                                 std::span<const uint64_t> buckets,
                                 std::span<ValueCache::Handle> entries,
                                 std::span<Outcome> outcomes,
                                 std::vector<bool> &admit) {
  // 默认允许缺失项回源后驻留，校验发现写锁或不可读时再撤销。
  admit.assign(keys.size(), true);
  // 每个探针绑定对应点依赖桶和已选中副本的版本。
  std::vector<Probe> probes;
  // 保存探针在原请求中的下标，缺失项不占用探针位置。
  std::vector<size_t> probed;
  // 按请求顺序挑出仍有句柄的本机候选。
  for (size_t index = 0; index < keys.size(); ++index) {
    // 未命中或已因刷新被移除的键不必读取目录。
    if (!entries[index]) continue;
    if (unsafeSkipValidationForBenchmark_) {
      outcomes[index] = entries[index]->negative() ? Outcome::Negative : Outcome::Hit;
      continue;
    }
    // 在发出异步校验前固定候选版本，后来的回填不能替换它。
    probes.push_back(Probe{buckets[index], entries[index]->readVersion()});
    // 同步记录原位置，使返回的紧凑结果能还原输入顺序。
    probed.push_back(index);
  }
  // 没有需要校验的候选时避免一次空调用。
  if (probes.empty()) co_return;

  // Every hit is validated in one batch, whatever shard it belongs to. A key
  // under a write in flight (Locked), whose commit is about to invalidate it,
  // or on an unreadable shard is not worth reloading into the cache. This only
  // saves useless fills: every cached value is validated before use anyway.
  // 以整批探针为单位测量目录校验耗时。
  const auto begin = SteadyClock::now();
  // 将探针所有权交给校验协程，等待各桶按输入顺序返回判定。
  auto verdicts = co_await validator_.validate(std::move(probes));
  // 无论批内分片数多少，此处记录一次调用耗时。
  validateLatency.addSample(SteadyClock::now() - begin);
  // 按探针位置逐一处理结论，避免把缺失项与命中项混淆。
  for (size_t position = 0; position < probed.size(); ++position) {
    // 探针跳过了本地缺失项，先找回该键在原批次中的位置。
    const auto index = probed[position];
    // 记录命中类型或失败原因，并按对象身份移除不合格副本。
    outcomes[index] = settle(keys[index], entries[index], verdicts[position]);
    // 有效候选保留原句柄，后续仍可能抽样读库复核。
    if (verdicts[position] == Verdict::Valid) continue;
    // 校验失败都要回源，只有 Stale 允许再尝试缓存这次读到的值。
    admit[index] = verdicts[position] == Verdict::Stale;
    // 释放本批对失败候选的引用，让加载阶段将其列为缺失。
    entries[index].reset();
  }
}

// 对单个已固定的候选查询目录，并返回原始判定供调用方决定是否回填。
CoTask<Verdict> MetaCache::validateHit(uint64_t bucket, const ValueCache::Entry &entry) {
  // 单独计量这次校验，不包含调用方此前等待业务谓词的时间。
  const auto begin = SteadyClock::now();
  // 用候选自身版本检查分片下限、读取许可和桶状态。
  const auto verdict = co_await validator_.validateOne(Probe{bucket, entry.readVersion()});
  // 连同目录等待时间一起计入单次调用延迟。
  validateLatency.addSample(SteadyClock::now() - begin);
  // 保留过旧、锁定和不可用之间的区别。
  co_return verdict;
}

// 在访问目录前先过滤低于本进程刷新下限的本地副本。
ValueCache::Handle MetaCache::cached(std::string_view key, uint64_t floor, Outcome &outcome) {
  // 将数据库编码键转换为点缓存查找键。
  const auto lookup = cacheKey(key);
  // 取得持有型句柄，释放内部片锁后仍可访问原始版本和值。
  auto entry = values_.get(lookup);
  // 初始按未找到计数，尚未校验的候选不能提前算作命中。
  outcome = Outcome::Absent;
  // 刷新前的快照不能因目录戳较低而重新通过。
  if (entry && entry->readVersion() < floor) {
    // 按原对象身份删除，避免误删查询之后发布的新版本。
    values_.erase(lookup, entry);
    // 清空当前引用，让后续路径直接回源。
    entry.reset();
    // 区分因刷新被拒绝与本来没有记录两类情况。
    outcome = Outcome::Stale;
  }
  // 返回值仍需目录校验，非空只表示通过进程下限。
  return entry;
}

// 将单个目录结论落实到本地索引与访问分类。
MetaCache::Outcome MetaCache::settle(std::string_view key, const ValueCache::Handle &entry, Verdict verdict) {
  // 有效副本按有无值区分正常命中与名称不存在的命中。
  if (verdict == Verdict::Valid) return entry->negative() ? Outcome::Negative : Outcome::Hit;
  // 校验失败只删除所查对象，保留并发替换的新值。
  values_.erase(cacheKey(key), entry);
  // 版本落后按过旧计数，写入进行中和目录不可访问分别记录。
  return verdict == Verdict::Stale    ? Outcome::Stale
         : verdict == Verdict::Locked ? Outcome::Locked
                                      : Outcome::Unavailable;
}

// 给回源读取的字节建立统一所有者，是否驻留不改变本次应答内容。
Result<ValueCache::Handle> MetaCache::store(std::string_view key,
                                            uint64_t bucket,
                                            int64_t version,
                                            const std::optional<String> &value,
                                            bool admit) {
  // An uncached entry too: decoding reads the bytes from one owner.
  // 显式点查按逐键许可、值和分片状态决定驻留，后续查找还会用当时的刷新下限筛选。
  const bool cached = admit && cacheable(key, value, version) && readable(bucket);
  // 尝试发布前启用提交失效路径，避免后续跳过点查清理。
  if (cached) populated_.store(true, std::memory_order_relaxed);
  // 允许驻留时尝试按版本插入，即使未留下副本也返回本次快照句柄。
  auto entry = cached ? values_.put(cacheKey(key), uint64_t(version), viewOf(value))
                      // 不允许驻留时仅构造本次解码需要的临时条目。
                      : ValueCache::make(cacheKey(key), uint64_t(version), viewOf(value));
  // 条目过大无法构造句柄时返回数据损坏错误，不能当作键不存在。
  if (!entry) return makeError(StatusCode::kDataCorruption, fmt::format("value of {} too large", toHexString(key)));
  // 交给解码路径持有原始字节，避免借用即将销毁的事务结果。
  return entry;
}

// 将批量点查分为本地筛选、目录核验、抽样复核和限宽回源四步。
CoTask<std::vector<Result<ValueCache::Handle>>> MetaCache::load(IReadOnlyTransaction &txn,
                                                                std::span<const String> keys,
                                                                size_t concurrent,
                                                                std::span<Outcome> outcomes) {
  // 每个键保留一个桶编号，校验与后续回填复用。
  std::vector<uint64_t> buckets;
  // 按输入长度预留位置，保持各辅助数组下标一致。
  buckets.reserve(keys.size());
  // 按原顺序计算点依赖桶，正常路径使用完整编码键。
  for (const auto &key : keys) buckets.push_back(unsafeSkipValidationForBenchmark_ ? 0 : bucketOf(key));
  // 空句柄标识待回源位置，命中后由该数组暂持候选。
  std::vector<ValueCache::Handle> entries(keys.size());
  // 先禁止所有位置驻留，只有进入缓存读流程才由校验阶段决定是否开放。
  std::vector<bool> admit(keys.size(), false);
  // Every slot is assigned below; Result has no default constructor.
  // 用占位错误初始化等长结果，命中和回源路径分别覆盖自己的位置。
  std::vector<Result<ValueCache::Handle>> results(keys.size(), makeError(StatusCode::kUnknown));
  // 没有可用下限时不查本地，整批读取事务快照。
  if (const auto floor = readFloor()) {
    // 按同一下限选出所有候选，先排除刷新前的数据。
    for (size_t index = 0; index < keys.size(); ++index) entries[index] = cached(keys[index], *floor, outcomes[index]);
    // 等待批量校验，失败句柄被清空，回填建议按原下标写回。
    co_await validate(keys, buckets, entries, outcomes, admit);
    // The reloads of refused keys stay uncached below; this transaction's
    // ordinary reads do not readmit them either.
    // 任一键被拒就关闭本次事务尝试的普通读回填，其余键仍可由下方 store 单独回填。
    if (std::find(admit.begin(), admit.end(), false) != admit.end()) txn.disableCacheFill();
  }

  // 保存需要回源的原始下标，允许跳过中间已命中的键。
  std::vector<size_t> missed;
  // 将抽查任务位置映射回结果槽，供审计错误覆盖相应命中。
  std::vector<size_t> audited;
  // 暂存抽中的协程任务，收集完毕后统一等待。
  std::vector<CoTryTask<void>> audits;
  // 逐键分流到回源队列或已命中结果。
  for (size_t index = 0; index < keys.size(); ++index) {
    // 空句柄涵盖缺失、禁读以及校验未通过的情况。
    if (!entries[index]) {
      // 只记录下标，稍后按并发上限读取这些键。
      missed.push_back(index);
      // 缺失项没有可用于审计的本地内容。
      continue;
    }
    // 每个命中独立抽样，选中后仍须由审计协程申请名额。
    if (sampleAudit()) {
      // 保存任务对应的键位置，不能用任务序号直接索引结果。
      audited.push_back(index);
      // 复制一份句柄给审计协程，保证后面移动原句柄不影响比较。
      audits.push_back(auditValue(txn, keys[index], buckets[index], entries[index]));
    }
    // 将已验证的候选交给结果槽，抽查失败时还可覆盖它。
    results[index] = std::move(entries[index]);
  }
  // 仅在确有审计任务时等待本批复核。
  if (!audits.empty()) {
    // 等到所有审计结束后再开始回源，保留任务顺序对应的结果。
    auto checked = co_await folly::coro::collectAllRange(std::move(audits));
    // 逐项检查抽查结果，不能因一个失败丢掉其他位置的状态。
    for (size_t position = 0; position < audited.size(); ++position)
      // 把不一致错误写回对应命中槽，让操作层发现需要重试。
      if (!checked[position]) results[audited[position]] = makeError(std::move(checked[position]).error());
  }

  // 尚未取得事务版本时保留负占位值，首次回源后统一替换。
  int64_t version = -1;
  // 并发宽度至少为一，防止零配置使循环无法推进。
  const auto width = std::max<size_t>(concurrent, 1);
  // 仅分批加载未命中的键，每轮最多发出指定数量的读取。
  for (size_t first = 0; first < missed.size(); first += width) {
    // 末轮按剩余缺失项数缩短，使用排他终点。
    const auto last = std::min(first + width, missed.size());
    // These misses are admitted below at one version. The transaction's own
    // read hook would fetch the version and fill them again.
    // 当前批结果按任务顺序保存，值缺失与读取错误分别表示。
    std::vector<Result<std::optional<String>>> loaded;
    // 单个缺失项直接等待，无需额外的并发收集器。
    if (last == first + 1) {
      // 绕过普通回填钩子，稍后统一使用事务版本决定是否驻留。
      loaded.push_back(co_await txn.snapshotGetNoFill(keys[missed[first]]));
    } else {
      // 多项缺失时建立本轮共享同一事务快照的读取任务。
      std::vector<CoTryTask<std::optional<String>>> tasks;
      // 按本轮实际宽度预留任务位置。
      tasks.reserve(last - first);
      // 按缺失列表而非原始键数组的连续区间组织任务。
      for (size_t position = first; position < last; ++position)
        // 每项直接读取快照且禁止自动回填，避免与下方保存重复。
        tasks.push_back(txn.snapshotGetNoFill(keys[missed[position]]));
      // 等待本轮所有读取结束，按任务位置接收独立结果。
      loaded = co_await folly::coro::collectAllRange(std::move(tasks));
    }
    // 只有首轮需要显式获取一次事务快照版本。
    if (first == 0) {
      // The first reads start FDB's read-version future too; it is ready now.
      // 在第一批读取后取得已固定的读版本，后续轮次沿用。
      auto readVersion = co_await txn.getReadVersion();
      // 无法获得版本时整批缺失项都不能构造带版本的答复。
      if (!readVersion) {
        // 版本错误覆盖首轮已读和后续未读的全部缺失项，命中槽中的值或审计错误保持不变。
        for (auto index : missed) results[index] = makeError(readVersion.error());
        // 停止发起后续读取，避免产生无版本可标记的值。
        break;
      }
      // 记住本次事务版本，供各批回源结果共用。
      version = *readVersion;
    }
    // A transaction that has written reads its own uncommitted values.
    // 异步等待后再次确认事务没有写入或结束，防止发布未提交数据。
    checkCacheUsable(txn);
    // 遍历当前轮次，把局部结果还原到原请求位置。
    for (size_t position = first; position < last; ++position) {
      // 先从缺失列表取回原始键下标。
      const auto index = missed[position];
      // 当前轮的返回向量从零开始，需要减去本轮起点。
      auto &value = loaded[position - first];
      // 读取成功还可能是键不存在，交给保存逻辑区分是否能做负缓存。
      if (value) {
        // 逐键应用回填许可，并为本次读取保留独立字节所有权。
        results[index] = store(keys[index], buckets[index], version, *value, admit[index]);
      } else {
        // 单键读取失败只影响对应位置，不中断其他键的处理。
        results[index] = makeError(std::move(value).error());
      }
    }
  }
  // 返回与输入一一对应的句柄或错误，供上层按序解码。
  co_return results;
}

// 单键查询尽量使用已验证的本地值，其他情况通过同一事务回源。
CoTryTask<ValueCache::Handle> MetaCache::loadOne(IReadOnlyTransaction &txn, const String &key, Outcome &outcome) {
  // 若缓存当前不可读，保持绕过分类直到返回。
  outcome = Outcome::Bypass;
  // 为单键校验、审计和回填共用同一点依赖桶。
  const auto bucket = unsafeSkipValidationForBenchmark_ ? 0 : bucketOf(key);
  // 未确认缓存可用前只允许构造临时结果。
  bool admit = false;
  // 取得有效下限后才可以查本机副本并考虑回填。
  if (const auto floor = readFloor()) {
    // 普通缺失默认可保存回源结果，具体值仍由保存阶段筛选。
    admit = true;
    // 候选通过进程下限后还要检查目录记录。
    if (auto entry = cached(key, *floor, outcome)) {
      if (unsafeSkipValidationForBenchmark_) {
        outcome = entry->negative() ? Outcome::Negative : Outcome::Hit;
      } else {
        // 等待目录校验所选副本，期间句柄保持数据稳定。
        const auto verdict = co_await validateHit(bucket, *entry);
        // 保留校验失败原因并按身份清理无效候选。
        outcome = settle(key, entry, verdict);
        // See validate(): only a plain Stale makes the reload worth caching.
        // 有效或仅版本落后的桶允许回填，写锁定和不可用则拒绝。
        admit = verdict == Verdict::Valid || verdict == Verdict::Stale;
        // 禁用事务普通读回填，避免后续读取又保存不合适的值。
        if (!admit) txn.disableCacheFill();
      }
      // 只有正值或负值命中可以直接结束查询。
      if (servedLocally(outcome)) {
        // 抽中时先完成复核，确认差异则把重试错误交还上层。
        if (sampleAudit()) CO_RETURN_ON_ERROR(co_await auditValue(txn, key, bucket, entry));
        // 原句柄交给解码阶段，避免复制序列化内容。
        co_return entry;
      }
    }
  }

  // Admitted below at its own version; the transaction's read hook would fill it again.
  // 未命中时直接请求快照值，不让事务钩子重复回填。
  auto value = co_await txn.snapshotGetNoFill(key);
  // 取得与本次读取一致的版本，连不存在的结果也要带上标签。
  auto version = co_await txn.getReadVersion();
  // 版本获取失败优先返回，不能发布无版本结果。
  CO_RETURN_ON_ERROR(version);
  // 读取失败直接传播，只有正常的空值才能代表不存在。
  CO_RETURN_ON_ERROR(value);
  // 等待后确认事务仍符合缓存读约束。
  checkCacheUsable(txn);
  // 按本次准入结论选择保存或仅构造临时句柄。
  co_return store(key, bucket, *version, *value, admit);
}

// 批量属性查询按输入编号顺序返回独立的可选 inode 及访问来源。
CoTask<std::vector<Result<MetaCache::Cached<std::optional<Inode>>>>> MetaCache::inodes(IReadOnlyTransaction &txn,
                                                                                       std::span<const InodeId> ids,
                                                                                       size_t concurrent,
                                                                                       std::optional<Access> access) {
  // 开始批量查询前排除已写入或结束的跟踪事务。
  checkCacheUsable(txn);
  // 持有编码键直到异步加载和解码全部结束。
  std::vector<String> keys;
  // 每个输入编号对应一个完整数据库键。
  keys.reserve(ids.size());
  // 逐个编码属性键，保留重复编号及其原始位置。
  for (auto id : ids) keys.push_back(Inode::packKey(id));
  // 各位置默认记录绕过，实际访问时再改写。
  std::vector<Outcome> outcomes(ids.size(), Outcome::Bypass);
  // 批量校验并按并发上限读取缺失项。
  auto values = co_await load(txn, keys, concurrent, outcomes);
  // 按各位置最终分类合并上报本批属性访问。
  recordAccess(Kind::Inode, access, outcomes);

  // 外层向量维持顺序，内层结果分别承载解码错误或可选属性。
  std::vector<Result<Cached<std::optional<Inode>>>> inodes;
  // 预留与请求相同的结果容量。
  inodes.reserve(ids.size());
  // 对每个原始位置独立解包，不因单项失败提前结束。
  for (size_t index = 0; index < ids.size(); ++index)
    // 用对应键还原属性，并将本地是否直接回答写入命中标志。
    inodes.push_back(unpack<Inode>(keys[index], std::move(values[index]), servedLocally(outcomes[index])));
  // 批量属性查询和带状态的列目录可逐项检查错误。
  co_return inodes;
}

// 数据同步只尝试本机属性，未满足快速路径时由批处理执行正常事务。
CoTask<MetaCache::TryInode> MetaCache::tryInode(folly::FunctionRef<IReadOnlyTransaction &()> txn,
                                                InodeId id,
                                                folly::FunctionRef<CoTask<bool>(const Inode &)> predicate,
                                                std::optional<Access> access) {
  // 默认记为绕过，后续按查找和业务筛选结果更新。
  auto outcome = Outcome::Bypass;
  // 退出时统一上报一次访问，覆盖谓词拒绝等早退路径。
  SCOPE_EXIT { recordAccess(Kind::Inode, access, outcome); };
  // 先判断本机是否允许使用缓存及其最低读版本。
  const auto floor = readFloor();
  // 禁读时返回空候选，让批处理自行执行事务路径。
  if (!floor) co_return TryInode{};
  // 编码目标文件的点查键，后续业务检查与目录校验针对同一对象。
  const auto key = Inode::packKey(id);
  // 固定满足刷新下限的候选，跨业务谓词等待保留引用。
  auto entry = cached(key, *floor, outcome);
  // 本入口不负责加载缺失属性，直接向调用方报告未命中。
  if (!entry) co_return TryInode{};
  // 借用候选字节供解码，句柄仍在协程帧中。
  const auto bytes = entry->value();
  // 属性查询不支持负缓存，遇到空值须清理。
  if (!bytes) {
    // 仅移除这份异常副本，保护并发更新的同键记录。
    values_.erase(cacheKey(key), entry);
    // 将无内容的属性归入未找到。
    outcome = Outcome::Absent;
    // 回退给批处理，不能以此断言文件不存在。
    co_return TryInode{};
  }
  // 用完整键解析候选属性，尚未通过最终目录验证。
  auto inode = Inode::newUnpacked(key, *bytes);
  // 解码成功才等待业务条件检查，长度提示或归属检查不通过时放弃快速路径。
  if (!inode || !co_await predicate(*inode)) {
    // 候选不适用与目录判定过旧分开计数。
    outcome = Outcome::Unusable;
    // 保留原缓存项，交给事务路径重新判断请求能否成功。
    co_return TryInode{};
  }

  // 业务谓词可能等待归属查询，因此在其结束后才做最终目录检查。
  const auto bucket = bucketOf(key);
  if (unsafeSkipValidationForBenchmark_) {
    outcome = Outcome::Hit;
  } else {
    // 以先前固定的候选版本校验，覆盖谓词等待期间发生的写入。
    const auto verdict = co_await validateHit(bucket, *entry);
    // 依据目录判定更新访问结果并删除失效副本。
    outcome = settle(key, entry, verdict);
    // 无效时交回空属性，仅普通过旧允许批处理回源后继续回填。
    if (verdict != Verdict::Valid) co_return TryInode{.inode = std::nullopt, .admit = verdict == Verdict::Stale};
  }
  // 抽查确认差异时已熔断，这里返回空候选让批次走事务路径，不向上传递审计错误。
  if (sampleAudit() && !co_await auditValue(txn(), key, bucket, entry)) co_return TryInode{};
  // 返回独立解码的属性，调用方修改延迟长度应答不会改写缓存。
  co_return TryInode{.inode = std::move(*inode)};
}

// 单个属性读取将底层句柄转换为可选 inode，并附上版本和命中状态。
CoTryTask<MetaCache::Cached<std::optional<Inode>>> MetaCache::inode(IReadOnlyTransaction &txn,
                                                                    InodeId id,
                                                                    std::optional<Access> access) {
  // 调用缓存前确认跟踪事务仍允许读取外部副本。
  checkCacheUsable(txn);
  // 编码属性键，供查找及解码时恢复 inode 编号。
  const auto key = Inode::packKey(id);
  // 先按绕过初始化，具体分类由单键加载路径回写。
  auto outcome = Outcome::Bypass;
  // 等待本地验证或事务回源，保留错误供统一解包入口传播。
  auto value = co_await loadOne(txn, key, outcome);
  // 在解码前登记本次属性访问的来源或回源原因。
  recordAccess(Kind::Inode, access, outcome);
  // 用访问分类标明本地命中，缺失属性与读取错误分别返回。
  co_return unpack<Inode>(key, std::move(value), servedLocally(outcome));
}

// 读取指定父目录下的单个名称，允许复用通过校验的负缓存。
CoTryTask<MetaCache::Cached<std::optional<DirEntry>>> MetaCache::dirEntry(IReadOnlyTransaction &txn,
                                                                          InodeId parent,
                                                                          std::string_view name,
                                                                          std::optional<Access> access) {
  // 与属性查询一样，不能用缓存覆盖本事务已作的修改。
  checkCacheUsable(txn);
  // 先验证名称，非法输入不会参与键构造和缓存统计。
  CO_RETURN_ON_ERROR(DirEntry::validateName(name));
  // 父编号和名称共同编码，隔离不同目录下的同名项。
  const auto key = DirEntry::packKey(parent, name);
  // 默认按绕过处理，由加载阶段填写最终分类。
  auto outcome = Outcome::Bypass;
  // 复用单键查询，同时接受原始目录项和不存在的结果。
  auto value = co_await loadOne(txn, key, outcome);
  // 将负命中与普通未找到分别计入目录项统计。
  recordAccess(Kind::Dentry, access, outcome);
  // 解码目录项或返回带版本的空结果，供名称查询后续判断。
  co_return unpack<DirEntry>(key, std::move(value), servedLocally(outcome));
}

// 通过调用方事务读取完整目录页，只有具备可信目录戳时才考虑保存区间。
CoTryTask<MetaCache::ListPage> MetaCache::listFromFdb(IReadOnlyTransaction &txn,
                                                      InodeId parent,
                                                      std::string_view prev,
                                                      int32_t limit,
                                                      std::optional<uint64_t> cacheStamp) {
  // 有回填意图时记住刷新下限，纯回源无需检查缓存准入版本。
  const auto floor = cacheStamp ? readVersionFloor() : 0;
  // 用空名称编码父目录前缀，供限定扫描范围和提取名称。
  const auto prefix = DirEntry::packKey(parent, "");
  // 从上一页末名对应的键之后开始，避免重复返回游标本身。
  const auto beginKey = DirEntry::packKey(parent, prev);
  // 计算前缀的排他上界，防止扫描进入相邻目录。
  const auto endKey = kv::TransactionHelper::prefixListEndKey(prefix);
  // 快照读取原始键值，底层会续取短页直到达到上限或目录结束。
  auto loaded = co_await DirEntryList::snapshotLoadRaw(txn, {beginKey, false}, {endKey, false}, limit);
  // 范围读取或键序检查失败时不发布部分区间。
  CO_RETURN_ON_ERROR(loaded);
  // 只有准备缓存的页需要给原始数据标注实际快照版本。
  uint64_t readVersion = 0;
  // Only cache admission needs an explicit version. A previously fixed FDB
  // snapshot must not be labeled with a newer directory stamp.
  // 未取得可信目录戳时省去显式取版本的步骤。
  if (cacheStamp) {
    // 取得刚才提供目录字节的事务版本，不能用观察到的桶戳代替。
    auto version = co_await txn.getReadVersion();
    // 无法获取所需版本时把错误交给上层。
    CO_RETURN_ON_ERROR(version);
    // 负版本无法作为有效快照标签，报告数据损坏。
    if (*version < 0) co_return makeError(StatusCode::kDataCorruption, "negative listing read version");
    // 记录真实读版本，供刷新下限和抽样复查使用。
    readVersion = *version;
    // 事务快照落后于目录戳时仍可回答本次读取，但放弃缓存该页。
    if (uint64_t(*version) < *cacheStamp) cacheStamp.reset();
  }
  // 回源页保持默认未命中状态。
  ListPage result;
  // 保留数据库的续页提示，供调用方决定是否继续。
  result.more = loaded->hasMore;
  // 按实际返回行数预留解码对象的位置。
  result.entries.reserve(loaded->kvs.size());
  // 按数据库键序逐条解码，在整页成功前不发布缓存。
  for (const auto &kv : loaded->kvs) {
    // 用原始完整键和值还原目录项。
    auto entry = DirEntry::newUnpacked(kv.key, kv.value);
    // 任一项解码失败就返回错误，避免写入不可用的块。
    CO_RETURN_ON_ERROR(entry);
    // 转移已解码对象，原始键值仍留给后续回填。
    result.entries.push_back(std::move(*entry));
  }
  // 按该父目录实际返回的条目数更新访问统计。
  TopK::entries().add(parent, result.entries.size());
  // 快照满足目录戳且父前缀所在分片仍可读时才构造区间。
  if (cacheStamp && readable(MetaKeyPolicy::listing(parent).bucket())) {
    // 保存原游标、结束证据和两个版本，只有无需续读才能标记到达末尾。
    ListRangeCache::Range range{String(prev), !loaded->hasMore, *cacheStamp, readVersion, {}, {}};
    // 先计算剥离公共前缀后所需的字节容量。
    size_t bytes = 0;
    // 每项只保留名称后缀和原始值，不重复保存父目录前缀。
    for (const auto &kv : loaded->kvs) bytes += kv.key.size() - prefix.size() + kv.value.size();
    // 预留数据区以减少追加时的重新分配。
    range.bytes.reserve(bytes);
    // 每个名称和值各需一个排他结束偏移。
    range.ends.reserve(2 * loaded->kvs.size());
    // 逐项复制名称后缀和原始值，建立独立于事务结果的连续存储。
    for (const auto &kv : loaded->kvs) range.add(std::string_view(kv.key).substr(prefix.size()), kv.value);
    // 按回源前记录的下限筛选，每个子块发布时再与同目录驻留块比戳，无需再次读取远端桶。
    ranges_.put(parent, std::move(range), floor);
  }
  // 即使因预算或版本放弃缓存，仍返回本次事务解码出的完整页。
  co_return result;
}

// 从排他游标起拼接连续块，整页通过同一次父前缀验证后才能应答。
CoTryTask<MetaCache::ListPage> MetaCache::list(IReadOnlyTransaction &txn,
                                               InodeId parent,
                                               std::string_view prev,
                                               int32_t limit,
                                               std::optional<Access> access) {
  // 目录缓存不反映本事务未提交的变更，先检查事务使用条件。
  checkCacheUsable(txn);
  // 非正条数按 128 处理，先截到 4096 再向上对齐到整页，对齐后可能超过请求条数。
  limit = DirEntryList::alignLimit(limit, listPageSize_);
  // 若读开关关闭，退出时沿用绕过分类。
  auto outcome = Outcome::Bypass;
  // 通过退出守卫为整页记录一次最终分类，涵盖回源和错误返回。
  SCOPE_EXIT { recordAccess(Kind::List, access, outcome); };
  // 在查找首块前取得本次分页适用的刷新下限。
  const auto floor = readFloor();
  // 无可用下限时直接读事务快照，不提供目录戳以禁止区间回填。
  if (!floor) co_return co_await listFromFdb(txn, parent, prev, limit, std::nullopt);

  // 保留所有片段的拥有型句柄，异步观察期间不能换入后来发布的块。
  std::vector<ListSlice> slices;
  // 将对齐后的页长作为本轮最多可选择的条目数。
  const size_t budget = limit;
  // 累加已经取得连续覆盖的条目数量。
  size_t covered = 0;
  // 首轮从调用方游标开始，随后借用已保留块的末名。
  std::string_view cursor = prev;
  // 在拿到结束证据前保守认为可能还有后续条目。
  bool more = true;
  // 仅当前块内已有未取条目时能确定存在后继。
  bool definiteMore = false;
  // 单独记住因刷新下限而中断的情况，区别于普通区间缺口。
  bool expired = false;

  // Acquire immutable handles before observing the bucket: a concurrent fill
  // after that observation must not contribute unvalidated data to this page.
  // 只要本页仍有余额，就尝试从上一次停止的位置继续。
  while (covered < budget) {
    // 先固定能回答当前游标的只读块，再发起目录观察。
    auto range = ranges_.lookup(parent, cursor);
    // 中间有缺口就停止拼接，不能越过未知名称继续取后面的块。
    if (!range) break;
    // 按实际快照版本排除重新启用缓存前的数据。
    if (range->readVersion < *floor) {
      // Reclaim only the encountered obsolete block. The fresh fill also
      // replaces any other obsolete coverage using this version floor.
      // 仅删除遇到的旧对象，同起点的新块不受影响。
      ranges_.erase(parent, range);
      // 记录版本过旧，稍后按过旧原因统计本次回源。
      expired = true;
      // 当前页已不连续，需要从原始游标整体重读。
      break;
    }
    // 在块内跳过所有不大于游标的项，避免重复上一页末名。
    const auto first = range->upperBound(cursor);
    // 计算本块可用于当前页的剩余条目数。
    const size_t available = range->size() - first;
    // 只取页内剩余额度和本块可供条数中的较小值。
    const size_t count = std::min(available, budget - covered);
    // 本块还剩未选择的条目时，审计必须能读到真实后继。
    definiteMore = count < available;
    // 块内有剩余或尚未证明目录结束时，都需要向上层提示可能续读。
    more = count < available || !range->eof;
    // 将本块实际选择数量计入本页覆盖量。
    covered += count;
    // 即使取到零项也保留尾块，因为目录结束的证明同样需要校验。
    slices.push_back({range, first, count});
    // 已到目录末端或页长已满时无需继续寻找下一个块。
    if (!more || covered == budget) break;
    // A finite hit always has an entry strictly after cursor. Its last name
    // becomes the exclusive cursor for the next lookup. An EOF-only block
    // instead ends the loop above and still needs validation.
    // 以已持有块的末名推进排他游标，有限块保证此处至少有一条可取项。
    cursor = range->last();
  }

  // 要么取满整页，要么证明目录结束，才能作为完整候选。
  bool complete = covered == budget || !more;
  // Why the cache cannot answer, before the directory is observed.
  // A page the blocks do not fully cover is Absent: it is read from FDB.
  // 优先记录刷新过旧，其余按覆盖是否完整区分候选命中与普通缺失。
  outcome = expired ? Outcome::Stale : complete ? Outcome::Hit : Outcome::Absent;
  // 先初始化统一戳，正常路径要用下面的目录观察结果替换它。
  std::optional<uint64_t> cacheStamp = 0;  // One stable generation in unsafe mode too.
  // 正常请求对所有已固定切片共用一次父目录桶观察。
  if (!unsafeSkipValidationForBenchmark_) {
    // 只计量观察依赖桶的耗时，不包含前面的本地拼页。
    const auto begin = SteadyClock::now();
    // 即使覆盖不足也要观察目录，以便为回源页取得可信的回填戳。
    const auto observed = co_await validator_.observe(MetaKeyPolicy::listing(parent).bucket());
    // 将这一页的目录观察记为一次校验。
    validateLatency.addSample(SteadyClock::now() - begin);
    // 依赖桶被锁或不可用时，既不能使用候选也不能为新页提供戳。
    if (observed.verdict != Verdict::Valid) {
      // Only complete coverage was a candidate the verdict denies.
      // 只有原本完整的候选才把未命中原因改为目录拒绝。
      if (outcome == Outcome::Hit)
        // 区分有写入进行中和未获得可信目录状态。
        outcome = observed.verdict == Verdict::Locked ? Outcome::Locked : Outcome::Unavailable;
      // 清空候选戳，阻止后续事务结果在此次回源中进入区间缓存。
      cacheStamp.reset();
      // 强制整页走数据库读取，即使本地条数足够。
      complete = false;
      // 按原句柄逐块删除本次触及的对象，不影响并发替换的副本。
      for (const auto &slice : slices) ranges_.erase(parent, slice.range);
    } else {
      // 保存这次观察到的统一父目录戳，校验和回填使用同一依据。
      cacheStamp = observed.cacheStamp;
      // A parent-prefix write invalidates every older fragment, including
      // fragments outside this request. No persistent per-parent watermark.
      // 清理该父目录所有较旧的区间，包括当前页以外的块。
      ranges_.discardOlder(parent, *cacheStamp);
      // 查找各块之间可能插入新回填，已持有的切片即使被移出索引也须逐一比戳。
      for (const auto &slice : slices) {
        // 任一块版本戳与本次观察不同就不能拼成同一页。
        if (slice.range->cacheStamp != *cacheStamp) {
          // 将整页归类为版本过旧。
          outcome = Outcome::Stale;
          // 放弃全部已拼内容，防止把不同目录版本的区间混合应答。
          complete = false;
        }
      }
    }
  }
  // 缺口、过旧或校验失败都需要从原游标重读整页。
  if (!complete) {
    // 在等待数据库前释放所有切片，允许已退役块回收内存。
    slices.clear();  // Release retired payloads before waiting for FDB.
    // 沿用原始起点和对齐上限，按是否仍有可信戳决定能否回填。
    co_return co_await listFromFdb(txn, parent, prev, limit, cacheStamp);
  }

  // 只有完整且已通过正常校验的候选才可能抽中整页审计。
  if (sampleAudit())
    // 同时传递续读提示和确定后继证据，确认差异时直接传播重试错误。
    CO_RETURN_ON_ERROR(co_await auditList(txn, parent, prev, limit, slices, *cacheStamp, more, definiteMore));

  // All blocks, including an empty EOF proof, share one parent-bucket read.
  // Decode only the selected entries after that validation has succeeded.
  // 全部切片校验结束后才构造对外可见的目录页。
  ListPage result;
  // 将拼页阶段推导的续读提示传给上层。
  result.more = more;
  // 按选中条目数预留位置，空尾块无需空间。
  result.entries.reserve(covered);
  // 按原始拼接顺序解码每个切片。
  for (const auto &slice : slices) {
    // 任一切片解码失败时不能返回先前已经追加的部分条目。
    if (auto decoded = appendListEntries(parent, *slice.range, slice.first, slice.count, result.entries); !decoded) {
      // Every block was decoded once before it was cached.
      XLOGF(DFATAL, "Meta cache listing block of {} no longer decodes: {}", parent, decoded.error());
      // 将无法使用的缓存页改记为缺失。
      outcome = Outcome::Absent;
      // 按身份撤销解码异常的块，避免下次继续命中同一对象。
      ranges_.erase(parent, slice.range);
      // 从初始游标重读整页，仍可使用已观察的目录戳尝试修复缓存。
      co_return co_await listFromFdb(txn, parent, prev, limit, cacheStamp);
    }
  }
  // 与事务回源一致，按实际返回的条目数更新目录访问统计。
  TopK::entries().add(parent, result.entries.size());
  // 只有全部切片成功解码后才向调用方标明整页命中。
  result.hit = true;
  // 返回独立持有目录项的结果，局部切片随后释放。
  co_return result;
}

// 写事务成功后主动撤销被修改的本地点值，减少下一次无效校验。
void MetaCache::erase(std::span<const String> keys) {
  // The directory already fences these keys; dropping them spares the next
  // reader a validation that would fail.
  // A cache that never admitted a value has nothing to drop: spare every
  // write the shard locks, as on a cluster that never enables cached reads.
  // 从未尝试存入点值时跳过加锁，正确性仍由目录校验保障。
  if (!populated_.load(std::memory_order_relaxed)) return;
  // 逐个处理跟踪事务交回的已提交键。
  for (const auto &key : keys)
    // 只删除已识别的点查键，目录区间由父前缀版本在读取时淘汰。
    if (familyOf(key) != Family::None) values_.erase(cacheKey(key));
}

// 只读入口沿用跟踪事务创建过程，让读取回填与业务读写入口一致。
std::unique_ptr<kv::IReadOnlyTransaction> CacheAwareKVEngine::createReadonlyTransaction() {
  // 通过只读接口交出包装后的事务，调用方不获得写接口。
  return createReadWriteTransaction();
}

// 为基础引擎创建的新事务接入目录写入器与元数据键策略。
std::unique_ptr<kv::IReadWriteTransaction> CacheAwareKVEngine::createReadWriteTransaction() {
  // 转移底层事务并借用写入器和策略，底层创建为空时包装函数也返回空。
  return meta_cache_directory::client::trackTransaction(base_->createReadWriteTransaction(), writer_, policy_);
}

}  // namespace hf3fs::meta::server
