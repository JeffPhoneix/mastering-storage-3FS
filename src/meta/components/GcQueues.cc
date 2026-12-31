#include "GcQueues.h"

#include <algorithm>
#include <array>
#include <cstring>
#include <deque>
#include <folly/Random.h>
#include <folly/ScopeGuard.h>
#include <folly/String.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/lang/Bits.h>
#include <limits>
#include <linux/fs.h>

#include "common/kv/KeyPrefix.h"
#include "common/serde/Serde.h"
#include "common/utils/SerDeser.h"
#include "meta/components/FileHelper.h"
#include "meta/components/GcManager.h"
#include "meta/store/FileSession.h"
#include "meta/store/Inode.h"

namespace hf3fs::meta::server {
namespace {

// 统计发起的任务入队次数，事务重试也会经过该计数点。
monitor::CountRecorder gcEnqueue("meta_server.gc_enqueue");
// 统计提交成功后进入执行阶段的文件数，按来源和档位区分。
monitor::CountRecorder gcFilesEnqueued("meta_server.gc_files_enqueued");
// 仅累计已完成交接且清块成功的文件。
monitor::CountRecorder gcFilesCompleted("meta_server.gc_files_completed");
// 分别记录读会话占用和各文件档位的写会话占用。
monitor::CountRecorder gcBusy("meta_server.gc_busy");
// 统计根据条带和修改时间省去写会话查询的文件数。
monitor::CountRecorder gcSkipSessionCheck("meta_server.gc_skip_session_check");
// Age of the oldest task still stored in each execution lane; 0 when the lane is empty.
// 按执行档位上报本节点各分片队首的最大等待毫秒数。
monitor::ValueRecorder gcQueueHeadAgeMs("meta_server.gc_queue_head_age_ms", std::nullopt, false, true);

// Read-session state per pending inode whose directory owner answered.
// 暂存事务外查询到的读会话答复，仅供首次事务尝试使用。
struct ReadHolds {
  // 只收录有明确答复的 inode，缺项时不能推断无人读取。
  std::map<InodeId, ReadSessionState> states;
  // 查询完成时的墙钟时间，用于计算仍有读者时的重试期限。
  UtcTime checkedAt;
  // 从发起查询算起的单调时钟期限，避免墙钟调整影响答复有效性。
  SteadyTime validUntil;
};

// Idle small/medium files whose dynamic stripe has not reached its maximum may skip the
// session range read. Large files and a zero threshold always retain the check.
// 判断是否仍需在事务中查询这个文件的写会话。
bool gcNeedsSessionCheck(const Inode &inode, const GcConfig &config) {
  // 调用方已经验证对象为普通文件。
  const auto &file = inode.asFile();
  // 未启用动态条带、条带已满或文件达到大文件阈值都必须检查。
  if (!file.dynStripe || file.dynStripe >= file.layout.stripeSize || file.length >= config.large_file_size()) {
    return true;
  }
  // 小文件和中等文件使用各自的最短闲置时长。
  auto threshold = file.length < config.small_file_size() ? config.skip_session_check_small_file_mtime()
                                                          : config.skip_session_check_medium_file_mtime();
  // 零阈值关闭跳过机制，恰好达到闲置阈值也仍需查询。
  if (threshold == 0_s || inode.mtime + threshold >= UtcTime::now()) return true;
  // 仅在实际省去会话读时计数。
  gcSkipSessionCheck.addSample(1);
  XLOGF(DBG, "Skip session check for idle partial-stripe file {}", inode.id);
  // 返回假只免除本次写会话查询，后续仍需保存清块描述符。
  return false;
}

// 每五秒采样一次执行队列的积压时间。
constexpr Duration kHeadAgeInterval = 5_s;
// 用队列枚举项数约束静态规格表。
constexpr size_t kNumTypes = magic_enum::enum_count<GcQueueType>();
// 零字节把填充记录排在真实任务之前。
constexpr char kPaddingSpace = '\x00';
// 任务扫描以此字节限定子空间，避开填充数据。
constexpr char kTaskSpace = '\x01';
// 定时排序字段占八字节，单位为微秒。
constexpr size_t kTimeSize = sizeof(uint64_t);
// 提交时由数据库替换的版本戳固定占十字节。
constexpr size_t kVersionstampSize = 10;
// 版本戳后另有四字节序号，用于区分同一事务内的写入。
constexpr size_t kSeqSize = sizeof(uint32_t);

// 将固定宽度整数编码为按字节比较即可排序的键字段。
template <typename T>
void putBigEndian(std::string &out, T value) {
  // 先统一成高位在前的字节序，避免依赖写入端架构。
  auto big = folly::Endian::big(value);
  // 保留字段的全部字节，包括前导零。
  out.append(reinterpret_cast<const char *>(&big), sizeof(big));
}

// 从键视图头部取出一个大端字段，成功才推进视图。
template <typename T>
bool getBigEndian(std::string_view &in, T &value) {
  // 剩余字节不足时不读取也不改变游标。
  if (in.size() < sizeof(T)) return false;
  // 通过复制读取可能没有按整数边界对齐的字段。
  std::memcpy(&value, in.data(), sizeof(T));
  // 将键中的大端值还原为本机整数。
  value = folly::Endian::big(value);
  // 后续解析从紧邻该字段的下一字节开始。
  in.remove_prefix(sizeof(T));
  return true;
}

// 将墙钟时间转为入口和重试队列共用的排序前缀。
std::string timeOrder(UtcTime time) {
  std::string out;
  // 负时间钳到零，防止转无符号后落到队尾。
  putBigEndian(out, static_cast<uint64_t>(std::max<int64_t>(0, time.toMicroseconds())));
  return out;
}

}  // namespace

// Static description of one queue type. `versionstamped` queues have no wall-clock eligibility;
// exec-file also sorts by priority before commit order. The other queues sort by time first.
// `executes` says whether the queue's own tasks run on the
// workers or are only handed over to another queue. The blob entry queue has both: tombstones wait
// and are then swept straight from it. `shards` is the number of logical queues of this type per
// node, each with a separate key range that can be split and padded to spread FDB writes.
// 一份规格同时约束持久化键、任务解码和扫描去向。
struct GcQueues::Spec {
  // 类型名用于日志、周期任务名和入队统计。
  std::string_view name;
  // 同一节点上该类型拥有的独立键区间数。
  size_t shards;
  // 为真时不带墙钟排序字段，所有类型仍然都有提交版本戳。
  bool versionstamped;
  // 为真时扫描器直接派发工作，否则只做事务交接。
  bool executes;
  // 固定类型从此处确定载荷，混合重试队列改从键中读取。
  std::optional<Kind> kind;
};

// 按枚举顺序查找队列规则，编码和消费共享同一份定义。
const GcQueues::Spec &GcQueues::spec(Type type) {
  // Ordered like GcQueueType; the assert forces a new entry when the enum grows.
  // 表中两项布尔值依次表示无需时间门槛和直接派发。
  static const std::array<Spec, kNumTypes> specs{{
      // 待回收文件分四片等待，到期后还需检查会话。
      {"entry-file", 4, false, false, Kind::PendingFile},
      // 普通目录先等待，再转入目录执行队列。
      {"entry-dir", 1, false, false, Kind::Directory},
      // 对象目录到期后从入口直接派发清扫。
      {"entry-blob", 1, false, true, Kind::Blob},
      // 普通目录按版本戳和序号取出，独立工作池可并发执行，完成顺序不限。
      {"exec-dir", 1, true, true, Kind::Directory},
      // 文件执行分四片，片内先按优先级再按提交顺序排列。
      {"exec-file", 4, true, true, Kind::FileBatch},
      // 重试按到期时间排序，各类任务共享一个分片。
      {"retry", 1, false, false, std::nullopt},
  }};
  // 枚举数量变化时要求同步检查规格表。
  static_assert(kNumTypes == 6, "add the new GcQueueType to the spec table");
  // 将枚举值映射到表中位置，不能直接信任外部键字节。
  auto index = magic_enum::enum_index(type);
  // 内部传入未知类型会触发致命日志，解码入口须先过滤。
  XLOGF_IF(FATAL, !index, "invalid GC queue type {}", (int)type);
  return specs[*index];
}

// 初始化、选片和范围校验都以规格表中的固定分片数为准。
size_t GcQueues::shards(Type type) { return spec(type).shards; }

// 返回与监控和扫描任务共用的队列名。
std::string_view GcQueues::typeName(Type type) { return spec(type).name; }

// 把任务值的种类映射为入队错配时可读的名称。
std::string_view GcQueues::kindName(Kind kind) {
  // 待检查文件和已具备清块描述的批次在诊断中分开标识。
  switch (kind) {
    case Kind::PendingFile:
      return "pending-file";
    case Kind::FileBatch:
      return "file-batch";
    case Kind::Directory:
      return "directory";
    case Kind::Blob:
      return "blob";
  }
  // 未知枚举只生成兜底名称，不能据此解码任务。
  return "unknown";
}

// 入口和重试按时间截断扫描范围，执行队列无需等待。
bool GcQueues::timed(Type type) { return !spec(type).versionstamped; }

// 按键布局拼出一个逻辑队列的公共前缀。
std::string GcQueues::queuePrefix(QueueId id) {
  // 先隔离回收队列与其他元数据键空间。
  std::string key = Serializer::serRawArgs(kv::KeyPrefix::GcQueue);
  // 固定宽度节点号使同一节点的队列连续排列。
  putBigEndian(key, id.node.toUnderType());
  // 类型占一字节，区分同节点下的不同阶段。
  key.push_back(static_cast<char>(id.type));
  // 分片号是公共前缀末字节，后面才区分任务与填充。
  key.push_back(static_cast<char>(id.shard));
  return key;
}

// 所有任务点读和范围读都限定在任务子空间内。
std::string GcQueues::taskPrefix(QueueId id) { return queuePrefix(id) + kTaskSpace; }

std::string GcQueues::paddingPrefix(QueueId id) { return queuePrefix(id) + kPaddingSpace; }

std::string GcQueues::paddingKey(QueueId id, uint32_t index) {
  auto key = paddingPrefix(id);
  putBigEndian(key, index);
  return key;
}

// 从不同阶段取出其时间含义，兼容没有执行入队时间的旧记录。
std::optional<UtcTime> GcQueues::timeOf(const Entry &entry) {
  // 文件键首是优先级，等待起点只能从批次值取。
  if (entry.queueId.type == Type::ExecFile) return entry.as<GcFileBatch>().execEnqueuedAt;
  // 目录执行键以版本戳开头，计时也依赖值中的可选字段。
  if (entry.queueId.type == Type::ExecDir) return entry.as<GcDirectory>().execEnqueuedAt;
  // 其他非定时键不能把版本戳误作墙钟。
  if (!timed(entry.queueId.type)) return std::nullopt;
  // 使用局部视图读取后缀，保留原键供删除和去重。
  auto rest = std::string_view(entry.sortKey);
  uint64_t micros = 0;
  // 时间字段不完整时报告时间不可用。
  if (!getBigEndian(rest, micros)) return std::nullopt;
  // 同样的微秒字段在入口表示入队时刻，在重试表示到期时刻。
  return UtcTime::fromMicroseconds(micros);
}

kv::Versionstamp GcQueues::versionstampOf(const Entry &entry) {
  kv::Versionstamp stamp{};
  if (entry.sortKey.size() >= kVersionstampSize + kSeqSize) {
    std::memcpy(stamp.data(), entry.sortKey.data() + entry.sortKey.size() - kVersionstampSize - kSeqSize, stamp.size());
  }
  return stamp;
}

// 用键指定的具体结构解释值，拒绝未知任务种类。
Result<GcQueues::Payload> GcQueues::decodePayload(Kind kind, std::string_view value) {
  // 统一把不同结构的解码结果包装进任务变体。
  auto load = [&](auto payload) -> Result<Payload> {
    // 解码失败原样传递底层错误，由外层关联完整键。
    if (auto result = serde::deserialize(payload, value); !result) return makeError(std::move(result.error()));
    // 移交已填充的具体值，变体下标同时确定任务种类。
    return Payload{std::move(payload)};
  };
  // 按持久化种类选取唯一对应的反序列化目标。
  switch (kind) {
    // 待处理文件只需恢复仍可查询的 inode 编号。
    case Kind::PendingFile:
      return load(GcPendingFile{});
    // 执行批次须恢复清块所需的文件布局。
    case Kind::FileBatch:
      return load(GcFileBatch{});
    // 目录任务保留待处理根及其已记录的进度。
    case Kind::Directory:
      return load(GcDirectory{});
    // 对象目录还要恢复上一次清扫的尝试标记。
    case Kind::Blob:
      return load(GcBlob{});
  }
  // 不认识的类型无法安全解释值，按元数据不一致返回。
  return makeError(MetaCode::kInconsistent, fmt::format("invalid GC task kind {}", (int)kind));
}

// 从原始记录恢复队列身份、排序后缀和强类型任务。
Result<GcQueues::Entry> GcQueues::decode(std::string_view key, std::string_view value) {
  Entry entry;
  // 复制完整键，使后续工作回调不依赖范围读缓冲区。
  entry.taskKey = std::string(key);
  // 另用视图逐段消耗前缀，不破坏完整任务身份。
  auto rest = key;
  static const auto prefix = Serializer::serRawArgs(kv::KeyPrefix::GcQueue);
  uint32_t node;
  // 统一为格式错误附上二进制键的十六进制表示。
  auto invalid = [&](std::string_view what) {
    return makeError(MetaCode::kInconsistent, fmt::format("invalid GC queue key {}: {}", folly::hexlify(key), what));
  };
  // 先排除来自其他元数据空间的键。
  if (!rest.starts_with(prefix)) return invalid("prefix");
  // 去掉固定空间标记后才是节点编号。
  rest.remove_prefix(prefix.size());
  // 先读节点号，再检查类型和分片之后的任务标记，排除同一队列内的填充键。
  if (!getBigEndian(rest, node) || rest.size() < 3 || rest[2] != kTaskSpace) return invalid("layout");
  // 按无符号字节解释类型，避免直接用非法值查询规格表。
  auto type = magic_enum::enum_cast<Type>(static_cast<uint8_t>(rest[0]));
  // 未定义的队列类型无法确定后续布局。
  if (!type) return invalid("type");
  // 原样保留节点号和分片字节，这里不校验节点是否非零或分片是否越界。
  entry.queueId = QueueId{flat::NodeId(node), *type, static_cast<uint8_t>(rest[1])};
  // 跳过类型、分片和任务标记，独立保存用于排序和去重的部分。
  entry.sortKey = std::string(rest.substr(3));
  // 先按队列取默认种类，重试队列此时没有固定值。
  auto kind = spec(*type).kind;
  // 每种任务都必须包含版本戳与事务内序号。
  size_t expected = kVersionstampSize + kSeqSize;
  // 定时队列额外占用八字节时间。
  if (timed(*type)) expected += kTimeSize;
  // 重试任务共用键区间，需要额外识别值的种类。
  if (*type == Type::Retry) {
    // 把时间后的种类字节计入预期长度。
    expected += 1;
    // 只在整个后缀长度正确时读取类型标签。
    if (entry.sortKey.size() == expected)
      // 时间字段之后的首字节决定本次重试应恢复哪种值。
      kind = magic_enum::enum_cast<Kind>(static_cast<uint8_t>(entry.sortKey[kTimeSize]));
    // 长度错误或种类未知都不能派发重试任务。
    if (!kind) return invalid("retry kind");
  // 文件执行键在版本戳前还带一个优先级字节。
  } else if (*type == Type::ExecFile) {
    expected += 1;
  }
  // 拒绝截断和多余尾部，避免误认任务身份。
  if (entry.sortKey.size() != expected) return invalid("order length");
  // 仅在键格式完整后按确定的结构解码值。
  auto payload = decodePayload(*kind, value);
  // 解码失败按持久化数据异常返回并保留原始原因。
  if (!payload) {
    return makeError(MetaCode::kInconsistent,
                     fmt::format("invalid GC task {}: {}", folly::hexlify(key), payload.error()));
  }
  // 由记录持有载荷，供后续按种类访问。
  entry.payload = std::move(*payload);
  // 键决定扫描档位，值决定工作池优先级，两者必须一致。
  if (*type == Type::ExecFile && static_cast<uint8_t>(entry.sortKey.front()) != entry.as<GcFileBatch>().priority) {
    return invalid("priority");
  }
  return entry;
}

// 将按文件长度划定的档位映射为键首优先级。
uint8_t GcQueues::filePriority(uint64_t length, const GcConfig &config) {
  // 复用管理器的大小阈值，使入队和统计按相同口径分档。
  switch (GcManager::fileLane(length, config)) {
    // 小文件排在较大文件后，允许多个文件共用一个执行任务。
    case GcManager::GcLane::FILE_SMALL:
      return GcFilePriority::kSmall;
    // 大文件优先于中等文件进入剩余名额。
    case GcManager::GcLane::FILE_LARGE:
      return GcFilePriority::kLarge;
    // 超大文件的键首字节最小，按键扫描时最先遇到。
    case GcManager::GcLane::FILE_XLARGE:
      return GcFilePriority::kXLarge;
    // 中等文件及未单列的档位采用中间优先级。
    default:
      return GcFilePriority::kMedium;
  }
}

// 读取管理器动态发布的入口等待时长。
Duration GcQueues::entryDelay(Type type) const {
  // 每个入口独立读取纳秒数，无需与其他档位组成一致快照。
  switch (type) {
    // 文件使用管理器最近一次发布的文件延迟。
    case Type::EntryFile:
      return Duration(std::chrono::nanoseconds(manager_.gcFileDelayNs_.load(std::memory_order_relaxed)));
    // 普通目录等待期与文件独立调整。
    case Type::EntryDir:
      return Duration(std::chrono::nanoseconds(manager_.gcDirectoryDelayNs_.load(std::memory_order_relaxed)));
    // 对象目录采用保护缓存布局写入者的专用等待期。
    case Type::EntryBlob:
      return Duration(std::chrono::nanoseconds(manager_.gcBlobDelayNs_.load(std::memory_order_relaxed)));
    // 重试已按到期时间编码，执行队列也不追加延迟。
    default:
      return 0_s;
  }
}

// 为新任务选择负责消费的节点和逻辑分片。
GcQueues::QueueId GcQueues::pick(Type type) const {
  // 默认写回本节点，路由候选为空时也沿用它。
  auto node = manager_.nodeId_;
  // 仅在开启分布式回收时允许把任务发往其他节点。
  if (manager_.config_.gc().distributed_gc()) {
    // 读锁覆盖候选数量和下标访问，避免刷新时换成更短的数组。
    auto nodes = writable_.rlock();
    // 在锁内复制选中的节点号，离开作用域后即可释放读锁。
    if (!nodes->empty()) node = (*nodes)[folly::Random::rand64(nodes->size())];
  }
  // 在该类型的固定分片数内随机选片，不持锁等待数据库。
  return QueueId{node, type, folly::Random::rand64(shards(type))};
}

// 在调用者事务中构造一个带提交版本戳的任务写入。
CoTryTask<void> GcQueues::append(IReadWriteTransaction &txn,
                                 Type type,
                                 Payload payload,
                                 std::optional<UtcTime> time,
                                 std::optional<QueueId> queue) {
  // 变体下标与持久化种类枚举必须保持一致。
  auto kind = static_cast<Kind>(payload.index());
  // 查询目标队列允许的载荷，重试队列允许混合种类。
  auto expected = spec(type).kind;
  // 固定类型错配或定时队列缺时间都会产生无法正确消费的键。
  if ((expected && *expected != kind) || (timed(type) && !time)) {
    XLOGF(DFATAL, "GC {} task appended to {} (time {})", kindName(kind), typeName(type), time.has_value());
    // 在计数和登记写入之前返回内部调用错误。
    co_return makeError(MetaCode::kFoundBug, "GC task does not fit its queue");
  }
  // 此时只记录入队尝试，事务尚未确认提交。
  gcEnqueue.addSample(1, {{monitor::TagKey::kInstance, std::string(typeName(type))}});
  // 指定原队列可保持续排归属，否则重新选节点和分片。
  auto id = queue ? *queue : pick(type);
  // 显式队列与请求类型不一致会让读写双方使用不同格式。
  XLOGF_IF(DFATAL, id.type != type, "GC task for {} written into {}", typeName(type), typeName(id.type));
  // 从任务子空间开始构造键，以下字节决定片内顺序。
  auto key = taskPrefix(id);
  // 入口附入队时间，重试附下次允许处理的时间。
  if (timed(type)) key += timeOrder(*time);
  // 多种载荷共用重试队列，必须把种类写进键。
  if (type == Type::Retry) key.push_back(static_cast<char>(kind));
  // The file queue is a priority queue: the priority byte sorts large batches ahead of small
  // ones, and the versionstamp keeps commit order inside one priority.
  // 文件执行键先写优先级，使同档位内才按提交顺序比较。
  if (type == Type::ExecFile) key.push_back(static_cast<char>(std::get<GcFileBatch>(payload).priority));
  // 记录占位符起点，供数据库提交时定位替换。
  auto offset = key.size();
  // 预留十字节空间接收实际提交版本戳。
  key.append(kVersionstampSize, '\xff');
  // 原子取号区分同一提交中的多条任务，无需借它发布其他状态。
  putBigEndian(key, seq_.fetch_add(1, std::memory_order_relaxed));
  // Sample inside this transaction attempt. Retries and directory continuations start a new
  // execution-queue wait; timed entry/retry delays are deliberately excluded.
  // 每次进入文件执行队列都重新计算等待起点。
  if (type == Type::ExecFile) std::get<GcFileBatch>(payload).execEnqueuedAt = UtcTime::now();
  // 目录续排同样只计本轮进入执行队列后的等待。
  if (type == Type::ExecDir) std::get<GcDirectory>(payload).execEnqueuedAt = UtcTime::now();
  // 只序列化实际载荷，解码类型由队列和重试标签提供。
  auto value = std::visit([](const auto &p) { return serde::serialize(p); }, payload);
  // 返回登记版本戳写入的结果，最终可见性取决于外层提交。
  co_return co_await txn.setVersionstampedKey(key, offset, value);
}

namespace {
// 在一个事务快照内拼接短页，直到收满请求条数或抵达范围末端。
CoTryTask<std::vector<GcQueues::Entry>> listRange(IReadOnlyTransaction &txn,
                                                  IReadOnlyTransaction::KeySelector begin,
                                                  std::string_view end,
                                                  size_t limit) {
  // 解码后的记录独立持有键，后续可借用末键继续取页。
  std::vector<GcQueues::Entry> entries;
  // 每轮只请求尚缺的记录，零上限不会发起读取。
  while (entries.size() < limit) {
    // 将剩余条数缩到数据库接口可接受的有符号范围。
    auto count = static_cast<int32_t>(std::min<size_t>(limit - entries.size(), std::numeric_limits<int32_t>::max()));
    // 快照读不添加整段范围的读冲突，转移时只为选中的任务键补上读冲突。
    auto result = co_await txn.snapshotGetRange(begin, {end, false}, count);
    // 范围读失败时丢弃此前收集的部分结果。
    CO_RETURN_ON_ERROR(result);
    // 空页不能指示还有后续，单页也不能超过所请求条数。
    if ((result->kvs.empty() && result->hasMore) || result->kvs.size() > size_t(count)) {
      co_return makeError(MetaCode::kInconsistent, "invalid GC queue scan page");
    }
    // 按数据库键序逐个还原任务，保留相同优先级内的先后关系。
    for (const auto &kv : result->kvs) {
      // 在任务离开原始页面前复制键并验证值。
      auto entry = GcQueues::decode(kv.key, kv.value);
      // 遇到坏记录整次读取失败，不能跳过它继续派发。
      if (!entry) {
        XLOGF(DFATAL, "GC queue record {} cannot be decoded: {}", folly::hexlify(kv.key), entry.error());
        CO_RETURN_ERROR(entry);
      }
      // 将有效任务移入结果，下一次范围读无需保留原始页面。
      entries.push_back(std::move(*entry));
    }
    // 只有明确读完范围才按不足上限的结果结束。
    if (!result->hasMore) break;
    // FDB may return a short page before reaching the requested row limit. Continue within this
    // same snapshot; otherwise an in-flight short page can hide undispatched work behind it.
    // 排除已经返回的末键，避免短页重复占用窗口。
    begin = {entries.back().taskKey, false};
  }
  co_return entries;
}
}  // namespace

// 把完整续读键和相对排序上界转换成单队列扫描范围。
CoTryTask<std::vector<GcQueues::Entry>> GcQueues::list(IReadOnlyTransaction &txn,
                                                       QueueId id,
                                                       std::string_view after,
                                                       std::string_view until,
                                                       size_t limit) {
  // 起点只覆盖所选分片的任务，不包含填充键。
  auto prefix = taskPrefix(id);
  // 拒绝其他队列的游标，防止跨分片续读。
  if (!after.empty() && !after.starts_with(prefix)) {
    co_return makeError(StatusCode::kInvalidArg, "GC cursor does not belong to the selected queue's task range");
  }
  // 空上界覆盖整个任务区，否则在指定排序后缀之前停止。
  auto end = until.empty() ? kv::TransactionHelper::prefixListEndKey(prefix) : prefix + std::string(until);
  // 首次从任务前缀开始，续读时保留调用者给出的完整键。
  auto begin = after.empty() ? std::move(prefix) : std::string(after);
  // 包含首次起点并排除续页游标，始终排除右端点。
  co_return co_await listRange(txn, {begin, after.empty()}, end, limit);
}

// 只读指定档位的第一条任务，为队首等待时间提供样本。
CoTryTask<std::optional<GcQueues::Entry>> GcQueues::head(IReadOnlyTransaction &txn,
                                                         QueueId id,
                                                         std::string_view from,
                                                         std::string_view until) {
  // 先固定节点和分片，档位边界只改变排序后缀。
  const auto prefix = taskPrefix(id);
  // 空下界从整个任务区起点开始。
  const auto begin = prefix + std::string(from);
  // 最后一档没有下个优先级，使用任务区排他上界。
  const auto end = until.empty() ? kv::TransactionHelper::prefixListEndKey(prefix) : prefix + std::string(until);
  // 用左闭右开区间取一条，避免把下一档队首算进当前档。
  auto page = co_await txn.snapshotGetRange({begin, true}, {end, false}, 1);
  CO_RETURN_ON_ERROR(page);
  // 区分确实没有积压和后端返回了无法推进的空页。
  if (page->kvs.empty()) {
    // 有后续却没有首项时不能上报空队列。
    if (page->hasMore) co_return makeError(MetaCode::kInconsistent, "invalid GC queue head page");
    // 正常空区间用空值表示，区别于读取失败。
    co_return std::nullopt;
  }
  // 解码队首以获取执行载荷中可选的入队时间。
  auto entry = decode(page->kvs.front().key, page->kvs.front().value);
  // 坏记录使本档样本不可用，不能据此重置指标。
  CO_RETURN_ON_ERROR(entry);
  co_return std::move(*entry);
}

// 生成监控和文件派发共用的有序分档边界。
const auto &GcQueues::fileLaneBounds() {
  // 固定优先级只需构造一次，后续调用借用静态数组。
  static const auto bounds = [] {
    // Empty outer bounds extend the first and last ranges to the ends of the queue.
    // 相邻两个边界确定一档，首尾空串分别延伸至整个范围两端。
    std::array<std::string, GcManager::kFileLanes.size() + 1> bounds;
    // 从第二档起用其优先级作为前一档的排他上界。
    for (size_t i = 1; i < GcManager::kFileLanes.size(); ++i) {
      // 单字节边界与文件任务键的首个排序字节一致。
      bounds[i] = static_cast<char>(GcManager::kFileLanes[i].priority);
    }
    return bounds;
  }();
  return bounds;
}

// 比较本节点各分片的队首年龄，按执行档位上报。
CoTask<void> GcQueues::reportHeadAges() {
  // 各档共用只读事务，便于比较同一快照下的积压。
  auto txn = manager_.kvEngine_->createReadonlyTransaction();
  // 固定采样时刻，避免后读的分片额外算入扫描耗时。
  const auto now = UtcTime::now();
  // 每次调用汇总一个档位在所有本地分片的队首。
  auto report = [&](Type type, GcManager::GcLane lane, std::string_view from, std::string_view until) -> CoTask<void> {
    // 无可用时间戳时维持零值，负年龄也不会降低它。
    Duration oldest = 0_s;
    // 逐个检查本节点持有的分片，不跨节点合并。
    for (const auto &[id, queue] : local_) {
      // 跳过其他队列类型，避免按错误的排序规则解释键。
      if (id.type != type) continue;
      // 只查询该分片落在指定档位内的第一项。
      auto entry = co_await head(*txn, id, from, until);
      // 任一分片读取失败都放弃本档更新，保留此前指标。
      if (!entry) {
        // Keep the previous value rather than reporting a misleading empty lane.
        XLOGF_EVERY_MS(WARN,
                       60000,
                       "GC queue head age of {} shard {} lane {} unavailable: {}",
                       typeName(id.type),
                       id.shard,
                       GcManager::instanceOf(lane),
                       entry.error());
        co_return;
      }
      // Every execution-queue append records the time; clamp negative ages from cross-node clock skew.
      // 空分片或缺少时间字段的旧记录不贡献样本。
      if (auto enqueuedAt = *entry ? timeOf(**entry) : std::nullopt) {
        // 取所有可用队首中等待最久的时间，并用零抵消时钟偏差。
        oldest = std::max(oldest, Duration(now - *enqueuedAt));
      }
    }
    // 按工作档位标记毫秒值，全部为空时写零。
    gcQueueHeadAgeMs.set(oldest.asMs().count(), {{monitor::TagKey::kInstance, GcManager::instanceOf(lane)}});
  };
  // 与实际分派共享边界，确保监控覆盖相同的任务集合。
  const auto &bounds = fileLaneBounds();
  // 文件按优先级分开报告，避免某一档的积压被其他档掩盖。
  for (size_t i = 0; i < GcManager::kFileLanes.size(); ++i) {
    // 使用当前档起点到下一档起点之前的任务。
    co_await report(Type::ExecFile, GcManager::kFileLanes[i].lane, bounds[i], bounds[i + 1]);
  }
  // 普通目录只有一个执行档位，读取整个任务区。
  co_await report(Type::ExecDir, GcManager::GcLane::DIRECTORY, {}, {});
}

// 读取一页原始键值，保留搬移事务所需的范围冲突。
CoTryTask<IReadOnlyTransaction::GetRangeResult> GcQueues::listRaw(IReadOnlyTransaction &txn,
                                                                  QueueId source,
                                                                  size_t limit,
                                                                  std::string_view after) {
  // 校验节点、类型、分片下标和正条数，先确认类型再查分片数。
  if (!source.node || !magic_enum::enum_contains(source.type) || source.shard >= shards(source.type) || !limit) {
    co_return makeError(StatusCode::kInvalidArg, "invalid GC queue source or scan limit");
  }
  // 限定任务子空间，跨节点搬移不会改变填充键。
  const auto prefix = taskPrefix(source);
  // 完整游标必须与源队列前缀一致。
  if (!after.empty() && !after.starts_with(prefix)) {
    co_return makeError(StatusCode::kInvalidArg, "GC cursor does not belong to the selected task range");
  }
  // 用任务前缀的后继限制读取范围。
  const auto end = kv::TransactionHelper::prefixListEndKey(prefix);
  // 防止大条数转换成负的数据库读取上限。
  const auto count = static_cast<int32_t>(std::min<size_t>(limit, std::numeric_limits<int32_t>::max()));
  // 普通范围读包含首次起点、排除续页末键，并与并发修改建立冲突。
  auto page =
      co_await txn.getRange({after.empty() ? std::string_view(prefix) : after, after.empty()}, {end, false}, count);
  CO_RETURN_ON_ERROR(page);
  // 拒绝无进展的分页结果或超出本次请求条数的页面。
  if ((page->kvs.empty() && page->hasMore) || page->kvs.size() > size_t(count)) {
    co_return makeError(MetaCode::kInconsistent, "invalid GC queue scan page");
  }
  // 返回单页及其后续标记，不解码也不主动拼接短页。
  co_return std::move(*page);
}

// 在调用者事务内将一页任务按轮转顺序转交给其他节点。
CoTryTask<size_t> GcQueues::move(IReadWriteTransaction &txn,
                                 QueueId source,
                                 std::span<const flat::NodeId> targets,
                                 size_t limit,
                                 size_t targetOffset) {
  // 源必须是有效分片，且至少有一个目标和一个可搬名额。
  if (!source.node || !magic_enum::enum_contains(source.type) || source.shard >= shards(source.type) ||
      targets.empty() || !limit) {
    co_return makeError(StatusCode::kInvalidArg, "invalid GC move source, targets or limit");
  }
  // 先登记源节点，使目标校验同时排除搬回原处。
  std::set<flat::NodeId> nodes{source.node};
  // 在读取任何任务前验证整个目标列表。
  for (auto target : targets) {
    // 零节点、重复目标和源节点都会破坏目标分配约束。
    if (!target || !nodes.insert(target).second) {
      co_return makeError(StatusCode::kInvalidArg, "GC move targets must be distinct nodes other than the source");
    }
  }

  // 保留源前缀长度，便于原样取出排序后缀。
  const auto prefix = taskPrefix(source);
  // 从队首取受单批条数约束的一页，已提交的搬移会缩短源队列。
  auto page = co_await listRaw(txn, source, std::min(limit, kMoveBatchSize));
  CO_RETURN_ON_ERROR(page);
  // 从跨批偏移恢复目标下标，字节与条数只统计当前事务。
  size_t moved = 0, bytes = 0, targetIndex = targetOffset % targets.size();
  // 按源键顺序处理本页，预算用完时剩余项保留在原处。
  for (const auto &record : page->kvs) {
    // 再次核对前缀，避免截错后缀后写到目标队列。
    if (!record.key.starts_with(prefix)) co_return makeError(MetaCode::kInconsistent, "invalid GC move task prefix");
    // 估算删除源键、写目标键和值以及额外变更开销。
    const auto size = 2 * record.key.size() + record.value.size() + 128;
    // 每条写入前核对剩余字节预算。
    if (size > kMoveBatchBytes - bytes) {
      // 单条已超限时明确失败，避免零进展被当作搬空。
      if (!moved) co_return makeError(StatusCode::kInvalidArg, "GC task exceeds move batch byte limit");
      // 已经搬了部分记录时允许提交这一段。
      break;
    }
    // 沿用源队列的类型和分片号。
    auto target = source;
    // 仅改变负责扫描任务的节点。
    target.node = targets[targetIndex];
    // 复制原排序后缀，保留时间、优先级和原提交身份。
    const auto key = taskPrefix(target) + record.key.substr(prefix.size());
    // 普通点读把目标键纳入冲突检测，防止覆盖先提交的并发写入。
    auto existing = co_await txn.get(key);
    CO_RETURN_ON_ERROR(existing);
    // 已有目标任务不能覆盖，交由调用者放弃整批。
    if (*existing) {
      co_return makeError(MetaCode::kExists, fmt::format("GC destination key {} already exists", folly::hexlify(key)));
    }
    // 直接复制任务值，搬移本身不重置计时或进度。
    CO_RETURN_ON_ERROR(co_await txn.set(key, record.value));
    // 在同一事务删除源键，提交后扫描归属切换，原节点已派发的回调仍可能在运行。
    CO_RETURN_ON_ERROR(co_await txn.clear(record.key));
    // 下一次预算检查扣除本条的估算开销。
    bytes += size;
    // 以实际登记了写入和清除的记录数报告进度。
    ++moved;
    // 成功一条就轮换目标，遍历到尾部后回绕。
    if (++targetIndex == targets.size()) targetIndex = 0;
  }
  // 调用方须确认提交再累加条数，提交不明时重搬可能超量。
  co_return moved;
}

// 在打包消耗文件描述符前按档位保存文件数。
GcQueues::FileCounts GcQueues::countFiles(const Batches &batches) {
  FileCounts counts;
  // 每个优先级对应本次事务准备清块的一组文件。
  for (const auto &[priority, files] : batches) {
    // 跳过空分组，记录文件数量而非最终批次数。
    if (!files.empty()) counts.emplace(priority, files.size());
  }
  return counts;
}

// 使用提交后保留的计数区分目录遍历和队列转移带来的文件。
void GcQueues::recordEnqueuedFiles(const FileCounts &counts, std::string_view source) {
  // 逐档还原工作池使用的文件类别。
  for (const auto &[priority, count] : counts) {
    // 仅有实际新增文件时才上报该来源的样本。
    if (count)
      gcFilesEnqueued.addSample(count,
                                {{monitor::TagKey::kInstance, GcManager::instanceOf(GcManager::fileLaneOf(priority))},
                                 {monitor::TagKey::kTag, std::string(source)}});
  }
}

// 将事务内收集的文件描述符切分为独立的清块任务。
CoTryTask<void> GcQueues::flush(IReadWriteTransaction &txn, Batches &batches) {
  // 不同优先级分别打包，避免一个批次跨越多个调度档位。
  for (auto &[priority, files] : batches) {
    // Only small files share a worker task; larger files run independently across the pool.
    // 小文件采用配置的每批条数，其他档位一文件一任务。
    const size_t count = GcManager::fileLaneOf(priority) == GcManager::GcLane::FILE_SMALL
                             ? manager_.config_.gc().gc_file_batch_size()
                             : 1;
    // 每档独立维护尚未写入的批次。
    GcFileBatch current;
    // 将分组优先级写入载荷，入队时也会写入排序键。
    current.priority = priority;
    // 只累计各文件描述符的序列化字节数。
    size_t bytes = 0;
    // 共用满批和尾批的写入逻辑，捕获状态只在本轮分组内使用。
    auto emit = [&]() -> CoTryTask<void> {
      // 空组或刚写完的批次无需再生成任务。
      if (current.files.empty()) co_return Void{};
      // 把当前批次移入执行队列写入，与删除 inode 一起提交。
      CO_RETURN_ON_ERROR(co_await append(txn, Type::ExecFile, Payload{std::move(current)}));
      // 已移走的批次重新初始化后再接收下一组文件。
      current = GcFileBatch{};
      // 新批次仍沿用同一档位。
      current.priority = priority;
      // 新批次重新获得完整字节预算。
      bytes = 0;
      co_return Void{};
    };
    // 逐个估算描述符开销，再决定是否先写出已有批次。
    for (auto &file : files) {
      // 按实际序列化大小计费，包含可选的次布局。
      auto size = serde::serialize(file).size();
      // 只有非空批次才切分，允许首个超大描述符独自成批。
      if (!current.files.empty() && (current.files.size() >= count || bytes + size > kMaxBatchBytes)) {
        // 先写出上一批，失败时停止本次事务的打包。
        CO_RETURN_ON_ERROR(co_await emit());
      }
      // 将文件所有权转入当前批次，避免继续依赖原分组。
      current.files.push_back(std::move(file));
      // 累计当前批次已占用的描述符空间。
      bytes += size;
    }
    // 分组结束时写出不足条数或字节目标的尾批。
    CO_RETURN_ON_ERROR(co_await emit());
  }
  // 全部写入登记成功后清空临时分组，提交仍由外层负责。
  batches.clear();
  co_return Void{};
}

// 为需要重新检查或执行的任务安排下一次到期时间。
CoTryTask<void> GcQueues::retry(IReadWriteTransaction &txn, const Payload &payload) {
  // 键中直接写入当前时刻加重试间隔，扫描时不再叠加入口等待。
  co_return co_await append(txn, Type::Retry, payload, UtcTime::now() + manager_.config_.gc().retry_delay());
}

// 把刚失去最后链接或从旧队列迁来的对象送入对应等待队列。
CoTryTask<void> GcQueues::add(IReadWriteTransaction &txn, const Inode &inode, GcInfo info) {
  // 文件暂时保留 inode，等会话检查允许后再生成清块描述。
  if (inode.isFile()) {
    GcPendingFile pending;
    // 此阶段只持久化编号，转移时重读文件的实际布局。
    pending.inode = inode.id;
    // 在摘链或旧队列迁移的事务中取当前时间，文件入口不保存传入的删除者和路径。
    co_return co_await append(txn, Type::EntryFile, pending, UtcTime::now());
  }
  // 除文件外只接受目录，其他类型没有相应清理流程。
  if (!inode.isDirectory()) {
    co_return makeError(MetaCode::kInconsistent, fmt::format("inode {} cannot enter the GC queues", inode.id));
  }
  // A blob directory always keeps its full extra wait: it protects clients still writing through a
  // cached layout.
  // 对象目录仍可能被持有缓存布局的客户端写入，需要独立等待。
  if (inode.isBlobDir()) {
    GcBlob blob;
    // 保留墓碑编号，清扫时从 inode 取对象布局。
    blob.dir = inode.id;
    // 该入口到期即可派发，无需再转入普通目录执行队列。
    co_return co_await append(txn, Type::EntryBlob, blob, UtcTime::now());
  }
  // 普通目录用根列表保存遍历入口。
  GcDirectory dir;
  // 根的入队时间供进度统计使用，到期判断读取键里同一时刻的微秒值。
  const auto now = UtcTime::now();
  // 把删除者和路径随目录根保存，供后续遍历使用。
  dir.directories.push_back(GcDirectoryItem{inode.id, std::move(info), now});
  // 先进入目录等待队列，满足时间条件后才转交执行。
  co_return co_await append(txn, Type::EntryDir, dir, now);
}

// 在扫描启动前建立本节点负责的全部分片。
void GcQueues::init() {
  // 遍历持久化格式支持的所有队列类型。
  for (auto type : magic_enum::enum_values<Type>()) {
    // 每种类型按固定分片数从零编号。
    for (size_t shard = 0; shard < shards(type); ++shard) {
      // 共享对象让工作回调在扫描返回后仍可归还在途名额。
      auto queue = std::make_shared<Queue>();
      // 消费范围始终绑定本节点，分布式开关仅影响写入选择。
      queue->id = QueueId{manager_.nodeId_, type, shard};
      // 用完整编号索引每份独立的扫描和在途状态。
      local_.emplace(queue->id, queue);
    }
  }
  // 初始化候选写入节点，后续由周期回调更新。
  refreshWritable();
}

// 从路由快照构造下一版可接收新任务的节点列表。
void GcQueues::refreshWritable() {
  // 本节点始终作为候选，路由缺失时也可接收入队。
  std::vector<flat::NodeId> nodes{manager_.nodeId_};
  // 有路由时才追加远端节点，未取到时发布本地列表。
  if (auto routing = manager_.mgmtd_->getRoutingInfo()) {
    // 只挑选当前活跃的元数据节点，排除其他服务角色。
    for (const auto &node :
         routing->getNodeBy(flat::selectNodeByType(flat::NodeType::META) && flat::selectActiveNode())) {
      // 避免重复插入本节点而提高它被随机选中的概率。
      if (node.app.nodeId != manager_.nodeId_) nodes.push_back(node.app.nodeId);
    }
  }
  // 写锁内整体替换列表，选点读锁只会看到完整的一版。
  writable_.withWLock([&](auto &value) { value = std::move(nodes); });
}

// 启动分片扫描、可写节点刷新和队首年龄采样。
void GcQueues::start(CPUExecutorGroup &executor) {
  // 调度器统一持有周期回调，停机时集中等待它们结束。
  runner_ = std::make_unique<BackgroundRunner>(executor);
  // 每个分片独立启动，慢队列不占用其他分片的扫描状态。
  for (const auto &[id, queue] : local_) startQueue(queue);
  // 单独调度路由刷新，避免每次入队都遍历节点。
  runner_->start(
      "GcQueueNodes",
      [this]() -> CoTask<void> {
        // 禁用回收时保留已有候选，不在本轮重新取路由。
        if (manager_.config_.gc().enable()) refreshWritable();
        co_return;
      },
      // 两轮节点刷新按五秒间隔调度。
      [] { return 5_s; });
  // Report even while GC is disabled: a stopped GC still has a backlog worth observing.
  // 即使暂停派发也持续观察持久化积压。
  runner_->start(
      "GcQueueHeadAge",
      // 等待所有档位采样结束，防止同一采样任务重叠。
      [this]() -> CoTask<void> { co_await reportHeadAges(); },
      [] { return kHeadAgeInterval; });
}

// 停掉周期任务，工作池中的在途任务由管理器另行等待。
void GcQueues::stopAndJoin() {
  // 仅在已启动时同步等待后台回调释放所捕获的对象。
  if (runner_) folly::coro::blockingWait(runner_->stopAll());
  // 释放调度器，避免重复停止时再次等待。
  runner_.reset();
}

// 为单个分片创建串行扫描回调，独占更新它的退避和轮转状态。
void GcQueues::startQueue(const std::shared_ptr<Queue> &queue) {
  // 任务名包含类型和分片号，区分同一节点的扫描循环。
  runner_->start(
      fmt::format("GcQueue-{}-{}", typeName(queue->id.type), queue->id.shard),
      // 按值持有共享指针，让分片状态跨越每次异步扫描。
      [this, queue]() -> CoTask<void> {
        // 关闭回收时不再访问本轮队列。
        if (!manager_.config_.gc().enable()) {
          // 清除旧的空闲退避，恢复时重新计算间隔。
          queue->idleBackoff = 0_s;
          // 清除下次扫描门槛，允许重新启用后的首轮立即检查。
          queue->nextScan = RelativeTime::zero();
          co_return;
        }
        // 等本次扫描完成再进入下一个调度周期。
        auto result = co_await scan(queue);
        // 记录具体失败分片，后续仍按扫描器设定的退避重试。
        XLOGF_IF(ERR,
                 !result,
                 "GC {} shard {} scan failed: {}",
                 typeName(queue->id.type),
                 queue->id.shard,
                 result.error());
      },
      // 每轮读取最新扫描间隔，至少一毫秒以免零间隔终止周期任务。
      [this] { return std::max(manager_.config_.gc().scan_interval(), 1_ms); });
}

// 在删除 inode 前检查文件状态和写会话，忙文件只安排延后再查。
CoTryTask<bool> GcQueues::reclaim(IReadWriteTransaction &txn,
                                  const Inode &inode,
                                  Batches &batches,
                                  const GcSessionView &sessions) {
  // 非文件、仍有硬链接或带不可变标志的对象都不允许进入清块阶段。
  if (!inode.isFile() || inode.nlink || (inode.acl.iflags & FS_IMMUTABLE_FL)) {
    co_return makeError(MetaCode::kInconsistent, fmt::format("invalid GC file {}", inode.id));
  }
  // 类型通过校验后才能读取文件布局。
  const auto &file = inode.asFile();
  // 次布局状态有效却缺布局时无法完整描述待删数据，保留 inode。
  if (file.secondaryLayoutStatus != SecondaryLayoutStatus::INVALID && !file.secondaryLayout) {
    co_return makeError(MetaCode::kInconsistent, fmt::format("GC file {} has no active secondary layout", inode.id));
  }
  // 在删除元数据前按文件长度确定批次档位。
  auto priority = filePriority(file.length, manager_.config_.gc());
  // Memory mode relies on the entry grace period rather than a transactional session read.
  // Its inexpensive membership test also replaces the optional mtime skipping heuristic.
  // 开启检查时内存模式总查集合，事务模式才允许按闲置条件跳过。
  if (sessions.check && (sessions.memory || gcNeedsSessionCheck(inode, manager_.config_.gc()))) {
    bool busy;
    // 使用本次准入时固定的会话模式，避免中途切换检查依据。
    if (sessions.memory) {
      // 内存模式必须已有获准使用的完整快照，缺失不能视为空集合。
      XLOGF_IF(FATAL, !sessions.snapshot, "GC memory session view was not admitted");
      // 只要所用快照收录了该文件就推迟回收，即使写者在扫描后已关闭文件。
      busy = sessions.snapshot->writingInodes.contains(inode.id);
    // 事务模式直接检查当前版本的会话索引，无需依赖后台扫描。
    } else {
      // 按 inode 查写会话，查空时还为该范围加读冲突以防并发打开。
      auto session = co_await FileSession::checkExists(txn, inode.id);
      // 查询出错不能当作会话已关闭。
      CO_RETURN_ON_ERROR(session);
      // 找到任意一条会话就需要推迟删除。
      busy = session->has_value();
    }
    // 仍有写者时保留 inode，下次再从编号获取最新布局。
    if (busy) {
      // 忙文件按原文件长度所属档位计数。
      gcBusy.addSample(1, {{monitor::TagKey::kInstance, GcManager::instanceOf(GcManager::fileLaneOf(priority))}});
      // 单文件进入重试，不让同批其他空闲文件一起延后。
      CO_RETURN_ON_ERROR(co_await retry(txn, GcPendingFile{inode.id}));
      // 假值表示已安排重试，目录遍历调用方还须保存零链接 inode。
      co_return false;
    }
  }
  // 在当前事务删除文件元数据，后续打包失败则不能单独提交。
  CO_RETURN_ON_ERROR(co_await inode.remove(txn));
  // 从仍在内存中的 inode 提取主次布局等清块信息，按档暂存。
  batches[priority].push_back(GcFile::fromInode(inode));
  // 真值表示已登记删除及待打包描述，尚未访问存储服务。
  co_return true;
}

// 将到期的入口和重试任务在一个事务内交接给下一阶段。
CoTryTask<size_t> GcQueues::transfer(const Queue &queue) {
  // Entry-file and retry queues hold pending files. Directory entry only waits on time;
  // the chosen executor checks its own scan.
  // 启用内存写会话检查时，文件入口和整个重试队列都要等快照就绪，即使重试页只有目录。
  const bool files = queue.id.type != Type::EntryDir;
  // 只有可能删除文件 inode 的队列才需要预查读会话。
  const bool readProtected = files && manager_.config_.read_sessions().enable();
  // 取扫描上限与转移批量的较小值，限制一次事务的候选数量。
  const auto limit = std::min<size_t>(manager_.config_.gc().scan_batch(), manager_.config_.gc().transfer_batch_size());
  // 预查和写事务共用筛选规则，各自按当时的时间和会话视图取页。
  auto listDue = [&](IReadOnlyTransaction &txn, const GcSessionView &sessions) -> CoTryTask<std::vector<Entry>> {
    // 重新读取当前入口延迟，重试队列本身无需额外等待。
    auto delay = entryDelay(queue.id.type);
    // The switch is hot-updatable, while the published delay gains the floor only at its next
    // refresh, which pauses with GC. Checking earlier would miss readers that have not reported.
    // 读会话开关可能比延迟刷新先生效，文件入口需立即补上保护期。
    if (readProtected && queue.id.type == Type::EntryFile) {
      // 即使空间压力缩短了等待，也要给读者留出上报时间。
      delay = std::max(delay, manager_.config_.gc().normal_gc_min_delay());
    }
    // 键首时间不晚于此时刻的任务才满足常规等待条件。
    auto cutoff = UtcTime::now() - delay;
    // 内存检查还要求已发布的扫描覆盖这些候选文件。
    if (sessions.usesMemory() && files) {
      // Retry keys contain due times, not deletion times. A scan newer than the due time
      // already follows the original admission; do not apply the grace period again.
      // 重试键已记录下次到期时间，原入口宽限期无需再扣一次。
      const auto grace = queue.id.type == Type::Retry ? 0_s : manager_.config_.gc().session_check_grace();
      // 文件入队时间加宽限期须不晚于扫描开始，混合重试则要求到期时间不晚于扫描开始。
      cutoff = std::min(cutoff, sessions.snapshot->startedAt - grace);
    }
    // 上界排他，增加一微秒以包含恰好到期的全部版本戳。
    co_return co_await list(txn, queue.id, "", timeOrder(cutoff + 1_us), limit);
  };

  // Avoid opening an empty write transaction while the file-session scan is unavailable.
  // 预先取得当前模式和完整扫描快照，避免无条件开启写事务。
  const auto initial = manager_.sessionView();
  // 需要内存检查却无合格快照时报告零进展，让扫描器退避。
  if (files && !initial.ready()) co_return 0;
  // 无答复与明确无人读取必须区分，前者不能放行删除。
  std::optional<ReadHolds> holds;
  // 开启读保护时先在写事务外确定需要询问的文件。
  if (readProtected) {
    // Query outside any FDB transaction. The deletion transaction below lists the queue
    // again and uses these answers only for pending inodes that were queried.
    // 按候选顺序保存编号，以便对应位置相同的查询结果。
    std::vector<InodeId> inodes;
    // 记录所有种类的总数，查询失败时判断是否还有其他任务能推进。
    size_t candidates = 0;
    {
      // 预查事务只活到候选收集完成，不跨越远端会话查询。
      auto txn = manager_.kvEngine_->createReadonlyTransaction();
      // 只询问本轮可能到期的文件，避免扩大查询范围。
      auto entries = co_await listDue(*txn, initial);
      // 预读失败不能用空列表代替。
      CO_RETURN_ON_ERROR(entries);
      // 没有到期任务就无需查询或创建写事务。
      if (entries->empty()) co_return 0;
      // 混合重试页可能同时包含目录和已删除 inode 的文件批次。
      candidates = entries->size();
      // 遍历候选页提取需要保护的 inode。
      for (const auto &entry : *entries) {
        // 只有待处理文件尚未删除 inode，其他任务不参与本次询问。
        if (entry.kind() == Kind::PendingFile) inodes.push_back(entry.as<GcPendingFile>().inode);
      }
    }
    // 纯目录或清块批次可以跳过读会话查询。
    if (!inodes.empty()) {
      // The query must finish quickly enough that a reader whose reports move to a new directory
      // instance keeps a live record on the queried one; the TTL covers this bound and the gap.
      // 从请求发出前开始计时，远端响应耗时也占用有效期。
      const auto started = SteadyClock::now();
      // MetaOperator 安装的回调按编号批量查询读会话，未安装时按查询失败处理。
      auto result = manager_.readSessionCheck_
                        ? co_await manager_.readSessionCheck_(inodes)
                        : Result<ReadSessionManager::CheckResult>(
                              makeError(StatusCode::kNotSupported, "GC read-session checker is not installed"));
      // 答复条数必须与请求一致，否则按下标配对会误用其他文件的状态。
      if (result && result->states.size() != inodes.size()) {
        // 把数量错配转成一致性错误，整份答复不再参与准入。
        result = makeError(
            MetaCode::kInconsistent,
            fmt::format("GC read-session reply has {} entries for {} inodes", result->states.size(), inodes.size()));
      }
      // 仅在整次查询成功且数量正确时建立可用答复表。
      if (result) {
        // 完成时刻用来排重试，有效期仍从查询开始算十秒。
        holds = ReadHolds{{}, UtcTime::now(), started + 10_s};
        // 逐个按原请求位置把状态关联回 inode。
        for (size_t i = 0; i < inodes.size(); ++i) {
          // Unanswered inodes stay pending, exactly like a failed query.
          // 缺少明确答复的编号不入表，后续转移会保留其原键。
          if (result->states[i]) holds->states[inodes[i]] = *result->states[i];
        }
      // 查询失败仍可处理混合页内无需读保护的任务。
      } else {
        XLOGF_EVERY_MS(WARN,
                       60000,
                       "GC read-session query failed: queue={}, inodes={}, error={}",
                       typeName(queue.id.type),
                       inodes.size(),
                       result.error());
        // Recovery can last minutes. Leave protected batches in place without opening a
        // write transaction; the scanner backs off until the check is ready again.
        // 全是受保护文件时直接退避，避免开启注定无进展的写事务。
        if (inodes.size() == candidates) co_return 0;
      }
    }
  }

  // 将一次成功提交的源任务数和新接纳文件数分开返回。
  struct TransferResult {
    // 每交接一个源键计一次，忙文件转重试也算进展。
    size_t transferred = 0;
    // 只包含本次从 inode 生成的各档文件数。
    FileCounts files;
  };
  // 标志放在事务回调之外，重试时也能识别旧答复已用过。
  bool firstAttempt = true;
  // 每次尝试重新列队和构造批次，回调成功后由事务包装器提交。
  auto result = co_await manager_.runReadWrite([&](IReadWriteTransaction &txn) -> CoTryTask<TransferResult> {
    // Answers are not reused across transaction retries, and expire 10s after the query started.
    // 只有首次尝试且距查询开始不足十秒才能用答复，事务重试时受保护文件留到下轮扫描。
    const bool useHolds = std::exchange(firstAttempt, false) && holds && SteadyClock::now() < holds->validUntil;
    // 为本次事务重新选择会话视图，避免沿用预查时已经过期的快照。
    const auto sessions = manager_.sessionView();
    // 视图不再就绪时保留所有源键，返回空统计。
    if (files && !sessions.ready()) co_return TransferResult{};
    // 按写事务当前版本重新选择到期任务，不能沿用预查页直接删除。
    auto entries = co_await listDue(txn, sessions);
    // 重新列队失败则终止本次尝试。
    CO_RETURN_ON_ERROR(entries);
    // 本次尝试独有的分组随事务失败丢弃。
    Batches batches;
    // 已交接条数决定首项豁免，累计字节限制后续变更。
    size_t transferred = 0, bytes = 0;
    // 记录是否依赖了允许删除的答复，提交前还要复核期限。
    bool usedAnswer = false;
    // 按键序处理到期项，缺答复可跳过，预算耗尽则停止整页。
    for (const auto &entry : *entries) {
      // 每条任务独立匹配读者状态，禁止沿用上一条的结果。
      std::optional<ReadSessionState> readHold;
      // 仅待删除 inode 的文件需要读会话放行。
      if (readProtected && entry.kind() == Kind::PendingFile) {
        // 只在首次且答复未过期时查表。
        if (useHolds) {
          // 按编号匹配两次列队结果，不能假定页内位置不变。
          auto found = holds->states.find(entry.as<GcPendingFile>().inode);
          // 命中时保留明确状态，包括仍有读者的答复。
          if (found != holds->states.end()) readHold = found->second;
        }
        // Without a current answer, keep the durable key unchanged while other tasks progress.
        // 没有可用答复的文件保留原键，仍可继续处理同页内的其他任务。
        if (!readHold) continue;
      }
      // Budget the source/destination keys, payload and mutation overhead. Pending files also
      // charge their expanded descriptor below; a single large record can always make progress.
      // 先估算源和目标键、值及变更开销，文件布局另计。
      auto size = 2 * entry.taskKey.size() + 128 +
                  std::visit([](const auto &payload) { return serde::serialize(payload).size(); }, entry.payload);
      // 已有进展才受预算截断，首项过大也有机会推进。
      if (transferred && bytes + size > GcConfig::kMaxTransferBatchBytes) break;
      // 后续展开文件描述时要计入这部分基础开销。
      bytes += size;
      // 仅为准备交接的快照键添加读冲突，防止并发搬移或重复消费。
      CO_RETURN_ON_ERROR(co_await txn.addReadConflict(entry.taskKey));
      // 有明确读状态时先处理仍被读者占用的情况。
      if (readHold) {
        // 持有读会话的文件不能删除 inode，直接延期复查。
        if (*readHold == ReadSessionState::kHeld) {
          // 单独记录由读者引起的等待，区别于写会话占用。
          gcBusy.addSample(1, {{monitor::TagKey::kTag, "read"}});
          // A reader renews its reports for as long as it keeps the file open, so the hold
          // has no predictable end. Recheck after the ordinary retry delay rather than at
          // report expiry, which would query long-lived readers every TTL.
          // 到期时间取两个时刻中的较晚者，即查询完成后一个重试间隔或当前时间加一秒。
          auto due = std::max(UtcTime::now() + 1_s, holds->checkedAt + manager_.config_.gc().retry_delay());
          // 保留原文件编号，新的到期键控制下次查询。
          CO_RETURN_ON_ERROR(co_await append(txn, Type::Retry, entry.payload, due));
          // 同一事务清掉旧键，避免延期任务和原任务同时生效。
          CO_RETURN_ON_ERROR(co_await erase(txn, entry));
          // 读者占用也已完成一次队列交接。
          ++transferred;
          // 跳过写会话检查和 inode 删除，继续处理下一项。
          continue;
        }
        // Each owner answered from a full collection window. Pending files have no links, so
        // no reader can start before commit; the answer only has to stay fresh until then.
        // 已依赖无读者答复，提交前必须再次检查答复是否过期。
        usedAnswer = true;
      }
      // 交给具体任务类型处理，允许本次首个实际转移的描述符超预算。
      auto result = co_await transferOne(txn, entry, batches, sessions, bytes, transferred == 0);
      // 成功返回假表示展开后放不下，保留本项及后续源键。
      if (result && !*result) break;
      // 事务错误中止整次尝试，由事务策略判断能否重放，其他错误按单条任务处理。
      if (!result) {
        auto error = result.error();
        // 事务错误直接交回重试策略，不能当作单条坏任务转走。
        if (kv::TransactionHelper::isTransactionError(error)) co_return makeError(std::move(error));
        // A missing/non-file inode, a surviving link or an immutable flag can violate the GC
        // invariants after corruption or manual changes. Keep the task in retry for inspection;
        // an unknown commit alone cannot create these states. Validation precedes all mutations.
        XLOGF(ERR, "GC cannot transfer task {}: {}", folly::hexlify(entry.taskKey), error);
        // 非事务错误保留原载荷供以后重试，避免堵住队首。
        CO_RETURN_ON_ERROR(co_await retry(txn, entry.payload));
      }
      // 只有后继已安排或文件已收进待写批次时才登记清源。
      CO_RETURN_ON_ERROR(co_await erase(txn, entry));
      // 累计本次准备提交的交接数，供预算和退避判断。
      ++transferred;
    }
    // 打包会移走分组中的文件，先留下各档计数。
    auto admitted = countFiles(batches);
    // 将清块批次和 inode 删除、源键清除合并提交。
    CO_RETURN_ON_ERROR(co_await flush(txn, batches));
    // 只有用过无读者答复才在回调末尾复查十秒期限，这次检查不包含随后的提交耗时。
    if (usedAnswer && SteadyClock::now() >= holds->validUntil) {
      // 以事务过旧中止本次提交，下一次尝试不再使用原答复。
      co_return makeError(TransactionCode::kTooOld, "GC read-report check expired before commit");
    }
    // 返回本轮计数，只有外层提交成功后才用于监控。
    co_return TransferResult{transferred, std::move(admitted)};
  });
  // 失败的事务不计入成功入队量。
  CO_RETURN_ON_ERROR(result);
  // 只统计最终成功尝试中新生成的文件描述符，重试队列里已有的清块批次不重复计数。
  recordEnqueuedFiles(result->files, typeName(queue.id.type));
  // 扫描器据已转移的任务数决定是否清除空闲退避。
  co_return result->transferred;
}

// 按任务种类生成后继，返回值只说明能否继续交接当前源键。
CoTryTask<bool> GcQueues::transferOne(IReadWriteTransaction &txn,
                                      const Entry &entry,
                                      Batches &batches,
                                      const GcSessionView &sessions,
                                      size_t &bytes,
                                      bool first) {
  // 重试队列可混存多类任务，必须按载荷而非来源队列分派。
  switch (entry.kind()) {
    // 待处理文件仍需从元数据恢复最新清块信息。
    case Kind::PendingFile: {
      // 从轻量入口记录取得文件编号。
      auto id = entry.as<GcPendingFile>().inode;
      // 普通读将 inode 的并发变化纳入删除事务的冲突检查。
      auto inode = co_await Inode::load(txn, id);
      // 底层读取失败直接交由外层区分事务错误。
      CO_RETURN_ON_ERROR(inode);
      // 待处理阶段本应还保留 inode，缺失时无法构造清块任务。
      if (!*inode) co_return makeError(MetaCode::kInconsistent, fmt::format("missing pending GC inode {}", id));
      // 仅对文件展开布局，其他类型由回收校验报告不一致。
      if ((**inode).isFile()) {
        // 按实际清块描述符的序列化长度补算事务开销。
        auto size = serde::serialize(GcFile::fromInode(**inode)).size();
        // 非首项超预算时尚未删除 inode，通知调用者停止且保留源键。
        if (!first && bytes + size > GcConfig::kMaxTransferBatchBytes) co_return false;
        // 把展开后的额外开销带到下一项判断。
        bytes += size;
      }
      // 忙文件虽返回假也已安排延期，此处仅传播真正的错误。
      CO_RETURN_ON_ERROR(co_await reclaim(txn, **inode, batches, sessions));
      // 可交接源键并不代表清块已经完成。
      co_return true;
    }
    // 重试批次已经持有布局，原 inode 无需再次查找。
    case Kind::FileBatch:
      // Chunk removal failed earlier; the inodes are gone, so the batch goes straight back.
      // 直接回到执行队列，保留失败文件集合及优先级。
      CO_RETURN_ON_ERROR(co_await append(txn, Type::ExecFile, entry.payload));
      co_return true;
    // 到期目录已有根列表，可直接进行遍历。
    case Kind::Directory:
      // 将已有进度随根一起转入目录执行队列。
      CO_RETURN_ON_ERROR(co_await append(txn, Type::ExecDir, entry.payload));
      co_return true;
    // 对象目录重试仍需完整的缓存写保护期。
    case Kind::Blob:
      // 以当前时刻重入对象目录入口，重新计算清扫等待。
      CO_RETURN_ON_ERROR(co_await append(txn, Type::EntryBlob, entry.payload, UtcTime::now()));
      co_return true;
  }
  // 未知载荷无法确定后继阶段，交回一致性错误。
  co_return makeError(MetaCode::kInconsistent, "invalid GC task kind");
}

// 根据分片的等待期、在途水位和上轮结果决定是否扫描。
CoTryTask<void> GcQueues::scan(const std::shared_ptr<Queue> &queue) {
  // 每轮先看最新延迟，不能让旧的退避时间遮住刚到期的任务。
  auto currentDelay = entryDelay(queue->id.type);
  // 等待期缩短后，上次未到期的队首可能已经可以处理。
  if (currentDelay < queue->lastDelay) {
    // A new space-pressure tier can make work due immediately, despite an earlier empty scan.
    // 重置退避幅度，避免下次空读沿用旧档位。
    queue->idleBackoff = 0_s;
    // 取消尚未到达的扫描期限，让本轮立即检查。
    queue->nextScan = RelativeTime::zero();
  }
  // 保存这次观察值，供下轮识别延迟下降。
  queue->lastDelay = currentDelay;
  // 退避期内直接返回，不创建数据库事务。
  if (RelativeTime::now() < queue->nextScan) co_return Void{};

  // 用队列规格决定是直接派发还是事务转移。
  const auto &spec = GcQueues::spec(queue->id.type);
  // 只有交给工作池的分片才维护派发窗口。
  if (spec.executes) {
    // 扫描批量同时限制每个分片在途的任务数。
    size_t limit = manager_.config_.gc().scan_batch();
    // 目录参考独立目录池的并发度，文件和对象目录参考共享池。
    auto workers = queue->id.type == Type::ExecDir ? manager_.config_.gc().gc_directory_concurrent()
                                                   : manager_.config_.gc().gc_file_concurrent();
    // Refill in batches, while keeping enough queued work for the pool. With a small window or
    // increased worker count, refill sooner rather than leaving workers idle behind a slow task.
    // 以半窗和受窗口上限约束的工作数取大值，至少留一个补位机会。
    auto lowWater = std::max(limit / 2, std::min<size_t>(limit - 1, workers));
    // 锁内取在途数量，高于补充水位时跳过，临时锁不会跨越后续等待。
    if (queue->inflight.lock()->size() > lowWater) co_return Void{};
  }

  // 执行队列和对象入口派发回调，其余队列在事务内交接。
  auto result = spec.executes ? co_await dispatch(queue) : co_await transfer(*queue);
  // 只有成功且推进至少一项才视为有工作。
  if (result && *result) {
    // 有进展后下次空读从最短间隔重新退避。
    queue->idleBackoff = 0_s;
    // 下一个周期可立即尝试补充工作。
    queue->nextScan = RelativeTime::zero();
  // 空读和失败都推迟下次数据库访问。
  } else {
    // Remote nodes can enqueue here, so empty queues still need bounded polling. Apply the same
    // policy to entry/retry queues and errors; neither should repeatedly read an unchanged head.
    // 最短退避沿用扫描周期，最低为一毫秒。
    auto base = std::max(manager_.config_.gc().scan_interval(), 1_ms);
    // 上限取五秒和基础周期的较大者，不能短于基础周期。
    auto cap = std::max(base, 5_s);
    // 首次从基础周期开始，连续无进展时翻倍到上限。
    queue->idleBackoff = std::clamp(queue->idleBackoff * 2, base, cap);
    // 用相对时钟设置下一次允许查询的时间。
    queue->nextScan = RelativeTime::now() + queue->idleBackoff;
  }
  // 先保存失败后的退避状态，再把错误交给周期回调记录。
  CO_RETURN_ON_ERROR(result);
  co_return Void{};
}

// 在一个文件分片内按档位分配有限的派发名额。
CoTryTask<std::vector<GcQueues::Entry>> GcQueues::listFileWindow(IReadOnlyTransaction &txn,
                                                                 Queue &queue,
                                                                 const std::set<std::string> &exclude,
                                                                 size_t limit) {
  // 保存本轮新选出的任务，不含此前已派发的记录。
  std::vector<Entry> entries;
  // 在途数已满或配置缩小到当前占用以下时不再补位。
  if (exclude.size() >= limit) co_return entries;
  // 可用名额按任务数计算，一个文件批次只占一席。
  const size_t slots = limit - exclude.size();
  // 用与队首监控相同的优先级边界划分键区间。
  const auto &bounds = fileLaneBounds();
  // 每档保存本次扫描的读取位置、在途计数和待选记录。
  struct Lane {
    // 两端都使用完整键，右端始终排除。
    std::string begin, end;
    // 首次包含左端点，续页时排除已经读取的末键。
    bool inclusive = true;
    // 扫描开始时该档已占的名额，用于计算保留份额缺口。
    size_t inflight = 0;
    // 尚未在本次快照读到的在途键数，用于估计需要多取多少条。
    size_t unreadInflight = 0;
    // 读到区间末尾后无需为借用名额再次查询。
    bool exhausted = false;
    // 缓存多读出的可派发任务，保留原有键序。
    std::deque<Entry> ready;
  };
  // 各档状态只在本次快照中有效，下一轮重新统计。
  std::array<Lane, GcManager::kFileLanes.size()> lanes;
  // 分片任务前缀把相对档位边界转换成数据库范围。
  const auto prefix = taskPrefix(queue.id);
  // 在途集合按排序后缀有序排列，可按相同边界切段统计。
  auto begin = exclude.begin();
  // 从最高优先级起逐档构造扫描区间和初始占用。
  for (size_t i = 0; i < lanes.size(); ++i) {
    // 下一档起点同时是本档不包含的终点。
    const auto &until = bounds[i + 1];
    // 首档的空边界使扫描从任务前缀起步。
    lanes[i].begin = prefix + bounds[i];
    // 末档覆盖到分片任务区末尾，其他档止于下一优先级。
    lanes[i].end = until.empty() ? kv::TransactionHelper::prefixListEndKey(prefix) : prefix + until;
    // 在途集合仅存后缀，按不带队列前缀的边界查找。
    auto end = until.empty() ? exclude.end() : exclude.lower_bound(until);
    // 初始时本档所有在途键都还没在扫描中遇到。
    lanes[i].inflight = lanes[i].unreadInflight = std::distance(begin, end);
    // 下一档接着统计剩余集合，边界上的键只算一次。
    begin = end;
  }
  // 从指定档位按需补取候选，保留多读项供本轮再次借用。
  auto take = [&](size_t i, size_t count) -> CoTryTask<void> {
    // 多次选取同一档时复用其游标和缓存。
    auto &lane = lanes[i];
    // 本次领取数不能超过分片尚未填满的空位。
    count = std::min(count, slots - entries.size());
    // 仅在缓存不足且该范围未读尽时访问数据库。
    if (!lane.exhausted && lane.ready.size() < count) {
      // Read past keys already sent to workers. A concurrent completion can make one absent
      // in this snapshot, so keep any extra candidate for borrowing without rereading it.
      // 在候选缺口上加尚未越过的在途键，避免它们遮住后续任务。
      const auto requested = count - lane.ready.size() + lane.unreadInflight;
      // 在同一快照内从本档游标续读，限制在本档排他上界内。
      auto page = co_await listRange(txn, {lane.begin, lane.inclusive}, lane.end, requested);
      // 一档读取失败终止整次选择，此时尚未派发候选。
      CO_RETURN_ON_ERROR(page);
      // 内层已拼接短页，仍不足请求数才说明该档已读尽。
      lane.exhausted = page->size() < requested;
      // 有记录才能更新续读位置，空页沿用已耗尽状态。
      if (!page->empty()) {
        // 复制末键后才能把页面内的记录移入缓存。
        lane.begin = page->back().taskKey;
        // 下次从这个键之后开始，防止重复选择。
        lane.inclusive = false;
      }
      // 逐项区分已交给工作池的键和本轮新候选。
      for (auto &entry : *page) {
        // 排除集合固定在开读事务之前，即使此时工作已结束也跳过。
        if (exclude.contains(entry.sortKey)) {
          // 已越过的在途键不再计入后续多读量。
          --lane.unreadInflight;
        // 未被派发的任务有资格占用本轮空位。
        } else {
          // 缓存全部候选，兼容在途键已从快照消失造成的额外读取。
          lane.ready.push_back(std::move(entry));
        }
      }
    }
    // 只消费本次配额内的缓存项，档内不足时交给其他档补足。
    for (size_t n = 0; n < count && !lane.ready.empty(); ++n) {
      // 按键序将最早的可派发记录移入结果。
      entries.push_back(std::move(lane.ready.front()));
      // 从缓存弹出已选任务，避免借用时再次选中。
      lane.ready.pop_front();
    }
    co_return Void{};
  };

  // 先在局部推进轮转位置，读失败时不修改跨轮状态。
  auto next = queue.nextFileLane;
  // 总窗口比档位数还小时，无法同时为每档留出一席。
  if (limit < lanes.size()) {
    // Too few slots for simultaneous reservations. Alternate priority and round-robin claims
    // across refills, so a single slot still serves all lanes and favors larger files.
    // 恢复上轮留下的选取方式，单名额窗口也能跨轮切换。
    auto reserved = queue.nextFileSlotReserved;
    // 每轮争取一个空位，所有档都没有候选时提前结束。
    while (entries.size() < slots) {
      // 用本轮开始时的数量判断是否成功选到任务。
      const auto before = entries.size();
      // 保留名额从轮转位置起步，优先名额从最高档起步。
      const auto first = reserved ? next : 0;
      // 最多检查一圈，首个有任务的档位取得这个名额。
      for (size_t n = 0; n < lanes.size(); ++n) {
        // 越过末档后回到首档，避免遗漏轮转起点之前的任务。
        const auto i = (first + n) % lanes.size();
        // 每次只取一个，以便下个名额切换选取方式。
        CO_RETURN_ON_ERROR(co_await take(i, 1));
        // 当前档无候选就继续找下一档。
        if (entries.size() == before) continue;
        // 只有轮转名额成功使用才更新下次轮转起点。
        if (reserved) next = (i + 1) % lanes.size();
        // 成功选中后在优先和轮转之间切换。
        reserved = !reserved;
        // 当前名额已有归属，停止本圈查找。
        break;
      }
      // 整圈无进展说明本快照已没有可补的任务。
      if (entries.size() == before) break;
    }
    // 保存下次轮转应先照顾的档位。
    queue.nextFileLane = next;
    // 保存下个名额的类型，使跨轮交替不会从头开始。
    queue.nextFileSlotReserved = reserved;
    // 小窗口完成后直接返回，跳过按档预留流程。
    co_return entries;
  }

  // Reserve one eighth of the shard window per lane. Rotate first claim across scans when
  // the free slots cannot cover all deficits.
  // 正常窗口按每档八分之一预留，向下取整但至少一个。
  const auto reserve = std::max<size_t>(1, limit / (2 * lanes.size()));
  // 从上轮留下的起点轮转一圈，空位用尽时停止。
  for (size_t n = 0; n < lanes.size() && entries.size() < slots; ++n) {
    // 按档位数回绕，确保末档也能优先获得预留名额。
    const auto i = (queue.nextFileLane + n) % lanes.size();
    // 已在途的任务也占预留份额，达到目标则跳过。
    if (lanes[i].inflight >= reserve) continue;
    // 记录补位前数量，用来判断是否真的获得任务。
    auto before = entries.size();
    // 只补该档现有占用与预留目标之间的缺口。
    CO_RETURN_ON_ERROR(co_await take(i, reserve - lanes[i].inflight));
    // 成功补到任务的下一档在下轮先获得机会。
    if (entries.size() > before) next = (i + 1) % lanes.size();
  }
  // Give surplus and unused reservations to the largest available files first.
  // 余量先给较大文件所在的档，档内仍按键序取批次，空档的预留位置也可借出。
  for (size_t i = 0; i < lanes.size() && entries.size() < slots; ++i) {
    // 当前档最多取走全部剩余位置，优先消耗已读缓存。
    CO_RETURN_ON_ERROR(co_await take(i, slots - entries.size()));
  }
  // 保存预留阶段的轮转位置，借用阶段不改变它。
  queue.nextFileLane = next;
  co_return entries;
}

// 从执行分片选择任务并交给工作池，持久化源键留到收尾阶段。
CoTryTask<size_t> GcQueues::dispatch(const std::shared_ptr<Queue> &queue) {
  // Copy before opening the read transaction. A worker can now retire its key immediately,
  // while this scan still excludes it if its older snapshot contains the removed record.
  // 开事务前加锁复制在途后缀，工作完成后旧快照中的同一键仍会被排除。
  auto exclude = queue->inflight.copy();
  // 同一轮选择和登记使用相同的分片窗口上限。
  size_t limit = manager_.config_.gc().scan_batch();
  // 复制集合后已释放互斥锁，数据库等待期间工作回调可正常退场。
  auto txn = manager_.kvEngine_->createReadonlyTransaction();
  // A timed queue that runs its own tasks (blob tombstones) only dispatches the due ones.
  // 对象墓碑只取到期范围，非定时执行队列使用空上界。
  auto until = timed(queue->id.type) ? timeOrder(UtcTime::now() - entryDelay(queue->id.type) + 1_us) : std::string();
  // 文件分档补窗，目录和对象任务按各自队列键序取页。
  auto entries = queue->id.type == Type::ExecFile ? co_await listFileWindow(*txn, *queue, exclude, limit)
                                                  : co_await list(*txn, queue->id, "", until, limit);
  // 读取失败时尚未占用新的在途名额。
  CO_RETURN_ON_ERROR(entries);
  // 文件清块和对象清扫无需携带目录遍历的会话快照。
  GcSessionView sessions;
  // 仅目录执行可能在遍历中继续删除子文件 inode。
  if (queue->id.type == Type::ExecDir) {
    // Validate after listing: tasks admitted while the read was in flight must also
    // be covered. Hold this complete scan across worker-queue and transaction waits.
    // 读完候选页再获取快照并随任务排队，目录遍历在每次事务尝试时还可换用更新的快照。
    sessions = manager_.sessionView();
    // 目录派发直接检查内存模式，即使关闭写会话检查，缺少合格快照也会暂缓整页。
    if (sessions.memory && !sessions.snapshot) co_return 0;
  }
  // 本轮只统计新登记并交付的任务。
  size_t dispatched = 0;
  // 按候选顺序分派，每项独立争取分片内的在途名额。
  for (auto &entry : *entries) {
    // 扫描期间若已停机或禁用，未派发项继续留在持久化队列。
    if (manager_.stop_ || !manager_.config_.gc().enable()) break;
    // 即使工作线程已释放名额也跳过开读前就在途的旧键。
    if (exclude.contains(entry.sortKey)) continue;
    // 在同一互斥区内检查容量并按后缀去重，和执行退出时的删除互斥。
    bool inserted =
        queue->inflight.withLock([&](auto &set) { return set.size() < limit && set.insert(entry.sortKey).second; });
    // 窗口已满或键已登记时不再创建工作回调。
    if (!inserted) continue;
    // 计入派发进度，此时尚未取得任何清理结果。
    ++dispatched;
    // 每个工作项携带独立的诊断名称、统计档位和执行回调。
    GcManager::GcJob job;
    // 用队列类型和二进制后缀标识本次任务，便于关联失败日志。
    job.name = fmt::format("{}/{}", typeName(queue->id.type), folly::hexlify(entry.sortKey));
    // 共享池默认按对象目录调度，文件批次随后覆盖该值。
    auto priority = GcWorkerPriority::kBlob;
    // 文件批次依据已校验的优先级同时选择监控和调度档位。
    if (entry.kind() == Kind::FileBatch) {
      // Queue key ranges select the worker scheduling lane.
      // 统计标签按文件大小档位区分。
      job.lane = GcManager::fileLaneOf(entry.as<GcFileBatch>().priority);
      // 把持久化优先级映射为工作池的调度档。
      priority = GcManager::workerPriorityOf(entry.as<GcFileBatch>().priority);
    // 非文件任务仍须区分对象清扫和普通目录遍历。
    } else {
      // 两类目录分别归入对应的结果指标。
      job.lane = entry.kind() == Kind::Blob ? GcManager::GcLane::BLOB_DIRECTORY : GcManager::GcLane::DIRECTORY;
    }
    // 回调持有分片、移入的任务和会话视图，扫描返回后仍可执行。
    job.job = [this, queue, entry = std::move(entry), sessions]() mutable -> CoTryTask<void> {
      // 目录回调开始时在许可管理器锁内扣减排队数，实际许可由遍历器申请。
      if (queue->id.type == Type::ExecDir) manager_.directoryPermits_.startTask();
      // 执行结果交给管理器统计，任务和视图随本次执行移交。
      co_return co_await execute(queue, std::move(entry), std::move(sessions));
    };
    // 普通目录使用独立工作池，排队计数须在工作线程可见前更新。
    if (queue->id.type == Type::ExecDir) {
      // 在许可管理器的互斥锁下登记等待任务，供目录并发调度参考。
      manager_.directoryPermits_.queueTask();
      // 目录工作项统一以同一优先级入池。
      manager_.gcDirWorkers_->enqueue(std::move(job), 0);
    // 共享池接收文件批次和对象目录任务。
    } else {
      // 交付回调后由工作线程执行，扫描器不等待清块完成。
      manager_.gcWorkers_->enqueue(std::move(job), priority);
    }
  }
  // 返回派发数用于扫描退避，不代表已完成的文件数。
  co_return dispatched;
}

// 工作线程接手已登记的任务，按类型执行并处理失败交接。
CoTryTask<void> GcQueues::execute(const std::shared_ptr<Queue> &queue, Entry entry, GcSessionView sessions) {
  // 所有退出路径都在锁内移除本分片的在途后缀，持久化源键另行处理。
  SCOPE_EXIT { queue->inflight.lock()->erase(entry.sortKey); };
  // 停机时不开始新工作，重启可从原键恢复。
  if (manager_.stop_) co_return Void{};
  // 按来源队列选择收尾方式，保留原分片供暂停时续排。
  auto type = queue->id.type;
  // 派发后才被禁用的任务需要交接，避免直接开始回收。
  if (!manager_.config_.gc().enable()) {
    // Tasks already disabled when picked up are handed off without starting reclamation.
    // 只有源键仍在时才写后继并清源。
    co_return co_await finish(entry, [&](IReadWriteTransaction &txn) -> CoTryTask<void> {
      // 两种执行任务都可直接回到原执行分片。
      if (type == Type::ExecDir || type == Type::ExecFile) {
        // 使用新版本戳重新排队，不再叠加入口等待。
        co_return co_await append(txn, type, entry.payload, std::nullopt, entry.queueId);
      }
      // 对象目录先进入重试，到期后还会重新等待清扫窗口。
      co_return co_await retry(txn, entry.payload);
    });
  }
  // File batches persist their failed subset and retire the source themselves, including on
  // failure. Return their result for metrics without issuing a second handoff transaction.
  // 文件批次自行交接失败子集，直接返回以免整批重复入队。
  if (type == Type::ExecFile) co_return co_await files(entry);
  // 目录执行出错时带回失败根及其累计进度。
  std::optional<GcDirectoryItem> current;
  // 普通目录遍历需要会话视图，对象目录则根据墓碑清扫存储。
  auto result = type == Type::ExecDir ? co_await directory(entry, std::move(sessions), &current) : co_await blob(entry);
  // 成功只表示本次执行可以退出，目录可能已续排，对象墓碑也可能还在等待下一轮。
  if (result) co_return Void{};
  XLOGF(ERR, "GC {} task {} failed: {}", typeName(type), folly::hexlify(entry.sortKey), result.error());
  // Shutting down: leave the task where it is. A restart resumes it immediately, while moving it to
  // the retry queue would delay every interrupted task by retry_delay.
  // 停机中断时保留当前持久化进度，避免额外的重试延迟。
  if (manager_.stop_) co_return result;
  // 目录根列表可能已有部分完成，失败后不能直接复用旧快照。
  if (type == Type::ExecDir) {
    // 重读持久化目录任务，首根仍一致才合入失败时的进度。
    CO_RETURN_ON_ERROR(co_await requeueDirectory(entry, Type::Retry, current ? &*current : nullptr));
  // 对象目录没有普通目录的多根进度，按原任务安排重试。
  } else {
    // 在同一事务中登记重试并清除旧对象任务。
    CO_RETURN_ON_ERROR(co_await finish(entry, [&](IReadWriteTransaction &txn) { return retry(txn, entry.payload); }));
  }
  // 即使成功重排也向工作池报告本次执行的原始错误。
  co_return result;
}

// 用源键存在性保护交接回调，数据库暂不可用时只重试元数据收尾。
CoTryTask<void> GcQueues::finish(const Entry &entry,
                                 folly::Function<CoTryTask<void>(IReadWriteTransaction &)> handoff) {
  // 每次 runReadWrite 最多重试十次，未停机时外层对任何返回错误都继续退避重试。
  auto backoff = 10_ms;
  // 停机前持续持有在途名额，避免同一任务被扫描器再次派发。
  while (!manager_.stop_) {
    // 每轮交接在读写事务中执行，回调成功后才尝试提交。
    auto result = co_await manager_.runReadWrite([&](IReadWriteTransaction &txn) -> CoTryTask<void> {
      // 普通读取完整源键，提交时能检测并发清除。
      auto present = co_await exists(txn, entry);
      // 读取错误应重试交接，不能当作源键已经消失。
      CO_RETURN_ON_ERROR(present);
      // An ambiguous commit is safe to replay: the handoff and deletion of this unique key share
      // one transaction, so an absent source means that no further work is needed.
      // 源键可能已随上次交接删除，也可能被搬到其他节点，两种情况都跳过回调。
      if (!*present) co_return Void{};
      // 回调在同一事务内登记后继或更新墓碑，失败时不清源。
      CO_RETURN_ON_ERROR(co_await handoff(txn));
      // 清除这一个版本的源任务，与回调写入一起提交。
      co_return co_await erase(txn, entry);
    });
    // 已确认提交或收到停机信号都结束等待，后者可能仍留有源任务。
    if (result || manager_.stop_) co_return Void{};
    XLOGF(ERR, "GC could not finish task {}: {}", folly::hexlify(entry.sortKey), result.error());
    // Keep ownership while FDB is unavailable. Retry only the durable handoff, retaining any
    // storage results already collected. Shutdown is checked when the current wait returns.
    // 异步等待期间保留已有存储结果，不重新发起清块请求。
    co_await folly::coro::sleep(backoff.asUs());
    // 外层休眠从十毫秒翻倍至一秒，事务执行和内部重试耗时另计。
    backoff = std::min(Duration(backoff * 2), 1_s);
  }
  // 循环开始前已经停机也允许退出，由重启恢复未完成的键。
  co_return Void{};
}

// 使用持久化文件描述符清块，汇总整批后只重排失败文件。
CoTryTask<void> GcQueues::files(const Entry &entry) {
  // 批次在本协程内存活，供各清块子任务借用文件描述。
  const auto &batch = entry.as<GcFileBatch>();
  // 空批或超过格式上限的批次不能交给存储执行。
  if (batch.files.empty() || batch.files.size() > GcConfig::kMaxFileBatchSize) {
    XLOGF(DFATAL,
          "GC file batch {} has invalid file count {}; preserve it for metadata repair",
          folly::hexlify(entry.taskKey),
          batch.files.size());
    // 保留异常批次原值并转入重试，供后续修复。
    CO_RETURN_ON_ERROR(co_await finish(entry, [&](IReadWriteTransaction &txn) { return retry(txn, entry.payload); }));
    // 将批次损坏报告给管理器，避免记为清块成功。
    co_return makeError(MetaCode::kInconsistent, "invalid GC batch");
  }
  // The inodes are gone already: nothing is read, the batch is the complete description.
  // 为一个文件创建清理协程，成功值是各布局合计删除的块数。
  auto remove = [&](const GcFile &file) -> CoTryTask<size_t> {
    // 每个子任务实际启动时复查开关，窗口外等待期间可能已经暂停。
    if (manager_.stop_ || !manager_.config_.gc().enable()) {
      // 未开始的文件以中断结果参与汇总，不能当作已清理。
      co_return makeError(StatusCode::kInterrupted, "GC stopped before starting this file");
    }
    // FileHelper 先清主布局再清副布局，批量上限按链生效，任一布局失败都按整个文件重试。
    co_return co_await manager_.fileHelper_->remove(*manager_.pickStorageClient(),
                                                    file,
                                                    manager_.config_.gc().retry_remove_chunks(),
                                                    manager_.config_.gc().remove_chunks_batch_size());
  };
  // 按文件原顺序保存异步任务，便于用结果下标定位失败文件。
  std::vector<CoTryTask<size_t>> tasks;
  // 每个协程借用批次内的一项，全部结果收齐前批次保持有效。
  for (const auto &file : batch.files) tasks.push_back(remove(file));
  // 根据批次优先级恢复文件大小档位。
  const auto lane = GcManager::fileLaneOf(batch.priority);
  // Only small-file batches use the concurrent removal window.
  // 仅小文件允许批内并发，窗口至少为一，其他档逐个执行。
  auto window =
      lane == GcManager::GcLane::FILE_SMALL ? std::max<size_t>(1, manager_.config_.gc().gc_batch_job_size()) : 1;
  // 限制同时执行的文件数并等待全部结果，单个失败也要收集其他项。
  auto results = co_await folly::coro::collectAllWindowed(std::move(tasks), window);
  // Shutting down: leave the batch in its queue. A restart re-runs it and chunk removal is
  // idempotent, whereas deferring it here would delay the retry by retry_delay.
  // 停机时保留原批次，已删的块允许重启后再次尝试删除。
  if (manager_.stop_) co_return Void{};
  // 新批次只收集本轮未成功的文件。
  GcFileBatch failed;
  // 重试沿用原优先级，避免按新配置重新分档。
  failed.priority = batch.priority;
  // 按原下标逐个核对存储结果，保留失败文件的完整清块信息。
  for (size_t i = 0; i < results.size(); ++i) {
    // 成功项不进入重试集合，即使实际删除数为零也算成功。
    if (results[i]) continue;
    XLOGF(ERR, "GC file {} failed: {}", batch.files[i].id, results[i].error());
    // 复制失败描述符，后续重试无需恢复已删除的 inode。
    failed.files.push_back(batch.files[i]);
  }
  // 把失败子集入队和整批源键清除合并为一次可重放交接。
  CO_RETURN_ON_ERROR(co_await finish(entry, [&](IReadWriteTransaction &txn) -> CoTryTask<void> {
    // 全部成功时不生成空批次，交接只需清除源键。
    if (!failed.files.empty()) CO_RETURN_ON_ERROR(co_await retry(txn, Payload{failed}));
    co_return Void{};
  }));
  // 收尾可能因停机提前返回，此时不能假定交接已确认。
  if (manager_.stop_) co_return Void{};
  // 从总文件数扣除失败数，计量单位与删除块数不同。
  const auto completed = batch.files.size() - failed.files.size();
  // 按文件档位累计成功项，整批失败时不增加完成量。
  if (completed) gcFilesCompleted.addSample(completed, {{monitor::TagKey::kInstance, GcManager::instanceOf(lane)}});
  // 再按原顺序为每个成功文件准备审计记录。
  for (size_t i = 0; i < results.size(); ++i) {
    // 只对成功结果取实际删除块数，连同文件描述和档位记入日志。
    if (results[i]) manager_.logFileGc(batch.files[i], *results[i], lane);
  }
  // 完成持久化交接和成功项记录后才向工作池传播错误。
  for (const auto &result : results) {
    // 首个错误交给 runGcJob 做失败统计，工作池不会据此重新投递整批。
    CO_RETURN_ON_ERROR(result);
  }
  co_return Void{};
}

// 根据墓碑布局清扫对象目录，只有完整空扫才允许删除 inode。
CoTryTask<void> GcQueues::blob(const Entry &entry) {
  // 扫描所得任务提供目录编号，是否曾开始清扫须另读持久化值。
  const auto &task = entry.as<GcBlob>();
  // 零编号无法定位墓碑，拒绝发起存储清理。
  if (task.dir == InodeId()) co_return makeError(MetaCode::kInconsistent, "invalid Blob task");
  // Persist an attempt marker. Recovery of an interrupted sweep restarts the full wait;
  // it must not immediately interpret a partially emptied directory as a clean sweep.
  // An ambiguously committed marker can also take this path on transaction retry. Waiting
  // another full window is the same conservative recovery choice, even if no sweep started.
  // 清扫前先提交尝试标记，重启后才能识别可能只清了一部分的目录。
  auto inode = co_await manager_.runReadWrite([&](IReadWriteTransaction &txn) -> CoTryTask<std::optional<Inode>> {
    // The marker is read from the record itself, never from the scan snapshot.
    // 用普通点读取得最新标记，并检测并发改写或迁移。
    auto value = co_await txn.get(entry.taskKey);
    // 数据库读取失败时不能据扫描快照开始清扫。
    CO_RETURN_ON_ERROR(value);
    // 源任务已不在此处，无需再次访问对象数据。
    if (!*value) co_return std::nullopt;
    // 使用单独的对象接收事务内读到的最新载荷。
    GcBlob persisted;
    // 标记无法解码时保留错误，不猜测上次尝试的状态。
    if (auto result = serde::deserialize(persisted, **value); !result) co_return makeError(std::move(result.error()));
    // 已有尝试标记意味着无法确认前次是否完整结束。
    if (persisted.sweepStarted) {
      // 清掉旧尝试状态，让下一轮等待结束后可以重新清扫。
      persisted.sweepStarted = false;
      // 从当前时间重新等待完整保护期，覆盖上次中断或提交不明。
      CO_RETURN_ON_ERROR(co_await append(txn, Type::EntryBlob, persisted, UtcTime::now()));
      // 在同一事务移除带旧标记的源任务。
      CO_RETURN_ON_ERROR(co_await erase(txn, entry));
      // 本次只重排，空结果阻止事务外立即启动清扫。
      co_return std::nullopt;
    }
    // 加载仍保留布局的对象目录 inode，供事务外访问存储。
    auto inode = co_await Inode::load(txn, task.dir);
    // 读取失败直接中止本次标记事务。
    CO_RETURN_ON_ERROR(inode);
    // 墓碑缺失会丢失布局依据，不能据此推断对象已经清空。
    if (!*inode) {
      // Blob objects are not FDB dentries. A missing inode loses their layout and cannot prove
      // an empty sweep; normal completion removes this task and its inode atomically.
      co_return makeError(MetaCode::kInconsistent, fmt::format("missing Blob tombstone {}", task.dir));
    }
    // 只有不再被链接且允许修改的对象目录才能开始清扫。
    if (!(**inode).isBlobDir() || (**inode).nlink || ((**inode).acl.iflags & FS_IMMUTABLE_FL)) {
      co_return makeError(MetaCode::kInconsistent, "invalid Blob tombstone");
    }
    // 在发出存储请求前标明本轮已开始。
    persisted.sweepStarted = true;
    // 原键就地更新，保留任务身份以便完成时复查。
    CO_RETURN_ON_ERROR(co_await txn.set(entry.taskKey, serde::serialize(persisted)));
    // 将目录布局带出事务，提交成功后才可用于清扫。
    co_return std::move(*inode);
  });
  // 标记事务失败时不发起任何存储操作。
  CO_RETURN_ON_ERROR(inode);
  // 任务已经移走或重新计时，本次没有需要清扫的目录。
  if (!*inode) co_return Void{};
  // 标记提交后若停机或禁用则原地退出，下次按中断路径重新等待。
  if (manager_.stop_ || !manager_.config_.gc().enable()) co_return Void{};
  // 清扫索引及各布局的数据对象，返回本轮逻辑删除数，不能据此推算已释放的物理空间。
  auto removed = co_await manager_.scavengeBlobDirChunks(**inode);
  // 存储出错交给执行层安排重试，不能进入空扫收尾。
  CO_RETURN_ON_ERROR(removed);
  // 复核源键仍存在后，将本轮结果与清源一起提交。
  co_return co_await finish(entry, [&](IReadWriteTransaction &txn) -> CoTryTask<void> {
    // 只要删到对象就还需再等一轮，防止遗漏缓存布局产生的迟到写入。
    if (*removed) {
      // Objects were still present: wait the full window again, without the attempt marker.
      // 复制原任务构造下一次清扫，保留同一墓碑编号。
      auto again = task;
      // 新任务尚未尝试清扫，不能继承本轮的中断标记。
      again.sweepStarted = false;
      // 以完成本轮清扫后的时间为新等待起点。
      CO_RETURN_ON_ERROR(co_await append(txn, Type::EntryBlob, again, UtcTime::now()));
    // 本次完整清扫没有删除任何对象，才允许回收墓碑。
    } else {
      // 删除目录 inode 与清除源任务原子提交，避免留下失去布局的孤立任务。
      CO_RETURN_ON_ERROR(co_await Inode(task.dir).remove(txn));
    }
    co_return Void{};
  });
}

}  // namespace hf3fs::meta::server
