#pragma once

#include <algorithm>
#include <cstdint>
#include <folly/Portability.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/hash/SpookyHashV2.h>
#include <folly/lang/Bits.h>
#include <folly/logging/xlog.h>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include "common/kv/KeyPrefix.h"
#include "common/net/ib/RDMABuf.h"
#include "common/serde/SerdeComparisons.h"
#include "common/serde/SerdeHelper.h"
#include "common/utils/Address.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"

namespace hf3fs::meta_cache_directory {

// Wire-format and layout constants. They are persisted in control records
// and compiled into every client and server binary, so changing any of them
// breaks compatibility with existing data and deployments.
// Version 0 marks unpublished history and must never produce cache binaries.
// 描述符持久化此版本，读写两端必须据此采用相同的桶映射。
inline constexpr uint32_t kFormatVersion = 1;
// 编译时挡住未发布的零版本，避免把它写入控制记录。
static_assert(kFormatVersion > 0, "Unreleased meta cache protocol must not be built");
// 全局桶号占 33 位，其中高 7 位决定逻辑分片。
inline constexpr uint8_t kBucketBits = 33, kShardBits = 7;
// Key prefixes for control records and commit fence tokens; each is exactly
// four bytes so that encoded keys stay in the small-string buffer.
// ControlView 以控制键前缀一次扫描所有分片的模式与实例。
inline constexpr std::string_view kControlPrefix = kv::toStr(kv::KeyPrefix::MetaCacheControl);
// 恢复任务只对令牌键声明写冲突，不必改动分片的控制记录。
inline constexpr std::string_view kFencePrefix = kv::toStr(kv::KeyPrefix::MetaCacheFence);
// 两类键都依赖固定前缀长度，后缀从第五个字节开始。
static_assert(kControlPrefix.size() == 4 && kFencePrefix.size() == 4, "cache key prefixes must be four bytes");
// Commit fence tokens are drawn uniformly per attempt. A recovery barrier on
// one token only disturbs the in-flight attempts that drew the same token, so
// the count trades key-space size against that collision probability; 1e5
// keeps it negligible at realistic write concurrency while the key stays small.
// 令牌模式下 Writer 每次准备从 [0, 100000) 抽取一个编号，所有目标分片共用。
inline constexpr uint32_t kFenceTokenCount = 100000;
// 许可从控制刷新发起时起算五秒，重试耗时也占用有效期。
inline constexpr Duration kPermitTTL = 5_s;
// Covers clock-rate ratio beta/alpha <= 1.5. CLOCK_BOOTTIME includes suspend.
// 在节点时钟速率之比不超过 1.5 的前提下，确认只写或排空后等 7.5 秒可覆盖旧许可的 5 秒寿命。
inline constexpr Duration kTransitionWait = 7500_ms;

// Waits until `wait` has elapsed since `confirmedAt`.
// 等待过渡期的协程可把已算好的截止时刻作为起点并传入零时长。
inline CoTask<void> waitTransition(BootTime confirmedAt, Duration wait) {
  // 固定绝对截止时刻，避免协程多次唤醒后反复延长过渡期。
  const auto deadline = confirmedAt + std::chrono::nanoseconds(wait);
  // 每次恢复都重查启动时钟，防止提前唤醒就推进状态。
  while (true) {
    // 使用包含系统挂起时间的时钟计算尚需等待的时长。
    const auto remaining = deadline - BootClock::now();
    // 已到期即可交还控制权，后续事务仍须复核实例。
    if (remaining <= std::chrono::nanoseconds::zero()) co_return;
    // Round up: a sub-microsecond remainder must not turn into a busy loop.
    // 休眠接口按微秒接收时长，先取得完整的微秒数。
    auto sleepFor = std::chrono::duration_cast<std::chrono::microseconds>(remaining);
    // 余下不足一微秒时补齐一微秒，避免反复零时长调度。
    if (sleepFor < remaining) ++sleepFor;
    // 挂起当前协程，恢复后按原截止时刻继续判断。
    co_await folly::coro::sleep(sleepFor);
  }
}

// 版本必须可表示为非负的有符号 64 位整数，此上界本身不可用。
inline constexpr uint64_t kVersionLimit = uint64_t{1} << 63;
// 目录仍有写者时发布全一标记，读端据此拒绝使用缓存值。
inline constexpr uint64_t kLocked = UINT64_MAX;
// Every published version and upper bound is a nonnegative int64.
// 用同一范围检查控制记录下限、完成上界和公开桶版本。
inline constexpr bool isCacheVersion(uint64_t version) { return version < kVersionLimit; }
// Versions obtained from the kv engine itself (read or committed versions) are
// always nonnegative; anything else is a programming error such as reading the
// committed version of a transaction that never committed.
// 从引擎取到的版本在转为协议无符号数前必须满足内部约定。
inline uint64_t requireCacheVersion(int64_t version) {
  // 负数可能表示没有有效提交版本，直接转换会与保留编码混淆。
  XLOGF_IF(FATAL, version < 0, "Version {} cannot be encoded by Cache Directory", version);
  // 经检查的版本可用于快照比较或作为恢复上界。
  return uint64_t(version);
}

// The mapping is a cluster-wide immutable contract, including the domain seeds. Point
// and prefix dependencies share storage but have distinct hash domains.
// The protocol has no online layout upgrades and no per-store overrides: the geometry is
// compiled into every binary and is not carried in the descriptor.
// 写者按全局桶号分组，读者按同一几何布局定位远端版本字。
struct Layout {
  // 全局编号宽度也决定依赖哈希保留多少低位。
  static constexpr uint32_t bucketBits = kBucketBits;
  // 分片位数同时决定控制快照槽数与读会话分片范围。
  static constexpr uint32_t shardBits = kShardBits;

  // 用 64 位计算桶总数，避免 33 位编号空间在移位时溢出。
  static constexpr uint64_t bucketCount() { return uint64_t{1} << bucketBits; }
  // 去掉分片位后，每片有二的二十六次方个版本字。
  static constexpr uint64_t bucketsPerShard() { return uint64_t{1} << (bucketBits - shardBits); }
  // 客户端为每个逻辑分片预留一个许可槽，共 128 个。
  static constexpr uint32_t shardCount() { return uint32_t{1} << shardBits; }
  // 高位直接给出分片下标，调用方须先保证桶号在全局范围内。
  static constexpr uint32_t shardFor(uint64_t bucket) { return bucket >> (bucketBits - shardBits); }
  // 共用一张目录表的分片若片内下标相同，就共享公开字和写者计数。
  static constexpr uint64_t localBucket(uint64_t bucket) { return bucket & (bucketsPerShard() - 1); }
  // 每个公开字占八字节，描述符校验要求远端区域恰好覆盖整片。
  static constexpr uint64_t shardBytes() { return bucketsPerShard() * sizeof(uint64_t); }
};

// 分片号必须能放入单字节键后缀，且不能比全局桶号更宽。
static_assert(kBucketBits > 0 && kBucketBits <= 33 && kShardBits <= 8 && kShardBits <= kBucketBits,
              "invalid cache directory layout");

// Two independent binary key families, both fitting std::string's small buffer:
//   control:      RDCC + 1-byte shard
//   commit fence: RDCF + 4-byte token (big endian)
// The control key is also the shard's lifecycle fence: every business write
// declares a read conflict on it, and every lifecycle transition writes it.
// Commit fence tokens are drawn per business attempt, independently of buckets.
// 业务事务声明读冲突和控制事务声明写冲突必须构造完全相同的二进制键。
struct ControlKeys {
  // 除非显式跳过旁路写栅栏，Writer 在取许可前就为每个涉及的分片登记此键的读冲突。
  static String control(uint32_t shard) {
    // 先检查布局范围再缩窄为单字节，避免错误分片别名。
    XLOGF_IF(FATAL, shard >= Layout::shardCount(), "cache shard {} is out of range", shard);
    // 选用控制记录的键空间，便于按前缀批量读取。
    String key(kControlPrefix);
    // 直接追加编号字节，分片零的后缀也是键的一部分。
    key.push_back(static_cast<char>(shard));
    // 点读和生命周期变更共用这个五字节键。
    return key;
  }
  // 将同一次业务尝试选定的令牌映射到恢复屏障所用的键。
  static String fence(uint32_t token) {
    // 越界令牌违反内部约定，外部请求应先通过 CommitFence 校验。
    XLOGF_IF(FATAL, token >= kFenceTokenCount, "cache fence token {} is out of range", token);
    // 独立前缀使令牌碰撞只影响抽到同一令牌的写尝试。
    String key(kFencePrefix);
    // 固定四字节大端次序，使业务端与恢复端构造相同后缀。
    const auto encoded = folly::Endian::big(token);
    // 按长度追加以保留编码中的零字节。
    key.append(reinterpret_cast<const char *>(&encoded), sizeof(encoded));
    // 返回供精确键冲突范围使用的八字节键。
    return key;
  }
};

// Meta 把可能受写入影响的点查和目录列举分别表示为缓存依赖。
struct Dependency {
  // 类型编号也用作哈希种子，同一串字节的点与前缀使用不同映射域。
  enum class Kind : uint8_t { Point = 1, Prefix = 2 };
  // 记录依赖类别，写登记前会拒绝本地构造的未知类别。
  Kind kind;
  // 持有完整二进制键，原始视图失效后仍可计算写桶。
  std::string key;
  // 点依赖保留完整键，用于单条 inode 或目录项的失效判断。
  static Dependency point(std::string_view key) { return {Kind::Point, std::string(key)}; }
  // MetaKeyPolicy 对目录项写入和父目录列举使用相同的 12 字节前缀。
  static Dependency prefix(std::string_view key) { return {Kind::Prefix, std::string(key)}; }

  // Format 1: SpookyHashV2 over the key bytes, using kind as the fixed seed
  // (point=1, prefix=2). Pin the mapping in TestProtocol; changing it requires
  // a new format version. Folly's SpookyHash uses native-endian word loads.
  // 读端可以直接用类别与键视图定位桶，无须先复制为依赖对象。
  static uint64_t bucketFor(Kind kind, std::string_view key) {
    // 哈希按本机字节序装载数据，限制为小端以固定跨节点结果。
    static_assert(folly::kIsLittleEndian, "cache bucket mapping requires little-endian SpookyHashV2");
    // 显式传入键长以包含内嵌零字节，并用类别隔离点查与前缀。
    return folly::hash::SpookyHashV2::Hash64(key.data(), key.size(), static_cast<uint64_t>(kind)) &
           // 桶数为二的幂，掩码截取低 33 位作为全局编号。
           (Layout::bucketCount() - 1);
  }
  // 写端从持有的键计算桶号，与读端直接计算的路径一致。
  uint64_t bucket() const { return bucketFor(kind, key); }

  // Sorted, deduplicated write buckets for a complete dependency set. Only
  // this process builds dependencies, so an unknown kind is a bug.
  // 为一次业务写入汇总完整桶集合，避免同一桶被重复计为多个写者。
  static std::vector<uint64_t> buckets(std::span<const Dependency> dependencies) {
    // 只保留编号，后续分片登记无需向目录发送业务键。
    std::vector<uint64_t> buckets;
    // 按去重前的最大数量预留空间，避免遍历时重复扩容。
    buckets.reserve(dependencies.size());
    // 逐个转换依赖，同一键或哈希碰撞都可能产生重复编号。
    for (const auto &dependency : dependencies) {
      // 未知类别会让写端遗漏读端对应的桶，因此视为内部错误。
      XLOGF_IF(FATAL,
               dependency.kind != Kind::Point && dependency.kind != Kind::Prefix,
               "unknown cache dependency kind {}",
               static_cast<int>(dependency.kind));
      // 先收齐全局编号，再统一处理不同依赖间的碰撞。
      buckets.push_back(dependency.bucket());
    }
    // 排序使相同编号相邻，也使同一分片的桶集中排列。
    std::sort(buckets.begin(), buckets.end());
    // 删除重复编号，单次登记中每个受影响的桶只占一次计数。
    buckets.erase(std::unique(buckets.begin(), buckets.end()), buckets.end());
    // Writer 再按编号高位拆分成各分片的登记列表。
    return buckets;
  }
};

// One identity per Writer lifetime and an attempt number unique within it. The
// server only rejects attempts it has actually closed, so begin/finish may
// arrive out of order without relying on sequence ordering.
// 同一事务跨片登记时，Writer 给每个非旁路分片单独分配序号，目录在该客户端名下按序号和分片查找。
struct AttemptId : serde::SerdeHelper<AttemptId> {
  // 每个 Writer 生命周期使用同一标识，零值表示尚未分配。
  SERDE_STRUCT_FIELD(clientId, Uuid::zero());
  // Writer 在互斥锁内递增序号，耗尽时拒绝继续分配以免回绕。
  SERDE_STRUCT_FIELD(sequence, uint64_t(0));

 public:
  // 默认对象保留无效身份，不能直接用于登记或结束请求。
  AttemptId() = default;
  // 将本次分配的序号绑定到写者，后续完成消息复用同一对值。
  AttemptId(Uuid client, uint64_t number)
      : clientId(client),
        sequence(number) {}
  // 服务端只有在两部分均已分配时才接受这个身份。
  bool valid() const { return clientId != Uuid::zero() && sequence != 0; }
  // 仅序号相同不足以认定是同一个写者的重发。
  bool operator==(const AttemptId &other) const { return clientId == other.clientId && sequence == other.sequence; }
  // 为有序容器提供跨客户端的稳定比较，不能据此推断消息到达顺序。
  bool operator<(const AttemptId &other) const {
    // 先区分写者，再比较该写者内部的序号。
    return std::tie(clientId, sequence) < std::tie(other.clientId, other.sequence);
  }
};

// How the commit version of one write attempt is bounded if its outcome is
// unknown. Fixed by the writer before begin and immutable for the attempt:
//   Token:   the attempt declared a read conflict on ControlKeys::fence(token);
//            a write barrier on that key later yields the bound.
//   Version: the deployment guarantees commit <= value for this attempt. The
//            value is a safe bound immediately, even if it is in the future:
//            caches with readVersion < value cannot pass validation.
// Neither the Directory nor elapsed wall time can establish the Version
// guarantee; it is a deployment contract.
// 提交结果未知或完成通知未送达时，目录按登记时固定的方案恢复超时登记。
struct CommitFence : serde::SerdeHelper<CommitFence> {
  // 未设置方案不能登记，令牌需另做事务，版本方案可直接使用上界。
  enum class Kind : uint8_t { Invalid = 0, Token = 1, Version = 2 };
  // 类型决定恢复任务如何解释同一个数值字段。
  SERDE_STRUCT_FIELD(kind, Kind::Invalid);
  // 令牌允许为零，显式版本上界则必须大于零。
  SERDE_STRUCT_FIELD(value, uint64_t(0));

 public:
  // 启用写栅栏且最大版本跨度为零时，Writer 选用令牌，有依赖桶才在令牌键上声明读冲突。
  static CommitFence token(uint32_t token) {
    // 从无效状态构造，随后的两个字段共同确定令牌方案。
    CommitFence fence;
    // 指示恢复任务需要提交对应键的写冲突屏障。
    fence.kind = Kind::Token;
    // 保存业务事务已选定的令牌号，同一次尝试的各分片共用它。
    fence.value = token;
    // 返回的令牌本身不能用作缓存版本。
    return fence;
  }
  // 部署能保证最大版本跨度时，写者传入读版本加该跨度所得的上界。
  static CommitFence version(uint64_t version) {
    // 由工厂统一配对版本类型与数值，防止恢复时误作令牌。
    CommitFence fence;
    // 此类登记过期后可在目录表锁内直接完成，无需等待控制库。
    fence.kind = Kind::Version;
    // 记录的是可能的最大提交版本，允许高于当前读版本。
    fence.value = version;
    // 服务端接收登记时仍会校验上界范围。
    return fence;
  }
  // Writer 据此决定是否还要声明令牌键读冲突，恢复端据此选择处理方式。
  bool isVersion() const { return kind == Kind::Version; }
  // 登记前验证类型和值的组合，避免写者计数增加后无法安全恢复。
  Result<Void> validate() const {
    // 令牌落在可构键的范围内即可，不能套用版本的非零限制。
    if ((kind == Kind::Token && value < kFenceTokenCount) ||
        // 直接给出的上界须为正且不占用公开字的保留编码。
        (kind == Kind::Version && value > 0 && isCacheVersion(value))) {
      // 通过检查仅表示编码合法，版本跨度保证仍由部署提供。
      return Void{};
    }
    // 拒绝未指定方案或越界值，调用方不会据此建立活动登记。
    return makeError(StatusCode::kInvalidArg, "invalid cache commit fence");
  }
  // 重发登记与恢复后复查都要求方案和值同时匹配。
  bool operator==(const CommitFence &other) const { return kind == other.kind && value == other.value; }
};

// 读端将一次 RDMA 读取的八字节内容解释为锁定标记或版本上界。
struct Word {
  // 零值是合法版本，不能用它代替读取失败。
  uint64_t raw = 0;
  // Validator 先判断锁定，再将普通版本与缓存读版本比较。
  bool isLocked() const { return raw == kLocked; }
  // 从远端公开字解码时允许尚有写者的专用标记。
  static Result<Word> decode(uint64_t raw) {
    // 最高位置位却并非全一时，没有合法的协议含义。
    if (!isCacheVersion(raw) && raw != kLocked)
      // 报告数据损坏，读端将该次验证视为不可用。
      return makeError(StatusCode::kDataCorruption, "invalid cache directory public word");
    // 保留原值以区分锁定、版本过新和可用三种判断。
    return Word{raw};
  }
  // 本地构造普通版本字时不允许传入锁定标记。
  static Result<Word> version(uint64_t version) {
    // 对构造参数越界返回参数错误，与远端数据损坏区分。
    if (!isCacheVersion(version)) return makeError(StatusCode::kInvalidArg, "invalid cache version");
    // 合法上界无需额外编码即可与快照版本比较。
    return Word{version};
  }
};

// CPU-published, aligned words; readers have RDMA READ access on every NIC.
// The instance id is the identity of one serving process per shard: it is
// drawn at startup, named by every RPC and permit, and burned for good once the
// instance is retired. Install baselines compare instance ids for that reason.
// 控制记录把分片身份、请求地址和可远读区域作为一个整体交给客户端。
struct ShardDescriptor : serde::SerdeHelper<ShardDescriptor> {
  // 只有布局协议一致的节点才能解释内存中的桶偏移。
  SERDE_STRUCT_FIELD(formatVersion, kFormatVersion);
  // 分片重新启用时更换身份，使旧许可发出的消息无法作用于新一轮服务。
  SERDE_STRUCT_FIELD(instanceId, Uuid::zero());
  // 逻辑分片号必须同时匹配控制键后缀和请求桶的高位。
  SERDE_STRUCT_FIELD(shard, uint32_t(0));
  // 客户端按这些服务地址组织同节点的批量调用。
  SERDE_STRUCT_FIELD(addresses, std::vector<net::Address>{});
  // 远端缓冲区描述整片公开字，客户端据此生成单桶读取范围。
  SERDE_STRUCT_FIELD(memory, net::RDMARemoteBuf{});
  // This directory raises equal-version finishes above that version, so a
  // validated committed mutation may be cached without rereading its snapshot.
  // Missing on old directory descriptors: only snapshot-derived values are safe.
  // 目录合并相等上界时会在可编码范围内加一，所有涉及的分片都声明此能力且可读才允许直接回填提交值。
  SERDE_STRUCT_FIELD(commitValueCache, false);

 public:
  // Descriptors only come from this process or from a control record that
  // Control::decode has already checked, so an invalid one is a bug.
  // 只检查描述符的静态条件，地址列表非空并不代表已有可用的 RDMA 连接。
  bool valid() const {
    // 先排除不兼容格式、未分配身份以及布局之外的分片。
    return formatVersion == kFormatVersion && instanceId != Uuid::zero() && shard < Layout::shardCount() &&
           // 远端基址须非零且按八字节对齐，区域长度必须恰好为一片的 512 MiB。
           memory.valid() && memory.addr() % 8 == 0 && memory.size() == Layout::shardBytes() && !addresses.empty();
  }
  // 内部生命周期操作要求描述符事先已校验，违反约定时触发致命检查。
  void check() const { XLOGF_IF(FATAL, !valid(), "invalid cache directory shard descriptor for shard {}", shard); }
  // 将全局桶号转换为只覆盖对应公开字的远端缓冲区。
  net::RDMARemoteBuf bucket(uint64_t globalBucket) const {
    // 取低位前必须核实归属，否则不同分片的相同片内下标会读到错误版本。
    XLOGF_IF(FATAL,
             globalBucket >= Layout::bucketCount() || Layout::shardFor(globalBucket) != shard,
             "bucket {} does not belong to cache directory shard {}",
             globalBucket,
             shard);
    // 片内下标乘字宽得到字节偏移，每次只暴露一个八字节字。
    return memory.subrange(Layout::localBucket(globalBucket) * sizeof(uint64_t), sizeof(uint64_t));
  }
  // 生命周期复核比较全部序列化字段，身份相同但内存或地址改变也不接受。
  bool operator==(const ShardDescriptor &other) const { return serde::equals(*this, other); }
};

}  // namespace hf3fs::meta_cache_directory
