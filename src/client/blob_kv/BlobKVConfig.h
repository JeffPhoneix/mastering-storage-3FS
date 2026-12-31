#pragma once

#include <algorithm>
#include <optional>

#include "client/blob_kv/BlobKVTypes.h"
#include "client/blob_kv/ChunkFooter.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Duration.h"
#include "common/utils/Size.h"
#include "fbs/mgmtd/MgmtdTypes.h"

namespace hf3fs::blob_kv {

// ============================================================================
// TableConfig: routing and persistent layout. ClientConfig: runtime resources.
//
// Config items are prefixed with key_ / chunk_ to indicate which store they
// belong to.  key_ targets the SSD cluster (metadata + pending), chunk_
// targets the HDD cluster (packed data blobs).
// ============================================================================

// Default and minimum key_max_meta_chunk_size: the engine's smallest non-inline allocation.
// 现有 SSD 记录可能占满 64 KiB，缩小读取上限会截断这些记录。
inline constexpr uint32_t kMinKeyMaxMetaChunkSize = 64 * 1024;

// 命名表由 Runtime 从目录记录恢复布局，SSD 单条记录预算则取自当前集群配置。
class TableConfig : public ConfigBase<TableConfig> {
 public:
  // ─── KeyStore (SSD: metadata + pending) ───
  // KeyStore 启动时按此编号从 SSD 路由快照取出元数据链表。
  CONFIG_ITEM(key_chain_table_id, flat::ChainTableId(0));
  // 必须固定具体版本，KeyStore 拒绝随扩容改变含义的零版本。
  CONFIG_ITEM(key_chain_table_version, flat::ChainTableVersion(0));
  // 同一表的读写和维护须用同一映射算法定位键所在的 SSD 链。
  CONFIG_ITEM(key_chain_mapper, std::string("hash_v1"));
  // Max size (bytes) for a single KeyStore value (KeyRecord, Pending, Candidate). This limits both:
  //  - Write: serialized data exceeding this is rejected at client side.
  //  - Read: used as the read length passed to storage (must be >= actual stored size).
  // Deployment-wide and raise-only: every reader (SDK clients and maintenance) must use a
  // new value before any writer does; a smaller value would truncate existing records.
  // Values <= 4 KiB (chunk_engine CHUNK_SIZE_INLINE) are inline; larger values use
  // non-inline chunks, and overwrites may cross that threshold in either direction.
  // 限制序列化后的整条记录字节数，KeyStore 写前逐项检查，读时按此长度申请空间。
  CONFIG_ITEM(key_max_meta_chunk_size, uint32_t(kMinKeyMaxMetaChunkSize));

  // ─── ChunkStore (HDD: packed data chunks) ───
  // DEPLOYMENT-IMMUTABLE once any data is written. Chain-table versions may
  // advance for expansion; each KeyRecord and PendingRecord persists the exact
  // table ID and historical version used by its write. Maintenance routes from
  // those persisted fields and treats a mismatch with this expected ID as a
  // configuration error.
  // 新写入和历史数据清理共用这个 HDD 链表编号，ChunkStore 启动时拒绝零值。
  CONFIG_ITEM(chunk_chain_table_id, flat::ChainTableId(0));
  // 运行时必须指定非零写版本，旧键按各自记录的版本回查链列表。
  CONFIG_ITEM(chunk_chain_table_version, flat::ChainTableVersion(0));
  // DEPLOYMENT-IMMUTABLE once any data is written: KeyRecord locations depend
  // on this mapping for foreground reads.
  // 放置候选和读回 Blob 都用该算法把物理标识映射到链下标。
  CONFIG_ITEM(chunk_chain_mapper, std::string("hash_v1"));

  // ─── Storage Layout ───
  // DEPLOYMENT-IMMUTABLE maximum and packing target: Location bounds and multipart
  // splitting depend on it. Adaptive foreground writes may seal smaller Blobs.
  // 逻辑分片和共享缓冲池均按这个物理块上限计量，即使本次封块更小也不改变池中单块大小。
  CONFIG_ITEM(chunk_size, 16_MB);
  // Budget for the TailRecord footer at each Blob's actual tail. Small sealed
  // Blobs need only their actual Footer size, not this entire reservation.
  // Must be at least ChunkFooter::TRAILER_SIZE.
  // Two guarantees derive from this budget:
  //  - planPack seals a chunk when footer wire size would exceed it, so
  //    dataBytes <= chunk_size - footer_reserved (data capacity is stable);
  //  - readers fetching the last min(actualLength, footer_reserved) bytes get a
  //    complete TailRecord (read-amplification upper bound after length discovery).
  // Raising it is safe (old chunks are self-describing). Lowering it below a
  // previously written footer size makes maintenance retain tasks of either source.
  // Retrying with a larger read is not implemented yet.
  // 每块预扣的尾部字节预算同时限制条目数量和维护读取尾部的范围。
  CONFIG_ITEM(footer_reserved, 128_KB);
  // 单个逻辑值跨所有分片合计受此限制，读回时也要校验。
  CONFIG_ITEM(max_value_size, 256_MB);
  // Maximum total MetaChunk size (KeyRecord + inline payload) stored inline in KeyStore; 0 disables inlining.
  // 非空值须把含标签的记录大小上界与载荷字节数相加后再比较，关闭内联时空值仍只写 SSD。
  CONFIG_ITEM(max_inline_meta_chunk_size, uint32_t{0});
  // Maximum user key length in bytes for this table (default kMaxKeyLen = 128, up to kMaxConfigurableKeyLen = 1024).
  // Per-table setting from TableRecord; cluster.toml [blob_kv] must keep the default 128.
  // 旧表记录中的零按 128 字节恢复，命名表最多放宽到 1024 字节，空键合法。
  CONFIG_ITEM(max_key_len, uint32_t(kMaxKeyLen));
  // Tags size is NOT a separate config knob: per-key tags are bounded by two
  // physical limits checked in planPack — the KeyRecord serde estimate against
  // key_max_meta_chunk_size and the footer entry wire size against footer_reserved.

 public:
  // 分片步长固定为最大块长减去尾部预算，尾部未用满也不扩大步长。
  uint64_t chunkDataCapacity() const { return chunk_size() - footer_reserved(); }

  // 在打包前排除会使容量计算或元数据读写失效的表布局。
  Result<Void> overallValidate() const override {
    // 这里只要求预留区容得下定长尾段且小于块长，能否再放下键和标签由打包时逐项检查。
    RETURN_ON_ERROR_WRAP(ChunkFooter::validateBudget(chunk_size(), footer_reserved()),
                         StatusCode::kConfigValidateFailed,
                         "Invalid chunk layout");
    // Existing records may use the whole default budget; the value can only be raised.
    // 这里只检查部署下限，无法从单份配置判断此前是否已提高过预算。
    if (key_max_meta_chunk_size() < kMinKeyMaxMetaChunkSize) {
      // 拒绝可能连默认大小的历史记录都读不完整的配置。
      return makeError(StatusCode::kConfigValidateFailed,
                       fmt::format("key_max_meta_chunk_size ({}) must be >= {}",
                                   key_max_meta_chunk_size(),
                                   kMinKeyMaxMetaChunkSize));
    }
    // 零表示关闭内联，启用时至少要在无标签、无位置的记录头之外留出一个字节。
    if (max_inline_meta_chunk_size() != 0 &&
        (max_inline_meta_chunk_size() <= keyRecordMaxSerdeSize({}, /*numLocations=*/0) ||
         max_inline_meta_chunk_size() > key_max_meta_chunk_size())) {
      // 内联上限还须能被 KeyStore 整条写入，否则拒绝该表布局。
      return makeError(StatusCode::kConfigValidateFailed,
                       fmt::format("max_inline_meta_chunk_size ({}) must be 0 or in ({}, {}]",
                                   max_inline_meta_chunk_size(),
                                   keyRecordMaxSerdeSize({}, /*numLocations=*/0),
                                   key_max_meta_chunk_size()));
    }
    // 键长上限不能低于默认兼容值，也不能超出持久化键解析器接受的范围。
    if (max_key_len() < kMaxKeyLen || max_key_len() > kMaxConfigurableKeyLen) {
      // 把合法区间返回给建表或打开表的调用者。
      return makeError(
          StatusCode::kConfigValidateFailed,
          fmt::format("max_key_len ({}) must be in [{}, {}]", max_key_len(), kMaxKeyLen, kMaxConfigurableKeyLen));
    }
    // A smaller limit makes the multipart path unreachable and rejects existing
    // larger values on reads. Lower chunk_size to test multipart with small values.
    // 单值限制至少覆盖一块可用数据，避免完整单块值在读回时被判超长。
    if (max_value_size() < chunkDataCapacity()) {
      // 报出扣除尾部后的实际容量，供调用方调整单值上限。
      return makeError(
          StatusCode::kConfigValidateFailed,
          fmt::format("max_value_size ({}) must be >= chunkDataCapacity ({})", max_value_size(), chunkDataCapacity()));
    }
    // 表内约束通过后仍需另行核对运行时资源和路由。
    return Void{};
  }

  // 将运行时写路由交给 ChunkStore，后续按这份配置缓存链列表。
  ChunkStoreRoute chunkStoreRoute() const {
    // 只提取定位新 Blob 所需的字段，打包大小仍由表布局控制。
    return ChunkStoreRoute{
        // 选定 HDD 集群中的目标链表。
        .chainTableId = chunk_chain_table_id(),
        // 用固定版本确定写入时参与映射的链集合。
        .chainTableVersion = chunk_chain_table_version(),
        // 传递启动时创建映射器所用的名称。
        .chainMapper = chunk_chain_mapper(),
        // 将 Blob KV 子类型编码进物理标识，区分共用存储路径的数据。
        .subtype = storage::DataChunkSubtype::BlobKv,
    };
  }
};

/// Upper bound of allocation_entry_lengths_max_entries, which bounds the closed Allocation's size.
// 限制关闭记录附带的条目长度个数，避免可选信息无限增长。
inline constexpr uint32_t kMaxAllocationEntryLengths = 64;

// 按余量选址且快照可用时，每块默认抽取四个随机 UUID，多个候选可能映射到同一条链。
inline constexpr uint32_t kDefaultPlacementCandidateCount = 4;
/// Upper bound of candidate_count so per-chunk candidate buffers stay fixed-size on the stack.
// 放置器用该上限确定栈上候选标识和使用率数组的长度。
inline constexpr uint32_t kMaxPlacementCandidateCount = 16;

// 策略只参与生成新块标识，读已有块无需知道当时的策略。
enum class PlacementStrategy : uint8_t {
  // 直接生成随机 UUID，无需磁盘采样。
  Random,
  // 根据候选链可用余量加权选择，缺少有效快照时退回随机生成。
  Headroom,
};

// Where new chunks go. With Headroom (default), each new chunk draws `candidate_count` random UUIDs and chooses one
// with probability proportional to clamped headroom above `max(chain_usage, low_threshold)` up to
// `emergency_threshold`, where `chain_usage` is the fullest sampled disk among its CR replicas and EC group
// (ChunkPlacement.h). Chains at or below `low_threshold` share equal weight (uniform random); setting
// `low_threshold == emergency_threshold` picks uniformly below that watermark and least-loaded at or above it.
// Reads find a chunk from its UUID alone, so switching strategies changes nothing already written.
// 放置器读取这些热更新项来决定采样节奏和新块的目标链。
class PlacementConfig : public ConfigBase<PlacementConfig> {
 public:
  // 默认按余量选链，首次使用该模式时才启动采样。
  CONFIG_HOT_UPDATED_ITEM(strategy, PlacementStrategy::Headroom);
  // Number of candidate UUIDs evaluated per new chunk in [2, kMaxPlacementCandidateCount].
  // 候选数按物理块计算，同一批中的各块分别抽取。
  CONFIG_HOT_UPDATED_ITEM(candidate_count, uint32_t(kDefaultPlacementCandidateCount), [](uint32_t count) {
    // 至少需要两个候选才能比较，最多不能超过固定数组容量。
    return count >= 2 && count <= kMaxPlacementCandidateCount;
  });
  // Chains at or below this usage share equal peak weight (uniform random among them) so low-usage disks spread IO
  // evenly before capacity balancing kicks in. 0.0 weights across the full [0, emergency_threshold) range; setting
  // low_threshold >= emergency_threshold picks uniformly below emergency_threshold and least-loaded at or above it.
  // 低水位以下使用相同权重，实际计算时低水位会被限制在紧急水位以内。
  CONFIG_HOT_UPDATED_ITEM(low_threshold, 0.85, [](double usage) { return usage >= 0.0 && usage <= 1.0; });
  // Chains at or above this usage have zero weight and are avoided while any sampled chain is below it.
  // 到达紧急水位的链权重为零，全部候选都达到时选择使用率最低者。
  CONFIG_HOT_UPDATED_ITEM(emergency_threshold, 0.90, [](double usage) { return usage > 0.0 && usage <= 1.0; });
  // Minimum fraction of CR chains with at least one sampled replica required before publishing a refreshed snapshot.
  // 有样本的复制链比例不足时沿用旧快照，过期快照不能再参与选址。
  CONFIG_HOT_UPDATED_ITEM(min_chain_coverage, 0.80, [](double ratio) { return ratio > 0.0 && ratio <= 1.0; });
  // How often a writing process refreshes disk usage from storage nodes (plus internal jitter).
  // 刷新周期还参与计算快照最大有效期，最短允许一秒。
  CONFIG_HOT_UPDATED_ITEM(refresh_interval, 5_min, [](Duration interval) { return interval >= 1_s; });
  // Time window over which each refresh spreads its shuffled per-node querySpaceInfo RPCs; 0s sends all at once.
  // 将各节点的空间查询分散到指定时段，零表示不额外错开发送。
  CONFIG_HOT_UPDATED_ITEM(sample_spread, 10_s, [](Duration spread) { return spread >= Duration::zero(); });
};

// 同一客户端的各张表共用运行参数，批次限制与表的持久化布局分开校验。
class ClientConfig : public ConfigBase<ClientConfig> {
 public:
  // 控制内联值、整值 GET 和顺序读到末尾时的 CRC32C 比对，关闭后 ChunkStore 仍拒绝短读。
  CONFIG_ITEM(verify_read_crc, true);
  // 将采样和选址参数交给 HDD 侧的放置器。
  CONFIG_OBJ(placement, PlacementConfig);

  // ─── Timeouts & Retry ───
  // 前台调用省略超时或传零时使用的微秒预算。
  CONFIG_HOT_UPDATED_ITEM(default_timeout_us, uint64_t((30_s).asUs().count()));
  // Reclaim waits ten minutes after a zero-reference check. Readers must finish within five.
  // 单次前台调用最多分配五分钟预算，用于缓冲等待和派发时裁剪重试时长，不会强制中断在途请求。
  CONFIG_HOT_UPDATED_ITEM(max_timeout_us, uint64_t((5_min).asUs().count()), [](uint64_t us) {
    // 拒绝零上限和超过宽限设计的配置，即使调用方请求更长时间也受此限制。
    return us > 0 && us <= uint64_t((5_min).asUs().count());
  });

  // ─── Packing Parameters ───
  // Upgrade maintenance readers before deploying writers with this default.
  // Packing still targets chunk_size; sealed foreground chunks use 64KiB power-of-two classes.
  // 启用后将数据与实际尾长之和按至少 64 KiB 向上取二次幂，再以 chunk_size 封顶。
  CONFIG_HOT_UPDATED_ITEM(adaptive_chunk_size, true);
  // 批量 PUT 在同键去重前检查条数，压实也用该值决定何时提交打包窗口。
  CONFIG_HOT_UPDATED_ITEM(max_batch_put_count, uint32_t(10000));
  // 整值 GET 超过此条数就整批失败，HDD 范围读则按此限制每步的逻辑切片数。
  CONFIG_HOT_UPDATED_ITEM(max_batch_get_count, uint32_t(10000));
  // Meta-only gets read KeyRecords from SSD only and hold no value buffers, so they take far more keys per call.
  // 仅查元数据和打开读取器时使用这一较大的条数上限。
  CONFIG_HOT_UPDATED_ITEM(max_batch_get_meta_count, uint32_t(65536));
  // Bound aggregate logical bytes independently of the RDMA pool. Read output
  // buffers survive across RDMA rounds until batchGet returns, so Rounds alone
  // cannot cap them. Put uses the same bound to cap CPU work per API call.
  // PUT 在规划前汇总原始值字节数，重复键也占用预算。
  CONFIG_HOT_UPDATED_ITEM(max_batch_put_bytes, uint64_t(2_GB));
  // 整值 GET 按命中值的逻辑字节总数检查，缺块重查扣除已成功的字节，HDD 范围读按步使用此预算。
  CONFIG_HOT_UPDATED_ITEM(max_batch_get_bytes, uint64_t(2_GB));
  // Closed Allocations carry each entry's length when the group has at most this many entries, so maintenance can
  // register the chunk without reading its Footer; 0 disables.
  // 按全组物理条目数决定是否保存长度表，多片键每片算一项，超过上限就整组省略。
  CONFIG_HOT_UPDATED_ITEM(allocation_entry_lengths_max_entries, uint32_t(16));

  // ─── Buffer Pool (shared read/write) ───
  // Total RDMA memory budget for chunk buffers. Count = chunk_buf_total / chunk_size.
  // Shared by both read and write paths (tryAlloc is non-blocking, no deadlock).
  // 共享注册内存按最大块长整除得到缓冲数，跨轮保留的逻辑输出另占内存。
  CONFIG_ITEM(chunk_buf_total, 2_GB);

  // Maintenance age limits; these do not start or schedule any background work.
  // Pending age threshold (not writer fencing).
  // 已关闭和未关闭的分配都受此最小秒数限制，启用未关闭分配结算时还要核对存储时间和结算等待期。
  CONFIG_HOT_UPDATED_ITEM(pending_timeout_s, uint32_t((10_min).asSec().count()));
  // Per-Candidate recheck delay in check-only mode; reclaim always checks current references.
  // 常规复查从上次检查起等待指定秒数，未完成的观测可立即续查，零引用回收另按读者宽限期判定。
  CONFIG_HOT_UPDATED_ITEM(gc_scan_interval_s, uint32_t((30_min).asSec().count()));

  // Legacy no-ops: accepted for existing service files. Scheduling lives in [maintenance];
  // the reclamation reader grace is kCandidateReclaimGrace, not gc_grace_period_s.
  // 兼容旧服务配置中的扫描间隔，当前调度器不据此启动任务。
  CONFIG_HOT_UPDATED_ITEM(pending_scan_interval_s, uint32_t((2_min).asSec().count()));
  // 保留旧宽限参数以便加载配置，回收等待使用维护代码中的固定常量。
  CONFIG_HOT_UPDATED_ITEM(gc_grace_period_s, uint32_t((5_min).asSec().count()));
  // No effect: maintenance registers small chunks when it consumes closed Allocations.
  // 旧的小块百分比不再控制登记，维护端消费已关闭的分配记录时处理小块。
  CONFIG_HOT_UPDATED_ITEM(small_chunk_threshold_percent, uint32_t(50));

 public:
  // API timeouts use the configured default for 0/nullopt and always apply the cap.
  // 统一换算前台调用的微秒预算，调用方再据此生成绝对截止时间。
  uint64_t resolveTimeout(std::optional<uint64_t> timeoutUs) const {
    // 将未传超时归并到显式传零的情形。
    const auto requested = timeoutUs.value_or(0);
    // 先替换默认值再取上限，避免调用者绕过最长等待限制。
    return std::min(requested ? requested : default_timeout_us(), max_timeout_us());
  }

  // 联合检查批次容量、请求时限和维护接管时机。
  Result<Void> overallValidate() const override {
    // 限制随分配记录保存的长度表规模，允许用零关闭此优化。
    if (allocation_entry_lengths_max_entries() > kMaxAllocationEntryLengths) {
      // 超过固定上限时拒绝配置，避免写者生成过大的关闭记录。
      return makeError(
          StatusCode::kConfigValidateFailed,
          fmt::format("allocation_entry_lengths_max_entries must be at most {}", kMaxAllocationEntryLengths));
    }
    // 三种批次各自至少要能接受一条请求。
    if (max_batch_put_count() == 0 || max_batch_get_count() == 0 || max_batch_get_meta_count() == 0) {
      // 任一上限为零都会使对应接口拒绝所有非空批次。
      return makeError(StatusCode::kConfigValidateFailed, "batch counts must be non-zero");
    }
    // 默认预算必须为正且不能依赖运行时截断才能满足上限。
    if (default_timeout_us() == 0 || max_timeout_us() == 0 || default_timeout_us() > max_timeout_us()) {
      // 返回配置错误，阻止使用不一致的默认时限启动。
      return makeError(StatusCode::kConfigValidateFailed, "default_timeout_us must be in (0, max_timeout_us]");
    }
    // 把维护端的秒数换成微秒后再与前台最长操作比较。
    const uint64_t pendingTimeoutUs = (1_s * pending_timeout_s()).asUs().count();
    // 除最长操作时间外还要保留一分钟时钟偏差，降低提前接管的风险。
    if (pendingTimeoutUs < max_timeout_us() + uint64_t((1_min).asUs().count())) {
      // 年龄阈值过短时直接拒绝，避免维护端过早检查仍在写入的分配。
      return makeError(StatusCode::kConfigValidateFailed,
                       "pending_timeout_s must cover max_timeout_us plus 60s clock skew margin");
    }
    // 运行参数内部一致，跨表布局的资源检查留给联合校验。
    return Void{};
  }
};

// 客户端启动前核对默认布局与共享资源能否配套使用。
inline Result<Void> validateConfig(const TableConfig &table, const ClientConfig &client) {
  // 先排除无效尾部和记录预算，再依据合法块长检查资源。
  RETURN_ON_ERROR(table.validate());
  // 运行参数自身不合法时原样传播错误。
  RETURN_ON_ERROR(client.validate());
  // 池中至少要有一个完整块，否则分轮调度无法取得首个缓冲。
  if (client.chunk_buf_total() < table.chunk_size()) {
    // 报出总预算和单块需求，便于定位无法开始首轮的原因。
    return makeError(StatusCode::kConfigValidateFailed,
                     fmt::format("chunk_buf_total ({}) must hold at least one chunk ({})",
                                 client.chunk_buf_total(),
                                 table.chunk_size()));
  }
  // 两侧批次预算都须覆盖默认布局的最大单值，打开命名表时不会按该表的单值上限重做这项比较。
  if (client.max_batch_put_bytes() < table.max_value_size() || client.max_batch_get_bytes() < table.max_value_size()) {
    // 任一方向无法处理单个最大值就拒绝启动。
    return makeError(StatusCode::kConfigValidateFailed, "batch byte limits must cover max_value_size");
  }
  // 联合校验通过后由两个存储客户端分别检查实际路由。
  return Void{};
}

}  // namespace hf3fs::blob_kv
