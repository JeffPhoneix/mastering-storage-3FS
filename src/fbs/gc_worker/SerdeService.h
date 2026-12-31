#pragma once

#include "common/serde/Serde.h"
#include "common/serde/SerdeHelper.h"
#include "common/serde/Service.h"
#include "common/utils/UtcTime.h"
#include "fbs/mgmtd/MgmtdTypes.h"

namespace hf3fs::gc_worker {

// echo 用这一对独立的请求和响应验证消息往返，不触发后台扫描。
struct GcWorkerReq {
  // 调用方提供待回显的文本，未指定时发送空串。
  SERDE_STRUCT_FIELD(message, String{});
};

// GcWorkerService 在协程返回前将请求内容复制到响应中。
struct GcWorkerRsp {
  // 调用方可直接与原消息比对，空串也会原样返回。
  SERDE_STRUCT_FIELD(message, String{});
};

/// A TDigest-based distribution: min, percentiles, and max.
// fillDistribution 将摘要各项四舍五入到一位小数，单位随采样字段取秒或次数，无样本时保留全零。
struct Distribution {
  // 样本下界可能来自一次也未访问的对象，单看零值无法区分空分布。
  SERDE_STRUCT_FIELD(min, float{0});
  // 从摘要估计下四分位数，表示样本低端四分之一处的取值。
  SERDE_STRUCT_FIELD(p25, float{0});
  // 中位数描述排序后居中的样本水平，极大值对它的影响小于对均值的影响。
  SERDE_STRUCT_FIELD(p50, float{0});
  // 上四分位数与 p25 一起界定中间约一半样本的取值范围。
  SERDE_STRUCT_FIELD(p75, float{0});
  // 第九十分位数给出最高约一成样本的起点。
  SERDE_STRUCT_FIELD(p90, float{0});
  // 第九十九分位数用于观察高端约百分之一的样本，与单个最大值分开返回。
  SERDE_STRUCT_FIELD(p99, float{0});
  // 保留摘要中的样本上界，便于判断最老对象或最高访问次数偏离 p99 的程度。
  SERDE_STRUCT_FIELD(max, float{0});
};

// 每扫完一张物理表就按映射后的表名分别选取热点，同名根键跨物理表仍各自采样。
struct HotspotEntry {
  // collectTableStats 将原始根键转成显示形式，删除时仍须从原条目取得完整键。
  SERDE_STRUCT_FIELD(root, String{});
  // 扫描时归入该根键的对象数，收齐这么多样本后即可生成分布并释放采样缓冲。
  SERDE_STRUCT_FIELD(blobCount, uint64_t{0});
  // 累加元数据中记录的各对象长度，以该根键下的总字节数降序选取热点。
  SERDE_STRUCT_FIELD(totalSize, uint64_t{0});
  // 取该组首个对象的 user 属性，缺失时留空，后续对象不会改写它。
  SERDE_STRUCT_FIELD(user, String{});
  // 用扫描起点减去各对象的有效访问时间，得到距上次访问的秒数分布。
  SERDE_STRUCT_FIELD(ageDistribution, Distribution{});
  // 每个热点对象贡献一次副本间取最大值后的访问次数，零次也参与分位数估计。
  SERDE_STRUCT_FIELD(accessCountDistribution, Distribution{});
  /// Fraction in [0, 1] of this hotspot's blobs whose merged accessCount is
  /// zero. Zero when the hotspot has no samples.
  // 按该热点内零次访问的对象数直接除以样本数，避免从近似分位数反推占比。
  SERDE_STRUCT_FIELD(zeroAccessCountRatio, float{0});
};

/// Per-chain GC processing state, updated at each phase boundary.
// processChain 在阶段切换时通过 reportStatus 持单链写锁发布整份摘要，查询只能看到已发布的进度。
enum class GcChainState : uint8_t {
  // 初始、正常收尾和列举失败后均可处于空闲态，判断结果还要查看时间和错误字段。
  IDLE = 0,      // waiting for the next scan cycle
  // 开始从链头列举对象并清除上轮错误，此时数量和表统计仍可能来自上轮。
  LISTING = 1,   // Phase 1: listing blobs from the head target
  // 向其他正在提供服务的副本补查访问记录，合并失败且启用中止策略时直接回到空闲态。
  MERGING = 2,   // Phase 2: merging access timestamps from other serving targets
  // 启用淘汰后先发布此状态再评估规则，即使最终没有候选对象也会进入该阶段。
  EVICTING = 3,  // Phase 3: evicting LRU blobs
};

/// Per-table blob count and size within a chain.
// 同一行同时保留扫描时的访问分布和淘汰后的存量，即便本轮删空该表也保留这一行。
struct GcTableStats {
  // 按用户属性映射后的有效表名汇总，实际条件删除仍要按物理表分组。
  SERDE_STRUCT_FIELD(table, String{});
  // 起初计入扫描到的全部对象，淘汰收尾重算时只排除确认删除成功的条目。
  SERDE_STRUCT_FIELD(blobCount, uint64_t{0});
  // 按与对象数相同的范围累加长度字节数，扫描器在各链任务结束后按表求和。
  SERDE_STRUCT_FIELD(totalSize, uint64_t{0});
  /// The oldest effective access time among retained blobs for this table.
  /// Zero if no blobs are retained.  Tells how far back the cache is effective.
  // 在保留对象中取最早的有效访问时间，辅助时间戳仅在有效期内才与主时间戳取较大值。
  SERDE_STRUCT_FIELD(oldestAccessTime, UtcTime{});
  /// The newest effective access time among retained blobs for this table.
  // 取同一批对象的最晚有效访问时间，删空后与最早时间一起回到默认零值。
  SERDE_STRUCT_FIELD(newestAccessTime, UtcTime{});
  /// Blob count grouped by blob size (bytes).  Key = blob size, value = count.
  /// Typically only a few distinct sizes exist (e.g. 2MB, 4MB).
  // 用精确字节长度作键，每个保留对象只给对应长度的计数加一。
  SERDE_STRUCT_FIELD(blobCountBySize, (robin_hood::unordered_map<uint64_t, uint64_t>{}));
  /// Top-K hotspot root keys for this table, ranked by blob count.
  /// Controlled by gc_worker.hotspot_topk config; empty when topk=0.
  // 实现按总字节数选取各物理表内的前 K 项再追加，K 为零时跳过根键统计。
  SERDE_STRUCT_FIELD(hotspots, std::vector<HotspotEntry>{});
  /// Distribution (seconds) of each blob's (accessTime - createTime) for this
  /// table.  This represents how long a blob had already existed at the moment
  /// it was last reused (accessed), i.e. the blob's "reuse age".
  /// MIN/P25/P50/P75/P90/P99/MAX, seconds, 1 decimal.
  // 仅合并访问次数大于零的对象参与，创建时间缺失或不早于有效访问时间时按零秒采样。
  SERDE_STRUCT_FIELD(reuseAgeDistribution, Distribution{});
  /// Reuse age for STATE blobs with merged accessCount > 0, using only the
  /// merged primary timestamp: max(primaryAccessTime - createTime, 0).
  /// Missing createTime contributes zero. Same units/quantiles as above;
  /// zero distribution when no STATE blobs qualify.
  // 从有访问记录的对象中再筛出 STATE，仅按合并后的主时间戳计算复用间隔。
  SERDE_STRUCT_FIELD(stateReuseAgeDistribution, Distribution{});
  /// Distribution of the merged accessCount over all scanned blobs of this
  /// table, including blobs never accessed on any replica (count 0).
  /// MIN/P25/P50/P75/P90/P99/MAX, 1 decimal; zero distribution when the table
  /// has no scanned blobs.
  // 每个扫描对象按已合并副本的最大访问次数采样一次，后续删除不会从分布中扣除样本。
  SERDE_STRUCT_FIELD(accessCountDistribution, Distribution{});
  /// Fraction in [0, 1] of this table's scanned blobs whose merged accessCount
  /// is zero. Zero when the table has no scanned blobs. Unlike percentiles this
  /// is an exact count ratio, so it does not lose the never-accessed share.
  // 用合并次数为零的对象数除以全表扫描样本数，分母为零时返回零。
  SERDE_STRUCT_FIELD(zeroAccessCountRatio, float{0});
  /// Number of scanned blobs that contributed to accessCountDistribution and
  /// zeroAccessCountRatio, i.e. the ratio's denominator. Unlike blobCount it is
  /// not reduced by eviction, so consumers can merge ratios across chains as a
  /// sample-count weighted mean. Zero when the table has no scanned blobs.
  // 跨链汇总零访问占比时以此为权重，使用淘汰后的 blobCount 会漏掉已删样本。
  SERDE_STRUCT_FIELD(accessCountSamples, uint64_t{0});
};

/// Per-chain summary within a disk, exposed via the getDiskStatus RPC.
/// For local-head chains, all fields are populated from the GC status map;
/// for non-head chains, only chainId and isLocalHead are meaningful.
// 查询按链号复制最新发布的单链状态，再用磁盘快照恢复链号、归属和容量，未找到状态时保留快照原值。
struct GcChainSummary {
  // 同一条链可能出现在多块盘上，扫描器按此编号去重，查询也用它查找共享状态。
  SERDE_STRUCT_FIELD(chainId, flat::ChainId{});
  /// Whether this chain's head target is on the current host.
  // 实际按 UPTODATE 副本中目标号与节点号组合哈希最高者确定 GC 归属，选中本机存储节点才置真。
  SERDE_STRUCT_FIELD(isLocalHead, bool{false});

  // --- GC status fields (populated for local-head chains) ---

  /// Current processing state (idle / listing / merging / evicting).
  // 查询读取最近发布的阶段，无对应处理记录时沿用磁盘快照中的空闲初值。
  SERDE_STRUCT_FIELD(state, GcChainState{GcChainState::IDLE});
  /// Wall-clock time when the current (or last) scan started (Phase 1 begins).
  // 条件删除用扫描起点的秒值作为主、辅访问时间上限，访问时间超过上限时拒绝删除。
  SERDE_STRUCT_FIELD(scanStartTime, UtcTime{});
  /// Number of blobs on this chain found during the last Phase 1 scan.
  // 列举完成后以已配置表和未知表的条目总数覆盖旧值，中途退出不会发布半轮计数。
  SERDE_STRUCT_FIELD(totalBlobs, uint64_t{0});
  /// Total blob size in bytes found during the last Phase 1 scan.
  // 全链扫描到的对象长度之和以字节计，淘汰成功后仍保留扫描时的总量。
  SERDE_STRUCT_FIELD(totalSize, uint64_t{0});
  /// Per-table statistics, populated in Phase 3 after merging replica access metadata.
  // 合并后按表名排序发布，合并失败且要求中止时仍可看到上一轮的表统计。
  SERDE_STRUCT_FIELD(tableStats, std::vector<GcTableStats>{});
  /// Per-chain capacity limit in bytes (computed from disk space and EC scaling).
  // 按链的目标顺序取首个已算出的字节配额，找不到则留零，查询时以磁盘快照值为准。
  SERDE_STRUCT_FIELD(capacityLimit, uint64_t{0});
  /// How long Phase 1 (list blobs from head target) took, in milliseconds.
  // 从列举开始计到协程返回的毫秒数，失败也更新，不含随后清理残留 GcChunk 的时间。
  SERDE_STRUCT_FIELD(lastListDurationMs, int64_t{0});
  /// How long Phase 2 (merge access times from other targets) took, in milliseconds.
  // 补查副本访问记录所用的毫秒数，在判断是否因合并失败而中止前就已发布。
  SERDE_STRUCT_FIELD(lastMergeDurationMs, int64_t{0});
  /// Wall-clock time when Phase 3 (eviction) started in the last cycle.
  /// Zero if no eviction was needed.
  // 进入淘汰阶段就写入当前时间，跳过该阶段会沿用旧值，不能据此断定本轮已删除对象。
  SERDE_STRUCT_FIELD(lastGcStartTime, UtcTime{});
  /// How long Phase 3 (LRU eviction) took, in milliseconds.
  // 统计 evictByRules 从规则评估到返回的毫秒数，未执行该阶段时不会重置。
  SERDE_STRUCT_FIELD(lastGcDurationMs, int64_t{0});
  /// Number of blobs evicted (deleted) in the last eviction round.
  // 淘汰阶段结束时汇总逐项返回成功的条件删除次数，仅选为候选的对象不计入。
  SERDE_STRUCT_FIELD(evictedBlobs, uint64_t{0});
  /// Bytes evicted in the last eviction round.
  // 按删除成功条目的扫描长度累加字节数，EC 分片可能仍待清理，磁盘可用空间未必同步增加。
  SERDE_STRUCT_FIELD(evictedSize, uint64_t{0});
  /// Blobs skipped (etag/accessTimestamp mismatch, i.e. modified since scan) in the last round.
  // 条件不匹配和其他逐项删除错误都会计入跳过数，受预算限制而未发出请求的对象不计入。
  SERDE_STRUCT_FIELD(skippedBlobs, uint64_t{0});
  /// Wall-clock time when the last GC cycle (processChain) completed.
  // 列举中断、合并失败中止和仅扫描也会在回到空闲时更新时间，不能用它证明淘汰成功。
  SERDE_STRUCT_FIELD(lastGcTime, UtcTime{});
  /// Most recent error message encountered during this chain's processing.
  // 保存列举请求失败或合并中止的原因，新一轮开始时清空，单项删除错误只计入跳过数并记录日志。
  SERDE_STRUCT_FIELD(lastError, String{});
  /// When the most recent error occurred.
  // recordError 在发布错误时取当前时间，下一轮与错误文本一起清零。
  SERDE_STRUCT_FIELD(lastErrorTime, UtcTime{});
  /// Whether boost mode engaged in the last round because the bytes marked for
  /// eviction exceeded gc_evict_size_limit_per_chain.
  // 每轮先清除此标志，仅在启用加速且待删字节数严格超过非零单链预算时置真。
  SERDE_STRUCT_FIELD(deleteBoostActive, bool{false});
  /// Effective delete batch size used by boost mode (base batch scaled by the
  /// capped backlog ratio); 0 when not boosted.
  // 在时段调整后的基础批量上乘以受限的积压比例，记录加速时每批计划删除的对象数。
  SERDE_STRUCT_FIELD(deleteBoostBatchSize, uint32_t{0});
  /// Number of concurrent conditional-remove batches used by boost mode;
  /// 0 when not boosted.
  // 加速计划允许同时执行的删除批次数至少为一，零表示本轮未启用加速。
  SERDE_STRUCT_FIELD(deleteBoostConcurrency, uint32_t{0});
  /// Per-round eviction budget used by boost mode after applying
  /// evict_size_limit_multiplier; 0 when not boosted.
  // 按加速倍率放大单链字节预算，超过无符号 64 位范围时取最大值。
  SERDE_STRUCT_FIELD(deleteBoostEvictSizeLimit, uint64_t{0});
  /// Backlog-ratio cap applied to the base delete batch size by boost mode
  /// (gc_delete_boost.max_batch_ratio); 0 when not boosted.
  // 返回限制批量放大倍数的上界，实际倍数还取决于候选字节数与预算之比。
  SERDE_STRUCT_FIELD(deleteBoostMaxBatchRatio, double{0});
  // NOTE: binary serde is append-only — a reader stops after the fields it knows.
  // Always add new fields at this tail; inserting one earlier makes older
  // gc_workers/admin CLIs misparse the whole response.
};

/// Per-disk GC observability snapshot exposed via the getDiskStatus RPC.
// 定位器按本机存储节点的空间查询结果逐盘构造快照，查询失败的节点在这批结果中缺席。
struct GcDiskStatus {
  /// Storage node ID that owns this disk.
  // 标识返回空间信息的存储节点，供请求过滤，与接收 RPC 的 GC 工作节点分开。
  SERDE_STRUCT_FIELD(nodeId, flat::NodeId{});
  /// Zero-based index of this disk within the storage node (order from SpaceInfo).
  // 每个节点从零开始按 spaceInfos 顺序编号，跨节点定位磁盘时需同时使用 nodeId。
  SERDE_STRUCT_FIELD(diskIndex, uint32_t{0});
  /// Filesystem path of the disk (e.g. "/data/disk0"), from SpaceInfo::path.
  // 原样带回存储节点上报的路径，便于将盘序号对应到该主机的文件系统。
  SERDE_STRUCT_FIELD(diskPath, String{});
  /// Total disk capacity in bytes.
  // 保留上报的总容量字节数，配置的容量覆盖值只参与配额计算。
  SERDE_STRUCT_FIELD(diskCapacity, uint64_t{0});
  /// Free space in bytes.
  // 记录查询空间时的空闲字节数，本轮删除后重新发布同一快照时不会再次查盘。
  SERDE_STRUCT_FIELD(diskFree, uint64_t{0});
  /// Total number of distinct CR chains that have at least one target on this disk.
  // 将盘上受 GC 管理的非 EC 目标按链号去重，同链在其他盘仍可单独计数。
  SERDE_STRUCT_FIELD(totalChains, uint32_t{0});
  /// Number of CR chains whose head target is on this disk (i.e. GC-owned by this worker).
  // 统计本盘链集合中由本机负责 GC 的链数，跨盘相加可能重复计算同一条链。
  SERDE_STRUCT_FIELD(localHeadChains, uint32_t{0});
  /// Sum of usedSize for all EC targets on this disk, from routing info.
  /// Provides a direct measure of how much space EC data occupies on the disk.
  // 从路由中累加本盘可查到的 EC 目标已用字节数，不能用总容量减空闲量替代。
  SERDE_STRUCT_FIELD(ecTargetUsedSize, uint64_t{0});
  /// Per-chain summaries for chains whose head target is on this disk.
  // 实际按链号升序列出本盘全部受管 CR 链，扫描器只调度其中归本机负责的链。
  SERDE_STRUCT_FIELD(chains, std::vector<GcChainSummary>{});
  /// When this disk snapshot was last updated.
  // 查询各节点空间前统一取时，后续单链进度变化不会刷新这个时间。
  SERDE_STRUCT_FIELD(lastUpdateTime, UtcTime{});
};

// gc-status 先按工作节点选择服务地址，再用此请求读取该服务已有的磁盘快照。
struct GetDiskStatusReq {
  // Optional filter: if non-empty, only return status for these node IDs.
  // 空列表返回快照中的全部磁盘，非空时按存储节点号集合筛选，重复编号不会重复返回磁盘。
  SERDE_STRUCT_FIELD(nodeIds, std::vector<flat::NodeId>{});
};

// 操作器分别在读锁内复制磁盘列表和链状态指针，再逐链加读锁取值，各链进度可能来自不同时刻。
struct GetDiskStatusRsp {
  // 尚未发布快照或没有匹配节点时可成功返回空列表，命令行收到响应后再按链号筛选。
  SERDE_STRUCT_FIELD(disks, std::vector<GcDiskStatus>{});
};

// 客户端与 GcWorkerService 共用服务号和方法号，服务端通过 ServiceWrapper 将请求分派给对应协程。
SERDE_SERVICE(GcWorkerSerde, 0xF1) {
  // Read-only methods (callable under the read-only whitelist): echo(1) and
  // getDiskStatus(3) are side-effect-free status queries (used by admin_cli).
  // Other methods not listed default to write.
  // 只读权限按方法编号判定，新增方法不会自动获得回显和状态查询的只读权限。
  static constexpr auto kReadonlyMethodIds = std::array<uint16_t, 2>{1, 3};

  // 方法 1 仅往返消息，调用成功只能说明回显请求已完成。
  SERDE_SERVICE_METHOD(echo, 1, GcWorkerReq, GcWorkerRsp);
  // Method ID 2 was getGcStatus, removed in favor of enriched getDiskStatus.
  // 方法 3 从内存读取磁盘和链状态，无须等待在途扫描结束，保留已移除方法的编号空位。
  SERDE_SERVICE_METHOD(getDiskStatus, 3, GetDiskStatusReq, GetDiskStatusRsp);
};

}  // namespace hf3fs::gc_worker
