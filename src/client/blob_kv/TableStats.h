#pragma once

#include <algorithm>
#include <cstdint>
#include <optional>
#include <vector>

#include "client/blob_kv/TableFeatures.h"
#include "client/blob_kv/TableScan.h"
#include "common/serde/Serde.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"
#include "fbs/storage/Common.h"

namespace hf3fs::blob_kv {

// Observations over a scan interval, not a snapshot or deletion authorization.
// 汇总一次扫描期间观察到的表用量，并发变更可能让各项来自不同时间。
struct TableStats {
  // 累加读到的 MetaChunk 编码字节，包含墓碑及内联值的记录开销。
  SERDE_STRUCT_FIELD(metaBytes, uint64_t{});
  // 非墓碑记录都算活键，包括逻辑长度为零的值。
  SERDE_STRUCT_FIELD(liveKeys, uint64_t{});
  // 已删除但仍占用元数据的键单列，不计入活键。
  SERDE_STRUCT_FIELD(tombstones, uint64_t{});
  // 累加活键的逻辑值长度，不含记录头和 Blob 尾部。
  SERDE_STRUCT_FIELD(logicalBytes, uint64_t{});
  // 统计列举到的待处理记录数，无需判断是否已到处理年龄。
  SERDE_STRUCT_FIELD(pendingRecords, uint64_t{});
  // 按 SSD 列表中的记录长度计字节，不读取所指的数据块。
  SERDE_STRUCT_FIELD(pendingBytes, uint64_t{});
  // 每个列出的 HDD Blob 计一次，无论当前是否仍被引用。
  SERDE_STRUCT_FIELD(hddBlobs, uint64_t{});
  // Sum of committed Blob lengths from listing; excludes replication/EC/engine overhead.
  // 累加已提交的完整长度，含填充和尾部目录。
  SERDE_STRUCT_FIELD(hddCapacityBytes, uint64_t{});
  // 候选记录只反映维护队列规模，不能据此认定可删除的块数。
  SERDE_STRUCT_FIELD(candidateRecords, uint64_t{});
  // 候选值按编码长度累计，与其对应的 HDD 容量分开。
  SERDE_STRUCT_FIELD(candidateBytes, uint64_t{});  // Encoded SSD values, not engine/replica space.
  // Live keys whose value is empty, a subset of liveKeys. Only scans count them: empty values have no Allocation and
  // no RemoveRef, so the journal never sees them.
  // 空值由扫描识别，维护增量无法补齐这项计数。
  SERDE_STRUCT_FIELD(emptyValues, uint64_t{});
  // Live keys whose value is stored inline in the SSD MetaChunk (inlineSize > 0); a subset of liveKeys.
  // 仅统计值本身内联的活键，列表附带记录正文并不代表值内联。
  SERDE_STRUCT_FIELD(inlineKeys, uint64_t{});
  // Logical bytes of those inline values; a subset of logicalBytes. metaBytes counts them with the KeyRecord headers.
  // 这部分同时包含在逻辑用量里，汇总时不能重复相加。
  SERDE_STRUCT_FIELD(inlineBytes, uint64_t{});
};

/// Changes maintenance consumed since the last merge: closed Allocations add their published keys and chunks,
/// RemoveRefs subtract the keys and bytes they retire, reclamation subtracts the Blobs it removes.
// 维护按实际移除的 Pending 和回收的 Blob 记账，表带 kInlineValues 特性时目录只合并 HDD 两项。
struct TableStatsDelta {
  // 发布增加活键，移除旧引用时扣回相应数量。
  int64_t liveKeys = 0;
  // 闭合分配按发布字节增加，RemoveRef 只扣精确范围的长度，旧提示无范围时只扣键数。
  int64_t logicalBytes = 0;
  // 闭合分配只计至少发布一项的块，未闭合分配无法从日志推断新增块数。
  int64_t hddBlobs = 0;
  // 分配记录有完整的块长数组才累加保留块的提交字节数，回收时扣减。
  int64_t hddCapacityBytes = 0;

  // 四项净变化都为零时，目录可省去一次读改写。
  bool empty() const { return !liveKeys && !logicalBytes && !hddBlobs && !hddCapacityBytes; }
  // 将另一批维护结果合入当前累计值，保留负数供目录合并时处理。
  TableStatsDelta &operator+=(const TableStatsDelta &other) {
    // 键数与逻辑字节分别累计，覆盖写可能只改变字节数。
    liveKeys += other.liveKeys;
    logicalBytes += other.logicalBytes;
    // 物理块的变化独立于键数，一个块可能容纳多个键。
    hddBlobs += other.hddBlobs;
    hddCapacityBytes += other.hddCapacityBytes;
    // 返回同一累计对象供继续合并。
    return *this;
  }
};

/// Present when the journal keeps liveKeys, logicalBytes, hddBlobs and hddCapacityBytes between scans. The other
/// counts change only with scans, which replace all counts and keep the journal.
// 目录中存在此字段时才接受维护增量，扫描校准时沿用原日志。
struct TableStatsJournal {
  // 以微秒记录开始跟踪增量的时刻，建表时取创建时间。
  SERDE_STRUCT_FIELD(startedAtUs, int64_t{});     // Counts follow the journal from here, e.g. the table's creation.
  // 记录最近一次合并的时间，独立于完整扫描的完成时间。
  SERDE_STRUCT_FIELD(lastMergedAtUs, int64_t{});  // Freshness of the journaled counts.
};

// 目录按表 UUID 保存扫描时间、用量和可选的增量跟踪信息。
struct TableStatsRecord {
  // Also orders LWW updates; retained for future scan scheduling optimizations.
  // 微秒起点决定更新优先级，较早或同时开始的扫描不能覆盖已有结果。
  SERDE_STRUCT_FIELD(startedAtUs, int64_t{});
  // 全部范围完成后填写，写回目录失败时重试沿用此时间。
  SERDE_STRUCT_FIELD(completedAtUs, int64_t{});
  // 扫描替换整组计数，日志合并只改支持增量的字段。
  SERDE_STRUCT_FIELD(stats, TableStats{});
  // 缺省时只靠扫描更新，目录合并增量会直接跳过。
  SERDE_STRUCT_FIELD(journal, std::optional<TableStatsJournal>{});
  // SSD key chain stride of the scan that produced `stats` (1 = all key chains, N > 1 = 1-in-N key chains scaled up;
  // 0 = unscanned creation record or legacy record written before this field existed). HDD chains are always full.
  // 保存 SSD 采样步长，零兼容尚未扫描或缺少该字段的旧记录。
  SERDE_STRUCT_FIELD(sampleEvery, uint32_t{0});
};

// The record TableCatalog::create writes, before any scan has completed.
// 调度器据此区分建表初值和已有扫描结果，决定首次校准时间。
inline bool isCreationRecord(const TableStatsRecord &record, uint64_t createdAtUs) {
  // 两个时间都等于建表微秒值才匹配，后续增量合并不改这两个时间。
  return record.startedAtUs == record.completedAtUs && record.completedAtUs == static_cast<int64_t>(createdAtUs);
}

// StatsScanner 跨分片保留进度，目录写入成功或已有扫描的开始时间不早于本轮时才重置。
struct TableStatsScan {
  // 三类 SSD 前缀各自分页，HDD 范围按 Blob 键列举。
  enum class Kind { kMeta, kPending, kHdd, kCandidate };
  // 每个任务独占一个范围，分页位置和已计用量一起保留。
  struct Range {
    // 固定本轮请求的存储链，历史版本共用的 HDD 链只列一次。
    flat::ChainId chain;
    // 决定键区间及本页需要解码的字段。
    Kind kind;
    // 失败后按此断点重读，退避期间其他范围仍可推进。
    ChainScanCursor cursor;
    // 仅累计完整成功的页，最终汇总前保持原始采样值。
    TableStats stats;
  };
  // 首次初始化时绑定表 UUID，防止跨表复用断点。
  Uuid table{};
  // Sampling for large tables. 1 (default) scans every chain. N > 1 scans only one SSD key chain in N (chains 0, N, 2N,
  // ...) and multiplies the SSD counts by (all key chains / key chains scanned); keys are spread evenly over key chains
  // by hash. HDD chains are always scanned in full, so Blob counts are exact. Set it before the first call of a scan;
  // later calls keep it.
  // 首次扫描前选定 SSD 步长，一表示逐链全扫。
  uint32_t sampleEvery = 1;
  // 保存抽样前的链总数，用于计算实际抽中比例。
  size_t keyChains = 0;  // Number of SSD key chains when the scan started, used to scale up a sample.
  // 用首次建立范围时的微秒时间给整轮扫描排序。
  int64_t startedAtUs = 0;
  // 零表示尚未记录完成时刻，重复取结果时保留首次完成时间。
  int64_t completedAtUs = 0;
  // 空数组触发初始化，之后各分片沿用同一批范围。
  std::vector<Range> ranges{};

  // 所有已建立的范围都结束后才能向目录提交统计。
  bool complete() const {
    // 排除尚未初始化的空集合。
    return !ranges.empty() &&
           // 任一范围仍在分页或等待重试都要继续保留进度。
           std::all_of(ranges.begin(), ranges.end(), [](const auto &range) { return range.cursor.done; });
  }
};

}  // namespace hf3fs::blob_kv
