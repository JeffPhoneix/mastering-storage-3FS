#pragma once

#include "GcWorkerTypes.h"

namespace hf3fs::gc_worker::server {

/// Phase 3: fill access time/count statistics from the merged blob metadata.
/// tableAccum contains the counts, sizes and hotspot metadata staged in Phase 1;
/// BlobEntry::hotspotIndex associates a blob with its physical table's hotspot.
/// Each hotspot's blobCount must match its staged membership so its digest
/// buffers can be released as soon as all samples have been collected.
/// Distributions cover all scanned blobs, before any eviction, including scans
/// with eviction disabled.
/// ACCESS counts use the merged count of every scanned blob, so never-accessed
/// blobs contribute zero to both the per-table distribution and the exact
/// zero-share ratios (per table and per hotspot).
/// STATE reuse age uses only the merged primary timestamp; the general reuse
/// age distribution uses the effective primary/secondary access time.
// processChain 在检查淘汰开关前统计头副本清单，合并失败且关闭 abort_on_merge_failure 时沿用已取得的访问数据。
// 调用方须预建各映射表及热点槽位，统计时以整条链的扫描起点判断次时间戳是否有效。
void computeAccessStats(const BlobEntries &allBlobs,
                        UtcTime now,
                        Duration secondaryValidDuration,
                        robin_hood::unordered_map<std::string, gc_worker::GcTableStats> &tableAccum);

}  // namespace hf3fs::gc_worker::server
