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
// 链处理器在淘汰前用已合并的清单同步补齐各表统计，即使禁用删除也会执行。
void computeAccessStats(const BlobEntries &allBlobs,
                        // 整条链使用扫描开始时刻，分页和合并耗时不会改变次时间戳的判定基准。
                        UtcTime now,
                        // 次时间戳非零且有效期覆盖扫描时刻时才与主时间戳取较新值。
                        Duration secondaryValidDuration,
                        // 调用方须预建映射表和热点槽位，返回后再把表统计收集到链状态中。
                        robin_hood::unordered_map<std::string, gc_worker::GcTableStats> &tableAccum);

}  // namespace hf3fs::gc_worker::server
