#pragma once

#include <functional>

#include "client/blob_kv/CandidateMaintenance.h"
#include "common/utils/Duration.h"

namespace hf3fs::blob_kv::maintenance {

// 一次整理或盘点的输入，维护服务可在多次调用之间传递游标和尾批来源。
struct CompactionOptions {
  // Where a pass finds the chunks it works on, and how far it goes with them. Every mode reads each chunk's Footer and
  // the current KeyRecords of its keys to tell which entries are still referenced.
  //
  // The HDD modes list every Blob of the table (cursors over ChunkStore::allVersionChains), so they also find chunks
  // that never got a Candidate, and only chunks at least minChunkAge old. They never delete a Blob themselves:
  // deletion stays with Candidate reclamation of full bitmaps. Only kCandidates and kHddReconcile run regularly; the
  // other two are one-off CLI repairs, kept for now and candidates for removal once every table counts by the stats
  // journal.
  // 扫描来源决定遍历哪组链，以及核对引用后能否迁移数据或补记退役位。
  enum class Source {
    // The service's Compaction loop and the CLI default: chunks registered as Candidates; the sparse ones (below
    // sourceUtilizationThreshold) have their live values relocated.
    // 默认从 SSD 候选记录定位旧块，对稀疏块重新装包。
    kCandidates,
    // CLI --scan_hdd: relocate like kCandidates, from every HDD Blob. Equivalent to kHddInventory followed by a
    // Candidate pass, one round sooner.
    // 从历史 HDD 链找源块，缺少候选时先登记再尝试迁移。
    kHddRelocate,
    // CLI --scan_hdd --inventory_only: register sparse and unreferenced chunks as Candidates, without reading values,
    // relocating keys or setting bitmap bits; Candidate checks then decide on reclamation. A subset of kHddReconcile.
    // 仅登记符合条件的候选和引用观测，不读取值或补位。
    kHddInventory,
    // Leak sweeps of journaled tables, and CLI --retire_unreferenced (one-off reconciliation of a table upgraded to the
    // journal, or after lost RemoveRefs): kHddInventory, and also retire, in the same observation CAS, the entries
    // whose key has no KeyRecord, a tombstone, or a KeyRecord pointing elsewhere. Retiring trusts age instead of a
    // fence: safe only for chunks older than every publication that could still land (minChunkAge); see the
    // maintenance README.
    // 对足龄 Blob 同时补记已无引用的条目，依赖年龄门槛排除迟到发布。
    kHddReconcile,
  };

  // timeoutUs covers the entire scan; each source read/output publication also obeys ClientConfig::max_timeout_us.
  // 页大小、并发数、整轮微秒预算和每链页数共同控制扫描步长。
  TableScanOptions scan;
  // 默认使用候选索引，避免每轮枚举全部物理数据。
  Source source = Source::kCandidates;
  // Candidate scans only: also retire, the same way, the unreferenced entries of every source whose Footer time (its
  // writer's batch clock) is at least this old, while relocating its live entries. Unset checks no source. For tables
  // whose sources wait for a full bitmap (reclaim=false): an entry nobody references and nothing will send a RemoveRef
  // for would keep the bitmap short. Safe from the same age as settling an unclosed Allocation.
  // 仅候选扫描可设置，按写入方页脚时间判龄，未设置则不据缺失引用补位。
  std::optional<Duration> retireUnreferencedAfter{};
  // Both live payload / payload capacity and live Footer bytes / Footer budget must be below this ratio (0, 1].
  // A Footer-limited pack is not sparse merely because its values are tiny.
  // This is a source-selection threshold, not a target fill ratio for output chunks.
  // 数据区和页脚占用率均严格低于该值才算稀疏，等于阈值也不入选。
  double sourceUtilizationThreshold = 0.5;
  // HDD scans only: minimum physical metadata age at call start; zero includes newly written chunks.
  // 物理扫描按调用起点与元数据时间之差筛选，零允许刚写成的块。
  Duration minChunkAge = 20_min;
  // Shared packing window target in bytes, including values, keys and serialized KeyRecords.
  // Workers publish full windows concurrently; not a process-memory cap. Must hold at least one physical chunk.
  // 按值、键及序列化键记录合计字节触发装包，整批加入后可能超过目标。
  uint64_t windowBytes = 64 * 1024 * 1024;
  // Maximum sources admitted for relocation across all workers in this call; 0 means unlimited.
  // 跨工作协程共享的迁移源块名额，零表示不限，盘点模式不接受限额。
  uint64_t maxSourceChunks = 0;
  // Wait after a complete zero-reference observation before reclamation; minimum 10 minutes.
  // 留给仍持有旧位置的读者的宽限期，至少十分钟。
  Duration reclaimGrace = kCandidateReclaimGrace;
  // Allow physical deletion on the Candidate path after reader grace and a fresh reference check.
  // 允许候选路径委托回收检查，关闭时仍可更新候选和迁移键。
  bool reclaim = false;
  // With reclaim: delete only sources whose bitmap is full, never on a zero observation. For tables counted by the
  // journal, whose chunks are deleted on evidence alone.
  // 开启后只按全满退役位图回收，仅观测到零引用仍不足以删除。
  bool reclaimFullyRetiredOnly = false;
  // Service only: populate `CompactionResult::reclaimHints` for in-process FastReclaim. CLI leaves this false so
  // whole-table scans never accumulate unconsumed hints.
  // 服务启用快速回收时收集内存提示，关闭时无需在结果中积累提示。
  bool collectReclaimHints = false;
  // Borrowed Candidate IDs returned by the previous step; re-read their current references and values.
  // Candidate scans only. Keep the input alive until this call completes.
  // 借用上一步未装完的候选标识直到本次调用结束，重新读取版本和值。
  std::span<const ChunkId> tailSources;

  // TEST ONLY: callbacks must outlive the pass and support concurrent invocation.
  // Observe publication-slot entry/exit, and suspend/fail after HDD write before KeyRecord CAS.
  std::function<void(bool)> TEST_publicationActive;
  std::function<CoTryTask<void>()> TEST_beforeKeyPublish;
  // Invoked while holding one source-read slot, before any source IO.
  std::function<CoTryTask<void>()> TEST_beforeSourceRead;

  // 三种物理扫描均按历史数据链排列游标。
  bool scansHdd() const { return source != Source::kCandidates; }
  // 两种仅盘点模式可写候选，但不会发布新数据块。
  bool inventoryOnly() const { return source == Source::kHddInventory || source == Source::kHddReconcile; }
  // 以表布局和实际链数核对扫描参数、游标数及模式间互斥条件。
  Result<Void> validate(const TableConfig &config, size_t cursorCount, size_t chainCount) const;
};

// 汇总本次调用的工作量和续扫信息，成功返回也可能包含逐项错误。
struct CompactionResult {
  // 按扫描页消费的记录数，单独重读上一步尾批不增加此值。
  uint64_t scanned = 0;
  // 已取得迁移名额的源块数，后续仍可能因无法减少块数而放弃。
  uint64_t selected = 0;
  // 已收到成功写回执的新 Blob 数，键发布失败也可能产生新块。
  uint64_t chunksWritten = 0;
  // 位置切换成功的键数，按每个键的条件写结果统计。
  uint64_t keysMoved = 0;
  // 已迁移值的净字节数，排除键名和记录开销。
  uint64_t bytesMoved = 0;
  // 候选观测或键发布遇到的条件写冲突次数。
  uint64_t conflicts = 0;
  // 包含没有可迁移条目的扫描项和不能节省块数而放弃的来源。
  uint64_t skipped = 0;
  // 本轮记录的错误数，分片还会计入工作协程或尾批失败。
  uint64_t errors = 0;
  // 经候选回收路径实际移除的数据块数。
  uint64_t blobsRemoved = 0;
  // 已删除的候选数，也包括数据块已丢失时清掉的残留记录。
  uint64_t candidatesRemoved = 0;
  // 成功写入的候选次数，包含登记、观测和直接退役。
  uint64_t candidatesUpdated = 0;
  // 核对当前引用后成功写入的新增退役位数。
  uint64_t entriesRetired = 0;  // Reconciliation and old sources: unreferenced entries whose bits were newly set.
  // 由键迁移成功直接在旧候选中新置位的条目数。
  uint64_t movedRetired = 0;    // Moved entries whose bits were newly set in their sources' Candidates.
  // 直接退役未落实而转交提示路径的迁移条目数，提示仍可能写失败。
  uint64_t movedFallback = 0;   // Moved entries left to RemoveRef hints: their source could not be updated directly.
  // 启用无引用补位时纳入核对的页脚条目数，在逐键解析前计入。
  uint64_t entriesChecked = 0;  // Reconciliation: Footer entries whose references were checked.
  // Blobs reclaimed and moved entries retired in sources; always empty in run()'s result: Client::compactTable adds it
  // to its statsDelta argument.
  // 工作者暂存的统计增量，归并后转入客户端的独立输出参数。
  TableStatsDelta statsDelta{};
  // 下次应重新读取的候选标识，避免跨片沿用旧值或旧版本。
  std::vector<ChunkId> tailSources;  // Only IDs cross steps, never old ETags or value buffers.
  // Candidates that became fullyRetired or zeroObserved during this pass (waiting out reader grace in ReclaimQueue).
  // 供维护循环入队的候选及宽限期起点，最终回收仍依据持久记录。
  std::vector<ReclaimCandidateHint> reclaimHints;

  // 逐级合并源读取、发布任务和链扫描的独立结果。
  CompactionResult &operator+=(const CompactionResult &other) {
    // 各工作者消费的扫描项相加，保留实际处理次数。
    scanned += other.scanned;
    // 已获得名额的来源与实际写出的块分别计数。
    selected += other.selected;
    // 合并物理写入量，后续键冲突不撤销这一计数。
    chunksWritten += other.chunksWritten;
    // 汇集各输出中独立成功的键发布。
    keysMoved += other.keysMoved;
    // 按成功发布的值长度汇总迁移量。
    bytesMoved += other.bytesMoved;
    // 冲突单列，便于巡检判断哪些记录未完成核对。
    conflicts += other.conflicts;
    // 累加各阶段主动跳过的来源。
    skipped += other.skipped;
    // 保留局部失败次数，不能仅凭外层返回成功判断全部完成。
    errors += other.errors;
    // 分开累计数据和索引删除，二者可能发生在不同轮次。
    blobsRemoved += other.blobsRemoved;
    // 包含仅清掉孤立候选的情况。
    candidatesRemoved += other.candidatesRemoved;
    // 多次写同一候选也分别计入。
    candidatesUpdated += other.candidatesUpdated;
    // 无引用补位与迁移产生的退役分别汇总。
    entriesRetired += other.entriesRetired;
    // 直接更新只统计原位图缺少的位。
    movedRetired += other.movedRetired;
    // 回退数量表示提示路径承担的工作量。
    movedFallback += other.movedFallback;
    // 按参与核对的页脚条目衡量巡检工作量。
    entriesChecked += other.entriesChecked;
    // 将子任务已经产生的统计变化传给上级，供最终单独提取。
    statsDelta += other.statsDelta;
    // 这里仅拼接尾批，最终按候选标识去重由整理轮次负责。
    tailSources.insert(tailSources.end(), other.tailSources.begin(), other.tailSources.end());
    // 将各任务的回收提示交给维护循环统一入队。
    reclaimHints.insert(reclaimHints.end(), other.reclaimHints.begin(), other.reclaimHints.end());
    // 返回当前汇总对象，支持继续合并其他任务。
    return *this;
  }
};

}  // namespace hf3fs::blob_kv::maintenance
