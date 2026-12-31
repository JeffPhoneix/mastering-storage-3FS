#pragma once

#include <folly/container/F14Map.h>
#include <optional>
#include <span>
#include <vector>

#include "client/blob_kv/Compaction.h"
#include "client/blob_kv/TableCatalog.h"
#include "client/blob_kv/TableScan.h"
#include "client/blob_kv/maintenance/ServiceConfig.h"
#include "client/blob_kv/maintenance/ServiceSchedule.h"

namespace hf3fs::blob_kv::maintenance {

// A leak sweep goes through a table's HDD chains (sorted by ID) in order, through a window of the first unfinished
// ones. Its progress record keeps a watermark (every chain below it is done) and the window's positions, so neither
// the record nor the process state grows with the chain count. A chain is matched by ID; one that a chain table
// version adds below the watermark waits for the next sweep.

// Cursors for one step: chains below the watermark are done, the window resumes from the record, and the chains
// after the window are held back (never ready) for this step.
// 按本次路由中升序去重的链列表展开进度，返回与扫描器下标一一对应的游标。
inline std::vector<ChainScanCursor> leakSweepCursors(const LeakSweepProgress &sweep,
                                                     std::span<const flat::ChainId> chains,
                                                     size_t window) {
  // 索引只借用本次传入的进度，恢复位置时不依赖旧链表中的下标。
  folly::F14FastMap<uint32_t, const LeakSweepChainCursor *> saved;
  // 用链 ID 关联上次窗口，已从路由消失的链不会再被访问。
  for (const auto &cursor : sweep.cursors) saved.emplace(cursor.chainId, &cursor);
  // 每条链先取默认状态，即尚未完成、无续扫上界且无需退避。
  std::vector<ChainScanCursor> cursors(chains.size());
  // 从最小链号向后分配窗口名额，水位以下的链不占名额。
  for (size_t i = 0, open = 0; i < chains.size(); ++i) {
    // 转为进度记录使用的整数链号，供水位比较和索引查询共用。
    const auto id = chains[i].toUnderType();
    // 原地填写本链状态，扫描器稍后也按这个下标推进。
    auto &cursor = cursors[i];
    // 水位严格排除边界本身，新加入但低于水位的链要等下一轮。
    if (id < sweep.doneBelow) {
      // 让选链逻辑跳过已扫完的前缀，完成检查也会计入这些链。
      cursor.done = true;
    // 从水位起每条链都占一个位置，包括窗口内已经提前完成的链。
    } else if (open++ >= window) {
      // 用最远重试时间阻止本步选中窗口外的链，同时保留未完成状态。
      cursor.retryAfter = SteadyClock::time_point::max();
    // 只有窗口内有存档的链才恢复位置，首次进入窗口的链从头扫描。
    } else if (const auto it = saved.find(id); it != saved.end()) {
      // 取出与当前链号匹配的旧进度，避免路由变化后串用别链的边界。
      const auto &stored = *it->second;
      // 恢复非连续的完成标记，前面的慢链不必拖着后面的链重复扫描。
      cursor.done = stored.done;
      // 非空字节串表示下一页的上界，空串保留默认的全范围起点。
      if (!stored.end.empty()) cursor.end = ChunkId(stored.end);
    }
  }
  // 返回完整游标数组，让选链和整轮完成判断使用同一份状态。
  return cursors;
}

// After a step that started at `stepStartedAt`: a window chain whose listing failed during the step (its backoff was
// set since, whether or not it has passed) is skipped for this sweep, since the sweep needs no strict order and the
// next one lists it again. A chain that fails every step, such as one with a corrupt saved position, so cannot hold
// the sweep. Saves the new watermark and window into `sweep`. Returns the skipped chains; the sweep is complete when
// every cursor is done.
// 将一步后的游标压缩回表进度，同时把本轮放弃的链交给调用方单独上报。
inline std::vector<flat::ChainId> saveLeakSweepCursors(LeakSweepProgress &sweep,
                                                       std::span<const flat::ChainId> chains,
                                                       std::span<ChainScanCursor> cursors,
                                                       size_t window,
                                                       SteadyClock::time_point stepStartedAt) {
  // 只收集本步因列举失败而跳过的链，正常扫完的链不在其中。
  std::vector<flat::ChainId> skipped;
  // 按原链序检查每个游标，后续推进水位时也沿用这个顺序。
  for (size_t i = 0; i < cursors.size(); ++i) {
    // 直接修改扫描器传回的游标，使后面的完成判断看到跳过结果。
    auto &cursor = cursors[i];
    // 排除窗口外的哨兵，再与步开始时间比较，避免漏掉步内已过期的退避。
    const bool failed = cursor.retryAfter != SteadyClock::time_point::max() && cursor.retryAfter > stepStartedAt;
    // 已完成或未设置本步退避的链都保持扫描结果。
    if (cursor.done || !failed) continue;
    // 本轮把失败链视作完成，避免同一个坏位置一直挡住后续链。
    cursor.done = true;
    // 记录实际链号，便于从告警定位本轮未覆盖的链。
    skipped.push_back(chains[i]);
  }
  // 从头寻找连续完成的前缀，不能越过仍有下一页的链。
  size_t first = 0;
  // 正常完成和本轮跳过的链都可以让水位前移。
  while (first < cursors.size() && cursors[first].done) ++first;
  // 用首条未完成链的 ID 作排他水位，全部结束时归零。
  sweep.doneBelow = first < chains.size() ? chains[first].toUnderType() : 0;
  // 旧窗口可能包含已越过的链，按新边界重建持久化列表。
  sweep.cursors.clear();
  // 最多保存从新水位开始的一个窗口，限制单条 Catalog 记录的大小。
  for (size_t i = first; i < cursors.size() && i < first + window; ++i) {
    // 读取本步推进后的上界和完成位，退避时刻只在进程内有意义。
    const auto &cursor = cursors[i];
    // 无进度的未完成链可由默认游标还原，无需占用记录空间。
    if (!cursor.done && !cursor.end) continue;
    // 保存链号、可选上界的原始字节和完成位，允许后面的链先扫完。
    sweep.cursors.push_back({.chainId = chains[i].toUnderType(),
                             .end = cursor.end ? cursor.end->data() : std::string{},
                             .done = cursor.done});
  }
  // 返回跳过清单，调用方另用全部游标判断本轮是否结束。
  return skipped;
}

// Whether a table's leak sweep runs now: its progress record is unread or absent (`record` null), a sweep is under way,
// or the wait since the last sweep has passed. The stored wait is clamped to the current bounds, so a hot update of
// leak_sweep.min_interval / leak_sweep.max_interval applies to it at once.
// 根据当前配置和上轮完成时间判断是否应读取或继续这张表的排查进度。
inline bool shouldSweepLeaks(const LeakSweepLoopConfig &sweep, const TableLeakSweepRecord *record, UtcTime now) {
  // 未加载或没有可用记录时先放行，由执行步骤读取或初始化进度。
  if (!record) return true;
  // Same order as nextLeakSweepInterval: a lower bound above the upper one wins.
  // 将存储的微秒间隔限制在当前上下界内，配置反转时以最小间隔为准。
  const int64_t wait = std::max(int64_t(sweep.min_interval().asUs().count()),
                                std::min(int64_t(sweep.max_interval().asUs().count()), record->intervalUs));
  // 非零开始时间表示中途续扫，只有轮次之间才按 UTC 完成时间等待。
  return record->current.startedAtUs || now.toMicroseconds() - record->lastCompletedAtUs >= wait;
}

// The record a step continues: the stored one (nullopt: the table's first sweep, which adapts leak_sweep.interval),
// with a sweep started at `now` unless one is under way.
// 在进度副本上开启或续接一轮，保存成功后才替换维护器缓存。
inline TableLeakSweepRecord startSweep(const std::optional<TableLeakSweepRecord> &stored,
                                       const LeakSweepLoopConfig &config,
                                       UtcTime now) {
  // 没有可用记录时用配置间隔作首次调整的基数，已有记录保留历史间隔。
  auto record = stored.value_or(TableLeakSweepRecord{.intervalUs = config.interval().asUs().count()});
  // 开始时间为零才清空本轮计数并记下起点，续扫保留原水位和累计值。
  if (!record.current.startedAtUs) record.current = {.startedAtUs = now.toMicroseconds()};
  // 返回可独立修改的工作副本，单步失败可从旧记录重做。
  return record;
}

// Adds what a step's inventory pass checked, retired and failed to check to the sweep. A chunk whose Candidate changed
// under the pass (a conflict) kept none of its retirements: like an error, it keeps the next sweep from waiting longer.
// 汇总本步对账结果，为整轮结束时计算排查频率提供依据。
inline void absorbStep(LeakSweepProgress &sweep, const CompactionResult &result) {
  // 以核查过的条目数作为退役比例的分母，不能用扫描到的块数代替。
  sweep.entries += result.entriesChecked;
  // 只累计成功写入 Candidate 的新增退役位，重复核查不会重复计数。
  sweep.retired += result.entriesRetired;
  // 版本冲突也意味着本次退役未写入，不能据此延长下轮等待。
  sweep.errors += result.errors + result.conflicts;
}

// Ends the sweep at `now`: keeps its result, and returns the wait before the next one (nextLeakSweepInterval), which
// the record keeps too.
// 将本轮结果转为下一轮的等待依据，调用方随后把整条记录写回目录。
inline Duration finishSweep(TableLeakSweepRecord &record, const LeakSweepLoopConfig &config, UtcTime now) {
  // 在清空当前进度前读取跨步骤累积的核查、退役和失败数量。
  const auto &sweep = record.current;
  // 退役比例超阈值先减半，否则有错或无样本时维持间隔，其余情况翻倍后再限幅。
  const auto interval = nextLeakSweepInterval(config,
                                              Duration(std::chrono::microseconds(record.intervalUs)),
                                              sweep.entries,
                                              sweep.retired,
                                              sweep.errors);
  // 以微秒保存下一轮等待值，后续调度仍会按最新配置限幅。
  record.intervalUs = interval.asUs().count();
  // 用本轮结束的 UTC 时间作为跨进程计算等待的起点。
  record.lastCompletedAtUs = now.toMicroseconds();
  // 留下最近一轮的核查总量，清空游标后仍可查看样本规模。
  record.lastEntries = sweep.entries;
  // 同时保留实际新增的退役数，供追溯此次间隔调整。
  record.lastRetired = sweep.retired;
  // 清零开始时间、统计量和窗口，下轮从当时最小的链号重新扫描。
  record.current = {};
  // 将同一个间隔交给完成指标和日志，尚需调用方保存记录。
  return interval;
}

}  // namespace hf3fs::blob_kv::maintenance
