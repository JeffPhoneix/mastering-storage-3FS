#pragma once

#include <algorithm>
#include <cstdint>
#include <functional>
#include <optional>
#include <span>
#include <vector>

#include "common/utils/Duration.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "fbs/storage/Common.h"

namespace hf3fs::blob_kv {

// 限制每次列举的条目数，供统计、清理和候选扫描共用。
inline constexpr uint32_t kMaxTableScanPageSize = 4096;

// Both stores list [begin, end) in descending order.
// 两种存储返回的页都须通过校验，调用方才能用末键续扫。
inline Result<Void> validateScanPage(std::span<const storage::ChunkMeta> entries,
                                     bool more,
                                     const storage::ChunkId &begin,
                                     const storage::ChunkId &end) {
  // 声称还有数据却不给末键会使续扫停滞，按损坏页拒收。
  if (more && entries.empty()) return makeError(StatusCode::kDataCorruption, "Empty unfinished scan page");
  // 首项须小于请求上界，防止再次读到上页末项。
  const storage::ChunkId *previous = &end;
  // 按返回顺序收紧上界，不能先排序掩盖乱序。
  for (const auto &entry : entries) {
    // 下界可取，重复、逆序跳回或越过下界都会破坏分页约定。
    if (entry.chunkId < begin || entry.chunkId >= *previous) {
      // 返回页级错误，阻止调用方据此推进游标。
      return makeError(StatusCode::kDataCorruption, "Invalid scan page order/range");
    }
    // 借用刚检查过的键，下一项须严格更小。
    previous = &entry.chunkId;
  }
  // 空末页也可通过，调用方据此结束范围。
  return Void{};
}

// 同一组参数控制完整扫描或一次保留进度的分片调用。
struct TableScanOptions {
  // 每个范围每页默认最多列出 256 条。
  uint32_t pageSize = 256;
  // 并发窗口按任务计，同一 SSD 链的不同前缀可分属不同任务。
  uint32_t chainConcurrency = 8;
  // 本次调用的总预算以微秒计，统计扫描还会限制每页的等待时间。
  uint64_t timeoutUs = (1_h).asUs().count();
  // 非零时每个入选范围最多推进指定页数，余下工作留给下次调用。
  uint32_t pagesPerChain = 0;  // 0 scans to the end; slices require caller-owned progress.

  // 派发前检查分页参数与执行窗口。
  Result<Void> validate() const {
    // 页大小必须在一到上限之间，并发数和超时都必须为正。
    if (!pageSize || pageSize > kMaxTableScanPageSize || !chainConcurrency || !timeoutUs) {
      // 参数错误直接返回，避免以无效窗口启动任务。
      return makeError(StatusCode::kInvalidArg, "Invalid table scan page size, concurrency or timeout");
    }
    return Void{};
  }

  // 候选维护和压实按链序号恢复进度，提供游标时必须覆盖整组链。
  Result<Void> validateCursors(size_t cursorCount, size_t chainCount) const {
    // 全扫可省略游标，分片若无游标则无法保存断点。
    if ((pagesPerChain && !cursorCount) || (cursorCount && cursorCount != chainCount)) {
      // 数量不匹配时拒绝续扫，防止部分链缺少对应位置。
      return makeError(StatusCode::kInvalidArg, "Scan slices require one cursor per chain");
    }
    return Void{};
  }
};

// In-memory progress for one scan range. Not valid across runtime restarts.
// 每个范围独立保留成功页边界与失败后的调度时间。
struct ChainScanCursor {
  // 未设置时从范围顶端开始，否则只取严格小于此键的记录。
  std::optional<storage::ChunkId> end;
  // 置位后本轮不再调度，除正常扫完外，漏块巡检也会将本步失败的链标为跳过。
  bool done = false;
  // 用单调时钟记录最早重试时刻，默认值使新范围立即可选。
  SteadyClock::time_point retryAfter{};

  // 退避到期只恢复未完成范围的调度资格。
  bool ready() const { return !done && SteadyClock::now() >= retryAfter; }
  // 只把最早重试时刻推后十秒，保留调用方已写入的边界。
  void retryLater() { retryAfter = SteadyClock::now() + std::chrono::seconds(10); }

  // 只核对续扫上界是否落在指定区间，游标与链号的对应关系由调用方维护。
  Result<Void> validateRange(const storage::ChunkId &begin, const storage::ChunkId &rangeEnd) const {
    // 上界等于起点会排除全部记录，等于原始终点则可从头扫描。
    if (end && (*end <= begin || *end > rangeEnd)) {
      // 拒绝越界断点，避免把错误范围误判成已扫完。
      return makeError(StatusCode::kInvalidArg, "Scan cursor outside table range");
    }
    return Void{};
  }
};

// 全部游标都标为完成就结束本轮，空集合也返回真。
inline bool scanComplete(std::span<const ChainScanCursor> cursors) {
  // 正在退避的范围仍未完成，不能据此开始下一轮。
  return std::all_of(cursors.begin(), cursors.end(), [](const auto &cursor) { return cursor.done; });
}

// 通过成员指针或恒等映射提取游标，兼容带统计值的范围和纯游标数组。
template <typename Ranges, typename Cursor>
inline std::vector<size_t> selectScanChains(const Ranges &ranges, const TableScanOptions &options, Cursor cursor) {
  // 只保存原下标，任务据此写回各自的进度。
  std::vector<size_t> active;
  // 按调用方保存的范围次序筛选可运行任务。
  for (size_t i = 0; i < ranges.size(); ++i) {
    // 已完成或尚未到重试时刻的范围都不占名额。
    if (std::invoke(cursor, ranges[i]).ready()) active.push_back(i);
  }
  // Even an expired retry must not repeatedly displace untouched ranges.
  // 按重试时间稳定排序，相同时间保留原顺序。
  std::stable_sort(active.begin(), active.end(), [&](size_t a, size_t b) {
    // 退避到期后仍保留原时间，让默认时间的范围先占用有限的分片名额。
    return std::invoke(cursor, ranges[a]).retryAfter < std::invoke(cursor, ranges[b]).retryAfter;
  });
  // 分片只取一个窗口，全扫保留所有可运行任务，由执行端限制并发。
  if (options.pagesPerChain && active.size() > options.chainConcurrency) active.resize(options.chainConcurrency);
  // 未选中的范围保留原状态，等待后续调度。
  return active;
}

}  // namespace hf3fs::blob_kv
