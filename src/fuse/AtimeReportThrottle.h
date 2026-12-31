#pragma once

#include <atomic>
#include <cstdint>
#include <optional>

#include "common/utils/UtcTime.h"

namespace hf3fs::fuse {

// Per-inode read time and admission to the best-effort atime collector. These
// atomics do not publish other inode data, so relaxed ordering suffices.
// 同一挂载的普通读和环形队列读共用每个 inode 的采样时钟与上报时钟。
class AtimeReportThrottle {
 public:
  // The sampled read time doubles as the throttle: hot reads only load it.
  // One CAS winner records the sample and proceeds to report admission. A loser
  // need not retry; concurrent or out-of-order batches may skip a sample.
  // 调用方只为正字节读采样，采样间隔取 relatime 阈值与十分钟中的较小值。
  bool recordRead(UtcTime accessedAt, Duration interval) {
    // 把本批访问时间换成微秒，使比较和写入使用相同精度。
    const auto candidate = accessedAt.toMicroseconds();
    // 先读单个原子时间戳筛掉密集访问，无需借它同步其他 inode 字段。
    auto last = lastReadUs_.load(std::memory_order_relaxed);
    // 忽略相同或倒退的时间，已有样本时还须达到间隔，零初值免去首次等待。
    if (candidate <= last || (last != 0 && accessedAt - UtcTime::fromMicroseconds(last) < interval)) {
      // 本次读不再检查 inode 时间或尝试进入收集器。
      return false;
    }
    // 仅当旧样本未变时写入，竞争失败就放弃这次采样，避免追赶并发读。
    return lastReadUs_.compare_exchange_strong(last, candidate, std::memory_order_relaxed);
  }

  // 同步或关闭可写句柄时可捎带最近的读样本，读取样本不会清零，收集器关闭时也可用。
  std::optional<UtcTime> latestRead() const {
    // 只取一次快照，避免判断有效后又读到显式改时清零的值。
    const auto last = lastReadUs_.load(std::memory_order_relaxed);
    // 零表示没有待捎带的样本，不能把它作为纪元时间传给元数据服务。
    return last ? std::optional(UtcTime::fromMicroseconds(last)) : std::nullopt;
  }

  // Discard the saved sample before explicit setattr/utimes.
  // handleSetattr 在设置 atime 前清掉读样本，保留上报窗口，即使 utimes 失败也不恢复旧样本。
  void resetRead() { lastReadUs_.store(0, std::memory_order_relaxed); }

  // 上报凭据同时记录本次预留与回退目标，供收集器拒收时有条件地撤销。
  struct ReportClaim {
    // 本次占用上报窗口的访问时间，单位为微秒。
    int64_t timeUs;
    // 预留前的上报时间，零表示此前没有预留记录。
    int64_t previousUs;
  };

  // Reserve before calling the collector so delayed readers cannot bypass the
  // relatime window. Keep the old value so a rejected attempt can be cancelled.
  // 启用收集器且读样本距 atime、mtime、ctime 中的最新值已满阈值时，再用完整阈值检查上报间隔。
  std::optional<ReportClaim> tryReport(UtcTime accessedAt, Duration threshold) {
    // 沿用读发生时的微秒值，避免延迟执行的批次按当前时间抢占窗口。
    const auto candidate = accessedAt.toMicroseconds();
    // 上报进度独立于采样进度，采到新值时上一次上报仍可能有效。
    auto last = lastReportUs_.load(std::memory_order_relaxed);
    // 首次只接受正时间，此后必须比上次更新且至少相隔一个阈值。
    if (candidate <= last || (last != 0 && accessedAt - UtcTime::fromMicroseconds(last) < threshold)) {
      // 窗口尚未开放，已记录的读时间仍可由同步路径使用。
      return std::nullopt;
    }
    // 在调用收集器前原子预留，防止两个读者都按同一个旧时间通过检查。
    if (!lastReportUs_.compare_exchange_strong(last, candidate, std::memory_order_relaxed)) {
      // 竞争者改变了窗口，本次没有取得可撤销的凭据。
      return std::nullopt;
    }
    // 把成功替换的旧值交给调用方，只有拒收才需要尝试恢复。
    return ReportClaim{candidate, last};
  }

  // Undo only this reservation, preserving any newer report and the read sample.
  // The next sampled read can retry without sending every IO to a full collector.
  // 仅在 reportAtime 拒收时尝试回退，命中去重或入队后批量上报失败都不会触发回退。
  void cancelReport(ReportClaim claim) {
    // 当前值仍等于凭据时间才回退，读样本不变，后续读仍须通过采样间隔检查。
    lastReportUs_.compare_exchange_strong(claim.timeUs, claim.previousUs, std::memory_order_relaxed);
  }

 private:
  // 最近一次成功采样的 UTC 微秒数，初始及显式重置后为零。
  std::atomic<int64_t> lastReadUs_{0};
  // 最近预留或已获收集器接收的 UTC 微秒数，零为初值，不代表服务端已持久化。
  std::atomic<int64_t> lastReportUs_{0};
};

}  // namespace hf3fs::fuse
