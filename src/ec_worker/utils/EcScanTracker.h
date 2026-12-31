#pragma once

#include "common/utils/UtcTime.h"

namespace hf3fs::ec_worker::server {
// Tracks, in memory, up to which timestamp the chunks of a chain have been scanned for EC
// conversion. The progress is not persisted: a restarted worker starts scanning the chain
// from the beginning again.
// EcWorkerOperatorImpl 按 CR 链各保留一份扫描进度，工作进程重启后从零重新扫描。
class EcScanTracker {
 public:
  // scanEcTaskSync 在 join 后按链内提交顺序传入连续成功任务的元数据时间戳，提交被拒或编码失败都会截断这一序列。
  void updateSuccessTime(const UtcTime &time) {
    // 同一微秒内可以有多个块，只有更晚的时间戳才推进扫描起点。
    if (time > successTime_) {
      // 末块编号只用于轮内翻页，下一轮从该时间戳起重新列举，同一时刻未成功的块仍在查询范围内。
      successTime_ = time;
    }
  }

  // 两种扫描都包含起始时间，流控统计的上界为 UtcTime::max()，编码扫描的上界为 now - convert_older_than，均不含上界。
  UtcTime getSuccessTime() const { return successTime_; }

 private:
  // 初值为 Unix 纪元起零微秒，执行器回调只写 JobInfo::success，由扫描协程更新这里的进度。
  UtcTime successTime_;
};
}  // namespace hf3fs::ec_worker::server
