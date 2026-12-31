#pragma once

#include "common/utils/UtcTime.h"

namespace hf3fs::ec_worker::server {
// Tracks, in memory, up to which timestamp the chunks of a chain have been scanned for EC
// conversion. The progress is not persisted: a restarted worker starts scanning the chain
// from the beginning again.
// EcWorkerOperatorImpl 按 CR 链各保留一份扫描进度，工作进程重启后从零重新扫描。
class EcScanTracker {
 public:
  // scanEcTaskSync 调用 join 后按链内任务顺序传入成功块的元数据时间戳，遇到首个未成功任务就停止推进。
  void updateSuccessTime(const UtcTime &time) {
    // 同一时间戳可能对应多个块，重复或更早的时间戳都不能让后续扫描起点回退。
    if (time > successTime_) {
      // 只保留跨轮使用的时间下界，轮内翻页还会用 nextTimestampRange 携带末块编号。
      successTime_ = time;
    }
  }

  // getStats 和编码扫描都从这个时间开始列举块，后者还会排除尚未达到转换年龄的块。
  UtcTime getSuccessTime() const { return successTime_; }

 private:
  // 默认值是 UTC 纪元起零微秒，执行器回调只写 JobInfo 的成功标志，此字段由扫描方更新。
  UtcTime successTime_;
};
}  // namespace hf3fs::ec_worker::server
