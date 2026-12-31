#pragma once

#include "common/utils/UtcTime.h"
#include "fbs/mgmtd/TargetInfo.h"

namespace hf3fs::mgmtd {
// 给进程内业务对象附加单调时间，供超时检查计算经过的时长。
template <typename T>
class WithTimestamp {
 public:
  // 会话表按键创建空记录时就开始计时，随后填入协议字段。
  WithTimestamp()
      : base_(),
        ts_(SteadyClock::now()) {}

  // 接管已有记录时以本次构造时间为起点。
  explicit WithTimestamp(T info)
      : base_(std::move(info)),
        ts_(SteadyClock::now()) {}

  // 调用方已有采样时刻时沿用该值，避免把构造延迟算作续期。
  WithTimestamp(T info, SteadyTime ts)
      : base_(std::move(info)),
        ts_(ts) {}

  // 写方可原地修改业务字段，修改本身不会刷新超时起点。
  T &base() { return base_; }
  // 查询方只读协议内容，无须把本机计时值带入响应。
  const T &base() const { return base_; }

  // 清理任务在读锁下初筛、写锁下复查，两次都要求此时刻加超时时长严格早于本轮采样时间。
  SteadyTime ts() const { return ts_; }
  // 已有会话成功续期后从当前时刻重新计算存活时间。
  void updateTs() { ts_ = SteadyClock::now(); }
  // 直接采用传入的单调时刻，不检查它是否晚于旧值。
  void updateTs(SteadyTime ts) { ts_ = ts; }

 private:
  // 包装器拥有业务对象，返回的引用依赖该对象存活。
  T base_;
  // 此时间只用于本机计时，与协议中可跨节点传递的 UTC 时间分开。
  SteadyTime ts_;
};
}  // namespace hf3fs::mgmtd
