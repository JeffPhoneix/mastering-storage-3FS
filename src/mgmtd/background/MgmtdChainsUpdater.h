#pragma once

#include "common/utils/Coroutine.h"
#include "common/utils/UtcTime.h"

namespace hf3fs::mgmtd {
// 后台任务只借用服务状态，具体的路由和事务接口在实现中使用。
struct MgmtdState;
// 由后台运行器周期调用，按目标变化重算复制链并发布路由。
class MgmtdChainsUpdater {
 public:
  // 绑定运行器所在的管理服务，后续各轮共享同一份状态。
  explicit MgmtdChainsUpdater(MgmtdState &state);

  // 调用方保管扫描时间，只有本轮成功才把它推进到本轮扫描起点。
  CoTask<void> update(SteadyTime &lastUpdateTs);

 private:
  // 初始按未开启偏好排序处理，开启后的首轮要复查没有新心跳的链。
  bool lastAdjustTargetOrderFlag = false;
  // 借用服务的写锁、热数据和路由快照，生命周期覆盖后台协程。
  MgmtdState &state_;
};
}  // namespace hf3fs::mgmtd
