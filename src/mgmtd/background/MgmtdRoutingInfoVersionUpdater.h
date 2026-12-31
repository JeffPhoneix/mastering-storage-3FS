#pragma once

#include "common/utils/Coroutine.h"

namespace hf3fs::mgmtd {
// 待升版标记及当前版本保存在共享路由快照中。
struct MgmtdState;
// 由主节点周期性合并尚未升版的路由变化。
class MgmtdRoutingInfoVersionUpdater {
 public:
  // 借用服务状态以便同时访问持久化存储和本地路由。
  explicit MgmtdRoutingInfoVersionUpdater(MgmtdState &state);

  // 有待升版标记才写版本键，提交成功后才推进内存版本并清除标记。
  CoTask<void> update();

 private:
  // 与心跳检查、链更新等路由写入方共用写锁和快照。
  MgmtdState &state_;
};
}  // namespace hf3fs::mgmtd
