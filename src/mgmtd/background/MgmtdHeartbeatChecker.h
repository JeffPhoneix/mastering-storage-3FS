#pragma once

#include "common/utils/Coroutine.h"

namespace hf3fs::mgmtd {
// 节点和目标的路由状态与心跳时间分别保存在快照和热数据中。
struct MgmtdState;
// 主节点按最近活动时间检测节点失联与目标离线。
class MgmtdHeartbeatChecker {
 public:
  // 复用心跳接收端维护的状态，无需单独保存上轮扫描结果。
  explicit MgmtdHeartbeatChecker(MgmtdState &state);

  // 发布节点失联和目标本地离线状态，链的公开状态与路由版本由后续写入更新。
  CoTask<void> check();

 private:
  // 通过此引用取得写锁、当前路由和独立更新的时间戳。
  MgmtdState &state_;
};
}  // namespace hf3fs::mgmtd
