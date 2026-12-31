#pragma once

#include "common/utils/Coroutine.h"

namespace hf3fs::mgmtd {
// 检查器通过引用访问管理服务，无需在头文件展开状态定义。
struct MgmtdState;
// 让新建或重新加载的链先收集心跳，等待期满再交给链更新任务。
class MgmtdNewBornChainsChecker {
 public:
  // 从后台运行器借用记录租约和链创建时间的服务状态。
  explicit MgmtdNewBornChainsChecker(MgmtdState &state);

  // 每轮只解除到期链的保护并刷新目标时间，链版本由更新任务推进。
  CoTask<void> check();

 private:
  // 各轮从服务重新取得路由快照，避免长期持有上次租约的链表。
  MgmtdState &state_;
};
}  // namespace hf3fs::mgmtd
