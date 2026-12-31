#pragma once

#include "common/utils/Coroutine.h"

namespace hf3fs::mgmtd {
// 检查器通过引用访问管理服务，无需在头文件展开状态定义。
struct MgmtdState;
// 新建或重载的链暂缓重算，检查器按登记时间解除保护，无需每个成员都已上报心跳。
class MgmtdNewBornChainsChecker {
 public:
  // 从后台运行器借用记录租约和链创建时间的服务状态。
  explicit MgmtdNewBornChainsChecker(MgmtdState &state);

  // 到期后移除保护登记并刷新现有成员的时间，只有后续重算发现变化才会推进链版本。
  CoTask<void> check();

 private:
  // 各轮从服务重新取得路由快照，避免长期持有上次租约的链表。
  MgmtdState &state_;
};
}  // namespace hf3fs::mgmtd
