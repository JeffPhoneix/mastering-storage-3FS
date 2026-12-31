#pragma once

#include <folly/synchronization/Baton.h>

#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"

namespace hf3fs::mgmtd {
// 租约槽与业务快照由服务状态分别持有。
struct MgmtdState;
// 串行争取或续展管理租约，接任时负责恢复主节点数据。
class MgmtdLeaseExtender {
 public:
  // 借用操作入口持有的状态，供每轮事务与本地发布使用。
  explicit MgmtdLeaseExtender(MgmtdState &state);

  // 执行一次租约决策及必要的接任装载，首轮操作返回错误也会通知启动线程。
  CoTask<void> extend();

  /// Blocks until the first extend round completes (regardless of outcome) or
  /// the timeout expires; returns whether it completed.
  // 按微秒限时阻塞，返回真只表示已收到完成信号，超时不会取消续租。
  bool waitFirstRound(Duration timeout) { return firstRoundBaton_.try_wait_for(timeout.asUs()); }

 private:
  // 经此引用访问租约存储、独立租约槽和受写锁保护的路由数据。
  MgmtdState &state_;
  // 首轮操作返回后、extend 退出前置位，后续周期不重置。
  folly::Baton<> firstRoundBaton_;
};
}  // namespace hf3fs::mgmtd
