#pragma once

#include "common/utils/Coroutine.h"

namespace hf3fs::mgmtd {
// 持久化任务通过管理服务取得租约、路由和事务上下文。
struct MgmtdState;
// 定期筛选位置或禁用时间有变化的目标，提交后再回填持久化进度。
class MgmtdTargetInfoPersister {
 public:
  // 绑定与心跳和管理请求共享目标状态的服务实例。
  explicit MgmtdTargetInfoPersister(MgmtdState &state);

  // 每轮最多处理一个候选批次，尚未确认的变化留给后续轮次重新筛选。
  CoTask<void> run();

 private:
  // 服务负责持有路由和存储接口，运行器停止任务前该引用须保持有效。
  MgmtdState &state_;
};
}  // namespace hf3fs::mgmtd
