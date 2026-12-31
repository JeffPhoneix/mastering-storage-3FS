#pragma once

#include "common/utils/Coroutine.h"

namespace hf3fs::mgmtd {
// 持久化任务通过管理服务取得租约、路由和事务上下文。
struct MgmtdState;
// 逐个筛选已完成初始化且位置或启停时间有变化的目标，整条写入后再回填确认值。
class MgmtdTargetInfoPersister {
 public:
  // 绑定与心跳和管理请求共享目标状态的服务实例。
  explicit MgmtdTargetInfoPersister(MgmtdState &state);

  // 每轮最多提交一批候选，提交后若任期或链版本变化，可跳过相应的内存确认。
  CoTask<void> run();

 private:
  // 服务负责持有路由和存储接口，运行器停止任务前该引用须保持有效。
  MgmtdState &state_;
};
}  // namespace hf3fs::mgmtd
