#pragma once

#include "common/utils/Coroutine.h"
#include "common/utils/UtcTime.h"

namespace hf3fs::mgmtd {
// 加载器只保留管理服务引用，按轮读取当前租约下的数据。
struct MgmtdState;
// 接管时先按链成员建立目标表，加载器再从独立的目标记录补入位置和禁用状态。
class MgmtdTargetInfoLoader {
 public:
  // 绑定后台运行器使用的服务实例，跨轮保留完整扫描的进度标记。
  explicit MgmtdTargetInfoLoader(MgmtdState &state);

  // 已合并的页可先参与写回，扫描中断后下次仍从目标号零开始。
  CoTask<void> run();

 private:
  // 保存最近一次完整扫描对应的 MgmtdData::reset 单调时刻，普通续租不会触发重扫。
  SteadyTime loadedLeaseStart;
  // 借用服务持有的存储接口及路由，分页读取之间不保留写锁。
  MgmtdState &state_;
};
}  // namespace hf3fs::mgmtd
