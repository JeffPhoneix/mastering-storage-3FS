#pragma once

#include "common/utils/Coroutine.h"
#include "common/utils/UtcTime.h"

namespace hf3fs::mgmtd {
// 加载器只保留管理服务引用，按轮读取当前租约下的数据。
struct MgmtdState;
// 主节点按租约从键值库恢复目标位置及禁用状态，供后续增量持久化比较。
class MgmtdTargetInfoLoader {
 public:
  // 绑定后台运行器使用的服务实例，跨轮保留完整扫描的进度标记。
  explicit MgmtdTargetInfoLoader(MgmtdState &state);

  // 周期检查是否换届，未完整加载的租约下次从首个目标重新扫描。
  CoTask<void> run();

 private:
  // 保存上次完整扫描对应的本地租约起点，默认时间点表示尚未完成加载。
  SteadyTime loadedLeaseStart;
  // 借用服务持有的存储接口及路由，分页读取之间不保留写锁。
  MgmtdState &state_;
};
}  // namespace hf3fs::mgmtd
