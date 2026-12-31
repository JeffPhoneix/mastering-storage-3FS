#include "FuseLauncherConfig.h"

#include "common/app/ApplicationBase.h"
#include "common/app/Utils.h"

namespace hf3fs::fuse {
// 在管理服务可用前完成本地启动参数解析。
void FuseLauncherConfig::init(const String &filePath, bool dump, const std::vector<config::KeyValue> &updates) {
  // 常规启动先在没有 AppInfo 的情况下渲染文件，再加载并覆盖配置，任一步失败都会终止启动。
  app_detail::initConfigFromFile(*this, filePath, dump, updates);
}
}  // namespace hf3fs::fuse
