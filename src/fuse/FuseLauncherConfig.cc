#include "FuseLauncherConfig.h"

#include "common/app/ApplicationBase.h"
#include "common/app/Utils.h"

namespace hf3fs::fuse {
// 在启动 IB 设备和创建临时管理客户端之前加载本地启动参数。
void FuseLauncherConfig::init(const String &filePath, bool dump, const std::vector<config::KeyValue> &updates) {
  // 正常启动即使路径为空也会调用 loadFile，按本机信息渲染并加载后再应用命令行覆盖，各步报错即终止。
  app_detail::initConfigFromFile(*this, filePath, dump, updates);
}
}  // namespace hf3fs::fuse
