#include "ServerLauncherConfig.h"

#include "common/app/ApplicationBase.h"
#include "common/app/Utils.h"

namespace hf3fs::core {
// 先确定启动参数的最终值，再决定当前构建能否加入启动流程。
void ServerLauncherConfig::init(const String &filePath, bool dump, const std::vector<config::KeyValue> &updates) {
  // 导出默认值后退出，否则在尚无节点标签时渲染文件并应用命令行覆盖，失败即终止。
  app_detail::initConfigFromFile(*this, filePath, dump, updates);

  // 检查正在运行的二进制所携带的版本信息。
  auto rv = flat::ReleaseVersion::fromVersionInfo();
  // 仅在启动配置禁用开发版且构建缺少发布标志时拒绝启动。
  if (!allow_dev_version() && !rv.getIsReleaseVersion()) {
    // 在初始化 IB 设备和连接管理服务之前终止。
    XLOGF(FATAL, "Dev version is not allowed: {}", rv);
  }
}
}  // namespace hf3fs::core
