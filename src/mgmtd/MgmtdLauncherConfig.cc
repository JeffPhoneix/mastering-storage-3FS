#include "MgmtdLauncherConfig.h"

#include "common/app/ApplicationBase.h"
#include "common/app/Utils.h"

namespace hf3fs::mgmtd {
// ServerLauncher 在应用配置初始化后加载启动配置，版本检查通过才会初始化 IB 设备。
void MgmtdLauncherConfig::init(const String &filePath, bool dump, const std::vector<config::KeyValue> &updates) {
  // dump 时打印默认值并退出，否则在尚无节点标签时渲染文件，再应用命令行覆盖，任一步失败都终止启动。
  app_detail::initConfigFromFile(*this, filePath, dump, updates);

  // 从构建信息生成版本，发布标记取自 VersionInfo 的发布分支判定。
  auto rv = flat::ReleaseVersion::fromVersionInfo();
  // 只有最终配置禁用开发版且当前构建缺少发布标记时才拒绝启动。
  if (!allow_dev_version() && !rv.getIsReleaseVersion()) {
    XLOGF(FATAL, "Dev version is not allowed: {}", rv);
  }
}
}  // namespace hf3fs::mgmtd
