#include "MgmtdLauncherConfig.h"

#include "common/app/ApplicationBase.h"
#include "common/app/Utils.h"

namespace hf3fs::mgmtd {
// 启动器在应用身份配置就绪后调用这里，用最终的启动参数决定当前构建能否运行。
void MgmtdLauncherConfig::init(const String &filePath, bool dump, const std::vector<config::KeyValue> &updates) {
  // dump 为真时打印默认值并退出，否则读取并渲染 filePath 后再应用 updates，任一步失败都终止启动。
  app_detail::initConfigFromFile(*this, filePath, dump, updates);

  // 从构建信息生成版本，发布标记取自 VersionInfo 的发布分支判定。
  auto rv = flat::ReleaseVersion::fromVersionInfo();
  // 只有最终配置禁用开发版且当前构建缺少发布标记时才拒绝启动。
  if (!allow_dev_version() && !rv.getIsReleaseVersion()) {
    // 版本不符合要求时直接终止进程，后续不会创建 KV 引擎。
    XLOGF(FATAL, "Dev version is not allowed: {}", rv);
  }
}
}  // namespace hf3fs::mgmtd
