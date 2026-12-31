#include "FuseAppConfig.h"

#include "common/app/ApplicationBase.h"

namespace hf3fs::fuse {
// 启动器先初始化应用配置，再读取连接管理服务所需的启动配置。
void FuseAppConfig::init(const String &filePath, bool dump, const std::vector<config::KeyValue> &updates) {
  // 导出时打印默认值后退出，正常启动仅在路径非空时直接解析 TOML，随后应用命令行覆盖项。
  auto res = ApplicationBase::initConfig(*this, filePath, dump, updates);
  // 解析或更新失败时记录来源并终止，启动器不会继续初始化设备。
  XLOGF_IF(FATAL, !res, "Init app config failed: {}. filePath: {}. dump: {}", res.error(), filePath, dump);
}
}  // namespace hf3fs::fuse
