#include "ServerAppConfig.h"

#include "common/app/ApplicationBase.h"

namespace hf3fs::core {
// 在启动器建立网络资源前确定节点号是否合法。
void ServerAppConfig::init(const String &filePath, bool dump, const std::vector<config::KeyValue> &updates) {
  // 导出时打印初值并退出，否则直接解析非空路径的 TOML 文件，再应用 --app_config.* 覆盖项。
  auto res = ApplicationBase::initConfig(*this, filePath, dump, updates);
  // 文件解析或配置更新失败即终止，避免用未完整加载的身份查询路由。
  XLOGF_IF(FATAL, !res, "Init app config failed: {}. filePath: {}. dump: {}", res.error(), filePath, dump);

  // 只在最终配置禁止空节点号时拒绝零值，允许命令行补上文件缺失的节点号。
  XLOGF_IF(FATAL, !allow_empty_node_id() && node_id() == 0, "node_id is not allowed to be 0");
}
}  // namespace hf3fs::core
