#include "ServerLauncher.h"

namespace hf3fs::core {
// 分两次从原地收缩的参数列表取出覆盖项，剩余参数交给应用继续解析。
Result<Void> ServerLauncherBase::parseFlags(int *argc, char ***argv) {
  // 此组键覆盖节点身份配置，例如 node_id。
  static constexpr std::string_view appConfigPrefix = "--app_config.";
  // 此组键覆盖获取服务配置所需的集群和网络参数。
  static constexpr std::string_view launcherConfigPrefix = "--launcher_config.";
  // 先提取应用键值并更新 argc 和 argv，缺值等错误会中止后续解析。
  RETURN_ON_ERROR(ApplicationBase::parseFlags(appConfigPrefix, argc, argv, appConfigFlags_));
  // 只扫描第一轮保留的参数，失败时不回滚已经提取的应用配置。
  RETURN_ON_ERROR(ApplicationBase::parseFlags(launcherConfigPrefix, argc, argv, launcherConfigFlags_));
  // 两阶段应用接着从剩余参数提取 --config.*，这组覆盖在服务模板渲染后才生效。
  return Void{};
}

}  // namespace hf3fs::core
