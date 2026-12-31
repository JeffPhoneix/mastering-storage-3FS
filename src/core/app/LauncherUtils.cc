#include "LauncherUtils.h"

#include <folly/experimental/coro/BlockingWait.h>

#include "common/utils/SysResource.h"
#include "common/utils/VersionInfo.h"

namespace hf3fs::core::launcher {
// 每次加载应用信息都重新采集进程身份，供服务配置模板和服务启动共用。
flat::AppInfo buildBasicAppInfo(flat::NodeId nodeId, const String &clusterId) {
  // 读取当前主机名作为模板中的 app.hostname。
  auto hostnameResult = SysResource::hostname();
  // 主机名读取失败会直接终止进程，外层加载重试收不到错误结果。
  XLOGF_IF(FATAL, !hostnameResult, "Get hostname failed: {}", hostnameResult.error());

  // 先保留空标签和空应用指针，后续阶段分别填写。
  flat::AppInfo appInfo;
  // 沿用应用配置给出的节点号，服务端据此查找路由中的节点记录。
  appInfo.nodeId = nodeId;
  // 复制启动配置中的集群名，使身份信息不依赖启动器的存活时间。
  appInfo.clusterId = clusterId;
  // 取出已确认成功的主机名供模板渲染。
  appInfo.hostname = *hostnameResult;
  // 记录当前进程号，使同机进程能在模板中使用各自的身份。
  appInfo.pid = SysResource::pid();
  // 从当前二进制的构建信息取得发布版本，随节点身份一起上报。
  appInfo.releaseVersion = flat::ReleaseVersion::fromVersionInfo();
  // 交回尚未查询集群标签的基础信息。
  return appInfo;
}
}  // namespace hf3fs::core::launcher
