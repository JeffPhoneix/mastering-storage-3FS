#pragma once

#include "common/app/AppInfo.h"

namespace hf3fs::core::launcher {
// 将节点号、集群名和本机进程信息合成启动身份，标签由调用方随后通过 completeAppInfo 补齐。
flat::AppInfo buildBasicAppInfo(flat::NodeId nodeId, const String &clusterId);
}  // namespace hf3fs::core::launcher
