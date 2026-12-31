#pragma once

#include "common/app/AppInfo.h"

namespace hf3fs::core::launcher {
// 用本地节点号和集群名构造启动身份，标签留给具体的配置获取器补齐。
flat::AppInfo buildBasicAppInfo(flat::NodeId nodeId, const String &clusterId);
}  // namespace hf3fs::core::launcher
