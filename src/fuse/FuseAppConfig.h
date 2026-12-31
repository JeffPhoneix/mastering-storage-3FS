#pragma once

#include "common/app/NodeId.h"
#include "common/net/ib/IBDevice.h"
#include "common/utils/ConfigBase.h"

namespace hf3fs::fuse {
// FUSE 沿用 ServerLauncher 的应用配置入口，无需在应用配置文件中指定服务节点号。
struct FuseAppConfig : public ConfigBase<FuseAppConfig> {
 public:
  // 用当前类型实例化配置基类，沿用其解析和校验接口。
  using Base = ConfigBase<FuseAppConfig>;
  // 保留基类的初始化重载，避免被下面的文件入口遮蔽。
  using Base::init;

  // 接收应用配置路径、默认值导出开关和命令行覆盖项，加载失败会终止启动。
  void init(const String &filePath, bool dump, const std::vector<config::KeyValue> &updates);
  // 零只用于基础 AppInfo 的节点号，挂载会话另由 FuseClients 按主机名生成随机客户端标识。
  flat::NodeId getNodeId() const { return flat::NodeId(0); }
};
}  // namespace hf3fs::fuse
