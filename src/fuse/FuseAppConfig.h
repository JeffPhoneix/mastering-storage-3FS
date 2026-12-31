#pragma once

#include "common/app/NodeId.h"
#include "common/net/ib/IBDevice.h"
#include "common/utils/ConfigBase.h"

namespace hf3fs::fuse {
// 供 ServerLauncher 在创建管理客户端前读取应用身份，FUSE 无需配置服务节点号。
struct FuseAppConfig : public ConfigBase<FuseAppConfig> {
 public:
  // 用当前类型实例化配置基类，沿用其解析和校验接口。
  using Base = ConfigBase<FuseAppConfig>;
  // 保留基类的初始化重载，避免被下面的文件入口遮蔽。
  using Base::init;

  // 接收应用配置路径、默认值导出开关和命令行覆盖项，加载失败会终止启动。
  void init(const String &filePath, bool dump, const std::vector<config::KeyValue> &updates);
  // 构造基础 AppInfo 时固定填零，后续按主机名向管理服务查询标签。
  flat::NodeId getNodeId() const { return flat::NodeId(0); }
};
}  // namespace hf3fs::fuse
