#pragma once

#include "common/app/NodeId.h"
#include "common/net/ib/IBDevice.h"
#include "common/utils/ConfigBase.h"

namespace hf3fs::core {
// 保存查询路由前就要确定的本地节点身份及其校验策略。
struct ServerAppConfig : public ConfigBase<ServerAppConfig> {
  // 零表示未指定节点号，加载结束时再按开关判断是否可用。
  CONFIG_ITEM(node_id, 0);
  // 默认允许零号通过本地校验，管理端处理服务节点心跳时仍会拒绝零号。
  CONFIG_ITEM(allow_empty_node_id, true);

 public:
  // 沿用配置基类对节点字段的注册和更新机制。
  using Base = ConfigBase<ServerAppConfig>;
  // 保留基类初始化重载，避免被下方文件加载入口遮蔽。
  using Base::init;

  // 按文件和命令行覆盖项初始化节点身份，指定 dump 时输出默认值后退出。
  void init(const String &filePath, bool dump, const std::vector<config::KeyValue> &updates);

  // 将配置中的数值包装成路由查询使用的节点标识，保留允许的零值。
  flat::NodeId getNodeId() const { return flat::NodeId(node_id()); }
};
}  // namespace hf3fs::core
