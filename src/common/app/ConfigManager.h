#pragma once

#include <optional>

#include "ConfigStatus.h"
#include "ConfigUpdateRecord.h"

namespace hf3fs::config {
// 运行配置和重建的期望配置共用此接口。
struct IConfig;
}

namespace hf3fs::flat {
// 渲染模板时借用应用提供的节点、集群和标签信息。
struct AppInfo;
}

namespace hf3fs::app {
// 管理单个应用的推送记录与配置偏差，读写由外层应用锁串行化。
struct ConfigManager {
  // 允许调用方在拒绝推送时也保存结果和来源描述。
  void updateConfigRecord(Status status, String desc);
  // 非空文本替换基准，空文本沿用缓存，checkDiff 仅决定是否比较运行值。
  void updateConfigContent(config::IConfig &cfg,
                           const flat::AppInfo *appInfo,
                           std::string_view configContent,
                           bool checkDiff = true);
  // 按当前应用上下文复查缓存模板，不发起新的配置写入。
  void updateConfigStatus(config::IConfig &cfg, const flat::AppInfo *appInfo);

  // 默认以热更新规则应用推送，返回值反映写入结果，差异另查 configStatus。
  Result<Void> updateConfig(const String &configContent,
                            std::string_view configDesc,
                            config::IConfig &cfg,
                            const flat::AppInfo *appInfo,
                            bool hotUpdate = true,
                            bool checkDiff = true);

  // 手工热改可选择先渲染输入，成功后仍以此前的推送模板为基准。
  Result<Void> hotUpdateConfig(const String &update, bool render, config::IConfig &cfg, const flat::AppInfo *appInfo);

  // 尚未记录推送时为空，查询接口可区分无记录与一次成功。
  std::optional<ConfigUpdateRecord> lastConfigUpdateRecord;
  // 拥有最近保存的非空模板原文，便于按当前环境重新渲染。
  String lastConfigContent;
  // 初始按正常上报，后续由基准重建与差异比较刷新。
  ConfigStatus configStatus = ConfigStatus::NORMAL;
};
}  // namespace hf3fs::app
