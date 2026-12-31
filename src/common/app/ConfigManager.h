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
// ApplicationBase 的静态管理器和各 NewCoreService 实例分别保存状态，由各自的应用锁串行化读写。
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

  // 默认按热更新规则先写模板再逐键覆盖环境值，返回错误时前面写入的值可能已经生效。
  Result<Void> updateConfig(const String &configContent,
                            std::string_view configDesc,
                            config::IConfig &cfg,
                            const flat::AppInfo *appInfo,
                            bool hotUpdate = true,
                            bool checkDiff = true);

  // 手工热改可选渲染，成功后复查缓存模板，成败都不替换推送记录。
  Result<Void> hotUpdateConfig(const String &update, bool render, config::IConfig &cfg, const flat::AppInfo *appInfo);

  // 尚未记录推送时为空，查询接口可区分无记录与一次成功。
  std::optional<ConfigUpdateRecord> lastConfigUpdateRecord;
  // 拥有最近保存的非空模板原文，便于按当前环境重新渲染。
  String lastConfigContent;
  // 心跳读取上次复查结果，推送在复查前失败时此值不会随错误记录一起更新。
  ConfigStatus configStatus = ConfigStatus::NORMAL;
};
}  // namespace hf3fs::app
