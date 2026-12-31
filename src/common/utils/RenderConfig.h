#pragma once

#include "common/app/AppInfo.h"

namespace hf3fs {
// 同步渲染模板，成功只表示已生成文本，配置对象还需解析 TOML 并检查字段。
// app 为空时只补本机版本、进程号和主机名，节点号仍为零，集群名和标签为空。
// envs 可为本次模板补充或覆盖环境变量，不改进程环境，也不影响后续从 getenv 读取的配置覆盖。
Result<String> renderConfig(const String &configTemplate,
                            const flat::AppInfo *app,
                            const std::map<String, String> *envs = nullptr);
// 解析版本比较的右操作数，日期简写沿用 actual 的发布标志和补丁号。
Result<flat::ReleaseVersion> parseReleaseVersion(const String &str, const flat::ReleaseVersion &actual);
}  // namespace hf3fs
