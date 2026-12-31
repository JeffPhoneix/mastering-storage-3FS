#pragma once

#include "common/app/AppInfo.h"

namespace hf3fs {
// 用应用信息和环境变量渲染模板，返回文本后仍需由配置对象解析和校验。
Result<String> renderConfig(const String &configTemplate,
                            // 空指针让启动阶段使用本进程版本、进程号和主机名。
                            const flat::AppInfo *app,
                            // 可选映射只覆盖本次渲染中的同名环境变量。
                            const std::map<String, String> *envs = nullptr);
// 将模板中的版本条件转成可比较的版本，省略的字段按格式取自实际版本。
Result<flat::ReleaseVersion> parseReleaseVersion(const String &str, const flat::ReleaseVersion &actual);
}  // namespace hf3fs
