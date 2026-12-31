#pragma once

#include "ApplicationBase.h"

namespace hf3fs::app_detail {
// 从同一参数数组依次取出节点、启动器和服务覆盖，保留其余参数。
Result<Void> parseFlags(int *argc,
                        char ***argv,
                        ApplicationBase::ConfigFlags &appConfigFlags,
                        ApplicationBase::ConfigFlags &launcherConfigFlags,
                        ApplicationBase::ConfigFlags &configFlags);

// 根据日志节和服务名启用日志规则，供启动与变更回调复用。
void initLogging(const logging::LogConfig &cfg, const String &serverName);
// 初始化公共日志和监控，节点编号为零时不附加节点名称。
void initCommonComponents(const ApplicationBase::Config &cfg, const String &serverName, flat::NodeId nodeId);
// 前缀非空时尝试保存完整配置，文件工具报告的错误只记日志。
void persistConfig(const config::IConfig &cfg);

// 按配置对象过滤环境覆盖，调用方决定是否施加热更新限制。
Result<Void> applyEnvConfigOverrides(config::IConfig &cfg, bool isHotUpdate);

// 返回日志回调的注册凭据，调用方须在日志配置销毁前释放。
std::unique_ptr<ConfigCallbackGuard> makeLogConfigUpdateCallback(logging::LogConfig &cfg, String serverName);

// 注册后由内存节更新触发采样控制，调用方须在该节销毁前释放句柄。
std::unique_ptr<ConfigCallbackGuard> makeMemConfigUpdateCallback(memory::MemoryAllocatorConfig &cfg, String hostname);

// 节点加载回调最多调用二十次，成功才覆盖输出，与后续模板获取分别计次。
void loadAppInfo(std::function<Result<flat::AppInfo>()> launcher, flat::AppInfo &baseInfo);

// 选择并渲染服务模板，再依次应用环境变量和命令行覆盖。
void initConfig(config::IConfig &cfg,
                const std::vector<config::KeyValue> &updates,
                const flat::AppInfo &appInfo,
                std::function<Result<std::pair<String, String>>()> launcher);

// 可先导出初始值，否则在缺省节点上下文中渲染文件并应用参数。
void initConfigFromFile(config::IConfig &cfg,
                        const String &filePath,
                        bool dump,
                        const std::vector<config::KeyValue> &updates);

}  // namespace hf3fs::app_detail
