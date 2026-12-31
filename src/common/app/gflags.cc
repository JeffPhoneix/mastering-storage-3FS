#include <gflags/gflags.h>

// 参数解析后打印版本和完整提交标识，跳过应用初始化。
DEFINE_bool(release_version, false, "Display release version");

// 路径为空时单阶段应用跳过节点参数，通用两阶段启动器仍应用 --app_config.*。
DEFINE_string(app_cfg, "", "Path to .toml config file which contains specific config to this node");
// 在读取节点文件之前打印节点配置的初始值并退出。
DEFINE_bool(dump_default_app_cfg, false, "Dump default app config to stdout");

// 两阶段启动器从该文件获取访问集群所需的引导配置。
DEFINE_string(launcher_cfg, "", "Path to .toml config file which contains launcher config");
// 只导出启动器默认配置，无需向管理服务请求模板。
DEFINE_bool(dump_default_launcher_cfg, false, "Dump default launcher config to stdout");

// 两阶段应用未指定服务文件时可用本地初值替代远端模板，仍须先加载节点信息。
DEFINE_bool(use_local_cfg, false, "Use local config instead of remote config for bootstrap");

// 两阶段应用和 FUSE 在启动及更新成功时按此前缀尝试写出完整配置，空串关闭快照。
DEFINE_string(cfg_persist_prefix,
              "",
              "If not empty, dump the full config to prefix_timestamp whenever config is updated");
