#include <gflags/gflags.h>

// 参数解析后打印版本和完整提交标识，跳过应用初始化。
DEFINE_bool(release_version, false, "Display release version");

// 节点专属配置文件路径，单阶段应用在空路径时跳过该组覆盖。
DEFINE_string(app_cfg, "", "Path to .toml config file which contains specific config to this node");
// 在读取节点文件之前打印节点配置的初始值并退出。
DEFINE_bool(dump_default_app_cfg, false, "Dump default app config to stdout");

// 两阶段启动器从该文件获取访问集群所需的引导配置。
DEFINE_string(launcher_cfg, "", "Path to .toml config file which contains launcher config");
// 只导出启动器默认配置，无需向管理服务请求模板。
DEFINE_bool(dump_default_launcher_cfg, false, "Dump default launcher config to stdout");

// 未指定服务文件时选用本地默认值，两阶段应用同时拒绝后续远端推送。
DEFINE_bool(use_local_cfg, false, "Use local config instead of remote config for bootstrap");

// 空前缀关闭快照，非空时在前缀后追加时间戳保存生效配置。
DEFINE_string(cfg_persist_prefix,
              "",
              "If not empty, dump the full config to prefix_timestamp whenever config is updated");
