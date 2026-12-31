#pragma once

#include "common/net/ib/IBDevice.h"
#include "fdb/HybridKvEngineConfig.h"

namespace hf3fs::mgmtd {
// 启动器在连接配置库之前先从本地取得集群标识、网络设备和存储后端参数。
struct MgmtdLauncherConfig : public ConfigBase<MgmtdLauncherConfig> {
  // 默认为空，启动器将它与应用配置中的节点编号一同写入 AppInfo，管理请求据此校验集群标识。
  CONFIG_ITEM(cluster_id, "");
  // 采用顶层配置时，开启此项会在进程内建库，默认走下方的 FDB 配置。
  CONFIG_ITEM(use_memkv, false);
  // 顶层 FDB 参数只在选用顶层配置且未启用内存库时用于创建数据库上下文。
  CONFIG_OBJ(fdb, kv::fdb::FDBConfig);
  // 启动器用这组设备参数启动 IBManager，初始化失败时不会继续创建配置读取器。
  CONFIG_OBJ(ib_devices, net::IBDevice::Config);
  // 此组启用内存库或指定 FDB 集群文件时整组优先，未填写的字段也不会从顶层补齐。
  CONFIG_OBJ(kv_engine, kv::HybridKvEngineConfig);
  // 默认允许开发构建，关闭后只接受带发布分支标记的构建。
  CONFIG_ITEM(allow_dev_version, true);

 public:
  // 保留基类提供的其他初始化入口，避免下方文件加载重载将其隐藏。
  using ConfigBase<MgmtdLauncherConfig>::init;
  // 供 ServerLauncher 读取启动文件并应用命令行覆盖，要求导出默认值时直接打印退出。
  void init(const String &filePath, bool dump, const std::vector<config::KeyValue> &updates);
};
}  // namespace hf3fs::mgmtd
