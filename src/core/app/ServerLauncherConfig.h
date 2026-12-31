#pragma once

#include "client/mgmtd/MgmtdClient.h"
#include "common/app/NodeId.h"
#include "common/net/Client.h"
#include "common/utils/ConfigBase.h"

namespace hf3fs::core {
// 提供获取服务配置前所需的集群、网络和版本策略。
struct ServerLauncherConfig : public ConfigBase<ServerLauncherConfig> {
  // 集群名默认为空，构造应用身份和管理请求时取自同一字段。
  CONFIG_ITEM(cluster_id, "");
  // 由启动器传给 IBManager，决定启动阶段使用的设备配置。
  CONFIG_OBJ(ib_devices, net::IBDevice::Config);
  // 为启动期网络客户端提供线程池、连接和请求选项。
  CONFIG_OBJ(client, net::Client::Config);
  // 提供启动期管理地址和请求重试参数，周期刷新与心跳在创建启动客户端时另行关闭。
  CONFIG_OBJ(mgmtd_client, client::MgmtdClient::Config);
  // 默认放行开发构建，关闭后要求当前二进制带有发布标志。
  CONFIG_ITEM(allow_dev_version, true);

 public:
  // 通过配置基类统一管理嵌套的设备和客户端配置。
  using Base = ConfigBase<ServerLauncherConfig>;
  // 保留配置基类的其他初始化入口。
  using Base::init;

  // 读取并渲染启动文件，应用覆盖项后检查构建版本，导出默认值时提前退出。
  void init(const String &filePath, bool dump, const std::vector<config::KeyValue> &updates);
};
}  // namespace hf3fs::core
