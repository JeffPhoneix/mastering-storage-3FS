#pragma once

#include "client/mgmtd/MgmtdClientForClient.h"
#include "common/app/NodeId.h"
#include "common/net/Client.h"
#include "common/utils/ConfigBase.h"

namespace hf3fs::fuse {
// 启动器持有这份本地配置，拉取运行配置前就能据此建立管理连接。
struct FuseLauncherConfig : public ConfigBase<FuseLauncherConfig> {
  // 同时标识管理请求所属集群和挂载时 fsname 的集群后缀。
  CONFIG_ITEM(cluster_id, "");
  // 启动器在构造配置获取器前用它启动 IBManager。
  CONFIG_OBJ(ib_devices, net::IBDevice::Config);
  // 为拉取标签和配置模板的临时网络客户端提供线程池等参数。
  CONFIG_OBJ(client, net::Client::Config);
  // 配置启动期管理客户端，运行期客户端另取 FuseConfig 的 mgmtd 段。
  CONFIG_OBJ(mgmtd_client, client::MgmtdClientForClient::Config);
  // 初始化客户端时规范化此路径，主循环还会把它作为挂载参数。
  CONFIG_ITEM(mountpoint, "");
  // 开启时同时加入 allow_other 和 default_permissions，由内核检查访问权限。
  CONFIG_ITEM(allow_other, true);
  // 未设置 HF3FS_FUSE_TOKEN 时从此文件读令牌并去除首尾空白。
  CONFIG_ITEM(token_file, "");
  // 主循环给每个附加挂载选项单独加上 -o，按原顺序传给 libfuse。
  CONFIG_ITEM(extra_args, std::vector<String>());

 public:
  // 沿用配置基类对上述字段和子配置的注册机制。
  using Base = ConfigBase<FuseLauncherConfig>;
  // 让基类初始化重载与启动器调用的文件入口同时可见。
  using Base::init;

  // 从本地文件初始化并接受命令行覆盖，导出默认配置时直接退出。
  void init(const String &filePath, bool dump, const std::vector<config::KeyValue> &updates);
};
}  // namespace hf3fs::fuse
