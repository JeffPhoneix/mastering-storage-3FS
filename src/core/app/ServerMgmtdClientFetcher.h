#pragma once

#include "MgmtdClientFetcher.h"

namespace hf3fs::core::launcher {
// 普通服务节点复用管理客户端，并从路由快照获取本节点的模板标签。
struct ServerMgmtdClientFetcher : public MgmtdClientFetcher {
  // 沿用基类对启动配置的借用约定，不额外创建网络连接。
  using MgmtdClientFetcher::MgmtdClientFetcher;
  // 按传入身份的节点号补齐标签，路由未就绪时报错，节点缺失时保留原值。
  Result<Void> completeAppInfo(flat::AppInfo &appInfo) final;
};
}  // namespace hf3fs::core::launcher
