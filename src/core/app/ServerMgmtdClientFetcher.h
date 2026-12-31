#pragma once

#include "MgmtdClientFetcher.h"

namespace hf3fs::core::launcher {
// 普通服务节点复用管理客户端，并从路由快照获取本节点的模板标签。
struct ServerMgmtdClientFetcher : public MgmtdClientFetcher {
  // 沿用基类对启动配置的借用约定，不额外创建网络连接。
  using MgmtdClientFetcher::MgmtdClientFetcher;
  // 初始化成功后按节点号查标签，缺少原始路由返回 kRoutingInfoNotReady，查无节点则保留原值并返回成功。
  Result<Void> completeAppInfo(flat::AppInfo &appInfo) final;
};
}  // namespace hf3fs::core::launcher
