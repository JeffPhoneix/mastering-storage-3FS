#pragma once

#include "core/app/MgmtdClientFetcher.h"

namespace hf3fs::fuse {
// 复用启动器的管理连接来取主机标签和 FUSE 配置模板，基类析构时停止临时客户端。
struct FuseConfigFetcher : public core::launcher::MgmtdClientFetcher {
  // 继承从启动配置取集群号并借用两份客户端配置的构造入口。
  using core::launcher::MgmtdClientFetcher::MgmtdClientFetcher;
  // 供 loadAppInfo 补齐标签，失败时返回错误并保留原标签。
  Result<Void> completeAppInfo(flat::AppInfo &appInfo) final;
};
}  // namespace hf3fs::fuse
