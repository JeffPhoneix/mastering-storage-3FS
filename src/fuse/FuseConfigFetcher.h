#pragma once

#include "core/app/MgmtdClientFetcher.h"

namespace hf3fs::fuse {
// 主机标签和远端模板共用启动期连接，挂载客户端初始化成功后应用释放启动器，基类随之停止临时客户端。
struct FuseConfigFetcher : public core::launcher::MgmtdClientFetcher {
  // 继承从启动配置取集群号并借用两份客户端配置的构造入口。
  using core::launcher::MgmtdClientFetcher::MgmtdClientFetcher;
  // loadAppInfo 在选择模板来源前补齐标签，指定本地运行配置也要经过这一步。
  Result<Void> completeAppInfo(flat::AppInfo &appInfo) final;
};
}  // namespace hf3fs::fuse
