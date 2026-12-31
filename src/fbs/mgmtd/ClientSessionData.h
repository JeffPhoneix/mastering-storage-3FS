#pragma once

#include "MgmtdTypes.h"
#include "common/app/AppInfo.h"
#include "common/serde/SerdeComparisons.h"
#include "common/serde/SerdeHelper.h"

namespace hf3fs::flat {
// 已有会话先检查续期序号，序号严格递增后才核对这些资料、节点类型和客户端启动时间。
struct ClientSessionData : public serde::SerdeHelper<ClientSessionData> {
  // 管理客户端发现资料变化会重建请求，管理端核对不符则返回 kExtendClientSessionMismatch，保留旧会话。
  bool operator==(const ClientSessionData &other) const { return serde::equals(*this, other); }

  // 通用标签索引，挂载进程在此填写物理主机名。
  SERDE_STRUCT_FIELD(universalId, String{});
  // 用于区分客户端实例的描述文本，挂载端在此写入容器主机名。
  SERDE_STRUCT_FIELD(description, String{});
  // 客户端公布的服务名及各组共享的监听端点，随首次请求复制进会话。
  SERDE_STRUCT_FIELD(serviceGroups, std::vector<ServiceGroupInfo>{});
  // 客户端自报的程序发布版本，参与同一会话的身份一致性检查。
  SERDE_STRUCT_FIELD(releaseVersion, ReleaseVersion{});
};
}  // namespace hf3fs::flat
