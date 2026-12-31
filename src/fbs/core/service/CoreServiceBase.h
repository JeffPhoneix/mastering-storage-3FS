#pragma once

#include <array>

#include "Rpc.h"
#include "common/serde/Service.h"

namespace hf3fs::core {
// 两种服务实现共用名称 Core 和服务号 10001，客户端据此选择远端服务。
SERDE_SERVICE_2(CoreServiceBase, Core, 10001) {
  // Read-only methods (callable under the read-only whitelist): echo(1), getConfig(2),
  // renderConfig(3), getLastConfigUpdateRecord(5).
  // 注册表将这些方法标为读操作，渲染时对副本试更新也属于只读访问。
  static constexpr auto kReadonlyMethodIds = std::array<uint16_t, 4>{1, 2, 3, 5};
  // Admin methods (only callable from the admin whitelist): hotUpdateConfig(4) and
  // shutdown(6), so neither rw nor ro peers can change config or shut down servers.
  // 二进制 RPC 关闭 IP 白名单时对端默认具有管理级别，热更新仍须通过业务鉴权，关机只检查框架权限。
  static constexpr auto kAdminMethodIds = std::array<uint16_t, 2>{4, 6};
// 把清单中的方法号和请求响应类型展开为发送入口及服务端分派所需的反射信息。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(svc, name, Name, id, reqtype, rsptype) \
  SERDE_SERVICE_METHOD(name, id, reqtype, rsptype);
// 同一方法号同时用于消息分派和上面的权限分类，调整时需同步核对。
#include "CoreServiceDef.h"
};
}  // namespace hf3fs::core
