#pragma once

#include "fbs/meta/Service.h"

namespace hf3fs::meta::server {
// MetaServer 持有操作器，chown 借用它调用普通的 setAttr 入口。
class MetaOperator;

// Registry of JSON operations: capabilities (diagnostic) and chown (setAttr on the bound fd or its named child).
// The registry, JSON schema, permissions and implementations live on the server.
// Adding an operation must not require changes to the FUSE/client protocol.
// 服务端用同一张操作表决定连接准入级别和实际执行入口。
struct JsonOperations {
  // 非管理连接按操作名和版本判定所需权限，解析失败只按读级别分类。
  static serde::MethodAccess access(const JsonReq &req);
  // 操作完成后才编码并检查正文大小，返回错误时写入可能已经生效。
  static CoTryTask<JsonRsp> execute(MetaOperator &meta, const JsonReq &req);
};
}  // namespace hf3fs::meta::server
