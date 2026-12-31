#pragma once

#include "fbs/meta/Service.h"

namespace hf3fs::meta::server {
// 分派器由请求入口持有，写操作借用它进入现有的元数据权限检查。
class MetaOperator;

// Registry of JSON operations: capabilities (diagnostic) and chown (setAttr on the bound fd or its named child).
// The registry, JSON schema, permissions and implementations live on the server.
// Adding an operation must not require changes to the FUSE/client protocol.
// 服务端用同一张操作表决定连接准入级别和实际执行入口。
struct JsonOperations {
  // 供 MetaSerdeService 在调用前查询权限，无法识别的报文留给执行阶段报错。
  static serde::MethodAccess access(const JsonReq &req);
  // 等待选中的操作完成并返回 JSON 正文和需要失效的真实 inode 列表。
  static CoTryTask<JsonRsp> execute(MetaOperator &meta, const JsonReq &req);
};
}  // namespace hf3fs::meta::server
