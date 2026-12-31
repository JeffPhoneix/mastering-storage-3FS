#pragma once

#include "common/utils/String.h"

namespace hf3fs::net {
// 管理服务把调用上下文中的对端描述传给操作层，用于标记请求来源。
struct PeerInfo {
  // 按值保存来源文本，管理服务取连接的对端 IP，无连接时上下文返回字符串 null。
  String str;
};
}  // namespace hf3fs::net
