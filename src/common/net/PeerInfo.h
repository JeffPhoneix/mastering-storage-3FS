#pragma once

#include "common/utils/String.h"

namespace hf3fs::net {
// 管理服务将请求来源交给 MgmtdOperator，操作日志通过 peer.str 标明调用方。
struct PeerInfo {
  // CallContext::peer() 取连接的对端 IP 文本，不附端口或 GID，无连接时返回字符串 "null"。
  String str;
};
}  // namespace hf3fs::net
