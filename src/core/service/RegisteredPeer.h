#pragma once

#include <cstdint>
#include <optional>

#include "common/app/NodeId.h"

namespace hf3fs::flat {
// 管理服务从控制库读取此类记录，以登记标签和端点核对节点身份。
struct PersistentNodeInfo;
// 持有管理客户端的路由快照时，可直接查询其中发布的节点信息。
struct RoutingInfo;
}  // namespace hf3fs::flat

namespace hf3fs::serde {
// 调用上下文提供本次 RPC 的实际连接，供地址提取函数借用。
class CallContext;
}

namespace hf3fs::core {

// 配置鉴权和存储管理共用连接取址规则，零值表示无法凭地址匹配节点。
// Returns the connection's control-plane IPv4 address, or zero for a non-IP or missing transport.
uint32_t socketPeerIP(const serde::CallContext &ctx);

// 判断地址能否用于跨主机识别服务节点，排除零值、回环和链路本地地址。
bool canIdentifyServiceHost(uint32_t peerIP);
// 供管理服务逐条检查持久化节点，禁用标签会阻止按地址认可该节点。
bool matchesRegisteredServicePeer(uint32_t peerIP, const flat::PersistentNodeInfo &node);
// 按配置鉴权规则在路由中查找首个匹配节点，未命中时由调用方继续核验令牌。
std::optional<flat::NodeId> findRegisteredServicePeer(uint32_t peerIP, const flat::RoutingInfo &routing);

// StorageOperator 开启管理鉴权后先查存储成员，命中即用路由键作为节点身份，跳过远程令牌校验。
// Storage target administration trusts registered storage membership regardless of node status.
std::optional<flat::NodeId> findRegisteredStoragePeer(uint32_t peerIP, const flat::RoutingInfo &routing);

}  // namespace hf3fs::core
