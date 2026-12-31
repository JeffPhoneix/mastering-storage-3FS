#include "RegisteredPeer.h"

#include "common/serde/CallContext.h"
#include "fbs/mgmtd/PersistentNodeInfo.h"
#include "fbs/mgmtd/RoutingInfo.h"

namespace hf3fs::core {
namespace {

// 连接取址和登记端点匹配共用同一组可比较 IPv4 的传输类型。
bool isIPTransport(net::Address::Type type) {
  // 仅允许 TCP、RDMA 和 IPoIB 的地址参与比对。
  return type == net::Address::TCP || type == net::Address::RDMA || type == net::Address::IPoIB;
}

// 配置热更新只接受明确列出的服务角色凭登记地址取得节点身份。
bool isServiceNode(flat::NodeType type) {
  // 管理、元数据、存储、两类后台工作节点和元数据缓存目录共用允许分支。
  switch (type) {
    case flat::NodeType::MGMTD:
    case flat::NodeType::META:
    case flat::NodeType::STORAGE:
    case flat::NodeType::EC_WORKER:
    case flat::NodeType::GC_WORKER:
    case flat::NodeType::META_CACHE_DIRECTORY:
      // 角色匹配只是必要条件，节点还须通过禁用状态和登记端点检查。
      return true;
    // 未列出的角色即使发布了相同地址也不能据此取得配置管理权限。
    default:
      // 将角色不匹配交给上层继续查找其他候选节点。
      return false;
  }
}

// 在一个节点的全部服务组中寻找与连接来源相符的有效监听端点。
bool hasRegisteredIP(uint32_t peerIP, flat::NodeId id, const std::vector<flat::ServiceGroupInfo> &groups) {
  // 未知源地址和默认节点号都不能作为已登记身份的依据。
  if (!peerIP || id == flat::NodeId{}) return false;
  // The connection source port is ephemeral. Any published IP interface may originate a request.
  // 逐组检查节点发布的接口，来源无需限定在提供 Core 服务的组内。
  for (const auto &group : groups) {
    // 同组可能公布多个地址，任一有效端点匹配即可结束查找。
    for (const auto &addr : group.endpoints) {
      // 要求登记端口非零且传输支持 IP，只比对源 IP，忽略连接的临时源端口。
      if (isIPTransport(addr.type) && addr.ip == peerIP && addr.port != 0) return true;
    }
  }
  // 所有组都未命中时仅排除当前节点，外层仍可检查其他节点。
  return false;
}

// 复用路由遍历逻辑，由传入的匹配函数区分配置管理与存储目标管理规则。
template <typename Matches>
std::optional<flat::NodeId> findRegisteredPeer(uint32_t peerIP, const flat::RoutingInfo &routing, Matches matches) {
  // 源地址为零时跳过整张节点表，避免把缺失地址视为登记地址。
  if (peerIP) {
    // 同时传入路由键和节点内容，便于配置鉴权检查两处节点号是否一致。
    for (const auto &[id, node] : routing.nodes) {
      // 多个节点共用地址时返回遍历中首个合格的键，不继续检查唯一性。
      if (matches(peerIP, id, node)) return id;
    }
  }
  // 用空值表示没有可采用的节点身份，由鉴权调用方决定后续凭据检查。
  return std::nullopt;
}

}  // namespace

// 从请求实际使用的传输提取对端 IPv4，供路由和控制库两条路径比对。
uint32_t socketPeerIP(const serde::CallContext &ctx) {
  // 借用调用上下文所关联的连接，地址不取自请求负载。
  const auto &transport = ctx.transport();
  // 上下文没有连接或服务端传输不支持 IP 时，返回约定的未知地址。
  if (!transport || !isIPTransport(transport->serverAddr().type)) return 0;
  // For RDMA, use the TCP handshake peer. The remote side supplies its own RoCE GID.
  // 按套接字对端地址的整数表示与登记端点比较，RDMA 也沿用握手连接的来源。
  return transport->peerIP().toLong();
}

// 配置鉴权先排除无法在集群内区分主机的地址，再检查服务成员资格。
bool canIdentifyServiceHost(uint32_t peerIP) {
  // LOCAL listeners also publish loopback endpoints as TCP. Host- and link-scoped addresses
  // can be identical on unrelated machines in the cluster.
  // 用与取址时相配的转换恢复 IPv4，按地址范围判断作用域。
  const auto address = folly::IPAddressV4::fromLong(peerIP);
  // 零值表示缺失，回环和链路本地地址则可能在不同机器上重复。
  return peerIP && !address.isLoopback() && !address.isLinkLocal();
}

// 管理节点对控制库读出的单条登记记录执行配置鉴权匹配。
bool matchesRegisteredServicePeer(uint32_t peerIP, const flat::PersistentNodeInfo &node) {
  // 先要求来源可用于识别主机，并且记录中的节点类型在允许范围内。
  return canIdentifyServiceHost(peerIP) && isServiceNode(node.type) &&
         // 只有查不到禁用标签才继续，判断依据是标签是否存在。
         flat::findTag(node.tags, flat::kDisabledTagKey) == -1 &&
         // 使用持久化记录自身的节点号和服务组验证端点归属。
         hasRegisteredIP(peerIP, node.nodeId, node.serviceGroups);
}

// 在客户端路由快照中查找可凭连接地址发起配置热更新的服务节点。
std::optional<flat::NodeId> findRegisteredServicePeer(uint32_t peerIP, const flat::RoutingInfo &routing) {
  // 主机地址不具备区分能力时直接放弃节点身份，调用方仍可验证令牌。
  if (!canIdentifyServiceHost(peerIP)) return std::nullopt;
  // 将路由记录的状态和应用信息交给配置专用的匹配条件。
  return findRegisteredPeer(peerIP, routing, [](uint32_t ip, flat::NodeId id, const flat::NodeInfo &node) {
    // 要求路由键与应用节点号相同，状态只排除禁用，角色还须属于服务节点。
    return id == node.app.nodeId && node.status != flat::NodeStatus::DISABLED && isServiceNode(node.type) &&
           // 最后核对该应用发布的接口，避免仅凭角色和状态认可来源。
           hasRegisteredIP(ip, id, node.app.serviceGroups);
  });
}

// 存储目标管理按存储成员的登记地址识别对端，允许节点在不同状态下发起管理请求。
std::optional<flat::NodeId> findRegisteredStoragePeer(uint32_t peerIP, const flat::RoutingInfo &routing) {
  // 沿用公共遍历对零地址的过滤，此处没有配置路径的回环和链路本地地址检查。
  return findRegisteredPeer(peerIP, routing, [](uint32_t ip, flat::NodeId id, const flat::NodeInfo &node) {
    // 只核对存储角色和路由键对应的端点，不要求应用节点号与键相等，也不筛选状态。
    return node.type == flat::NodeType::STORAGE && hasRegisteredIP(ip, id, node.app.serviceGroups);
  });
}

}  // namespace hf3fs::core
