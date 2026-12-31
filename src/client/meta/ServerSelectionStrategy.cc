#include "ServerSelectionStrategy.h"

#include <algorithm>
#include <fmt/format.h>
#include <folly/Random.h>
#include <folly/Range.h>
#include <folly/SharedMutex.h>
#include <folly/Synchronized.h>
#include <folly/hash/Hash.h>
#include <folly/logging/xlog.h>
#include <folly/ssl/OpenSSLHash.h>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <stdexcept>
#include <utility>
#include <vector>

#include "client/mgmtd/ICommonMgmtdClient.h"
#include "client/mgmtd/RoutingInfo.h"
#include "common/app/NodeId.h"
#include "common/monitor/Recorder.h"
#include "common/utils/Address.h"
#include "common/utils/Result.h"
#include "common/utils/Uuid.h"
#include "fbs/meta/Utils.h"

namespace hf3fs::meta::client {

namespace {
// 跟随策略记录排序首选的节点编号，其他策略刷新时写入零。
monitor::ValueRecorder preferMetaServer("meta_client.prefer_server", std::nullopt, false);
// 记录避让后没有剩余候选、必须放宽限制的次数。
monitor::CountRecorder noMetaAfterSkip("meta_client.no_meta_after_skip");
}  // namespace

// 调用方持有写锁，按新快照重建归属集合和有匹配地址的候选列表。
bool ServerList::update(std::shared_ptr<RoutingInfo> newRouting, net::Address::Type addrType) {
  // 从读锁切换到写锁期间其他更新可能已装入同一对象，这里再次按指针判重。
  if (newRouting == routing) {
    // 同一快照无需触发派生策略重排。
    return false;
  }
  XLOGF(DBG, "ServerList get new routing info {}", newRouting->raw()->routingInfoVersion);
  // 先只按服务类型和活跃状态筛选，保留归属计算需要的完整集合。
  auto nodes = newRouting->getNodeBy(flat::selectNodeByType(flat::NodeType::META) && flat::selectActiveNode());
  // 新快照完全没有活跃元数据节点且旧列表可用时，继续沿用旧快照。
  if (nodes.empty() && !nodeList.empty()) {
    XLOGF(WARN,
          "meta::ServerList ignore routing info version {}, because no active meta server",
          newRouting->raw()->routingInfoVersion);
    // 在替换路由和地址之前退出，保留原有选服结果的查询依据。
    return false;
  }
  // 只要有活跃 Meta 就接纳新快照，即使地址过滤会清空原有候选。
  routing = newRouting;

  // 取出旧候选并清空当前列表，稍后比较节点及顺序是否变化。
  auto oldNodes = std::exchange(nodeList, {});
  // 另存旧地址组，以识别编号未变但端点已改变的情况。
  auto oldAddress = std::exchange(nodeAddress, {});
  // 归属预测也必须移除上一份快照中已不活跃的节点。
  routingNodes.clear();
  // 逐个检查活跃节点是否发布了本客户端可用的元数据服务。
  for (const auto &node : nodes) {
    // 地址过滤前先计入归属集合，避免网络配置改变 inode 权重比较范围。
    routingNodes.push_back(node.app.nodeId);
    // 先从 MetaSerde 服务组中选出指定网络类型的端点，再应用远端子网过滤。
    auto addrs = node.extractAddresses("MetaSerde", addrType);
    // 缺少此类端点时无法为该节点创建可用存根。
    if (addrs.empty()) {
      XLOGF(WARN,
            "meta::ServerList get node {} {}@{} without address of type {}",
            node.app.nodeId,
            node.app.hostname,
            node.app.pid,
            magic_enum::enum_name(addrType));
      // 保留其预测资格，但不写入可选列表和地址表。
      continue;
    }
    // 候选列表和地址表在同一分支加入相同编号。
    nodeList.push_back(node.app.nodeId);
    // 将该节点的等价端点打包，交给网络层在组内选择。
    nodeAddress[node.app.nodeId] = net::AddressList::from(addrs);
  }
  // 可选编号序列或任一地址组变化才要求刷新策略状态。
  if (oldNodes != nodeList || oldAddress != nodeAddress) {
    XLOGF(INFO,
          "meta::ServerList update routing info {}, find {} meta servers, {}",
          routing->raw()->routingInfoVersion,
          nodeList.size(),
          fmt::join(nodeList, ","));
    // 通知外层在释放写锁前调用派生类的更新钩子。
    return true;
  } else {
    XLOGF(DBG, "meta::ServerList not changed after apply routing info {}", routing->raw()->routingInfoVersion);
  }

  // 即使无需重排，新的路由和归属集合也已生效。
  return false;
}

// 在同一份路由和地址表中查齐存根所需的信息。
std::optional<ServerSelectionStrategy::NodeInfo> ServerList::get(flat::NodeId nodeId) const {
  // 预测节点可能活跃却没有匹配地址，健康探测也可能遇到已下线节点。
  if (!nodeAddress.contains(nodeId)) {
    // 空结果让选服转入回退路径，探测方则移除对应的错误记录。
    return std::nullopt;
  }

  // 按编号从已接纳的路由中补取主机信息。
  auto node = routing->getNode(nodeId);
  // 地址表有记录但快照缺少节点时也无法形成完整目标。
  if (!node) {
    // 交给调用方决定重新选服或结束本次探测。
    return std::nullopt;
  }
  // 复制地址组，使返回结果不依赖下一次更新前的表项寿命。
  auto addrs = nodeAddress.at(nodeId);
  // 将地址副本和主机名随节点编号一起交出。
  return ServerSelectionStrategy::NodeInfo{nodeId, std::move(addrs), node->app.hostname};
}

// 初次构造和配置切换均按指定模式创建独立的路由监听实例。
std::unique_ptr<ServerSelectionStrategy> ServerSelectionStrategy::create(ServerSelectionMode mode,
                                                                         std::shared_ptr<ICommonMgmtdClient> mgmtd,
                                                                         net::Address::Type addrType) {
  // 模式决定回退算法，三种实现都使用同一管理客户端和地址类型。
  switch (mode) {
    // 轮询实例从首个序号开始分配请求。
    case ServerSelectionMode::RoundRobin:
      return std::make_unique<RoundRobinServerSelection>(mgmtd, addrType);
    // 均匀随机实例在构造时初始化自己的随机引擎。
    case ServerSelectionMode::UniformRandom:
      return std::make_unique<UniformRandomServerSelection>(mgmtd, addrType);
    // 跟随实例为后续路由排序生成固定令牌。
    case ServerSelectionMode::RandomFollow:
      return std::make_unique<RandomFollowServerSelection>(mgmtd, addrType);
    // 未识别的枚举值没有默认选服策略。
    default:
      // 现有工厂以异常报告非法模式，调用方不会收到策略对象。
      throw std::invalid_argument("invalid server selection mode");
  }
}

// 从可选列表副本中按原顺序筛出本轮尚可尝试的节点。
static std::vector<flat::NodeId> skip(const std::vector<flat::NodeId> allNodes,
                                      const std::set<flat::NodeId> &skipNodes) {
  // 过滤结果独立于共享快照，单次避让不会改写全局路由。
  std::vector<flat::NodeId> nodes;
  // 避让集合可能与候选没有交集，按全部候选数预留空间。
  nodes.reserve(allNodes.size());
  // 逐一按节点编号过滤，避让作用于整组地址。
  for (auto node : allNodes) {
    // 只保留未被标记的候选，原始提示仍会传给跟随策略。
    if (!skipNodes.contains(node)) {
      // 维持输入顺序，使轮询下标对应过滤后的顺序。
      nodes.push_back(node);
    }
  }
  // 空结果表示所有候选均被避让，由上层决定回选。
  return nodes;
}

// 仅建立订阅所需的身份和依赖，暂不触发可能访问派生类状态的更新。
BaseSelectionStrategy::BaseSelectionStrategy(std::shared_ptr<ICommonMgmtdClient> mgmtd, net::Address::Type addrType)
    // 每个实例使用独立监听名，避免新旧策略并存时互相移除回调。
    : name_(fmt::format("meta-server-selection-{}", Uuid::random().toHexString())),
      // 固定本实例筛选服务地址所用的传输类型。
      addrType_(addrType),
      // 持有管理客户端直至注销监听完成。
      mgmtd_(mgmtd) {}

// 管理客户端注销时取监听表写锁，与持表读锁执行的回调互斥。
BaseSelectionStrategy::~BaseSelectionStrategy() { mgmtd_->removeRoutingInfoListener(name_); }

// 注册监听不会回放已有路由，因此先注册再主动读取，期间也可能收到通知。
void BaseSelectionStrategy::registerListener() {
  // 回调借用当前实例，注册重名时管理客户端保留原回调，这里未检查注册结果。
  mgmtd_->addRoutingInfoListener(name_, [this](auto routing) { update(routing); });
  // 主动取一次当前快照，使已有路由无需等下一次变化才可用。
  auto routing = mgmtd_->getRoutingInfo();
  // 暂无快照时保留监听，之后可由通知填充列表。
  if (!routing) {
    XLOGF(ERR, "meta::ServerSelection failed to get routing info from mgmtd!");
  } else {
    // 初始快照和监听通知走相同的判重及重排流程。
    update(routing);
  }
}

// 先用共享锁识别重复通知，只在快照对象不同时申请独占访问。
void BaseSelectionStrategy::update(std::shared_ptr<RoutingInfo> routing) {
  // 读取当前路由指针时允许选服线程同时查询。
  auto rlock = servers_.rlock();
  // 比较对象身份，这里没有按版本号判断新旧。
  if (rlock->routing != routing) {
    // 先释放读锁再等待写锁，期间其他更新可能先完成。
    rlock.unlock();
    {
      // 独占更新列表和派生策略状态，读者不会看到中间结果。
      auto wlock = servers_.wlock();
      // 写锁内只复查指针是否相同，若初次读取的旧快照后到，仍可能覆盖通知装入的新快照。
      auto updated = wlock->update(routing, addrType_);
      // 只有可选列表或地址发生变化才需要刷新偏好。
      if (updated) {
        // 在同一临界区重排，使下一次选服看到与候选一致的顺序。
        onUpdate(*wlock);
      }
    }
    // 内层写锁已经释放，重新取得的读锁随函数退出释放。
    rlock = servers_.rlock();
  }
}

// 在同一快照内先预测 inode 归属，未命中时再按避让提示和配置选择目标。
Result<ServerSelectionStrategy::NodeInfo> BaseSelectionStrategy::select(const std::set<flat::NodeId> &skipNodes,
                                                                        std::optional<InodeId> inode) {
  // 读锁覆盖预测、派生策略选择及地址复制，发起 RPC 前已释放。
  auto rlock = servers_.rlock();
  // 即使存在活跃节点，缺少匹配网络地址时也无从建立连接。
  if (rlock->nodeList.empty()) {
    XLOGF(ERR, "meta::ServerSelection doesn't find available node.");
    // 前台 retryImpl 有退避余量才重选，后台 tryClose 在设置重试标记前就返回选点错误。
    return makeError(MgmtdClientCode::kMetaServiceNotAvailable);
  }

  // Predict with the full active set, then fall back to the configured strategy
  // if the owner is unavailable. Do not rehash a reduced set of healthy nodes.
  // 即使启用 inode_routing，retryImpl 也不从 OpenReq 提取路由键，按编号打开仍走回退策略。
  if (inode) {
    // 取节点与 inode 组合权重最高者，避让集合不参与权重计算。
    auto owner = Weight::select(rlock->routingNodes, *inode);
    // 归属节点被避让时直接回退，不在剩余节点中重新计算归属。
    if (!skipNodes.contains(owner)) {
      // 预测命中后还需查到匹配地址和节点信息，否则继续回退。
      if (auto node = rlock->get(owner)) {
        // 直接交付预测目标，本次不会推进轮询或随机状态。
        return *node;
      }
    }
  }

  // 有避让提示时先尝试把这些节点从可连接集合中排除。
  if (!skipNodes.empty()) {
    // 只过滤本次候选，不影响后续请求的归属预测。
    auto nodes = skip(rlock->nodeList, skipNodes);
    // 至少有一个替代节点时才将缩小的集合交给派生策略。
    if (!nodes.empty()) {
      // 跟随策略还要用原始提示跳过偏好表中的故障节点。
      auto nodeId = selectFrom(nodes, skipNodes);
      // 用选中的编号在同一快照内查主机名。
      auto node = rlock->routing->getNode(nodeId);
      // 策略给出的编号无法回查时，不向存根工厂交付残缺目标。
      if (!node) {
        XLOGF(ERR, "meta::ServerSelection selected node {} not found in routing info", nodeId);
        // 将路由不一致作为服务不可用交给上层重试。
        return makeError(MgmtdClientCode::kMetaServiceNotAvailable);
      }
      // 按可选列表与地址表同步构建的约束取出整组地址。
      auto addr = rlock->nodeAddress.at(nodeId);
      XLOGF(DBG, "meta::ServerSelection select {}, addr {}", nodeId, addr);
      // 返回避让后的节点，调用方据此创建 RPC 存根。
      return NodeInfo{nodeId, addr, node->app.hostname};
    }
    // 所有候选均被避让时恢复完整列表，本次仍可能选中刚失败的节点。
    noMetaAfterSkip.addSample(1);
    XLOGF(WARN,
          "meta::SeverSelection have no available nodes after skip nodes {}.",
          fmt::join(skipNodes.begin(), skipNodes.end(), ","));
  }

  // 无需避让或避让后无节点时从完整列表选取，仍保留原提示。
  auto nodeId = selectFrom(rlock->nodeList, skipNodes);
  // 从选服时持有的快照取得对应节点描述。
  auto node = rlock->routing->getNode(nodeId);
  // 全量回选同样要求路由内存在该编号。
  if (!node) {
    XLOGF(ERR, "meta::ServerSelection selected node {} not found in routing info", nodeId);
    // 回查失败与候选为空返回相同错误，是否重选由调用路径决定。
    return makeError(MgmtdClientCode::kMetaServiceNotAvailable);
  }
  // 保留目标的全部匹配地址，具体端点由网络层确定。
  auto addr = rlock->nodeAddress.at(nodeId);
  XLOGF(DBG, "meta::ServerSelection select {}, addr {}", nodeId, addr);
  // 结果按值返回，随后路由刷新不会替换本次请求的目标。
  return NodeInfo{nodeId, addr, node->app.hostname};
}

// 轮询和均匀随机没有固定首选节点，刷新时清除首选编号。
void BaseSelectionStrategy::onUpdate(ServerList &) { preferMetaServer.set(0); }

// 多个读者共享轮询序号，候选变化时直接按新长度折算。
flat::NodeId RoundRobinServerSelection::selectFrom(const std::vector<flat::NodeId> &nodes,
                                                   const std::set<flat::NodeId> &) {
  // 基类保证传入非空列表，取模才有定义。
  assert(!nodes.empty());
  // 原子递增让并发请求各取一个序号，列表末尾之后从头开始。
  auto index = next_.fetch_add(1) % nodes.size();
  // 返回当前候选下标所指的节点编号。
  return nodes.at(index);
}

// 从本轮实际可用的节点中等概率选择一个。
flat::NodeId UniformRandomServerSelection::selectFrom(const std::vector<flat::NodeId> &nodes,
                                                      const std::set<flat::NodeId> &) {
  // 非空前提保证闭区间上界不会下溢。
  assert(!nodes.empty());
  // 路由读锁内再锁住共享随机引擎，避免并发取样交错修改其状态。
  std::scoped_lock<std::mutex> lock(mutex_);
  // 两端都包含在抽样范围内，最后一个候选也可被选中。
  auto index = dist_(gen_, index_range(0, nodes.size() - 1));
  // 按抽样下标交付节点，离开函数时释放随机状态锁。
  return nodes.at(index);
}

// 按实例的稳定偏好选择，全部被避让时才改为随机回选。
flat::NodeId RandomFollowServerSelection::selectFrom(const std::vector<flat::NodeId> &nodes,
                                                     const std::set<flat::NodeId> &skipHint) {
  // 偏好表由写锁内的更新钩子构建，正常情况下与完整可选列表同时非空。
  assert(!nodes.empty() && !prefer_.empty());
  // 扫描完整偏好表，顺序由令牌权重决定。
  for (auto node : prefer_) {
    // 用本次提示排除已标记节点，避免绕过基类的候选过滤。
    if (!skipHint.contains(node)) {
      // 返回剩余节点中权重最高者。
      return node;
    }
  }

  // 全部偏好都被跳过时，基类已恢复完整列表，随机选取重试目标。
  auto index = folly::Random::rand32(nodes.size());
  // 本次回选不会改变下一次请求的偏好顺序。
  return nodes[index];
}

// 路由写锁内重建跟随顺序，选服读者只能看到排序完成的列表。
void RandomFollowServerSelection::onUpdate(ServerList &servers) {
  // 复制可连接节点，保留原列表顺序供路由比较。
  prefer_ = servers.nodeList;
  // 同一实例跨路由刷新沿用令牌，已有节点的权重计算输入保持不变。
  std::sort(prefer_.begin(), prefer_.end(), [&](const auto &node1, const auto &node2) {
    // 按节点编号与实例令牌的组合权重降序排列。
    return Weight::calculate(node1, token_) > Weight::calculate(node2, token_);
  });
  XLOGF(INFO, "RandomFollowServerSelection meta server order {}", fmt::join(prefer_.begin(), prefer_.end(), ","));

  // 重排只改变顺序，不能遗漏可连接节点。
  assert(prefer_.size() == servers.nodeList.size());
  // 列表变空时不更新指标，先前记录的编号可能已不在候选中。
  if (!prefer_.empty()) {
    // 排序首项代表未考虑单次避让时的默认偏好。
    auto prefer = *prefer_.begin();
    // 记录节点编号而非本次排序下标。
    preferMetaServer.set(prefer.toUnderType());
    // 从同一快照补齐首选节点的主机名供日志使用。
    auto node = servers.routing->getNode(prefer);
    XLOGF(INFO,
          "RandomFollowServerSelection choose [{}, {}, {}] as preferred",
          prefer,
          node ? node->app.hostname : "",
          servers.nodeAddress[prefer]);
  }
}

}  // namespace hf3fs::meta::client
