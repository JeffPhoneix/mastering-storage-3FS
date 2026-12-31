#pragma once

#include <fmt/format.h>
#include <folly/SharedMutex.h>
#include <folly/Synchronized.h>
#include <folly/Utility.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <utility>
#include <vector>

#include "MetaClient.h"
#include "client/mgmtd/ICommonMgmtdClient.h"
#include "common/utils/Address.h"
#include "common/utils/MagicEnum.hpp"

namespace hf3fs::meta::client {

// 策略只依赖管理客户端的路由读取和监听接口。
using ICommonMgmtdClient = hf3fs::client::ICommonMgmtdClient;
// 共享管理客户端发布的快照，用于筛选节点和回查主机信息。
using RoutingInfo = hf3fs::client::RoutingInfo;

// 未提供 inode 或预测节点不可选时，配置决定使用哪种候选选择方式。
enum ServerSelectionMode {
  // 多次回退选择按计数器轮流落到候选节点。
  RoundRobin,
  // 每次从本轮候选中等概率抽取一个节点。
  UniformRandom,
  // 同一策略实例优先跟随固定排序中未被跳过的首个节点。
  RandomFollow,
};

// 客户端按配置持有选服策略，监听回调引用实例本身，因此禁止复制和移动。
struct ServerSelectionStrategy : folly::NonCopyableNonMovable {
  // 选服结果按值交给 RPC 工厂，创建存根时不必继续持有路由锁。
  struct NodeInfo {
    // retryImpl 在当前 ServerNode 上累计服务端错误，达到切换阈值后才按此编号登记全局避让。
    flat::NodeId nodeId;
    // All equivalent addresses of this server; the net layer picks a healthy one
    // and fails over between them.
    // 同一节点符合网络类型的服务地址交由网络层选择和切换。
    net::AddressList addresses;
    // 从路由快照取出的主机名随节点编号一起传给存根工厂。
    std::string hostname;
  };

  // 按模式创建并订阅路由，网络类型决定哪些 MetaSerde 地址可以入选。
  static std::unique_ptr<ServerSelectionStrategy> create(ServerSelectionMode mode,
                                                         std::shared_ptr<ICommonMgmtdClient> mgmtd,
                                                         net::Address::Type addrType);

  // 通过接口释放具体策略时由基类注销对应的管理客户端监听器。
  virtual ~ServerSelectionStrategy() = default;

  // 客户端在配置回调中比较模式，变化时整体替换策略。
  virtual ServerSelectionMode mode() = 0;
  // 网络类型变化也要重建策略，以便重新过滤所有节点地址。
  virtual net::Address::Type addrType() = 0;
  // getServerNode 合并全局故障和本次读会话上报中尚未就绪的节点，全部命中时仍允许回选。
  virtual Result<NodeInfo> select(const std::set<flat::NodeId> &skipNodes,
                                  std::optional<InodeId> inode = std::nullopt) = 0;
  // checkServers 对查不到的编号直接清除故障记录，对仍有地址的节点则等探测成功再清除。
  virtual std::optional<NodeInfo> get(flat::NodeId node) = 0;
};

// 客户端和服务端 Distributor 共用权重算法，但管理路由中的活跃节点与服务端心跳名单可能不同。
struct ServerList {
  // 保留已接纳的路由对象，既用于指针判重也用于回查主机名。
  std::shared_ptr<RoutingInfo> routing;
  // Include active nodes without a usable address when predicting ownership.
  // 活跃元数据节点即使缺少所需地址也参与 inode 权重比较。
  std::vector<flat::NodeId> routingNodes;
  // 仅包含有匹配地址的节点，回退策略从中选取目标。
  std::vector<flat::NodeId> nodeList;
  // 按节点编号保存地址组，重建时与可选列表同步替换。
  std::map<flat::NodeId, net::AddressList> nodeAddress;

  // 只有候选序列或地址组变化才返回真，新增缺少匹配地址的节点也可能改变归属预测。
  bool update(std::shared_ptr<RoutingInfo> newRouting, net::Address::Type addrType);
  // 只有地址组和快照中的节点记录都存在时才返回完整结果。
  std::optional<ServerSelectionStrategy::NodeInfo> get(flat::NodeId nodeId) const;
};

// 基类统一维护路由订阅、归属预测和避让规则，派生类负责回退选择。
class BaseSelectionStrategy : public ServerSelectionStrategy {
 public:
  // 先保存管理客户端和网络类型，待派生类状态就绪后再订阅。
  BaseSelectionStrategy(std::shared_ptr<ICommonMgmtdClient> mgmtd, net::Address::Type addrType);
  // 以实例自己的名称移除捕获本对象的回调。
  ~BaseSelectionStrategy() override;

  // 在同一读锁内完成候选筛选和地址查询，空候选返回服务不可用。
  Result<NodeInfo> select(const std::set<flat::NodeId> &skipNodes,
                          std::optional<InodeId> inode = std::nullopt) override;
  // 后台检查只查指定节点，读锁覆盖结果复制，随后即可异步探测。
  std::optional<NodeInfo> get(flat::NodeId node) override { return servers_.rlock()->get(node); }
  // 地址类型在该实例存活期间固定，供配置更新时比对。
  net::Address::Type addrType() override { return addrType_; }

  // 传入非空候选和原始避让提示，全部被避让时传入完整可选列表。
  virtual flat::NodeId selectFrom(const std::vector<flat::NodeId> &nodes, const std::set<flat::NodeId> &skipHint) = 0;
  // 可选集合或地址变化时在写锁内调用，派生类可同步重排偏好。
  virtual void onUpdate(ServerList &);

 protected:
  // NOTE: must call this in subclass
  // 在派生类构造末尾注册，以便首次加载就能调用对应的更新钩子。
  void registerListener();
  // 首次读取和后续通知共用同一个加锁更新入口。
  void update(std::shared_ptr<RoutingInfo> routing);

  // 随机生成监听名，使配置切换期间的新旧实例可各自注销。
  std::string name_;
  // 每次从管理路由提取地址时都用此类型过滤。
  net::Address::Type addrType_;
  // 共享持有管理客户端，确保析构时仍能撤销监听。
  std::shared_ptr<ICommonMgmtdClient> mgmtd_;
  // 写锁覆盖列表替换和偏好重排，选服和按编号查询只持读锁。
  folly::Synchronized<ServerList> servers_;
};

// 轮询只在进入回退策略时推进，共享计数不随路由刷新归零。
struct RoundRobinServerSelection : public BaseSelectionStrategy {
  // 初始化轮询状态后即可接收路由通知。
  RoundRobinServerSelection(std::shared_ptr<ICommonMgmtdClient> mgmtd, net::Address::Type addrType)
      : BaseSelectionStrategy(mgmtd, addrType) {
    // 注册监听并尝试装入当前快照，无需等待下次推送。
    registerListener();
  }
  // 轮询计数无需单独清理，监听由基类撤销。
  ~RoundRobinServerSelection() override = default;

  // 向配置检查返回轮询模式。
  ServerSelectionMode mode() override { return ServerSelectionMode::RoundRobin; }
  // 以本次候选数取模，避让过滤已经由基类完成。
  flat::NodeId selectFrom(const std::vector<flat::NodeId> &nodes, const std::set<flat::NodeId> &skipHint) override;

 private:
  // 并发读者原子领取序号，首个序号为零。
  std::atomic<size_t> next_{0};
};

// 随机策略每次按当前候选数重设抽样区间。
struct UniformRandomServerSelection : public BaseSelectionStrategy {
  // 每个实例独立初始化随机引擎，后续请求共用该引擎。
  UniformRandomServerSelection(std::shared_ptr<ICommonMgmtdClient> mgmtd, net::Address::Type addrType)
      : BaseSelectionStrategy(mgmtd, addrType),
        // 在接收并发选服请求之前建立随机状态的互斥保护。
        mutex_(),
        // 只在构造时播种，选服时沿用引擎状态。
        gen_(std::random_device{}()) {
    // 启用路由监听并加载可用于抽样的地址列表。
    registerListener();
  }
  // 随机状态随实例释放，路由订阅由基类清理。
  ~UniformRandomServerSelection() override = default;

  // 供配置回调识别当前的均匀随机策略。
  ServerSelectionMode mode() override { return ServerSelectionMode::UniformRandom; }
  // 在互斥区内从非空候选中抽取下标。
  flat::NodeId selectFrom(const std::vector<flat::NodeId> &nodes, const std::set<flat::NodeId> &skipHint) override;

 private:
  // 每次以实际列表长度指定闭区间，适配避让后的候选数。
  using index_range = std::uniform_int_distribution<size_t>::param_type;
  // 路由读锁容许多个选服线程并行，此锁单独串行化随机数生成。
  std::mutex mutex_;
  // 引擎每次取样都会推进内部状态。
  std::mt19937_64 gen_;
  // 用整数均匀分布将随机值映射为有效下标。
  std::uniform_int_distribution<size_t> dist_;
};

// 以实例令牌给节点排序，使同一客户端回退时尽量选中同一台服务器。
struct RandomFollowServerSelection : public BaseSelectionStrategy {
  // 注册时可能立即取得路由，需提前生成首次排序所用的令牌。
  RandomFollowServerSelection(std::shared_ptr<ICommonMgmtdClient> mgmtd, net::Address::Type addrType)
      : BaseSelectionStrategy(mgmtd, addrType),
        // 重建策略才重新生成令牌，普通路由刷新继续沿用。
        token_(Uuid::random()) {
    // 若尚无可选节点，偏好表要等后续路由通知才会填充。
    registerListener();
  }
  // 偏好列表归实例所有，基类析构时解除订阅。
  ~RandomFollowServerSelection() override = default;

  // 供客户端判断是否继续使用本实例的偏好顺序。
  ServerSelectionMode mode() override { return ServerSelectionMode::RandomFollow; }
  // 从偏好顺序里找未避让节点，全部命中避让集合时随机回选。
  flat::NodeId selectFrom(const std::vector<flat::NodeId> &nodes, const std::set<flat::NodeId> &skipHint) override;
  // 健康探测按指定编号读取地址，不受偏好顺序影响。
  std::optional<NodeInfo> get(flat::NodeId node) override { return servers_.rlock()->get(node); }
  // 用更新后的完整可选列表重排，调用方持有路由写锁。
  void onUpdate(ServerList &servers) override;

 private:
  // 权重计算使用实例级随机值，与按 inode 预测归属的键分开。
  Uuid token_;
  // 在路由写锁内重建，在选服读锁内按权重从高到低扫描。
  std::vector<flat::NodeId> prefer_;
};
}  // namespace hf3fs::meta::client

FMT_BEGIN_NAMESPACE

// 将失败日志中的地址组、节点编号和主机名关联到同一次选服结果。
template <>
struct formatter<hf3fs::meta::client::ServerSelectionStrategy::NodeInfo> : formatter<std::string_view> {
  // 使用调用方提供的格式化上下文输出节点标识。
  template <typename FormatContext>
  auto format(const hf3fs::meta::client::ServerSelectionStrategy::NodeInfo &node, FormatContext &ctx) const {
    // 保留整组候选地址，日志中的节点可能对应多个网络端点。
    return fmt::format_to(ctx.out(), "[{}]@{}.{}", node.addresses, node.nodeId, node.hostname);
  }
};

FMT_END_NAMESPACE
