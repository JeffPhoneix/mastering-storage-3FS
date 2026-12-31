#pragma once

#include <cstdint>
#include <memory>
#include <mutex>

#include "IMgmtdClientForClient.h"
#include "IMgmtdClientForServer.h"
#include "RoutingInfo.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Duration.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "stubs/common/IStubFactory.h"
#include "stubs/mgmtd/IMgmtdServiceStub.h"

namespace hf3fs::client {
namespace detail {
// Keeps the heartbeat-failure edge detection and callback delivery deterministic and testable.
// All state is protected by mutex_, while callbacks run without the lock held.
// 用成功心跳划分故障周期，让定时检查只在每个周期首次超时时通知服务方。
class MgmtdClientHeartbeatMonitor {
 public:
  // 服务方同步接收已经过的时长和触发阈值。
  using Callback = IMgmtdClientForServer::HeartbeatFailureCallback;

  // 分别记录采样时是否超时、是否首次超时以及故障回调是否正常返回。
  struct CheckResult {
    // 从最近一次重置到采样时刻的相对时长。
    Duration elapsed;
    // 非零阈值下达到或超过阈值即为超时。
    bool overdue{false};
    // 同一周期只有首次观察到超时的检查者能领取回调。
    bool firstFailure{false};
    // 只控制是否抑制通用致命事件，不能撤销本次超时判定。
    bool failureHandled{false};
  };

  // 尚无心跳时先以构造时刻作为计时起点。
  MgmtdClientHeartbeatMonitor();

  // 启动后台任务或心跳成功时从给定时刻重新计时。
  void reset(RelativeTime now);
  // 替换后续故障的通知函数，传空可撤销尚未领取的回调。
  void setCallback(Callback callback);
  // 用相对时间检查间隔，首次超时在锁外同步调用已登记的函数。
  CheckResult check(RelativeTime now, Duration threshold);

 private:
  // 串行化重置、回调替换和检查，避免两个检查者同时认领同一次故障。
  std::mutex mutex_;
  // 最近一次重置的时间点，供检查协程计算无成功心跳的时长。
  RelativeTime lastSuccess_;
  // 即使未安装回调或回调抛错，本周期也不再重复领取。
  bool failureReported_{false};
  // 仅记录当前周期内正常执行完的通知，供后续检查复用。
  bool failureHandled_{false};
  // 每次重置递增，拦住旧回调对新周期的迟到写入。
  uint64_t generation_{0};
  // 检查者复制共享指针后可在解锁和回调被替换后继续使用原函数。
  std::shared_ptr<Callback> callback_;
};
}  // namespace detail

// 服务节点、普通客户端和管理接口共用这套串行请求队列与路由缓存。
class MgmtdClient {
 public:
  // 各角色的包装类按需改写心跳和会话续期的默认开关。
  struct Config : public ConfigBase<Config> {
    // 每次重新连接都要求列表非空且所有入口合法，独立鉴权则逐个过滤后用作备选。
    CONFIG_ITEM(mgmtd_server_addresses, std::vector<net::Address>{});
    // 限制等待主循环消费的工作项数，普通提交遇满立即报错。
    CONFIG_ITEM(work_queue_size, 100, ConfigCheckers::checkPositive);
    // 指定后只使用该网络类型的服务地址，并校验引导地址类型。
    CONFIG_ITEM(network_type, std::optional<net::Address::Type>{});

    // 创建后台任务时决定是否注册刷新，已注册任务每轮还会复查。
    CONFIG_HOT_UPDATED_ITEM(enable_auto_refresh, true);
    // 从本轮开始计时，排队和请求耗时计入周期，该值也用作中继短冷却的基准。
    CONFIG_HOT_UPDATED_ITEM(auto_refresh_interval, 10_s);
    // When > auto_refresh_interval, consecutive RoutingInfo refresh failures double the
    // refresh interval (exponential backoff) up to this cap; a successful refresh resets
    // it back to auto_refresh_interval. 0 disables backoff (fixed interval).
    // 连续失败时先限制翻倍后的间隔，再叠加随机延迟。
    CONFIG_HOT_UPDATED_ITEM(auto_refresh_backoff_max_interval, 0_s);
    // 服务端包装类默认开启节点心跳，普通客户端默认关闭。
    CONFIG_HOT_UPDATED_ITEM(enable_auto_heartbeat, true);
    // 心跳按此周期调度，不叠加刷新和续期使用的随机延迟。
    CONFIG_HOT_UPDATED_ITEM(auto_heartbeat_interval, 10_s);
    // 后台检查从启动或最近一次成功心跳算起，达到非零阈值即请求退出，关闭自动心跳不会关闭检查。
    CONFIG_HOT_UPDATED_ITEM(longest_heartbeat_free_interval, 0_s);  // disabled in default.
    // 普通客户端默认通过续期维持会话，服务端包装类默认关闭。
    CONFIG_HOT_UPDATED_ITEM(enable_auto_extend_client_session, true);
    // 续期任务每轮重新读取基础间隔，随后按比例增加随机延迟。
    CONFIG_HOT_UPDATED_ITEM(auto_extend_client_session_interval, 10_s);
    // 正值指定刷新和续期间隔可额外增加的比例上界。
    CONFIG_HOT_UPDATED_ITEM(interval_jitter_ratio, 0.0);
    // If false (default), discard bootstrapping routing info while some nodes are still
    // HEARTBEAT_CONNECTING: such snapshots may contain SERVING targets with a null nodeId
    // (locations are backfilled asynchronously after a new mgmtd lease). The first snapshot
    // is always accepted so a freshly started client is not blocked.
    // 打开后允许引导期仍有节点连接中的快照替换已有路由。
    CONFIG_HOT_UPDATED_ITEM(accept_incomplete_routing_info_during_mgmtd_bootstrapping, false);
    // 每 100 毫秒折算一轮，至少给 1000 轮，默认 30 秒配置下仅睡眠就可能累计 100 秒。
    CONFIG_HOT_UPDATED_ITEM(disable_target_timeout, 30_s);
    // Whether an mgmtd RPC timeout closes the underlying transport (IB QP). All mgmtd RPCs are
    // pure two-sided message RPCs, so the default (false) is safe: a late response is simply
    // dropped by the waiter, while the forced closeIB + reconnect amplifies overload on a busy
    // mgmtd (dead-QP async events saturate the event loop, IBConnect storms exhaust accept and
    // processing slots). Dead QPs are still detected via checkConnections() on every timeout.
    // Set to true only to restore the pre-existing close-on-timeout behavior.
    // 普通管理请求发送时读取此项，独立鉴权调用自行指定超时策略。
    CONFIG_HOT_UPDATED_ITEM(close_transport_on_timeout, false);
    // 0s (default): every refresh asks the primary mgmtd. > 0: the periodic auto refresh first asks
    // a follower mgmtd, with this timeout, and falls back to the primary within the same refresh
    // if the follower does not give a usable answer. A failed attempt then keeps later auto
    // refreshes away from followers for a while: one auto refresh interval, or 30 times what the
    // attempt took, whichever is longer but never more than this timeout (see MgmtdClientCooldown.h).
    // Forced and error-driven refreshes always ask the primary. A follower only answers what the
    // primary has just confirmed (mgmtd::RoutingInfoRelay), so its answer is as fresh as the
    // primary's; it needs routing_info_relay_upstream_timeout > 0 on the mgmtd side.
    // 正值允许周期刷新先问从节点，取连接和等应答分别使用这段时长，回退主节点另计。
    CONFIG_HOT_UPDATED_ITEM(routing_info_relay_timeout, 0_s, [](Duration value) { return value >= 0_s; });
    // 保留旧路由配置名的弃用声明，当前刷新路径由上述配置控制。
    CONFIG_DEPRECATED(use_serialized_routing_info, enable_routing_info_load_balance);
  };

  // 主循环和独立鉴权都通过此接口发送管理协议请求。
  using MgmtdStub = mgmtd::IMgmtdServiceStub;
  // 工厂按网络地址创建调用桩，客户端接管工厂所有权。
  using MgmtdStubFactory = stubs::IStubFactory<MgmtdStub>;
  // 接收已发布路由的同步回调，在监听表读锁内执行。
  using RoutingInfoListener = ICommonMgmtdClient::RoutingInfoListener;
  // 配置回调返回失败时保留旧版本，后续上报仍可收到更新。
  using ConfigListener = IMgmtdClientForServer::ConfigListener;
  // 心跳和会话续期发送前通过此函数采集配置应用状态。
  using ConfigStatusGetter = IMgmtdClientForServer::ConfigStatusGetter;
  // 长时间没有成功心跳时，服务方可在退出前报告一次故障。
  using HeartbeatFailureCallback = IMgmtdClientForServer::HeartbeatFailureCallback;
  // 节点按服务角色提供动态心跳内容，例如存储目标状态。
  using HeartbeatPayload = IMgmtdClientForServer::HeartbeatPayload;
  // 客户端用身份、节点类型、会话数据和用户信息发起续期。
  using ClientSessionPayload = IMgmtdClientForClient::ClientSessionPayload;

  // 接管集群标识和工厂，调用方须让配置引用在客户端使用期间有效。
  MgmtdClient(String clusterId, std::unique_ptr<MgmtdStubFactory> stubFactory, const Config &config);
  // 释放实现对象时同步等待其停止流程返回。
  ~MgmtdClient();

  // backgroundExecutor == nullptr means using the current executor
  // 启动串行主循环，执行器为空则沿用当前执行器，传假可推迟周期任务。
  CoTask<void> start(folly::Executor *backgroundExecutor = nullptr, bool startBackground = true);

  // 在主循环已启动且尚未创建后台任务时补启动周期工作。
  CoTask<void> startBackgroundTasks();

  // 销毁网络资源前须等发起停机的那次调用返回，停机中的重复调用会直接返回。
  CoTask<void> stop();

  // 读取最近发布的共享快照，首次发布前可能为空。
  std::shared_ptr<RoutingInfo> getRoutingInfo();

  // 返回客户端持有的集群标识引用，供上层核对请求所属集群。
  const String &clusterId() const;

  // `reason` is recorded to the MgmtdClient.RefreshRoutingInfoCount metric (as the "instance"
  // tag) so operators can attribute GetRoutingInfo traffic to its trigger.
  // 显式刷新走主节点，强制时传版本零，默认等处理结束，异步成功也可能没有新任务入队。
  CoTryTask<void> refreshRoutingInfo(bool force, std::string_view reason = "manual", bool async = false);
  // 尝试调度一次非强制刷新，重叠触发不等待也不追加请求。
  Result<Void> triggerRoutingInfoRefresh(std::string_view reason);

  // Test-only: the refresh the AutoRefresh task runs, the only one that may ask a follower mgmtd.
  CoTryTask<void> autoRefreshRoutingInfoForTest();

  // Test-only: the cooldown a failed follower attempt starts. `short` is what a quick refusal or a
  // broken world waits; `cap` is the most a slow refusal (not a broken world) waits. Defaults: the
  // auto refresh interval, and max(that, min(5 minutes, the relay timeout)). The first form sets both.
  void setRoutingInfoRelayCooldownForTest(Duration shortCooldown);
  void setRoutingInfoRelayCooldownForTest(Duration shortCooldown, Duration cap);
  // Test-only: the +-ratio applied to every cooldown value (0.2 by default).
  void setRoutingInfoRelayJitterForTest(double ratio);

  // 等待主循环执行心跳，返回管理端应答或排队、发送错误。
  CoTryTask<mgmtd::HeartbeatRsp> heartbeat();

  // 各管理副本均可校验可写管理员令牌，换址共用总预算，逾期的成功应答也会被拒绝。
  CoTryTask<mgmtd::ValidateStorageAdminRsp> validateStorageAdmin(flat::UserInfo userInfo, Duration timeout);

  // 仅尝试将心跳排入队列，调用者不接收远端结果。
  Result<Void> triggerHeartbeat();

  // 首次构造心跳前设置节点身份和服务地址，之后沿用已缓存身份。
  void setAppInfoForHeartbeat(flat::AppInfo info);

  // 注册时不回放缓存，重名保留原回调，只有发布非空应答中的快照才通知。
  bool addRoutingInfoListener(String name, RoutingInfoListener listener);

  // 按名称移除监听，名称不存在时返回假。
  bool removeRoutingInfoListener(std::string_view name);

  // 安装消费节点心跳应答中配置内容与版本字符串的回调。
  void setServerConfigListener(ConfigListener listener);

  // 替换心跳与续期共用的配置状态采集函数。
  void setServerConfigStatusGetter(ConfigStatusGetter getter);

  // 注册无成功心跳超时的同步通知，成功心跳后才开启下一轮通知。
  void setHeartbeatFailureCallback(HeartbeatFailureCallback callback);

  // 安装消费会话续期应答中配置内容与更新说明的回调。
  void setClientConfigListener(ConfigListener listener);

  // 发布新的角色数据，主循环构造下次心跳时读取。
  void updateHeartbeatPayload(HeartbeatPayload payload);

  // 以给定用户身份批量提交链设置，返回管理端完整应答。
  CoTryTask<mgmtd::SetChainsRsp> setChains(const flat::UserInfo &userInfo,
                                           const std::vector<flat::ChainSetting> &chains);

  // 按表编号提交有序链列表和描述，成功应答包含链表版本。
  CoTryTask<mgmtd::SetChainTableRsp> setChainTable(const flat::UserInfo &userInfo,
                                                   flat::ChainTableId tableId,
                                                   const std::vector<flat::ChainId> &chains,
                                                   const String &desc);

  // 发布会话载荷，若只改用户或节点类型，后续续期仍沿用缓存请求中的旧值。
  void setClientSessionPayload(ClientSessionPayload payload);

  // 等待一次会话续期，版本过旧时修正下次请求并返回本次错误。
  CoTryTask<void> extendClientSession();

  // 轻量模式只取客户端标识和最近续期时间，默认还取会话详情和关联标签。
  CoTryTask<mgmtd::ListClientSessionsRsp> listClientSessions(bool onlyHeartbeats = false);

  // 按节点类型提交配置正文与说明，返回管理端确认的配置版本。
  CoTryTask<flat::ConfigVersion> setConfig(const flat::UserInfo &userInfo,
                                           flat::NodeType nodeType,
                                           const String &content,
                                           const String &desc);

  // 默认查询比所持版本更新的最新配置，精确模式查指定版本，成功可为空。
  CoTryTask<std::optional<flat::ConfigInfo>> getConfig(flat::NodeType nodeType,
                                                       flat::ConfigVersion version,
                                                       bool exactVersion = false);

  // 取得以节点类型字符串为键的最新配置版本表。
  CoTryTask<RHStringHashMap<flat::ConfigVersion>> getConfigVersions();

  // 请求管理端启用指定节点，节点路由状态由后续刷新反映。
  CoTryTask<void> enableNode(const flat::UserInfo &userInfo, flat::NodeId nodeId);

  // 请求禁用指定节点，调用者获得管理操作的完成状态。
  CoTryTask<void> disableNode(const flat::UserInfo &userInfo, flat::NodeId nodeId);

  // 以管理员身份登记节点编号与角色，服务地址另由心跳上报。
  CoTryTask<void> registerNode(const flat::UserInfo &userInfo, flat::NodeId nodeId, flat::NodeType type);

  // 请求注销节点登记，管理端拒绝时将错误传回调用方。
  CoTryTask<void> unregisterNode(const flat::UserInfo &userInfo, flat::NodeId nodeId);

  // 按指定模式修改节点标签并返回操作后的节点信息。
  CoTryTask<flat::NodeInfo> setNodeTags(const flat::UserInfo &userInfo,
                                        flat::NodeId nodeId,
                                        const std::vector<flat::TagPair> &tags,
                                        flat::SetTagMode mode);

  // 按通用标识和模式更新共享标签，返回更新后的标签集合。
  CoTryTask<std::vector<flat::TagPair>> setUniversalTags(const flat::UserInfo &userInfo,
                                                         const String &universalId,
                                                         const std::vector<flat::TagPair> &tags,
                                                         flat::SetTagMode mode);

  // 查询通用标识关联的标签，未登记时可返回空集合。
  CoTryTask<std::vector<flat::TagPair>> getUniversalTags(const String &universalId);

  // 列出通用标识匹配指定前缀的标签条目。
  CoTryTask<std::vector<mgmtd::UniversalTagsEntry>> listUniversalTags(const String &prefix);

  // 查询一个客户端的可选会话及其关联标签和引导状态。
  CoTryTask<mgmtd::GetClientSessionRsp> getClientSession(const String &clientId);

  // 管理端校验通过后，只有链首为 LASTSRV 且有后继时才将其移到链尾。
  CoTryTask<flat::ChainInfo> rotateLastSrv(const flat::UserInfo &userInfo, flat::ChainId chainId);

  // 显式指定链内成员时将其置于链首并标为 LASTSRV，其余成员的公开状态改为 OFFLINE。
  CoTryTask<flat::ChainInfo> rotateLastSrv(const flat::UserInfo &userInfo,
                                           flat::ChainId chainId,
                                           const std::optional<flat::TargetId> &first);

  // 请求按已记录的偏好重排链，并返回管理端确认的链信息。
  CoTryTask<flat::ChainInfo> rotateAsPreferredOrder(const flat::UserInfo &userInfo, flat::ChainId chainId);

  // 保存目标偏好顺序，实际按偏好轮转由单独接口发起。
  CoTryTask<flat::ChainInfo> setPreferredTargetOrder(const flat::UserInfo &userInfo,
                                                     flat::ChainId chainId,
                                                     const std::vector<flat::TargetId> &preferredTargetOrder);

  // 从管理端读取孤立目标列表，无需从本地路由推断。
  CoTryTask<mgmtd::ListOrphanTargetsRsp> listOrphanTargets();

  // 按普通或强制增删模式修改目标归属，成功返回操作后的链。
  CoTryTask<flat::ChainInfo> updateChain(const flat::UserInfo &userInfo,
                                         flat::ChainId cid,
                                         flat::TargetId tid,
                                         mgmtd::UpdateChainReq::Mode mode);

  // 按链编号请求删除，完成后本地快照仍需另行刷新。
  CoTryTask<void> removeChain(const flat::UserInfo &userInfo, flat::ChainId chainId);

  // 提交链式复制与纠删码链表之间的映射信息。
  CoTryTask<void> addCrEcMapping(const flat::UserInfo &userInfo, const flat::CrEcMappingInfo &info);

  // 按映射编号删除关联，调用仅返回操作状态。
  CoTryTask<void> removeCrEcMapping(const flat::UserInfo &userInfo, flat::CrEcMappingId mappingId);

  // 为已有映射指定复制侧与纠删码侧各自的链表版本。
  CoTryTask<void> updateCrEcMapping(const flat::UserInfo &userInfo,
                                    flat::CrEcMappingId mappingId,
                                    flat::ChainTableVersion crChainTableVersion,
                                    flat::ChainTableVersion ecChainTableVersion);

  // 轮询依赖已有路由，直到目标已禁用、持久化时间与禁用时间一致且不早于请求、本地状态为 OFFLINE。
  CoTryTask<void> disableTarget(const flat::UserInfo &userInfo, const flat::TargetId targetId);

  // 实现类型供工作项回调引用，内部维护连接、队列与周期任务。
  struct Impl;

 private:
  // 客户端独占实现对象，后台协程通过该对象访问共享状态。
  std::unique_ptr<Impl> impl_;
};
}  // namespace hf3fs::client
