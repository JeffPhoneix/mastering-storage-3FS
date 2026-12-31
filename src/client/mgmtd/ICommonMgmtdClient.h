#pragma once

#include "RoutingInfo.h"
#include "fbs/mgmtd/Rpc.h"

namespace hf3fs::client {
// ICommonMgmtdClient provides the common facilities:
// 1. start and stop
// 2. RoutingInfo
// 客户端、服务端和管理工具通过同一接口管理后台任务、读取路由并查询集群状态。
class ICommonMgmtdClient {
 public:
  // 允许经公共接口释放具体客户端，显式停机的等待点由 stop 提供。
  virtual ~ICommonMgmtdClient() = default;

  // 实际客户端在指定执行器上启动工作队列，传空沿用当前执行器，传 false 可推迟周期任务。
  virtual CoTask<void> start(folly::Executor *backgroundExecutor = nullptr, bool startBackground = true) { co_return; }

  // 供分阶段启动的调用方补启周期任务，接口默认实现直接完成。
  virtual CoTask<void> startBackgroundTasks() { co_return; }

  // 实际客户端首次进入停机流程时等待在途异步刷新和后台任务收尾，默认实现无任务可等。
  virtual CoTask<void> stop() { co_return; }

  // 只读本地缓存，首次使用前需同时检查返回的包装指针及其 raw()，读取不会触发刷新。
  virtual std::shared_ptr<RoutingInfo> getRoutingInfo() = 0;

  // Empty when unknown, as for test doubles.
  // 返回管理请求所属的集群标识，未提供标识的实现返回空串。
  virtual String clusterId() const { return {}; }

  // Await/start to issue the refresh; by default, wait for completion and return its result.
  // async=true attempts nonblocking admission of one shared refresh, skipping overlaps.
  // Async calls return admission status; stop() waits for pending refreshes.
  // `reason` identifies the trigger in MgmtdClient.RefreshRoutingInfoCount.
  // 显式刷新向主节点发送已知版本，强制时发送零，成功也可能因引导期快照不完整而沿用旧路由。
  // 默认模式会返回队列关闭或已满等错误，入队后等刷新结束才返回结果。
  // 异步模式抢锁失败就返回成功，拿到锁后先检查停机标志，已停机或正在停机则返回 kExit。
  // 若上次异步刷新尚未结束，本次即使要求强制刷新也会跳过并返回成功。
  virtual CoTryTask<void> refreshRoutingInfo(bool force, std::string_view reason = "manual", bool async = false) = 0;

  // 仅在应答带有路由表且该表已发布时同步通知，沿用旧表只更新刷新时间时不通知。
  // 通知期间持有监听表读锁，回调内同步增删监听器会等待同一把锁的写权限。
  using RoutingInfoListener = std::function<void(std::shared_ptr<RoutingInfo>)>;
  // 按名称注册，重名返回假且保留原回调，注册本身不会回放当前快照。
  virtual bool addRoutingInfoListener(String name, RoutingInfoListener listener) = 0;
  // 按名称注销，未找到返回假，已交给监听器的共享快照仍可继续使用。
  virtual bool removeRoutingInfoListener(std::string_view name) = 0;

  // 默认取完整会话、引用标签和引导状态，只查心跳时仅填客户端标识和最后续期时间，不能据此判断引导是否结束。
  virtual CoTryTask<mgmtd::ListClientSessionsRsp> listClientSessions(bool onlyHeartbeats = false) = 0;

  // 默认取比所给版本更新的该类节点配置，精确模式只查指定版本，成功时也可能没有匹配项。
  virtual CoTryTask<std::optional<flat::ConfigInfo>> getConfig(flat::NodeType nodeType,
                                                               flat::ConfigVersion version,
                                                               bool exactVersion = false) = 0;

  // 按通用标识查标签，未设置时返回空列表，查询错误由外层结果携带。
  virtual CoTryTask<std::vector<flat::TagPair>> getUniversalTags(const String &universalId) = 0;

  // 按节点类型的字符串名称返回服务端已有的最新配置版本，供调用者比对。
  virtual CoTryTask<RHStringHashMap<flat::ConfigVersion>> getConfigVersions() = 0;

  // 用非空客户端标识查询单个会话，响应中的会话可缺失，另有引导状态和引用标签。
  virtual CoTryTask<mgmtd::GetClientSessionRsp> getClientSession(const String &clientId) = 0;
};
}  // namespace hf3fs::client
