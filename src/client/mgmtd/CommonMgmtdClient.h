#pragma once

#include "ICommonMgmtdClient.h"
#include "MgmtdClient.h"

namespace hf3fs::client {
// 以各角色接口为基类，把公共操作统一交给同一个管理客户端实现。
template <typename Base>
class CommonMgmtdClient : public Base {
 public:
  // 接收可用的共享客户端，后续转发直接解引用，构造时不启动后台任务。
  explicit CommonMgmtdClient(std::shared_ptr<MgmtdClient> client)
      // 将传入的共享所有权留给角色包装对象，供公共方法和派生类复用。
      : client_(std::move(client)) {}

  // 返回启动协程，调用方等待它完成后再向工作队列提交请求。
  CoTask<void> start(folly::Executor *backgroundExecutor = nullptr, bool startBackground = true) final {
    // 首次启动用指定执行器调度队列，空指针沿用当前执行器，第二个参数决定是否同时启动周期任务。
    return client_->start(backgroundExecutor, startBackground);
  }

  // 底层在运行状态锁内检查队列已启动且尚无周期任务管理器，满足时才补启。
  CoTask<void> startBackgroundTasks() final { return client_->startBackgroundTasks(); }

  // 转交停机协程，底层先等授权请求和异步刷新，再等退出工作项应答并停止周期任务。
  CoTask<void> stop() final { return client_->stop(); }

  // 底层以获取语义原子加载共享指针，读者持有的旧快照不会因下一次发布而失效。
  std::shared_ptr<RoutingInfo> getRoutingInfo() final { return client_->getRoutingInfo(); }

  // 取底层构造管理请求所用的集群标识，不依赖路由是否已经就绪。
  String clusterId() const final { return client_->clusterId(); }

  // Repeat the default argument: defaults are not inherited through virtual overrides, and
  // some call sites hold the concrete CommonMgmtdClient type.
  // 显式刷新走主节点路径，调用方等待协程时才开始处理刷新请求。
  CoTryTask<void> refreshRoutingInfo(bool force, std::string_view reason = "manual", bool async = false) final {
    // 透传强制标志和统计来源，异步模式只尝试调度，默认模式等待队列返回刷新结果。
    return client_->refreshRoutingInfo(force, reason, async);
  }

  // 将监听器注册到该客户端共用的名称表，各角色使用同一实例时也会发生重名冲突。
  bool addRoutingInfoListener(String name, ICommonMgmtdClient::RoutingInfoListener listener) final {
    // 转移名称和回调，底层持写锁尝试插入，返回值表示是否新增了条目。
    return client_->addRoutingInfoListener(std::move(name), std::move(listener));
  }

  // 底层持写锁按名称查找并删除，须等持读锁进行的通知结束才能修改监听表。
  bool removeRoutingInfoListener(std::string_view name) final { return client_->removeRoutingInfoListener(name); }

  // 将会话枚举交给管理服务，元数据服务检查续期时可选择精简响应。
  CoTryTask<mgmtd::ListClientSessionsRsp> listClientSessions(bool onlyHeartbeats = false) final {
    // onlyHeartbeats 为真时服务端逐分片只拷贝客户端标识和续期时间，默认还返回会话详情及引用标签。
    return client_->listClientSessions(onlyHeartbeats);
  }

  // 按节点类型查询配置，保留外层错误与内层配置缺失两种结果。
  CoTryTask<std::optional<flat::ConfigInfo>> getConfig(flat::NodeType nodeType,
                                                       flat::ConfigVersion version,
                                                       bool exactVersion = false) final {
    // 服务端先拒绝超前版本，再按精确标志查指定版本或仅在有更新时给出最新版。
    return client_->getConfig(nodeType, version, exactVersion);
  }

  // 用调用方提供的通用标识查标签，例如挂载端传入物理主机名。
  CoTryTask<std::vector<flat::TagPair>> getUniversalTags(const String &universalId) final {
    // 底层等待管理请求并提取标签列表，未命中返回空列表，调用失败则传回错误。
    return client_->getUniversalTags(universalId);
  }

  // 直接返回按节点类型名称索引的最新版本表，查询本身不下载配置正文。
  CoTryTask<RHStringHashMap<flat::ConfigVersion>> getConfigVersions() final { return client_->getConfigVersions(); }

  // 按客户端标识查询会话详情，供调用方区分会话缺失和查询失败。
  CoTryTask<mgmtd::GetClientSessionRsp> getClientSession(const String &clientId) final {
    // 保留完整响应，使调用方还能读取管理服务引导状态及会话引用的标签。
    return client_->getClientSession(clientId);
  }

 protected:
  // 派生类的角色专用请求也经此实例发出，与公共接口共用工作队列、路由和监听器。
  std::shared_ptr<MgmtdClient> client_;
};
}  // namespace hf3fs::client
