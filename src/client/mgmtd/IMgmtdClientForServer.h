#pragma once

#include <functional>

#include "ICommonMgmtdClient.h"
#include "common/utils/Duration.h"
#include "fbs/mgmtd/Rpc.h"

namespace hf3fs::client {
// 存储、元数据等服务节点在公共路由能力之外，通过心跳上报节点状态并接收配置。
class IMgmtdClientForServer : public ICommonMgmtdClient {
 public:
  // manual calls
  // 等待本次心跳的应答或错误，成功时先重置心跳计时再唤醒等待者，路由变化需另行刷新确认。
  virtual CoTryTask<mgmtd::HeartbeatRsp> heartbeat() = 0;

  // 只返回入队结果，队列未启动或已关闭时返回 kExit，队列已满时返回 kWorkQueueFull。
  virtual Result<Void> triggerHeartbeat() = 0;

  // must set before any manual or auto heartbeat
  // 首次组装心跳时从应用信息初始化节点身份，此后复用已建好的心跳对象。
  virtual void setAppInfoForHeartbeat(flat::AppInfo info) = 0;

  // return whether this configuration change is succeeded
  // 回调接收正文和版本号字符串，返回错误时保留旧配置版本供后续再取，心跳本身仍算成功。
  using ConfigListener = std::function<hf3fs::Result<hf3fs::Void>(const String &, const String &)>;
  // 安装服务端配置回调，未安装时心跳仍会推进配置版本并丢弃正文。
  virtual void setConfigListener(ConfigListener listener) = 0;

  // 在构造请求时同步读取本地配置状态，供管理节点区分配置版本和应用状态。
  using ConfigStatusGetter = std::function<ConfigStatus()>;
  // 用服务自身的状态读取函数替换默认的 ApplicationBase 查询。
  virtual void setConfigStatusGetter(ConfigStatusGetter getter) = 0;

  // 各服务共用心跳外层字段，具体载荷由节点类型决定，例如存储节点携带目标状态。
  using HeartbeatPayload = flat::HeartbeatInfo::Payload;
  // 首次发送前必须提供载荷，后续更新供下一次组装心跳时读取。
  virtual void updateHeartbeatPayload(HeartbeatPayload payload) = 0;

  // Called synchronously before the client fail-stops after a prolonged period without a
  // successful heartbeat. The callback is invoked at most once until a heartbeat succeeds.
  // Keep new optional virtual methods at the end so existing method slots stay stable.
  // 从启动周期任务或最近一次心跳成功起计时，达到非零阈值时传入已过时长和阈值，连续超限只报告一次。
  using HeartbeatFailureCallback = std::function<void(Duration elapsed, Duration threshold)>;
  // 未接入失败通知的实现可沿用空操作，注册本身不会触发回调。
  virtual void setHeartbeatFailureCallback(HeartbeatFailureCallback) {}

  // 存储服务传入用户信息和剩余时间预算，成功时取可写管理员令牌持有者的 UID，不能直接采信请求中的 UID。
  virtual CoTryTask<mgmtd::ValidateStorageAdminRsp> validateStorageAdmin(const flat::UserInfo &, Duration) {
    // 默认实现明确返回未实现错误，调用方不能据此放行管理操作。
    co_return makeError(StatusCode::kNotImplemented, "Storage admin validation is not implemented");
  }

  // Schedule a conditional refresh and return immediately. Overlaps share the pending async refresh.
  // 按已有路由版本异步查询变化，原因用于记录触发来源，返回成功不保证已经换入新快照。
  virtual Result<Void> triggerRoutingInfoRefresh(std::string_view reason) = 0;
};
}  // namespace hf3fs::client
