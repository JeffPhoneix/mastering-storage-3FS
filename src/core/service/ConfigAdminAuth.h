#pragma once

#include <functional>
#include <memory>
#include <variant>

#include "common/app/NodeId.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Semaphore.h"
#include "core/service/RegisteredPeer.h"
#include "fbs/core/user/User.h"

namespace hf3fs::serde {
// 鉴权借用当前调用上下文读取连接来源和请求剩余时间。
class CallContext;
}

namespace hf3fs::core {

// 热更新操作保留完整请求，鉴权时借用其中的用户信息和待审计内容。
struct HotUpdateConfigReq;

// 两种 Core 服务都在修改配置前通过此对象限制并发并核验调用身份。
class ConfigAdminAuth {
 public:
  // 节点路径返回登记的节点号，令牌路径返回令牌所有者的用户号，审计时按类型区分。
  using Identity = std::variant<flat::NodeId, flat::Uid>;
  // 校验器接收连接源 IPv4、请求携带的用户信息和可用时长，异步返回可信身份或错误。
  using Validator = std::function<CoTryTask<Identity>(uint32_t peerIP, const flat::UserInfo &, Duration)>;

  // 服务构造时注入校验策略，管理节点可直接查控制库，其他节点可借助管理客户端。
  explicit ConfigAdminAuth(Validator validate)
      // 将校验器移入实例，后续请求无需重新绑定管理客户端或管理节点操作对象。
      : validate_(std::move(validate)) {}

  // 只有校验成功且请求仍有效才允许调用方进入更新步骤，失败直接返回对应状态。
  CoTryTask<void> authorize(const HotUpdateConfigReq &req, serde::CallContext &ctx);

 private:
  // 保存服务注册时传入的回调及其捕获对象，供各次热更新复用。
  Validator validate_;
  // 每个鉴权实例最多容纳十六个在途校验，名额不覆盖后续配置写入。
  Semaphore slots_{16};
};

// 使用管理客户端的当前路由识别服务节点，未命中时再向管理服务验证令牌。
template <typename Client>
CoTryTask<ConfigAdminAuth::Identity> validateConfigAdmin(std::shared_ptr<Client> client,
                                                         uint32_t peerIP,
                                                         const flat::UserInfo &user,
                                                         Duration budget) {
  // 缺少连接源地址或客户端时无法比对登记端点，仍需走下面的令牌检查。
  if (peerIP && client) {
    // 持有本次读取的路由快照，查找期间无需主动刷新路由。
    auto routing = client->getRoutingInfo();
    // 路由包装对象和内部节点表都已就绪时才能按地址查找。
    if (routing && routing->raw()) {
      // 只有符合配置管理条件的服务节点才能凭登记地址通过校验。
      if (auto nodeId = findRegisteredServicePeer(peerIP, *routing->raw()))
        // 直接返回匹配的路由节点号，此路径无需请求提供令牌。
        co_return ConfigAdminAuth::Identity(*nodeId);
    }
  }
  // 未取得节点身份时，请求自报的用户号不能单独证明管理权限。
  if (user.token.empty()) {
    // 在发起远程调用前报告凭据缺失，即使客户端也不可用仍先返回此错误。
    co_return makeError(StatusCode::kAuthenticationFail, "Hot config updates require an administrator token");
  }
  // 已有令牌却没有验证通道时报告连接失败，不能据此确认令牌有效。
  if (!client) co_return makeError(RPCCode::kConnectFailed, "Mgmtd client unavailable for config authentication");
  // 等待管理服务在给定时限内核验令牌所有者的管理员身份和写权限。
  auto result = co_await client->validateStorageAdmin(user, budget);
  // 保留管理服务的拒绝原因或通信错误，避免从失败响应读取用户号。
  CO_RETURN_ON_ERROR(result);
  // 返回管理服务查得的所有者，供外层在审计日志中与自报用户号分开记录。
  co_return ConfigAdminAuth::Identity(result->uid);
}

// 将共享的管理客户端适配为服务构造函数接收的异步校验器。
template <typename Client>
ConfigAdminAuth::Validator configAdminValidator(std::shared_ptr<Client> client) {
  // 把客户端所有权移入闭包，注册函数返回后仍可接受新的鉴权请求。
  return [client = std::move(client)](uint32_t peerIP, const flat::UserInfo &user, Duration budget) {
    // 按值传递共享指针，让本次协程在等待远程结果期间也持有客户端。
    return validateConfigAdmin(client, peerIP, user, budget);
  };
}

}  // namespace hf3fs::core
