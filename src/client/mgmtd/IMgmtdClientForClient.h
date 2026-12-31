#pragma once

#include "ICommonMgmtdClient.h"
#include "fbs/mgmtd/ClientSessionData.h"

namespace hf3fs::client {
// FUSE 等客户端沿用公共路由接口，另通过会话续期向管理节点报告存活和配置状态。
class IMgmtdClientForClient : public ICommonMgmtdClient {
 public:
  // 首次调用可建立会话，后续调用续期，版本过旧时本次仍报错，修正后的版本留给下次请求。
  virtual CoTryTask<void> extendClientSession() = 0;

  // 回调依次接收配置正文和含版本、描述的更新说明，返回错误会保留原配置版本供下次续期再取。
  using ConfigListener = std::function<hf3fs::Result<hf3fs::Void>(const String &, const String &)>;
  // 注册续期应答的配置消费者，未注册时底层丢弃正文但仍推进已知配置版本。
  virtual void setConfigListener(ConfigListener listener) = 0;

  // 把构造续期请求所需的身份和会话属性放在同一份快照中，版本计数由底层维护。
  struct ClientSessionPayload {
    // 管理节点以此键查找会话，FUSE 使用随机客户端标识的十六进制 UUID。
    String clientId;
    // 默认按普通客户端选择配置，挂载进程需显式传入 FUSE 类型。
    flat::NodeType nodeType = flat::NodeType::CLIENT;
    // 包含通用标签查询键、描述、服务组和发布版本，同一会话续期时管理节点会核对这些属性。
    flat::ClientSessionData data;
    // 构造续期请求时填入用户字段，FUSE 初始化路径传入默认用户信息。
    flat::UserInfo userInfo;
  };

  // 在首次续期前提供快照，底层只在尚无请求或 clientId、data 变化时重新构造请求。
  virtual void setClientSessionPayload(ClientSessionPayload payload) = 0;
};
}  // namespace hf3fs::client
