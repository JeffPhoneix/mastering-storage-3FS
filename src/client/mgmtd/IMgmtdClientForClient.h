#pragma once

#include "ICommonMgmtdClient.h"
#include "fbs/mgmtd/ClientSessionData.h"

namespace hf3fs::client {
// FUSE 等客户端沿用公共路由接口，另通过会话续期向管理节点报告存活和配置状态。
class IMgmtdClientForClient : public ICommonMgmtdClient {
 public:
  // 首次续期建立会话，后续序号须严格递增，序号过旧时本次返回错误，校正值留给下次续期。
  virtual CoTryTask<void> extendClientSession() = 0;

  // 回调接收配置正文和含版本、描述的更新说明，返回错误只保留旧配置版本，已成功的续期仍推进会话序号。
  using ConfigListener = std::function<hf3fs::Result<hf3fs::Void>(const String &, const String &)>;
  // 注册续期应答的配置消费者，未注册时底层丢弃正文但仍推进已知配置版本。
  virtual void setConfigListener(ConfigListener listener) = 0;

  // 把构造续期请求所需的身份和会话属性放在同一份快照中，版本计数由底层维护。
  struct ClientSessionPayload {
    // 会话键不能为空，开启 only_accept_client_uuid 时还须能解析为十六进制 UUID。
    String clientId;
    // 管理端按类型选择配置，FUSE 挂载时显式指定 FUSE，已有会话续期时须保持原类型。
    flat::NodeType nodeType = flat::NodeType::CLIENT;
    // 包含通用标签查询键、描述、服务组和发布版本，同一会话续期时管理节点会核对这些属性。
    flat::ClientSessionData data;
    // 构造续期请求时填入用户字段，FUSE 初始化路径传入默认用户信息。
    flat::UserInfo userInfo;
  };

  // 首次续期前须提供快照，此后仅改 nodeType 或 userInfo 不会重建请求，续期仍沿用原值。
  virtual void setClientSessionPayload(ClientSessionPayload payload) = 0;
};
}  // namespace hf3fs::client
