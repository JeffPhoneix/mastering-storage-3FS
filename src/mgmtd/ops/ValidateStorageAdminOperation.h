#pragma once

#include "core/service/ConfigAdminAuth.h"
#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// Local Core authorization. Every mgmtd replica can read the committed node registry.
// 供本机 Core 热更新在给定预算内按对端 IP 查注册节点，未确认时改验用户令牌，返回节点号或用户号。
CoTryTask<core::ConfigAdminAuth::Identity> authorizeConfigUpdate(MgmtdState &state,
                                                                 uint32_t peerIP,
                                                                 const flat::UserInfo &user,
                                                                 Duration budget);

// 为存储管理和远端配置鉴权提供跨副本可用的管理员令牌校验入口。
struct ValidateStorageAdminOperation : core::ServiceOperationWithMetric<"MgmtdService", "ValidateStorageAdmin", "op"> {
  // 请求提供集群和用户凭据，最终身份从令牌及用户记录确定。
  ValidateStorageAdminReq req;

  // 接管请求使令牌在只读事务重试和取消收尾期间保持有效。
  explicit ValidateStorageAdminOperation(ValidateStorageAdminReq request)
      : req(std::move(request)) {}

  // 使用固定操作摘要，避免将请求中的令牌拼入操作日志。
  String toStringImpl() const final { return "ValidateStorageAdmin"; }
  // 仅在令牌有效、可写且用户为管理员时返回其真实用户号。
  CoTryTask<ValidateStorageAdminRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
