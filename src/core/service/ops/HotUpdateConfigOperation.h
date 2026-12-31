#pragma once

#include "common/app/ApplicationBase.h"
#include "core/service/ConfigAdminAuth.h"
#include "core/utils/ServiceOperation.h"
#include "fbs/core/service/Rpc.h"

namespace hf3fs::core {

// CoreService 单独为热更新传入鉴权器和调用上下文，授权通过后才允许改动本进程配置。
struct HotUpdateConfigOperation : ServiceOperationWithMetric<"CoreService", "HotUpdateConfig", "op"> {
  // userInfo 供身份校验使用，update 和 render 决定随后应用的配置文本。
  HotUpdateConfigReq req;

  // 操作持有整份请求，鉴权协程挂起期间仍可引用其中的用户信息。
  explicit HotUpdateConfigOperation(HotUpdateConfigReq r)
      : req(std::move(r)) {}

  // 通用起止日志只用操作名和请求编号标识更新，鉴权器另行记录已验证的身份。
  String toStringImpl() const final { return "HotUpdateConfig"; }

  // 先异步校验调用方，再同步执行本地更新，等待鉴权期间不占用应用配置锁。
  CoTryTask<HotUpdateConfigRsp> handle(ConfigAdminAuth &auth, serde::CallContext &ctx) {
    // 鉴权器从 ctx 取对端地址和剩余时间，名额耗尽、取消、超时或身份校验失败均在写配置前返回。
    CO_RETURN_ON_ERROR(co_await auth.authorize(req, ctx));
    // 应用层在 appMutex 下按 render 决定是否先渲染 update，再按热更新规则在副本上验证后写入当前配置。
    auto res = ApplicationBase::hotUpdateConfig(req.update, req.render);
    // 应用或配置缺失、渲染失败或预校验失败时透传错误，应用层不会调用 onConfigUpdated。
    CO_RETURN_ON_ERROR(res);
    // 返回空响应时本地状态已重算且更新回调已返回，响应不承诺配置已持久化或分发到其他节点。
    co_return HotUpdateConfigRsp::create();
  }
};

}  // namespace hf3fs::core
