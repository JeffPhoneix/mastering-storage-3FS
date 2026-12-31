#pragma once

#include "common/app/ApplicationBase.h"
#include "core/service/ConfigAdminAuth.h"
#include "core/utils/ServiceOperation.h"
#include "fbs/core/service/Rpc.h"

namespace hf3fs::core {

// CoreService 单独为热更新传入鉴权器和调用上下文，授权通过后才允许改动本进程配置。
struct HotUpdateConfigOperation : ServiceOperationWithMetric<"CoreService", "HotUpdateConfig", "op"> {
  // userInfo 交给鉴权器，update 默认按原文解析，render 为真时才先展开模板。
  HotUpdateConfigReq req;

  // 操作持有整份请求，鉴权协程挂起期间仍可引用其中的用户信息。
  explicit HotUpdateConfigOperation(HotUpdateConfigReq r)
      : req(std::move(r)) {}

  // 通用起止日志只用操作名和请求编号标识更新，鉴权器另行记录已验证的身份。
  String toStringImpl() const final { return "HotUpdateConfig"; }

  // 先异步校验调用方，再同步执行本地更新，等待鉴权期间不占用应用配置锁。
  CoTryTask<HotUpdateConfigRsp> handle(ConfigAdminAuth &auth, serde::CallContext &ctx) {
    // 鉴权名额用尽立即拒绝，等待校验返回后再检查取消和时限，鉴权预算最多五秒，不涵盖后续写入。
    CO_RETURN_ON_ERROR(co_await auth.authorize(req, ctx));
    // 鉴权期间其他更新可能先完成，应用层取得 appMutex 后才以当时的配置为基准，在副本上验证再写回。
    // 此入口不检查推送开关 configPushable，仍按字段的热更新规则决定哪些值能改变。
    auto res = ApplicationBase::hotUpdateConfig(req.update, req.render);
    // 应用或配置缺失、渲染失败或预校验失败时跳过 onConfigUpdated，直接返回错误，不在此重试。
    CO_RETURN_ON_ERROR(res);
    // 本地更新和回调已返回，即使按原模板复查得到 DIRTY 或 FAILED，热更新仍返回成功。
    // 两阶段应用的快照写入失败只记日志，空响应不能证明配置已落盘。
    co_return HotUpdateConfigRsp::create();
  }
};

}  // namespace hf3fs::core
