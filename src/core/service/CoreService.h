#pragma once

#include "common/serde/CallContext.h"
#include "core/service/ConfigAdminAuth.h"
#include "fbs/core/service/CoreServiceBase.h"

namespace hf3fs::core {
// 通过 ApplicationBase 的静态入口访问全局应用，StorageServer 未提供应用指针时注册此实现。
class CoreService : public serde::ServiceWrapper<CoreService, CoreServiceBase> {
 public:
  // 注册时注入校验回调，存储服务在每次调用时才加载管理客户端。
  explicit CoreService(ConfigAdminAuth::Validator validate)
      // 将回调交给服务成员持有，使同一实例的热更新请求共用鉴权名额。
      : configAdminAuth_(std::move(validate)) {}

// 为清单中每个方法声明协程入口，借用调用上下文和解码后的请求并返回对应响应或错误。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(svc, name, Name, id, reqtype, rsptype) \
  CoTryTask<rsptype> name(serde::CallContext &ctx, const reqtype &req);

// 与协议端展开同一份六方法清单，保持声明中的请求和响应类型一致。
#include "fbs/core/service/CoreServiceDef.h"

 private:
  // 仅热更新操作使用此鉴权器，关机入口依赖框架对管理方法的访问检查。
  ConfigAdminAuth configAdminAuth_;
};
}  // namespace hf3fs::core
