#pragma once

#include "common/app/ApplicationBase.h"
#include "common/app/ConfigManager.h"
#include "common/serde/CallContext.h"
#include "core/service/ConfigAdminAuth.h"
#include "fbs/core/service/CoreServiceBase.h"

namespace hf3fs::core {
// 服务端有应用实例时注册此 Core 服务，让管理 RPC 和配置监听器共用该实例的配置状态。
class NewCoreService : public serde::ServiceWrapper<NewCoreService, CoreServiceBase> {
 public:
  // 调用方须保持应用及其配置有效，热更新所需的身份校验由各服务端注入。
  NewCoreService(ApplicationBase *app, ConfigAdminAuth::Validator validate)
      // 保存服务启动时传入的应用地址，后续读写都指向这个实例。
      : app_(app),
        // 将校验回调移交给鉴权对象，等收到热更新请求时再调用。
        configAdminAuth_(std::move(validate)) {
    // 缺少应用时立即终止，避免下一步通过空指针查询配置。
    XLOGF_IF(FATAL, app == nullptr, "invalid app ptr");
    // 构造时就要求配置已就绪，后续更新路径会直接解引用它。
    XLOGF_IF(FATAL, app->getConfig() == nullptr, "invalid app config ptr");
  }

  // 接收下发的模板和更新说明，已注册的心跳监听器据此结果决定是否推进配置版本。
  Result<Void> updateConfig(const String &configContent, const String &configDesc);

  // 按当前应用的热更新规则预检模板，说明仅用于日志，成功也不会应用配置。
  Result<Void> validateConfig(const String &configContent, const String &configDesc);

  // 供心跳等调用方读取配置与预期值的比对状态，最近一次推送的结果需另查记录。
  ConfigStatus getConfigStatus() {
    // 与推送和管理热更新共用实例锁，等状态重算和应用回调结束后再取值。
    auto lock = std::unique_lock(appMutex_);
    // 按值返回，离开作用域后调用方无需继续持锁。
    return cm_.configStatus;
  }

// 按 Core 协议为各方法声明协程入口，框架传入调用上下文和已解码请求。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(svc, name, Name, id, reqtype, rsptype) \
  CoTryTask<rsptype> name(serde::CallContext &ctx, const reqtype &req);

// 协议将回显、查询、渲染和记录读取列为只读方法，将热更新和关停列为管理方法。
#include "fbs/core/service/CoreServiceDef.h"

 private:
  // 应用由外部持有，服务只借用它来获取配置、渲染参数和更新回调。
  ApplicationBase *app_ = nullptr;
  // 同一服务的热更新请求共用鉴权回调和 16 个并发校验名额。
  ConfigAdminAuth configAdminAuth_;
  // 串行化本实例经由服务进行的配置读写和记录访问，鉴权等待留在锁外。
  std::mutex appMutex_;
  // 保存最近的推送记录、用于比对的模板和初始为 NORMAL 的状态，实际配置由应用持有。
  app::ConfigManager cm_;
};
}  // namespace hf3fs::core
