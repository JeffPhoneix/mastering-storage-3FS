#include "NewCoreService.h"

#include "common/utils/RenderConfig.h"
#include "common/utils/suicide.h"
#include "fbs/core/service/Rpc.h"

namespace hf3fs::core {

// 处理管理端下发的配置，返回本节点的应用结果，由上游决定是否确认新版本。
Result<Void> NewCoreService::updateConfig(const String &configContent, const String &configDesc) {
  // 从检查推送开关到通知应用一直持锁，避免管理热更新插入配置写入和状态记录之间。
  auto lock = std::unique_lock(appMutex_);
  // 两阶段应用指定了配置文件或启用本地配置时会拒绝推送。
  if (!app_->configPushable()) {
    XLOGF(WARN,
          "Update config ignored: this app declares that its config is not hotupdatable. desc: {}\nConfig content:\n{}",
          configDesc,
          configContent);
    // 用专门的错误码向监听器区分主动拒收与模板解析失败。
    Result<Void> error = makeError(StatusCode::kCannotPushConfig);
    // 此分支绕过配置管理器的更新流程，需主动记下拒收时间、错误和本次说明。
    cm_.updateConfigRecord(error.error(), configDesc);
    // 保留当前配置和比对状态，心跳监听器返回失败后旧版本仍可收到后续下发。
    return error;
  }
  // 管理器按节点信息渲染模板，热更新后再应用环境覆盖，记录结果并在成功时重算状态。
  auto res = cm_.updateConfig(configContent, configDesc, *app_->getConfig(), app_->info());
  // 环境覆盖失败时前一步可能已改动配置，此处不回滚，只有整体成功才通知应用。
  if (res) {
    // 两阶段应用会按配置选择是否导出快照，导出失败只记日志。
    app_->onConfigUpdated();
  }
  // 比对发现差异记为 DIRTY，重建预期配置失败记为 FAILED，两者都不改变本次更新的成功结果。
  return res;
}

// 供管理服务注册的校验回调预演一次更新，不改动推送记录或配置状态。
Result<Void> NewCoreService::validateConfig(const String &configContent, const String &configDesc) {
  // 让模板渲染和副本校验处在同一临界区，防止其他更新中途改变校验基准。
  auto lock = std::unique_lock(appMutex_);
  // 以当前运行配置为基准，保留模板未指定的配置项。
  auto *cfg = app_->getConfig();
  // 使用与实际推送相同的节点信息展开模板，更新说明只用于定位日志。
  auto renderRes = hf3fs::renderConfig(configContent, app_->info());
  // 模板展开失败时尚无可供配置解析器检查的文本。
  if (renderRes.hasError()) {
    XLOGF(ERR,
          "Validate config failed at rendering: {}. desc: {}\nConfig content:\n{}",
          renderRes.error(),
          configDesc,
          configContent);
    // 把渲染错误原样交还调用方，跳过副本校验。
    RETURN_ERROR(renderRes);
  }
  // 单参数重载默认按热更新处理，validateUpdate 只在克隆配置上试用渲染结果。
  auto validateRes = cfg->validateUpdate(std::string_view(*renderRes));
  // 渲染成功后仍可能遇到 TOML 解析或配置项校验错误。
  if (validateRes.hasError()) {
    XLOGF(ERR,
          "Validate config failed at validating: {}. desc: {}\nConfig content:\n{}\nRendered content:\n{}",
          validateRes.error(),
          configDesc,
          configContent,
          *renderRes);
    // 返回配置层的具体错误，丢弃试用副本。
    RETURN_ERROR(validateRes);
  }
  XLOGF(INFO,
        "Validate config succeeded. desc: {}\nConfig content:\n{}\nRendered content:\n{}",
        configDesc,
        configContent,
        *renderRes);
  // 预检通过只说明副本可接受该更新，未检查推送开关或应用环境覆盖。
  return Void{};
}

// 为 Core 调用方提供不依赖应用配置的回显入口。
CoTryTask<EchoRsp> NewCoreService::echo(serde::CallContext &ctx, const EchoReq &req) {
  // 请求与响应均为 EchoMessage，直接回传请求中的字符串。
  co_return req;  //
}

// 读取节点当前生效的配置，调用方可指定单项或整个配置段。
CoTryTask<GetConfigRsp> NewCoreService::getConfig(serde::CallContext &ctx, const GetConfigReq &req) {
  // 持锁至响应构造完毕，避免导出多项配置时混入同一服务的另一次更新。
  auto lock = std::unique_lock(appMutex_);
  // 从应用读取运行值，包含管理热更新产生的改动。
  auto cfg = app_->getConfig();
  // 空键导出全表，非空键按点号逐层查找子段和末级配置项。
  auto toml = cfg->toToml(req.configKey);
  // 路径缺失时返回 kConfigKeyNotFound，避免把查找失败表示成空配置。
  CO_RETURN_ON_ERROR(toml);
  // 用请求内的临时流收集选中部分的 TOML 文本。
  std::stringstream ss;
  // 只关闭缩进，保留 TOML 格式化器的其余默认选项。
  ss << toml::toml_formatter(*toml, toml::toml_formatter::default_flags & ~toml::format_flags::indentation);
  // 将生成的字符串装入响应，调用方无需持有应用配置或临时流。
  co_return GetConfigRsp::create(ss.str());
}

// 为管理端预览模板，分别报告模板渲染结果和可选的更新试验结果。
CoTryTask<RenderConfigRsp> NewCoreService::renderConfig(serde::CallContext &ctx, const RenderConfigReq &req) {
  // 渲染、克隆和试更新期间保持实例锁，保证预览基于一次连续的配置读取。
  auto lock = std::unique_lock(appMutex_);
  // 捕获当前应用并立即执行，外层结果表示能否生成文本，内层结果表示试更新是否通过。
  auto res = [globalApp = app_](const String &configContent,
                                bool testUpdate,
                                bool isHotUpdate) -> Result<std::pair<String, Result<String>>> {
    // 构造时已要求应用非空，这里仍在读取节点信息前检查捕获的指针。
    if (!globalApp) {
      // 缺少应用时以外层错误结束，无法提供本节点的渲染结果。
      return makeError(StatusCode::kNoApplication);
    }
    // 用目标应用的节点标识、标签等参数展开请求中的配置模板。
    auto renderRes = hf3fs::renderConfig(configContent, globalApp->info());
    // 渲染失败时不再尝试解析配置，直接返回外层错误。
    RETURN_ON_ERROR(renderRes);
    // 调用方只要模板展开结果时，跳过配置克隆和更新校验。
    if (!testUpdate) {
      // 以成功的空串占位，响应中的更新后配置留空。
      return std::make_pair(std::move(*renderRes), Result<String>(""));
    }
    // 试更新从应用现有配置开始，即使指定冷更新也沿用这一基准。
    auto cfg = globalApp->getConfig();
    // clonePtr 在配置自身的锁下复制当前值，试写只改这个局部副本。
    auto newCfg = cfg->clonePtr();
    // 热更新时改动不支持热改的普通项会失败，冷更新时仍须通过类型和值校验。
    auto updateRes = newCfg->atomicallyUpdate(std::string_view(*renderRes), isHotUpdate);
    // 试写失败时渲染文本仍然有效，调用方可据此定位配置错误。
    if (updateRes.hasError()) {
      // 把错误放进内层结果，保留已渲染的文本供响应使用。
      return std::make_pair(std::move(*renderRes), Result<String>(makeError(updateRes.error())));
    } else {
      // 将试写后的完整副本序列化，便于调用方查看合并后的配置。
      return std::make_pair(std::move(*renderRes), Result<String>(newCfg->toString()));
    }
  // testUpdate 和 isHotUpdate 在协议中均默认为真，默认预览会检查热更新限制。
  }(req.configTemplate, req.testUpdate, req.isHotUpdate);

  // 仅将应用缺失或渲染失败作为整个 RPC 的错误返回。
  CO_RETURN_ON_ERROR(res);

  // 拆开模板文本和试写结果，分别填入协议的渲染字段与更新字段。
  auto &[content, updateRes] = *res;
  // 未要求试写和试写通过都会进入成功分支。
  if (updateRes) {
    // 返回成功状态和更新后文本，未试写时该文本为空。
    co_return RenderConfigRsp::create(std::move(content), Status(StatusCode::kOK), std::move(*updateRes));
  } else {
    // 通过 updateStatus 交付试写错误，保留渲染文本并让更新后文本取默认空值。
    co_return RenderConfigRsp::create(std::move(content), std::move(updateRes.error()));
  }
}

// 直接热改本节点的运行配置，此入口不检查管理端推送开关，也不推进心跳版本。
CoTryTask<HotUpdateConfigRsp> NewCoreService::hotUpdateConfig(serde::CallContext &ctx, const HotUpdateConfigReq &req) {
  // 在锁外等待身份校验，鉴权使用请求中的用户信息和上下文中的对端及剩余时间，失败即返回。
  CO_RETURN_ON_ERROR(co_await configAdminAuth_.authorize(req, ctx));
  // 鉴权通过后才与推送和读取互斥，等待鉴权期间已完成的更新会成为本次修改的基准。
  auto lock = std::unique_lock(appMutex_);
  // 按 render 决定是否先展开模板，热改成功后沿用原推送模板重算状态，不覆盖推送记录。
  auto res = cm_.hotUpdateConfig(req.update, req.render, *app_->getConfig(), app_->info());
  // 渲染或配置更新失败时跳过应用回调。
  if (res) {
    // 在释放实例锁之前通知应用，使回调读取到本次更新后的配置。
    app_->onConfigUpdated();
  }
  // 将管理器错误返回给发起热更新的客户端，此处不自动重试。
  CO_RETURN_ON_ERROR(res);
  // 空响应表示本地更新及回调已返回，不保证快照已写入文件。
  co_return HotUpdateConfigRsp::create();
}

// 查询本实例最后一次推送尝试，包括拒收和应用失败，直接热改不会替换这条记录。
CoTryTask<GetLastConfigUpdateRecordRsp> NewCoreService::getLastConfigUpdateRecord(
    serde::CallContext &ctx,
    const GetLastConfigUpdateRecordReq &req) {
  // 与写入记录的推送路径互斥，确保时间、说明和结果来自同一次尝试。
  auto lock = std::unique_lock(appMutex_);
  // 复制可选记录给调用方，从未收到推送时返回空值，管理命令将其显示为 N/A。
  co_return GetLastConfigUpdateRecordRsp::create(cm_.lastConfigUpdateRecord);
}

// Core 管理方法通过向当前进程发信号请求关停。
CoTryTask<ShutdownRsp> NewCoreService::shutdown(serde::CallContext &ctx, const ShutdownReq &req) {
  // 默认发送 SIGTERM，关闭优雅退出选项则发送 SIGKILL，发信号失败时返回 kUnknown。
  CO_RETURN_ON_ERROR(suicide(req.graceful));
  // 进程仍能执行时才可构造响应，信号发送成功不保证客户端能收到回包。
  co_return ShutdownRsp::create();
}

}  // namespace hf3fs::core
