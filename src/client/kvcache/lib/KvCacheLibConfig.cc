#include "KvCacheLibConfig.h"

#include <folly/logging/xlog.h>
#include <sstream>

#include "common/utils/RenderConfig.h"

namespace hf3fs::kvcache::lib {

namespace {
// createFromMgmtd 的引导配置和运行配置都要保留周期续租，后续版本随续租响应下发。
hf3fs::Result<hf3fs::Void> validateSessionClient(const client::MgmtdClientForClient::Config &mgmtd) {
  // 自动续租关闭或间隔非正都会使周期续租失去必要条件。
  if (!mgmtd.enable_auto_extend_client_session() || mgmtd.auto_extend_client_session_interval() <= 0_s) {
    // 拒绝这一版，避免客户端启动后无法再从续租响应取得新配置。
    return makeError(StatusCode::kConfigValidateFailed, "Mgmtd config requires periodic client session renewal");
  }
  // 客户端用会话续租维持在线状态，须关闭服务端自动心跳并把心跳超时设为零。
  if (mgmtd.enable_auto_heartbeat() || mgmtd.longest_heartbeat_free_interval() != 0_s) {
    // 超时间隔即使为负也不满足此处的零值要求。
    return makeError(StatusCode::kConfigValidateFailed, "KvCacheLib uses client sessions, not server heartbeats");
  }
  // 两组条件都满足后，允许配置框架继续应用候选值。
  return Void{};
}

/// The sections the launcher shares with the runtime config, [client] and [mgmtd], as a TOML document with all their
/// values, defaults included. The launcher's other sections are not runtime keys.
// 只导出两种配置共有的段，避免把运行配置不认识的本地启动项带过去。
std::string sharedLauncherSections(const KvCacheLauncherConfig &launcher) {
  // 用独立的顶层表承载共享段，不修改已加载的引导配置。
  toml::table shared;
  // 展开网络配置的默认值，使未在远端指定的连接参数也有初值。
  shared.insert("client", launcher.client().toToml());
  // 一并复制管理服务地址和续租设置，供长期管理客户端继承。
  shared.insert("mgmtd", launcher.mgmtd().toToml());
  // 序列化为运行配置可直接按冷启动方式加载的 TOML。
  return config::tomlToString(shared);
}
}  // namespace

// 加载本地引导文件时检查会话约束，失败会在连接 mgmtd 前返回。
hf3fs::Result<hf3fs::Void> KvCacheLauncherConfig::overallValidate() const { return validateSessionClient(mgmtd()); }

// 校验远端内容与现有配置合并后的结果，防止后续版本中断续租。
hf3fs::Result<hf3fs::Void> KvCacheRuntimeConfig::overallValidate() const { return validateSessionClient(mgmtd()); }

// 将模板渲染后的整份配置拆成库参数和应用可单独解析的文本。
hf3fs::Result<SplitRuntimeConfig> splitRuntimeConfig(std::string_view rendered) {
  // 保留可修改的解析树，取出应用表后还要从树中删除对应节点。
  toml::table table;
  try {
    // 先解析完整文档，应用自定义部分也必须符合 TOML 语法。
    table = toml::parse(rendered);
  // 将 TOML 语法异常转成更新器可缓存的解析错误。
  } catch (const toml::parse_error &e) {
    std::stringstream ss;
    // 保留解析器给出的位置和原因，供调用方定位发布内容中的错误。
    ss << e;
    // 以配置解析错误结束本次拆分，尚未改动任何已生效的参数。
    return makeError(StatusCode::kConfigParseError, ss.str());
  }
  // 只查找顶层 app，其他段内的同名键仍归原段处理。
  auto *app = table.get("app");
  // 没有应用表时无需重新序列化运行参数。
  if (app == nullptr) {
    // Passed on unchanged, so configs without [app] are parsed exactly as before.
    // 保留渲染原文并返回空应用文本，本版成功后会清除旧应用表。
    return SplitRuntimeConfig{.runtime = std::string(rendered), .app = {}};
  }
  // 存在 app 时要求它是表，标量或数组无法作为独立的配置段交付。
  if (!app->is_table()) {
    // 类型错误会拒绝整份更新，避免仅应用其中的库参数。
    return makeError(StatusCode::kConfigInvalidType, "app must be a table");
  }
  // `app = { ... }` is a valid inline table, which would serialize as `{ ... }`: write its keys at the top level.
  // 取消内联表格式，让应用直接从文档顶层读取各键。
  app->as_table()->is_inline(false);
  // 在删除节点前先把应用表序列化到独立字符串，避免继续引用已删除的节点。
  SplitRuntimeConfig split{.runtime = {}, .app = config::tomlToString(*app)};
  // 从运行配置中剔除应用自定义键，避免被库当成未知配置项。
  table.erase("app");
  // 仅把剩余的库参数重新写成 TOML，供后续试更新。
  split.runtime = config::tomlToString(table);
  // 两个字符串均独立持有内容，返回后可销毁临时解析树。
  return split;
}

// 构造时建立本地初值，仍须取得有效的远端配置才能完成引导。
RuntimeConfigUpdater::RuntimeConfigUpdater(const flat::AppInfo &appInfo, const KvCacheLauncherConfig &launcher)
    // 保留外层上下文引用，首次渲染可使用随后加载的通用标签。
    : appInfo_(appInfo) {
  // [client] and [mgmtd] start as copies of the launcher's, so a published config only sets what differs. This
  // cannot fail: the values come from a launcher config, which passed the same validation.
  // 以冷启动方式复制共享段以允许设置非热更新项，此步不置位 applied_。
  auto res = config_.atomicallyUpdate(std::string_view(sharedLauncherSections(launcher)), /*isHotUpdate=*/false);
  // 已校验的共享段若无法通过同一套约束，现有实现会以致命日志终止。
  XLOGF_IF(FATAL, !res, "KvCacheLib: copy launcher sections into the runtime config failed: {}", res.error());
}

// fetchRuntimeConfig 收到空结果时走这里，引导文件复制来的初值不能代替远端发布。
hf3fs::Result<hf3fs::Void> RuntimeConfigUpdater::checkApplied() const {
  // 曾经成功应用就有可用配置，之后的失败不会撤销这一事实。
  if (applied_) return hf3fs::Void{};
  // 尚无成功版本且已有失败记录时，优先报告具体错误。
  if (!lastError_.isOK()) return makeError(lastError_);
  // 首次查询就没有发布内容时返回 kInvalidArg，工厂不会创建常驻客户端。
  return makeError(StatusCode::kInvalidArg, "No runtime config published in mgmtd");
}

// 初次拉取和续租监听器都在这里按原始内容决定是否应用配置。
hf3fs::Result<hf3fs::Void> RuntimeConfigUpdater::apply(const String &content, const String &desc) {
  // E.g. republished with only a new description: nothing to render, update or call back.
  // 先检查成功标记，避免把首次收到的空文本误判为已应用。
  if (applied_ && content == lastAppliedContent_) {
    // 同一原文直接返回成功，管理客户端可确认新版本号，更新器保留此前对其他原文的失败记录。
    return hf3fs::Void{};
  }
  // 只记最近一次失败，换版本号或描述重发同一原文也不会重新渲染。
  if (!lastError_.isOK() && content == lastFailedContent_) {
    // 复用上次错误，让管理客户端继续保留此前确认的版本号。
    return makeError(lastError_);
  }
  // 用立即调用的函数集中接收各阶段早退，统一在外层记录失败原文。
  auto result = [&]() -> hf3fs::Result<hf3fs::Void> {
    // 按当前主机、集群和标签展开模板，使库参数与应用表使用同一份渲染结果。
    auto rendered = renderConfig(content, &appInfo_);
    // 模板展开失败就停止，避免把未渲染文本当作 TOML 解析。
    RETURN_ON_ERROR(rendered);
    // 先隔离应用自定义表，再交给只接受运行配置字段的更新接口。
    auto split = splitRuntimeConfig(*rendered);
    // 文档语法或应用表类型有误时，两部分都不发布。
    RETURN_ON_ERROR(split);
    // 首次允许设置冷参数，之后若改动冷参数会在副本上失败，连同本版 app 一起拒绝。
    RETURN_ON_ERROR(config_.atomicallyUpdate(std::string_view(split->runtime), /*isHotUpdate=*/applied_));
    // 库配置更新及其同步回调先完成，再加锁替换应用文本，两步之间 app_config 仍可读到旧表。
    *appConfig_.wlock() = std::move(split->app);
    // 两部分都已交付，外层可以记录这次成功的原文。
    return hf3fs::Void{};
  }();
  // 任一阶段返回错误时保留上次成功内容和原有的冷热更新模式。
  if (!result) {
    // 缓存本次未渲染的输入，使下次相同发布内容可直接命中失败记录。
    lastFailedContent_ = content;
    // 配对保存错误供再次续租或启动检查返回，描述仅用于下方日志。
    lastError_ = result.error();
    XLOGF(WARN,
          "KvCacheLib: runtime config update failed, keeping the previous config until a new version is published: "
          "{}. {}",
          result.error(),
          desc);
    // 引导失败会中止创建，续租回调失败只保留旧配置版本号，已成功的会话续租仍返回成功。
    return result;
  }
  // 首版成功后即使再遇失败，下一版也只能按热更新规则应用。
  applied_ = true;
  // 记录本次原文，供后续续租在渲染前识别重复发布。
  lastAppliedContent_ = content;
  // 成功更新改变了配置基础，清除旧的失败内容以允许它再次接受校验。
  lastFailedContent_.clear();
  // 解除失败标记，避免空输入匹配刚清空的失败缓存。
  lastError_ = hf3fs::Status::OK;
  XLOGF(INFO, "KvCacheLib: runtime config applied. {}", desc);
  // 向直接拉取方报告可继续启动，或让续租监听器确认本次版本。
  return hf3fs::Void{};
}

}  // namespace hf3fs::kvcache::lib
