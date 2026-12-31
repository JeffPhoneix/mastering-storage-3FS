#include "ConfigManager.h"

#include "Utils.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/RenderConfig.h"
#include "common/utils/StringUtils.h"

namespace hf3fs::app {

// 对推送结果只求值一次，先把错误或成功状态连同来源描述记下，再原样返回调用方。
#define RETURN_AND_RECORD_CONFIG_UPDATE(ret, desc)                                        \
  Result<Void> _r = (ret);                                                                \
  updateConfigRecord(_r.hasError() ? _r.error() : Status(StatusCode::kOK), String(desc)); \
  return _r;

// 调用方持有应用锁时替换最近一次推送记录，拒绝推送也可直接走此入口。
void ConfigManager::updateConfigRecord(Status status, String desc) {
  // 先在局部组装记录，避免逐字段改写上次结果。
  ConfigUpdateRecord rec;
  // 记录本机处理到返回点的时间，区别于管理端发布配置的时间。
  rec.updateTime = UtcClock::now();
  // 保留具体错误码和原因，供查询最近一次结果的 RPC 返回。
  rec.result = std::move(status);
  // 接管描述文本，使记录不依赖心跳响应的存活时间。
  rec.description = std::move(desc);
  // 每次尝试只保留最新一条，失败也会覆盖先前的成功记录。
  lastConfigUpdateRecord = std::move(rec);
}

// 从默认配置重建期望值，用它评估运行配置，整个过程不向 cfg 写回。
void ConfigManager::updateConfigContent(config::IConfig &cfg,
                                        const flat::AppInfo *appInfo,
                                        std::string_view configContent,
                                        bool checkDiff) {
  // 空文本约定为复查已有模板，手工热更新后仍需沿用原来的对照基准。
  if (!configContent.empty()) {
    // 在渲染前保存原文，即使本轮复查失败，下次也会用这份模板重新求值。
    lastConfigContent = configContent;
  }
  // 保存入口状态，以便区分状态迁移和连续多次相同的检查结果。
  auto oldConfigStatus = configStatus;
  // 把状态变化日志放在作用域退出时，覆盖下面三个提前返回路径。
  SCOPE_EXIT {
    XLOGF_IF(INFO,
             configStatus != oldConfigStatus,
             "Update configStatus {} -> {}",
             toStringView(oldConfigStatus),
             toStringView(configStatus));
  };
  // 重新代入应用标签和当前环境，空 appInfo 由渲染器补充本进程信息。
  auto renderRes = hf3fs::renderConfig(lastConfigContent, appInfo);
  // 模板无法展开时没有可比较的期望配置。
  if (renderRes.hasError()) {
    // 将复查标为失败，保留已生效的运行值。
    configStatus = ConfigStatus::FAILED;
    // 跳过解析与比对，退出时仍执行状态日志。
    return;
  }
  // 以同类型默认实例为起点，让模板省略的项回到默认值参与比较。
  auto expected = cfg.defaultPtr();
  // 按冷启动规则加载渲染结果，使禁止热改的项也能体现期望值。
  auto updateRes = expected->atomicallyUpdate(std::string_view(*renderRes), /*isHotUpdate=*/false);
  // 默认实例上的配置校验也可能失败，此时不能把差异归为 DIRTY。
  if (updateRes.hasError()) {
    // 此状态描述期望配置构造失败，不改变外层更新的返回值。
    configStatus = ConfigStatus::FAILED;
    // 放弃临时实例，避免在无效配置上继续叠加环境值。
    return;
  }
  // 与启动路径保持相同优先级，在模板之后应用 HF_3FS_CONF_OVERRIDES。
  auto envUpdateRes = app_detail::applyEnvConfigOverrides(*expected, /*isHotUpdate=*/false);
  // 环境覆盖出错时，临时实例不能代表完整的启动结果。
  if (envUpdateRes.hasError()) {
    // 把覆盖失败与运行值偏离有效模板区分开。
    configStatus = ConfigStatus::FAILED;
    // 退出后销毁临时配置，运行实例不受本次复查影响。
    return;
  }

  // 开关只控制最后的逐项比较，关闭时仍要求期望配置能够构造成功。
  if (checkDiff) {
    // 固定差异缓冲区大小，限制一次告警列出的配置项数。
    config::IConfig::ItemDiff diffs[10];
    // 运行值在左、期望值在右，递归比较填满缓冲区即停止。
    auto diffCnt = cfg.diffWith(*expected, std::span(diffs));
    // 发现任意差异就足以判定运行配置偏离基准。
    if (diffCnt != 0) {
      String msg = "Config has diffs, display at most 10:";
      // 仅遍历实际填入的条目，返回的数量可能小于全部差异数。
      for (size_t i = 0; i < diffCnt; ++i) {
        // 以完整配置路径关联实际值和期望值，便于定位未生效的项。
        msg += fmt::format("\n{}: actual {}. expected {}", diffs[i].key, diffs[i].left, diffs[i].right);
      }
      XLOG(WARN, msg);
      // 只报告偏差，不用期望配置覆盖进程中的热改值。
      configStatus = ConfigStatus::DIRTY;
    } else {
      // 比较一致时清除先前的偏差或失败状态。
      configStatus = ConfigStatus::NORMAL;
    }
  } else {
    // 跳过比较时直接按正常上报，此时没有验证两份配置相等。
    configStatus = ConfigStatus::NORMAL;
  }
}

// 手工修改后按原模板重算状态，保留最近一次推送记录。
void ConfigManager::updateConfigStatus(config::IConfig &cfg, const flat::AppInfo *appInfo) {
  // 传空内容复用缓存，并采用默认开启的差异检查。
  updateConfigContent(cfg, appInfo, {});
}

// 应用管理端推送并记录结果，调用方据此决定是否通知应用和推进配置版本。
Result<Void> ConfigManager::updateConfig(const String &configContent,
                                         std::string_view configDesc,
                                         config::IConfig &cfg,
                                         const flat::AppInfo *appInfo,
                                         bool hotUpdate,
                                         bool checkDiff) {
  // 先在应用上下文中展开新模板，此时尚未替换缓存的对照文本。
  auto renderRes = hf3fs::renderConfig(configContent, appInfo);
  // 渲染失败时运行配置和原有差异状态都保持不变。
  if (renderRes.hasError()) {
    XLOGF(ERR, "Update config failed at rendering: {}. desc: {}", renderRes.error(), configDesc);
    // 记录渲染错误并返回，让已注册的心跳监听器报告本次更新失败。
    RETURN_AND_RECORD_CONFIG_UPDATE(makeError(renderRes.error()), configDesc);
  }
  // ConfigBase 先在副本上验证更新，再写入运行实例，hotUpdate 为真时仅允许热改项生效。
  auto updateRes = cfg.atomicallyUpdate(std::string_view(*renderRes), hotUpdate);
  // 副本更新失败会在写入原实例之前返回错误。
  if (updateRes.hasError()) {
    XLOGF(WARN, "Update config failed at updating: {}. desc: {}", updateRes.error(), configDesc);
    // 保留原基准和状态，只将本次错误及配置描述写进最近记录。
    RETURN_AND_RECORD_CONFIG_UPDATE(makeError(updateRes.error()), configDesc);
  }
  // 模板更新已完成，再按同一热更新规则将环境值写入运行实例。
  auto envUpdateRes = app_detail::applyEnvConfigOverrides(cfg, hotUpdate);
  // 环境覆盖是单独一次更新，失败不会自动撤销前面的模板写入。
  if (envUpdateRes.hasError()) {
    XLOGF(WARN, "Update config failed at env overrides: {}. desc: {}", envUpdateRes.error(), configDesc);
    // 向上返回失败并跳过基准刷新，此时运行值可能已与旧基准不同。
    RETURN_AND_RECORD_CONFIG_UPDATE(makeError(envUpdateRes.error()), configDesc);
  }
  XLOGF(INFO, "Update config succeeded. desc: {}\nFull Config:\n{}", configDesc, cfg.toString());
  // 成功应用后再重建期望配置，复查结果通过 configStatus 单独发布。
  updateConfigContent(cfg, appInfo, configContent, checkDiff);
  // 即使复查得到 DIRTY 或 FAILED，推送本身仍记为成功。
  RETURN_AND_RECORD_CONFIG_UPDATE(Void{}, configDesc);
}

// 应用一次手工热改，只刷新相对原模板的状态，不替换推送记录。
Result<Void> ConfigManager::hotUpdateConfig(const String &update,
                                            bool render,
                                            config::IConfig &cfg,
                                            const flat::AppInfo *appInfo) {
  // 持有待解析文本，确保传给配置接口的视图在同步更新期间有效。
  String updateStr;
  // 请求指定 render 时才把输入当作模板解释。
  if (render) {
    // 使用目标应用的信息展开表达式，使节点和标签取值来自接收端。
    auto renderRes = hf3fs::renderConfig(update, appInfo);
    // 渲染错误直接交还 RPC 调用方，运行值与状态均未改动。
    RETURN_ON_ERROR(renderRes);
    // 仅将展开后的配置交给解析器，日志仍可引用原请求。
    updateStr = *renderRes;
  } else {
    // 未启用渲染时按原文解析，跳过模板求值。
    updateStr = update;
  }
  // 单参数重载默认开启热更新限制，此处不向运行实例重新应用环境覆盖。
  auto res = cfg.atomicallyUpdate(std::string_view{updateStr});
  // 副本未通过更新校验时，运行值未变，无需刷新差异状态。
  if (res.hasError()) {
    XLOGF(WARN, "Hot update config failed: {}. Config content:\n{}", res.error(), update);
    // 把配置错误交还上层，调用方不会执行成功通知。
    RETURN_ERROR(res);
  }
  XLOGF(INFO, "Hot update config succeeded. Config content:\n{}", update);
  // 用缓存模板和环境覆盖重建期望值，检查手工改动是否造成偏差。
  updateConfigStatus(cfg, appInfo);
  // 返回热改成功，调用方随后执行 onConfigUpdated。
  return Void{};
}
}  // namespace hf3fs::app
