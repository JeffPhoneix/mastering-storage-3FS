#include "Utils.h"

#include "common/logging/LogInit.h"
#include "common/utils/FileUtils.h"
#include "common/utils/RenderConfig.h"

// 非空路径在服务模板选择时具有最高优先级。
DECLARE_string(cfg);
// 服务默认配置的导出判断由应用入口完成。
DECLARE_bool(dump_default_cfg);
// 未指定文件时决定使用本地初值还是请求远端。
DECLARE_bool(use_local_cfg);
// 快照文件名前缀为空时跳过保存。
DECLARE_string(cfg_persist_prefix);

extern "C" {
// jemalloc
// 通过弱符号是否可用判断内存回调能否进入 jemalloc 控制路径。
__attribute__((weak)) void __attribute__((nothrow)) malloc_stats_print(void (*write_cb)(void *, const char *),
                                                                       void *je_cbopaque,
                                                                       const char *opts);
}

namespace hf3fs::app_detail {
namespace {

// 记住本地最后一次成功设置的采样状态，初值未从分配器回读。
bool profiling_active = false;

// 按配置切换采样，若此前正在采样则先请求导出已有数据。
bool je_profiling(bool active, const char *prefix) {
  /*
    prof.active (bool) rw [--enable-prof]
    Control whether sampling is currently active. See the opt.prof_active option for additional information, as well
    as the interrelated thread.prof.active mallctl.

    prof.dump (const char *) -w [--enable-prof]
    Dump a memory profile to the specified file, or if NULL is specified, to a file according to the pattern
    <prefix>.<pid>.<seq>.m<mseq>.heap, where <prefix> is controlled by the opt.prof_prefix and prof.prefix options.

    prof.prefix (const char *) -w [--enable-prof]
    Set the filename prefix for profile dumps. See opt.prof_prefix for the default setting. This can be useful to
    differentiate profile dumps such as from forked processes.
  */

  // 依据旧状态决定是否导出，即使请求继续采样也先保存一份。
  if (profiling_active) {
    // first dump memory profiling

    // 提供前缀时才修改后续导出的文件命名规则。
    if (prefix != nullptr) {
      // 按 mallctl 接口传入字符串指针的地址和指针大小。
      auto err = mallctl("prof.prefix", nullptr, nullptr, &prefix, sizeof(prefix));

      // 前缀设置失败时不再以旧前缀导出。
      if (err) {
        fprintf(stderr, "Failed to set profiling dump prefix: %s, error: %d\n", prefix, err);
        // 将失败反馈给调用方，保留原采样状态。
        return false;
      }
    }

    // 不指定完整文件名，让分配器按当前前缀生成文件名。
    auto err = mallctl("prof.dump", nullptr, nullptr, nullptr, 0);

    // 导出失败时停止本轮处理，不执行后续开关切换。
    if (err) {
      fprintf(stderr, "Failed to dump memory profiling, prefix: %s, error: %d\n", prefix, err);
      // 本地状态仍表示正在采样，下次回调仍会尝试导出。
      return false;
    }

    fprintf(stderr, "Memory profiling result saved with prefix: %s\n", prefix);
  }

  // 完成可能的导出后再比较新旧开关，避免重复写控制项。
  if (profiling_active == active) {
    fprintf(stderr, "Memory profiling already %s\n", active ? "enabled" : "disabled");
    // 状态已经符合请求，即使未切换也返回成功。
    return true;
  }

  // 将目标布尔值写入分配器的进程采样开关。
  auto err = mallctl("prof.active", nullptr, nullptr, (void *)&active, sizeof(active));

  // 控制项写入出错时不能把目标状态记为已生效。
  if (err) {
    fprintf(stderr, "Failed to %s memory profiling, error :%d\n", active ? "enable" : "disable", err);
    // 失败只通过返回值和标准错误报告，不修改本地标志。
    return false;
  }

  fprintf(stderr,
          "Memory profiling set from '%s' to '%s'\n",
          profiling_active ? "active" : "inactive",
          active ? "active" : "inactive");
  // 只有分配器接受请求后才更新下一次判断的依据。
  profiling_active = active;

  // 本轮所需的导出和状态切换均未报告错误。
  return true;
}

// 为内存配置回调填充有长度上限的状态文本，读取不全时不写缓冲区。
void je_logstatus(char *buf, size_t size) {
  // 六项内存统计以字节计，写入 epoch 用于刷新统计缓存。
  size_t allocated, active, metadata, resident, mapped, retained, epoch = 1;
  // 这些统计项都通过同一长度参数读取 size_t 值。
  size_t len = sizeof(size_t);

  /*
    stats.allocated (size_t) r- [--enable-stats]
    Total number of bytes allocated by the application.

    stats.active (size_t) r- [--enable-stats]
    Total number of bytes in active pages allocated by the application. This is a multiple of the page size, and
    greater than or equal to stats.allocated. This does not include stats.arenas.<i>.pdirty, stats.arenas.<i>.pmuzzy,
    nor pages entirely devoted to allocator metadata.

    stats.metadata (size_t) r- [--enable-stats]
    Total number of bytes dedicated to metadata, which comprise base allocations used for bootstrap-sensitive
    allocator metadata structures (see stats.arenas.<i>.base) and internal allocations (see
    stats.arenas.<i>.internal). Transparent huge page (enabled with opt.metadata_thp) usage is not considered.

    stats.resident (size_t) r- [--enable-stats]
    Maximum number of bytes in physically resident data pages mapped by the allocator, comprising all pages dedicated
    to allocator metadata, pages backing active allocations, and unused dirty pages. This is a maximum rather than
    precise because pages may not actually be physically resident if they correspond to demand-zeroed virtual memory
    that has not yet been touched. This is a multiple of the page size, and is larger than stats.active.

    stats.mapped (size_t) r- [--enable-stats]
    Total number of bytes in active extents mapped by the allocator. This is larger than stats.active. This does not
    include inactive extents, even those that contain unused dirty pages, which means that there is no strict ordering
    between this and stats.resident.

    stats.retained (size_t) r- [--enable-stats]
    Total number of bytes in virtual memory mappings that were retained rather than being returned to the operating
    system via e.g. munmap(2) or similar. Retained virtual memory is typically untouched, decommitted, or purged, so
    it has no strongly associated physical memory (see extent hooks for details). Retained memory is excluded from
    mapped memory statistics, e.g. stats.mapped.
  */

  // 先刷新统计，再依次读取所有字段，任一失败都短路并跳过格式化。
  if (mallctl("epoch", nullptr, nullptr, &epoch, sizeof(epoch)) == 0 &&
      // 读取应用实际分配的字节数。
      mallctl("stats.allocated", &allocated, &len, nullptr, 0) == 0 &&
      // 读取承载活跃分配的页面总大小。
      mallctl("stats.active", &active, &len, nullptr, 0) == 0 &&
      // 单独统计分配器自身的元数据开销。
      mallctl("stats.metadata", &metadata, &len, nullptr, 0) == 0 &&
      // 读取驻留内存估计上界，可能包含尚未触及的页面。
      mallctl("stats.resident", &resident, &len, nullptr, 0) == 0 &&
      // 读取活跃映射大小，不含分配器保留的未用映射。
      mallctl("stats.mapped", &mapped, &len, nullptr, 0) == 0 &&
      // 最后一项记录仍由分配器保留的虚拟映射大小。
      mallctl("stats.retained", &retained, &len, nullptr, 0) == 0) {
    // Get the jemalloc config string from environment variable (for logging purposes only).
    // 环境字符串仅供诊断，不据此判断当前采样开关。
    const char *configStr = std::getenv("JE_MALLOC_CONF");
    // 按调用方给定容量写入状态，过长的日志内容会被截断。
    std::snprintf(buf,
                  size,
                  "jemalloc enabled (JE_MALLOC_CONF=\"%s\", profiling=%s), "
                  "current allocated=%zu active=%zu metadata=%zu resident=%zu mapped=%zu, retained=%zu",
                  configStr == nullptr ? "(null)" : configStr,
                  profiling_active ? "active" : "inactive",
                  allocated,
                  active,
                  metadata,
                  resident,
                  mapped,
                  retained);
  }
}

}  // namespace

// 此辅助函数一次拆出三组覆盖，两阶段应用则由启动器和应用分别解析前两组和最后一组。
Result<Void> parseFlags(int *argc,
                        char ***argv,
                        ApplicationBase::ConfigFlags &appConfigFlags,
                        ApplicationBase::ConfigFlags &launcherConfigFlags,
                        ApplicationBase::ConfigFlags &configFlags) {
  // 节点身份选项归入应用配置。
  static constexpr std::string_view appConfigPrefix = "--app_config.";
  // 访问集群所需的引导选项归入启动器配置。
  static constexpr std::string_view launcherConfigPrefix = "--launcher_config.";
  // 运行期公共节和服务节共用第三组前缀。
  static constexpr std::string_view dynamicConfigPrefix = "--config.";

  // 提取节点参数并压紧剩余列表，缺值时立即返回。
  RETURN_ON_ERROR(ApplicationBase::parseFlags(appConfigPrefix, argc, argv, appConfigFlags));
  // 从剩余参数提取引导选项，失败时保留已解析的节点组。
  RETURN_ON_ERROR(ApplicationBase::parseFlags(launcherConfigPrefix, argc, argv, launcherConfigFlags));
  // 最后提取服务覆盖，未匹配的选项留给通用解析器。
  RETURN_ON_ERROR(ApplicationBase::parseFlags(dynamicConfigPrefix, argc, argv, configFlags));
  // 三组均解析完毕，此时尚未把值写入任何配置对象。
  return Void{};
}

// 让首次启动和日志配置变更使用相同的规则生成方式。
void initLogging(const logging::LogConfig &cfg, const String &serverName) {
  // 将具体服务名和日志节合成为日志后端接受的字符串。
  auto logConfigStr = logging::generateLogConfig(cfg, serverName);
  XLOGF(INFO, "LogConfig: {}", logConfigStr);
  // 应用生成的规则，初始化失败会终止进程。
  logging::initOrDie(logConfigStr);
}

// 使用已经合并的公共配置启动日志和监控。
void initCommonComponents(const ApplicationBase::Config &cfg, const String &serverName, flat::NodeId nodeId) {
  // 先启用服务日志，使后续组件的启动信息采用对应规则。
  initLogging(cfg.log(), serverName);

  XLOGF(INFO, "{}", VersionInfo::full());

  // 日志参数求值时会取得网络等待器的进程单例。
  XLOGF(INFO, "Init waiter singleton {}", fmt::ptr(&net::Waiter::instance()));

  // 启动监控并保留结果，失败时不继续启动服务。
  auto monitorResult =
      // 非零编号使监控在主机名后追加 (Node_编号)，零编号保留原主机名。
      monitor::Monitor::start(cfg.monitor(), nodeId == 0 ? "" : fmt::format("Node_{}", nodeId.toUnderType()));
  // 监控启动错误在此按致命错误处理。
  XLOGF_IF(FATAL, !monitorResult, "Start monitor failed: {}", monitorResult.error());
}

// 在启动或更新完成时按需保存完整配置，不向上层返回写入状态。
void persistConfig(const config::IConfig &cfg) {
  // 默认空前缀表示未启用快照。
  if (FLAGS_cfg_persist_prefix.empty()) {
    XLOGF(INFO, "skip config dumping: cfg_persist_prefix is empty");
    // 跳过时间戳生成和文件访问，配置本身仍然有效。
    return;
  }
  // 将一秒换算为微秒，用于提取时间戳的小数部分。
  constexpr auto usPerSecond = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::seconds(1)).count();
  // 日期和微秒后缀取自同一时刻，避免跨秒取值。
  auto now = UtcClock::now();
  // 取秒内微秒余数，供文件名末尾六位使用。
  auto us = now.toMicroseconds() % usPerSecond;
  // 前缀后拼接日期、时分秒和微秒，同一微秒内没有额外序号。
  auto path = fmt::format("{}_{:%Y%m%d_%H%M%S}_{:06d}", FLAGS_cfg_persist_prefix, now, us);
  // storeToFile 不检查输出流状态，返回成功也无法确认快照已完整写出。
  auto storeRes = storeToFile(path, cfg.toString());
  // 根据文件工具的返回状态选择日志级别。
  if (storeRes) {
    XLOGF(INFO, "Dump full config to {}", path);
  } else {
    // 写入报错仅记日志，不撤销配置或安排重试。
    XLOGF(ERR, "Dump full config to {} failed: {}", path, storeRes.error());
  }
}

// 在启动、推送和重建期望配置时复用同一套环境覆盖筛选规则。
Result<Void> applyEnvConfigOverrides(config::IConfig &cfg, bool isHotUpdate) {
  // 按逗号分段，以首个冒号分隔键值，缺少分隔符的段会被忽略。
  auto envOverrides = config::parseEnvOverrides("HF_3FS_CONF_OVERRIDES");
  // 按当前配置类型逐项过滤，谓词返回真即删除该条。
  std::erase_if(envOverrides, [&cfg](const auto &entry) {
    // 先识别已废弃键，避免把兼容旧配置的条目报成未知键。
    if (cfg.isDeprecated(entry.first)) {
      XLOGF(INFO, "Ignoring deprecated config key in HF_3FS_CONF_OVERRIDES: {}", entry.first);
      // 废弃项不再传给逐键更新逻辑。
      return true;
    }
    // 当前对象能定位到的字段保留，交给后续值解析。
    if (cfg.find(entry.first)) return false;
    // 找不到的键触发调试致命日志，若继续执行则剔除该项。
    XLOGF(DFATAL, "Ignoring unknown config key in HF_3FS_CONF_OVERRIDES: {}", entry.first);
    // 阻止未知键进入更新阶段导致查找失败。
    return true;
  });
  // 没有可用覆盖时直接成功，保留模板产生的值。
  if (envOverrides.empty()) return Void{};

  // 单独构造日志描述，原始键值仍供配置更新使用。
  std::vector<String> overrideDescriptions;
  // 按筛选后顺序记录所有将要尝试写入的键值。
  for (const auto &[key, value] : envOverrides) overrideDescriptions.push_back(fmt::format("{}:{}", key, value));
  XLOGF(INFO,
        "Applying {} config override(s) from HF_3FS_CONF_OVERRIDES: {}",
        envOverrides.size(),
        fmt::join(overrideDescriptions, ", "));

  // 按调用方指定的冷热规则逐键更新，每项成功后沿途配置节的回调已执行，后项失败也不回滚。
  return cfg.update(envOverrides, isHotUpdate);
}

// 为日志节注册重配动作，凭据析构时从该节移除回调。
std::unique_ptr<ConfigCallbackGuard> makeLogConfigUpdateCallback(logging::LogConfig &cfg, String serverName) {
  // 日志节在持锁处理完输入后同步重配，即使值未变也会调用，注册本身不会触发。
  return cfg.addCallbackGuard([&cfg, serverName = std::move(serverName)] { initLogging(cfg, serverName); });
}

// 将内存配置节变化接到采样控制和状态读取上。
std::unique_ptr<ConfigCallbackGuard> makeMemConfigUpdateCallback(memory::MemoryAllocatorConfig &cfg, String hostname) {
  // 弱符号不可用时仍注册回调，由回调自身跳过控制操作。
  if (malloc_stats_print == nullptr) {
    XLOGF(WARNING, "not dynamically linked jemalloc");
  } else {
    // 能解析弱符号只说明可进入控制路径，具体控制项仍可能失败。
    XLOGF(WARNING, "dynamically linked jemalloc");
  }
  // 回调持有主机名并借用配置，注册凭据由应用长期保存。
  return cfg.addCallbackGuard([&cfg, hostname = std::move(hostname)] {
    // 每次触发都检查弱符号，避免在缺少入口时访问控制项。
    if (malloc_stats_print == nullptr) {
      // 此次更新不执行采样切换或统计读取。
      return;
    }
    // turn on/off memory profiling
    // 把配置前缀和主机名直接拼接，区分不同主机的采样输出。
    std::string prefix = fmt::format("{}{}", cfg.prof_prefix(), hostname);
    // 采样控制失败不会传播为配置错误，仍继续尝试读取状态。
    je_profiling(cfg.prof_active(), prefix.c_str());
    // log memory allocator status
    // 预先清零固定缓冲区，统计读取失败时仍有空字符串可用。
    char logbuf[512] = {0};
    // 刷新分配器统计并在缓冲区容量内格式化。
    je_logstatus(logbuf, sizeof(logbuf));
    XLOG(WARN, logbuf);
  });
}

// 通过可重复调用的启动器获取服务配置模板，重试耗尽时终止启动。
String loadConfigFromLauncher(std::function<Result<std::pair<String, String>>()> launcher) {
  XLOGF(INFO, "Start load config from launcher");
  // 第一次获取失败后等待十毫秒。
  auto retryInterval = std::chrono::milliseconds(10);
  // 单次退避最长一秒，不限制启动器调用本身的耗时。
  constexpr auto maxRetryInterval = std::chrono::milliseconds(1000);
  // 含首次调用最多尝试二十次，成功立即结束循环。
  for (int i = 0; i < 20; ++i) {
    // 普通服务向管理端取模板，管理服务自身通过 KV 事务读取，单次调用可含内部重试。
    auto loadConfigRes = launcher();
    // 管理端没有新配置时获取器可返回空正文，仍按成功处理。
    if (loadConfigRes) {
      // 拆开模板正文与来源描述，描述只用于启动日志。
      const auto &[content, desc] = *loadConfigRes;
      XLOGF(INFO, "Load config from launcher finished {}", desc);
      // 返回正文供后续渲染，模板语法错误不在此重试。
      return content;
    }

    XLOGF(CRITICAL, "Load config by launcher failed: {}\nretryCount: {}", loadConfigRes.error(), i);
    // 每次失败都阻塞当前启动线程，包括最后一次失败。
    std::this_thread::sleep_for(retryInterval);
    // 下轮等待时长翻倍，达到上限后保持一秒。
    retryInterval = std::min(2 * retryInterval, maxRetryInterval);
  }
  // 全部尝试失败后终止，不回退到本地默认配置。
  XLOGF(FATAL, "Load config from launcher failed, stop retrying");
  __builtin_unreachable();
}

// 在渲染模板之前独立重试节点信息加载，避免使用未补全的节点属性。
void loadAppInfo(std::function<Result<flat::AppInfo>()> launcher, flat::AppInfo &baseInfo) {
  XLOGF(INFO, "Start load AppInfo from launcher");
  // 节点查询有自己的退避计时，从十毫秒起步。
  auto retryInterval = std::chrono::milliseconds(10);
  // 每轮失败后最多请求休眠一秒，启动器内部查询另计耗时。
  constexpr auto maxRetryInterval = std::chrono::milliseconds(1000);
  // 最多执行二十次查询，与后续模板获取的次数分开计算。
  for (int i = 0; i < 20; ++i) {
    // 存储启动器复用已初始化的管理客户端时只重查路由缓存，不强制刷新。
    auto loadRes = launcher();
    // 存储服务能读取路由但查不到本节点时也会成功，沿用基础信息中的标签。
    if (loadRes) {
      // 将结果复制到应用持有的存储，离开本轮后仍可使用。
      baseInfo = *loadRes;
      XLOGF(INFO,
            "Load AppInfo from launcher finished. AppInfo: {}\nclusterId: {}\ntags: {}",
            serde::toJsonString(static_cast<const flat::FbsAppInfo &>(baseInfo)),
            baseInfo.clusterId,
            serde::toJsonString(baseInfo.tags));
      // 完成节点信息交接，调用者可以继续选择配置来源。
      return;
    }

    XLOGF(CRITICAL, "Load AppInfo from launcher failed: {}\nretryCount: {}", loadRes.error(), i);
    // 当前轮失败后同步等待，最后一轮失败也会等待。
    std::this_thread::sleep_for(retryInterval);
    // 将退避间隔加倍并截断到一秒。
    retryInterval = std::min(2 * retryInterval, maxRetryInterval);
  }
  // 达到次数上限后终止，无法仅靠本地服务模板绕过节点查询。
  XLOGF(FATAL, "Load AppInfo from launcher failed, stop retrying");
  __builtin_unreachable();
}

// 从显式指定的本地路径取得尚未渲染的服务模板。
String loadConfigFromFile() {
  XLOGF(INFO, "Use local server config file: {}", FLAGS_cfg);
  // 先取文件文本，保留模板表达式供节点上下文展开。
  auto res = loadFile(FLAGS_cfg);
  // 文件工具返回错误时终止，不尝试远端来源。
  XLOGF_IF(FATAL, !res, "Load config from {} failed: {}", FLAGS_cfg, res.error());
  // loadFile 不检查输入流状态，打开失败也可能以空文本进入渲染，仍不会改用远端模板。
  return *res;
}

// 按显式文件、本地默认值、启动器的优先顺序选择唯一模板来源。
String loadConfigTemplate(config::IConfig &cfg, std::function<Result<std::pair<String, String>>()> launcher) {
  // 只要指定了文件，即使同时选择本地模式也优先读文件。
  if (!FLAGS_cfg.empty()) {
    // 显式路径分支不调用启动器获取模板。
    return loadConfigFromFile();
  // 未给路径且要求本地配置时使用对象已有值。
  } else if (FLAGS_use_local_cfg) {
    XLOGF(INFO, "Use default server config");
    // 将当前配置序列化，使默认值也走统一的模板渲染流程。
    return cfg.toString();
  } else {
    // 仅在远端模式下把获取回调交给带退避的加载循环。
    return loadConfigFromLauncher(std::move(launcher));
  }
}

// 用节点上下文完成服务配置初始化，后应用的覆盖具有更高优先级。
void initConfig(config::IConfig &cfg,
                const std::vector<config::KeyValue> &updates,
                const flat::AppInfo &appInfo,
                std::function<Result<std::pair<String, String>>()> launcher) {
  // 先决定来源，只有选中启动器时才会请求远端模板。
  auto configTemplate = loadConfigTemplate(cfg, std::move(launcher));
  XLOGF(INFO, "Full Config Template:\n{}", configTemplate);
  // 用已补全的节点编号、主机名和标签等展开模板。
  auto renderRes = hf3fs::renderConfig(configTemplate, &appInfo);
  // 渲染失败直接终止，不会回到模板获取循环。
  XLOGF_IF(FATAL, !renderRes, "Render config failed: {}\nTemplate: {}", renderRes.error(), configTemplate);

  // 用启动模式先在副本试写，再把通过检查的模板应用到目标配置。
  auto initRes = cfg.atomicallyUpdate(std::string_view(*renderRes), /*isHotUpdate=*/false);
  // 模板配置无效时不再尝试用环境或命令行补救。
  XLOGF_IF(FATAL, !initRes, "Init config failed: {}", initRes.error());

  // Apply env-based config overrides (lower priority than CLI flags).
  // 在模板值之上按启动规则应用当前进程的环境覆盖。
  auto envRes = applyEnvConfigOverrides(cfg, /*isHotUpdate=*/false);
  // 环境值解析或校验失败会中止启动。
  XLOGF_IF(FATAL, !envRes, "Update config from HF_3FS_CONF_OVERRIDES failed: {}", envRes.error());

  // CLI --config.* overrides applied last (highest priority).
  // 最后逐键写入命令行覆盖，允许设置仅启动时可写的项。
  auto res = cfg.update(updates, /*isHotUpdate=*/false);
  // 任一覆盖报错都不能带着部分生效的配置进入服务启动。
  XLOGF_IF(FATAL, !res, "Update config failed: {}", res.error());
}

// 为启动器和单阶段应用加载本地模板，此路径不叠加服务环境覆盖。
void initConfigFromFile(config::IConfig &cfg,
                        const String &filePath,
                        bool dump,
                        const std::vector<config::KeyValue> &updates) {
  // 导出请求在文件读取前处理，因此不依赖路径有效。
  if (dump) {
    fmt::print("{}\n", cfg.toString());
    // 输出初始值后立即结束进程。
    exit(0);
    __builtin_unreachable();
  }
  // 启动器即使传入空路径也会尝试读取，若得到空文本仍继续渲染并尝试应用参数。
  auto loadRes = loadFile(filePath);
  // 文件工具报告失败则终止，保留路径供定位。
  XLOGF_IF(FATAL, !loadRes, "Load launcher config failed: {}. filePath: {}", loadRes.error(), filePath);
  // 传入空节点指针，由渲染器补入本机版本、进程号和主机名。
  auto renderRes = hf3fs::renderConfig(*loadRes, nullptr);
  // 模板无法展开时跳过配置写入并终止启动。
  XLOGF_IF(FATAL, !renderRes, "Render launcher config failed: {}. filePath: {}", renderRes.error(), filePath);
  // 以非热更新模式在副本上验证后写入文件配置。
  auto initRes = cfg.atomicallyUpdate(std::string_view(*renderRes), /*isHotUpdate=*/false);
  // 文件内容不符合目标配置类型时不再应用命令行覆盖。
  XLOGF_IF(FATAL, !initRes, "Init launcher config failed: {}. filePath: {}", initRes.error(), filePath);
  // 在文件值之上逐项应用调用方传入的同组参数。
  auto updateRes = cfg.update(updates, /*isHotUpdate=*/false);
  // 覆盖失败就终止，避免继续使用未完整应用的引导设置。
  XLOGF_IF(FATAL, !updateRes, "Update launcher config failed: {}. filePath: {}", updateRes.error(), filePath);
}
}  // namespace hf3fs::app_detail
