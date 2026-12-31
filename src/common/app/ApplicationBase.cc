#include "common/app/ApplicationBase.h"

#include <folly/init/Init.h>
#include <iostream>
#include <sys/signal.h>

#include "common/app/ConfigManager.h"
#include "common/app/Thread.h"
#include "common/net/ib/IBDevice.h"
#include "common/utils/OptionalUtils.h"
#include "common/utils/RenderConfig.h"
#include "common/utils/StringUtils.h"
#include "memory/common/GlobalMemoryAllocator.h"

// 版本查询开关在公共参数文件中定义，由运行入口统一消费。
DECLARE_bool(release_version);
// 默认由本进程初始化 Folly、接管退出信号并在停服后关闭公共组件。
DEFINE_bool(in_unittest_env, false, "in unittest env");

namespace hf3fs {
namespace {
// 静态接口用此锁串行访问配置与推送记录，NewCoreService 另有实例锁和管理器。
std::mutex appMutex;
// 仅借用最近构造的应用，构造和销毁必须由外部与接口调用错开。
ApplicationBase *globalApp = nullptr;

// 为条件变量提供等待锁，停止方直接写原子标志，不依赖这把锁。
std::mutex loopMutex;
// 信号处理函数和显式停止入口都通过它提示主循环重查退出条件。
std::condition_variable loopCv;
// 信号退出请求由进程内的默认主循环共享，重新进入 run 也不会清零。
std::atomic<bool> exitLoop = false;
// 默认正常退出，收到 SIGUSR2 后保留对应的信号退出码。
std::atomic<int> exitCode = 0;

// 为静态配置接口提供跨请求共享的管理器。
app::ConfigManager &getConfigManager() {
  // 首次访问时构造，后续查询和更新共用同一份模板及状态。
  static app::ConfigManager cm;
  return cm;
}

// 提前拒绝推送也要记录结果和描述，供最近更新记录查询使用。
#define RETURN_AND_RECORD_CONFIG_UPDATE(ret, desc)                                                     \
  Result<Void> _r = (ret);                                                                             \
  getConfigManager().updateConfigRecord(_r.hasError() ? _r.error() : Status(StatusCode::kOK), (desc)); \
  return _r;

}  // namespace

// 保存非拥有指针，使没有实例参数的监听器能找到当前应用。
ApplicationBase::ApplicationBase() { globalApp = this; }

// 信号处理路径只发出退出请求，停服工作留给 run。
void ApplicationBase::handleSignal(int signum) {
  XLOGF(ERR, "Handle {} signal.", strsignal(signum));
  // 先发布退出条件，主循环无需依赖通知次数判断是否退出。
  exitLoop = true;
  // 心跳超期和转发数据校验失败也可直接传入 SIGUSR2 请求异常退出。
  if (signum == SIGUSR2) {
    // 退出码单独写入，其他线程已观察到退出标志时未必已读到新码。
    exitCode = 128 + SIGUSR2;
  }
  // 提示一个等待者重查条件，此处不等待服务器停止。
  loopCv.notify_one();
}

// 串联参数分流、应用启动、事件循环和正常返回时的清理。
int ApplicationBase::run(int argc, char *argv[]) {
  // 让随后创建的线程继承中断和终止屏蔽，此处未检查设置结果。
  Thread::blockInterruptSignals();

  // 20 parse flags
  // 先让派生类拿走配置选项，避免后面的通用参数解析器将其当作未知参数。
  auto parseFlagsRes = parseFlags(&argc, &argv);
  // 配置参数缺值等错误直接终止启动，不能沿用已压缩的参数列表继续解析。
  XLOGF_IF(FATAL, !parseFlagsRes, "Parse flags failed: {}", parseFlagsRes.error());

  // 30 init folly
  // 仅在非测试入口初始化进程级 Folly 环境。
  if (!FLAGS_in_unittest_env) {
    // 将剩余参数交给 Folly 和 gflags，版本及配置路径开关在此后读取。
    folly::init(&argc, &argv);
  }

  // 查询版本时无需创建启动器所依赖的网络资源。
  if (FLAGS_release_version) {
    fmt::print("{}\n{}\n", VersionInfo::full(), VersionInfo::commitHashFull());
    // 直接返回成功，不进入应用初始化和停服流程。
    return 0;
  }

  // 40 init application
  // 由具体应用决定从本地文件还是启动器取得配置并启动服务。
  auto initRes = initApplication();
  // 初始化错误走致命日志路径，不会进入下方正常清理序列。
  XLOGF_IF(FATAL, !initRes, "Init application failed: {}", initRes.error());
  // 两阶段应用导出实际配置后也会成功返回，此时尚未创建服务器。
  initialized_ = true;

  // 保存派生事件循环的返回值，清理完成后再交还进程入口。
  auto exitCode = mainLoop();

  // 启用全局分配器重载时先请求插件停采并停止计数上报，仍保留分配器供停服释放内存。
  memory::shutdown();
  // 再由应用停止服务并等待其工作线程收尾。
  stop();

  // 清理钩子没有单独的返回码，沿用主循环的退出原因。
  return exitCode;
}

// 允许初始化期间或其他线程异步请求默认循环结束。
void ApplicationBase::stop_app() {
  // 将停止意图保存在当前实例，早于首次等待的请求也能生效。
  stopping_ = true;
  // 唤醒等待者即可返回，调用方此时不能据此判定停服完成。
  loopCv.notify_all();
}

// 默认循环定时检查设备错误，同时响应进程信号和实例停止请求。
int ApplicationBase::mainLoop() {
  // 非测试运行才替换进程的信号处理函数。
  if (!FLAGS_in_unittest_env) {
    // 终端中断触发正常退出请求。
    signal(SIGINT, handleSignal);
    // 管理端请求优雅停机时会向本进程发送 SIGTERM，沿用正常清理路径。
    signal(SIGTERM, handleSignal);
    // 前面的线程掩码只涉及中断和终止信号，工作线程也可能收到这两个用户信号。
    signal(SIGUSR1, handleSignal);
    // 仅 SIGUSR2 会额外写入异常退出码。
    signal(SIGUSR2, handleSignal);
  }

  // 在当前线程解除 SIGINT 和 SIGTERM 屏蔽，已创建的工作线程不随之改变。
  Thread::unblockInterruptSignals();

  // 每次等待超时后重新检查 IB 事件计数，直到退出谓词成立。
  while (true) {
    // 纯 TCP 模式忽略 IB 故障，否则任一已累计的致命事件都触发此分支。
    if (!onlyUseTcp_ && net::IBDevice::fatalEvent) {
      XLOGF(DFATAL, "found IBDevice fatal event, app exit!");
      // 若 DFATAL 后继续执行，只请求本实例停止，保留原退出码。
      stopping_ = true;
    }

    // 等待时释放循环锁，醒来后重新持锁检查原子谓词。
    auto lock = std::unique_lock(loopMutex);
    // 停止方不取循环锁，限时一秒复查也能覆盖错过通知的情况。
    auto exit = loopCv.wait_for(lock, 1_s, [this] { return stopping_.load() || exitLoop.load(); });
    // 只有停止标志或信号退出标志成立才离开，单纯超时会继续巡检。
    if (exit) {
      // 离开作用域后释放等待锁，再由 run 执行清理。
      break;
    }
  }

  // 读取进程级退出码，显式停止本身不会改写它。
  return exitCode.load();
}

// 从可变进程参数中提取一组配置覆盖并统一转换解析错误。
Result<Void> ApplicationBase::parseFlags(std::string_view prefix, int *argc, char ***argv, ConfigFlags &flags) {
  // 解析器按前缀取出键值并原地压紧其余参数，同时改写参数个数。
  auto res = config::parseFlags(prefix, *argc, *argv);
  // 无等号的键会消费下一个参数，即使它看似另一选项，只有位于末尾才报缺值。
  if (!res) {
    XLOGF(ERR, "Parse config flags start with {} failed: {}", prefix, res.error());
    // 对外归类为配置值无效，保留前缀和底层错误以定位参数组。
    return makeError(StatusCode::kConfigInvalidValue,
                     fmt::format("Parse config flags start with {} failed: {}", prefix, res.error()));
  }
  // 全组解析成功后才替换调用方的输出向量。
  flags = std::move(*res);
  // 余下参数可继续交给下一组解析器。
  return Void{};
}

// 为节点等基础配置选择导出初始值或执行本地加载。
Result<Void> ApplicationBase::initConfig(config::IConfig &cfg,
                                         const String &path,
                                         bool dump,
                                         const std::vector<config::KeyValue> &flags) {
  // 导出分支先于文件和命令行覆盖，因此输出的是传入对象的当前初值。
  if (dump) {
    std::cout << cfg.toString() << std::endl;
    // 导出完成直接结束进程，无须继续启动服务器。
    exit(0);
    __builtin_unreachable();
  }
  // 正常启动时把文件路径和该组覆盖一起交给加载器。
  return loadConfig(cfg, path, flags);
}

// 接收监听器推送，检查应用策略并将本次处理结果反馈给版本维护方。
Result<Void> ApplicationBase::updateConfig(const String &configContent, const String &configDesc) {
  // 从检查目标到成功回调都持有应用锁，避免另一更新在记录和保存之间插入。
  auto lock = std::unique_lock(appMutex);
  // 应用未登记或没有配置对象时无法应用模板。
  if (!globalApp || !globalApp->getConfig()) {
    XLOGF(WARN, "Update config ignored: no app found. desc: {}", configDesc);
    // 记录来源并返回无应用错误，已注册的心跳监听器失败时不会推进配置版本。
    RETURN_AND_RECORD_CONFIG_UPDATE(makeError(StatusCode::kNoApplication), configDesc);
  }
  // 两阶段应用显式使用本地配置时拒绝监听器覆盖。
  if (!globalApp->configPushable()) {
    XLOGF(WARN,
          "Update config ignored: this app declares that its config is not hotupdatable. desc: {}\nConfig content:\n{}",
          configDesc,
          configContent);
    // 记录策略拒绝，与找不到应用或模板解析失败区分开。
    RETURN_AND_RECORD_CONFIG_UPDATE(makeError(StatusCode::kCannotPushConfig), configDesc);
  }
  // 管理器先渲染并应用模板，再应用环境覆盖，后一步失败不会撤销已写入的模板值。
  auto res = getConfigManager().updateConfig(configContent, configDesc, *globalApp->getConfig(), globalApp->info());
  // 推送成功就通知应用，即使另行比对得到 DIRTY 或重建期望配置得到 FAILED。
  if (res) {
    // 两阶段应用在锁内按需保存快照，其写入结果不会改变推送返回值。
    globalApp->onConfigUpdated();
  }
  // 心跳已获应答时，监听器失败只阻止配置版本推进，下一轮仍上报旧配置版本。
  return res;
}

// 为渲染请求保留模板展开文本，并按需在副本上试更新。
Result<std::pair<String, Result<String>>> ApplicationBase::renderConfig(const String &configContent,
                                                                        bool testUpdate,
                                                                        bool isHotUpdate) {
  // 锁住节点上下文的使用和配置复制过程，避免静态更新接口中途改变试算基准。
  auto lock = std::unique_lock(appMutex);
  // 缺少应用时无法向其取得渲染上下文。
  if (!globalApp) {
    // 用外层错误告知调用方没有可返回的渲染结果。
    return makeError(StatusCode::kNoApplication);
  }
  // 按应用提供的节点信息展开模板，空信息由渲染器补默认值。
  auto renderRes = hf3fs::renderConfig(configContent, globalApp->info());
  // 模板错误直接返回，尚未开始任何配置试算。
  RETURN_ON_ERROR(renderRes);
  // 只看渲染文本时无需应用提供运行配置。
  if (!testUpdate) {
    // 内层以成功的空字符串表示未请求试更新。
    return std::make_pair(std::move(*renderRes), Result<String>(""));
  }
  // 请求试更新才需要取得当前配置作为基准。
  auto *cfg = globalApp->getConfig();
  // 应用存在但未提供配置时也无法建立试算副本。
  if (!cfg) {
    // 此处返回外层错误，不构造带试算状态的响应。
    return makeError(StatusCode::kNoApplication);
  }
  // 克隆现有配置，使未被模板覆盖的字段沿用当前值。
  auto newCfg = cfg->clonePtr();
  // 只对副本试写，调用者决定是否采用热更新限制。
  auto updateRes = newCfg->atomicallyUpdate(std::string_view(*renderRes), isHotUpdate);
  // 试写失败仍有有效的展开文本可用。
  if (updateRes.hasError()) {
    // 将错误放入内层结果，让渲染 RPC 同时返回文本和失败状态。
    return std::make_pair(std::move(*renderRes), Result<String>(makeError(updateRes.error())));
  } else {
    // 成功时附上试写后的完整配置，不触发运行实例的保存钩子。
    return std::make_pair(std::move(*renderRes), Result<String>(newCfg->toString()));
  }
}

// 执行管理接口的局部热更新，此入口不检查远端推送策略。
Result<Void> ApplicationBase::hotUpdateConfig(const String &update, bool render) {
  // 与推送、试算及查询共用应用锁，直至更新回调返回。
  auto lock = std::unique_lock(appMutex);
  // 必须有可写的应用配置才能接受局部修改。
  if (!globalApp || !globalApp->getConfig()) {
    // 直接向管理请求返回错误，不替换最近推送记录。
    return makeError(StatusCode::kNoApplication);
  }
  // 手工热改成功后只在重建期望配置时叠加环境值，不向运行配置重放环境覆盖。
  auto res = getConfigManager().hotUpdateConfig(update, render, *globalApp->getConfig(), globalApp->info());
  // 更新失败时跳过应用级保存。
  if (res) {
    // 让应用在释放锁前读取本次更新后的配置。
    globalApp->onConfigUpdated();
  }
  // 将热更新结果返回给管理操作，由其决定是否构造成功响应。
  return res;
}

// 预检待推送模板，描述仅用于定位日志，不登记为推送尝试。
Result<Void> ApplicationBase::validateConfig(const String &configContent, const String &configDesc) {
  // 串行完成渲染与副本校验，避免并发静态更新改变校验依据。
  auto lock = std::unique_lock(appMutex);
  // 尚无应用时没有可供校验的节点上下文。
  if (!globalApp) {
    XLOGF(WARN, "Validate config ignored: no app found. desc: {}\nConfig content:\n{}", configDesc, configContent);
    // 按跳过成功处理，调用方收到成功并不代表已完成验证。
    return Void{};
  }
  // 用应用的配置类型和当前值作为校验基准。
  auto *cfg = globalApp->getConfig();
  // 应用可以暂时不提供配置对象。
  if (!cfg) {
    XLOGF(WARN, "Validate config ignored: no config found. desc: {}\nConfig content:\n{}", configDesc, configContent);
    // 与缺少应用时相同，跳过校验并允许调用方继续。
    return Void{};
  }
  // 使用与推送相同的节点信息展开待验证模板。
  auto renderRes = hf3fs::renderConfig(configContent, globalApp->info());
  // 展开失败时还没有可供配置解析的文本。
  if (renderRes.hasError()) {
    XLOGF(ERR,
          "Validate config failed at rendering: {}. desc: {}\nConfig content:\n{}",
          renderRes.error(),
          configDesc,
          configContent);
    // 直接传播渲染错误，便于上层区分模板问题。
    RETURN_ERROR(renderRes);
  }
  // 只按热更新规则校验渲染文本，推送时另行应用的环境覆盖不在预检范围内。
  auto validateRes = cfg->validateUpdate(std::string_view(*renderRes));
  // 渲染成功仍可能遇到字段类型或取值校验错误。
  if (validateRes.hasError()) {
    XLOGF(ERR,
          "Validate config failed at validating: {}. desc: {}\nConfig content:\n{}\nRendered content:\n{}",
          validateRes.error(),
          configDesc,
          configContent,
          *renderRes);
    // 将副本校验错误返回给推送前的检查方。
    RETURN_ERROR(validateRes);
  }
  XLOGF(INFO,
        "Validate config succeeded. desc: {}\nConfig content:\n{}\nRendered content:\n{}",
        configDesc,
        configContent,
        *renderRes);
  // 预检通过不触发应用更新回调，也不保存快照。
  return Void{};
}

// 直接解析本地 TOML，再以启动模式叠加命令行配置。
Result<Void> ApplicationBase::loadConfig(config::IConfig &cfg,
                                         const String &path,
                                         const std::vector<config::KeyValue> &flags) {
  // 空路径保留对象已有值，仍执行下方的命令行覆盖。
  if (!path.empty()) {
    XLOGF(INFO, "Try to load config from file [{}]", path);

    // 暂存解析后的表，文件解析成功才进入配置对象更新。
    toml::parse_result parseResult;
    try {
      // 此路径直接解析文件内容，没有模板渲染步骤。
      parseResult = toml::parse_file(path);
    // 单独保留 TOML 解析器提供的错误位置和原因用于日志。
    } catch (const toml::parse_error &e) {
      std::stringstream ss;
      ss << e;
      XLOGF(ERR, "Parse config file [{}] failed: {}", path, ss.str());
      // 用专门的配置解析错误结束加载，跳过后续覆盖。
      return makeError(StatusCode::kConfigParseError);
    // 文件解析期间其他标准异常按配置值错误处理。
    } catch (std::exception &e) {
      XLOGF(ERR, "Parse config file [{}] failed: {}", path, e.what());
      // 不再用命令行选项尝试补救文件读取阶段的错误。
      return makeError(StatusCode::kConfigInvalidValue);
    }

    // 以非热更新模式写入文件值，允许配置仅在启动时可设置的字段。
    auto updateResult = cfg.update(parseResult, /* isHotUpdate = */ false);
    // 表已解析仍可能因未知键或类型不符被配置对象拒绝。
    if (UNLIKELY(!updateResult)) {
      XLOGF(ERR, "Update config from file [{}] failed: {}", path, updateResult.error());
      // 文件值直接写入原对象，遇错停止，已写入的字段不会回滚。
      return makeError(StatusCode::kConfigInvalidValue);
    }
  }

  // 即使未指定文件也应用覆盖，同名键以命令行值为准。
  auto updateResult = cfg.update(flags, /* isHotUpdate = */ false);
  // 直接更新失败时没有回滚此前文件值的步骤。
  if (UNLIKELY(!updateResult)) {
    XLOGF(ERR, "Update config from command-line flags failed: {}", updateResult.error());
    // 将命令行覆盖错误统一报告为无效配置值。
    return makeError(StatusCode::kConfigInvalidValue);
  }

  // 文件和参数阶段均未报错，调用方可继续检查节点约束。
  return Void{};
}

// 将查询指定的配置范围序列化给管理接口。
Result<String> ApplicationBase::getConfigString(std::string_view configKey) {
  // 持锁直到序列化完成，避免并发静态更新在导出期间插入。
  auto lock = std::unique_lock(appMutex);
  // 仅在实例及其配置都存在时解析查询键。
  if (auto *cfg = globalApp ? globalApp->getConfig() : nullptr; cfg) {
    // 空键导出完整配置，点分路径逐级查找子节或字段。
    auto toml = cfg->toToml(configKey);
    // 未知键等错误直接返回，避免把查询失败表示为空配置。
    RETURN_ON_ERROR(toml);
    std::stringstream ss;
    // 关闭格式化缩进，保留 TOML 结构供响应消费。
    ss << toml::toml_formatter(*toml, toml::toml_formatter::default_flags & ~toml::format_flags::indentation);
    // 返回独立字符串，锁释放后无需继续借用配置对象。
    return ss.str();
  }
  // 缺少配置目标与指定键不存在使用不同错误码。
  return makeError(StatusCode::kNoApplication);
}

// 为最近推送记录查询取得可脱离锁使用的副本。
std::optional<app::ConfigUpdateRecord> ApplicationBase::getLastConfigUpdateRecord() {
  // 与推送写记录共用应用锁，避免复制到更新中的状态和描述。
  auto lock = std::unique_lock(appMutex);
  // 尚无推送尝试时保留空值，不伪造成功记录。
  return getConfigManager().lastConfigUpdateRecord;
}

// 读取管理器维护的配置比对结果，供心跳等调用方使用。
ConfigStatus ApplicationBase::getConfigStatus() {
  // 等待并发配置更新完成其状态计算后再取值。
  auto lock = std::unique_lock(appMutex);
  // 返回已保存的状态，此处不重新渲染或比较模板。
  return getConfigManager().configStatus;
}

// 先调用服务器的停机入口，再依次关闭进程级监控和 IB 管理器。
void stopAndJoin(net::Server *server) {
  XLOGF(INFO, "Stop the server...");
  // 两阶段应用导出实际配置和 FUSE 客户端收尾时都传入空指针。
  if (server) {
    // 只有首次调用会等待服务组和线程池退出，重复调用直接返回，不等待首个调用者。
    server->stopAndJoin();
  }
  XLOGF(INFO, "Stop server finished.");
  // 非测试环境即使没有服务器也会执行公共组件清理。
  if (!FLAGS_in_unittest_env) {
    // 唤醒监控采集和上报线程并等待它们退出。
    monitor::Monitor::stop();
    // 最后关闭 IB 管理器，服务停止期间仍可使用设备资源。
    hf3fs::net::IBManager::stop();
  }
}
}  // namespace hf3fs
