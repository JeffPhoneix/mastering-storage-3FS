#pragma once

#include "common/app/AppInfo.h"
#include "common/app/ConfigStatus.h"
#include "common/app/ConfigUpdateRecord.h"
#include "common/logging/LogConfig.h"
#include "common/monitor/Monitor.h"
#include "common/net/Server.h"
#include "common/serde/Serde.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/UtcTimeSerde.h"
#include "memory/common/MemoryAllocatorConfig.h"

namespace hf3fs {
// 基类管理进程启动、退出等待和运行配置，具体应用负责启动与停止服务。
class ApplicationBase {
 public:
  // 两阶段服务以此组织公共组件配置，启动和后续回调共用。
  struct Config : public ConfigBase<Config> {
    // 日志初始化和重配都从此节生成日志规则。
    CONFIG_OBJ(log, logging::LogConfig);
    // 监控启动时读取此节，节点标识由应用另传。
    CONFIG_OBJ(monitor, monitor::Monitor::Config);
    // 内存回调从此节读取采样开关与文件名前缀。
    CONFIG_OBJ(memory, memory::MemoryAllocatorConfig);
  };
  // 接收进程参数，初始化后等待退出并把主循环返回码交还入口。
  int run(int argc, char *argv[]);

  // 仅请求默认主循环结束，实际停服由运行线程在循环返回后执行。
  void stop_app();

  // 只表示初始化钩子已成功返回，不能据此判断服务是否正在接收请求。
  bool initialized() const { return initialized_; }

  // 将信号转换成退出请求，只有 SIGUSR2 会改写退出码。
  static void handleSignal(int signum);

  // 按命令行顺序保存去掉分组前缀的配置键和值。
  using ConfigFlags = std::vector<config::KeyValue>;
  // 成功时替换该组输出，失败时保留原输出，但 argc 和参数数组可能已改写。
  static Result<Void> parseFlags(std::string_view prefix, int *argc, char ***argv, ConfigFlags &flags);

  // 可直接打印当前配置并退出，否则先加载文件再应用命令行覆盖。
  static Result<Void> initConfig(config::IConfig &cfg,
                                 const String &path,
                                 bool dump,
                                 const std::vector<config::KeyValue> &flags);

  // 空路径时只应用命令行覆盖，两步都允许设置启动期字段。
  static Result<Void> loadConfig(config::IConfig &cfg, const String &path, const std::vector<config::KeyValue> &flags);

  // 供配置监听器推送模板，拒绝推送时也记录来源描述和错误。
  static Result<Void> updateConfig(const String &configContent, const String &configDesc);

  // 供管理请求直接修改当前配置，调用者可选择先渲染更新文本。
  static Result<Void> hotUpdateConfig(const String &update, bool render);

  // 用节点上下文预检推送内容，缺少应用或配置时跳过并返回成功。
  static Result<Void> validateConfig(const String &configContent, const String &configDesc);

  // 供查询请求按键导出 TOML，键的解析错误原样返回。
  static Result<String> getConfigString(std::string_view configKey);

  // 外层失败时没有预览，内层试更新失败时仍可取得渲染文本。
  static Result<std::pair<String, Result<String>>> renderConfig(const String &configContent,
                                                                bool testUpdate,
                                                                bool isHotUpdate);

  // 返回最近一次推送尝试的记录副本，尚未记录时为空。
  static std::optional<app::ConfigUpdateRecord> getLastConfigUpdateRecord();

  // 返回静态管理器缓存的比对状态，首次比对前默认为 NORMAL。
  static ConfigStatus getConfigStatus();

 protected:
  // 构造时把当前实例登记为静态配置接口的访问目标。
  ApplicationBase();
  // 基类析构不清除全局指针，外部访问须在实例销毁前结束。
  ~ApplicationBase() = default;

  // 单阶段启动和默认主循环据此决定是否使用 IB 设备。
  bool onlyUseTcp() const { return onlyUseTcp_; }

  // 由具体应用收回服务器及启动阶段仍持有的资源。
  virtual void stop() = 0;

  // 默认等待停止请求、信号或设备故障，派生类可替换事件循环。
  virtual int mainLoop();

 public:
  // 先消费各组配置参数，把剩余参数留给 Folly。
  virtual Result<Void> parseFlags(int *argc, char ***argv) = 0;

  // 完成各自的配置加载与启动步骤，失败结果由 run 按致命错误处理。
  virtual Result<Void> initApplication() = 0;

  // 借出运行配置供静态接口访问，空指针表示没有可操作的配置。
  virtual config::IConfig *getConfig() = 0;

  // 为模板提供节点信息，默认空指针让渲染器构造缺省上下文。
  virtual const flat::AppInfo *info() const { return nullptr; }

  // 默认允许监听器推送，两阶段应用可按启动配置来源拒绝。
  virtual bool configPushable() const { return true; }

  // 更新成功后在应用锁内调用，默认无需额外保存配置。
  virtual void onConfigUpdated() {}

  // 省略参数即跳过单阶段的 IB 初始化和默认循环的 IB 巡检，两阶段启动器独立初始化设备。
  void setOnlyUseTcp(bool value = true) { onlyUseTcp_ = value; }

 private:
  // 供其他线程观察初始化成功，停服时不会复位。
  std::atomic<bool> initialized_{false};
  // 实例级停止请求，允许在主循环开始等待前就置位。
  std::atomic<bool> stopping_{false};
  // 默认检查 IB 故障，运行过程中没有为模式切换提供同步。
  bool onlyUseTcp_{false};
};

// 允许传入空服务器，非测试环境仍依次关闭监控和 IB 管理器。
void stopAndJoin(net::Server *server);
}  // namespace hf3fs
