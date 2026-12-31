#include "common/utils/ConfigBase.h"

#include <boost/filesystem.hpp>
#include <fmt/format.h>
#include <folly/init/Init.h>
#include <folly/logging/xlog.h>
#include <gflags/gflags.h>
#include <iostream>

#include "common/utils/FileUtils.h"
#include "common/utils/VersionInfo.h"

// IConfig::init 在路径为空时跳过文件，应用框架还可改用本地默认值或向启动器取模板。
DEFINE_string(cfg, "", "Path to .toml config file");
// 请求导出文件与命令行覆盖后的配置，整体验证失败也允许查看。
DEFINE_bool(dump_cfg, false, "Dump current config to stdout");
// 在读取配置文件之前导出初始值，优先于导出合并结果。
DEFINE_bool(dump_default_cfg, false, "Dump default config to stdout");
// 两种导出共用目的路径，留空时写到标准输出。
DEFINE_string(dump_path, "", "Dump path");

namespace hf3fs::config {

// 从参数中抽走指定前缀的配置项，原地压紧其余参数供后续解析器使用。
Result<std::vector<KeyValue>> parseFlags(std::string_view prefix, int &argc, char *argv[]) {
  // 按出现顺序保存独立字符串，重复键留给调用者依次应用。
  std::vector<KeyValue> result;

  // 固定原始读取上界，后面会复用 argc 作为写入位置。
  int cnt = argc;
  // 保留程序名，从第二个槽位开始写回未消费的参数。
  argc = 1;
  // 依次检查原参数，独立传值的选项会在循环体内多消耗一个槽位。
  for (int i = 1; i < cnt; ++i) {
    // parse key.
    // 先借用参数文本，截取键值时无需改写原字符串。
    std::string_view key = argv[i];
    // 前缀不匹配的参数仍归其他选项解析器处理。
    if (!key.starts_with(prefix)) {
      // 写指针不会越过当前读位置，未处理的参数仍然可读。
      argv[argc++] = argv[i];
      continue;
    }
    // 去掉调用方指定的前缀，保留配置树内部的点分路径。
    key.remove_prefix(prefix.size());

    // parse value.
    // 只用首个等号分隔，值中其余等号按原文保留。
    auto pos = key.find('=');
    std::string_view value;
    // 没有等号时要求下一个参数提供值。
    if (pos == std::string_view::npos) {
      // 只检查剩余个数，形似选项的下一个参数也会被消费。
      if (i + 1 < cnt) {
        // 同步推进读位置，防止下一轮把值当成键。
        value = argv[++i];
      } else {
        // 末尾缺值即报参数错误，已经压紧的参数列表不会恢复。
        return makeError(StatusCode::kInvalidArg, fmt::format("No value for config key {}", key));
      }
    } else {
      // 等号后即使为空也作为显式值交给后续类型解析。
      value = key.substr(pos + 1);
      // 截掉值部分，后续查找只使用键名。
      key = key.substr(0, pos);
    }

    // 在命令行存储发生变化前复制两个视图的内容。
    result.emplace_back(key, value);
  }

  // 剩余参数以新的 argc 为界，压紧后不会在 argv[argc] 补空指针。
  return result;
}

// 应用层用此函数读取 HF_3FS_CONF_OVERRIDES，再结合实际配置筛选键名。
std::vector<KeyValue> parseEnvOverrides(const char *envName) {
  std::vector<KeyValue> result;
  // getenv 返回借用指针，只在本次拆分中使用。
  const char *raw = std::getenv(envName);
  // 未设置与空串都表示没有环境覆盖。
  if (!raw || !*raw) return result;

  // 用剩余文本视图记录下一个待处理片段。
  std::string_view str(raw);
  // 每轮消费一个逗号分隔的片段，保留重复项的先后顺序。
  while (!str.empty()) {
    // 值内的逗号同样是分隔符，这里没有转义步骤。
    auto comma = str.find(',');
    // 找不到逗号时取出余下的全部字符。
    auto segment = str.substr(0, comma);
    // 先推进视图，后续即使跳过坏片段也不会重复读取。
    str = (comma == std::string_view::npos) ? std::string_view{} : str.substr(comma + 1);

    // 连续逗号产生的空段不构成覆盖项。
    if (segment.empty()) continue;
    // 只拆第一个冒号，让地址中的端口分隔符保留在值里。
    auto colon = segment.find(':');
    // 无冒号的片段被忽略，不阻断后面的有效项。
    if (colon == std::string_view::npos) continue;  // skip malformed entries
    // 原样复制两侧文本，空键和空值也会进入结果。
    result.emplace_back(segment.substr(0, colon), segment.substr(colon + 1));
  }
  // applyEnvConfigOverrides 会跳过废弃键，未知键触发 DFATAL，若继续执行则剔除该键。
  return result;
}

// 直接装载 TOML 并应用命令行覆盖，不渲染模板也不叠加环境覆盖，未启用应用框架的 FUSE 走此入口。
Result<Void> IConfig::init(int *argc, char ***argv, bool follyInit /* = true */) {
  // --config. 既可指定静态项也可指定热更新项，文件路径等选项留给 gflags。
  constexpr std::string_view configPrefix = "--config.";
  // 1. parse command line flags.
  // 先从调用方的参数数组摘出配置，避免 Folly 把点分键当成未知选项。
  auto parseFlagsResult = parseFlags(configPrefix, *argc, *argv);
  // 选项结构不完整时停止初始化，尚未加载任何文件。
  if (UNLIKELY(!parseFlagsResult)) {
    XLOGF(ERR, "Parse config from command line flags failed: {}", parseFlagsResult.error());
    // 对外统一返回配置值错误，具体缺值的键已记入日志。
    return makeError(StatusCode::kConfigInvalidValue);
  }
  // 调用者可关闭这里的 Folly 初始化，自行负责其余选项。
  if (follyInit) {
    // 只把压紧后仍在 argc 范围内的参数交给 Folly。
    folly::init(argc, argv);
  }
  // 默认值导出发生在应用任何外部配置之前。
  if (FLAGS_dump_default_cfg) {
    // 未给目的路径时把当前对象的 TOML 打到标准输出。
    if (FLAGS_dump_path.empty()) {
      std::cout << toString() << std::endl;
    } else {
      // 先序列化完整配置，再交给文件工具写出。
      auto res = storeToFile(FLAGS_dump_path, toString());
      // 写失败只记录错误，下面仍按导出流程退出。
      if (res.hasError()) {
        XLOGF(ERR, "Open file {} failed: {}", FLAGS_dump_path, res.error());
      }
    }
    // 默认值导出不进入正常启动和校验流程。
    exit(0);
  }

  // 2. load config from toml files.
  // 省略文件时直接在当前值上应用命令行覆盖。
  if (!FLAGS_cfg.empty()) {
    toml::parse_result parseResult;
    // 路径检查在下方 try 之外，exists 自身抛出的异常不会转成配置错误码。
    if (UNLIKELY(!boost::filesystem::exists(FLAGS_cfg))) {
      auto msg = fmt::format("Config file {} not found", FLAGS_cfg);
      XLOG(ERR, msg);
      // 返回含路径的错误，后面的命令行参数无法补救缺失文件。
      return makeError(StatusCode::kConfigInvalidValue, std::move(msg));
    }
    try {
      // 文件先整体解析为 TOML 表，语法通过后才开始逐项赋值。
      parseResult = toml::parse_file(FLAGS_cfg);
    // 单独保留 TOML 解析器给出的定位信息。
    } catch (const toml::parse_error &e) {
      std::stringstream ss;
      ss << e;
      XLOGF(ERR, "Parse config file [{}] failed: {}", FLAGS_cfg, ss.str());
      // 以解析错误区分文件语法问题和后续字段校验失败。
      return makeError(StatusCode::kConfigParseError);
    // 其他标准异常归入配置值错误。
    } catch (std::exception &e) {
      XLOGF(ERR, "Parse config file [{}] failed: {}", FLAGS_cfg, e.what());
      return makeError(StatusCode::kConfigInvalidValue);
    }

    // 启动装载允许改变禁止热更新的字段，并沿表结构执行分节回调。
    auto updateResult = update(parseResult, /* isHotUpdate = */ false);
    // 表更新中途失败会留下此前写入的值，调用者应停止启动。
    if (UNLIKELY(!updateResult)) {
      XLOGF(ERR, "Load config file [{}] failed: {}", FLAGS_cfg, updateResult.error());
      // 文件装载错误在初始化边界统一转换为无效配置值。
      return makeError(StatusCode::kConfigInvalidValue);
    }
  }

  // 3. load config from command line flags.
  // 文件之后逐项应用命令行，后面的同名参数可以覆盖前面的成功写入。
  for (auto &[key, value] : parseFlagsResult.value()) {
    // 废弃节下的路径也整条忽略，兼容仍传旧键的启动命令。
    if (isDeprecated(key)) {
      XLOGF(INFO, "Ignoring deprecated command-line config key: {}", key);
      // 下一项继续解析，无需为旧键构造 TOML。
      continue;
    }
    // 按点分路径找到叶项，利用其声明类型决定值的写法。
    auto findResult = find(key);
    // 未注册的键不能通过命令行创建新配置项。
    if (UNLIKELY(!findResult)) {
      XLOGF(ERR, "Item {} is not found: {}", key, findResult.error());
      // 查找失败终止后续覆盖，已经应用的文件值仍在。
      return makeError(StatusCode::kConfigInvalidValue);
    }
    // 借用当前对象内的配置项，其生命周期由配置对象管理。
    auto &item = *findResult.value();
    // 字符串类与枚举补上三引号，其余类型直接按 TOML 字面量解析。
    auto toml = item.isParsedFromString() ? fmt::format(R"(v = """{}""")", value) : fmt::format("v = {}", value);

    toml::parse_result parseResult;
    try {
      // 用临时键 v 解析单个值，避免再次构造整条节路径。
      parseResult = toml::parse(toml);
    // 记录带临时键的解析上下文以定位非法字面量。
    } catch (const toml::parse_error &e) {
      std::stringstream ss;
      ss << e;
      XLOGF(ERR, "Parse toml {} failed: {}", toml, ss.str());
      // 语法失败时还没有调用该项的更新函数。
      return makeError(StatusCode::kConfigParseError);
    // 非 TOML 解析异常沿初始化的无效值路径退出。
    } catch (std::exception &e) {
      XLOGF(ERR, "Parse toml {} failed: {}", toml, e.what());
      return makeError(StatusCode::kConfigInvalidValue);
    }

    // 直接写叶项，绕过父节回调，多个命令行项之间也不检查跨字段约束。
    auto updateResult = item.update(*parseResult["v"].node(), /* isHotUpdate = */ false, key);
    // 类型转换或单项检查失败时不再处理剩余命令行参数。
    if (UNLIKELY(!updateResult)) {
      XLOGF(ERR, "Load config from toml {} failed: {}", toml, updateResult.error());
      // 叶项的具体错误保留在日志中，启动方收到统一的无效值状态。
      return makeError(StatusCode::kConfigInvalidValue);
    }
  }

  // 4. validate config.
  // 命令行覆盖全部完成后才递归检查有效子节、未赋值的默认项和跨字段约束。
  auto validateResult = validate();
  // 全量校验失败时根据是否仅导出配置决定能否继续。
  if (UNLIKELY(!validateResult)) {
    // 正常启动必须拒绝未通过校验的配置。
    if (!FLAGS_dump_cfg) {
      XLOGF(ERR, "Check default result failed: {}", validateResult.error());
      // 返回失败前不会回滚已经完成的覆盖。
      return makeError(StatusCode::kConfigInvalidValue);
    } else {
      // 导出模式保留告警，允许检查未通过校验的最终值。
      XLOGF(WARN, "Check default result failed: {}", validateResult.error());
    }
  }

  // 只有前面的解析和字段更新都成功，才可能导出合并结果。
  if (FLAGS_dump_cfg) {
    // 空路径选择标准输出，便于直接检查实际生效的覆盖顺序。
    if (FLAGS_dump_path.empty()) {
      std::cout << toString() << std::endl;
    } else {
      // 指定文件时写出与标准输出相同的配置内容。
      auto res = storeToFile(FLAGS_dump_path, toString());
      // 导出写入错误只记日志，不改变进程退出码。
      if (res.hasError()) {
        XLOGF(ERR, "Open file {} failed: {}", FLAGS_dump_path, res.error());
      }
    }
    // 导出完成即结束进程，调用方不会继续启动服务。
    exit(0);
  }
  // 正常返回表示文件、参数和最终校验均已通过。
  return Void{};
}

// 将内存中的配置文本转换为表，热更新限制由调用者传入。
Result<Void> IConfig::update(std::string_view str, bool isHotUpdate) {
  try {
    // 先完整解析文本，语法错误不会触碰原配置。
    auto table = toml::parse(str);
    // 虚调用进入具体配置节，直接透传字段和整体验证结果。
    return update(table, isHotUpdate);
  // TOML 语法异常携带位置，写入日志后返回专用错误码。
  } catch (const toml::parse_error &e) {
    std::stringstream ss;
    ss << e;
    XLOGF(ERR, "Parse config failed: {}", ss.str());
    // 调用方可以据此区分语法失败和合法 TOML 的更新失败。
    return makeError(StatusCode::kConfigParseError);
  // 解析或表更新期间抛出的其他标准异常转成参数错误。
  } catch (std::exception &e) {
    XLOGF(ERR, "Parse config failed: {}", e.what());
    return makeError(StatusCode::kInvalidArg);
  }
}

// 路径入口每次调用都会重新检查并读取文件。
Result<Void> IConfig::update(const Path &path, bool isHotUpdate) {
  // 路径不存在时返回错误，检查路径本身抛出的异常不在下方捕获范围内。
  if (UNLIKELY(!boost::filesystem::exists(path))) {
    auto msg = fmt::format("Config file {} not found", path);
    XLOG(DBG, msg);
    // 将文件路径随错误传回，便于定位缺失的配置来源。
    return makeError(StatusCode::kConfigInvalidValue, std::move(msg));
  }
  try {
    // 将路径转换为解析器接受的字符串，读取完整 TOML 表。
    auto table = toml::parse_file(path.string());
    // 文件来源不改变热更新权限，仍按调用方传入的模式分发。
    return update(table, isHotUpdate);
  // 这里统一捕获标准异常，文件语法异常也会映射到参数错误。
  } catch (std::exception &e) {
    XLOGF(ERR, "Parse config file {} failed: {}", path.string(), e.what());
    return makeError(StatusCode::kInvalidArg);
  }
}

// 按输入顺序将每条覆盖单独还原成嵌套表，逐条触发配置节更新。
Result<Void> IConfig::update(const std::vector<KeyValue> &updates, bool isHotUpdate) {
  // app_detail::initConfig 先传入环境覆盖，再传入命令行覆盖，后一次成功写入的同名键优先。
  // 每个键都要单独通过沿途各节的 overallValidate，不能靠后一个键补救前一个键造成的冲突。
  for (auto &[key, value] : updates) {
    // 命中废弃键或其下级路径时跳过整条覆盖。
    if (isDeprecated(key)) continue;
    // 先确认路径指向叶项，再依据叶项类型决定是否给值加引号。
    auto findResult = find(key);
    // 缺失中间节和缺失叶项都在这里转换成找不到配置键。
    if (UNLIKELY(!findResult)) {
      XLOGF(ERR, "Item {} is not found: {}", key, findResult.error());
      // 首个未知键即终止本批处理。
      return makeError(StatusCode::kConfigKeyNotFound);
    }
    // 只借用该项查询类型，实际写入从根表开始。
    auto &item = *findResult.value();

    // Rewrite the key as a quoted dotted toml key and apply it through the table-based
    // update() so the update walks the section chain and fires config callbacks. Updating
    // the item in place would skip all callbacks and break hot-update semantics.
    // 例如将 base.groups#1.network_type 写成 "base"."groups#1"."network_type"，避免井号被当成注释起点。
    std::string quotedKey;
    // 从首段开始逐段包引号，直到消费完最后一个名称。
    for (size_t begin = 0;;) {
      // 以当前段起点为界查找下一个层级分隔符。
      auto pos = key.find('.', begin);
      quotedKey += fmt::format(R"("{}")", std::string_view(key).substr(begin, pos - begin));
      // 未找到分隔符表示本次已追加末段。
      if (pos == std::string::npos) {
        break;
      }
      // 将点放在引号之外，解析器才能按层级创建子表。
      quotedKey += '.';
      // 从分隔符后的首字符继续处理下一段。
      begin = pos + 1;
    }
    // 字符串类和枚举只补三引号，反斜杠仍由 TOML 解释，其余类型须提供合法字面量。
    auto toml = item.isParsedFromString() ? fmt::format(R"({} = """{}""")", quotedKey, value)
                                          : fmt::format("{} = {}", quotedKey, value);

    toml::parse_result parseResult;
    try {
      // 每次只解析当前覆盖项，重复键可分多轮生效。
      parseResult = toml::parse(toml);
    // 生成的键或值违反 TOML 语法时记录解析器诊断。
    } catch (const toml::parse_error &e) {
      std::stringstream ss;
      ss << e;
      XLOGF(ERR, "Parse toml {} failed: {}", toml, ss.str());
      // 返回解析失败，当前项尚未进入配置树。
      return makeError(StatusCode::kConfigParseError);
    // 其他标准异常按配置值错误返回。
    } catch (std::exception &e) {
      XLOGF(ERR, "Parse toml {} failed: {}", toml, e.what());
      return makeError(StatusCode::kConfigInvalidValue);
    }

    // 从根节递归下发热更新标志，让沿途各节都有机会通知订阅者。
    auto updateResult = update(parseResult, isHotUpdate);
    // 本轮失败即停止，先前各轮及本轮已写入的值和已执行的回调都不会回滚。
    if (UNLIKELY(!updateResult)) {
      XLOGF(ERR, "Load config from toml {} failed: {}", toml, updateResult.error());
      // 此接口把表更新返回的具体错误归并为无效值。
      return makeError(StatusCode::kConfigInvalidValue);
    }
  }
  // 空列表或所有未废弃的条目均成功时返回。
  return Void{};
}

}  // namespace hf3fs::config
