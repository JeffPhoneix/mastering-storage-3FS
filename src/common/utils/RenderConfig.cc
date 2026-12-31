#include "RenderConfig.h"

#include <jinja2cpp/template.h>
#include <jinja2cpp/user_callable.h>

#include "common/utils/StringUtils.h"
#include "common/utils/SysResource.h"
#include "fmt/core.h"

namespace hf3fs {
namespace {
// 模板标签函数要求传入对象里存在指定子映射，按值带出映射包装对象。
auto getMapFromGenericMap(const jinja2::GenericMap &m, const String &key) {
  // 先区分字段缺失，避免把缺少 tags 当成空标签集。
  if (!m.HasValue(key)) throw std::runtime_error(fmt::format("'{}' not found", key));
  // 暂存查询结果，使下面的类型指针在解引用时仍有效。
  auto v = m.GetValueByName(key);
  // 仅接受 Jinja 暴露的通用映射类型。
  const auto *vm = v.getPtr<jinja2::GenericMap>();
  // 字段存在但类型不对时向模板调用方报告结构错误。
  if (!vm) throw std::runtime_error(fmt::format("'{}' not GenericMap", key));
  // 复制映射包装对象，避免返回指向局部值的指针。
  return *vm;
}

// 通用取值器按模板参数决定缺失时抛错还是返回空值。
template <typename T, bool ThrowIfMissing>
std::conditional_t<ThrowIfMissing, T, std::optional<T>> getValueFromGenericMap(const jinja2::GenericMap &m,
                                                                               const String &key) {
  // 在映射声明含有该键后才读取其实际值。
  if (m.HasValue(key)) {
    auto value = m.GetValueByName(key);
    // 按要求的类型取指针，这里不做跨类型转换。
    auto *p = value.getPtr<T>();
    // 命中后复制内容，返回结果不依赖局部包装对象的地址。
    if (p) return *p;
  }
  // 必填模式把字段不存在和类型不匹配都视为缺值。
  if constexpr (ThrowIfMissing)
    throw std::runtime_error(fmt::format("'{}' missing", key));
  else
    // 可选模式允许调用者自行选择缺值时的判断结果。
    return std::nullopt;
}

// 标签值以字符串视图传入，读取后复制到拥有存储的字符串里。
template <bool ThrowIfMissing>
std::conditional_t<ThrowIfMissing, String, std::optional<String>> getStringFromGenericMap(const jinja2::GenericMap &m,
                                                                                          const String &key) {
  // 标签不存在时直接进入缺值分支。
  if (m.HasValue(key)) {
    auto value = m.GetValueByName(key);
    // 按模板库使用的视图类型取值，其他类型不会隐式转成文本。
    auto s = value.getPtr<nonstd::string_view>();
    // 在局部模板值销毁之前复制视图内容。
    if (s) return String(*s);
  }
  // 必填字符串取不到时通过异常报告键名。
  if constexpr (ThrowIfMissing)
    throw std::runtime_error(fmt::format("'{}' missing", key));
  else
    // hasTagValue 使用可选模式，将空结果解释为不匹配。
    return std::nullopt;
}
}  // namespace

// 依次尝试日期、带分支的日期及旧式版本号，只有整段匹配才采用该格式。
Result<flat::ReleaseVersion> parseReleaseVersion(const String &str, const flat::ReleaseVersion &actual) {
  {
    // 先尝试只指定标签日期的简写。
    auto [r, tagDate] = scn::scan_tuple<uint32_t>(str, "{}");
    // 扫描到数字前缀但还有后缀时继续尝试更完整的格式。
    if (r && r.range().empty()) {
      // 仅替换日期，分支、补丁和构建标识都沿用实际版本。
      return flat::ReleaseVersion(actual.getIsReleaseVersion(),
                                  tagDate,
                                  actual.getPatchVersion(),
                                  actual.getPipelineId(),
                                  actual.getCommitHashShort());
    }
  }
  // 带补丁号的格式依次尝试发布分支和开发分支。
  for (auto branch : {"rel", "dev"}) {
    // 将分支固定在两个数值占位符之间，避免把补丁号读入分支名。
    auto fmt = fmt::format("{{}}-{}-{{}}", branch);
    // 按日期和补丁号两个无符号整数读取。
    auto [r, tagDate, patchVersion] = scn::scan_tuple<uint32_t, uint32_t>(str, fmt);
    // 匹配完整后才覆盖简写中原本沿用的补丁号。
    if (r && r.range().empty()) {
      // rel 标记发布版，构建流水线和提交标识仍取自当前程序。
      return flat::ReleaseVersion(std::string(branch) == "rel",
                                  tagDate,
                                  patchVersion,
                                  actual.getPipelineId(),
                                  actual.getCommitHashShort());
    }
  }
  {
    // 再尝试日期加分支文本的形式，这里没有限定分支取值。
    auto [r, tagDate, branch] = scn::scan_tuple<uint32_t, String>(str, "{}-{}");
    // 仅在整个输入被消费后使用这段分支文本。
    if (r && r.range().empty()) {
      // 只有 rel 会置发布标志，其他文本均按非发布版处理并沿用实际补丁号。
      return flat::ReleaseVersion(branch == "rel",
                                  tagDate,
                                  actual.getPatchVersion(),
                                  actual.getPipelineId(),
                                  actual.getCommitHashShort());
    }
  }
  {
    // 旧格式优先读取带流水线编号的三段版本号。
    auto [r, major, minor, patch, pipelineId] =
        scn::scan_tuple<uint8_t, uint8_t, uint8_t, uint32_t>(str, "{}.{}.{}-{}");
    // 四段完全匹配时使用输入中的流水线编号。
    if (r && r.range().empty()) {
      // 通过旧版字段布局构造目标，补入实际提交标识和构建时间。
      return flat::ReleaseVersion::fromV0(major,
                                          minor,
                                          patch,
                                          actual.commitHashShort,
                                          actual.buildTimeInSeconds,
                                          pipelineId);
    }
  }
  {
    // 最后尝试不带流水线编号的旧式三段版本号。
    auto [r, major, minor, patch] = scn::scan_tuple<uint8_t, uint8_t, uint8_t>(str, "{}.{}.{}");
    // 三个数字后不能再有未消费的版本后缀。
    if (r && r.range().empty()) {
      // 缺省的流水线编号与构建信息一起从实际版本复制。
      return flat::ReleaseVersion::fromV0(major,
                                          minor,
                                          patch,
                                          actual.commitHashShort,
                                          actual.buildTimeInSeconds,
                                          actual.buildPipelineId);
    }
    // 最后一次扫描本身失败时带回扫描器的错误码和诊断。
    if (!r) {
      return MAKE_ERROR_F(StatusCode::kInvalidArg,
                          "parse releaseVersion failed. SCN({}): {}",
                          toStringView(r.error().code()),
                          r.error().msg());
    }
    // 数字可读但有多余字符时，按未识别格式报告整个输入。
    return MAKE_ERROR_F(StatusCode::kInvalidArg, "parse releaseVersion failed: unknown format '{}'", str);
  }
}

// 为本次模板执行组装应用字段、环境和条件函数，只返回渲染后的文本。
Result<String> renderConfig(const String &configTemplate,
                            const flat::AppInfo *appInfo,
                            const std::map<String, String> *envs) {
  // 参数表的生命周期覆盖同步渲染，函数和值只供当前模板使用。
  jinja2::ValuesMap params;
  // 在外层作用域保留后备对象，版本比较回调执行时仍可访问。
  flat::AppInfo defaultAppInfo;
  // 启动器尚无应用信息时才补充本机信息。
  if (!appInfo) {
    // 以当前二进制的构建版本作为模板比较的左操作数。
    defaultAppInfo.releaseVersion = flat::ReleaseVersion::fromVersionInfo();
    // 让模板能按本次启动的进程号生成配置。
    defaultAppInfo.pid = SysResource::pid();
    // 从系统查询主机名，供按主机选择配置的模板使用。
    auto hostnameRes = SysResource::hostname();
    // 查询失败直接返回，不用空主机名继续选取配置。
    RETURN_ON_ERROR(hostnameRes);
    // 将查询结果转交给后备应用对象持有。
    defaultAppInfo.hostname = std::move(*hostnameRes);
    // 后续取值与回调共用这个指针，直到本次渲染返回。
    appInfo = &defaultAppInfo;
  }

  {
    // 把标签列表整理成模板可按名称访问的映射。
    jinja2::ValuesMap tags;
    // 按应用提供的顺序处理每个键值对。
    for (const auto &tp : appInfo->tags) {
      // 同名标签以后出现的值为准。
      tags[tp.key] = tp.value;
    }

    // 仅显式装入下面选取的应用属性。
    jinja2::ValuesMap app;
    // 节点强类型编号解包为模板可比较的数值。
    app["nodeId"] = appInfo->nodeId.toUnderType();
    // 暴露目标应用的主机名，传入应用信息时不再查询本机。
    app["hostname"] = appInfo->hostname;
    // 进程号取自所选应用，允许模板区分同机进程。
    app["pid"] = appInfo->pid;
    // 即使没有任何标签也提供空映射，供两个标签函数查询。
    app["tags"] = std::move(tags);
    // 允许同一模板依据集群标识选择参数。
    app["clusterId"] = appInfo->clusterId;

    // 将这些字段集中放在模板的 app 名下。
    params["app"] = std::move(app);
  }

  {
    // 独立收集模板环境，不修改进程本身的环境变量。
    jinja2::ValuesMap env;
    // 无前缀过滤地读取当前进程环境作为初值。
    for (const auto &[k, v] : SysResource::getAllEnvs()) {
      // 保持环境变量原始字符串类型。
      env[k] = v;
    }
    // 调用方可以为本次渲染指定额外环境。
    if (envs) {
      // 只处理显式给出的键，其他变量保留进程值。
      for (const auto &[k, v] : *envs) {
        // 后写入的值可替换同名进程变量。
        env[k] = v;
      }
    }
    // 模板通过 env 访问合并后的变量表。
    params["env"] = env;
  }

  // 注册按键判断标签存在性的函数，空字符串标签也算存在。
  params["hasTag"] = MakeCallable(
      [](const jinja2::GenericMap &app, const String &tagKey) {
        // 从模板实参中取标签映射，缺少映射会报告结构错误。
        auto tagsMap = getMapFromGenericMap(app, "tags");
        // 仅检查键，不读取或比较标签值。
        return tagsMap.HasValue(tagKey);
      },
      jinja2::ArgInfo{"app"},
      jinja2::ArgInfo{"tagKey"});

  // 注册同时检查标签名和文本值的条件函数。
  params["hasTagValue"] = MakeCallable(
      [](const jinja2::GenericMap &app, const String &tagKey, const String &tagValue) {
        // 先要求 app 具有标签映射，再区分单个标签是否存在。
        auto tagsMap = getMapFromGenericMap(app, "tags");
        // 指定标签缺失或类型不符时返回空值，允许条件走否定分支。
        auto value = getStringFromGenericMap<false>(tagsMap, tagKey);
        // 短路避免解引用空结果，存在时要求文本完全一致。
        return value && *value == tagValue;
      },
      jinja2::ArgInfo{"app"},
      jinja2::ArgInfo{"tagKey"},
      jinja2::ArgInfo{"tagValue"});

  // 将版本比较封装成模板函数，后面两个拼写共用一份实现。
  auto releaseVersionCompare = MakeCallable(
      // 首个映射参数只保留调用形式，实际版本来自本次渲染捕获的应用。
      [&](const jinja2::GenericMap &, const String &relation, const String &arg) -> bool {
        // 以目标应用版本作比较左值，也用它补齐右值省略的字段。
        auto actual = appInfo->releaseVersion;
        // 把模板参数 arg 按支持的版本格式解析为右值。
        auto expectRes = parseReleaseVersion(arg, actual);
        // 非法版本不能当作条件为假，否则会选中错误的配置分支。
        if (!expectRes) {
          // 将解析结果的错误消息转交模板调用边界。
          throw std::runtime_error(String(expectRes.error().message()));
        }
        // 取出完整目标版本，比较顺序由 ReleaseVersion 的运算符定义。
        auto expect = *expectRes;
        // 实际版本早于目标时满足严格上界。
        if (relation == "<") return actual < expect;
        // 非严格上界也允许两个版本相等。
        if (relation == "<=") return actual <= expect;
        // 新版相等判定只看日期、发布标志和补丁号。
        if (relation == "==") return actual == expect;
        // 严格下界要求实际版本排在目标之后。
        if (relation == ">") return actual > expect;
        // 包含下界时允许目标版本本身。
        if (relation == ">=") return actual >= expect;
        // 不等判断沿用同一套版本相等语义。
        if (relation == "!=") return actual != expect;
        // 六种运算符以外的关系直接报告为不支持。
        throw std::runtime_error(fmt::format("Unsupported relation: {}", relation));
      },
      jinja2::ArgInfo{"app"},
      jinja2::ArgInfo{"relation"},
      jinja2::ArgInfo{"arg"});

  // 保留少写一个字母的旧名称，使使用该拼写的模板仍可调用。
  params["relaseVersionCompare"] = releaseVersionCompare;
  // 正确拼写指向同一比较函数。
  params["releaseVersionCompare"] = releaseVersionCompare;

  // 每次渲染单独构造模板，避免复用其他输入的加载状态。
  jinja2::Template tpl;
  // 加载模板源文本，此时还没有代入应用参数。
  auto loadRes = tpl.Load(configTemplate);
  // 加载失败不进入执行阶段，返回模板库提供的诊断。
  if (!loadRes) {
    return makeError(StatusCode::kInvalidConfig,
                     fmt::format("Failed to render config: {}", loadRes.error().ToString()));
  }

  // 同步执行模板中的条件和替换，捕获的局部应用信息此时仍有效。
  auto res = tpl.RenderAsString(params);
  // 执行成功后交出文本，调用方决定是否继续试更新。
  if (res) {
    // 即使模板渲染成功，文本仍可能不符合目标配置的类型约束。
    return res.value();
  } else {
    // 渲染器返回失败时保留诊断并转换为项目的无效配置状态。
    return makeError(StatusCode::kInvalidConfig, fmt::format("Failed to render config: {}", res.error().ToString()));
  }
}
}  // namespace hf3fs
