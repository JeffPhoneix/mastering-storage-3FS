#include "common/serde/Serde.h"

#include <exception>
#include <folly/dynamic.h>
#include <folly/json.h>
#include <sstream>
#include <type_traits>
#include <utility>

#include "common/serde/TypeName.h"
#include "common/utils/MagicEnum.hpp"
#include "toml.hpp"

namespace hf3fs::serde {

// 用独立类型选择 JSON 特化，让头文件只需前置声明节点。
struct JsonObject : public folly::dynamic {
  // 沿用 dynamic 的构造方式，栈里可同时容纳对象、数组和标量。
  using dynamic::dynamic;
};
// 以 TOML 节点区分另一套表、数组和空值规则。
struct TomlObject : public toml::value {
  // 继承底层构造函数，便于从表或数组直接创建栈帧。
  using basic_value::basic_value;
};

// 默认使用头文件指定的可读模式，起始栈为空。
template <>
Out<JsonObject>::Out() = default;
// 只有 JSON 输出允许调用方显式选择 RPC 表示。
template <IsJsonOrToml T>
Out<T>::Out(JsonMode mode)
  requires std::is_same_v<T, JsonObject>
    // 保存模式供嵌套字段复用，避免载荷退化成诊断摘要。
    : mode_(mode) {}
// 在节点类型完整可见处释放栈中的动态对象。
template <>
Out<JsonObject>::~Out() = default;

// JSON 对普通结构和内联表采用相同的对象表示。
template <>
int Out<JsonObject>::tableBegin(bool) {
  // 新对象先独立入栈，直到 end 才接入父节点。
  root_.push_back(JsonObject{JsonObject::object});
  // 文本表无需计算字节长度，返回占位起点。
  return 0;
}
// 为即将逐项写入的序列建立数组。
template <>
void Out<JsonObject>::arrayBegin() {
  // 即使没有元素，栈上也保留空数组节点。
  root_.push_back(JsonObject{JsonObject::array});
}

// 完成当前容器，将嵌套结果归入上一级。
template <>
void Out<JsonObject>::end() {
  // 只有根节点时留在栈底，供 toString 读取。
  if (root_.size() > 1) {
    // 先移出完整子树，避免弹栈后引用失效。
    auto value = std::move(root_.back());
    // 弹出后栈顶重新指向父数组或待配对的键。
    root_.pop_back();
    // 按与标量相同的规则插入刚完成的容器。
    add(std::move(value));
  }
}

// 将可选值的存在标记转换为 JSON 表示。
template <>
void Out<JsonObject>::value(Optional has) {
  // 有值时正文已先写入，只有缺值才需补节点。
  if (has == Optional::NullOpt) {
    // 写入显式 null，数组中的空项也会保留位置。
    add(nullptr);
  }
}

// 按当前栈形状决定新值是数组元素、字段值还是待配对的键或根。
template <>
template <>
void Out<JsonObject>::add(auto &&v) {
  // 顶层为数组时优先追加，避免误用更外层对象。
  if (inArray()) {  // in array.
    // 转发元素并保持序列遍历顺序。
    root_.back().push_back(std::forward<decltype(v)>(v));
  // 键下方是对象时，新值与该键组成成员。
  } else if (inTable()) {  // in table.
    // 取走键并保留其存储，直至插入父对象。
    auto key = std::move(root_.back());
    // 移除临时键后才可通过栈顶操作对象。
    root_.pop_back();
    // 将键和值一起交给 dynamic 管理。
    root_.back().insert(std::move(key), std::forward<decltype(v)>(v));
  } else {
    // 尚无接收容器或正在写字段名，先把节点压栈。
    root_.push_back(std::forward<decltype(v)>(v));
  }
}

// 判断是否已有一个等待值的对象成员名。
template <>
bool Out<JsonObject>::inTable() {
  // 至少需要父对象和键两层才能向下查看。
  return root_.size() >= 2 && root_[root_.size() - 2].isObject();
}
// 判断下一项能否直接追加到数组。
template <>
bool Out<JsonObject>::inArray() {
  // 空栈尚无根，不能读取栈顶类型。
  return !root_.empty() && root_.back().isArray();
}

// 将完成的根节点渲染为 JSON 字符串。
template <>
std::string Out<JsonObject>::toString(bool sortKeys, bool prettyFormatting) {
  // 排序和缩进只作用于本次文本生成。
  folly::json::serialization_opts opts;
  // 按调用方要求决定是否对对象键排序。
  opts.sort_keys = sortKeys;
  // 调试格式可打开缩进和换行。
  opts.pretty_formatting = prettyFormatting;
  // 没有输出节点时返回空串，有根时只序列化栈底。
  return root_.empty() ? "" : folly::json::serialize(root_.front(), opts);
}

// TOML 输出从空栈开始构造配置树。
template <>
Out<TomlObject>::Out() = default;
// 在 TOML 节点定义可见处销毁容器及其子树。
template <>
Out<TomlObject>::~Out() = default;

// 结构和映射都用 TOML 表承载，忽略内联提示。
template <>
int Out<TomlObject>::tableBegin(bool) {
  // 建立空表，后续键值逐项写入。
  root_.emplace_back(TomlObject::table_type{});
  // 与通用表接口配合，结束时无需使用起点。
  return 0;
}
// 开启一段按顺序追加的 TOML 数组。
template <>
void Out<TomlObject>::arrayBegin() {
  // 先建立容器，使零元素数组也能输出。
  root_.emplace_back(TomlObject::array_type{});
}

// 根据栈顶上下文把输入转成 TOML 节点。
template <>
template <>
void Out<TomlObject>::add(auto &&v) {
  // 保留传入值的引用类别，允许接管临时对象。
  using T = decltype(v);
  // 数组元素没有单独的键。
  if (inArray()) {  // in array.
    // 直接追加到当前数组末尾。
    root_.back().push_back(std::forward<T>(v));
  // 父表上方已有字段名时消费这一对键值。
  } else if (inTable()) {  // in table.
    // 在移除键节点前取出它持有的字符串。
    auto key = std::move(root_.back().as_string().str);
    // 恢复父表作为栈顶。
    root_.pop_back();
    // 按键赋值，同名项会被当前值替换。
    root_.back()[key] = std::forward<T>(v);
  } else {
    // 根值或刚收到的字段名先单独存入栈中。
    root_.emplace_back(std::forward<T>(v));
  }
}

// 检查栈顶是否是等待配值的表键。
template <>
bool Out<TomlObject>::inTable() {
  // 向下看一层识别父表，空栈和单节点都无法配对。
  return root_.size() >= 2 && root_[root_.size() - 2].is_table();
}
// 确定当前节点是否直接接收序列元素。
template <>
bool Out<TomlObject>::inArray() {
  // 先排除空栈，再查询 TOML 类型。
  return !root_.empty() && root_.back().is_array();
}

// 关闭 TOML 子表或数组，复用通用插入规则。
template <>
void Out<TomlObject>::end() {
  // 根节点无需再向上合并。
  if (root_.size() > 1) {
    // 先接管子树，避免弹栈时一并销毁内容。
    auto value = std::move(root_.back());
    // 露出父数组或先前压入的键。
    root_.pop_back();
    // 将完整子树写到对应字段或数组位置。
    add(std::move(value));
  }
}

// TOML 缺少对应的空值字面量，空项不生成值节点。
template <>
void Out<TomlObject>::value(Optional has) {
  // 表中缺值时撤回待配对的键，数组中则不追加元素，因此空项不会像 JSON 的 null 那样占位。
  if (has == Optional::NullOpt && inTable()) {
    // 丢弃孤立的键，避免下一字段被当作它的值。
    root_.pop_back();
  }
}

// TOML 使用固定格式，忽略 JSON 接口的排序和美化参数。
template <>
std::string Out<TomlObject>::toString(bool /*sortKeys*/, bool /*prettyFormatting*/) {
  // 还没有根节点时不能调用格式化器。
  if (root_.empty()) {
    // 无输出时约定返回空串。
    return "";
  }
  // 用流接收格式化后的完整配置文本。
  std::stringstream ss;
  // 以 80 列和浮点往返所需的有效位数格式化根节点。
  ss << toml::format(root_.front(), 80, std::numeric_limits<toml::floating>::max_digits10, false, true);
  // 返回独立字符串，调用者无需持有输出栈。
  return ss.str();
}

// 在实现文件实例化 JSON 输出，集中依赖底层动态类型。
template class Out<JsonObject>;
// 同样为 TOML 提供可链接的输出实现。
template class Out<TomlObject>;

// 将底层 dynamic 子节点接入统一输入接口，沿用父节点模式。
template <>
In<JsonObject>::In(const folly::dynamic &obj, JsonMode mode)
    : In(static_cast<const JsonObject &>(obj), mode) {}

// 局部 JSON 树只活到本次调用结束，HTTP 方法若需在返回后使用字符串，须让请求对象持有字符副本。
Result<Void> In<JsonObject>::parse(std::string_view str, std::function<Result<Void>(const JsonObject &)> func) {
  try {
    // 由 Folly 把完整文本解析成动态节点。
    auto dynamic = folly::parseJson(str);
    // 顶层 null 在进入回调前被拒绝，嵌套 null 另由可选字段处理。
    if (dynamic.isNull()) {
      // 返回 JSON 格式错误，此处诊断包含输入原文。
      return MAKE_ERROR_F(StatusCode::kSerdeInvalidJson, "Json is invalid: {}", str);
    }
    // 直接传回字段解码结果，回调结束后局部树即将销毁。
    return func(static_cast<const JsonObject &>(dynamic));
  // 解析和回调都在此异常边界内。
  } catch (const std::exception &e) {
    // 标准异常统一转为 kSerdeInvalidJson，回调正常返回的错误则保留原状态码。
    return MAKE_ERROR_F(StatusCode::kSerdeInvalidJson, "Json is invalid: {}", e.what());
  }
  // 正常路径和标准异常分支都已返回，其他异常会向外传播，执行不到此处。
  return MAKE_ERROR_F(StatusCode::kSerdeInvalidJson, "Json is invalid");
}

// 在当前对象中按字段名借用子节点。
Result<In<JsonObject>> In<JsonObject>::parseKey(std::string_view key) const {
  // 先检查键存在，避免对缺失键执行 at。
  if (obj_.count(key)) {
    // 继承父节点模式，只有 Rpc 模式下 InlineData 等特化才会尝试解码 Base64。
    return In(obj_.at(key), mode_);
  }
  // 缺键交给上层决定是容忍缺省字段还是拒绝变体。
  return makeError(StatusCode::kSerdeKeyNotFound, fmt::format("type is {}", magic_enum::enum_name(obj_.type())));
}

// 进入反射字段遍历前要求当前值为对象。
Result<In<JsonObject>> In<JsonObject>::parseTable() const {
  // 仅对象支持后续按名查询。
  if (obj_.isObject()) {
    // 复用当前输入视图，底层树仍由解析方持有。
    return *this;
  }
  // 类型不符时连同实际类型返回表错误。
  return makeError(StatusCode::kSerdeNotTable, fmt::format("type is {}", magic_enum::enum_name(obj_.type())));
}

// 严格读取 JSON 布尔值。
Result<bool> In<JsonObject>::parseBoolean() const {
  // 数字零和一不会被当作布尔节点。
  if (obj_.isBool()) {
    // 检查通过后取出原生布尔值。
    return obj_.getBool();
  }
  // 此处布尔类型不符也沿用整数错误码。
  return makeError(StatusCode::kSerdeNotInteger, fmt::format("type is {}", magic_enum::enum_name(obj_.type())));
}

// 为各种目标整数宽度提供统一的有符号读值。
Result<int64_t> In<JsonObject>::parseInteger() const {
  // 仅接受整数节点，浮点节点即使数值为整也会被拒绝。
  if (obj_.isInt()) {
    // 返回节点中的整数，目标类型转换由上层完成。
    return obj_.getInt();
  }
  // 拒绝通过字符串或其他节点隐式转换整数。
  return makeError(StatusCode::kSerdeNotInteger, fmt::format("type is {}", magic_enum::enum_name(obj_.type())));
}

// 浮点目标可以接收两类 JSON 数字。
Result<double> In<JsonObject>::parseFloat() const {
  // 先排除字符串等非数值节点。
  if (obj_.isNumber()) {
    // 把整数或浮点数统一转换为 double。
    return obj_.asDouble();
  }
  // 非数值返回实际节点类型供调用方定位。
  return makeError(StatusCode::kSerdeNotNumber, fmt::format("type is {}", magic_enum::enum_name(obj_.type())));
}

// 提供借用字符串，避免为中间类型名另行分配。
Result<std::string_view> In<JsonObject>::parseString() const {
  // 仅允许读取真正的字符串节点。
  if (obj_.isString()) {
    // 返回视图的有效期受原 dynamic 字符串限制。
    return std::string_view{obj_.getString()};
  }
  // 非字符串不会被自动渲染成文本。
  return makeError(StatusCode::kSerdeNotString, fmt::format("type is {}", magic_enum::enum_name(obj_.type())));
}

// 从带 type 和 value 的对象拆出变体标签及载荷。
Result<std::pair<std::string_view, In<JsonObject>>> In<JsonObject>::parseVariant() const {
  // 外层若非对象就无法按键定位两个成员。
  RETURN_AND_LOG_ON_ERROR(parseTable());
  // 先定位决定候选类型的标签。
  auto keyResult = parseKey("type");
  // 标签缺失时立即返回，不能按普通结构缺省。
  RETURN_AND_LOG_ON_ERROR(keyResult);
  // 名字只需借用到上层完成类型匹配。
  std::string_view typeName;
  // 标签存在但不是字符串同样终止解析。
  RETURN_AND_LOG_ON_ERROR(deserialize(typeName, *keyResult));
  // 载荷保留为节点，等选出具体类型再解析。
  auto valueResult = parseKey("value");
  // 即使类型名未知也要求有载荷键。
  RETURN_AND_LOG_ON_ERROR(valueResult);
  // 两个返回项都依赖同一棵 JSON 树。
  return std::make_pair(typeName, *valueResult);
}

// 对已经找到的节点判断是否需要继续解析正文。
Result<Void> In<JsonObject>::parseOptional(Optional &optional) const {
  // 只有显式 null 代表无值，零和空串都是有效正文。
  optional = obj_.isNull() ? Optional::NullOpt : Optional::HasValue;
  // 判别本身不消费或改写节点。
  return Void{};
}

// 返回容器项数和持有具体迭代器的擦除类型指针。
Result<std::pair<uint32_t, std::unique_ptr<void, void (*)(void *)>>> In<JsonObject>::parseContainer() const {
  // 对象迭代需要同时保留键和值。
  if (obj_.isObject()) {
    // 用 items 的迭代器类型配对后续 fetchKey 和 fetchValue。
    using It = decltype(obj_.items().begin());
    // 从对象池取存储并在首个键值位置构造迭代器。
    auto it = ObjectPool<It>::get(obj_.items().begin());
    // 按项数控制上层循环，零项时不会解引用起点。
    return std::pair<uint32_t, std::unique_ptr<void, void (*)(void *)>>{
        obj_.size(),
        // 将迭代器所有权转入带专用删除器的指针。
        std::unique_ptr<void, void (*)(void *)>{reinterpret_cast<void *>(it.release()),
                                                // 析构时还原池指针，正常结束和错误早退都会归还存储。
                                                [](void *p) { ObjectPool<It>::Ptr{reinterpret_cast<It *>(p)}; }}};
  // 数组只需遍历元素，使用另一种迭代器。
  } else if (obj_.isArray()) {
    // 类型须与 fetchAndNext 的还原方式一致。
    using It = decltype(obj_.begin());
    // 从首元素位置开始，池只管理游标的存储。
    auto it = ObjectPool<It>::get(obj_.begin());
    // 一起交出元素数量和独占的遍历状态。
    return std::pair<uint32_t, std::unique_ptr<void, void (*)(void *)>>{
        obj_.size(),
        // 释放原池指针的所有权，避免两个持有者重复回收。
        std::unique_ptr<void, void (*)(void *)>{reinterpret_cast<void *>(it.release()),
                                                // 通过具体数组迭代器的删除器析构并回池。
                                                [](void *p) { ObjectPool<It>::Ptr{reinterpret_cast<It *>(p)}; }}};
  }
  // 标量无法提供容器游标，拒绝进入元素循环。
  return makeError(StatusCode::kSerdeNotContainer, fmt::format("type is {}", magic_enum::enum_name(obj_.type())));
}

// 取出当前数组元素并把调用者的迭代器推进一项。
In<JsonObject> In<JsonObject>::fetchAndNext(std::unique_ptr<void, void (*)(void *)> &it) const {
  // 这里要求 parseContainer 创建的是数组游标。
  using It = decltype(obj_.begin());
  // 按引用还原游标，递增会保留到下次调用。
  auto &realIt = *reinterpret_cast<It *>(it.get());
  // 先借用当前位置的节点并继承解析模式。
  In in(*realIt, mode_);
  // 在返回子输入前定位下一项，边界由外层计数控制。
  ++realIt;
  // 返回的节点仍属于原数组。
  return in;
}

// 读取对象当前项的键，保持位置供随后取值。
Result<std::string_view> In<JsonObject>::fetchKey(std::unique_ptr<void, void (*)(void *)> &it) const {
  // 键值对游标与数组游标不可互换。
  using It = decltype(obj_.items().begin());
  // 从独占指针取出实际的 items 迭代器。
  auto &realIt = *reinterpret_cast<It *>(it.get());
  // 通用映射解码要求键可作为字符串视图读取。
  if (UNLIKELY(!realIt->first.isString())) {
    // 不接受非字符串键，也不推进游标。
    return makeError(StatusCode::kSerdeNotString, fmt::format("type is {}", magic_enum::enum_name(obj_.type())));
  }
  // 借用键的字符数据供上层构造目标键。
  return std::string_view{realIt->first.getString()};
}

// 从刚才读键的同一位置取得值节点。
In<JsonObject> In<JsonObject>::fetchValue(std::unique_ptr<void, void (*)(void *)> &it) const {
  // 使用与取键时一致的对象迭代器类型。
  using It = decltype(obj_.items().begin());
  // 不复制也不递增游标，交由 next 统一推进。
  auto &realIt = *reinterpret_cast<It *>(it.get());
  // 为映射值继承父输入的 JSON 模式。
  return In(realIt->second, mode_);
}

// 完成一对键值后显式切换到下一对。
void In<JsonObject>::next(std::unique_ptr<void, void (*)(void *)> &it) const {
  // 取回对象项迭代器的具体类型。
  using It = decltype(obj_.items().begin());
  // 直接修改上层持有的遍历状态。
  auto &realIt = *reinterpret_cast<It *>(it.get());
  // 每处理一个源表项前进一步，即使转换后的键重复、目标映射没有增加元素。
  ++realIt;
}

// 将 toml 库返回的值包装为只读输入，底层对象仍归调用者。
template <>
In<TomlObject>::In(const toml::value &obj)
    : obj_(static_cast<const TomlObject &>(obj)) {}

// 从内存文本解析 TOML，并在局部树有效时调用消费者。
Result<Void> In<TomlObject>::parse(std::string_view str, std::function<Result<Void>(const TomlObject &)> func) {
  // 复制视图指定范围，构造解析库需要的输入流。
  std::istringstream in{std::string{str}};
  // 把结果存放在 try 块外，供后面的回调借用。
  toml::value value;
  try {
    // 先完成文法解析再尝试填充业务对象。
    value = toml::parse(in);
  // 此异常边界只覆盖库解析，回调在块外执行。
  } catch (const std::exception &e) {
    // 将解析异常转成带诊断的 TOML 错误。
    return makeError(StatusCode::kSerdeInvalidToml, "Toml is invalid: {}", e.what());
  }
  // 同步传递解码结果，返回后局部节点及其字符串失效。
  return func(static_cast<const TomlObject &>(value));
}

// StorageTarget::load 先把文件解到临时配置中，字段解码成功后还要核对配置才能安装。
Result<Void> In<TomlObject>::parseFile(const Path &path, std::function<Result<Void>(const TomlObject &)> func) {
  // 由本次调用持有文件解析得到的根节点。
  toml::value value;
  try {
    // 将路径转成库接受的文件名并解析。
    value = toml::parse(path.string());
  // 文件读取或解析产生的标准异常在这里汇合。
  } catch (const std::exception &e) {
    // 诊断附带路径，便于区分不同存储目标的配置失败。
    return makeError(StatusCode::kSerdeInvalidToml,
                     fmt::format("Toml file is invalid: {}, path {}", e.what(), path.string()));
  }
  // 文件解析成功后才调用字段解码，保留其具体错误。
  return func(static_cast<const TomlObject &>(value));
}

// 在 TOML 表内按反射名称查找字段。
Result<In<TomlObject>> In<TomlObject>::parseKey(std::string_view keyIn) const {
  // 为底层表构造拥有字符存储的字符串键。
  std::string key{keyIn};
  // 确认存在后再按键访问，避免创建缺失项。
  if (obj_.count(key)) {
    // 子输入借用表内值，生命周期取决于父树。
    return In(static_cast<const TomlObject &>(obj_.at(key)));
  }
  // 缺少字段时返回查找错误，由结构解码选择缺省行为。
  return makeError(StatusCode::kSerdeKeyNotFound, fmt::format("type is {}", magic_enum::enum_name(obj_.type())));
}

// 验证 TOML 节点能否按字段名遍历。
Result<In<TomlObject>> In<TomlObject>::parseTable() const {
  // 只有表支持后续按字段名查找，数组和标量在这里返回类型错误。
  if (obj_.is_table()) {
    // 输入本身已指向目标表，直接复制视图。
    return *this;
  }
  // 非表节点报告实际 TOML 类型。
  return makeError(StatusCode::kSerdeNotTable, fmt::format("type is {}", magic_enum::enum_name(obj_.type())));
}

// 配置布尔字段只接受 TOML 布尔值。
Result<bool> In<TomlObject>::parseBoolean() const {
  // 先确认类型再使用无异常访问接口。
  if (obj_.is_boolean()) {
    // 提取原值，无需把数字转换为真假。
    return obj_.as_boolean(std::nothrow);
  }
  // 布尔不匹配与 JSON 路径一样报告整数错误。
  return makeError(StatusCode::kSerdeNotInteger, fmt::format("type is {}", magic_enum::enum_name(obj_.type())));
}

// 提供整数中间值供不同宽度的目标字段使用。
Result<int64_t> In<TomlObject>::parseInteger() const {
  // 要求节点以 TOML 整数形式保存。
  if (obj_.is_integer()) {
    // 类型匹配后直接读取有符号整数。
    return obj_.as_integer(std::nothrow);
  }
  // 浮点值不会在此截断为整数。
  return makeError(StatusCode::kSerdeNotInteger, fmt::format("type is {}", magic_enum::enum_name(obj_.type())));
}

// 浮点配置允许写成整数或带小数的数值。
Result<double> In<TomlObject>::parseFloat() const {
  // 优先保留已有的浮点表示。
  if (obj_.is_floating()) {
    // 直接取出 TOML 浮点数。
    return obj_.as_floating(std::nothrow);
  }
  // 整数字面量也可用于浮点目标。
  if (obj_.is_integer()) {
    // 交给返回类型完成到 double 的转换。
    return obj_.as_integer(std::nothrow);
  }
  // 其余类型无法作为数字解析。
  return makeError(StatusCode::kSerdeNotNumber, fmt::format("type is {}", magic_enum::enum_name(obj_.type())));
}

// 从配置树借用字符串内容。
Result<std::string_view> In<TomlObject>::parseString() const {
  // 先排除日期、数字等非字符串节点。
  if (obj_.is_string()) {
    // 视图指向 TOML 节点持有的字符，不能独立延长寿命。
    return std::string_view{obj_.as_string(std::nothrow)};
  }
  // 类型错误时不尝试格式化替代。
  return makeError(StatusCode::kSerdeNotString, fmt::format("type is {}", magic_enum::enum_name(obj_.type())));
}

// 拆分 TOML 变体表，留待通用代码按名称分派。
Result<std::pair<std::string_view, In<TomlObject>>> In<TomlObject>::parseVariant() const {
  // 表结构错误时停止，避免向标量查询字段。
  RETURN_AND_LOG_ON_ERROR(parseTable());
  // 查询表示候选类型的必需键。
  auto keyResult = parseKey("type");
  // 缺少 type 时无法选择候选。
  RETURN_AND_LOG_ON_ERROR(keyResult);
  // 名字借用当前配置树的存储。
  std::string_view typeName;
  // 通过字符串解码校验标签类型。
  RETURN_AND_LOG_ON_ERROR(deserialize(typeName, *keyResult));
  // 取出尚未按候选类型解析的正文。
  auto valueResult = parseKey("value");
  // 缺少 value 时不能构造完整变体。
  RETURN_AND_LOG_ON_ERROR(valueResult);
  // 交回名称和输入视图，上层负责具体候选的解码。
  return std::make_pair(typeName, *valueResult);
}

// 在节点存在时判断是否需要读取可选正文。
Result<Void> In<TomlObject>::parseOptional(Optional &optional) const {
  // 仅未初始化节点表示空，缺键由外层字段遍历另行处理。
  optional = obj_.is_uninitialized() ? Optional::NullOpt : Optional::HasValue;
  // 设置标记后即可让上层决定是否递归。
  return Void{};
}

// 把 TOML 表或数组适配为计数和独占游标。
Result<std::pair<uint32_t, std::unique_ptr<void, void (*)(void *)>>> In<TomlObject>::parseContainer() const {
  // 表以键值对为遍历单位。
  if (obj_.is_table()) {
    // 保存具体表迭代器类型，供删除器恢复。
    using It = decltype(obj_.as_table(std::nothrow).begin());
    // 就地构造指向表首项的池化游标。
    auto it = ObjectPool<It>::get(obj_.as_table(std::nothrow).begin());
    // 交给调用者按表项总数控制访问次数。
    return std::pair<uint32_t, std::unique_ptr<void, void (*)(void *)>>{
        obj_.size(),
        // 转移所有权后由擦除类型的指针负责回收。
        std::unique_ptr<void, void (*)(void *)>{reinterpret_cast<void *>(it.release()),
                                                // 退出遍历时恢复池指针，析构游标并归还存储。
                                                [](void *p) { ObjectPool<It>::Ptr{reinterpret_cast<It *>(p)}; }}};
  // 数组分支为顺序读元素准备游标。
  } else if (obj_.is_array()) {
    // 数组迭代器对应 fetchAndNext 的类型约定。
    using It = decltype(obj_.as_array(std::nothrow).begin());
    // 借用数组起点，原数组仍在解析树中。
    auto it = ObjectPool<It>::get(obj_.as_array(std::nothrow).begin());
    // 返回元素数，空数组不会触发取值调用。
    return std::pair<uint32_t, std::unique_ptr<void, void (*)(void *)>>{
        obj_.size(),
        // 将数组游标移交给统一的指针接口。
        std::unique_ptr<void, void (*)(void *)>{reinterpret_cast<void *>(it.release()),
                                                // 即使元素解码失败也会经专用删除器归还池存储。
                                                [](void *p) { ObjectPool<It>::Ptr{reinterpret_cast<It *>(p)}; }}};
  }
  // 其他 TOML 类型没有可遍历的键值或元素。
  return makeError(StatusCode::kSerdeNotContainer, fmt::format("type is {}", magic_enum::enum_name(obj_.type())));
}

// 一次取出数组当前位置并推进，供向量或集合解码。
In<TomlObject> In<TomlObject>::fetchAndNext(std::unique_ptr<void, void (*)(void *)> &it) const {
  // 仅可传入由数组分支创建的迭代器。
  using It = decltype(obj_.as_array(std::nothrow).begin());
  // 还原被擦除的迭代器引用以共享进度。
  auto &realIt = *reinterpret_cast<It *>(it.get());
  // 在递增前记录当前元素对应的输入。
  In in(*realIt);
  // 由外部项数限制推进次数。
  ++realIt;
  // 返回借用当前元素的子输入。
  return in;
}

// 取表键时暂不移动，下一步还要读取同项的值。
Result<std::string_view> In<TomlObject>::fetchKey(std::unique_ptr<void, void (*)(void *)> &it) const {
  // 表键由底层表迭代器的 first 提供。
  using It = decltype(obj_.as_table(std::nothrow).begin());
  // 还原表迭代器，调用者保留所有权。
  auto &realIt = *reinterpret_cast<It *>(it.get());
  // 直接借用 TOML 字符串键供目标键转换。
  return std::string_view{realIt->first};
}

// 对已读取键的表项创建值输入。
In<TomlObject> In<TomlObject>::fetchValue(std::unique_ptr<void, void (*)(void *)> &it) const {
  // 继续使用表分支创建的游标类型。
  using It = decltype(obj_.as_table(std::nothrow).begin());
  // 读取位置与上一次 fetchKey 保持一致。
  auto &realIt = *reinterpret_cast<It *>(it.get());
  // 借用 second 供递归解析，暂不推进。
  return In(realIt->second);
}

// 仅在上层处理完一整对键值后调用。
void In<TomlObject>::next(std::unique_ptr<void, void (*)(void *)> &it) const {
  // 按表项而非数组元素解释传入游标。
  using It = decltype(obj_.as_table(std::nothrow).begin());
  // 通过引用更新调用者持有的位置。
  auto &realIt = *reinterpret_cast<It *>(it.get());
  // 下轮取键将从下一项开始。
  ++realIt;
}

}  // namespace hf3fs::serde
