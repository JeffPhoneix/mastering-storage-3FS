#pragma once

#include <atomic>
#include <fmt/format.h>
#include <folly/Likely.h>
#include <folly/ThreadLocal.h>
#include <folly/concurrency/AtomicSharedPtr.h>
#include <functional>
#include <iomanip>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <sstream>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/utils/AtomicValue.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/Path.h"
#include "common/utils/Result.h"
#include "common/utils/RobinHood.h"
#include "common/utils/StrongType.h"
#include "common/utils/Toml.hpp"
#include "common/utils/TypeTraits.h"

// 声明由配置实现文件定义的公共文件选项，启动器据此选择配置来源。
DECLARE_string(cfg);

namespace hf3fs {

/*
 * ConfigBase class with macro.
 * The supported value types:
 *  - std::string
 *  - int64_t
 *  - double
 *  - bool
 *  - enum
 *  - std::vector of above types
 */

// 为嵌入的子配置生成可写与只读访问器，构造时按字段名登记成员指针。
// 登记完成后才调用可选初始化器，允许父配置调整该子节的默认值。
#define CONFIG_OBJ(name, cls, ...) /* optional parameter: initializer */                                     \
 public:                                                                                                     \
  cls &name() { return name##_; }                                                                            \
  const cls &name() const { return name##_; }                                                                \
                                                                                                             \
 private:                                                                                                    \
  cls name##_;                                                                                               \
  [[maybe_unused]] bool name##Insert_ = [this]() {                                                           \
    using Self = std::decay_t<decltype(*this)>;                                                              \
    ConfigBase<Self>::sections_[#name] = reinterpret_cast<::hf3fs::config::IConfig Self::*>(&Self::name##_); \
    __VA_OPT__(__VA_ARGS__(name##_);)                                                                        \
    return true;                                                                                             \
  }()

// 对象数组预先构造全部槽位，容量最多为 4096，按元素大小递增成员偏移并登记为名称加井号和下标。
// 长度另存为原子值，默认启用一个槽位，传入初始化器时采用其返回值。
// 下标访问不检查有效长度，span 借用创建时的有效前缀，后来修改长度不会调整已有视图。
// 长度设置函数持节锁且只接受小于容量的值，表更新逐槽检查，允许恰好填满数组。
#define CONFIG_OBJ_ARRAY(name, cls, cap, ...) /* optional parameter: initializer */                          \
 public:                                                                                                     \
  cls &name(size_t idx) { return name##_[idx]; }                                                             \
  const cls &name(size_t idx) const { return name##_[idx]; }                                                 \
  size_t name##_length() const { return name##Length_; }                                                     \
  void set_##name##_length(size_t len) {                                                                     \
    auto lock = std::unique_lock(mutex_);                                                                    \
    if (len < k_capacity_##name) {                                                                           \
      name##Length_ = len;                                                                                   \
    }                                                                                                        \
  }                                                                                                          \
  auto name##_span() const->std::span<const cls> { return std::span{name##_.data(), name##_length()}; }      \
                                                                                                             \
 private:                                                                                                    \
  static constexpr size_t k_capacity_##name{cap};                                                            \
  static_assert(k_capacity_##name <= 4096u, "array cap should less than 4096");                              \
  std::array<cls, k_capacity_##name> name##_;                                                                \
  AtomicValue<size_t> name##Length_ = AtomicValue<size_t>([this]() -> size_t {                               \
    using Self = std::decay_t<decltype(*this)>;                                                              \
    ConfigBase<Self>::lengths_[#name] = reinterpret_cast<AtomicValue<size_t> Self::*>(&Self::name##Length_); \
    auto base = reinterpret_cast<::hf3fs::config::IConfig Self::*>(&Self::name##_);                          \
    static_assert(sizeof(base) == sizeof(uintptr_t), "sizeof(base) != sizeof(uintptr_t)");                   \
    for (auto i = 0ul; i < k_capacity_##name; ++i) {                                                         \
      ConfigBase<Self>::sections_[fmt::format(#name "#{}", i)] = base;                                       \
      *reinterpret_cast<uintptr_t *>(&base) += sizeof(cls);                                                  \
    }                                                                                                        \
    auto length = 1ul;                                                                                       \
    __VA_OPT__(length = __VA_ARGS__(name##_);)                                                               \
    return length;                                                                                           \
  }())

// 先在当前类内定义独立的配置节类型，再沿用子对象的注册和访问方式。
#define CONFIG_SECT(name, section)                     \
 protected:                                            \
  struct T##name : public ConfigBase<T##name> section; \
  CONFIG_OBJ(name, T##name)

// 由默认值推导存储类型和读取方式，在成员构造期间把名称绑定到叶项成员指针。
// name_getter 捕获 this，调用时按值返回当时的配置，调用前须保证所属对象仍存活。
// 生成的直接设置函数只执行单项检查，热更新权限和节回调由表更新路径负责。
#define CONFIG_ADD_ITEM(name, defaultValue, supportHotUpdated, ...) /* optional parameter: checker */   \
 private:                                                                                               \
  using T##name = ::hf3fs::config::ValueType<std::decay_t<decltype(defaultValue)>>;                     \
  using R##name = ::hf3fs::config::ReturnType<T##name>;                                                 \
                                                                                                        \
 public:                                                                                                \
  auto name##_getter() const {                                                                          \
    return [this] { return name(); };                                                                   \
  }                                                                                                     \
  R##name name() const { return name##_.value(); }                                                      \
  bool set_##name(R##name value) { return name##_.checkAndSet(value); }                                 \
                                                                                                        \
 private:                                                                                               \
  ::hf3fs::config::Item<T##name> name##_ = ::hf3fs::config::Item<T##name>(#name, defaultValue, [this] { \
    using Self = std::decay_t<decltype(*this)>;                                                         \
    ConfigBase<Self>::items_[#name] = reinterpret_cast<::hf3fs::config::IItem Self::*>(&Self::name##_); \
    return supportHotUpdated;                                                                           \
  }() __VA_OPT__(, ) __VA_ARGS__)

// 普通项允许启动赋值，运行时重放相同值仍可通过。
#define CONFIG_ITEM(name, defaultValue, ...) CONFIG_ADD_ITEM(name, defaultValue, false, __VA_ARGS__)
// 热更新项允许在运行时替换值，但仍受可选检查器约束。
#define CONFIG_HOT_UPDATED_ITEM(name, defaultValue, ...) CONFIG_ADD_ITEM(name, defaultValue, true, __VA_ARGS__)

// One declaration per config class/section; names are unquoted identifiers.
// 将旧字段名按逗号拆开并去除空白，登记在当前节供表更新和点分路径查询跳过。
#define CONFIG_DEPRECATED(...)                                                        \
 private:                                                                             \
  [[maybe_unused]] bool deprecatedInsert_ = [this]() {                                \
    std::istringstream names(#__VA_ARGS__);                                           \
    std::string name;                                                                 \
    while (std::getline(names, name, ',')) {                                          \
      std::erase_if(name, [](char c) { return c == ' ' || c == '\t' || c == '\n'; }); \
      ConfigBase<std::decay_t<decltype(*this)>>::deprecated_.insert(std::move(name)); \
    }                                                                                 \
    return true;                                                                      \
  }()

// 用普通配置项 type 选择子节，检查器只接受本节已登记的名称。
// 类型标记让完整导出只展开选中的子节，未选中的对象仍保留在注册表中。
#define CONFIG_VARIANT_TYPE(defaultType)                                        \
  CONFIG_ITEM(type, std::string{defaultType}, [this](const std::string &name) { \
    using Self = std::decay_t<decltype(*this)>;                                 \
    return ConfigBase<Self>::sections_.count(name);                             \
  });                                                                           \
                                                                                \
 public:                                                                        \
  constexpr static inline bool is_variant_type() { return true; }

namespace config {

// 叶项接口隐藏实际值类型，使同一配置节能遍历不同类型的成员。
struct IItem {
  // 允许通过基类析构具体叶项，查找得到的借用指针仍由所属配置管理。
  virtual ~IItem() = default;
  // 以完整路径标识当前值的检查错误，包括从未显式写入的默认值。
  virtual Result<Void> validate(const std::string &path) const = 0;
  // 从单个节点读取候选值，热更新时还要判断该项是否允许改变。
  virtual Result<Void> update(const toml::node &node, bool isHotUpdate, const std::string &path) = 0;
  // 按注册名将有值的字段写入调用方提供的表。
  virtual void toToml(toml::table &table) const = 0;
  // 通知文本覆盖入口是否需先将输入包装为 TOML 字符串。
  virtual bool isParsedFromString() const = 0;
  // 比较实际项类型和值，供配置差异遍历使用。
  virtual bool operator==(const IItem &other) const = 0;
  // 将单个值格式化为差异报告中的一侧文本。
  virtual String toString() const = 0;
};

// 配置接口只需知道订阅句柄的地址，具体注销行为在后面定义。
class ConfigCallbackGuard;

// 键是点分配置路径，值是尚未按目标字段类型解析的文本。
using KeyValue = std::pair<std::string, std::string>;

// 将整表和单项节点统一转换为配置导出使用的 TOML 文本。
inline std::string tomlToString(const toml::node &node) {
  std::stringstream ss;
  // 从默认格式选项中去掉缩进，嵌套层次仍由 TOML 键和表名表达。
  ss << toml::toml_formatter(node, toml::toml_formatter::default_flags & ~toml::format_flags::indentation);
  // 返回拥有自身存储的字符串，调用者无需保存流或节点。
  return ss.str();
}

// 应用层通过这个接口装载、试更新和导出不同服务的具体配置。
struct IConfig {
  // 让克隆和默认构造返回的基类智能指针能销毁完整派生对象。
  virtual ~IConfig() = default;

  // 返回当前具体配置的副本，试更新不会继承原对象的回调集合。
  virtual std::unique_ptr<IConfig> clonePtr() const = 0;

  // return a default constructed object
  // 用同一具体类型的初始值重建预期配置，供配置管理器对比运行值。
  virtual std::unique_ptr<IConfig> defaultPtr() const = 0;

  // validate configuration items one by one.
  // 从给定路径递归检查有效子节及叶项，空前缀表示从根开始。
  virtual Result<Void> validate(const std::string &path = {}) const = 0;

  // validate configuration items as a whole.
  // 派生配置可覆盖此处检查跨字段约束，默认没有额外限制。
  virtual Result<Void> overallValidate() const { return Void{}; }

  // update configuration. [thread safe]
  // 只更新表中出现的键，默认按热更新限制写入，经过的节各自执行回调和整体检查，不替代 validate。
  virtual Result<Void> update(const toml::table &table, bool isHotUpdate = true, const std::string &path = {}) = 0;

  // update configuration from a string. [thread safe]
  // 解析内存文本并直接更新当前对象，调用者明确指定是否按热更新限制写入。
  Result<Void> update(std::string_view str, bool isHotUpdate);

  // update configuration from a file. [thread safe]
  // 每次从指定文件装载表，路径不存在会返回配置值错误。
  Result<Void> update(const Path &path, bool isHotUpdate);

  // update configuration from a series of key-values. [thread safe]
  // 按列表顺序逐键更新，同一路径可多次触发回调。
  Result<Void> update(const std::vector<KeyValue> &updates, bool isHotUpdate);

  // remove callback guard.
  // 句柄销毁或主动解除订阅时按地址移除登记。
  virtual void removeCallbackGuard(ConfigCallbackGuard *guard) const = 0;

  // convert configuration to TOML. [thread safe]
  // 导出当前配置树，数组只输出有效长度内的元素。
  virtual toml::table toToml() const = 0;

  // convert configuration of specific section/item to TOML. [thread safe]
  // 空键导出全表，点分键可选中某一节或单个字段。
  virtual Result<toml::table> toToml(std::string_view key) const = 0;

  // find item by a key.
  // 成功时借用所属对象内的可写叶项，路径终点不能只是一个节。
  virtual Result<IItem *> find(std::string_view key) = 0;

  // 通过接口比较时不同配置类型直接判为不等。
  virtual bool operator==(const IConfig &other) const = 0;

  // 一条差异同时保留字段位置及两份配置的值文本。
  struct ItemDiff {
    // 从比较起点逐层拼接得到的点分键名。
    String key;
    // 发起比较的配置对象中该字段的值。
    String left;
    // 对照配置中同一字段的值。
    String right;
  };

  // 从根路径开始向调用者的缓冲区追加差异，传入位置须留有可写槽位。
  size_t diffWith(const IConfig &other, std::span<ItemDiff> diffs, size_t pos = 0) const {
    // 空前缀使首段键名前不出现多余的点。
    return diffWith(other, {}, diffs, pos);
  }

  // 递归沿用已有路径和写入位置，返回下一空位，写满即停止统计。
  virtual size_t diffWith(const IConfig &other, String path, std::span<ItemDiff> diffs, size_t pos) const = 0;

  // 先在副本试用文本，通过后再在原对象上重放，两个阶段不共用一把长锁。
  virtual Result<Void> atomicallyUpdate(std::string_view str, bool isHotUpdate) = 0;
  // 省略模式时按运行中配置处理，拒绝改变静态项。
  Result<Void> atomicallyUpdate(std::string_view str) { return atomicallyUpdate(str, /*isHotUpdate=*/true); }

  // 文件版试写和正式写入各读一次路径，期间文件内容可能变化。
  virtual Result<Void> atomicallyUpdate(const Path &path, bool isHotUpdate) = 0;
  // 调用方未指定模式时文件重载也受热更新限制。
  Result<Void> atomicallyUpdate(const Path &path) { return atomicallyUpdate(path, /*isHotUpdate=*/true); }

  // 整批键值先在同一副本上依序试写，成功后才向原对象逐条应用。
  virtual Result<Void> atomicallyUpdate(const std::vector<KeyValue> &updates, bool isHotUpdate) = 0;
  // 仅提供覆盖列表时默认使用热更新规则。
  Result<Void> atomicallyUpdate(const std::vector<KeyValue> &updates) {
    // 将模式显式传给具体配置的批量试写入口。
    return atomicallyUpdate(updates, /*isHotUpdate=*/true);
  }

  // 只在副本上执行文本更新，返回能否应用，不重放到当前对象。
  virtual Result<Void> validateUpdate(std::string_view str, bool isHotUpdate) = 0;
  // 在线校验请求默认检查热更新兼容性。
  Result<Void> validateUpdate(std::string_view str) { return validateUpdate(str, /*isHotUpdate=*/true); }

  // convert configuration to string. [thread safe]
  // 先生成当前配置表再格式化，供导出、状态记录和应用层持久化使用。
  std::string toString() const { return tomlToString(toToml()); }

  // 检查路径任一层是否已废弃，未登记的陌生键仍须另行查找。
  virtual bool isDeprecated(std::string_view key) const = 0;

  // initialize config from command line and config files.
  // 原地剥离命令行配置，默认初始化 Folly，导出模式会直接退出进程。
  Result<Void> init(int *argc, char ***argv, bool follyInit = true);
};

// 根据声明类型选择 TOML 可接受的表示，容器序列化也逐元素复用它。
template <class T>
struct ConfigValueToTomlNode {
  // 允许转发实际读取到的值或引用，转换规则以声明类型 T 为准。
  template <class V>
  auto operator()(V &&v) {
    // 枚举按名称保存，读取时可按同名字符串反查。
    if constexpr (std::is_enum_v<T>) {
      return magic_enum::enum_name(std::forward<V>(v));
    // TOML 整数使用有符号表示，这里直接转换而不做范围检查。
    } else if constexpr (std::is_same_v<T, uint64_t>) {
      return static_cast<int64_t>(v);
    // 路径写成字符串，避免把路径对象本身交给 TOML 库。
    } else if constexpr (std::is_same_v<T, Path>) {
      return v.string();
    // 嵌套配置元素递归产生表，可用于配置对象组成的数组。
    } else if constexpr (std::derived_from<T, IConfig>) {
      return v.toToml();
    // 提供文本表示的自定义类型优先采用自己的格式。
    } else if constexpr (requires { std::string(v.toString()); }) {
      return v.toString();
    // 字符串派生类型转换为普通字符串供 TOML 节点持有。
    } else if constexpr (std::is_base_of_v<std::string, std::decay_t<V>>) {
      return std::string{v};
    // 强类型先取底层值，再按底层类型继续选择序列化规则。
    } else if constexpr (IsStrongTyped<std::decay_t<V>>::value) {
      return ConfigValueToTomlNode<typename T::UnderlyingType>{}(v.toUnderType());
    } else {
      // 其余原生类型直接交给 TOML 构造节点。
      return std::forward<V>(v);
    }
  }
};

// 提取指定前缀的参数并压紧 argv，返回后以新的 argc 确定剩余范围。
Result<std::vector<KeyValue>> parseFlags(std::string_view prefix, int &argc, char *argv[]);

// Parse config overrides from an environment variable.
// Format: "dotted.key:value,dotted.key:value,..."
// Pairs are separated by ',', key and value are separated by the first ':'.
// 从指定变量复制覆盖项，忽略没有冒号的片段，不在此处查询具体配置。
std::vector<KeyValue> parseEnvOverrides(const char *envName);

// 调用方持有订阅句柄，配置节只保存其地址，句柄须在配置销毁前注销。
class ConfigCallbackGuard {
 public:
  // 将所属配置和可选函数绑定到句柄，实际登记由配置节加锁完成。
  explicit ConfigCallbackGuard(const config::IConfig *cfg, auto &&...f)
      // 仅借用配置地址，避免由订阅反向持有整个配置树。
      : cfg_(cfg),
        // 转发回调构造参数，也允许先创建没有函数的句柄。
        func_(std::forward<decltype(f)>(f)...) {}
  // 离开作用域时自动从所属配置的通知集合移除。
  ~ConfigCallbackGuard() { dismiss(); }

  // 替换函数本身不加节锁，调用方需与正在执行的通知错开。
  void setCallback(auto &&f) { func_ = std::forward<decltype(f)>(f); }
  // 更新线程同步执行已设置的函数，空函数直接跳过。
  void callCallback() { func_ ? func_() : void(); }
  // 先交换出原配置指针再申请注销，顺序重复调用不会再次移除。
  void dismiss() { cfg_ ? std::exchange(cfg_, nullptr)->removeCallbackGuard(this) : void(); }

 private:
  // 非空时指向负责移除本句柄的配置节，解除后置空。
  const config::IConfig *cfg_;
  // 句柄持有可调用对象，捕获的引用需由订阅方保证有效。
  std::function<void()> func_;
};

// 较大配置值以共享对象发布，每个线程用版本号判断能否复用本地引用。
template <class T>
class TLSStore {
 public:
  // 将初值移入共享对象，供不同线程首次读取时取得所有权。
  TLSStore(T &&value)
      : ptr_(std::make_shared<T>(std::move(value))) {}
  // 拷贝只共享当下的值对象，新存储拥有独立版本计数和线程缓存。
  TLSStore(const TLSStore &o)
      : ptr_(o.ptr_.load(std::memory_order_acquire)) {}

  // 引用借用本线程缓存的快照，若要跨缓存刷新或线程退出使用，应先复制值。
  const T &value() const {
    // 只访问当前线程在此存储实例上的缓存槽。
    auto &cache = *tlsCache_;
    // 版本号只用于判断缓存是否过期，两次加载之间若有写入，取得的指针可能更新。
    size_t latest = version_.load(std::memory_order_acquire);
    // 首次读取或检测到写入时才重新取得共享所有权。
    if (UNLIKELY(cache.version != latest)) {
      // 替换本线程的旧指针，其他线程仍可持有旧对象。
      cache.ptr = ptr_.load(std::memory_order_acquire);
      // 记下检查时的版本，若期间又有写入，下次读取仍能发现变化。
      cache.version = latest;
    }
    // 命中缓存时无需再次原子加载共享指针。
    return *cache.ptr;
  }

  // 写入方构造新对象，避免原地改变其他读者引用的内容。
  template <class V>
  void setValue(V &&value) {
    // 先发布新指针，让看到新版本的线程能够取得新值。
    ptr_.store(std::make_shared<T>(std::forward<V>(value)));
    // 再推进版本，已有线程在各自下次访问时刷新。
    ++version_;
  }

  // 赋值替换目标保存的快照，保留目标自己的线程缓存实例。
  TLSStore &operator=(const TLSStore &o) {
    // 从源存储原子取得共享指针，不复制源线程的缓存。
    ptr_.store(o.ptr_.load(std::memory_order_acquire));
    // 推进目标自己的版本，源与目标版本相同也能令旧缓存失效。
    ++version_;
    return *this;
  }

 private:
  // 初始版本为 1，与新线程缓存的零版本错开。
  std::atomic<uint64_t> version_ = 1;
  // 最新值由原子共享指针持有，替换后旧值由仍在使用它的缓存续存。
  folly::atomic_shared_ptr<T> ptr_{std::make_shared<T>()};
  // 每个线程把所持快照与上次观察到的版本放在一起。
  struct Cache {
    // 用只读共享所有权维持返回引用所依赖的对象。
    std::shared_ptr<const T> ptr;
    // 零表示尚未装入快照，首次访问必走刷新分支。
    uint64_t version = 0;
  };
  // 缓存按存储实例和线程隔离，读者不共用可变缓存槽。
  folly::ThreadLocal<Cache> tlsCache_;
};

// 可选项取内部类型，其余类型保持原样，方便共用节点转换逻辑。
template <class T>
using RemoveOptional = typename std::conditional_t<is_optional_v<T>, T, std::optional<T>>::value_type;
// 只让不超过八字节且可平凡复制的类型走小值路径。
template <class T>
inline constexpr bool IsPrimitive = std::is_trivially_copyable_v<T> && sizeof(T) <= 8;
// 小值读取直接返回副本，其他类型返回线程缓存提供的只读引用。
template <class T>
using ReturnType = std::conditional_t<IsPrimitive<T>, T, const T &>;
// 小值用可复制的原子包装，大值通过共享指针和线程缓存发布。
template <class T>
using StoreType = std::conditional_t<IsPrimitive<T>, AtomicValue<T>, TLSStore<T>>;
// 字符串字面量衰减后转成自有字符串，使之后的更新能替换其内容。
template <class T>
using ValueType = std::conditional_t<std::is_same_v<T, const char *>, std::string, T>;

// 将一个 TOML 标量转换为声明类型，容器结构由外层更新函数拆分。
template <typename T>
inline Result<T> tomlNodeToValue(const toml::node &node) {
  // 访问节点的实际类型，让每种源类型只实例化适用的转换。
  return node.visit([&](auto &&el) -> Result<T> {
    // 去掉访问器传来的引用和限定符，以识别 TOML 节点种类。
    using TE = std::decay_t<decltype(el)>;
    // 数组和表不能当作标量读取。
    if constexpr (!toml::is_value<TE>) {
      // 在访问内部值之前报告错误节点类型。
      return makeError(StatusCode::kConfigInvalidType, fmt::format("{} isn't value", typeid(TE).name()));
    } else {
      // 从标量包装中取得源值的 C++ 类型。
      using E = typename TE::value_type;

      // 源类型与目标完全一致时直接提取，布尔值也在此通过。
      if constexpr (std::is_same_v<T, E>) {
        return *el;
      // 其余来源即使能被 C++ 转成布尔值也要拒绝。
      } else if constexpr (std::is_same_v<T, bool>) {
        // do not allow any implicit conversion to bool
        return makeError(StatusCode::kConfigInvalidType,
                         fmt::format("implicit conversion from {} to bool is not allowed", typeid(E).name()));
      // 浮点字段另行限制允许的数值来源。
      } else if constexpr (std::is_floating_point_v<T>) {
        // TOML 整数和浮点数都可作为浮点字段的输入。
        if constexpr (std::is_same_v<E, int64_t> || std::is_floating_point_v<E>) {
          return *el;
        } else {
          // 字符串或布尔等类型在这里失败，不再尝试构造函数。
          return makeError(StatusCode::kConfigInvalidType,
                           fmt::format("{} is not int64_t or floating types", typeid(E).name()));
        }
      // 枚举只按名字解析，避免依赖底层整数编号。
      } else if constexpr (std::is_enum_v<T>) {
        // 要求节点提供字符串后才执行枚举反查。
        if constexpr (std::is_same_v<E, std::string>) {
          // 以目标枚举的已知名称匹配输入文本。
          auto opt = magic_enum::enum_cast<T>(*el);
          // 匹配成功后取出枚举值供字段检查器使用。
          if (opt) {
            return opt.value();
          } else {
            // 文本类型正确但名称不存在，归为值错误。
            return makeError(StatusCode::kConfigInvalidValue, fmt::format("Value {}", *el));
          }
        } else {
          // 非字符串枚举输入归为类型错误，与拼错名称区分。
          return makeError(StatusCode::kConfigInvalidType,
                           fmt::format("{} is enum but {} is not string", typeid(T).name(), typeid(E).name()));
        }
      // 自定义类型能通过静态工厂产生结果时优先使用工厂。
      } else if constexpr (requires { Result<T>{T::from(*el)}; }) {
        // 保留工厂给出的具体转换错误。
        return T::from(*el);
      // 没有适用工厂时尝试从源值直接构造目标类型。
      } else if constexpr (std::is_constructible_v<T, E>) {
        try {
          // 此处遵循目标构造规则，没有额外的整数范围检查。
          return T(*el);
        // 构造期间的标准异常在转换边界映射为类型错误。
        } catch (const std::exception &e) {
          return makeError(
              StatusCode::kConfigInvalidType,
              fmt::format("Throws when constructing T ({}), E is {}: ", typeid(T).name(), typeid(E).name(), e.what()));
        }
      } else {
        // 所有转换路径都不适用时同时报告目标类型与源类型。
        return makeError(StatusCode::kConfigInvalidType,
                         fmt::format("T is {}, E is {}", typeid(T).name(), typeid(E).name()));
      }
    }
  });
}

// 一个叶项封装存储、注册名称、运行时写权限与单项约束。
template <class T>
class Item : public IItem {
 public:
  // 成员构造时接收默认值和更新策略，默认值是否合规留给后续校验。
  Item(std::string name, T defaultValue, bool supportHotUpdate, std::function<bool(ReturnType<T>)> checker = nullptr)
      // 初始值直接进入按类型选择的存储。
      : value_(std::move(defaultValue)),
        // 保存当前节内的短名称，用于导出时创建键。
        name_(std::move(name)),
        // 保留宏声明的热更新权限，区别于每次调用传入的更新模式。
        supportHotUpdate_(supportHotUpdate),
        // 省略检查器时安装恒真函数，后续路径可直接调用。
        checker_(checker ? std::move(checker) : [](ReturnType<T>) { return true; }) {}

  // 小值返回原子读出的副本，大值借用当前线程所持快照。
  ReturnType<T> value() const { return value_.value(); }

  // 仅负责发布，不在这里重复执行检查器或发送节通知。
  template <class V>
  void setValue(V &&value) {
    // 将候选值转发给原子存储或共享快照存储。
    value_.setValue(std::forward<V>(value));
  }

  // 接口比较先验证动态类型，避免把不同模板实例当成同一布局。
  bool operator==(const IItem &other) const final {
    // 即使文本相同，类型不同的两个配置项也不相等。
    if (typeid(*this) != typeid(other)) {
      return false;
    }
    // 已确认类型一致，转入具体项的值比较。
    return *this == *reinterpret_cast<const Item *>(&other);
  }

  // 同一对象直接相等，其他同类型项只比较值，不比较名称或检查器。
  bool operator==(const Item &other) const { return this == std::addressof(other) || value() == other.value(); }

  // 允许直接与目标类型的候选值比较。
  bool operator==(const T &val) const { return value() == val; }

  // 为差异记录生成单项文本，避免把整个所属配置节写入结果。
  String toString() const final {
    // 临时表承接与完整导出相同的编码过程。
    toml::table table;
    // 复用叶项序列化，保持枚举、数组和映射的输出形式一致。
    toToml(table);
    // 按短名取回节点，省略的可选值会得到空指针。
    auto *view = table.get(name_);
    // 可选类型必须区分缺失节点和实际存储的空字符串。
    if constexpr (is_optional_v<T>) {
      // 未设置时用 nullopt 标示，只有差异文本包含该占位符。
      return view ? tomlToString(*view) : "nullopt";
    } else {
      // 普通字段直接格式化节点，去掉最外层的字段名。
      return tomlToString(*view);
    }
  }

  // 供宏生成的设置函数使用，调用者只得到单项检查是否通过。
  bool checkAndSet(ReturnType<T> value) {
    // 先检查候选值，拒绝时不发布任何变化。
    if (checker_(value)) {
      // 直接设置没有热更新模式参数，也不会触发节级回调。
      setValue(value);
      return true;
    }
    // 检查失败用布尔值告知调用方，旧值仍可读。
    return false;
  }

  // 根据目标容器类型分派更新，同时传递本次实际写权限和诊断路径。
  Result<Void> update(const toml::node &node, bool isHotUpdate, const std::string &path) final {
    try {
      // 冷装载一律允许赋值，热装载只有声明支持的字段能改变。
      bool enableUpdate = supportHotUpdate_ || !isHotUpdate;
      // 顺序容器和集合都要求输入数组，重复项规则在子函数中区分。
      if constexpr (is_vector_v<T> || is_set_v<T>) {
        // 将整份数组交给临时容器解析，通过后才替换当前值。
        return updateVectorOrSet(node, enableUpdate, path);
      // 映射从 TOML 表读取键值，而非逐个覆盖旧映射。
      } else if constexpr (is_map_v<T>) {
        // 把路径传给映射转换器用于报告坏值或重复键。
        return updateMap(node, enableUpdate, path);
      } else {
        // 标量和可选标量共用单节点更新流程。
        return updateNormal(node, enableUpdate, path);
      }
    // 捕获分派过程中未转换的标准异常，让调用方得到带路径的更新错误。
    } catch (const std::exception &e) {
      return makeError(StatusCode::kConfigUpdateFailed, fmt::format("name: {}, error: {}", path, e.what()));
    }
  }

  // 全量校验直接检查当前存储值，覆盖未出现在输入中的默认项。
  Result<Void> validate(const std::string &path) const final {
    // 检查器拒绝时报告完整路径，便于区分各节同名字段。
    if (!checker_(value())) {
      return makeError(StatusCode::kConfigValidateFailed, fmt::format("Check failed: {}", path));
    }
    // 本项通过后由所属配置继续检查其他字段。
    return Void{};
  }

  // 把当前字段按其容器形态写入调用者的表，键取登记时的短名。
  void toToml(toml::table &table) const override {
    // 顺序容器和集合都导出为 TOML 数组。
    if constexpr (is_vector_v<T> || is_set_v<T>) {
      // 即使容器没有元素也会写出空数组。
      toml::array array;
      // 沿容器自身的迭代次序逐项输出。
      for (const auto &item : value()) {
        // 按元素声明类型转换，嵌套配置对象也会展开为表。
        array.emplace_back(ConfigValueToTomlNode<typename T::value_type>{}(item));
      }
      // 数组构造完毕后一次放入目标表，覆盖同名节点。
      table.insert_or_assign(name_, std::move(array));
    // 映射单独构造内联表，保留其作为叶项的表示。
    } else if constexpr (is_map_v<T>) {
      toml::table inlineTable;
      // 遍历当前映射中的每一对名称和值。
      for (const auto &pair : value()) {
        // 保留原键，仅对映射值应用对应类型的转换。
        inlineTable.emplace(pair.first, ConfigValueToTomlNode<typename T::mapped_type>{}(pair.second));
      }
      // 标记为内联输出，避免将映射格式化成独立配置节。
      inlineTable.is_inline(true);
      // 用完整的内联表替换同名节点。
      table.insert_or_assign(name_, std::move(inlineTable));
    // 可选字段缺值时不生成 TOML 占位量。
    } else if constexpr (is_optional_v<T>) {
      // 只在内部值存在时解包。
      if (value().has_value()) {
        // 以内层类型编码，导出文本无需额外的可选包装。
        table.insert_or_assign(name_, ConfigValueToTomlNode<RemoveOptional<T>>{}(value().value()));
      }
    } else {
      // 其余字段直接以声明类型转换并写入。
      table.insert_or_assign(name_, ConfigValueToTomlNode<T>{}(value()));
    }
  }

  // 文本覆盖入口据此决定是否给用户提供的值补引号。
  bool isParsedFromString() const override {
    // 解开可选包装后，可从字符串构造的类型及枚举走字符串解析。
    return std::is_constructible_v<RemoveOptional<T>, std::string> || std::is_enum_v<RemoveOptional<T>>;
  }

 protected:
  // 标量更新先转换再校验，只有确实要改值时才检查热更新权限。
  Result<Void> updateNormal(const toml::node &node, bool enableUpdate, const std::string &path) {
    try {
      // 按可选项的内部类型读取节点，普通项保持原类型。
      auto res = tomlNodeToValue<RemoveOptional<T>>(node);
      // 转换失败时没有可供检查或发布的候选值。
      if (res.hasError()) {
        // 附加完整字段路径，把底层错误包装为单项更新失败。
        return makeError(StatusCode::kConfigUpdateFailed, fmt::format("name: {}, error: {}", path, res.error()));
      }
      // 即便候选值与旧值相同，也先执行字段检查器。
      if (!checker_(res.value())) {
        // 约束不满足时单独返回校验错误，保留原值。
        return makeError(StatusCode::kConfigValidateFailed, fmt::format("Check failed: {}", path));
      }
      // 相同值无需重新发布，静态项也允许在热更新中原样出现。
      if (res.value() != value()) {
        // 仅在当前模式允许写入时替换存储。
        if (enableUpdate) {
          // 移交已校验的结果，后续读者通过相应存储取得新值。
          setValue(std::move(res.value()));
        } else {
          // 对静态项的实际改动会中止本次表更新。
          return makeError(StatusCode::kConfigUpdateFailed, fmt::format("Not support hot update: {}", path));
        }
      }
      // 值未变化或已完成发布都按成功返回。
      return Void{};
    // 将转换、检查或存储抛出的标准异常连同字段路径返回。
    } catch (const std::exception &e) {
      return makeError(StatusCode::kConfigUpdateFailed, fmt::format("throws when update {}: {}", path, e.what()));
    }
  }

  // 将数组完整解析到候选容器，元素错误不会把半份数组写入当前项。
  Result<Void> updateVectorOrSet(const toml::node &node, bool enableUpdate, const std::string &path) {
    // 按目标元素类型决定逐项解析为配置表还是标量。
    using I = typename T::value_type;

    // 数组项不接受把单个值隐式包装成单元素数组。
    if (!node.is_array()) {
      return makeError(StatusCode::kConfigInvalidType, fmt::format("Not array: {}", path));
    }
    // 取得节点内部数组，生命周期由传入的 TOML 节点维持。
    auto arr = node.as_array();
    // 这里判断的是指针，长度为零的有效数组仍会进入整体验证。
    if (arr == nullptr) {
      return makeError(StatusCode::kConfigInvalidValue, fmt::format("Empty array: {}", path));
    }

    // 从空容器开始重建，输入中省略的旧元素不会保留。
    T tmp;
    // 按零起始下标读取，遇到首个无效元素即停止。
    for (size_t i = 0; i < arr->size(); ++i) {
      // 借用当前元素，避免复制整个嵌套表。
      const auto &e = (*arr)[i];
      // 先把两种元素解析方式统一为带错误状态的结果。
      auto res = [&]() -> Result<I> {
        // 元素本身是配置对象时要求每个输入元素都是表。
        if constexpr (std::derived_from<I, IConfig>) {
          // 非表元素无法装入子配置，在报错中标出数组下标。
          if (!e.is_table()) {
            return makeError(StatusCode::kConfigInvalidType, fmt::format("Not table: {}[{}]", path, i));
          }
          // 每个元素从自己的默认配置开始，不复用旧数组对应位置的值。
          I v;
          // 新元素内部按冷装载更新，外层容器是否可换由稍后的权限判断决定。
          RETURN_ON_ERROR(v.update(*e.as_table(), /*isHotUpdate=*/false));
          // 只有子表更新成功才将完整对象交给容器。
          return v;
        } else {
          // 普通元素复用标量转换，按内部类型读取可选元素。
          return tomlNodeToValue<RemoveOptional<I>>(e);
        }
      }();
      // 元素失败时放弃已构造的临时容器。
      if (res.hasError()) {
        // 在元素诊断之外补上所属数组的配置路径。
        return makeError(StatusCode::kConfigUpdateFailed, fmt::format("name: {}, error: {}", path, res.error()));
      }
      // 集合须检查插入结果，不能静默丢掉输入中的重复值。
      if constexpr (is_set_v<T>) {
        // 移入候选集合，同时取得是否真的新插入了元素。
        auto [it, succ] = tmp.emplace(std::move(res.value()));
        // 重复元素使整项失败，当前存储仍保持原样。
        if (!succ) {
          return makeError(StatusCode::kConfigUpdateFailed, fmt::format("name: {}, set value repeats", path));
        }
      } else {
        // 顺序容器照输入次序追加，允许相同元素重复出现。
        tmp.push_back(std::move(res.value()));
      }
    }
    // 所有元素转换后再执行容器级约束，空数组也要经过这里。
    if (!checker_(tmp)) {
      // 数组整体不合规时无需比较旧值或尝试发布。
      return makeError(StatusCode::kConfigValidateFailed, fmt::format("Array check failed: {}", path));
    }
    // 仅候选容器与现有内容不同时才需要写权限。
    if (tmp != value()) {
      // 热更新时由外层字段声明决定能否整体替换。
      if (enableUpdate) {
        // 发布已构造完毕的容器，读者无需经历逐项追加的中间状态。
        value_.setValue(std::move(tmp));
      } else {
        // 禁止热替换时丢弃候选容器并返回字段路径。
        return makeError(StatusCode::kConfigUpdateFailed, fmt::format("Not support hot update: {}", path));
      }
    }
    // 原样重放或完整替换成功后交还所属配置节。
    return Void{};
  }

  // 将输入表重建为整份映射，拒绝坏值和目标容器认定的重复键。
  Result<Void> updateMap(const toml::node &node, bool enableUpdate, const std::string &path) {
    // 只对映射值做类型转换，键来自 TOML 字段名。
    using I = typename T::mapped_type;

    // 输入必须是表，数组等节点不能转换为键值集合。
    if (!node.is_table()) {
      return makeError(StatusCode::kConfigInvalidType, fmt::format("Not map: {}", path));
    }
    // 借用节点的表视图读取每个键值对。
    auto table = node.as_table();
    // 指针无效才报错，合法空表可用于清空映射。
    if (table == nullptr) {
      return makeError(StatusCode::kConfigInvalidValue, fmt::format("Empty map: {}", path));
    }

    // 用新的空映射接收全部结果，避免失败时污染现有内容。
    T tmp;
    // 每轮先转换值，再把键和值一起放入候选映射。
    for (const auto &e : *table) {
      // 以目标映射的值类型解析当前节点。
      auto res = tomlNodeToValue<I>(e.second);
      // 第一个转换错误即中断，之前的候选条目随临时映射销毁。
      if (res.hasError()) {
        // 将底层诊断附在所属映射的路径之后返回。
        return makeError(StatusCode::kConfigUpdateFailed, fmt::format("name: {}, error: {}", path, res.error()));
      }
      // 复制键文本并移入转换结果，发布后不再依赖 TOML 表的存储。
      auto [it, succ] = tmp.emplace(std::string{e.first.str()}, std::move(res.value()));
      // 目标容器判定键已存在时不能用新值覆盖前一项。
      if (!succ) {
        // 返回重复键错误并指出发生冲突的名称。
        return makeError(StatusCode::kConfigRedundantKey,
                         fmt::format("name: {}, redundant key: {}", path, e.first.str()));
      }
    }
    // 完整映射构造后一次检查全部条目之间的约束。
    if (!checker_(tmp)) {
      // 检查器拒绝时不替换已有映射。
      return makeError(StatusCode::kConfigValidateFailed, fmt::format("Array check failed: {}", path));
    }
    // 同内容不会触发存储刷新，也无需热更新权限。
    if (tmp != value()) {
      // 仅冷装载或可热改映射允许发布新内容。
      if (enableUpdate) {
        // 整份移交给存储，原有而本次未提供的键随之移除。
        value_.setValue(std::move(tmp));
      } else {
        // 静态映射内容变化时以更新失败结束。
        return makeError(StatusCode::kConfigUpdateFailed, fmt::format("Not support hot update: {}", path));
      }
    }
    // 空表也遵循同样的检查与替换规则。
    return Void{};
  }

 private:
  // 叶项的当前值，小对象原子存取，大对象由线程缓存延长读取寿命。
  StoreType<T> value_;
  // 仅保存节内名称，诊断时的完整路径由遍历方构造。
  std::string name_;
  // 默认不允许热改，构造时由配置声明指定最终权限。
  bool supportHotUpdate_ = false;
  // 保存单项约束，既检查拟写入的值也参与全量验证。
  std::function<bool(ReturnType<T>)> checker_;
};

// 将当前名称追加到父路径，根节从首个名称开始，不加前导点。
inline std::string concat(const std::string &a, const std::string &b) { return a.empty() ? b : a + "." + b; }

}  // namespace config

// 让配置消费者可直接持有订阅句柄，无需依赖具体配置类型。
using config::ConfigCallbackGuard;

// 以具体配置类型作为模板参数，让注册的成员指针可以应用到当前对象及其副本。
template <class Parent>
class ConfigBase : public config::IConfig {
 protected:
  // 默认构造时由派生类的成员初始化器逐项填充注册表。
  ConfigBase() = default;
  // 副本沿用同一套成员位置，独立构造互斥量和空回调集合。
  ConfigBase(const ConfigBase &o)
      // 复制子节的成员指针，使用时再与副本对象结合。
      : sections_(o.sections_),
        // 叶项映射描述字段位置，实际值由派生类成员的拷贝构造取得。
        items_(o.items_),
        // 副本继续识别与原对象相同的旧配置名称。
        deprecated_(o.deprecated_),
        // 数组长度索引仍指向同类型对象内的长度成员。
        lengths_(o.lengths_) {}
  // 基类赋值保留目标的登记表和订阅，派生类赋值负责复制具体成员值。
  ConfigBase &operator=(const ConfigBase &) { return *this; }

 public:
  // 保留文本、文件和键值重载，避免被下面的表更新入口遮蔽。
  using config::IConfig::update;
  // 递归应用当前表，普通更新遇错立即停止，不回滚前面已经写入的成员。
  Result<Void> update(const toml::table &table, bool isHotUpdate = true, const std::string &path = {}) final {
    // 取得具体配置地址，后面用注册表中的成员指针定位实际子对象。
    auto self = reinterpret_cast<Parent *>(this);
    // 独占当前节直到回调和整体验证结束，递归进入子节时仍持有父节锁。
    auto lock = std::unique_lock(mutex_);

    // 先拒绝废弃名与在用字段的冲突，避免把有效更新误当旧键跳过。
    RETURN_ON_ERROR(validateDeprecatedNames());

    // 按 TOML 表的迭代顺序处理已给出的键，未列出的叶项保留当前值。
    for (auto &pair : table) {
      // 取当前层的名称查找注册表，祖先路径只用于错误定位。
      auto name = std::string(pair.first.str());
      // 借用本条目的节点，按登记的字段种类解释其结构。
      auto &node = pair.second;
      // 整个旧键都被忽略，废弃节内部的字段也不再校验。
      if (deprecated_.count(name)) continue;

      // 数组的外部名称登记在长度表，具体槽位则登记在子节表。
      if (lengths().count(name)) {
        // 将输入转换成数组视图，不能把普通子表直接当作单元素数组。
        auto array = node.as_array();
        // 空数组可将有效长度设为零，非空时要求元素都是表。
        if (array == nullptr || (!array->empty() && !node.is_array_of_tables())) {
          // 结构不符时尚未改动本数组的槽位。
          return makeError(StatusCode::kConfigInvalidType, fmt::format("Not array of table: {}", name));
        }
        // 以本轮输入个数作为候选有效长度，暂不发布。
        auto size = array->size();
        // 从零开始依次更新已有槽位，后面失败时前面槽位可能已经变化。
        for (auto i = 0ul; i < size; ++i) {
          // 构造与对象数组宏登记时一致的内部子节名。
          auto itemName = fmt::format("{}#{}", name, i);
          // 按明确的表类型取得该下标对应的输入。
          auto itemTable = array->get_as<toml::table>(i);
          // 无法取得表时带上具体槽名退出。
          if (itemTable == nullptr) {
            return makeError(StatusCode::kConfigInvalidType, fmt::format("Not a table: {}", itemName));
          }
          // 预登记的槽位数构成容量上限，这里逐个检查而非预先检查总长。
          if (!sections().count(itemName)) {
            // 首个越界元素终止更新，此时长度仍是旧值。
            return makeError(StatusCode::kConfigInvalidType, fmt::format("Array length exceed: {}", itemName));
          }
          // 在原槽位递归更新并传递热更新模式，未提供的子字段沿用该槽当前值。
          RETURN_ON_ERROR(
              (self->*(sections().at(itemName))).update(*itemTable, isHotUpdate, config::concat(path, itemName)));
        }
        // 全部槽成功后才发布长度，热更新也可缩短数组，日后重新启用的尾部槽仍保留旧值。
        self->*(lengths().at(name)) = size;
      // 直接指定 groups#1 只改该槽内容，不增加 Server 构造时按 groups_length() 创建的服务组数。
      } else if (sections().count(name)) {
        // 已登记子节只能接收表，不能用标量整体替换。
        if (!node.is_table()) {
          return makeError(StatusCode::kConfigInvalidType, fmt::format("Not table: {}", name));
        }
        // 持父节锁进入子节，子节会先完成自己的回调和校验再返回。
        RETURN_ON_ERROR(
            (self->*(sections().at(name))).update(*node.as_table(), isHotUpdate, config::concat(path, name)));
      // 只有登记为叶项的名称才进入具体值的类型分派。
      } else if (items().count(name)) {
        // 用完整路径调用单项更新，失败时跳过本节尚未执行的回调。
        RETURN_ON_ERROR((self->*(items().at(name))).update(node, isHotUpdate, config::concat(path, name)));
      } else {
        // 未知键既不动态创建也不静默忽略，返回包含祖先名称的路径。
        return makeError(StatusCode::kConfigRedundantKey, fmt::format("Invalid key: {}", config::concat(path, name)));
      }
    }

    // call callbacks after update.
    // 所有输入条目处理成功就遍历订阅，即使表为空或值未变也会通知。
    // 例如存储服务在这里按 write_max_concurrency 调整写信号量，无须等待下一次写请求。
    for (auto &callback : callbacks_) {
      // 同步回调期间本节和递归路径上的父节都还持锁，重入这些节的整表导出或注销会阻塞。
      callback->callCallback();
    }
    // 最后才检查跨字段约束，失败也不会撤销已执行的回调和写入。
    return overallValidate();
  }

  // 逐段识别废弃路径，任一祖先被废弃就忽略整个后缀。
  bool isDeprecated(std::string_view key) const final {
    // 找到第一处分隔符，本轮只检查当前节可见的名称。
    auto pos = key.find('.');
    // 没有点时取整段，兼容根下的单个旧字段。
    auto name = key.substr(0, pos);
    // 先查本级废弃表，无需再查已经移除的子节。
    if (deprecated_.count(name)) return true;
    // 名称已耗尽且没有命中，交由调用方正常查找。
    if (pos == std::string_view::npos) return false;
    // 存在剩余路径时必须通过已注册子节向下解析。
    auto it = sections().find(name);
    // 未知节不等于废弃节，后续查找仍能报告拼写错误。
    if (it == sections().end()) return false;
    // 从子节开始检查剩余路径，避免把不同层的同名键混在一起。
    return (reinterpret_cast<const Parent *>(this)->*(it->second)).isDeprecated(key.substr(pos + 1));
  }

  // 导出本节全部叶项，再按变体选择和有效数组长度展开子配置。
  toml::table toToml() const final {
    // 与本节表更新互斥，导出子节时依次获取各自的锁。
    auto lock = std::unique_lock(mutex_);

    // 将注册的成员位置绑定到当前只读配置。
    auto self = reinterpret_cast<const Parent *>(this);
    // 为本次导出新建表，避免保留之前已不再输出的字段。
    toml::table table;
    // 遍历当前节的每个叶项，包括变体的选择字段。
    for (auto &pair : items()) {
      // 由字段自身决定节点表示和空可选值是否省略。
      (self->*pair.second).toToml(table);
    }
    // 声明变体标记的类型仅导出当前选中的子配置。
    if constexpr (requires { Parent::is_variant_type; }) {
      // 用 type 字段的当前值定位具体分支。
      auto it = sections().find(self->type());
      // 只有选中名称已登记时才追加子表。
      if (it != sections().end()) {
        // 子节递归形成独立表，键名保持与选择值一致。
        table.insert_or_assign(it->first, (self->*it->second).toToml());
      }
      // 提前返回，避免普通遍历把其他候选分支一起输出。
      return table;
    }
    // 普通配置先展开不属于数组槽位的子节。
    for (auto &pair : sections()) {
      // 井号标识内部数组下标，不能直接作为外部节名重复输出。
      if (pair.first.find('#') != std::string::npos) {
        // 留给后面的长度表遍历按顺序组装。
        continue;
      }
      // 将子节的完整配置挂到所属名称下。
      table.insert_or_assign(pair.first, (self->*pair.second).toToml());
    }
    // 每个对象数组用自己的长度成员确定可见范围。
    for (auto &pair : lengths()) {
      // 从空数组开始，长度为零时也保留数组字段。
      toml::array array;
      // 只遍历有效前缀，预留槽位不会进入完整导出。
      for (auto i = 0ul; i < self->*pair.second; ++i) {
        // 按数字下标构造内部名，避免按字符串排序时第十项排到第二项前面。
        array.emplace_back((self->*sections().at(fmt::format("{}#{}", pair.first, i))).toToml());
      }
      // 用外部数组名称保存所有已导出的子表。
      table.insert_or_assign(pair.first, std::move(array));
    }
    // 返回独立表，调用方可在节锁释放后继续格式化。
    return table;
  }

  // 按键导出直接查注册表，可访问未选中的变体和未启用的数组槽，结果不含祖先表。
  Result<toml::table> toToml(std::string_view key) const final {
    // 空路径是完整导出的约定，转入带节锁的全表入口。
    if (key.empty()) return toToml();

    // 后续从只读对象取叶项或子节，无需复制整棵树。
    auto self = reinterpret_cast<const Parent *>(this);

    // 首个点决定当前名称是终点还是中间节。
    auto pos = key.find('.');
    // 最后一段既可能是字段名，也可能是一个完整子节的名称。
    if (pos == std::string_view::npos) {
      // 优先按叶项查找，以便保留该字段自身的键名。
      auto iit = items().find(key);
      // 命中叶项时只生成这一项的 TOML 表。
      if (iit != items().end()) {
        toml::table table;
        // 复用完整导出的规则，未设置的可选项可能留下空表。
        (self->*(iit->second)).toToml(table);
        // 已知空可选项仍返回成功，区别于路径不存在。
        return table;
      }
      // 叶项未命中再检查能否直接导出子节。
      auto sit = sections().find(key);
      // 只接受登记过的子节名，包括内部数组槽名。
      if (sit != sections().end()) {
        // 直接返回子节内容，不再套一层查询名称。
        return (self->*(sit->second)).toToml();
      }
      // 数组外部名只在长度表中，单查 groups 会报错，查 groups#0 才能命中子节。
      return makeError(StatusCode::kConfigKeyNotFound, key);
    } else {
      // 多段路径的首段必须能选中子配置。
      auto section = key.substr(0, pos);
      // 缩短本地视图，将点之后的路径留给下一层。
      key.remove_prefix(pos + 1);
      // 在当前节定位子对象的成员指针。
      auto it = sections().find(section);
      // 命中后才可把剩余路径交给对应子节。
      if (it != sections().end()) {
        // 透传子节的局部表或更深一层的查找错误。
        return (self->*(it->second)).toToml(key);
      }
      // 中间节不存在时直接报该段名称，不再尝试后缀。
      return makeError(StatusCode::kConfigKeyNotFound, section);
    }
  }

  // 为文本覆盖定位可写叶项，查找本身既不改值也不触发回调。
  Result<config::IItem *> find(std::string_view key) final {
    // 绑定实际配置实例，返回地址指向其中的成员。
    auto self = reinterpret_cast<Parent *>(this);

    // 每次只切分第一层，支持任意深度的点分键。
    auto pos = key.find('.');
    // 末段只能定位叶项，不能直接返回子配置。
    if (pos == std::string_view::npos) {
      // 在本层字段注册表中找对应成员指针。
      auto it = items().find(std::string{key});
      // 未找到终点时沿此接口的校验失败路径返回。
      if (it == items().end()) {
        // 上层键值更新会将此状态转换成找不到配置键。
        return makeError(StatusCode::kConfigValidateFailed);
      }
      // 返回成员地址，调用者不获得所有权。
      return &(self->*(it->second));
    } else {
      // 仍有后缀时先解析所属子节名。
      auto section = key.substr(0, pos);
      // 本地视图跳过已消费的节名和分隔符。
      key.remove_prefix(pos + 1);
      // 中间层只查子节表，普通叶项不能继续向下遍历。
      auto it = sections().find(std::string{section});
      // 未登记的中间节使整条路径无法解析。
      if (it == sections().end()) {
        // 与末段不存在一样返回校验失败。
        return makeError(StatusCode::kConfigValidateFailed);
      }
      // 由具体子对象继续解析剩余字段路径。
      return (self->*(it->second)).find(key);
    }
  }

  // 经接口取得带当前值的独立配置对象，供渲染试更新等场景使用。
  std::unique_ptr<config::IConfig> clonePtr() const final { return std::make_unique<Parent>(clone()); }

  // 从默认成员初始化器重建配置，便于配置管理器计算期望值。
  std::unique_ptr<config::IConfig> defaultPtr() const final { return std::make_unique<Parent>(); }

  // clone current configuration. [thread safe]
  // 按具体类型返回当前配置的副本，订阅关系留在原对象上。
  Parent clone() const {
    // 拷贝期间阻止从当前节进入的表更新，直接字段设置不走这把锁。
    auto lock = std::unique_lock(mutex_);
    // 在锁释放前按派生类型复制成员，避免只复制基类登记信息。
    return reinterpret_cast<const Parent &>(*this);
  }

  // copy from another configuration. [thread safe]
  // 将另一份同类型配置的成员值赋给当前实例，保留目标基类的订阅。
  void copy(const Parent &o) {
    // 对不同实例的源和目标一起加锁，避免相向复制各自占住一端。
    std::scoped_lock lock(mutex_, o.mutex_);
    // 通过派生类赋值复制具体字段，基类赋值本身不替换注册表。
    reinterpret_cast<Parent &>(*this) = o;
  }

  // atomically update configuration from a string.
  // 让调用方还能使用接口提供的默认热更新重载。
  using IConfig::atomicallyUpdate;
  // 文本先在副本上试写，通过后重新解析并写入当前对象。
  Result<Void> atomicallyUpdate(std::string_view str, bool isHotUpdate) final {
    // 克隆后即释放本节锁，ApplicationBase::updateConfig 和 hotUpdateConfig 另用 appMutex 串行化这两个入口。
    Parent newConfig = clone();
    // 副本拒绝输入时直接返回，原对象的字段和回调尚未参与重放。
    RETURN_ON_ERROR(newConfig.update(str, isHotUpdate));
    // 重放时重新取得各节的锁并通知真实订阅者，读者可能逐项看到变化。
    auto res = update(str, isHotUpdate);
    // 第二次失败被视为致命错误，此处没有自动回滚或重试。
    XLOGF_IF(FATAL, !res, "Unexpected update error: {}", res.error());
    // 到此仅完成文本重放及同步回调，ConfigManager::updateConfig 随后应用的环境覆盖仍可能失败。
    return Void{};
  }

  // atomically update configuration from a file.
  // 文件版本只复用路径，两次读取期间没有锁定文件内容。
  Result<Void> atomicallyUpdate(const Path &path, bool isHotUpdate) final {
    // 以当前内存配置为试写起点，文件缺省项沿用原值。
    Parent newConfig = clone();
    // 副本先从路径读取并应用，缺文件或内容错误时保留原配置。
    RETURN_ON_ERROR(newConfig.IConfig::update(path, isHotUpdate));
    // 在原对象上重新打开文件，期间文件若被替换可能读到不同内容。
    auto res = update(path, isHotUpdate);
    // 正式读取或更新失败走致命日志路径，不回退到副本内容。
    XLOGF_IF(FATAL, !res, "Unexpected update error: {}", res.error());
    // 以第二次装载成功作为本次更新完成的依据。
    return Void{};
  }

  // 批量覆盖先按相同顺序在副本执行，再对原对象逐条重放。
  Result<Void> atomicallyUpdate(const std::vector<config::KeyValue> &updates, bool isHotUpdate) final {
    // 本批所有键共用一份试写副本，后项能看到前项结果。
    Parent newConfig = clone();
    // 任一键失败就丢弃整个副本，不启动真实批次。
    RETURN_ON_ERROR(newConfig.IConfig::update(updates, isHotUpdate));
    // 原对象仍按每个键分别更新和触发回调，未持有覆盖整批的节锁。
    auto res = update(updates, isHotUpdate);
    // 试写通过而正式批次失败时触发致命日志，没有部分恢复步骤。
    XLOGF_IF(FATAL, !res, "Unexpected update error: {}", res.error());
    // 重放结束才向批量更新调用方返回成功。
    return Void{};
  }

  // 验证请求只做试写，不会执行对原对象的第二次更新。
  Result<Void> validateUpdate(std::string_view str, bool isHotUpdate) final {
    // 从现有值出发才能判断静态字段是否真的发生变化。
    Parent newConfig = clone();
    // 在副本上沿用实际解析、权限判断和节级校验，保留首个失败状态。
    RETURN_ON_ERROR(newConfig.IConfig::update(str, isHotUpdate));
    // 成功仅说明此次试写通过，副本随后销毁。
    return Void{};
  }

  // 全量检查先遍历子节再检查本节叶项，变体中未选中、未导出的分支也要通过校验。
  Result<Void> validate(const std::string &path = {}) const final {
    // 先检查废弃名本身，防止即使没有输入也留下冲突声明。
    RETURN_ON_ERROR(validateDeprecatedNames());
    // 将各个注册位置绑定到当前被检查的只读对象。
    auto self = reinterpret_cast<const Parent *>(this);
    // 子节表含全部预分配槽位，需单独排除未启用的元素。
    for (auto &pair : sections()) {
      // For CONFIG_OBJ_ARRAY entries ("name#idx"), skip indices beyond the configured length.
      // 根据注册名中的井号识别对象数组元素。
      if (auto pos = pair.first.find('#'); pos != std::string::npos) {
        // 截取外部数组名，用它定位当前有效长度。
        auto arrayName = pair.first.substr(0, pos);
        // 将内部登记的十进制下标转换为数值进行比较。
        auto idx = std::stoul(pair.first.substr(pos + 1));
        // 仅找到对应长度成员且下标越过有效前缀时跳过。
        if (auto it = lengths().find(arrayName); it != lengths().end() && idx >= self->*(it->second)) {
          // 未启用槽位的默认值不应导致全量验证失败。
          continue;
        }
      }
      // 校验普通节或有效数组元素，错误路径中保留槽位下标。
      RETURN_ON_ERROR((self->*pair.second).validate(config::concat(path, pair.first)));
    }
    // 所有子节通过后再检查当前层每一个已登记字段。
    for (auto &pair : items()) {
      // 逐项执行检查器，首个失败携带完整路径向上返回。
      RETURN_ON_ERROR((self->*pair.second).validate(config::concat(path, pair.first)));
    }
    // 局部约束均满足后才检查本节的字段组合。
    return overallValidate();
  }

  // add callback guard.
  // 创建订阅并将所有权交给调用者，返回的句柄必须保留到不再需要通知时。
  std::unique_ptr<ConfigCallbackGuard> addCallbackGuard(auto &&...func) const {
    // 先在锁外构造句柄和函数对象，登记时只需保存稳定地址。
    auto guard = std::make_unique<ConfigCallbackGuard>(this, std::forward<decltype(func)>(func)...);
    // 与表更新遍历和注销共用节锁，避免并发改变回调集合。
    auto lock = std::unique_lock(mutex_);
    // 集合不持有句柄所有权，通知时直接使用登记的指针。
    callbacks_.insert(guard.get());
    // 返回唯一所有者，变量销毁会自动解除本次订阅。
    return guard;
  }

  // 接口层相等判断可接受不同配置类型，先排除类型不符的情况。
  bool operator==(const config::IConfig &other) const final {
    // 两个具体类型的成员布局可能不同，不能复用同一套成员指针。
    if (typeid(*this) != typeid(other)) {
      // 此处类型不同直接返回不等，不进入要求同类型的差异接口。
      return false;
    }
    // 比较同一对象无需遍历字段。
    if (this == std::addressof(other)) {
      // 地址相同即可确定相等。
      return true;
    }
    // 类型已匹配，按具体配置的差异规则判断。
    return *this == *reinterpret_cast<const Parent *>(&other);
  }

  // 只需知道是否存在差异，最多记录首个不同字段。
  bool operator==(const Parent &other) const {
    // 单槽缓冲区让递归遍历发现差异后就能停止。
    ItemDiff diffs[1];
    // 未写入任何差异才视为相同。
    return diffWith(other, std::span(diffs)) == 0;
  }

  // 保留从空路径开始的便捷重载。
  using config::IConfig::diffWith;
  // 跨接口递归比较时先确保可以在两个对象上使用同一组成员指针。
  size_t diffWith(const config::IConfig &other, String path, std::span<ItemDiff> diffs, size_t pos) const final {
    // 与相等判断不同，直接要求比较不同类型的差异会触发致命日志。
    XLOGF_IF(FATAL,
             typeid(*this) != typeid(other),
             "Call diffWith on different config types: {} and {}",
             typeid(*this).name(),
             typeid(other).name());
    // 同一对象没有新差异，无需再向下递归。
    if (this == std::addressof(other)) {
      // 保留调用方此前已写入的条目数。
      return pos;
    }
    // 转给具体类型继续比较，同时沿用上层传入的路径与写入位置。
    return diffWith(*reinterpret_cast<const Parent *>(&other), std::move(path), diffs, pos);
  }

  // 在给定容量内依次收集叶项和子节差异，返回累计写入数。
  size_t diffWith(const Parent &other, String path, std::span<ItemDiff> diffs, size_t pos) const {
    // 两侧类型一致，因此能按相同的成员位置配对。
    auto &self = *reinterpret_cast<const Parent *>(this);
    // 拼接完整字段路径，首层名称不需要点前缀。
    auto makePath = [&path](const String &name) { return path.empty() ? name : fmt::format("{}.{}", path, name); };

    // 优先比较本层项，缓冲区满时后面的子节不会再访问。
    for (const auto &[name, item] : items()) {
      // 从发起比较的对象取得左侧字段。
      auto &selfItem = self.*item;
      // 用同一成员指针读取对照对象的对应字段。
      auto &otherItem = other.*item;
      // 仅值不同时才承担两侧文本格式化的开销。
      if (!(selfItem == otherItem)) {
        // 先写后检查容量，入口处的 pos 必须指向有效槽位。
        diffs[pos++] = ItemDiff{makePath(name), selfItem.toString(), otherItem.toString()};
        // 缓冲区满立即返回，结果只表示已记录数量。
        if (pos >= diffs.size()) return pos;
      }
    }
    // 参与比较的是所有预留槽的字段，若仅数组长度不同，ConfigManager 的差异检查不会标记 DIRTY。
    for (const auto &[name, sec] : sections()) {
      // 取当前对象中对应的子配置。
      auto &selfSec = self.*sec;
      // 取对照对象中相同位置的子配置。
      auto &otherSec = other.*sec;
      // 子节沿用同一输出缓冲区，将下一写入位置传回父层。
      pos = selfSec.diffWith(otherSec, makePath(name), diffs, pos);
      // 子节用完容量后停止遍历其余兄弟节。
      if (pos >= diffs.size()) return pos;
    }
    // 返回累计位置，供上层继续追加或判断是否相等。
    return pos;
  }

 protected:
  // remove callback guard.
  // 由订阅句柄发起注销，等待当前持锁通知结束再移除地址。
  void removeCallbackGuard(ConfigCallbackGuard *guard) const final {
    // 用更新遍历所持的同一把锁保护集合，不能从本节回调中重入注销。
    auto lock = std::unique_lock(mutex_);
    // 仅删除登记关系，句柄内存仍由外部唯一指针管理。
    callbacks_.erase(guard);
  }

  // 拒绝会让有效配置被当作旧键跳过的废弃声明。
  Result<Void> validateDeprecatedNames() const {
    // 只检查当前层的旧名称，子节在自身更新或校验时独立检查。
    for (const auto &name : deprecated_) {
      // 空名以及与叶项、子节、数组外部名的重名都属于冲突。
      if (name.empty() || items().count(name) || sections().count(name) || lengths().count(name)) {
        // 把冲突名称带给调用方，避免继续按有歧义的登记表解析。
        return makeError(StatusCode::kConfigInvalidValue, fmt::format("Conflicting deprecated name '{}'", name));
      }
    }
    // 所有旧名均可安全忽略后才允许继续。
    return Void{};
  }

  // 提供普通子节与数组槽名到成员指针的只读索引。
  const auto &sections() const noexcept { return sections_; }
  // 提供本节短键到叶项成员的只读索引。
  const auto &items() const noexcept { return items_; }
  // 提供对象数组外部名称到有效长度成员的只读索引。
  const auto &lengths() const noexcept { return lengths_; }

 protected:
  // 每个配置节独有一把非递归锁，协调表更新、整节导出、复制和订阅变更。
  mutable std::mutex mutex_;
  // offsets of sections.
  // 成员指针描述子对象在具体类型中的位置，可复用于同类型副本。
  std::map<std::string, config::IConfig Parent::*, std::less<>> sections_;
  // offsets of items.
  // 各种值类型通过统一叶项接口登记，表中不持有字段值的副本。
  std::map<std::string, config::IItem Parent::*, std::less<>> items_;
  // 本节声明的废弃短名集合，路径查询时按层匹配。
  std::set<std::string, std::less<>> deprecated_;
  // length of section arrays.
  // 数组的有效长度另存在派生对象的原子成员中，这里只登记其位置。
  std::map<std::string, AtomicValue<size_t> Parent::*, std::less<>> lengths_;
  // callbacks after update.
  // 非拥有的订阅地址集合，按指针顺序遍历，不承诺注册先后顺序。
  mutable std::set<ConfigCallbackGuard *, std::less<>> callbacks_;
};

// 集中提供可直接传给配置项声明的常用检查器。
namespace ConfigCheckers {
// 数值约束只接受标准算术类型，具体运算还需类型自身支持。
template <typename T>
concept Arithmetic = std::is_arithmetic_v<T>;

// 容器约束在编译期要求可查询是否为空及元素数量。
template <typename T>
concept Container = requires(T t) {
  // 空与非空检查都通过容器自身的判空接口执行。
  t.empty();
  // 即使只用判空检查器，类型也须提供大小查询。
  t.size();
};

// 将下限固定在模板参数中，供缓存大小等字段复用。
template <Arithmetic T, T threshold>
inline bool checkGE(T val) {
  // 等于下限也合法，只有更小的值被拒绝。
  return val >= threshold;
}

// 用无状态函数对象适配多种数值类型的正数检查。
struct CheckPositive {
  // 由字段类型推导参数，例如线程数和协程数可共用此检查器。
  template <Arithmetic T>
  bool operator()(T val) const {
    // 零和负值均不能作为要求正数的容量。
    return val > 0;
  }
};

// 共享常量对象可直接作为配置宏的检查参数。
inline constexpr CheckPositive checkPositive;

// 用户缓存桶数等整数配置用试除法检查是否为素数。
template <Arithmetic T>
inline bool isPositivePrime(T n) {
  // 小于二的整数不属于素数，直接拒绝。
  if (n < 2) return false;
  // 从二开始试除，只需检查到因子平方超过候选数为止。
  for (T f = 2; f * f <= n; f++)
    // 找到任一整除因子即可确认是合数。
    if (n % f == 0) return false;
  // 没有发现因子时接受该候选值。
  return true;
}

// 需要允许零作为边界值的字段可选用非负检查。
template <Arithmetic T>
inline bool checkNotNegative(T val) {
  // 零通过检查，负数返回失败。
  return val >= 0;
}

// 非空检查器可用于字符串以及满足容器约束的集合。
struct CheckNotEmpty {
  // 通过只读引用检查字段，避免为判空复制容器。
  template <Container C>
  bool operator()(const C &c) const {
    // 至少含一个元素时才允许该配置值。
    return !c.empty();
  }
};

// 复用同一常量实例，字段声明无需显式写出容器类型。
inline constexpr CheckNotEmpty checkNotEmpty;

// 要求字段保持为空时使用与非空检查器相反的条件。
template <Container C>
inline bool checkEmpty(const C &c) {
  // 直接以容器的判空结果决定是否接受。
  return c.empty();
}
}  // namespace ConfigCheckers

}  // namespace hf3fs

FMT_BEGIN_NAMESPACE

// 让格式化接口能通过配置基类输出具体对象的完整 TOML。
template <>
struct formatter<hf3fs::config::IConfig> : formatter<std::string_view> {
  // 使用调用方提供的格式化上下文，沿用字符串格式说明。
  template <typename FormatContext>
  auto format(const hf3fs::config::IConfig &config, FormatContext &ctx) const {
    // 在临时字符串有效期间完成格式化，返回写入后的输出位置。
    return formatter<std::string_view>::format(config.toString(), ctx);
  }
};

FMT_END_NAMESPACE
