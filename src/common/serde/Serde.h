#pragma once

#include <algorithm>
#include <cstring>
#include <folly/Likely.h>
#include <folly/memory/UninitializedMemoryHacks.h>
#include <iterator>
#include <limits>
#include <scn/scn.h>
#include <string_view>
#include <tuple>
#include <type_traits>

#include "common/net/Allocator.h"
#include "common/serde/TypeName.h"
#include "common/utils/DownwardBytes.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/NameWrapper.h"
#include "common/utils/Path.h"
#include "common/utils/Reflection.h"
#include "common/utils/Result.h"
#include "common/utils/Thief.h"
#include "common/utils/TypeTraits.h"
#include "common/utils/Varint32.h"
#include "common/utils/Varint64.h"

// 显式指定私有字段类型和默认值，生成同名访问器并按声明顺序登记成员指针与可选检查器。
#define SERDE_CLASS_TYPED_FIELD(TYPE, NAME, DEFAULT, ...)                                                          \
 private:                                                                                                          \
  friend struct ::hf3fs::refl::Helper;                                                                             \
  struct T##NAME : std::type_identity<REFL_NOW> {};                                                                \
  TYPE NAME##_ = DEFAULT;                                                                                          \
                                                                                                                   \
 public:                                                                                                           \
  auto &NAME() { return NAME##_; }                                                                                 \
  const auto &NAME() const { return NAME##_; }                                                                     \
                                                                                                                   \
 protected:                                                                                                        \
  constexpr auto T##NAME()->::hf3fs::thief::steal<struct T##NAME, std::decay_t<decltype(*this)>>;                  \
  REFL_ADD_SAFE(                                                                                                   \
      (::hf3fs::serde::FieldInfo<#NAME,                                                                            \
                                 &::hf3fs::thief::retrieve<struct T##NAME>::NAME##_ __VA_OPT__(, __VA_ARGS__)>{}), \
      typename T##NAME::type)

// 将公开成员登记到反射列表，保存追加前的列表类型以确定该字段的位置。
#define SERDE_STRUCT_TYPED_FIELD(TYPE, NAME, DEFAULT, ...)                                                             \
 private:                                                                                                              \
  friend struct ::hf3fs::refl::Helper;                                                                                 \
  struct T##NAME : std::type_identity<REFL_NOW> {};                                                                    \
                                                                                                                       \
 public:                                                                                                               \
  TYPE NAME = DEFAULT;                                                                                                 \
                                                                                                                       \
 protected:                                                                                                            \
  constexpr auto T##NAME()->::hf3fs::thief::steal<struct T##NAME, std::decay_t<decltype(*this)>>;                      \
  REFL_ADD_SAFE(                                                                                                       \
      (::hf3fs::serde::FieldInfo<#NAME, &::hf3fs::thief::retrieve<struct T##NAME>::NAME __VA_OPT__(, __VA_ARGS__)>{}), \
      typename T##NAME::type)

// 类成员从默认表达式推导去除引用和限定符后的存储类型。
#define SERDE_CLASS_FIELD(NAME, DEFAULT, ...) \
  SERDE_CLASS_TYPED_FIELD(std::decay_t<decltype(DEFAULT)>, NAME, DEFAULT __VA_OPT__(, __VA_ARGS__))

// 结构体沿用默认表达式确定类型，字段名同时作为文本键。
#define SERDE_STRUCT_FIELD(NAME, DEFAULT, ...) \
  SERDE_STRUCT_TYPED_FIELD(std::decay_t<decltype(DEFAULT)>, NAME, DEFAULT __VA_OPT__(, __VA_ARGS__))

namespace hf3fs::serde {

// Diagnostic output may summarize payloads. RPC JSON must carry their contents.
// 可读模式允许载荷摘要，HTTP RPC 模式让已适配的字节字段传输完整内容。
enum class JsonMode { Readable, Rpc };
// 前置声明 JSON 节点，让通用分派能识别输出格式。
struct JsonObject;

// 每个注册字段对应一个编译期描述，编解码共用其名称和成员定位信息。
template <NameWrapper Name, auto Getter, auto Checker = nullptr>
struct FieldInfo {
  // 文本查键使用声明名，二进制表省略该字符串。
  static constexpr std::string_view name = Name;
  // 成员指针既定位字段，也让反射遍历识别基类与派生类的边界。
  static constexpr auto getter = Getter;
  // 未提供检查器时为 nullptr，下面的通用读写不会主动调用它。
  static constexpr auto checker = Checker;
};

// 只在类型探测中匹配字段描述，无需创建运行时注册表。
template <auto... Args>
constexpr inline std::true_type is_field_info(FieldInfo<Args...>);
// 非元组类型默认不视为字段列表。
template <class T>
constexpr inline bool is_field_infos = false;
// 元组内每个条目都必须能匹配 FieldInfo，排除其他反射用途。
template <class... Ts>
constexpr inline bool is_field_infos<std::tuple<Ts...>> = (requires { is_field_info(std::declval<Ts>()); } && ...);

// 至少登记一个字段才能走结构分支，空反射列表不能单独触发它。
template <typename T>
concept SerdeType = bool(refl::Helper::Size<T>) && is_field_infos<refl::Helper::FieldInfoList<T>>;

// 标量、枚举或显式声明支持的类型可走二进制原始表示路径。
template <typename T>
concept SerdeCopyable = std::is_same_v<T, bool> || std::is_integral_v<T> || std::is_floating_point_v<T> ||
                        std::is_enum_v<T> || requires { typename T::is_serde_copyable; };

// 仅对连续算术元素批量复制，排除按位存储的 vector<bool>。
template <typename T>
concept SerdeMemcpyableVector =
    is_vector_v<T> && std::is_arithmetic_v<typename T::value_type> && !std::is_same_v<typename T::value_type, bool>;

// 编译期查询类型登记的字段总数。
template <SerdeType T>
constexpr inline auto count() {
  // 计数来自反射元组，未登记的本地状态不参与编码。
  return refl::Helper::Size<T>;
}
// 按从零开始的反射下标查询文本字段名。
template <SerdeType T, size_t Index>
constexpr inline auto name() {
  // 直接读取字段描述中的常量，访问对象前即可取得名字。
  return refl::Helper::FieldInfo<T, Index>::name;
}
// 按下标取得可应用到实例的成员指针。
template <SerdeType T, size_t Index>
constexpr inline auto getter() {
  // 返回定位信息，调用方决定读取还是修改该字段。
  return refl::Helper::FieldInfo<T, Index>::getter;
}
// 只借实例推断类型，字段数与当前值无关。
constexpr inline auto count(auto &&o) { return count<std::decay_t<decltype(o)>>(); }
// 从实例类型和编译期下标推导字段名。
template <size_t Index>
constexpr inline auto name(auto &&o) {
  // 去除引用后复用类型版本的查询。
  return name<std::decay_t<decltype(o)>, Index>();
}
// 按下标借用实际字段，返回引用随所属对象存活。
template <size_t Index>
constexpr inline auto &value(auto &&o) {
  // 将登记的指针应用于 o，保留对象的常量属性。
  return o.*getter<std::decay_t<decltype(o)>, Index>();
}

// 按注册顺序回调各字段，模板参数 I 在此没有传作起始下标。
template <size_t I = 0>
constexpr inline auto iterate(auto &&f, auto &&o, auto &&...args) {
  // 反射助手逐项递归，回调结果可转为布尔值且为假时提前终止。
  return refl::Helper::iterate<std::decay_t<decltype(o)>>(
      // 同时传递名称、成员引用和额外上下文，让调用方直接处理原字段。
      [&](auto type) { return f(type.name, o.*type.getter, args...); });
}

// 默认禁用所有扩展入口，分派通过可调用性探测类型特化。
template <class T>
struct SerdeMethod {
  // 自定义编码器直接向输出端写入，需配套输入接口。
  static auto serialize(const T &o, auto &out) = delete;
  // 文本专用输出可以独立选择比二进制更直观的布局。
  static auto serializeReadable(const T &o, auto &out) = delete;
  // 自定义读取负责消费输入并报告能否还原目标。
  static auto deserialize(T &o, auto &in) = delete;
  // 为直接从可读节点填充对象的特化预留入口。
  static Result<T> deserializeReadable(T &o, auto &out) = delete;

  // 将对象映射成已有编码规则的中间值。
  static auto serdeTo(const T &t) = delete;
  // 允许文本输出使用另一种中间表示。
  static auto serdeToReadable(const T &o) = delete;
  // 输入端根据首参数类型解出中间值，再尝试构造目标。
  static Result<T> serdeFrom(auto) = delete;
  // 文本转换可单独校验名字或数值并返回失败原因。
  static Result<T> serdeFromReadable(auto) = delete;
};

// 二进制容器逐项解码时先为普通元素准备可写对象。
template <typename T>
struct DefaultConstructor {
  // 默认通过值初始化提供接收位置。
  static T construct() { return T{}; }
};

// Status 需要显式给出初始状态。
template <>
struct DefaultConstructor<Status> {
  // 用成功码占位，实际状态由输入中的代码和消息决定。
  static Status construct() { return Status::OK; }
};

// 为结果容器创建可被成功值或错误覆盖的元素。
template <typename T>
struct DefaultConstructor<Result<T>> {
  // 先构造含默认 T 的成功分支，仍须检查后续解码结果。
  static Result<T> construct() { return T{}; }
};
}  // namespace hf3fs::serde

// 以低七位组在前的方式编码无符号 32 位整数。
template <>
struct hf3fs::serde::SerdeMethod<hf3fs::Varint32> {
  // 根据有效位数选择一至五字节表示，整段一次交给输出端。
  static auto serialize(const Varint32 &o, auto &out) {
    // 每个非末字节的最高位置一，表示后面还有数据。
    constexpr int B = 128;
    // 五个七位组足以容纳 32 位输入。
    uint8_t buf[5];
    // 写指针始终指向下一个空位，末尾用它计算实际长度。
    auto ptr = buf;
    // 小于 128 的值只需一个终止字节。
    if (o < (1 << 7)) {
      // 直接写入，最高位天然为零。
      *(ptr++) = o;
    // 最多十四个有效位时拆成两组。
    } else if (o < (1 << 14)) {
      // 低组设置延续位，赋给字节时保留低八位。
      *(ptr++) = o | B;
      // 剩余高位作为末组，无需设置延续位。
      *(ptr++) = o >> 7;
    // 三组覆盖第 14 到第 20 位非零的情形。
    } else if (o < (1 << 21)) {
      // 前两组都要通知读端继续。
      *(ptr++) = o | B;
      *(ptr++) = (o >> 7) | B;
      // 末组从第 14 位开始。
      *(ptr++) = o >> 14;
    // 有效位数在 22 至 28 之间时用四组表示。
    } else if (o < (1 << 28)) {
      // 低 21 位分三组写入，各组均带延续位。
      *(ptr++) = o | B;
      *(ptr++) = (o >> 7) | B;
      *(ptr++) = (o >> 14) | B;
      // 最多七个剩余位在第四组终止。
      *(ptr++) = o >> 21;
    } else {
      // 更大的输入先写四个带延续位的完整组。
      *(ptr++) = o | B;
      *(ptr++) = (o >> 7) | B;
      *(ptr++) = (o >> 14) | B;
      *(ptr++) = (o >> 21) | B;
      // 第五组只剩最高四位，不再延续。
      *(ptr++) = o >> 28;
    }
    // 只提交已填充的前缀，逆向缓冲区也会保留组内字节顺序。
    out.append(buf, ptr - buf);
  }

  // 逐字节消费输入，遇到首个无延续位的组才算完成。
  static Result<Void> deserialize(Varint32 &o, auto &in) {
    // 清除旧值以便按位合并，失败时可能留下部分结果。
    o.value = 0;
    // 每轮向高位移动七位，最多读五字节且不会越过输入末尾。
    for (uint32_t shift = 0; shift <= 28 && !in.str().empty(); shift += 7) {
      // 先按无符号字节读取，避免 char 的符号扩展。
      uint32_t byte = static_cast<uint8_t>(in.str()[0]);
      // 当前字节立即消费，后面失败也不会退回游标。
      in.str().remove_prefix(1);
      // 最高位置位说明还需下一组。
      if (byte & 128) {
        // More bytes are present
        // 屏蔽延续位后将七位数据并入对应位置。
        o.value |= ((byte & 127) << shift);
      } else {
        // 合并终止组，若已读到第五字节，左移 28 位只保留低四位，多出的有效位不会报错。
        o.value |= (byte << shift);
        // 立即结束以保留下一字段的字节。
        return Void{};
      }
    }
    // 输入耗尽或五组仍未终止时统一报告长度不足。
    return makeError(StatusCode::kSerdeInsufficientLength, fmt::format("varint32 is short"));
  }

  // 可读格式直接展示无符号数值，隐藏变长分组。
  static uint32_t serdeToReadable(Varint32 o) { return o; }
};

// 以最多十个七位组表示表长度、字符串长度和容器计数等 64 位值。
template <>
struct hf3fs::serde::SerdeMethod<hf3fs::Varint64> {
  // 循环剥离低位组，按读取顺序组织临时字节串。
  static auto serialize(const Varint64 &o, auto &out) {
    // 128 同时是单组容量和延续位掩码。
    static const int B = 128;
    // 第十字节可容纳最高的第 63 位。
    uint8_t buf[10];
    // 记录当前写入位置以便最后计算有效字节数。
    auto ptr = reinterpret_cast<uint8_t *>(buf);

    // 在副本上移位，保持待编码对象不变。
    uint64_t v = o;
    // 剩余值放不进七位时继续生成非末组。
    while (v >= B) {
      // 低七位带上延续标志写入当前字节。
      *(ptr++) = v | B;
      // 舍去已写的七位，让下一组落到最低位。
      v >>= 7;
    }
    // 即使原值为零也必须写一个终止字节。
    *(ptr++) = static_cast<uint8_t>(v);
    // 整段追加，避免向前生长的缓冲区颠倒各组顺序。
    out.append(buf, ptr - buf);
  }

  // 读取 64 位变长值并把输入留在后续正文的起点。
  static Result<Void> deserialize(Varint64 &o, auto &in) {
    // 先清零累加器，避免混入上一次解码的位。
    o.value = 0;
    // 偏移从零到 63，每读一组就增加七位。
    for (uint32_t shift = 0; shift <= 63 && !in.str().empty(); shift += 7) {
      // 先转无符号字节再扩到 64 位，确保高位组可以左移。
      uint64_t byte = static_cast<uint8_t>(in.str()[0]);
      // 读取即前移，错误返回不会恢复已消费的长度前缀。
      in.str().remove_prefix(1);
      // 延续位决定本轮是否还要查找终止组。
      if (byte & 128) {
        // More bytes are present
        // 去掉标志后按本轮偏移合并数据。
        o.value |= ((byte & 127) << shift);
      } else {
        // 合并终止组，若已读到第十字节，左移 63 位只保留最低位，多出的有效位不会报错。
        o.value |= (byte << shift);
        // 成功后由使用者按长度或计数解释结果。
        return Void{};
      }
    }
    // 输入提前结束或十组内没有终止字节，均不能继续读正文。
    return makeError(StatusCode::kSerdeInsufficientLength, fmt::format("varint64 is short"));
  }

  // 文本输出使用整数表示，不暴露长度前缀的字节布局。
  static uint64_t serdeToReadable(Varint64 o) { return o; }
};

namespace hf3fs::serde {

// 二进制以单字节区分缺值和有值，智能指针也复用这个标记。
enum class Optional : uint8_t { NullOpt, HasValue };
// 为输出接口保留的变体下标包装，当前通用变体分派写类型名。
struct VariantIndex {
  // 保存一字节候选序号，区别于直接输出普通整数。
  uint8_t index;
};

// 输出适配器约定结构边界、序列边界及字段写入接口。
template <class T>
class Out {
 public:
  // 开表时传入内联提示并取得结束时要交还的标记。
  auto tableBegin(bool isInline);  // begin a table.
  // 根据开表标记封闭当前结构。
  void tableEnd(auto);             // end a table.
  // 通知输出端准备接收序列。
  void arrayBegin();               // begin an array.
  // 传回元素个数，二进制端据此生成计数前缀。
  void arrayEnd(size_t size);      // end an array.
  // 文本端记住字段名，等待后续值配对。
  void key(std::string_view key);  // prepare the key in a key-value pair.
  // 标量和专用标记由具体格式决定如何落入输出。
  void value(auto &&value);        // prepare the value in a key-value pair or an array.
};

// 输入适配器按格式提供子结构定位和基本值提取能力。
template <class T>
class In {
 public:
  // 文本对象按名返回字段的子输入。
  auto parseKey(std::string_view);
  // 读取结构边界，二进制端会分出限长子视图。
  auto parseTable();

  // for binary.
  // 将足够长的原始字节复制到目标对象。
  Result<Void> parseCopyable(auto &o);

  // for Json/Toml.
  // 严格提取布尔节点，避免按普通整数读取。
  Result<bool> parseBoolean();
  // 先统一读为有符号整数，再赋给目标字段。
  Result<int64_t> parseInteger();
  // 允许浮点目标从整数节点取值。
  Result<double> parseFloat();

  // for both.
  // 字符串结果借用底层输入，持久保存时需要复制。
  Result<std::string_view> parseString();
  // 写出有无正文的标记，返回值另行报告解析成败。
  Result<Void> parseOptional(Optional &optional);
  // 同时提供候选类型名和对应载荷的读取入口。
  Result<std::pair<std::string_view, In>> parseVariant();
};

// 将一个对象写入既有输出端，递归过程沿用同一缓冲区或文本栈。
template <class O>
inline void serialize(auto &&o, Out<O> &out) {
  // 用去除引用后的类型查找特化，避免常量实参绕开自定义规则。
  using T = std::decay_t<decltype(o)>;
  // 按输出端标记选择二进制布局，计长模式也走这一分支。
  constexpr bool isBinaryOut = requires { typename Out<O>::is_binary_out; };
  // 只有 JSON 且类型提供 RPC 钩子时才需要额外判断模式。
  if constexpr (std::is_same_v<O, JsonObject> && requires { SerdeMethod<T>::serializeRpcJson(o, out); }) {
    // HTTP 服务显式选用 Rpc，普通日志仍走后面的可读分支。
    if (out.mode() == JsonMode::Rpc) {
      // 例如 InlineData 在此写完整 Base64，返回后不会再写摘要。
      return SerdeMethod<T>::serializeRpcJson(o, out);
    }
  }
  // 文本优先采用对象自己提供的可读表示。
  if constexpr (requires { o.serdeToReadable(); } && !isBinaryOut) {
    // 让中间值重新参与分派，以便展开其结构。
    serialize(o.serdeToReadable(), out);
  // 其次允许外部特化直接控制可读节点的布局。
  } else if constexpr (requires { SerdeMethod<T>::serializeReadable(o, out); } && !isBinaryOut) {
    // 例如 Result 在表中只输出 value 或 error 之一。
    SerdeMethod<T>::serializeReadable(o, out);
  // 如果特化只提供可读中间值，则复用通用编码器。
  } else if constexpr (requires { SerdeMethod<T>::serdeToReadable(o); } && !isBinaryOut) {
    // 对转换结果递归，保留原来的 JSON 模式。
    serialize(SerdeMethod<T>::serdeToReadable(o), out);
  // 没有优先的文本规则时尝试直接编码特化。
  } else if constexpr (requires { SerdeMethod<T>::serialize(o, out); }) {
    // 编译期检查配套解码入口的返回值可构造 Result<Void>。
    static_assert(requires(T t, In<std::string_view> in) { Result<Void>{SerdeMethod<T>::deserialize(t, in)}; });
    // 将字节顺序和边界控制权交给具体类型。
    SerdeMethod<T>::serialize(o, out);
  // 只定义中间表示时，先核对反向转换接口。
  } else if constexpr (requires { SerdeMethod<T>::serdeTo(o); }) {
    // 检查编码所得值可用于调用 serdeFrom。
    static_assert(requires { SerdeMethod<T>::serdeFrom(SerdeMethod<T>::serdeTo(o)); });
    // 例如路径转成普通字符串后复用字符串编码。
    serialize(SerdeMethod<T>::serdeTo(o), out);
  // 已注册字段的对象按表展开，跳过未登记成员。
  } else if constexpr (SerdeType<T>) {
    // 保存当前输出位置，以便结束时计算此段长度。
    auto start = out.tableBegin(false);
    // 常用二进制缓冲区向前生长，写入次序与读取次序相反。
    if constexpr (isBinaryOut) {
      // DownwardBytes 逆序写入后首字段在低地址，线上没有字段名，向段中间插入字段会让旧读端错位。
      refl::Helper::iterate<T, true>([&](auto type) { serialize(o.*type.getter, out); },
                                     // 成员所属类改变时封闭上一段并重新计长，使基类与派生类各有边界。
                                     [&] { out.tableEnd(start), start = out.tableBegin(false); });
    } else {
      // 文本按注册顺序逐个写键和值，继承字段同处一个对象。
      refl::Helper::iterate<T>([&](auto type) { out.key(type.name), serialize(o.*type.getter, out); });
    }
    // 结束最后一段，二进制长度不含自身的变长前缀。
    out.tableEnd(start);
  // 标准字符串直接交给输出重载，保持整个字符串为一个值。
  } else if constexpr (std::is_same_v<T, std::string>) {
    // 输出端负责决定复制文本还是写长度和字节。
    out.value(o);
  // 其他字符串兼容类型优先于容器分支。
  } else if constexpr (std::is_convertible_v<T, std::string_view>) {
    // 用视图传递字符范围，长度不依赖结尾零字符。
    out.value(std::string_view(o));
  // 可选字段通过存在标记区分缺值与空正文。
  } else if constexpr (is_optional_v<T>) {
    // 有值时必须同时保留正文及其存在信息。
    if (o.has_value()) {
      // 先写正文，向前追加的标记随后会排在它之前。
      serialize(o.value(), out);
      // 文本端已有值节点，会忽略这个有值标记。
      out.value(Optional::HasValue);
    } else {
      // 无值时只发标记，由 JSON 写 null 或 TOML 略去字段。
      out.value(Optional::NullOpt);
    }
  // 智能指针按可空对象传输，不写进程内地址。
  } else if constexpr (is_smart_ptr_v<T>) {
    // 非空时才可解引用并遍历目标。
    if (o) {
      // 只传目标内容，接收端自行分配对象。
      serialize(*o, out);
      // 在二进制正文前补上存在标志。
      out.value(Optional::HasValue);
    } else {
      // 空指针没有可读取的目标字节。
      out.value(Optional::NullOpt);
    }
  // 二进制变体只传活动候选及其类型名。
  } else if constexpr (is_variant_v<T> && isBinaryOut) {
    // 这里仅限制候选数能用八位表示，读端 callByIdx 实际只展开下标 0 到 63。
    static_assert(std::variant_size_v<T> <= std::numeric_limits<uint8_t>::max());
    // 通过访问当前分支取得具体类型及值。
    std::visit(
        [&out](auto &&v) {
          // 在向前生长的缓冲区先放变体正文。
          serialize(v, out);
          // 再前置自定义类型名或短类型名，读端先据此选型。
          serialize(type_name_v<std::decay_t<decltype(v)>>, out);
        },
        o);
  // 文本变体以带标签的对象表示。
  } else if constexpr (is_variant_v<T>) {
    // 文本标签也要转成八位下标，和二进制共用同一个分派范围。
    static_assert(std::variant_size_v<T> <= std::numeric_limits<uint8_t>::max());
    // 请求内联表承载 type 和 value。
    auto start = out.tableBegin(true);
    // 先准备标签键，下一次写入与其配对。
    out.key("type");
    // 仅访问活动分支以取得一致的名称和正文。
    std::visit(
        [&out](auto &&v) {
          // 文本和二进制使用相同的类型名规则。
          serialize(type_name_v<std::decay_t<decltype(v)>>, out);
          // 标记下一棵子树为候选值。
          out.key("value");
          // 按当前候选的真实类型继续编码。
          serialize(v, out);
        },
        o);
    // 将完整变体表归入父节点。
    out.tableEnd(start);
  // 二进制键值对不额外包表，读端连续读取两个成员。
  } else if constexpr (is_generic_pair_v<T> && isBinaryOut) {
    // 先放第二项，为前置第一项留出逻辑顺序。
    serialize(o.second, out);
    // 第一项最终位于第二项之前。
    serialize(o.first, out);
  // 算术向量优先走整块复制，避免逐个元素分派。
  } else if constexpr (SerdeMemcpyableVector<T> && isBinaryOut) {
    // 由专用重载写连续数据和元素数量。
    out.value(o);
  // 其他二进制容器逐元素递归。
  } else if constexpr (Container<T> && isBinaryOut) {
    // 开始序列，计数等全部元素写完再前置。
    out.arrayBegin();
    // 支持反向迭代时可以抵消向前写入带来的逆序。
    if constexpr (requires { o.rbegin(); }) {
      // 从末项走到首项，让读端按原顺序取得元素。
      for (auto it = o.rbegin(); it != o.rend(); ++it) {
        // 每个元素按自身规则生成一段字节。
        serialize(*it, out);
      }
    } else {
      // 只有正向迭代器时按遍历顺序写入，向前缓冲区中的顺序会反转。
      for (auto &item : o) {
        // 映射元素在这里还会进入键值对分支。
        serialize(item, out);
      }
    }
    // 序列前缀记录项数，不能按字节长度跳过。
    out.arrayEnd(o.size());
  // 文本中的向量和集合表示为数组。
  } else if constexpr (is_vector_v<T> || is_set_v<T>) {
    // 先创建空节点以保留空序列。
    out.arrayBegin();
    // 按容器提供的顺序逐项读取。
    for (const auto &item : o) {
      // 各元素输出到同一数组，嵌套结构自行闭合。
      serialize(item, out);
    }
    // 完成数组并将其接回父层。
    out.arrayEnd(o.size());
  // 文本映射使用对象键表示原容器的键。
  } else if constexpr (is_map_v<T>) {
    // 为映射创建独立表，以免键与外层字段混合。
    auto start = out.tableBegin(true);
    // 每轮先生成字符串键，再写对应值。
    for (const auto &pair : o) {
      // 键可直接交给输出端时无需格式转换。
      if constexpr (requires { out.key(pair.first); }) {
        // 保留原始字符串内容作为成员名。
        out.key(pair.first);
      // 强类型包装若暴露底层值则使用该值作为键。
      } else if constexpr (requires { pair.first.toUnderType(); }) {
        // 将底层值格式化为可供读端扫描的文本。
        out.key(fmt::format("{}", pair.first.toUnderType()));
      } else {
        // 其余键依赖自身的格式化实现。
        out.key(fmt::format("{}", pair.first));
      }
      // 键已就位，按映射值的实际类型递归写入。
      serialize(pair.second, out);
    }
    // 合并所有键值对形成的子表。
    out.tableEnd(start);
  // 二进制标量在文本数值转换前使用自身宽度。
  } else if constexpr (isBinaryOut && SerdeCopyable<T>) {
    // 原样写入对象表示，通用路径不额外换序。
    out.value(o);
  // 布尔值也是整数类型，需先单独匹配以保留文本真假语义。
  } else if constexpr (std::is_same_v<T, bool>) {
    // 调用布尔重载生成对应节点。
    out.value(o);
  // 其余整数统一适配文本输出接口。
  } else if constexpr (std::is_integral_v<T>) {
    // 转换至有符号 64 位，超出正数范围的无符号值需留意表示变化。
    out.value(int64_t(o));
  // 文本浮点字段使用统一精度接口。
  } else if constexpr (std::is_floating_point_v<T>) {
    // 在输出前转为 double。
    out.value(double(o));
  // 文本枚举使用名称以便读端按名称匹配。
  } else if constexpr (std::is_enum_v<T>) {
    // 依据枚举是否为标志集合选择名称生成规则。
    out.value(magic_enum::enum_name<T, magic_enum::as_flags<magic_enum::detail::is_flags_v<T>>>(o));
  } else {
    // 没有匹配规则时留给不支持类型的调用诊断。
    return notSupportToSerialize(o);
  }
}

// 前置声明配置树节点，具体 TOML 库类型留在实现文件。
struct TomlObject;

// 两种树形文本格式共享栈式输出接口。
template <class T>
concept IsJsonOrToml = std::is_same_v<T, JsonObject> || std::is_same_v<T, TomlObject>;
// 两种存储都通过类型检查，但 std::string::append 写在末尾，无法像 DownwardBytes 那样前置长度。
template <class T>
concept IsBinaryOut = std::is_same_v<T, std::string> || is_specialization_of_v<T, DownwardBytes>;

// 在本次编码私有的栈内拼装文本树，完成后统一格式化。
template <IsJsonOrToml T>
class Out<T> {
 public:
  // 默认构造不预放根节点，首个值决定根类型。
  Out();
  // 显式模式构造仅向 JSON 开放。
  explicit Out(JsonMode mode)
    requires std::is_same_v<T, JsonObject>;
  // 底层节点完整定义后再实例化析构。
  ~Out();
  // 供字段特化判断是否需要保留 RPC 载荷。
  JsonMode mode() const { return mode_; }
  // 开启对象层，当前两种实现都忽略内联提示。
  int tableBegin(bool);
  // 文本不计算起点差，直接合并对象。
  void tableEnd(auto) { end(); }
  // 压入一个待填充的数组。
  void arrayBegin();
  // 项数已体现在节点中，结束时只需合并。
  void arrayEnd(size_t) { end(); }
  // 子容器闭合时回填父节点，根容器留在栈底。
  void end();

  // 键暂时入栈，紧随其后的值将消费它。
  void key(std::string_view key) { add(key); }
  // 保留布尔节点类型，防止被当成数字。
  void value(bool value) { add(value); }
  // 整数通过统一的有符号接口加入树中。
  void value(int64_t value) { add(value); }
  // 浮点值以 double 传给具体节点。
  void value(double value) { add(value); }
  // 临时字符串可以将存储转交给节点。
  void value(std::string &&str) { add(std::move(str)); }
  // 借用字符范围作为构造文本节点的输入。
  void value(std::string_view str) { add(str); }
  // JSON 与 TOML 分别决定如何表示缺值。
  void value(Optional);
  // 文本变体已使用类型名，不再追加数字序号。
  void value(VariantIndex) {}

  // JSON 可选择排序和缩进，TOML 按固定参数输出。
  std::string toString(bool sortKeys = false, bool prettyFormatting = false);

 protected:
  // 将新值放入数组、与键配对或留在栈上。
  void add(auto &&v);
  // 判断当前栈顶下方是否是等待配值的表。
  bool inTable();
  // 判断栈顶能否直接追加数组元素。
  bool inArray();

 private:
  // 栈底保存根，栈顶可能是未完成的容器或尚未配值的字段名。
  std::vector<T> root_;
  // 默认用于可读输出，只有显式选用 RPC 才切换载荷规则。
  JsonMode mode_ = JsonMode::Readable;
};

// 二进制适配器把边界转成长度前缀，并将实际存储委托给 T。
template <IsBinaryOut T>
class Out<T> {
 public:
  // 标记使通用分派采用二进制字段顺序。
  using is_binary_out = void;

  // 记录开表前已有的字节数，与表是否内联无关。
  size_t tableBegin(bool) { return out_.size(); }
  // 按增量计算正文长度，在 DownwardBytes 中前置变长字节数。
  void tableEnd(size_t start) { serde::serialize(Varint64(out_.size() - start), *this); }
  // 数组不需要记住起点，结束时由容器提供项数。
  void arrayBegin() {}
  // 编入元素数量，读端根据元素类型逐个消费。
  void arrayEnd(size_t size) { serde::serialize(Varint64(size), *this); }

  // 字段位置由反射顺序决定，线上不保留键名。
  inline void key(std::string_view) {}  // ignore key.
  // 按对象表示写入定长值，要求可平凡复制。
  void value(auto &&value)
    requires(std::is_trivially_copyable_v<std::decay_t<decltype(value)>>)
  {
    // 写入该类型实际宽度的字节，读写双方须采用一致的表示。
    append(&value, sizeof(value));
  }
  // 将任意字符范围编码成带长度的字节串。
  void value(std::string_view str) {
    // 先放正文，内嵌零字节也计入长度。
    append(str.data(), str.size());
    // 再写变长字节数，逆向缓冲区会将它放到正文之前。
    serde::serialize(Varint64(str.size()), *this);
  }
  // 连续算术向量以整块数据代替逐项调用。
  template <SerdeMemcpyableVector V>
  void value(const V &vec) {
    // 空向量只需保留零计数。
    if (!vec.empty()) {
      // 复制原有元素次序的整段字节。
      append(vec.data(), vec.size() * sizeof(typename V::value_type));
    }
    // 前缀使用元素个数，读端再乘以元素宽度。
    serde::serialize(Varint64(vec.size()), *this);
  }

  // 给上层提供当前缓冲区引用，用于绑定存储、查询长度或移交结果。
  auto &bytes() { return out_; }

  // 统一按字节交给底层追加，计长特化只累计 size。
  inline void append(auto *data, size_t size) { out_.append(reinterpret_cast<const char *>(data), size); }

 private:
  // 每个输出实例各自持有缓冲区或计数器。
  T out_;
};

// 允许未知候选降级时使用的占位类型。
struct UnknownVariantType {
  // 复制收到的类型名供调用者识别，未保存未知正文。
  SERDE_STRUCT_FIELD(type, String{});
  // TODO: add serializedBytes
};

// 以首个候选约定是否允许未知类型回退。
template <typename... Ts>
using AutoFallbackVariant = std::variant<UnknownVariantType, Ts...>;

// 默认变体遇到无法分派的名称时报错。
template <typename T>
constexpr bool is_auto_fallback_variant_v = false;

// 首项为 UnknownVariantType 的变体启用名称保留分支。
template <typename... Ts>
constexpr bool is_auto_fallback_variant_v<AutoFallbackVariant<Ts...>> = true;

// 从输入适配器就地填充 o，返回错误时不统一回滚游标和已写字段。
inline Result<Void> deserialize(auto &o, auto &&in)
  // 限定为 In 实例，原始字节串由下面的便捷入口包装。
  requires is_specialization<std::decay_t<decltype(in)>, In>
{
  // 以目标对象的实际类型选择转换和存储规则。
  using T = std::decay_t<decltype(o)>;
  // 单独提取输入类型以区分 JSON、TOML 与二进制。
  using I = std::decay_t<decltype(in)>;
  // 二进制标记决定按位置读字段还是按键查找。
  constexpr bool isBinaryIn = requires { typename I::is_binary_in; };
  // 只有 JSON 输入才探测类型专属的 RPC 解码器。
  if constexpr (std::is_same_v<I, In<JsonObject>> && requires { SerdeMethod<T>::deserializeRpcJson(o, in); }) {
    // HTTP 服务传入 Rpc 时优先恢复完整载荷。
    if (in.mode() == JsonMode::Rpc) {
      // 例如 InlineData 要求 Base64 字符串，解码失败直接返回。
      return SerdeMethod<T>::deserializeRpcJson(o, in);
    }
  }
  // 文本输入优先查找目标类型自身的可读转换函数。
  if constexpr (!isBinaryIn && requires { function_first_parameter_t<&T::serdeFromReadable>{}; }) {
    // 0. custom serde impl.
    // 以转换函数首参数类型创建临时接收对象。
    function_first_parameter_t<&T::serdeFromReadable> from{};
    // 中间值解析失败时还未改写目标。
    RETURN_AND_LOG_ON_ERROR(deserialize(from, in));
    // 由类型本身解释或校验可读表示。
    auto result = T::serdeFromReadable(from);
    // 转换错误原样上交，不能解引用失败结果。
    RETURN_AND_LOG_ON_ERROR(result);
    // 只在两阶段均成功后替换 o。
    o = std::move(*result);
    // 转换已完成，无需再按反射字段解析。
    return Void{};
  // 类型自身未提供转换时检查外部特化的可读入口。
  } else if constexpr (!isBinaryIn && requires { function_first_parameter_t<&SerdeMethod<T>::serdeFromReadable>{}; }) {
    // 例如 Status 用 InnerStatus 临时接收文本表。
    function_first_parameter_t<&SerdeMethod<T>::serdeFromReadable> from{};
    // 递归读取该表示，缺少或错误字段由其规则决定。
    RETURN_AND_LOG_ON_ERROR(deserialize(from, in));
    // 调用特化将中间表示恢复为业务对象。
    auto result = SerdeMethod<T>::serdeFromReadable(from);
    // 拒绝将失败结果写入原对象。
    RETURN_AND_LOG_ON_ERROR(result);
    // 转移已校验的转换值。
    o = std::move(*result);
    return Void{};
  // 没有专用文本转换时，文本和二进制都可使用通用的反向转换。
  } else if constexpr (requires { function_first_parameter_t<&SerdeMethod<T>::serdeFrom>{}; }) {
    // 0. custom serde impl.
    // 首参数决定输入实际读取的宽度或字符串表示。
    function_first_parameter_t<&SerdeMethod<T>::serdeFrom> from{};
    // 先消费中间值，失败时不再执行反向转换。
    RETURN_AND_LOG_ON_ERROR(deserialize(from, in));
    // 由特化还原包装类型，例如从字符串构造 Path。
    auto result = SerdeMethod<T>::serdeFrom(from);
    // 保留反向转换返回的错误码。
    RETURN_AND_LOG_ON_ERROR(result);
    // 仅成功转换后才移交目标值。
    o = std::move(*result);
    return Void{};
  // 无中间值转换时允许文本特化直接访问节点。
  } else if constexpr (!isBinaryIn && requires { SerdeMethod<T>::deserializeReadable(o, in); }) {
    // 直接返回特化结果，已修改状态由其实现决定。
    return SerdeMethod<T>::deserializeReadable(o, in);
  // 其余自定义输入实现优先于反射遍历。
  } else if constexpr (requires { SerdeMethod<T>::deserialize(o, in); }) {
    // 例如变长整数会自行推进输入并检查终止字节。
    return SerdeMethod<T>::deserialize(o, in);
  // 注册字段按当前输入格式的表边界读取。
  } else if constexpr (SerdeType<T>) {
    // 二进制切出限长子输入，文本验证当前节点为表。
    auto table = in.parseTable();
    // 无法建立表时不进入字段循环。
    RETURN_AND_LOG_ON_ERROR(table);
    // 二进制各段按成员声明顺序消费。
    if constexpr (isBinaryIn) {
      // 反射助手遇到失败结果即停，不再处理后续字段。
      return refl::Helper::iterate<T>(
          // 每轮收到一个字段描述，可由成员指针直接写入 o。
          [&](auto type) -> Result<Void> {
            // 表内还有字节才尝试解当前字段。
            if (LIKELY(*table)) {
              // 若字段只有部分字节，递归解码会报错，不能视作尾部缺省。
              return deserialize(o.*type.getter, *table);
            }
            // Missing fields at the end are acceptable.
            // 表恰好在字段间结束时保留成员现值，例如新建 StatReq 读到 flags 即结束时 cachedVersion 仍为零。
            return Void{};
          },
          // 遇到成员所属类变化时从父输入切换到下一段。
          [&]() -> Result<Void> {
            // 上一段剩余的未知尾字段随子视图丢弃，父游标已越过整段。
            table = in.parseTable();
            // 例如 ReqBase 段可省略尾部的 clientFeatures，后续 StatReq 段即使为空也须有长度前缀。
            RETURN_AND_LOG_ON_ERROR(table);
            // 新表准备好后继续处理该类的首字段。
            return Void{};
          });
    } else {
      // 文本只遍历已登记字段，输入中的额外键不会被查询。
      return refl::Helper::iterate<T>([&](auto type) -> Result<Void> {
        // 用反射名查当前字段，父类和子类共享这一张表。
        auto value = table->parseKey(type.name);
        // 找到节点时必须按目标类型解码。
        if (LIKELY(bool(value))) {
          // 字段内容不合法会中止遍历，不能套用缺键规则。
          return deserialize(o.*type.getter, *value);
        } else {
          // 只有缺键时才检查成员是否需要显式置空。
          using ItemType = std::decay_t<decltype(o.*type.getter)>;
          // 可选字段缺失时要清除对象中可能存在的旧值。
          if constexpr (is_optional_v<ItemType>) {
            // 用 nullopt 表达本次输入未提供该项。
            o.*type.getter = std::nullopt;
          // 智能指针也把缺键解释为空。
          } else if constexpr (is_smart_ptr_v<ItemType>) {
            // 撤销目标成员原有的指针持有关系。
            o.*type.getter = nullptr;
          }
        }
        // 其他缺失成员保持原值，继续检查后面的键。
        return Void{};
      });
    }
  // 拥有型字符串和借用视图共用相同的取串规则。
  } else if constexpr (std::is_same_v<std::string, T> || std::is_same_v<std::string_view, T>) {
    // 获取长度受限的二进制片段或文本节点中的字符。
    auto result = in.parseString();
    // 长度或类型错误时保留原目标值。
    RETURN_AND_LOG_ON_ERROR(result);
    // string 复制内容，string_view 仍依赖输入存储的寿命。
    o = *result;
    return Void{};
  // 可选类型先判定存在性，避免把缺值当作默认构造的正文。
  } else if constexpr (is_optional_v<T>) {
    // 用独立标记接收存在信息。
    Optional optional;
    // 二进制读取标记字节，文本检查当前节点的空值语义。
    RETURN_AND_LOG_ON_ERROR(in.parseOptional(optional));
    // 只有明确标为 HasValue 才进入正文解码。
    if (optional == Optional::HasValue) {
      // 暂存可写的内部类型，避免失败时覆盖原可选值。
      std::remove_cv_t<typename T::value_type> value;
      // 在同一输入继续读正文，出错时保留旧的 o。
      RETURN_AND_LOG_ON_ERROR(deserialize(value, in));
      // 将完整对象移入可选字段。
      o = std::move(value);
    } else {
      // 其他标记按空值处理，不消费正文。
      o = std::nullopt;
    }
    return Void{};
  // 智能指针沿用可选标记，接收端重新建立所有权。
  } else if constexpr (is_smart_ptr_v<T>) {
    // 暂存指针是否有目标的信息。
    Optional optional;
    // 标记读取失败时不能推断指针为空。
    RETURN_AND_LOG_ON_ERROR(in.parseOptional(optional));
    // 只有存在目标时才分配新对象。
    if (optional == Optional::HasValue) {
      // 独占指针和可复制指针都接收独占分配的对象。
      if constexpr (is_unique_ptr_v<T> || is_copyable_ptr_v<T>) {
        // 在解码前替换原指针，失败时新对象可能只填了一部分。
        o = std::make_unique<typename T::element_type>();
        // 直接写入指针目标，出错即退出。
        RETURN_AND_LOG_ON_ERROR(deserialize(*o, in));
      } else {
        // 共享路径先构造可写临时对象，允许最终指向 const。
        auto value = std::make_shared<std::remove_const_t<typename T::element_type>>();
        // 在临时对象内完成解析，失败时自动释放这次分配。
        RETURN_AND_LOG_ON_ERROR(deserialize(*value, in));
        // 成功后才替换共享指针。
        o = std::move(value);
      }
    } else {
      // 空标记使成员放弃原有目标。
      o = nullptr;
    }
    return Void{};
  // 按收到的类型名选择变体候选。
  } else if constexpr (is_variant_v<T>) {
    // 同时取得标签和正文输入，二进制正文共用原游标。
    auto variant = in.parseVariant();
    // 标签或外层格式错误不能由未知类型回退处理。
    RETURN_AND_LOG_ON_ERROR(variant);
    // 将运行时下标映射到候选列表中的默认构造值。
    return callByIdx<type_list_t<T>>(
        [&](auto type) -> Result<Void> {
          // 标签未命中或命中下标大于 63 的候选时，callByIdx 都传入 nullptr。
          if constexpr (std::is_same_v<decltype(type), std::nullptr_t>) {
            // 只有显式带占位候选的变体才允许继续。
            if constexpr (is_auto_fallback_variant_v<T>) {
              // 准备可独立持有名称的占位对象。
              UnknownVariantType uvt;
              // 将借用的标签复制为字符串。
              uvt.type = variant->first;
              // 用占位项替换原活动分支。
              o = std::move(uvt);
              // 二进制游标仍停在未知正文处，若同表还有后续字段，读端会从这里继续取值。
              return Void{};
            } else {
              // 普通变体报告下标越界，原活动分支保持不变。
              return makeError(StatusCode::kSerdeVariantIndexExceeded);
            }
          } else {
            // 按匹配的候选类型解析正文，失败时不切换活动项。
            RETURN_AND_LOG_ON_ERROR(deserialize(type, variant->second));
            // 完整值移入变体后才对调用者可见。
            o = std::move(type);
            return Void{};
          }
        },
        // 依次匹配注册名，找不到时返回候选数量作为越界下标。
        variantTypeNameToIndex<T>(variant->first));
    return Void{};
  // 二进制键值对在同一输入连续排列。
  } else if constexpr (is_generic_pair_v<T> && isBinaryIn) {
    // 先读第一项，失败时第二项保持原值。
    RETURN_AND_LOG_ON_ERROR(deserialize(o.first, in));
    // 第二项失败也不会还原已经写好的第一项。
    RETURN_AND_LOG_ON_ERROR(deserialize(o.second, in));
    return Void{};
  // 连续算术向量使用带长度检查的批量读取。
  } else if constexpr (SerdeMemcpyableVector<T> && isBinaryIn) {
    // 将计数校验、扩容和字节复制交给输入特化。
    return in.parseMemcpyableVector(o);
  // 其他二进制容器按前缀中的元素数量重建。
  } else if constexpr (Container<T> && isBinaryIn) {
    // 计数采用变长无符号整数，单位是项。
    Varint64 size = 0;
    // 计数损坏时尚未清空原容器。
    RETURN_AND_LOG_ON_ERROR(deserialize(size, in));
    // 从此处起失败可能留下已经插入的新元素。
    o.clear();
    // 只对提供 reserve 的容器预留空间。
    if constexpr (requires { o.reserve(size); }) {
      // 直接依据输入项数预留，元素正文尚未逐个验证。
      o.reserve(size);
    }
    // 用插入迭代器统一处理顺序容器和关联容器。
    auto inserter = std::inserter(o, o.end());
    // 每轮消费一项，遇到首个解码错误提前返回。
    for (uint64_t i = 0; i < size; ++i) {
      // 键值对需要先准备可写的键，避开映射元素的 const 限定。
      if constexpr (is_generic_pair_v<typename T::value_type>) {
        // 临时键去掉只读限定以供填充。
        std::remove_cv_t<typename T::value_type::first_type> first;
        // 键失败则不继续消费对应值。
        RETURN_AND_LOG_ON_ERROR(deserialize(first, in));
        // 单独构造可写的第二项。
        std::remove_cv_t<typename T::value_type::second_type> second;
        // 值也解出后才允许组成容器元素。
        RETURN_AND_LOG_ON_ERROR(deserialize(second, in));
        // 一次插入完整键值对，避免留下半对数据。
        inserter++ = typename T::value_type{std::move(first), std::move(second)};
      } else {
        // 普通元素通过构造适配器准备，兼容 Status 和 Result。
        auto value = DefaultConstructor<std::remove_cv_t<typename T::value_type>>::construct();
        // 临时元素未解完时不插入本轮数据。
        RETURN_AND_LOG_ON_ERROR(deserialize(value, in));
        // 把成功解出的对象移入容器。
        inserter++ = std::move(value);
      }
    }
    // 按声明数量消费完毕，实际去重规则由目标容器决定。
    return Void{};
  // 文本向量和集合预期数组，映射预期表，游标类型必须与目标匹配。
  } else if constexpr (is_vector_v<T> || is_set_v<T> || is_map_v<T>) {
    // parseContainer 按源节点创建游标，后面按目标类型还原游标，两者是否匹配没有额外检查。
    auto containerResult = in.parseContainer();
    // 标量节点无法遍历，失败时保留原容器。
    RETURN_AND_LOG_ON_ERROR(containerResult);
    // 固定本轮要访问的源项数，空容器不会解引用游标。
    auto size = containerResult->first;
    // 接管带删除器的游标，任何早退都会析构并归还池存储。
    auto it = std::move(containerResult->second);
    // 清除旧元素后逐项填入，出错不会撤销先前插入。
    o.clear();
    // 有预留接口时提前分配容纳源项的空间。
    if constexpr (requires { o.reserve(size); }) {
      // 按源项数估计容量，即使目标集合可能去重。
      o.reserve(size);
    }
    // 统一通过插入迭代器接收转换完成的元素。
    auto inserter = std::inserter(o, o.end());
    // 每轮处理源表的一对键值或数组的一个元素。
    for (uint32_t i = 0; i < size; ++i) {
      // 映射要先把文本键转换为目标键类型。
      if constexpr (is_map_v<T>) {
        // 读取键时游标保持不动，以便稍后读取同一项的值。
        auto keyResult = in.fetchKey(it);
        // JSON 非字符串键在此终止遍历。
        RETURN_AND_LOG_ON_ERROR(keyResult);
        // 暂借节点内的字符，转换期间必须保留输入树。
        std::string_view key = *keyResult;
        // 去掉映射键的 const 限定以允许扫描写入。
        using KeyType = std::remove_cv_t<typename T::value_type::first_type>;
        // 为本轮键转换准备目标对象。
        KeyType first;
        // 优先采用直接接受字符串视图的构造方式。
        if constexpr (requires { first = KeyType{key}; }) {
          // 保留键的文本内容，不经数值扫描。
          first = KeyType{key};
        // 否则尝试使用键类型支持的扫描规则。
        } else if constexpr (requires { scn::scan(key, "{}", first); }) {
          // 将文本解析到临时键中。
          auto result = scn::scan(key, "{}", first);
          // 扫描失败时不再读取值或移动游标。
          if (!result) {
            // 将不可解析的键报告为无效参数。
            return makeError(StatusCode::kInvalidArg);
          }
        // 包装键若不能直接扫描，则尝试写入其底层类型。
        } else if constexpr (requires { scn::scan(key, "{}", first.toUnderType()); }) {
          // 让扫描器通过底层引用填充键。
          auto result = scn::scan(key, "{}", first.toUnderType());
          // 底层值转换同样必须成功才能插入。
          if (!result) {
            // 保持两类扫描失败的错误码一致。
            return makeError(StatusCode::kInvalidArg);
          }
        } else {
          // 无可用转换方式时拒绝该键类型。
          return makeError(StatusCode::kInvalidArg);
        }
        // 值暂存在可写对象中，键和值仍对应当前游标。
        std::remove_cv_t<typename T::value_type::second_type> second;
        // 递归解析同一表项的值，不在此步递增位置。
        RETURN_AND_LOG_ON_ERROR(deserialize(second, in.fetchValue(it)));
        // 键值均就绪后才插入映射。
        inserter++ = typename T::value_type{std::move(first), std::move(second)};
        // 一整项处理完毕，再让游标指向下一个键。
        in.next(it);
      } else {
        // 数组路径只需准备一个临时元素。
        std::remove_cv_t<typename T::value_type> value;
        // 取出子节点的同时游标已前移，解码失败会结束整个循环。
        RETURN_AND_LOG_ON_ERROR(deserialize(value, in.fetchAndNext(it)));
        // 仅把完整元素转交向量或集合。
        inserter++ = std::move(value);
      }
    }
    // 所有源项处理结束，局部游标随作用域退出回收。
    return Void{};
  // 二进制定宽字段无需经过文本类型转换。
  } else if constexpr (isBinaryIn && SerdeCopyable<T>) {
    // 输入端按目标宽度检查剩余长度并复制。
    return in.parseCopyable(o);
  // 布尔值须在普通整数分支前识别。
  } else if constexpr (std::is_same_v<T, bool>) {
    // 要求节点本身是布尔类型。
    auto result = in.parseBoolean();
    // 类型不符就保留原布尔值并返回。
    RETURN_AND_LOG_ON_ERROR(result);
    // 将解析后的真假值写入目标。
    o = *result;
    return Void{};
  // 其他整数统一从有符号中间值读取。
  } else if constexpr (std::is_integral_v<T>) {
    // 由当前文本格式判断是否为整数节点。
    auto result = in.parseInteger();
    // 类型检查失败时不进行赋值转换。
    RETURN_AND_LOG_ON_ERROR(result);
    // 按目标宽度赋值，此处未另做窄化范围检查。
    o = *result;
    return Void{};
  // 浮点目标接受文本端支持的数字节点。
  } else if constexpr (std::is_floating_point_v<T>) {
    // 先以 double 接收浮点数或转换后的整数。
    auto result = in.parseFloat();
    // 非数字节点无法写入浮点字段。
    RETURN_AND_LOG_ON_ERROR(result);
    // 在赋值时转换为目标精度。
    o = *result;
    return Void{};
  // 枚举按文本名称还原，二进制枚举已走定宽分支。
  } else if constexpr (std::is_enum_v<T>) {
    // 临时借用枚举名，无需复制字符串。
    std::string_view str;
    // 先要求输入为字符串，再尝试匹配枚举。
    RETURN_AND_LOG_ON_ERROR(deserialize(str, in));
    // 使用与输出一致的标志枚举规则解析名称。
    auto result = magic_enum::enum_cast<T, magic_enum::as_flags<magic_enum::detail::is_flags_v<T>>>(str);
    // 仅匹配到合法枚举时才替换目标。
    if (result.has_value()) {
      // 取出已确认存在的枚举值。
      o = *result;
      return Void{};
    }
    // 未知名称连同目标类型返回，便于定位配置或请求中的错误。
    return makeError(StatusCode::kSerdeUnknownEnumValue,
                     fmt::format("unknown enum value {} for type {}", str, nameof::nameof_full_type<T>()));
  } else {
    // 未命中任何输入规则时交由不支持类型的调用诊断。
    return notSupportToDeserialize(o, in);
  }
}

// 二进制读取器只持有未消费区间，调用者负责维持底层字节的寿命。
template <>
class In<std::string_view> {
 public:
  // 此标记让通用解码选择有序字段和原始字节路径。
  using is_binary_in = void;

  // 从完整报文或上层切出的子区间建立独立游标。
  In(std::string_view str)
      : str_(str) {}

  // 空表使反射循环跳过该段全部字段，复用目标对象时也不会清除旧值。
  operator bool() const { return !str_.empty(); }

  // 读取一段结构正文并让父游标直接越过整段。
  Result<In> parseTable() {
    // 表长度按字节计，前缀本身不在长度内。
    Varint64 length;
    // 先消耗变长前缀，缺少终止字节时直接返回错误。
    RETURN_AND_LOG_ON_ERROR(serde::deserialize(length, *this));
    // 限制声明长度不能越过当前输入边界。
    if (UNLIKELY(length > str_.length())) {
      // 数据不足时不能把截断的表当作合法的旧版本。
      return makeError(StatusCode::kSerdeInsufficientLength,
                       fmt::format("string short {} > {}", length, str_.length()));
    }
    // 子游标只看得到本表正文，不能读到相邻表。
    auto table = In{str_.substr(0, length)};
    // 即使子解析只识别前几个字段，父输入也已对齐下一段。
    str_.remove_prefix(length);
    // 返回独立推进的子视图，两者共享同一份字节。
    return table;
  }

  // MessagePacket<> 把发送端写的载荷表长当作字符串字节数，先借用正文，暂不解码业务对象。
  Result<std::string_view> parseString() {
    // 字符串使用字节长度，可包含任意零字节。
    Varint64 length;
    // 解码前缀后剩余区间从字符串首字节开始。
    RETURN_AND_LOG_ON_ERROR(serde::deserialize(length, *this));
    // 必须完整容纳声明的内容，不能依赖 substr 自动缩短。
    if (UNLIKELY(length > str_.length())) {
      // 超界时只消费了前缀，正文尚未移除。
      return makeError(StatusCode::kSerdeInsufficientLength,
                       fmt::format("string short {} > {}", length, str_.length()));
    }
    // 直接借用指定范围，不为结尾添加零字符。
    auto value = str_.substr(0, length);
    // 将后续字段留在当前输入的开头。
    str_.remove_prefix(length);
    // 视图仍指向调用者的报文或持久化值。
    return value;
  }

  // 分离变体的类型名，正文继续使用本对象的游标。
  Result<std::pair<std::string_view, In &>> parseVariant() {
    // 标签只在匹配候选时需要，使用借用视图即可。
    std::string_view typeName;
    // 按普通长度前缀字符串读取标签，失败时无法分派。
    RETURN_AND_LOG_ON_ERROR(serde::deserialize(typeName, *this));
    // 返回引用让候选解码推进原输入，变体没有独立正文长度。
    return std::pair<std::string_view, In &>(typeName, *this);
  }

  // 按 Optional 的单字节底层表示读取存在标记。
  Result<Void> parseOptional(Optional &optional) { return serde::deserialize(optional, *this); }

  // 定长字段在确认足够字节后才写入目标。
  Result<Void> parseCopyable(auto &o) {
    // 先比较剩余字节，防止读到表外。
    if (UNLIKELY(sizeof(o) > str_.length())) {
      // 短输入时保留原对象和当前游标位置。
      return makeError(StatusCode::kSerdeInsufficientLength,
                       fmt::format("trivially copyable {} > {}", sizeof(o), str_.length()));
    }
    // 用复制避免对报文起始地址的对齐提出要求。
    std::memcpy(&o, str_.data(), sizeof(o));
    // 只移除目标类型占用的字节数。
    str_.remove_prefix(sizeof(o));
    // 此次成功仅表示一个定长值已读取。
    return Void{};
  }

  // 先验证元素数量和正文长度，再一次性恢复算术向量。
  template <SerdeMemcpyableVector V>
  Result<Void> parseMemcpyableVector(V &vec) {
    // 前缀含元素个数，不能直接当作复制长度。
    Varint64 size;
    // 数量前缀无效时不改变原向量。
    RETURN_AND_LOG_ON_ERROR(serde::deserialize(size, *this));

    // 在检查平台容量前保留完整的 64 位计数。
    const auto count = static_cast<uint64_t>(size);
    // 先排除目标容器无法表示的元素数量。
    if (UNLIKELY(count > vec.max_size())) {
      // 此处容量超限也归入长度错误。
      return makeError(StatusCode::kSerdeInsufficientLength,
                       fmt::format("vector size {} exceeds max size {}", count, vec.max_size()));
    }

    // 元素宽度由接收端的向量类型决定。
    constexpr auto itemSize = sizeof(typename V::value_type);
    // 用除法检查可容纳项数，避免先乘字节宽度发生溢出。
    if (UNLIKELY(count > str_.size() / itemSize)) {
      // 正文不足时尚未分配或改写元素。
      return makeError(StatusCode::kSerdeInsufficientLength,
                       fmt::format("vector short {} * {} > {}", count, itemSize, str_.size()));
    }

    // 通过上限和剩余长度检查后再计算实际字节数。
    const auto bytes = static_cast<size_t>(count) * itemSize;
    // 若容器支持跳过初始化，就无需在覆盖前逐项清零。
    if constexpr (requires { folly::resizeWithoutInitialization(vec, count); }) {
      // 调整逻辑大小，随后整段数据都会被覆盖。
      folly::resizeWithoutInitialization(vec, count);
    } else {
      // 不支持该优化的容器按常规方式调整大小。
      vec.resize(count);
    }
    // 空向量已完成清空，不必访问可能为空的数据指针。
    if (bytes != 0) {
      // 连续复制所有元素，保留编码时的内存排列。
      std::memcpy(vec.data(), str_.data(), bytes);
      // 仅推进正文占用的范围，后续字段仍可读取。
      str_.remove_prefix(bytes);
    }
    // 数量为零和非零均已完成本字段解码。
    return Void{};
  }

  // 变长整数特化通过此引用逐字节缩短未读区间。
  auto &str() { return str_; }

 private:
  // 只记录剩余字节的起点和长度，移除前缀不会释放存储。
  std::string_view str_;
};

// JSON 输入在解析树中定位节点，同时携带嵌套字段所需的模式。
template <>
class In<JsonObject> {
 public:
  // 从外部节点借用数据，默认按可读表示解释。
  In(const JsonObject &obj, JsonMode mode = JsonMode::Readable)
      // 不复制树，构造者需保证节点存活。
      : obj_(obj),
        // 将调用者选择的模式保存在当前视图中。
        mode_(mode) {}
  // 为底层 dynamic 子节点提供转接构造。
  template <class T>
  In(const T &obj, JsonMode mode = JsonMode::Readable);
  // RPC 钩子据此区分完整载荷和诊断表示。
  JsonMode mode() const { return mode_; }
  // 解析期间同步调用 func，返回后不应继续借用临时树。
  static Result<Void> parse(std::string_view str, std::function<Result<Void>(const JsonObject &)> func);

  // 按名称查子节点，缺键以状态码报告。
  Result<In> parseKey(std::string_view key) const;
  // 确认当前节点是可按键访问的对象。
  Result<In> parseTable() const;

  // 只接受原生 JSON 布尔节点。
  Result<bool> parseBoolean() const;
  // 要求整数节点并返回有符号中间值。
  Result<int64_t> parseInteger() const;
  // 允许整数和浮点节点统一转为 double。
  Result<double> parseFloat() const;

  // 返回依赖节点存储的字符串视图。
  Result<std::string_view> parseString() const;
  // 拆出字符串标签和仍带原模式的正文输入。
  Result<std::pair<std::string_view, In>> parseVariant() const;

  // 通过输出参数指明当前节点是否为 null。
  Result<Void> parseOptional(Optional &optional) const;

  // 返回容器项数和拥有删除器的对象或数组迭代器。
  Result<std::pair<uint32_t, std::unique_ptr<void, void (*)(void *)>>> parseContainer() const;

  // 数组取值同时递增，调用者按项数控制边界。
  In fetchAndNext(std::unique_ptr<void, void (*)(void *)> &it) const;
  // 对象取键保留当前位置，键须为字符串。
  Result<std::string_view> fetchKey(std::unique_ptr<void, void (*)(void *)> &it) const;
  // 取得与当前键配对的值，继续传递模式。
  In fetchValue(std::unique_ptr<void, void (*)(void *)> &it) const;
  // 一对键值完成后由调用者推进对象游标。
  void next(std::unique_ptr<void, void (*)(void *)> &it) const;

 private:
  // 节点归外部解析树持有，复制 In 只会共享引用。
  const JsonObject &obj_;
  // 记录本次请求选择的读法，子节点显式继承。
  JsonMode mode_;
};

// TOML 输入借用配置树，支持内存文本和文件两种入口。
template <>
class In<TomlObject> {
 public:
  // 直接引用已有 TOML 节点，无需复制子树。
  In(const TomlObject &obj)
      : obj_(obj) {}
  // 允许实现文件从底层 toml::value 构造视图。
  template <class T>
  In(const T &obj);
  // 内存解析成功后同步调用 func 填充目标。
  static Result<Void> parse(std::string_view str, std::function<Result<Void>(const TomlObject &)> func);
  // 从 path 解析配置文件，失败时保留文件路径信息。
  static Result<Void> parseFile(const Path &path, std::function<Result<Void>(const TomlObject &)> func);

  // 查找表键并借用对应节点，缺键交由上层解释。
  Result<In> parseKey(std::string_view key) const;
  // 确认当前值为 TOML 表后再按字段读取。
  Result<In> parseTable() const;

  // 布尔配置要求节点本身具有布尔类型。
  Result<bool> parseBoolean() const;
  // 读取整数节点，目标宽度在外层处理。
  Result<int64_t> parseInteger() const;
  // 浮点配置也接受整数字面量。
  Result<double> parseFloat() const;

  // 临时字符串视图随所在 TOML 节点失效。
  Result<std::string_view> parseString() const;
  // 将变体表拆分为类型名和待解析的值。
  Result<std::pair<std::string_view, In>> parseVariant() const;

  // 通过输出参数报告节点是否未初始化。
  Result<Void> parseOptional(Optional &optional) const;

  // 提供表或数组的总项数和需要归还的池化游标。
  Result<std::pair<uint32_t, std::unique_ptr<void, void (*)(void *)>>> parseContainer() const;

  // 数组路径取当前子节点后自动推进一项。
  In fetchAndNext(std::unique_ptr<void, void (*)(void *)> &it) const;
  // 表路径先借用当前项的键名。
  Result<std::string_view> fetchKey(std::unique_ptr<void, void (*)(void *)> &it) const;
  // 继续读取同一项的值，直到调用 next 才换项。
  In fetchValue(std::unique_ptr<void, void (*)(void *)> &it) const;
  // 显式推进表游标，须与成功读取的键值对一一对应。
  void next(std::unique_ptr<void, void (*)(void *)> &it) const;

 private:
  // 当前输入只借用配置节点，不负责管理解析树。
  const TomlObject &obj_;
};

// 将对象编码成独立二进制字符串，例如 Inode::store 用作事务写入值。
inline std::string serialize(const auto &o) {
  // 由网络分配器提供向低地址生长的临时缓冲区。
  Out<DownwardBytes<net::Allocator<>>> out;
  // 递归写入字段及前缀，此时尚未发包或提交事务。
  serialize(o, out);
  // 复制有效区间到字符串，局部缓冲区随后释放。
  return out.bytes().toString();
}

// 需要直接接管底层字节时使用此入口。
inline DownwardBytes<net::Allocator<>> serializeBytes(const auto &o) {
  // 以可移动的网络缓冲区承载结果。
  Out<DownwardBytes<net::Allocator<>>> out;
  // 沿用与字符串入口一致的二进制布局。
  serialize(o, out);
  // 移交缓冲区所有权，省去生成字符串的复制。
  return std::move(out.bytes());
}

// 向调用者提供的 capacity 字节空间尾部写入，容量不足会触发底层致命日志。
inline void serializeToUserBuffer(const auto &o, uint8_t *data, size_t capacity) {
  // 此特化只使用外部存储，不会自动扩容。
  Out<DownwardBytes<UserBufferAllocator>> out;
  // 初始写入位置在 data 加 capacity 处，数据向低地址展开。
  out.bytes().setBuffer(data, capacity);
  // CallContext 按计长结果发送整段，若两次遍历间编码变短，缓冲区头部会留下未写入的字节。
  serialize(o, out);
}

// 计算同一对象按二进制规则编码后占用的总字节数。
inline auto serializeLength(const auto &o) {
  // 空分配器特化只累计追加长度，不保留正文。
  Out<DownwardBytes<void>> out;
  // SerdeBuffer 大对象路径先计量整个包，CallContext 单独压缩载荷时只计量业务结果。
  serialize(o, out);
  // 调用方可据此预留空间或分配精确长度的输出。
  return out.bytes().size();
}

// 从借用字节串读取一个对象，成功不要求输入恰好耗尽。
inline Result<Void> deserialize(auto &o, std::string_view str) {
  // 只移动本地游标，调用者传入的视图范围不变。
  serde::In<std::string_view> in(str);
  // 返回时不接管底层字节，例如 Waiter::post 需将接收缓冲和含载荷视图的包一起交给等待项。
  return deserialize(o, in);
}

// 把反射对象转换为可保存的 TOML 配置文本。
inline std::string toTomlString(const auto &o) {
  // 使用独立 TOML 节点栈，避免与其他编码共享中间状态。
  Out<TomlObject> out;
  // 逐项建立表、数组和标量，缺值字段由 TOML 输出端略去。
  serialize(o, out);
  // 在栈销毁前把根表格式化为独立字符串。
  return out.toString();
}

// 显式指定 JSON 表示模式以及是否排序和美化。
inline std::string toJsonString(const auto &o, JsonMode mode, bool sortKeys = false, bool prettyFormatting = false) {
  // 模式随输出栈传入所有嵌套特化。
  Out<JsonObject> out(mode);
  // 先构造完整节点树，RPC 特化可在此编码原始字节。
  serialize(o, out);
  // 排序和缩进只改变最终文本布局。
  return out.toString(sortKeys, prettyFormatting);
}

// 常规格式化默认使用可读模式，载荷可能仅含摘要。
inline std::string toJsonString(const auto &o, bool sortKeys = false, bool prettyFormatting = false) {
  // 将两个布尔选项按键排序、缩进的顺序传递。
  return toJsonString(o, JsonMode::Readable, sortKeys, prettyFormatting);
}

// 从 JSON 填充既有对象，HTTP 服务通过 mode 选择 RPC 规则。
inline Result<Void> fromJsonString(auto &o, std::string_view str, JsonMode mode = JsonMode::Readable) {
  // 在解析回调内完成递归读取，返回后临时节点中的视图不再有效。
  return In<JsonObject>::parse(str, [&](const JsonObject &obj) { return deserialize(o, In<JsonObject>(obj, mode)); });
}

// 从内存配置解析 TOML 并将字段写入 o。
inline Result<Void> fromTomlString(auto &o, std::string_view str) {
  // 让字段读取发生在局部配置树销毁之前。
  return In<TomlObject>::parse(str, [&](const TomlObject &obj) { return deserialize(o, In<TomlObject>(obj)); });
}

// 从文件填充目标，调用者可区分读取失败和字段解码错误。
inline Result<Void> fromTomlFile(auto &o, const Path &path) {
  // 解析成功才会调用回调，已写字段在后续错误时不回滚。
  return In<TomlObject>::parseFile(path, [&](const TomlObject &obj) { return deserialize(o, In<TomlObject>(obj)); });
}

// 检查能否形成二进制输出调用表达式，不展开函数体逐字段验证。
template <typename T>
concept SerializableToBytes = requires(const T &o) { serialize(o); };

// 探测常量对象是否可用于 TOML 输出入口。
template <typename T>
concept SerializableToToml = requires(const T &o) { toTomlString(o); };

// 为 JSON 格式化约束检查调用表达式。
template <typename T>
concept SerializableToJson = requires(const T &o) { toJsonString(o); };

// 组合检查二进制与 JSON 输出入口，Lazy 以此限制内部类型。
template <typename T>
concept Serializable = requires(const T &o) {
  // 要求能形成默认的二进制序列化调用。
  serialize(o);
  // 同时要求能形成可读 JSON 调用。
  toJsonString(o);
};

}  // namespace hf3fs::serde

// 为无返回数据的成功结果提供零字节正文。
template <>
struct ::hf3fs::serde::SerdeMethod<::hf3fs::Void> {
  // 二进制不追加内容，外层 Result 仍会写成功标记。
  static constexpr auto serialize(Void, auto &&) {}                 // DO NOTHING.
  // 接收 Void 无需消耗输入，直接返回解码成功。
  static Result<Void> deserialize(Void, auto &) { return Void{}; }  // DO NOTHING.
  // 可读输出用字符串明确表示空结果。
  static constexpr std::string_view serdeToReadable(Void) { return "Void"; };
};

// 状态通过数字码和可选消息传输，进程内附加对象不进入此编码。
template <>
struct ::hf3fs::serde::SerdeMethod<::hf3fs::Status> {
  // 以逆向写入顺序生成状态正文。
  static constexpr auto serialize(const Status &status, auto &out) {
    // 默认省略空消息的字符串长度和内容。
    std::optional<std::string_view> msg = std::nullopt;
    // 仅非空消息需要单独的字符串正文。
    if (!status.message().empty()) {
      // 借用 status 已持有的字符，供本次同步编码使用。
      msg = status.message();
    }
    // 先写可选消息，使其在线上位于状态码之后。
    serde::serialize(msg, out);
    // 最后前置数字码，接收端无需先解析字符串即可取得它。
    serde::serialize(status.code(), out);
  }

  // 从连续的状态码和消息还原 Status。
  static Result<Void> deserialize(Status &status, auto &&in) {
    // 用协议定义的状态码宽度读取首项。
    status_code_t code;
    // 状态码不完整时不尝试读取消息。
    RETURN_AND_LOG_ON_ERROR(serde::deserialize(code, in));
    // 消息先借用输入，构造 Status 时再复制。
    std::optional<std::string_view> msg;
    // 先检查存在标记及可能的字符串是否完整。
    RETURN_AND_LOG_ON_ERROR(serde::deserialize(msg, in));
    // 只有明确携带消息时才构造带文本的状态。
    if (msg.has_value()) {
      // Status 复制视图内容，结果不再依赖原报文。
      status = Status(code, msg.value());
    } else {
      // 无消息时只保存状态码。
      status = Status(code);
    }
    // 解码成功与该状态是否代表业务错误是两个判断。
    return Void{};
  }

  // 文本状态以具名字段展示，额外提供便于阅读的类型名。
  struct InnerStatus {
    // 数字码是反向构造状态的依据，默认值为零。
    SERDE_STRUCT_FIELD(code, uint16_t{});
    // 用独立字符串承载诊断，空串对应无消息。
    SERDE_STRUCT_FIELD(msg, std::string{});
    // 保存由状态码查得的说明名称，仅用于展示。
    SERDE_STRUCT_FIELD(type, std::string{});
  };

  // 把运行时状态转换成可由反射展开的文本结构。
  static auto serdeToReadable(const Status &status) {
    // 复制消息和状态名称，临时表自行持有字符数据。
    return InnerStatus{status.code(), std::string(status.message()), std::string(StatusCode::toString(status.code()))};
  }

  // 根据可读结构重建状态，外层 Result 表示转换是否成功。
  static Result<Status> serdeFromReadable(const InnerStatus &inner) {
    // The 'type' field is informational only; ignore it during deserialization.
    // 空消息无需为诊断分配额外存储。
    if (inner.msg.empty()) {
      // 即便数字码表示错误，也将 Status 作为成功解出的值返回。
      return folly::makeExpected<Status>(Status{inner.code});
    } else {
      // 有消息时同时保留代码和说明文本。
      return folly::makeExpected<Status>(Status{inner.code, inner.msg});
    }
  }
};

// 为 RPC 返回值区分成功正文与错误状态，外层编解码另有自己的成败。
template <class T>
struct ::hf3fs::serde::SerdeMethod<::hf3fs::Result<T>> {
  // 二进制结果只写活动分支，再把判别位放在正文前。
  static auto serialize(const ::hf3fs::Result<T> &result, auto &out) {
    // 读取一次结果状态，供选择正文和写标记共用。
    bool hasValue = result.hasValue();
    // 成功结果才能访问 value。
    if (hasValue) {
      // 按实际响应类型递归编码，Void 不增加正文长度。
      serde::serialize(result.value(), out);
    } else {
      // 错误分支统一编码 Status，无需构造响应对象。
      serde::serialize(result.error(), out);
    }
    // 向前写入布尔值，让接收方首先确定要读取哪种正文。
    out.value(hasValue);
  }

  // HTTP 返回的 JSON 以唯一的成员名指示本次业务结果。
  static auto serializeReadable(const ::hf3fs::Result<T> &result, auto &out) {
    // 新建结果外表，将分支键与响应自身字段隔开。
    auto start = out.tableBegin(false);
    {
      // 按业务调用结果选择唯一的输出键。
      if (result.hasValue()) {
        // 成功时用 value 标识响应正文。
        out.key("value");
        // 嵌套响应仍使用同一输出模式，保留 RPC 字节字段。
        serde::serialize(result.value(), out);
      } else {
        // 失败时改用 error 标识错误对象。
        out.key("error");
        // 状态的文本特化会提供数字码、消息和说明名。
        serde::serialize(result.error(), out);
      }
    }
    // 结束结果表，交由调用方格式化或写入父节点。
    out.tableEnd(start);
  }

  // ClientContext::call 先检查解码状态，失败时若持有传输就将其置为失效，成功才交付 result。
  static Result<Void> deserialize(::hf3fs::Result<T> &result, auto &&in) {
    // 为首个布尔判别值准备接收位置。
    bool hasValue = false;
    // 缺少标记时不能把默认 false 当成远端业务失败。
    RETURN_AND_LOG_ON_ERROR(serde::deserialize(hasValue, in));
    // 成功标记要求后续布局符合 T。
    if (hasValue) {
      // 先用局部响应承接可能只解析一部分的字段。
      T value;
      // 正文损坏时返回解码错误，保留旧 result。
      RETURN_AND_LOG_ON_ERROR(serde::deserialize(value, in));
      // 完整响应移入成功分支后可由客户端取值。
      result = std::move(value);
    } else {
      // 用 OK 创建可写状态，实际错误由后续输入决定。
      Status status = Status::OK;
      // 必须完整还原远端状态才能交付业务错误。
      RETURN_AND_LOG_ON_ERROR(serde::deserialize(status, in));
      // 远端错误存入 result，外层仍返回成功，客户端不会因此走解码失败的连接处置路径。
      result = makeError(std::move(status));
    }
    // 两个分支都可成功解码，调用方仍须检查 result。
    return Void{};
  }
};

// 路径借用已有字符串规则，避免直接编码平台路径对象的内存布局。
template <>
struct hf3fs::serde::SerdeMethod<hf3fs::Path> {
  // 取路径的字符串表示交给通用编码器。
  static auto serdeTo(const hf3fs::Path &p) { return p.string(); }
  // 从输入视图复制字符，使路径独立于报文或解析树。
  static Result<hf3fs::Path> serdeFrom(std::string_view str) { return hf3fs::Path{std::string{str}}; }
};

FMT_BEGIN_NAMESPACE

// 为支持 JSON 输出的反射类型提供 fmt 文本格式化。
template <::hf3fs::serde::SerdeType T>
  requires(::hf3fs::serde::SerializableToJson<T>)
struct formatter<T> : formatter<std::string_view> {
  // 暂存当前格式串解析出的规格，输出阶段会检查调试标志。
  detail::dynamic_format_specs<char> specs_;
  /* Copy from https://fmt.dev/latest/api.html#formatting-user-defined-types */
  // 从格式上下文读取并校验格式说明。
  template <typename ParseContext>
  constexpr auto parse(ParseContext &ctx) -> decltype(ctx.begin()) {
    // 在当前字段范围内解析规格，保留结束位置供 fmt 继续。
    auto end = detail::parse_format_specs(ctx.begin(), ctx.end(), specs_, ctx, detail::type::char_type);
    // 按字符格式规则检查已取得的规格。
    detail::check_char_specs(specs_);
    // 返回解析终点，避免消费下一个格式字段。
    return end;
  }

  // 将反射对象的可读 JSON 写入调用者提供的格式上下文。
  template <typename FormatContext>
  auto format(const T &t, FormatContext &ctx) const {
    // 调试展示同时要求键排序和缩进。
    bool debug = specs_.type == presentation_type::debug;
    // 复用字符串格式器输出生成的文本并返回写入位置。
    return formatter<std::string_view>::format(
        // 两个布尔参数分别控制排序和美化，此处仍使用可读模式。
        hf3fs::serde::toJsonString(t, debug /*sortKeys*/, debug /*prettyFormatting*/),
        ctx);
  }
};

FMT_END_NAMESPACE
