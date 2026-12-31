#pragma once

#include <folly/sorted_vector_types.h>
#include <map>
#include <optional>
#include <set>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <variant>
#include <vector>

#include "common/utils/CopyablePtr.h"
#include "common/utils/RobinHood.h"

namespace hf3fs {

// 判断 T 是否直接由指定的类型模板实例化，默认不匹配，也不剥离引用或限定符。
template <class T, template <class...> class Primary>
struct is_specialization_of : std::false_type {};

// 能从 T 拆出同一模板及其类型实参时命中，包括模板的默认类型参数。
template <template <class...> class Primary, class... Args>
struct is_specialization_of<Primary<Args...>, Primary> : std::true_type {};

// 把判定结果暴露为编译期布尔值，供编解码分支直接选择。
template <class T, template <class...> class Primary>
inline constexpr bool is_specialization_of_v = is_specialization_of<T, Primary>::value;

// 为 requires 表达式提供同一判定，反射查询据此限定返回值为元组。
template <typename T, template <class...> class Primary>
concept is_specialization = is_specialization_of_v<T, Primary>;

// 识别任意分配器的标准向量，二进制批量拷贝还需另查元素是否为非布尔算术类型。
template <class T>
inline constexpr bool is_vector_v = is_specialization_of_v<T, std::vector>;

// 将有序集合和散列集合都归入逐元素编解码的集合分支。
template <class T>
inline constexpr bool is_set_v = is_specialization_of_v<T, std::set> || is_specialization_of_v<T, std::unordered_set>;

// 识别键值容器，使可读格式的序列化器能分开处理键和值。
template <class T>
inline constexpr bool is_map_v = is_specialization_of_v<T, std::map> || is_specialization_of_v<T, std::unordered_map> ||
                                 // Folly 的有序向量映射也按键值对处理，不能仅凭存储布局归入向量。
                                 is_specialization_of_v<T, folly::sorted_vector_map>;

// robin_hood 集合带有非类型负载参数，需单独匹配而不能套用纯类型参数模板。
template <typename Key, typename Hash, typename KeyEqual, size_t MaxLoad>
inline constexpr bool is_set_v<robin_hood::unordered_set<Key, Hash, KeyEqual, MaxLoad>> = true;

// 保留键、值、哈希、相等判定和负载参数的匹配范围，把这类散列表归入映射。
template <typename Key, typename T, typename Hash, typename KeyEqual, size_t MaxLoad>
inline constexpr bool is_map_v<robin_hood::unordered_map<Key, T, Hash, KeyEqual, MaxLoad>> = true;

// 先用标准特征识别编译期长度已知的原生数组。
template <class T>
inline constexpr bool is_bounded_array_v = std::is_bounded_array_v<T>;

// 标准数组是类模板，另行把任意固定长度的 std::array 纳入同一分类。
template <class T, size_t N>
inline constexpr bool is_bounded_array_v<std::array<T, N>> = true;

// 汇总按单个元素类型检查的容器，RPC 的远程缓冲区检查会继续追踪元素类型。
template <typename T>
inline constexpr bool is_linear_container_v = is_bounded_array_v<T> || is_vector_v<T> || is_set_v<T>;

// 识别可选项，让序列化器区分缺失标记和实际值。
template <class T>
inline constexpr bool is_optional_v = is_specialization_of_v<T, std::optional>;

// 识别独占指针，解码有值分支时为被指对象分配独立存储。
template <class T>
inline constexpr bool is_unique_ptr_v = is_specialization_of_v<T, std::unique_ptr>;

// CopyablePtr 需单独识别，读到有值标记后与 unique_ptr 一样先替换指针再解码，失败可能留下部分内容。
template <class T>
inline constexpr bool is_copyable_ptr_v = is_specialization_of_v<T, CopyablePtr>;

// 共享指针解码时先填好临时共享对象，成功后再交给目标字段。
template <class T>
inline constexpr bool is_shared_ptr_v = is_specialization_of_v<T, std::shared_ptr>;

// 三类指针共用有无值标记，线上传输所指内容而非进程地址。
template <class T>
inline constexpr bool is_smart_ptr_v = is_unique_ptr_v<T> || is_copyable_ptr_v<T> || is_shared_ptr_v<T>;

// 识别 std::variant，解码器先把报文中的类型名映射为本地候选下标。
template <class T>
inline constexpr bool is_variant_v = is_specialization_of_v<T, std::variant>;

// 严格匹配标准 pair，RPC 类型检查会分别递归检查两端。
template <class T>
inline constexpr bool is_pair_v = is_specialization_of_v<T, std::pair>;

// 允许泛型调用方统一查询可能被 optional 包裹的值类型。
template <typename T>
struct remove_optional {
  // 未匹配可选项时完整保留输入类型。
  using type = T;
};

// 只拆最外层 optional，嵌套可选项仍保留内层的缺失语义。
template <typename T>
struct remove_optional<std::optional<T>> {
  // 导出该层直接保存的类型。
  using type = T;
};

// 提供无需访问实际可选值的类型别名。
template <typename T>
using remove_optional_t = typename remove_optional<T>::type;

// 声明从联合类型提取候选列表的接口，未特化的类型没有默认列表。
template <class T>
struct type_list;
// 把 variant 的所有候选按声明顺序展开，使下标与原联合类型一致。
template <class... Ts>
struct type_list<std::variant<Ts...>> {
  // 元组只用作类型索引，不要求同时保存所有候选值。
  using type = std::tuple<Ts...>;
};
// 供反序列化器把候选元组传给 callByIdx 做运行时分派。
template <class T>
using type_list_t = typename type_list<T>::type;

// 通过普通函数指针推导形参元组，返回类型不计入参数。
template <class Ret, class... Args>
inline std::tuple<Args...> getFunctionParametersList(Ret (*)(Args...));
// 非只读成员函数只收集显式形参，不把所属对象当作首参。
template <class T, class Ret, class... Args>
inline std::tuple<Args...> getFunctionParametersList(Ret (T::*)(Args...));
// 只读成员函数具有不同的指针类型，另设重载提取相同形式的参数表。
template <class T, class Ret, class... Args>
inline std::tuple<Args...> getFunctionParametersList(Ret (T::*)(Args...) const);
// 在不调用目标函数的情况下选择重载并取得形参类型。
template <auto func>
using function_parameters_t = decltype(getFunctionParametersList(func));
// 取首参并去掉引用等修饰，解码器用它构造传给 serdeFromReadable 等接口的中间值。
template <auto func>
using function_first_parameter_t = std::decay_t<std::tuple_element_t<0, function_parameters_t<func>>>;

// 反射遍历从可选回调包中借用首个回调，返回的左值引用不延长实参生命周期。
inline auto &getFirstParameter(auto &&first, auto &&...) { return first; }

// 从成员指针的类型中分离所属类 T，无需读取对象或构造成员。
template <class T, class M>
inline constexpr auto MemberPointerToClass(M T::*) -> T;
// 按字段 getter 推导声明类，供反射遍历判断相邻字段是否跨越继承边界。
template <auto Pointer>
using member_pointer_to_class_t = decltype(MemberPointerToClass(Pointer));

// 按成员结构识别可拆为两项的类型，二进制编解码也能接受符合约定的自定义类型。
template <class T>
concept GenericPair = requires {
  // 要求临时对象的 first 声明类型与别名精确相同，包括键可能带有的 const。
  requires(std::is_same_v<typename T::first_type, decltype(T().first)>);
  // 同样核对 second，缺失成员或类型不符都不能按二元组解码。
  requires(std::is_same_v<typename T::second_type, decltype(T().second)>);
};
// 给编解码器提供布尔条件，映射元素命中后可分开解码再构造键值对。
template <class T>
inline constexpr bool is_generic_pair_v = GenericPair<T>;

// 从可写对象 a 和只读对象 b 检查通用二进制容器路径依赖的接口。
template <class T>
concept Container = requires(T a, const T b) {
  // 要求容器支持默认构造、复制和相等比较等常规值语义。
  requires std::regular<T>;
  // 要求两个容器对象可交换。
  requires std::swappable<T>;
  // 要求元素类型能无异常地析构。
  requires std::destructible<typename T::value_type>;
  // 普通迭代器应支持多趟前向遍历。
  requires std::forward_iterator<typename T::iterator>;
  // 只读迭代器也要能重复遍历同一区间。
  requires std::forward_iterator<typename T::const_iterator>;
  // 可写对象的起点必须返回声明的普通迭代器类型。
  { a.begin() } -> std::same_as<typename T::iterator>;
  // 终点须与起点同型，不接受独立的哨兵类型。
  { a.end() } -> std::same_as<typename T::iterator>;
  // 只读对象的起点必须选择只读迭代器重载。
  { b.begin() } -> std::same_as<typename T::const_iterator>;
  // 只读区间的终点也必须是相同的只读迭代器类型。
  { b.end() } -> std::same_as<typename T::const_iterator>;
  // 即使对象可写，也要能显式取得只读起点。
  { a.cbegin() } -> std::same_as<typename T::const_iterator>;
  // 显式只读终点与 cbegin 的类型必须相同。
  { a.cend() } -> std::same_as<typename T::const_iterator>;
  // 编码数组长度时使用当前元素个数，要求其类型与 size_type 一致。
  { a.size() } -> std::same_as<typename T::size_type>;
  // 最大可容纳元素数也须使用容器声明的计数类型。
  { a.max_size() } -> std::same_as<typename T::size_type>;
  // 判空结果只需能转换为布尔值，不要求精确返回 bool。
  { a.empty() } -> std::convertible_to<bool>;
};

// 把编译期常量封装成类型，便于在需要类型实参的位置携带数值。
template <auto Value>
struct value_identity {
  // 保留模板实参推导出的类型，调用方无需重复指定。
  using type = decltype(Value);
  // 通过静态成员取回常量，无需构造包装对象。
  constexpr static auto value = Value;
};

// 为 EventLoop 等对象提供共享所有权工厂，并继承从自身获取共享引用的能力。
template <class T>
struct enable_shared_from_this : public std::enable_shared_from_this<T> {
  // 通过局部派生类调用 T 的可访问构造函数，支持 EventLoop 的受保护构造函数。
  template <class... Args>
  static std::shared_ptr<T> create(Args &&...args) {
    // 派生类公开转发构造入口，使 make_shared 能在外部实例化它。
    struct Impl : public T {
      // 接收工厂推导出的参数类型，引用折叠保留原有的左值绑定。
      Impl(Args &&...args)
          // 把构造参数按原值类别传给基类，不在包装层保存参数引用。
          : T(std::forward<Args>(args)...) {}
    };
    // 编译期核对局部派生类没有增大对象尺寸。
    static_assert(sizeof(Impl) == sizeof(T));
    // 由 make_shared 建立控制块，再向调用方返回共享同一所有权的基类指针。
    return std::make_shared<Impl>(std::forward<Args>(args)...);
  }
};

// 将运行时下标分派到元组中的具体类型，回调接收值初始化的候选对象或空指针标记。
template <class T>
constexpr auto callByIdx(auto &&f, size_t idx) {
  // 这里只展开下标 0 到 63，各分支都在编译期排除超出元组长度的元素访问。
  switch (idx) {
    // 下标从零开始，合法分支直接返回回调结果，解码时该结果决定本次读取是否成功。
    case 0:
      // 空元组会丢弃本次调用并继续向下贯穿，后面更大的下标也都无效。
      if constexpr (0 < std::tuple_size_v<T>) return f(std::tuple_element_t<0, T>{});
    // 后续各项沿用同一规则，只有对应类型存在时才实例化构造和回调。
    case 1:
      if constexpr (1 < std::tuple_size_v<T>) return f(std::tuple_element_t<1, T>{});
    case 2:
      if constexpr (2 < std::tuple_size_v<T>) return f(std::tuple_element_t<2, T>{});
    case 3:
      if constexpr (3 < std::tuple_size_v<T>) return f(std::tuple_element_t<3, T>{});
    case 4:
      if constexpr (4 < std::tuple_size_v<T>) return f(std::tuple_element_t<4, T>{});
    case 5:
      if constexpr (5 < std::tuple_size_v<T>) return f(std::tuple_element_t<5, T>{});
    case 6:
      if constexpr (6 < std::tuple_size_v<T>) return f(std::tuple_element_t<6, T>{});
    case 7:
      if constexpr (7 < std::tuple_size_v<T>) return f(std::tuple_element_t<7, T>{});
    case 8:
      if constexpr (8 < std::tuple_size_v<T>) return f(std::tuple_element_t<8, T>{});
    case 9:
      if constexpr (9 < std::tuple_size_v<T>) return f(std::tuple_element_t<9, T>{});
    case 10:
      if constexpr (10 < std::tuple_size_v<T>) return f(std::tuple_element_t<10, T>{});
    case 11:
      if constexpr (11 < std::tuple_size_v<T>) return f(std::tuple_element_t<11, T>{});
    case 12:
      if constexpr (12 < std::tuple_size_v<T>) return f(std::tuple_element_t<12, T>{});
    case 13:
      if constexpr (13 < std::tuple_size_v<T>) return f(std::tuple_element_t<13, T>{});
    case 14:
      if constexpr (14 < std::tuple_size_v<T>) return f(std::tuple_element_t<14, T>{});
    case 15:
      if constexpr (15 < std::tuple_size_v<T>) return f(std::tuple_element_t<15, T>{});
    case 16:
      if constexpr (16 < std::tuple_size_v<T>) return f(std::tuple_element_t<16, T>{});
    case 17:
      if constexpr (17 < std::tuple_size_v<T>) return f(std::tuple_element_t<17, T>{});
    case 18:
      if constexpr (18 < std::tuple_size_v<T>) return f(std::tuple_element_t<18, T>{});
    case 19:
      if constexpr (19 < std::tuple_size_v<T>) return f(std::tuple_element_t<19, T>{});
    case 20:
      if constexpr (20 < std::tuple_size_v<T>) return f(std::tuple_element_t<20, T>{});
    case 21:
      if constexpr (21 < std::tuple_size_v<T>) return f(std::tuple_element_t<21, T>{});
    case 22:
      if constexpr (22 < std::tuple_size_v<T>) return f(std::tuple_element_t<22, T>{});
    case 23:
      if constexpr (23 < std::tuple_size_v<T>) return f(std::tuple_element_t<23, T>{});
    case 24:
      if constexpr (24 < std::tuple_size_v<T>) return f(std::tuple_element_t<24, T>{});
    case 25:
      if constexpr (25 < std::tuple_size_v<T>) return f(std::tuple_element_t<25, T>{});
    case 26:
      if constexpr (26 < std::tuple_size_v<T>) return f(std::tuple_element_t<26, T>{});
    case 27:
      if constexpr (27 < std::tuple_size_v<T>) return f(std::tuple_element_t<27, T>{});
    case 28:
      if constexpr (28 < std::tuple_size_v<T>) return f(std::tuple_element_t<28, T>{});
    case 29:
      if constexpr (29 < std::tuple_size_v<T>) return f(std::tuple_element_t<29, T>{});
    case 30:
      if constexpr (30 < std::tuple_size_v<T>) return f(std::tuple_element_t<30, T>{});
    case 31:
      if constexpr (31 < std::tuple_size_v<T>) return f(std::tuple_element_t<31, T>{});
    case 32:
      if constexpr (32 < std::tuple_size_v<T>) return f(std::tuple_element_t<32, T>{});
    case 33:
      if constexpr (33 < std::tuple_size_v<T>) return f(std::tuple_element_t<33, T>{});
    case 34:
      if constexpr (34 < std::tuple_size_v<T>) return f(std::tuple_element_t<34, T>{});
    case 35:
      if constexpr (35 < std::tuple_size_v<T>) return f(std::tuple_element_t<35, T>{});
    case 36:
      if constexpr (36 < std::tuple_size_v<T>) return f(std::tuple_element_t<36, T>{});
    case 37:
      if constexpr (37 < std::tuple_size_v<T>) return f(std::tuple_element_t<37, T>{});
    case 38:
      if constexpr (38 < std::tuple_size_v<T>) return f(std::tuple_element_t<38, T>{});
    case 39:
      if constexpr (39 < std::tuple_size_v<T>) return f(std::tuple_element_t<39, T>{});
    case 40:
      if constexpr (40 < std::tuple_size_v<T>) return f(std::tuple_element_t<40, T>{});
    case 41:
      if constexpr (41 < std::tuple_size_v<T>) return f(std::tuple_element_t<41, T>{});
    case 42:
      if constexpr (42 < std::tuple_size_v<T>) return f(std::tuple_element_t<42, T>{});
    case 43:
      if constexpr (43 < std::tuple_size_v<T>) return f(std::tuple_element_t<43, T>{});
    case 44:
      if constexpr (44 < std::tuple_size_v<T>) return f(std::tuple_element_t<44, T>{});
    case 45:
      if constexpr (45 < std::tuple_size_v<T>) return f(std::tuple_element_t<45, T>{});
    case 46:
      if constexpr (46 < std::tuple_size_v<T>) return f(std::tuple_element_t<46, T>{});
    case 47:
      if constexpr (47 < std::tuple_size_v<T>) return f(std::tuple_element_t<47, T>{});
    case 48:
      if constexpr (48 < std::tuple_size_v<T>) return f(std::tuple_element_t<48, T>{});
    case 49:
      if constexpr (49 < std::tuple_size_v<T>) return f(std::tuple_element_t<49, T>{});
    case 50:
      if constexpr (50 < std::tuple_size_v<T>) return f(std::tuple_element_t<50, T>{});
    case 51:
      if constexpr (51 < std::tuple_size_v<T>) return f(std::tuple_element_t<51, T>{});
    case 52:
      if constexpr (52 < std::tuple_size_v<T>) return f(std::tuple_element_t<52, T>{});
    case 53:
      if constexpr (53 < std::tuple_size_v<T>) return f(std::tuple_element_t<53, T>{});
    case 54:
      if constexpr (54 < std::tuple_size_v<T>) return f(std::tuple_element_t<54, T>{});
    case 55:
      if constexpr (55 < std::tuple_size_v<T>) return f(std::tuple_element_t<55, T>{});
    case 56:
      if constexpr (56 < std::tuple_size_v<T>) return f(std::tuple_element_t<56, T>{});
    case 57:
      if constexpr (57 < std::tuple_size_v<T>) return f(std::tuple_element_t<57, T>{});
    case 58:
      if constexpr (58 < std::tuple_size_v<T>) return f(std::tuple_element_t<58, T>{});
    case 59:
      if constexpr (59 < std::tuple_size_v<T>) return f(std::tuple_element_t<59, T>{});
    case 60:
      if constexpr (60 < std::tuple_size_v<T>) return f(std::tuple_element_t<60, T>{});
    case 61:
      if constexpr (61 < std::tuple_size_v<T>) return f(std::tuple_element_t<61, T>{});
    case 62:
      if constexpr (62 < std::tuple_size_v<T>) return f(std::tuple_element_t<62, T>{});
    // 最后一个可分派位置是第 64 个候选，更长元组中的后续类型不会在此展开。
    case 63:
      if constexpr (63 < std::tuple_size_v<T>) return f(std::tuple_element_t<63, T>{});
    // 超出展开范围或从无效下标贯穿至此时，交给调用方处理未知类型。
    default:
      // Serde 允许回退时只保存类型名，不跳过二进制正文，否则返回 kSerdeVariantIndexExceeded。
      return f(nullptr);
  }
}

}  // namespace hf3fs
