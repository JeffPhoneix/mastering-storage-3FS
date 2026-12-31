#pragma once

#include <cstddef>
#include <tuple>
#include <type_traits>
#include <utility>

#include "common/utils/TypeTraits.h"

namespace hf3fs::refl {

// 让高阶 Rank 可转成任意较低阶，传入默认的 64 阶时优先匹配最近的可用重载。
template <size_t N = 64>
struct Rank : Rank<N - 1> {};
// 零阶终止继承，也是尚未登记字段时的匹配起点。
template <>
struct Rank<0> {};

// 声明在已有字段类型表末尾添加一项的操作，具体展开要求输入为元组。
template <class Tuple, class T>
struct Append;
// 拆出旧元组的类型包，保留先前各字段的登记次序。
template <class... Ts, class T>
struct Append<std::tuple<Ts...>, T> {
  // 新字段排在尾部，已有字段的下标保持不变。
  using type = std::tuple<Ts..., T>;
};
// 供登记宏直接把扩充后的元组写作 CollectField 的返回类型。
template <class Tuple, class T>
using Append_t = typename Append<Tuple, T>::type;

// REFL_ADD find this function by ADL.
// 首次登记时借助 Rank 所在命名空间找到零阶声明，在不求值的上下文取到空元组。
[[maybe_unused]] static std::tuple<> CollectField(::hf3fs::refl::Rank<0>);

// 从 Rank<64> 向下匹配当前可见的最高阶声明，超过 64 阶的重载不参与这次查询。
#define REFL_NOW decltype(CollectField(::hf3fs::refl::Rank<>{}))
// 追加 info 的类型并声明下一阶重载，阶数等于加入该项后的字段数。
#define REFL_ADD(info)                                                   \
  static ::hf3fs::refl::Append_t<REFL_NOW, decltype(info)> CollectField( \
      ::hf3fs::refl::Rank<std::tuple_size_v<REFL_NOW> + 1>)
// 序列化字段宏先把旧表保存为 t，再用同一份快照计算新表和下一阶。
#define REFL_ADD_SAFE(info, t) \
  static ::hf3fs::refl::Append_t<t, decltype(info)> CollectField(::hf3fs::refl::Rank<std::tuple_size_v<t> + 1>)

// 由字段宏授予友元访问权，统一查询类内登记的字段或服务方法并调用访问者。
struct Helper {
  // 类型未提供合格的 CollectField 时，回退到命名空间中的空表声明。
  template <class T>
  static decltype(CollectField(refl::Rank<>{})) getFieldInfo();
  // 只有类内查询合法且返回元组时才优先选用这个重载。
  template <class T>
    requires requires {
      // 约束返回类型本身，避免把同名但不返回元组的成员当成字段表。
      { T::CollectField(refl::Rank<>{}) } -> is_specialization<std::tuple>;
    }
  // 保留所选重载的完整返回类型，后续只通过 decltype 查询它。
  static decltype(T::CollectField(refl::Rank<>{})) getFieldInfo();

  // 把 T 的登记结果暴露为元组类型，供序列化器检查其中是否全为字段描述。
  template <class T>
  using FieldInfoList = decltype(getFieldInfo<T>());

  // 元组长度决定是否可遍历及最后一项的下标。
  template <typename T>
  static constexpr auto Size = std::tuple_size_v<FieldInfoList<T>>;

  // 按从零开始的登记位置取描述类型，实际成员值需通过描述中的 getter 访问。
  template <class T, size_t I>
  using FieldInfo = std::tuple_element_t<I, FieldInfoList<T>>;

  // 逐项执行 f，Backwards 决定方向，I 记录已处理项数，跨声明类时可先执行额外回调。
  template <typename T, bool Backwards = false, size_t I = 0>
  static constexpr auto iterate(auto &&f, auto &&...typeChanged)
    // 非空表且当前步仍在表内才允许实例化字段访问。
    requires(Size<T> > 0 && I < Size<T>)
  {
    // 二进制输出向缓冲区前端追加，逆序写入后，解码端就能按登记顺序读取。
    constexpr auto idx = Backwards ? Size<T> - 1 - I : I;
    // 构造只携带静态信息的描述对象，实际待编解码对象由回调捕获。
    auto t = FieldInfo<T, idx>{};
    // 首项没有前驱，未传切换回调时也无需检查成员归属。
    if constexpr (I > 0 && sizeof...(typeChanged) > 0) {
      // 逆序遍历时前一项下标更大，正序时前一项下标更小。
      constexpr auto pre = Backwards ? Size<T> - I : I - 1;
      // 按成员指针所属类识别继承边界，避免把同一类中值类型不同的字段拆成多张表。
      if constexpr (!std::is_same_v<member_pointer_to_class_t<FieldInfo<T, idx>::getter>,
                                    member_pointer_to_class_t<FieldInfo<T, pre>::getter>>) {
        // 只取可选参数包中的首个回调，供二进制编解码器切换字段表。
        auto &&first = getFirstParameter(typeChanged...);
        // 若切换结果能转成布尔值，就按其成功状态决定是否进入新表。
        if constexpr (requires { bool(first()); }) {
          // 在访问当前字段之前切表，保留解析新表时可能返回的错误。
          auto result = first();
          // 二进制解码允许旧表缺少尾字段，但下一张表的长度解析失败时必须在首字段前停下。
          if (UNLIKELY(!result)) {
            // 把切换回调的原结果逐层返回，保留错误码。
            return result;
          }
        } else {
          // 无状态返回的写出回调在此结束旧表并开始新表。
          first();
        }
      }
    }
    // 遍历要求 f 接受每一项，不能像 visit 那样跳过不匹配的描述。
    static_assert(requires { f(t); });
    // 还有后继时需要先处理本项结果，再决定是否递归。
    if constexpr (I + 1 < Size<T>) {
      // 只在回调结果能显式转为布尔值时生成提前终止检查。
      if constexpr (requires { bool(f(t)); }) {
        // 调用一次并保存结果，避免重复读写同一字段。
        auto result = f(t);
        // 解码错误或比较不相等都可用假值阻止继续遍历。
        if (UNLIKELY(!result)) {
          // 直接向上返回失败结果，先前回调已做的修改不会在此撤销。
          return result;
        }
      } else {
        // 无可检查状态时只执行字段回调，例如把成员写到输出缓冲区。
        f(t);
      }
      // 沿用同一组回调和捕获状态前进一项，最终结果沿递归链返回。
      return iterate<T, Backwards, I + 1>(f, typeChanged...);
    } else {
      // 末项直接决定返回值，也允许写出回调返回 void。
      return f(t);
    }
  }

  // 空类型表的单回调入口无需实例化任何字段访问。
  template <typename T>
  static auto iterate(auto &&)
    requires(Size<T> == 0)
  {
    // 没有字段时直接结束，不调用 f。
    return;
  }

  // 按选定方向寻找首个能调用 f 的描述，服务发送接口用它匹配方法名和请求类型。
  template <typename T, bool Backwards = false, size_t I = 0>
  static auto visit(auto &&f)
    // 非空表若没有匹配项，递归到表尾后便无法编译，运行时不会发出请求。
    requires(Size<T> > 0 && I < Size<T>)
  {
    // 把搜索步数换成正向或逆向的登记下标。
    constexpr auto idx = Backwards ? Size<T> - 1 - I : I;
    // 只构造候选描述，不在试探阶段发起请求。
    auto t = FieldInfo<T, idx>{};
    // 用不求值表达式检查候选是否满足访问者的调用约束。
    if constexpr (requires { f(t); }) {
      // 客户端用命中项的响应类型和方法号实例化 ctx.call，直接返回其任务，不按调用结果改试其他方法。
      return f(t);
    } else {
      // 当前候选不可调用时保留访问者的值类别，继续检查下一项。
      return visit<T, Backwards, I + 1>(std::forward<decltype(f)>(f));
    }
  }

  // 仅当原表为空时提供无操作重载，非空表找不到匹配项不会走这里。
  template <typename T>
  static auto visit(auto &&)
    requires(Size<T> == 0)
  {
    // 空表没有候选，直接返回 void。
    return;
  }

  // 将索引包展开为与各字段对应的实参，避免先创建运行时字段数组。
  template <typename T, typename F, typename Generator, std::size_t... I>
  static auto applyImpl(F &&f, Generator &&gen, std::index_sequence<I...>) {
    // 每个描述经 gen 转成一个实参，参数位置按登记顺序排列，求值先后不由此保证。
    return f(gen(FieldInfo<T, I>{})...);
  }

  // 用全部字段生成参数并一次调用 f，空表对应无参调用。
  template <typename T, typename F, typename Generator>
  static auto apply(F &&f, Generator &&gen) {
    // 按字段数生成从零开始的索引序列，转发调用者提供的函数和生成器。
    return applyImpl<T>(std::forward<F>(f), std::forward<Generator>(gen), std::make_index_sequence<Size<T>>{});
  }
};

}  // namespace hf3fs::refl
