#pragma once

#include <functional>
#include <type_traits>

namespace hf3fs {
// 约束谓词能接受只读对象，且调用结果类型恰为 bool。
template <typename P, typename T>
concept UnaryPredicate = std::is_same_v<bool, std::invoke_result_t<P, const T &>>;

// Selector is an alias of `std::function<bool(const T &)>`.
// Declare it as a new class so we can override its logical operators.
// 保留具体谓词类型，使节点类型、状态等不同条件可以组合成新的筛选器。
template <typename T, UnaryPredicate<T> F>
class Selector {
 public:
  // 接收谓词并将捕获的筛选条件转入成员，构造时不遍历节点。
  Selector(F &&f)
      : predicate_(std::move(f)) {}

  // 路由遍历时对当前对象求值，返回真表示该项通过。
  bool operator()(const T &t) const { return predicate_(t); }

 private:
  // 保存调用对象本身，若闭包借用了外部数据，其有效期仍由调用方保证。
  F predicate_;
};

// 合并两个针对同一类型的条件，例如同时要求节点属于元数据服务且处于活跃状态。
template <typename T, typename U0, typename U1>
inline auto operator&&(Selector<T, U0> &&s0, Selector<T, U1> &&s1) {
  // 移入两侧筛选器，实际检查对象时左侧失败就跳过右侧。
  auto predicate = [s0 = std::move(s0), s1 = std::move(s1)](const T &t) { return s0(t) && s1(t); };
  // 把合取闭包封装回筛选器，允许继续叠加条件。
  return Selector<T, decltype(predicate)>(std::move(predicate));
}

// 构造满足任一条件即可通过的筛选器。
template <typename T, typename U0, typename U1>
inline auto operator||(Selector<T, U0> &&s0, Selector<T, U1> &&s1) {
  // 保存两侧条件，左侧已接受当前对象时无需再执行右侧。
  auto predicate = [s0 = std::move(s0), s1 = std::move(s1)](const T &t) { return s0(t) || s1(t); };
  // 以新闭包的类型返回可继续组合的并集条件。
  return Selector<T, decltype(predicate)>(std::move(predicate));
}

// 取原筛选条件的补集，仍然对同一类对象求值。
template <typename T, typename U>
inline auto operator!(Selector<T, U> &&s) {
  // 将原筛选器移入闭包，每次判断只调用一次并反转结果。
  auto predicate = [s = std::move(s)](const T &t) { return !s(t); };
  // 封装反向条件，供后续遍历逐项调用。
  return Selector<T, decltype(predicate)>(std::move(predicate));
}

// 提供不限制候选范围的恒真条件。
template <typename T>
inline auto allAccept() {
  // 忽略对象内容，任何候选都通过。
  static constexpr auto s = [](const T &) { return true; };
  // 使用同一无状态谓词构造返回的筛选器。
  return Selector<T, decltype(s)>(s);
}

// 提供初始候选集为空的恒假条件。
template <typename T>
inline auto allReject() {
  // 即使对象字段齐全也一律拒绝。
  static constexpr auto s = [](const T &) { return false; };
  // 将拒绝条件包装为可与其他条件做逻辑运算的类型。
  return Selector<T, decltype(s)>(s);
}

// 由调用方指定候选类型，编译器从传入的可调用对象推导谓词类型。
template <typename T, UnaryPredicate<T> F>
inline auto makeSelector(F &&f) {
  // 节点筛选辅助函数在此移交闭包，稍后由路由查询执行。
  return Selector<T, F>(std::move(f));
}
}  // namespace hf3fs
