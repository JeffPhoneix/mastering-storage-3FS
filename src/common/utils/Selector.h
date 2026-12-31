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

  // RoutingInfo::getNodeBy 只复制通过筛选的节点，服务地址是否可用由选服方另查。
  bool operator()(const T &t) const { return predicate_(t); }

 private:
  // 例如 selectNodeByTrafficZone 的闭包持有区域名视图，筛选结束前原字符串必须有效。
  F predicate_;
};

// 合并两个针对同一类型的条件，例如同时要求节点属于元数据服务且处于活跃状态。
template <typename T, typename U0, typename U1>
inline auto operator&&(Selector<T, U0> &&s0, Selector<T, U1> &&s1) {
  // 构造时两侧都移入闭包，逐个检查节点时才短路，例如非 META 节点可跳过活跃状态检查。
  auto predicate = [s0 = std::move(s0), s1 = std::move(s1)](const T &t) { return s0(t) && s1(t); };
  return Selector<T, decltype(predicate)>(std::move(predicate));
}

// 构造满足任一条件即可通过的筛选器。
template <typename T, typename U0, typename U1>
inline auto operator||(Selector<T, U0> &&s0, Selector<T, U1> &&s1) {
  // 保存两侧条件，左侧已接受当前对象时无需再执行右侧。
  auto predicate = [s0 = std::move(s0), s1 = std::move(s1)](const T &t) { return s0(t) || s1(t); };
  return Selector<T, decltype(predicate)>(std::move(predicate));
}

// 取原筛选条件的补集，仍然对同一类对象求值。
template <typename T, typename U>
inline auto operator!(Selector<T, U> &&s) {
  // 将原筛选器移入闭包，每次判断只调用一次并反转结果。
  auto predicate = [s = std::move(s)](const T &t) { return !s(t); };
  return Selector<T, decltype(predicate)>(std::move(predicate));
}

// 恒真谓词与其他条件做逻辑与时，结果只取决于其他条件。
template <typename T>
inline auto allAccept() {
  static constexpr auto s = [](const T &) { return true; };
  return Selector<T, decltype(s)>(s);
}

// 恒假谓词与其他条件做逻辑或时，结果只取决于其他条件。
template <typename T>
inline auto allReject() {
  static constexpr auto s = [](const T &) { return false; };
  return Selector<T, decltype(s)>(s);
}

// 由调用方指定候选类型，编译器从传入的可调用对象推导谓词类型。
template <typename T, UnaryPredicate<T> F>
inline auto makeSelector(F &&f) {
  // 节点筛选辅助函数在此移交闭包，稍后由路由查询执行。
  return Selector<T, F>(std::move(f));
}
}  // namespace hf3fs
