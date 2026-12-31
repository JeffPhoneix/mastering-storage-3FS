#pragma once

#include "Serde.h"

namespace hf3fs::serde {
// 供 Inode、ChainInfo 等类型按反射字段定义相等性，未登记的成员不参与。
template <SerdeType T>
bool equals(const T &a, const T &b) {
  // 每轮回调比较同一个字段，返回假会使 iterate 提前结束。
  auto handler = [&](auto field) {
    // 从字段描述类型取得静态成员指针。
    using Field = std::remove_cvref_t<decltype(field)>;
    // 借用左侧成员，比较容器等大字段时无需复制。
    const auto &l = a.*(Field::getter);
    // 用相同的成员指针定位右侧对应值。
    const auto &r = b.*(Field::getter);
    // 嵌套结构仅在没有可用等号时才向下展开，保留类型自己的相等语义。
    if constexpr (SerdeType<std::decay_t<decltype(l)>> && !requires { l == r; }) {
      // 将内部首个不相等的结果传回外层遍历。
      return serde::equals(l, r);
    } else {
      // 普通字段和自带比较的结构直接使用各自的等号。
      return l == r;
    }
  };
  // 按反射顺序短路，走到末项时以末项结果结束比较。
  return refl::Helper::iterate<T>(std::move(handler));
}

// 按反射登记顺序比较字段，例如 ChainTargetSetting 只按 targetId 排序，默认返回弱序关系。
template <SerdeType T, typename Ordering = std::weak_ordering>
auto compare(const T &a, const T &b) {
  // 所有字段都比较为零时保留等价结果。
  auto cmp = Ordering::equivalent;
  // 回调用布尔值控制遍历，实际顺序另存于外层变量。
  auto handler = [&](auto field) {
    // 去除引用和限定符以访问当前字段的描述信息。
    using Field = std::remove_cvref_t<decltype(field)>;
    // 用成员自身的三路比较决定这一位的顺序。
    auto res = a.*(Field::getter) <=> b.*(Field::getter);
    // 当前位等价时才需要考察后续字段。
    if (res == 0) {
      // 让反射遍历推进到下一位。
      return true;
    } else {
      // 非零结果按是否小于零映射，若成员返回无序也会落入 greater。
      cmp = res < 0 ? Ordering::less : Ordering::greater;
      // 首个差异已决定整体顺序，阻止后续字段覆盖它。
      return false;
    }
  };
  // 依次执行比较回调，直到发现差异或用尽字段。
  refl::Helper::iterate<T>(std::move(handler));
  // 返回记录的顺序，遍历用的布尔值不对外暴露。
  return cmp;
}
}  // namespace hf3fs::serde
