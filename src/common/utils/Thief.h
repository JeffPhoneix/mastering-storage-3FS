#pragma once

#include <type_traits>

namespace hf3fs::thief {
namespace detail {

// 为每个字段标签构造独立参数类型，让编译器按实参关联查找对应的友元。
template <typename Tag>
struct Bridge {
// 仅在非 Clang 的 GCC 分支局部屏蔽非模板友元声明警告。
#if defined(__GNUC__) && !defined(__clang__)
// Silence unnecessary warning
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wnon-template-friend"
#endif
  // 先声明以当前标签为参数的重载，返回类型由注册字段所属类时的定义推导。
  friend consteval auto ADL(Bridge<Tag>);
// 在该声明之后恢复原有诊断设置，避免影响后续模板。
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic pop
#endif
};

// 将字段专属标签与包含该字段的类型配对，同一标签应始终对应同一类型。
template <typename Tag, typename Store>
struct StealType {
  // 友元定义用类型标识包装所属类，无需构造该类的实例。
  friend consteval auto ADL(Bridge<Tag>) { return std::type_identity<Store>{}; }
};

}  // namespace detail

// Serde.h 的字段宏在成员函数尾置返回类型中用 *this 推导所属类，声明即可登记，无需调用该函数。
template <typename Tag, typename Store>
using steal = decltype(detail::StealType<Tag, Store>{});

// 在编译期找回所属类，类字段宏取带下划线的存储成员地址，结构体字段宏直接取公开成员地址。
template <typename Tag>
using retrieve = typename decltype(ADL(detail::Bridge<Tag>{}))::type;

}  // namespace hf3fs::thief
