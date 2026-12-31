/*
 * Copyright 2016-2023 ClickHouse, Inc.
 *
 * Adapted from ClickHouse
 * https://github.com/ClickHouse/ClickHouse/blob/766a3a0e111fa075879d7a8e15e749b42f7c748a/base/base/strong_typedef.h
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * Modified by DeepSeek for 3FS.
 */

#pragma once

#include <fmt/core.h>
#include <fmt/format.h>
#include <folly/dynamic.h>
#include <functional>
#include <optional>
#include <type_traits>
#include <utility>

#include "common/utils/Result.h"

namespace hf3fs {
// 用 Tag 区分底层类型相同的业务值，例如同为 uint32_t 的 ChainId 和 ChainVersion。
template <typename T, typename Tag>
struct StrongTypedef {
 private:
  // Self 固定当前底层类型和标签，供构造、赋值和比较复用。
  using Self = StrongTypedef;
  // 实例只保存底层值，标签通过模板参数参与类型区分。
  T t;

 public:
  // 向哈希、格式化和 RPC 字段检查公开底层类型。
  using UnderlyingType = T;
  // 名称由标签提供，日志可据此区分数值相同的不同标识。
  static constexpr auto kTypeName = Tag::kTypeName;
  // 通用二进制编解码按 sizeof(Self) 读写对象表示，不传标签，接收方须按约定的字段类型还原。
  using is_serde_copyable = void;

  // 显式包装已有的底层值，调用者需写明目标业务类型。
  template <class Enable = typename std::is_copy_constructible<T>::type>
  constexpr explicit StrongTypedef(const T &t_)
      // 从只读引用复制，原值继续归调用方所有。
      : t(t_) {}
  // 显式接收底层右值，允许把其资源转给包装对象。
  template <class Enable = typename std::is_move_constructible<T>::type>
  constexpr explicit StrongTypedef(T &&t_)
      // 将具名右值引用重新转为右值来初始化成员。
      : t(std::move(t_)) {}

  // 默认构造将整数标识初始化为零，不分配新的业务编号。
  template <class Enable = typename std::is_default_constructible<T>::type>
  constexpr StrongTypedef()
      // 零值是否代表有效标识由具体业务判断。
      : t() {}

  // 工厂要求推导出的 U 与 T 完全相同，不先做整数宽度转换。
  template <typename U>
    // 转发引用传入普通左值会推导出引用类型，因而不满足这个约束。
    requires(std::same_as<T, U>)
  static Self from(U &&u) {
    // 按传入的值类别调用显式构造函数，返回带当前标签的值。
    return Self(std::forward<U>(u));
  }

  // 同标签复制构造沿用底层成员的复制语义。
  constexpr StrongTypedef(const Self &) = default;
  // 同标签移动构造能否保证不抛异常取决于 T 的移动构造。
  constexpr StrongTypedef(Self &&) noexcept(std::is_nothrow_move_constructible_v<T>) = default;

  // 同类型赋值仅替换底层成员，不改变标签。
  Self &operator=(const Self &) = default;
  // 移动赋值的异常规格跟随 T 的移动赋值操作。
  Self &operator=(Self &&) noexcept(std::is_nothrow_move_assignable_v<T>) = default;

  // 只读对象可隐式借出底层引用，接口若只接收 uint32_t，就无法区分 ChainId 和 ChainVersion。
  constexpr operator const T &() const { return t; }
  // 非只读对象可直接借出可写引用，修改会落到原成员上。
  constexpr operator T &() { return t; }
  // 构造动态值时只交出底层内容，不附加类型名。
  operator folly::dynamic() const { return t; }

  // 同标签值的默认比较按唯一数据成员决定相等性和顺序。
  auto operator<=>(const Self &) const = default;

  // Non-default `operator<=>` could not be used for generating `operator==` implicitly.
  //
  // Why we do not instantiate `operator==` and `operator<=>` between two arithmetic types:
  // 1. for a < 5 where a is a `StrongTypedef<size_t>`, the `t <=> u` is a comparison of different signed integers.
  // 2. without `operator<=>` the comparison above will invoke `operator const T &` and the raw `operator==` (not a
  // function).
  // 3. then the compiler could infer `5` as an unsigned int and avoid `-Wsign-compare`.
  // 仅为两端都非算术类型的比较补充异类相等运算，算术比较可走底层转换。
  template <typename U>
    requires(!std::is_arithmetic_v<T> && !std::is_arithmetic_v<U>)
  bool operator==(const U &u) const {
    // 把相等判断交给底层对象和右操作数的运算符。
    return t == u;
  }
  // 异类三向比较与相等运算采用相同限制，避开混合符号整数的三向比较。
  template <typename U>
    requires(!std::is_arithmetic_v<T> && !std::is_arithmetic_v<U>)
  auto operator<=>(const U &u) const {
    // 直接保留底层比较返回的顺序类别。
    return t <=> u;
  }

  // 前置递增只为整型底层值提供，返回更新后对象的引用。
  Self &operator++() noexcept
    requires(std::is_integral_v<T>)
  {
    // 直接递增底层值，没有额外的业务上限检查。
    ++t;
    // 保留原对象身份，便于调用方继续操作新值。
    return *this;
  }

  // 后置递增按值返回更新前的标识，原对象同时前进一步。
  Self operator++(int) noexcept
    requires(std::is_integral_v<T>)
  {
    // 用底层后置运算产生的旧值构造同标签副本。
    return Self(t++);
  }

  // 前置递减限定整型底层值，结果仍指向原包装对象。
  Self &operator--() noexcept
    requires(std::is_integral_v<T>)
  {
    // 底层直接减一，无符号值从零递减会回绕。
    --t;
    // 调用方通过引用看到递减后的成员。
    return *this;
  }

  // 后置递减需要保留修改前的整型值供调用者使用。
  Self operator--(int) noexcept
    requires(std::is_integral_v<T>)
  {
    // 把旧值重新包装，当前对象留下递减后的值。
    return Self(t--);
  }

  // 显式取得可写成员引用，引用的有效期受包装对象限制。
  constexpr T &toUnderType() { return t; }
  // 只读访问供哈希和格式化使用，不额外复制底层对象。
  constexpr const T &toUnderType() const { return t; }

  // 可读格式按值导出 T，序列化内容不含日志使用的类型名前缀。
  constexpr T serdeToReadable() const { return t; }

  // 可读输入先由反序列化器解析成 T，此处直接包装为成功结果，不校验业务范围。
  static Result<Self> serdeFromReadable(T t) { return Self(std::move(t)); }
};

// 按接口识别强类型，允许满足约定的其他实现复用哈希和格式化器。
template <typename T>
concept StrongTyped = requires(const T &t) {
  // 要求能命名底层类型，以便选择对应的标准库组件。
  typename T::UnderlyingType;
  // 只读实例也必须能通过具名接口取值。
  t.toUnderType();
  // 要求类型本身提供可访问的名称成员。
  T::kTypeName;
};

// 不满足接口的类型默认得到假值，供基于类型特征的代码查询。
template <typename T>
struct IsStrongTyped : std::false_type {};

// 概念匹配后选择真值特化，与 StrongTyped 的判定保持一致。
template <StrongTyped T>
struct IsStrongTyped<T> : std::true_type {};
}  // namespace hf3fs

// 为满足强类型接口的键提供标准哈希，便于按业务标识建立散列表。
template <hf3fs::StrongTyped T>
struct std::hash<T> {
  // 只散列底层值，标签不参与散列计算。
  size_t operator()(const T &x) const { return std::hash<typename T::UnderlyingType>()(x.toUnderType()); }
};

FMT_BEGIN_NAMESPACE

// 复用底层格式化器解析格式说明，输出时再加上业务类型名。
template <hf3fs::StrongTyped T>
struct formatter<T> : formatter<typename T::UnderlyingType> {
  // 按类型名和括号内的底层值输出完整标识。
  template <typename FormatContext>
  auto format(const T &strongTyped, FormatContext &ctx) const {
    // 先写名称和左括号，让相同数字的不同标识在日志中可辨。
    fmt::format_to(ctx.out(), "{}(", T::kTypeName);
    // 沿用已解析的底层格式说明输出实际值。
    formatter<typename T::UnderlyingType>::format(strongTyped.toUnderType(), ctx);
    // 补齐右括号并把结束位置交还给 fmt。
    return fmt::format_to(ctx.out(), ")");
  }
};

// 可选强类型即使缺值也输出类型名，便于辨认缺失的是哪个标识。
template <hf3fs::StrongTyped T>
struct formatter<std::optional<T>> : formatter<typename T::UnderlyingType> {
  // 依据可选项是否存在选择带值或空标记的输出。
  template <typename FormatContext>
  auto format(const std::optional<T> &strongTyped, FormatContext &ctx) const {
    // 有值才访问包装对象，底层数值为零也算存在。
    if (strongTyped.has_value()) {
      // 沿用普通强类型的名称前缀。
      fmt::format_to(ctx.out(), "{}(", T::kTypeName);
      // 解引用后交给底层格式化器，避免再次嵌套类型名。
      formatter<typename T::UnderlyingType>::format(strongTyped->toUnderType(), ctx);
      // 关闭有值分支的括号并返回写入位置。
      return fmt::format_to(ctx.out(), ")");
    } else {
      // 空项保留类型名并写入缺失标记，不用默认值代替。
      return fmt::format_to(ctx.out(), "{}(std::nullopt)", T::kTypeName);
    }
  }
};

FMT_END_NAMESPACE

// 宏为 D 生成独立的标签类型和同名字符串，再把 D 定义为带此标签的 T。
#define STRONG_TYPEDEF(T, D)                     \
  struct D##Tag {                                \
    static constexpr const char *kTypeName = #D; \
  };                                             \
  using D = hf3fs::StrongTypedef<T, D##Tag>

// 以 char 实例化宏，供紧随其后的编译期接口检查使用。
STRONG_TYPEDEF(char, TypedChar);
// 若宏生成的类型不再满足强类型约定，此处会在编译期报错。
static_assert(hf3fs::IsStrongTyped<TypedChar>::value);
