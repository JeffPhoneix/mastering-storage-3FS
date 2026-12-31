#pragma once

#include <type_traits>
#include <utility>
#include <variant>

#include "common/serde/Serde.h"
#include "common/utils/Nameof.hpp"

namespace hf3fs::serde {

// 由输出端特化这些事件来接收结构遍历结果，T 区分不同接收端。
template <class T>
class VisitOut {
 public:
  // 进入反射对象，随后按声明顺序接收字段。
  auto tableBegin();               // begin a table.
  // 结束当前对象，后续事件属于外层。
  void tableEnd();                 // end a table.
  // 开始接收不带字段名的序列元素。
  void arrayBegin();               // begin an array.
  // 即使序列为空也会收到结束事件。
  void arrayEnd();                 // end an array.
  // 开始枚举变体的所有候选类型。
  void variantBegin();             // begin a variant.
  // 最后一个候选展开后关闭变体。
  void variantEnd();               // end a variant.
  // 为紧随其后的子树提供字段名或候选类型名。
  void key(std::string_view key);  // prepare the key in a key-value pair.
  // 接收叶子值，若需跨调用保留临时对象的数据应自行复制。
  void value(auto &&value);        // prepare the value in a key-value pair or an array.
};

// 从下标 I 起逐个访问候选，所有候选都须能用空花括号构造，变体无活动值时全部使用临时对象。
template <size_t I = 0>
inline void visitVariant(auto &&t, auto &&func) {
  // 去掉引用和限定符以查询变体定义。
  using T = std::decay_t<decltype(t)>;
  // 按下标取类型，便于用同一类型名标识实际值和示例值。
  using S = std::variant_alternative_t<I, T>;
  // 只有活动下标可以安全地从 t 中取出对象。
  if (t.index() == I) {
    // 将实际成员交给回调，保留其中已经填入的字段。
    func(nameof::nameof_type<S>(), std::get<I>(t));
  } else {
    // 其余分支用默认构造的临时值展示结构，回调不能持有其引用。
    func(nameof::nameof_type<S>(), std::variant_alternative_t<I, T>{});
  }
  // 编译期截断递归，避免实例化越界的候选类型。
  if constexpr (I + 1 < std::variant_size_v<T>) {
    // 即使已访问活动值，也继续列出后续候选。
    visitVariant<I + 1>(t, func);
  }
}

// 同步遍历登记字段，不调用 SerdeMethod 的格式转换，也不根据输出端的返回值提前停止。
template <class O>
inline void visit(auto &&t, VisitOut<O> &out) {
  // 用去除引用后的类型选择遍历规则。
  using T = std::decay_t<decltype(t)>;
  // 有反射字段时将对象展开为带名字的表。
  if constexpr (SerdeType<T>) {
    // 在首个键之前建立对象层级。
    out.tableBegin();
    // 逐个取得字段描述，由成员指针定位 t 中的值。
    refl::Helper::iterate<T>([&](auto type) {
      // 先发送声明时登记的字段名。
      out.key(type.name);
      // 递归展开成员，嵌套对象会产生自己的起止事件。
      visit(t.*type.getter, out);
    });
    // 所有字段发送完毕后回到父层。
    out.tableEnd();
  // 字符串及可转为字符串视图的类型作为单个叶子。
  } else if constexpr (std::is_same_v<T, std::string> || std::is_convertible_v<T, std::string_view>) {
    // 视图借用 t 的字符数据，仅在数据有效时可用。
    out.value(std::string_view(t));
  // 变体遍历包含未激活分支，和只编码活动值的 serialize 用途不同。
  } else if constexpr (is_variant_v<T>) {
    // 为候选名称建立独立层级。
    out.variantBegin();
    // 对每种候选接收类型名及其实际值或默认值。
    visitVariant(t, [&](std::string_view name, auto &&t) {
      // 此键来自 nameof_type，未采用编解码标签 type_name_v 的自定义名称或短名规则。
      out.key(name);
      // 继续展开该候选内部可能存在的字段。
      visit(t, out);
    });
    // 所有候选处理完后才结束变体。
    out.variantEnd();
  // 向量和集合统一产生数组事件。
  } else if constexpr (is_vector_v<T> || is_set_v<T>) {
    // 先通知接收端准备收集元素。
    out.arrayBegin();
    // 按容器迭代顺序逐项取值，普通元素在此按值复制。
    for (auto item : t) {
      // 递归访问本轮局部副本，输出端若要在迭代后保留其中的字符串须复制字符。
      visit(item, out);
    }
    // 结束事件界定数组范围，无需另传长度。
    out.arrayEnd();
  } else {
    // 其余类型直接交给接收端解释，包括未单独展开的映射。
    out.value(t);
  }
}

}  // namespace hf3fs::serde
