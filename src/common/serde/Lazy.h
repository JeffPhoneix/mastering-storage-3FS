#pragma once

#include "Serde.h"
#include "common/utils/Result.h"

namespace hf3fs::serde {

// 将读取外层字节串和解析内部 T 分开，默认的 S 只借用输入缓冲区。
template <Serializable T, class S = std::string_view>
class Lazy {
 public:
  // 由使用者显式触发内部解码，成功后才能读取新值。
  Result<Void> deserialize() {
    // 只展开尚未解析的输入，重复调用保留对 inner 的修改。
    if (!deserialized_) {
      // 失败保留暂存串供重试，已写入 inner 的字段不会回滚。
      RETURN_AND_LOG_ON_ERROR(serde::deserialize(inner, s_));
      // 成功后清空暂存串，若 T 含借用视图仍需保证底层字节有效。
      s_ = {};
      // 最后标记已展开，后续调用可以跳过解析。
      deserialized_ = true;
    }
    // 已经展开或本次刚完成时都返回成功。
    return Void{};
  }

  // 只查询状态，不检查原始字节是否完整。
  bool deserialized() const { return deserialized_; }

  // 可写解引用直接暴露成员，读取待解析对象前须先检查 deserialize 的结果。
  T &operator*() { return inner; }
  // 常量访问也不会隐式触发可能失败的解码。
  const T &operator*() const { return inner; }
  // 通过指针修改的是当前 inner，后续解码可能覆盖这些字段。
  T *operator->() { return &inner; }
  // 返回随包装对象存活的只读成员地址。
  const T *operator->() const { return &inner; }

 private:
  // 允许输入特化直接安装待解析字节并切换状态。
  friend struct SerdeMethod<Lazy<T, S>>;
  // 仅 inner 注册到反射表，通用输出不会自动转发尚未展开的原始串。
  SERDE_STRUCT_FIELD(inner, T{});
  // 暂存去掉外层长度前缀后的内容，默认视图不延长接收缓冲区寿命。
  S s_{};
  // 新对象已有默认构造的 T，读入外层串才转入待解析状态。
  bool deserialized_ = true;
};

// 输入特化接管第一阶段，使反射解码暂时跳过 inner。
template <Serializable T, class S>
struct SerdeMethod<Lazy<T, S>> {
  // 从父输入读取一个串，成功仅说明暂存步骤完成。
  static Result<Void> deserialize(auto &lazy, auto &&in) {
    // 先撤销已展开标记，外层读取失败时调用者也必须检查错误。
    lazy.deserialized_ = false;
    // 让 S 的解码器推进父游标，内部字段留到成员函数中解析。
    return serde::deserialize(lazy.s_, in);
  }
};

}  // namespace hf3fs::serde
