#pragma once

#include "Serde.h"
#include "common/utils/Result.h"

namespace hf3fs::serde {

// 将读取外层字节串和解析内部 T 分开，默认的 S 只借用输入缓冲区。
template <Serializable T, class S = std::string_view>
class Lazy {
 public:
  // 外层读取成功后再显式解码，解引用运算符本身只访问 inner。
  Result<Void> deserialize() {
    // 只展开尚未解析的输入，重复调用保留对 inner 的修改。
    if (!deserialized_) {
      // 默认视图按值传给解码器，失败后再调用会从头读同一段字节，inner 中已写字段仍保留。
      RETURN_AND_LOG_ON_ERROR(serde::deserialize(inner, s_));
      // 若 inner 借用了串内字符，默认视图要求原缓冲继续存活，拥有字符的 S 在此清空则可能使借用失效。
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
  // 二进制输出把 inner 编进单字段表，表长正好供输入端按串读取，未展开时输出的仍是 inner 的旧值。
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
    // 读串前就清除标记，失败时 s_ 可能仍是旧串，不能仅凭 false 就尝试展开。
    lazy.deserialized_ = false;
    // 让 S 的解码器推进父游标，内部字段留到成员函数中解析。
    return serde::deserialize(lazy.s_, in);
  }
};

}  // namespace hf3fs::serde
