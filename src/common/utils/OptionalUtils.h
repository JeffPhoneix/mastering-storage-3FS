#pragma once

#include <fmt/format.h>
#include <optional>

namespace hf3fs {
// 把可空指针转成按值保存的可选项，调用方仍负责原对象的生命周期。
template <typename T>
inline std::optional<std::decay_t<T>> makeOptional(const T *ptr) {
  // 非空时复制所指值，若 T 本身是视图，副本仍借用原来的数据。
  if (ptr) return std::make_optional<T>(*ptr);
  // 空指针保留缺失语义，不构造默认的 T。
  return std::nullopt;
}

// 输入有值才执行转换，返回 false 或零时目标仍有值。
template <typename T>
auto optionalMap(const std::optional<T> &src, auto &&tranformer) {
  // 在不执行转换的情况下推导结果类型，去掉引用以便 optional 按值持有。
  using DstType = std::decay_t<decltype(tranformer(src.value()))>;
  // 先检查是否有值，空输入不会调用 value 或转换函数。
  if (src.has_value()) {
    // 将只读源值交给转换函数一次，再把返回值装入目标可选项。
    return std::optional<DstType>(tranformer(src.value()));
  }
  // 返回同一目标类型的空项，不要求目标值能默认构造。
  return std::optional<DstType>();
}

// 为可选字段提供显式的日志包装，例如打印管理服务读取的磁盘下标。
template <typename T>
struct OptionalFmt {
  // 构造时仅绑定引用，避免为了输出复制字段内容。
  explicit OptionalFmt(const std::optional<T> &val)
      : val_(val) {}

  // 在被引用的可选项仍有效时生成独立字符串，返回后无需继续保留原值。
  std::string toString() const { return fmt::format("{}", *this); }

  // 引用指向外部 optional，格式化完成前原对象必须有效。
  const std::optional<T> &val_;
};
}  // namespace hf3fs

FMT_BEGIN_NAMESPACE

// 包装类型沿用 T 的格式解析接口，在输出阶段区分有值和缺失。
template <typename T>
struct formatter<hf3fs::OptionalFmt<T>> : formatter<T> {
  // 向当前格式上下文写入值或空标记，并返回输出迭代器。
  template <typename FormatContext>
  auto format(const hf3fs::OptionalFmt<T> &op, FormatContext &ctx) const {
    // 仅在可选项有值时解引用，零和 false 同样进入这个分支。
    if (op.val_.has_value()) {
      // 按默认格式输出内部值，继续使用 T 自己的格式化器。
      return fmt::format_to(ctx.out(), "{}", *op.val_);
    } else {
      // 显式打印缺失标记，避免与空字符串混淆。
      return fmt::format_to(ctx.out(), "std::nullopt");
    }
  }
};

FMT_END_NAMESPACE
