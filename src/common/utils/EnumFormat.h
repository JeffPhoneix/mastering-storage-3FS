#pragma once

#include "common/utils/MagicEnum.hpp"
#include "fmt/core.h"

namespace hf3fs {

// 只让枚举匹配下面的通用格式化器，整数仍按数值格式化。
template <typename T>
concept is_enum = std::is_enum_v<T>;

}

FMT_BEGIN_NAMESPACE

// 继承字符串视图的格式解析接口，但下方用独立的 "{}" 输出名称，不沿用外层指定的宽度或对齐方式。
template <hf3fs::is_enum T>
struct formatter<T> : formatter<std::string_view> {
  // 将枚举值写入调用方的输出上下文，返回写完名称后的位置。
  template <typename FormatContext>
  auto format(const T &t, FormatContext &ctx) const {
    // 去掉引用和顶层限定符，按枚举本身查询标志位配置。
    using E = std::decay_t<T>;
    // 查不到名称时写入空串，不回退到底层整数。
    return fmt::format_to(ctx.out(),
                          "{}",
                          // 普通枚举查单个名称，标志枚举用竖线拼接各位，零掩码或含未知位时得到空串。
                          magic_enum::enum_name<E, magic_enum::as_flags<magic_enum::detail::is_flags_v<E>>>(t));
  }
};

FMT_END_NAMESPACE
