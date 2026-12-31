#pragma once

#include <algorithm>
#include <ranges>
#include <string>
#include <utility>

namespace hf3fs {

// 统一使用拥有存储的标准字符串，二进制键可按长度保留内嵌零字节。
using String = std::string;

}  // namespace hf3fs
