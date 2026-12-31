#pragma once

#include <boost/filesystem.hpp>
#include <filesystem>
#include <fmt/format.h>

namespace hf3fs {

// 目标目录和配置文件共用 Boost 路径，拼接子路径时沿用其分隔符规则。
using Path = boost::filesystem::path;

}  // namespace hf3fs

// CheckWorker 按目标完整路径汇总空间状态，TargetMap 用相同的路径键查回每个目标的限制。
template <>
struct std::hash<hf3fs::Path> {
  // 按路径字符串计算散列，调用方若要合并不同写法需先统一路径。
  size_t operator()(const hf3fs::Path &path) const;
};

FMT_BEGIN_NAMESPACE

// 让日志和错误消息能按字符串格式输出 Boost 路径。
template <>
struct formatter<hf3fs::Path> : formatter<std::string_view> {
  // 把路径的本地字符串交给当前格式化上下文。
  template <typename FormatContext>
  auto format(const hf3fs::Path &path, FormatContext &ctx) const {
    // 复用字符串视图的宽度和对齐设置，直接写入 ctx。
    return formatter<std::string_view>::format(path.string(), ctx);
  }
};

FMT_END_NAMESPACE
