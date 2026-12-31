#pragma once

#include <cstdint>

namespace hf3fs {
// 本地复查用 NORMAL 表示一致或跳过比较、DIRTY 表示有差异、FAILED 表示重建失败，管理端统计将零版本和落后版本分别归为 UNKNOWN 和 STALE。
enum class ConfigStatus : uint8_t { NORMAL = 0, DIRTY = 1, FAILED = 2, UNKNOWN = 3, STALE = 4 };
}
