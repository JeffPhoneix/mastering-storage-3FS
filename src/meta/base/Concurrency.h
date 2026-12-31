#pragma once

#include <cstddef>

namespace hf3fs::meta::server {

// 转发、全量查长和尾块探测各有独立信号量，热更新只能在各自的容量上限内调整可用许可数。
inline constexpr size_t kMaxMetaConcurrency = 8192;

}  // namespace hf3fs::meta::server
