#pragma once

#include <cstddef>

namespace hf3fs::meta::server {

// 转发、跨链查长和尾块探测各自最多配置这么多份许可，三者不共用额度。
// 热更新缩容先收回空闲许可，余下的等在途请求归还，不中断已获准的请求。
inline constexpr size_t kMaxMetaConcurrency = 8192;

}  // namespace hf3fs::meta::server
