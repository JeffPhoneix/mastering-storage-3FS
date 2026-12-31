#pragma once
#include "common/utils/ConfigBase.h"

namespace hf3fs::memory {

// 两阶段应用为 common.memory 注册回调，直接调用 je_profiling，不经过动态插件的 profiling 接口。
struct MemoryAllocatorConfig : public ConfigBase<MemoryAllocatorConfig> {
  // 回调在前缀后拼接主机名，若本地记录为正在采样，即使开关不变也会先尝试设置前缀并导出。
  CONFIG_HOT_UPDATED_ITEM(prof_prefix, "");
  // 目标开关默认为关，缺少 malloc_stats_print 时跳过更新，导出失败也不会继续切换开关。
  CONFIG_HOT_UPDATED_ITEM(prof_active, bool{});
};

}  // namespace hf3fs::memory
