#pragma once
#include "common/utils/ConfigBase.h"

namespace hf3fs::memory {

// 应用把这组热更新项挂在 common.memory 下，由两阶段启动流程注册 jemalloc 配置回调。
struct MemoryAllocatorConfig : public ConfigBase<MemoryAllocatorConfig> {
  // 回调把主机名直接拼到此前缀后，已有采样需要导出时用它设置 prof.prefix。
  CONFIG_HOT_UPDATED_ITEM(prof_prefix, "");
  // 默认关闭采样，回调检测到 malloc_stats_print 符号后才把目标开关交给 je_profiling。
  CONFIG_HOT_UPDATED_ITEM(prof_active, bool{});
};

}  // namespace hf3fs::memory
