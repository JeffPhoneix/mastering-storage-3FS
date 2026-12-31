#pragma once

#include "FDBConfig.h"

namespace hf3fs::kv {
// 服务可把后端选择和整套 FDB 参数放在同一个 kv_engine 配置段中。
struct HybridKvEngineConfig : public ConfigBase<HybridKvEngineConfig> {
  // 显式启用内存库时即使同时指定集群文件也不会连接 FDB。
  CONFIG_ITEM(use_memkv, false);
  // 兼容旧配置的入口以此处的集群文件是否非空判断是否采用本组 FDB 参数。
  CONFIG_OBJ(fdb, kv::fdb::FDBConfig);
};
}  // namespace hf3fs::kv
