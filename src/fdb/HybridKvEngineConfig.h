#pragma once

#include "FDBConfig.h"

namespace hf3fs::kv {
// 服务可把后端选择和整套 FDB 参数放在同一个 kv_engine 配置段中。
struct HybridKvEngineConfig : public ConfigBase<HybridKvEngineConfig> {
  // 显式启用内存库时即使同时指定集群文件也不会连接 FDB。
  CONFIG_ITEM(use_memkv, false);
  // 兼容入口在本段未启用内存库且 clusterFile 为空时整组回退，连内存开关也取顶层值。
  CONFIG_OBJ(fdb, kv::fdb::FDBConfig);
};
}  // namespace hf3fs::kv
