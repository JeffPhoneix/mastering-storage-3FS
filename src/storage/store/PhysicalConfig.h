#pragma once

#include "common/serde/Serde.h"
#include "common/utils/Path.h"

namespace hf3fs::storage {

// Physical configuration of the storage target. Store in `target.toml`.
// 启动扫描以目标子目录里的这个文件识别候选目标。
static inline constexpr auto kPhysicalConfigFileName = "target.toml";

// 每个目标单独保存一份物理配置，同盘多个目标借助不同前缀共用引擎。
class PhysicalConfig {
  // 保存含目标编号的目录路径，加载时必须与传入路径相等。
  SERDE_STRUCT_FIELD(path, Path{});
  // 目标表使用这个编号作键，目录名还要与它的十进制表示一致。
  SERDE_STRUCT_FIELD(target_id, uint64_t{});
  // 创建时记录目录所在文件系统的 UUID，加载时用来发现挂载变化。
  SERDE_STRUCT_FIELD(block_device_uuid, std::string{});
  // 允许查询失败时用空串代替 UUID，加载时仍要与保存值比较。
  SERDE_STRUCT_FIELD(allow_disk_without_uuid, false);

  // 批量创建时链号可暂为零，后续由目标表绑定复制链。
  SERDE_STRUCT_FIELD(chain_id, uint32_t{});
  // Missing on old file-backed targets. Only an explicit true permits loading.
  // 新建时强制写入真值，缺失该字段的旧布局会被拒绝加载。
  SERDE_STRUCT_FIELD(only_chunk_engine, false);
  // 非零值固定块键的命名空间，迁链时无需跟着改写已有键。
  SERDE_STRUCT_FIELD(engine_id, uint32_t{});
  // 目标已用字节占整盘容量的比例达到此值时，巡检会标记拒绝新建块。
  SERDE_STRUCT_FIELD(max_disk_space_usage_ratio, 1.0);

 public:
  // 兼容尚未分配独立引擎编号的目标，加载时会把回退结果填回内存配置。
  uint32_t prefix() const { return engine_id == 0 ? chain_id : engine_id; }
};

}  // namespace hf3fs::storage
