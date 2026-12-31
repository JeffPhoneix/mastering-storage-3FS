#pragma once

#include "MgmtdTypes.h"
#include "common/serde/SerdeComparisons.h"
#include "common/serde/SerdeHelper.h"
#include "common/utils/UtcTime.h"

namespace hf3fs::flat {
// 存储节点在心跳中逐个上报本地目标，管理服务将已登记目标与未归入链的目标分开维护。
struct LocalTargetInfo : public serde::SerdeHelper<LocalTargetInfo> {
  // 存储节点比较本次和上次心跳的目标列表，字段变化会影响是否额外触发心跳。
  bool operator==(const LocalTargetInfo &other) const { return serde::equals(*this, other); }

  // 管理服务按目标编号匹配已有记录，未命中的上报先记入孤立目标集合。
  SERDE_STRUCT_FIELD(targetId, TargetId(0));
  // 节点主动报告离线时统一填 OFFLINE，否则取目标在本机的状态。
  SERDE_STRUCT_FIELD(localState, LocalTargetState(LocalTargetState::INVALID));
  // 节点内的磁盘编号随心跳更新，缺失时无法据此定位磁盘。
  SERDE_STRUCT_FIELD(diskIndex, std::optional<uint32_t>{});
  // 非离线时按目标前缀汇总块引擎已分配的块字节数，离线或查询失败时都可能为零。
  SERDE_STRUCT_FIELD(usedSize, uint64_t{});
  // 启用过期过滤时用非零链版本识别落后上报，离线心跳保留零值以跳过该检查。
  SERDE_STRUCT_FIELD(chainVersion, ChainVersion{});
  // 反映所在磁盘的空间告警，是否拒绝创建新块由存储端另一个标志控制。
  SERDE_STRUCT_FIELD(lowSpace, false);
  // 上报本地是否禁用，管理服务按随附时间戳决定是否采纳这个值。
  SERDE_STRUCT_FIELD(disabled, false);
  // 仅比管理服务记录更新的时间戳才能覆盖原有启停状态，防止旧心跳撤销新操作。
  SERDE_STRUCT_FIELD(disabledTimestamp, UtcTime{});
  // 上报目标当前归属的链，链号为零时过期检查改用管理服务已有的归属。
  SERDE_STRUCT_FIELD(chainId, ChainId{});
};
}  // namespace hf3fs::flat
