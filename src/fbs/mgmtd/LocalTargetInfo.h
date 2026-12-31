#pragma once

#include "MgmtdTypes.h"
#include "common/serde/SerdeComparisons.h"
#include "common/serde/SerdeHelper.h"
#include "common/utils/UtcTime.h"

namespace hf3fs::flat {
// 存储节点在心跳中逐个上报本地目标，管理服务将已登记目标与未归入链的目标分开维护。
struct LocalTargetInfo : public serde::SerdeHelper<LocalTargetInfo> {
  // 存储节点在锁内比较目标列表，发现变化才替换历史列表并在解锁后请求额外发送心跳。
  bool operator==(const LocalTargetInfo &other) const { return serde::equals(*this, other); }

  // 管理服务按编号匹配正式目标，未命中的上报记入该节点的孤立目标集合，建链登记后移除。
  SERDE_STRUCT_FIELD(targetId, TargetId(0));
  // 节点主动报告离线时统一填 OFFLINE，否则取目标在本机的状态。
  SERDE_STRUCT_FIELD(localState, LocalTargetState(LocalTargetState::INVALID));
  // 节点内的磁盘编号随心跳更新，缺失时无法据此定位磁盘。
  SERDE_STRUCT_FIELD(diskIndex, std::optional<uint32_t>{});
  // 非离线时按目标前缀汇总块引擎已分配的块字节数，离线或查询失败时都可能为零。
  SERDE_STRUCT_FIELD(usedSize, uint64_t{});
  // 已登记目标仅在开启过滤且上报版本非零时查链，缺链或版本落后就跳过状态和位置更新。
  // 已接收的心跳仍刷新目标用量和存活时间，OFFLINE 上报用零版本跳过过滤。
  SERDE_STRUCT_FIELD(chainVersion, ChainVersion{});
  // 反映所在磁盘的空间告警，是否拒绝创建新块由存储端另一个标志控制。
  SERDE_STRUCT_FIELD(lowSpace, false);
  // 上报本地是否禁用，管理服务按随附时间戳决定是否采纳这个值。
  SERDE_STRUCT_FIELD(disabled, false);
  // 已登记目标只接受比原记录更晚的启停时间戳，孤立目标随本次上报重建，按默认时间戳比较。
  SERDE_STRUCT_FIELD(disabledTimestamp, UtcTime{});
  // 上报目标当前归属的链，链号为零时过期检查改用管理服务已有的归属。
  SERDE_STRUCT_FIELD(chainId, ChainId{});
};
}  // namespace hf3fs::flat
