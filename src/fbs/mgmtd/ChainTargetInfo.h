#pragma once

#include "MgmtdTypes.h"
#include "common/serde/SerdeComparisons.h"
#include "common/serde/SerdeHelper.h"

namespace hf3fs::flat {
// 链内只携带选路所需的成员编号和公开状态，节点位置另从目标表查询。
struct ChainTargetInfo : public serde::SerdeHelper<ChainTargetInfo> {
  // 同一成员的公开状态改变也会使链中对应位置的比较结果发生变化。
  bool operator==(const ChainTargetInfo &other) const { return serde::equals(*this, other); }

  // 用此编号关联同一快照里的 TargetInfo，成员换位后编号仍能定位目标。
  SERDE_STRUCT_FIELD(targetId, TargetId(0));
  // SetChains 将新成员标为 SERVING，此时目标的本地状态仍为 OFFLINE，宿主节点也可能尚未上报。
  SERDE_STRUCT_FIELD(publicState, PublicTargetState(PublicTargetState::INVALID));
};
}  // namespace hf3fs::flat
