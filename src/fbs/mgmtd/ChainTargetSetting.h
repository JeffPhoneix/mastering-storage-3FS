#pragma once

#include "MgmtdTypes.h"
#include "common/serde/SerdeComparisons.h"
#include "common/serde/SerdeHelper.h"

namespace hf3fs::flat {
// 上传链时只指定成员身份，管理服务在建链时补上初始公开状态。
struct ChainTargetSetting : public serde::SerdeHelper<ChainTargetSetting> {
  // 新成员不能占用已登记的目标编号，也不能与同批新链的其他成员重复。
  SERDE_STRUCT_FIELD(targetId, TargetId(0));

  // 按登记字段作三路比较，当前只有目标编号参与排序。
  auto operator<=>(const ChainTargetSetting &other) const { return serde::compare(*this, other); }
};
}  // namespace hf3fs::flat
