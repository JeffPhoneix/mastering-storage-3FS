#pragma once

#include "ChainTargetSetting.h"

namespace hf3fs::flat {
// SetChains 只写入新链，整批都是成员匹配的已有链时直接返回成功。
struct ChainSetting : public serde::SerdeHelper<ChainSetting> {
  // 管理服务拒绝零号链，并用其余链号区分新增和重复提交。
  SERDE_STRUCT_FIELD(chainId, ChainId(0));
  // 成员列表必须非空，新链按提交顺序建立，已有链按排序后的目标编号核对。
  SERDE_STRUCT_FIELD(targets, std::vector<ChainTargetSetting>{});
  // 设为真时将新链的提交顺序另存为偏好，重发已有链无法借此改变偏好或实际顺序。
  SERDE_STRUCT_FIELD(setPreferredTargetOrder, false);
};
}  // namespace hf3fs::flat
