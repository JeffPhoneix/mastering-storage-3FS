#pragma once

#include "ChainTargetSetting.h"

namespace hf3fs::flat {
// SetChains 请求用一项描述一条待建链，已有链只核对成员，不按请求重新排序。
struct ChainSetting : public serde::SerdeHelper<ChainSetting> {
  // 管理服务拒绝零号链，并用其余链号区分新增和重复提交。
  SERDE_STRUCT_FIELD(chainId, ChainId(0));
  // 成员列表必须非空，新链按提交顺序建立，已有链按排序后的目标编号核对。
  SERDE_STRUCT_FIELD(targets, std::vector<ChainTargetSetting>{});
  // 新建链时开启此选项会把初始顺序另存为偏好，关闭时仍保留实际成员顺序。
  SERDE_STRUCT_FIELD(setPreferredTargetOrder, false);
};
}  // namespace hf3fs::flat
