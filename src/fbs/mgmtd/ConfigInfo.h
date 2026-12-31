#pragma once

#include "MgmtdTypes.h"
#include "common/serde/SerdeHelper.h"

namespace hf3fs::flat {
// 管理端按节点类型和版本保存配置，心跳与续期响应按需携带完整记录。
struct ConfigInfo : public serde::SerdeHelper<ConfigInfo> {
  // 心跳和续期按类型比较最新版本，落后时直接下发最新版，同版省略配置，超前则返回 kInvalidConfigVersion。
  SERDE_STRUCT_FIELD(configVersion, ConfigVersion(0));
  // 续期时监听器拒绝正文会保留旧版本供下次请求重取，未注册监听器则丢弃正文并推进版本。
  SERDE_STRUCT_FIELD(content, String{});
  // 随配置保存的变更说明，供更新回调识别本次变更。
  SERDE_STRUCT_FIELD(desc, String{});

 public:
  // 续期回调用版本号和说明生成描述，MgmtdClient 的节点心跳回调只传版本号作为描述。
  String genUpdateDesc() const { return fmt::format("version: {} desc: {}", configVersion.toUnderType(), desc); }
};
}  // namespace hf3fs::flat
