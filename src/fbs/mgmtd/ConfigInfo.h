#pragma once

#include "MgmtdTypes.h"
#include "common/serde/SerdeHelper.h"

namespace hf3fs::flat {
// 管理端按节点类型和版本保存配置，心跳与续期响应按需携带完整记录。
struct ConfigInfo : public serde::SerdeHelper<ConfigInfo> {
  // 同一类型内用于比较新旧的版本号，上报值高于管理端最新值时校验失败。
  SERDE_STRUCT_FIELD(configVersion, ConfigVersion(0));
  // 配置监听器实际接收的正文，客户端续期时若监听器拒绝则保留旧版本号。
  SERDE_STRUCT_FIELD(content, String{});
  // 随配置保存的变更说明，供更新回调识别本次变更。
  SERDE_STRUCT_FIELD(desc, String{});

 public:
  // 将版本数值与说明合成更新回调的描述参数，配置正文另行传递。
  String genUpdateDesc() const { return fmt::format("version: {} desc: {}", configVersion.toUnderType(), desc); }
};
}  // namespace hf3fs::flat
