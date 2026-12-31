#pragma once

#include "common/serde/Serde.h"
#include "common/utils/UtcTime.h"

namespace hf3fs::app {
// 最近一次推送尝试的可序列化结果，由 Core 查询接口按可选值返回。
struct ConfigUpdateRecord {
  // 由接收进程在记录结果时填写 UTC 时间。
  SERDE_STRUCT_FIELD(updateTime, UtcTime{});
  // 实际记录时写入本次推送的成功状态或具体错误，与配置偏差状态分开。
  SERDE_STRUCT_FIELD(result, Status(StatusCode::kOK));
  // 保存调用方给出的来源说明，服务端心跳路径传入配置版本字符串。
  SERDE_STRUCT_FIELD(description, String{});
};
}  // namespace hf3fs::app
