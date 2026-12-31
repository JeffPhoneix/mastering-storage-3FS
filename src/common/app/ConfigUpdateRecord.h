#pragma once

#include "common/serde/Serde.h"
#include "common/utils/UtcTime.h"

namespace hf3fs::app {
// 最近一次推送尝试的可序列化结果，由 Core 查询接口按可选值返回。
struct ConfigUpdateRecord {
  // 接收进程记录结果时的 UTC 时间，以 Unix 纪元起的微秒数表示。
  SERDE_STRUCT_FIELD(updateTime, UtcTime{});
  // 实际记录时写入本次推送的成功状态或具体错误，与配置偏差状态分开。
  SERDE_STRUCT_FIELD(result, Status(StatusCode::kOK));
  // MgmtdClient 在服务端心跳中传入版本字符串，在客户端续期中还附带配置说明。
  SERDE_STRUCT_FIELD(description, String{});
};
}  // namespace hf3fs::app
