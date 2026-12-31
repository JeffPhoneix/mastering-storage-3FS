#pragma once

#include "MgmtdServiceBase.h"

namespace hf3fs::mgmtd {
// MgmtdServiceStub 调用 send 时用方法名和请求类型匹配反射项，同一份 GetRoutingInfoReq 可据此选中方法 5 或 33。
// send 将匹配到的服务号、方法号、消息类型和本次调用选项交给上下文，换址和重试由上层决定。
SERDE_SERVICE_CLIENT(MgmtdServiceClient, MgmtdServiceBase);
}  // namespace hf3fs::mgmtd
