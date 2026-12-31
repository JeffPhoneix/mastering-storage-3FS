#pragma once

#include "CoreServiceBase.h"

namespace hf3fs::core {
// send 用桩传入的方法名和请求类型匹配协议条目，再把服务号、方法号及响应类型交给上下文。
// CoreClient 的列表重载仅在 RPC 类错误后尝试下一地址，超时重发可能再次应用同一热更新。
SERDE_SERVICE_CLIENT(CoreServiceClient, CoreServiceBase);
}  // namespace hf3fs::core
