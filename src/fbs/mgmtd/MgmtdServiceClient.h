#pragma once

#include "MgmtdServiceBase.h"

namespace hf3fs::mgmtd {
// 桩通过 send 按方法名和请求类型匹配反射项，再把服务号、方法号和响应类型交给上下文发起异步调用。
// 请求选项和计时指针随调用透传，方法 5 与 33 即使消息类型相同也按名称区分。
SERDE_SERVICE_CLIENT(MgmtdServiceClient, MgmtdServiceBase);
}  // namespace hf3fs::mgmtd
