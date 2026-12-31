#pragma once

#include "CoreServiceBase.h"

namespace hf3fs::core {
// CoreServiceStub 按方法名调用这里生成的 send，由共享协议确定服务号、方法号和响应类型。
SERDE_SERVICE_CLIENT(CoreServiceClient, CoreServiceBase);
}  // namespace hf3fs::core
