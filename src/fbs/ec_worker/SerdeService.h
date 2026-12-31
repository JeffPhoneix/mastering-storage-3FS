#pragma once

#include "common/app/AppInfo.h"
#include "common/serde/Serde.h"
#include "common/serde/SerdeHelper.h"
#include "common/serde/Service.h"

namespace hf3fs::ec_worker {

// 二进制 RPC 解码 EcWorkerReq 失败时，CallContext 返回 kVerifyRequestFailed，不调用 echo。
struct EcWorkerReq {
  // 默认构造为空串，服务按原值复制消息，空串也能正常回显。
  SERDE_STRUCT_FIELD(message, String{});
};

// EcWorkerService::echo 只回显消息，成功应答不反映后台编码或重同步的进度。
struct EcWorkerRsp {
  // 响应持有请求字符串的副本，框架封装结果时无需再借用请求中的消息。
  SERDE_STRUCT_FIELD(message, String{});
};

// EcWorkerServer 注册的回显服务号为 0xF0，与框架内置的 echo 服务（10000）各自按方法号分派。
SERDE_SERVICE(EcWorkerSerde, 0xF0) {
  // Read-only methods (callable under the read-only whitelist); other methods not
  // listed default to write (rejected under the read-only whitelist).
  // Services 按方法号将 echo 归为读操作，只读白名单检查无需读取 message。
  static constexpr auto kReadonlyMethodIds = std::array<uint16_t, 1>{1 /* echo */};

  // 同时生成异步 echo 和同步 echoSync 调用入口，服务端通过反射把方法 1 绑定到直接回显的实现。
  SERDE_SERVICE_METHOD(echo, 1, EcWorkerReq, EcWorkerRsp);
};

}  // namespace hf3fs::ec_worker
