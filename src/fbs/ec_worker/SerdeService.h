#pragma once

#include "common/app/AppInfo.h"
#include "common/serde/Serde.h"
#include "common/serde/SerdeHelper.h"
#include "common/serde/Service.h"

namespace hf3fs::ec_worker {

// echo 的请求体只携带回显内容，RPC 框架解码失败时直接走错误应答，不进入服务协程。
struct EcWorkerReq {
  // 默认构造为空串，服务按原值复制消息，空串也能正常回显。
  SERDE_STRUCT_FIELD(message, String{});
};

// EcWorkerService::echo 将响应交回 CallContext，由框架封装调用结果并发送给请求方。
struct EcWorkerRsp {
  // 响应持有请求消息的副本，调用方可直接与发出的字符串比较。
  SERDE_STRUCT_FIELD(message, String{});
};

// EcWorkerServer 注册服务后，框架按服务号 0xF0 找到实例，再按方法号分派请求。
SERDE_SERVICE(EcWorkerSerde, 0xF0) {
  // Read-only methods (callable under the read-only whitelist); other methods not
  // listed default to write (rejected under the read-only whitelist).
  // Services 将方法 1 归为读操作，允许只读白名单内的对端调用 echo。
  static constexpr auto kReadonlyMethodIds = std::array<uint16_t, 1>{1 /* echo */};

  // 同时生成异步 echo 和同步 echoSync 调用入口，服务端通过反射把方法 1 绑定到直接回显的实现。
  SERDE_SERVICE_METHOD(echo, 1, EcWorkerReq, EcWorkerRsp);
};

}  // namespace hf3fs::ec_worker
