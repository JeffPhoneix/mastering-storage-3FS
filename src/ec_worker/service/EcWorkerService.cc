#include "EcWorkerService.h"

#include "common/serde/CallContext.h"
#include "fbs/ec_worker/SerdeService.h"

namespace hf3fs::ec_worker::server {

// 定义与服务声明匹配的协程签名，回显只读取请求，省略调用上下文的形参名。
#define DEFINE_SERVICE_METHOD(METHOD, REQ, RESP) \
  CoTryTask<RESP> EcWorkerService::METHOD(serde::CallContext &, const REQ &req)

// 处理方法号 1 的回显请求，整个调用不提交编码或恢复任务。
DEFINE_SERVICE_METHOD(echo, EcWorkerReq, EcWorkerRsp) {
  // 响应持有消息副本，空字符串也按成功返回。
  EcWorkerRsp resp;
  resp.message = req.message;
  // CallContext 等协程返回后才调用 makeResponse 编码回包，方法成功不代表对端已收到响应。
  co_return resp;
}

// 将方法定义宏的作用范围限制在本文件的服务实现段。
#undef DEFINE_SERVICE_METHOD

}  // namespace hf3fs::ec_worker::server
