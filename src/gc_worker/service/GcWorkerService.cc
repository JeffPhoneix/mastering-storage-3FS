#include "GcWorkerService.h"

#include "common/serde/CallContext.h"
#include "fbs/gc_worker/SerdeService.h"

namespace hf3fs::gc_worker::server {

// 两个入口都只读取请求体，调用上下文留给外层框架。
#define DEFINE_SERVICE_METHOD(METHOD, REQ, RESP) \
  CoTryTask<RESP> GcWorkerService::METHOD(serde::CallContext &, const REQ &req)

// 回显只验证请求和响应通路，不依赖扫描进度。
DEFINE_SERVICE_METHOD(echo, GcWorkerReq, GcWorkerRsp) {
  GcWorkerRsp resp;
  // 原样复制请求消息，使响应不依赖请求缓冲区的寿命。
  resp.message = req.message;
  co_return resp;
}

// 查询只拼接已有快照和链摘要，首次发布前返回空盘列表，不触发扫描。
DEFINE_SERVICE_METHOD(getDiskStatus, GetDiskStatusReq, GetDiskStatusRsp) { co_return operator_.getDiskStatus(req); }

#undef DEFINE_SERVICE_METHOD

}  // namespace hf3fs::gc_worker::server
