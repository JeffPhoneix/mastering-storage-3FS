#include "GcWorkerService.h"

#include "common/serde/CallContext.h"
#include "fbs/gc_worker/SerdeService.h"

namespace hf3fs::gc_worker::server {

// 两个入口都只读取请求体，调用上下文留给外层框架。
#define DEFINE_SERVICE_METHOD(METHOD, REQ, RESP) \
  CoTryTask<RESP> GcWorkerService::METHOD(serde::CallContext &, const REQ &req)

// 回显只验证请求和响应通路，不依赖扫描进度。
DEFINE_SERVICE_METHOD(echo, GcWorkerReq, GcWorkerRsp) {
  // 每次调用单独构造响应，避免跨请求共享消息。
  GcWorkerRsp resp;
  // 原样复制请求消息，使响应不依赖请求缓冲区的寿命。
  resp.message = req.message;
  // 将响应交给序列化框架回送。
  co_return resp;
}

// 同步读取已有磁盘和链状态后返回，不触发新扫描或等待本轮结束。
DEFINE_SERVICE_METHOD(getDiskStatus, GetDiskStatusReq, GetDiskStatusRsp) { co_return operator_.getDiskStatus(req); }

#undef DEFINE_SERVICE_METHOD

}  // namespace hf3fs::gc_worker::server
