#pragma once

#include "GcWorkerOperator.h"
#include "common/serde/CallContext.h"
#include "fbs/gc_worker/SerdeService.h"

namespace hf3fs::gc_worker::server {

// 将回收节点的协议方法接入通用反序列化和响应分发流程。
class GcWorkerService : public serde::ServiceWrapper<GcWorkerService, GcWorkerSerde> {
 public:
  // 服务由网络层持有，构造时借用当前服务器的扫描管理对象。
  GcWorkerService(GcWorkerOperator &op)
      : operator_(op) {}

// 为协议清单中的每个方法声明接收调用上下文和只读请求的结果协程。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(svc, name, Name, id, reqtype, rsptype) \
  CoTryTask<rsptype> name(serde::CallContext &ctx, const reqtype &req);

// 与客户端共用方法编号，当前声明回显和磁盘状态查询。
#include "gc_worker/protocol/GcWorkerServiceDef.h"

#undef DEFINE_SERDE_SERVICE_METHOD_FULL

 private:
  // getDiskStatus 借此读取跨轮状态，服务包装器本身不延长管理对象的寿命。
  GcWorkerOperator &operator_;
};

}  // namespace hf3fs::gc_worker::server
