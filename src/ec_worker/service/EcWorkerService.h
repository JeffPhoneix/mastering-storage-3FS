#pragma once

#include "EcWorkerOperator.h"
#include "common/serde/CallContext.h"
#include "fbs/ec_worker/SerdeService.h"

namespace hf3fs::ec_worker::server {

// 框架按 EcWorkerSerde 的服务号 0xF0 分派请求，方法号 1 的 echo 通过只读白名单检查。
class EcWorkerService : public serde::ServiceWrapper<EcWorkerService, EcWorkerSerde> {
 public:
  // 注册服务时借用服务器已创建的操作器，构造包装对象不会再启动一套后台任务。
  EcWorkerService(EcWorkerOperator &op)
      : operator_(op) {}

// 为协议表中每个方法声明协程，框架传入调用上下文和只读请求，返回值携带响应或错误。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(svc, name, Name, id, reqtype, rsptype) \
  CoTryTask<rsptype> name(serde::CallContext &ctx, const reqtype &req);

// 这份方法表也供操作器声明接口，当前服务直接实现唯一的 echo，无需转交操作器。
#include "ec_worker/protocol/EcWorkerServiceDef.h"

// 结束本次声明展开，避免后续包含协议表时沿用这里的宏。
#undef DEFINE_SERDE_SERVICE_METHOD_FULL

 private:
  // 操作器由服务器独占，停机时会先于服务组释放，当前 echo 不解引用它。
  [[maybe_unused]] EcWorkerOperator &operator_;
};

}  // namespace hf3fs::ec_worker::server
