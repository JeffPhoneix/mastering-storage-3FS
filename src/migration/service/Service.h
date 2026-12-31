#pragma once

#include "common/serde/CallContext.h"
#include "fbs/migration/SerdeService.h"

namespace hf3fs::migration::server {

// 包装器把协议中的服务号 0xF1 和方法表绑定到本类，供网络层按编号分派请求。
class MigrationService : public serde::ServiceWrapper<MigrationService, MigrationSerde> {
 public:
  // 服务注册时可直接构造，当前接口不接收作业存储或执行器。
  MigrationService();

// 方法借用本次调用的上下文和已解码请求，协程将响应或错误交回分派层。
#define DECLARE_SERVICE_METHOD(METHOD, REQ, RESP) CoTryTask<RESP> METHOD(serde::CallContext &, const REQ &req)

  // 方法 1 对所有命令均返回 kNotImplemented，重发也不会创建或停止作业。
  DECLARE_SERVICE_METHOD(enqueue, JobReq, JobRsp);
  // 方法 2 返回 kNotImplemented，调用方不能将其当作查询成功但列表为空。
  DECLARE_SERVICE_METHOD(list, ListJobsReq, ListJobsRsp);

#undef DECLARE_SERVICE_METHOD

 private:
};

}  // namespace hf3fs::migration::server
