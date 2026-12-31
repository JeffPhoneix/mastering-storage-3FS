#include "Service.h"

#include "common/serde/CallContext.h"
#include "fbs/migration/SerdeService.h"

namespace hf3fs::migration::server {

// 保持成员函数签名与协议反射表一致，由 CallContext 等待协程结果并封装应答。
#define DEFINE_SERVICE_METHOD(METHOD, REQ, RESP) \
  CoTryTask<RESP> MigrationService::METHOD(serde::CallContext &, const REQ &req)

// 构造时不初始化作业库，也不启动迁移工作线程。
MigrationService::MigrationService() {}

// 直接结束本次调用，不检查命令或路径，也不会像命令行迁移那样调用 JobExecutor::submit 写入作业。
DEFINE_SERVICE_METHOD(enqueue, JobReq, JobRsp) { co_return makeError(StatusCode::kNotImplemented); }
// 在读取作业状态前就返回错误，路径、编号、状态及条数限制均不参与查询。
DEFINE_SERVICE_METHOD(list, ListJobsReq, ListJobsRsp) { co_return makeError(StatusCode::kNotImplemented); }

#undef DEFINE_SERVICE_METHOD

}  // namespace hf3fs::migration::server
