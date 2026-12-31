#include "Service.h"

#include "common/serde/CallContext.h"
#include "fbs/migration/SerdeService.h"

namespace hf3fs::migration::server {

// CallContext::call 等待成员协程返回，两个方法的错误都由 makeResponse 按普通 Result 编码。
#define DEFINE_SERVICE_METHOD(METHOD, REQ, RESP) \
  CoTryTask<RESP> MigrationService::METHOD(serde::CallContext &, const REQ &req)

// 构造时不初始化作业库，也不启动迁移工作线程。
MigrationService::MigrationService() {}

// 即使传入 Start 也不写作业表，命令行 migrateFiles 直接调用 JobExecutor::submit 入库。
DEFINE_SERVICE_METHOD(enqueue, JobReq, JobRsp) { co_return makeError(StatusCode::kNotImplemented); }
// 不调用 JobStore::find，按编号重查也无法从这里取得命令行提交的作业状态。
DEFINE_SERVICE_METHOD(list, ListJobsReq, ListJobsRsp) { co_return makeError(StatusCode::kNotImplemented); }

#undef DEFINE_SERVICE_METHOD

}  // namespace hf3fs::migration::server
