#include "common/app/TwoPhaseApplication.h"
#include "gc_worker/service/GcWorkerServer.h"
#include "memory/common/OverrideCppNewDelete.h"

// 进程入口把节点身份和配置加载交给两阶段应用，随后由启动器启动回收服务。
int main(int argc, char *argv[]) {
  using namespace hf3fs;
  // 常规启动经 GcWorkerServer::beforeStart 创建周期扫描任务，无需等待查询请求。
  return TwoPhaseApplication<gc_worker::server::GcWorkerServer>().run(argc, argv);
}
