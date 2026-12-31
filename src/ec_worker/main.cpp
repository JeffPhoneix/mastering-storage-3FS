#include "common/app/TwoPhaseApplication.h"
#include "ec_worker/service/EcWorkerServer.h"
#include "fdb/FDBContext.h"
#include "memory/common/OverrideCppNewDelete.h"

// 进程入口把节点身份和服务配置的加载交给两阶段应用框架。
int main(int argc, char *argv[]) {
  // 先为 FDB 上下文建立进程级守卫，正常返回时应用先析构，守卫再停止并回收已启动的网络线程。
  hf3fs::kv::fdb::FDBNetworkGuard fdbNetwork;
  using namespace hf3fs;
  // 传入原始命令行参数，由框架创建并启停纠删服务，将运行结果作为退出码。
  return TwoPhaseApplication<ec_worker::server::EcWorkerServer>().run(argc, argv);
}
