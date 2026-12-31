#include "common/app/TwoPhaseApplication.h"
#include "fdb/FDBContext.h"
#include "memory/common/OverrideCppNewDelete.h"
#include "mgmtd/MgmtdServer.h"

// 管理进程从这里进入两阶段启动流程，正常返回时先销毁应用，再收尾进程级资源。
int main(int argc, char *argv[]) {
  // 先在进程全局锁下登记唯一的网络守卫，首个 FDBContext 才启动网络，守卫析构时要求上下文已全部释放并等待网络线程退出。
  hf3fs::kv::fdb::FDBNetworkGuard fdbNetwork;
  using namespace hf3fs;
  // 把命令行参数交给应用解析，由启动器准备节点信息和配置，再创建并运行管理服务，退出码直接返回给调用方。
  return TwoPhaseApplication<mgmtd::MgmtdServer>().run(argc, argv);
}
