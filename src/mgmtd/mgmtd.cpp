#include "common/app/TwoPhaseApplication.h"
#include "fdb/FDBContext.h"
#include "memory/common/OverrideCppNewDelete.h"
#include "mgmtd/MgmtdServer.h"

// 管理进程正常返回时先销毁临时应用对象，再析构 FDB 网络守卫。
int main(int argc, char *argv[]) {
  // 在全局锁下登记唯一守卫，首个 FDBContext 才启动网络，使用内存库时无需启动 FDB 线程。
  hf3fs::kv::fdb::FDBNetworkGuard fdbNetwork;
  using namespace hf3fs;
  // 主循环退出后应用先停服并释放引擎，守卫随后检查上下文已清空，再等待已启动的网络线程退出。
  return TwoPhaseApplication<mgmtd::MgmtdServer>().run(argc, argv);
}
