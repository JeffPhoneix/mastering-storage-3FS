#include "common/app/TwoPhaseApplication.h"
#include "fdb/FDBContext.h"
#include "memory/common/OverrideCppNewDelete.h"
#include "meta/service/MetaServer.h"

// 元数据进程由两阶段应用框架接管配置加载、服务启动和退出清理。
int main(int argc, char *argv[]) {
  // 守卫先于应用构造，析构时检查 FDB 上下文已全部释放，再停止并等待已启动的网络线程。
  hf3fs::kv::fdb::FDBNetworkGuard fdbNetwork;
  using namespace hf3fs;
  // 本进程停服后即退出，允许保留缓存交给系统回收，省去逐条析构的等待。
  meta::server::MetaServer::abandonCacheOnStop();
  // 两阶段应用先补齐节点标签并加载配置，再准备监听地址并通过启动器调用 MetaServer::start。
  return TwoPhaseApplication<meta::server::MetaServer>().run(argc, argv);
}
