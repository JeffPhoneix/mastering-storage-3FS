#include "common/app/TwoPhaseApplication.h"
#include "fdb/FDBContext.h"
#include "memory/common/OverrideCppNewDelete.h"
#include "meta/service/MetaServer.h"

// 元数据进程由两阶段应用框架接管配置加载、服务启动和退出清理。
int main(int argc, char *argv[]) {
  // 先声明进程级守卫，应用销毁所有 FDB 上下文后才由它停止并等待网络线程退出。
  hf3fs::kv::fdb::FDBNetworkGuard fdbNetwork;
  using namespace hf3fs;
  // 本进程停服后即退出，允许保留缓存交给系统回收，省去逐条析构的等待。
  meta::server::MetaServer::abandonCacheOnStop();
  // 启动器先取得节点信息和配置，再启动 MetaServer，最终把应用退出码交还系统。
  return TwoPhaseApplication<meta::server::MetaServer>().run(argc, argv);
}
