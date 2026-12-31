#include "common/app/TwoPhaseApplication.h"
#include "fdb/FDBContext.h"
#include "memory/common/OverrideCppNewDelete.h"
#include "meta_cache_directory/server/MetaCacheDirectoryServer.h"

// 目录进程由两阶段应用装配，启动参数交给通用启动器解析。
int main(int argc, char *argv[]) {
  // 守卫先于应用构造，析构时要求所有 FDB 上下文已释放，再停止并等待已启动的网络线程。
  hf3fs::kv::fdb::FDBNetworkGuard fdbNetwork;
  // 用目录服务器提供的配置和启动器运行应用，将退出状态交还进程调用方。
  return hf3fs::TwoPhaseApplication<hf3fs::meta_cache_directory::server::MetaCacheDirectoryServer>().run(argc, argv);
}
