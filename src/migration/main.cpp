#include "common/app/OnePhaseApplication.h"
#include "memory/common/OverrideCppNewDelete.h"
#include "migration/service/Server.h"

// migration_main 启动迁移 RPC 服务，作业轮询由命令行入口 migrateFiles 另行启动。
int main(int argc, char *argv[]) {
  // 正常运行时，框架在主循环退出后调用 stopAndJoin，再将主循环的退出码交回系统。
  return hf3fs::OnePhaseApplication<hf3fs::migration::server::MigrationServer>::instance().run(argc, argv);
}
