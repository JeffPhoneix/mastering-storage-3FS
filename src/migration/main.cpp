#include "common/app/OnePhaseApplication.h"
#include "memory/common/OverrideCppNewDelete.h"
#include "migration/service/Server.h"

// migration_main 通过单阶段应用框架启动迁移服务，正常退出时由框架停服。
int main(int argc, char *argv[]) {
  // 将命令行参数交给进程级应用实例解析，常规运行路径把主循环的退出码传回系统。
  return hf3fs::OnePhaseApplication<hf3fs::migration::server::MigrationServer>::instance().run(argc, argv);
}
