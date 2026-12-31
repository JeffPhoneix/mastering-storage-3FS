#include "Database.h"

#include "PostgreSQL.h"
#include "SQLite3.h"

namespace hf3fs::sql {

// 迁移执行器初始化时先打开一个数据库，再把同一实例交给作业表和文件表。
Result<std::shared_ptr<Database>> Database::open(const DatabaseConfig &config) {
  XLOGF(INFO, "Connecting to {} database: {}", config.type(), config.database());
  // 只按配置类型选择后端，连接失败时直接返回该后端的错误。
  switch (config.type()) {
    // 远端连接使用配置中的账号、地址和库名。
    case DatabaseType::PostgreSQL:
      // 由 PostgreSQL 工厂组装连接串并处理建连异常。
      return PostgreSQL::open(config);
    // 本地库按文件路径打开，日志中的 database 字段不决定文件位置。
    case DatabaseType::SQLite3:
      // 将 SQLite 连接的共享所有权交给调用方。
      return SQLite3::open(config);
  }
}

}  // namespace hf3fs::sql
