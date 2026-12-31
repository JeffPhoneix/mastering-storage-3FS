#include "Database.h"

#include "PostgreSQL.h"
#include "SQLite3.h"

namespace hf3fs::sql {

// JobExecutor::initialize 先用返回的连接打开作业表，成功后才打开文件表。
Result<std::shared_ptr<Database>> Database::open(const DatabaseConfig &config) {
  XLOGF(INFO, "Connecting to {} database: {}", config.type(), config.database());
  // 选定后端后直接返回建连结果，失败时不重试，也不切换到另一种数据库。
  switch (config.type()) {
    case DatabaseType::PostgreSQL:
      // 由 PostgreSQL 工厂按账号、地址和库名组装连接串。
      return PostgreSQL::open(config);
    case DatabaseType::SQLite3:
      // SQLite 使用配置中的 path，日志中的 database 字段不决定文件位置。
      return SQLite3::open(config);
  }
}

}  // namespace hf3fs::sql
