#pragma once

#include "Table.h"
#include "common/serde/Serde.h"
#include "common/utils/Address.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/EnumFormat.h"
#include "common/utils/Result.h"

namespace hf3fs::sql {

// 执行器的两张迁移表共用这里选定的数据库后端。
enum class DatabaseType {
  // 通过 pqxx 连接 PostgreSQL，记录正文存入 JSONB 列。
  PostgreSQL,
  // 通过 SQLite 文件连接保存记录，字段更新使用内置 JSON 函数。
  SQLite3,
};

// JobExecutor 从 database 配置段读取后端类型及对应的连接参数。
class DatabaseConfig : public ConfigBase<DatabaseConfig> {
  // 未指定类型时走本地 SQLite 路径。
  CONFIG_ITEM(type, DatabaseType::SQLite3);

  // for PostgreSQL.
#ifndef HF3FS_TEST
  // 连接串分别取此地址的 IP 文本和端口。
  CONFIG_ITEM(addr, net::Address{});
  // 用户名直接填入 PostgreSQL 连接串的用户部分。
  CONFIG_ITEM(username, "postgres");
  // 密码由 PostgreSQL::open 做 URI 转义后填入连接串。
  CONFIG_ITEM(password, "PASSWORD");
  // 指定 PostgreSQL 会话连接的库，表名由各自的存储配置提供。
  CONFIG_ITEM(database, "hf3fs_test");
#else
  CONFIG_ITEM(addr, net::Address::fromString("127.0.0.1:30432"));
  CONFIG_ITEM(username, "postgres");
  CONFIG_ITEM(password, "PASSWORD");
  CONFIG_ITEM(database, "hf3fs_test");
#endif

  // for SQLite3.
  // 传给 sqlite3_open 的文件路径，默认相对于进程工作目录。
  CONFIG_ITEM(path, Path{"sqlite3.db"});
};

// 统一两种连接的建表入口，让迁移存储层只依赖类型化的表操作。
class Database {
 public:
  // 允许通过基类销毁后端对象，表仍可通过共享引用保留连接。
  virtual ~Database() = default;

  // 按配置同步打开连接，成功时返回可供多个存储对象共享的实例。
  static Result<std::shared_ptr<Database>> open(const DatabaseConfig &config);

  // JobStore 和 FileStore 分别指定 JobInfo 和 FileInSync，建表时两者都只需主键列和正文列。
  template <serde::SerializableToJson T>
  Result<Table<T>> openTable(const std::string &tableName,
                             // 两种取值都会执行 CREATE TABLE，传 true 才附加 IF NOT EXISTS，复用时不核对已有列定义。
                             bool create_if_missing = false,
                             // 传入真值创建当前连接可见的临时表，默认创建普通表。
                             bool temporary_table = false) {
    // 两张表分别创建，创建文件表失败时，执行器仍持有先前打开的作业表。
    CHECK_RESULT(inner, openInnerTable(tableName, create_if_missing, temporary_table));
    XLOGF(INFO, "Connected and opened table: {}", tableName);
    // 转移底层表的独占所有权，调用者随后按 T 读写记录。
    return Table<T>(std::move(inner));
  }

 protected:
  // 后端负责建表并保留连接，返回的接口只交换主键和 JSON 文本。
  virtual Result<std::unique_ptr<InnerTable>> openInnerTable(const std::string &tableName,
                                                             bool create_if_missing,
                                                             bool temporary_table) = 0;
};

}  // namespace hf3fs::sql
