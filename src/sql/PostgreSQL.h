#pragma once

#include <pqxx/pqxx>

#include "Database.h"
#include "Table.h"
#include "folly/Conv.h"
#include "folly/String.h"

namespace hf3fs::sql {

// 把迁移记录映射为 PostgreSQL 的主键列和 JSONB 正文列，每次操作单独提交。
class PostgresTable : public InnerTable {
 public:
  // 保存表名并共享建表时的会话，使后续语句仍能访问该会话的临时表。
  PostgresTable(std::string tableName, std::shared_ptr<pqxx::connection> conn)
      // 接管表名副本，生成 SQL 时直接用作标识符。
      : tableName_(std::move(tableName)),
        // 保留同一连接，构造表对象时无需重新登录。
        conn_(std::move(conn)) {}

  // execute a SQL.
  // 统一执行建表和读写语句，参数包按 SQL 占位符顺序交给 pqxx。
  template <typename... Args>
  Result<pqxx::result> exec(const std::string &sql, Args &&...args) {
    XLOGF(DBG3,
          "Executing SQL query: '{}', args: '{}'",
          sql,
          folly::toDelim<std::string>(", ", std::forward<Args>(args)...));
    // 异常转换覆盖事务创建、语句执行及提交，调用方后续的列转换在此范围之外。
    try {
      // 每次调用在共享连接上开启独立事务，批量插入的各行不共用事务。
      pqxx::work tx{*conn_};
      // 将实参作为参数值传递，表名和查询表达式已由上层拼入语句。
      auto result = tx.exec_params(sql, std::forward<Args>(args)...);
      // 先完成当前事务的提交，再允许调用方检查行数和读取返回列。
      tx.commit();
      // 把结果集交给具体表操作，后续校验失败也不会撤销这次提交。
      return result;
    // 数据库操作抛出标准异常时退出事务作用域，此处不重试语句。
    } catch (std::exception &e) {
      // 保留驱动错误和出错的 SQL，供上层区分失败阶段。
      auto msg = fmt::format("postgres exec error: {}, sql: {}", e.what(), sql);
      // 将异常转换成迁移存储层可传播的事务错误。
      return makeError(TransactionCode::kFailed, std::move(msg));
    }
  }

  // 插入一条迁移记录并取回由 BIGSERIAL 生成的主键。
  Result<int64_t> insert(const std::string &data) final {
    // 从输入 JSONB 中去掉顶层 id，读取时由独立主键列补回。
    auto sql = fmt::format("INSERT INTO {} (data) VALUES ($1::jsonb - 'id') RETURNING id;", tableName_);
    // 将整条记录的 JSON 文本绑定到 $1，执行或提交失败时直接返回。
    CHECK_RESULT(result, exec(sql, data));
    // 保留结果集以同时检查写入行数和 RETURNING 的形状。
    pqxx::result r = result;
    // 要求只插入一行且只返回一个主键值，避免从空结果或多行结果中取值。
    if (r.affected_rows() != 1 || r.size() != 1 || r.columns() != 1) {
      auto msg = fmt::format("postgres insert error: sql {}, affected_rows {}, rows {}, cols {}",
                             sql,
                             r.affected_rows(),
                             r.size(),
                             r.columns());
      // 形状异常时不能向对象回填主键，此时事务已经提交。
      return makeError(TransactionCode::kFailed, std::move(msg));
    }
    // 将唯一返回列转换成上层构造强类型主键所需的整数。
    return r[0][0].as<int64_t>();
  }

  // 按主键替换 JSONB 中的指定成员，迁移任务用此入口写回状态。
  Result<Void> update(int64_t id, std::string_view key, const std::string &value) final {
    // 将成员名嵌入路径，保留正文中路径以外的字段。
    auto sql = fmt::format("UPDATE {} SET data = jsonb_set(data, '{{{}}}', $1::jsonb) WHERE id = $2;", tableName_, key);
    // 先绑定新字段的 JSON 文本，再绑定目标主键，顺序与 $1 和 $2 对应。
    CHECK_RESULT(result, exec(sql, value, id));
    // 从已提交的执行结果读取数据库报告的更新行数。
    pqxx::result r = result;
    // 主键应命中唯一记录，目标已删除导致的零行更新也视为失败。
    if (r.affected_rows() != 1) {
      auto msg = fmt::format("postgres update error: sql {}, affected_rows {}", sql, r.affected_rows());
      // 向状态写入方报告失败，本层不会补插缺失记录。
      return makeError(TransactionCode::kFailed, std::move(msg));
    }
    // 确认恰好更新一行后才向调用方报告成功。
    return Void{};
  }

  // 按整数主键删除记录，允许重复删除已经不存在的行。
  Result<Void> remove(int64_t id) final {
    // 将表名和整数主键直接写入语句，无需额外绑定参数。
    auto sql = fmt::format("DELETE FROM {} WHERE id = {};", tableName_, id);
    // 等待删除事务提交，数据库错误沿 Result 返回。
    CHECK_RESULT(result, exec(sql));
    // 这里取得执行结果但不检查受影响行数。
    pqxx::result r = result;
    // 即使没有行匹配也向上层返回成功。
    return Void{};
  }

  // 根据存储层提供的条件和排序取出原始行，交由 Table 还原迁移对象。
  Result<std::vector<std::pair<int64_t, std::string>>> query(const std::string &filter,
                                                             const std::string &orderBy) final {
    // 两个表达式直接进入 WHERE 和 ORDER BY，调用方须提供有效的 SQL 片段。
    auto sql = fmt::format("SELECT id, data FROM {} WHERE {} ORDER BY {};", tableName_, filter, orderBy);
    // 查询也经过独立事务，失败时不进入逐行转换。
    CHECK_RESULT(result, exec(sql));

    // 将驱动返回的行转换成不依赖 pqxx 行视图的主键和正文对。
    std::vector<std::pair<int64_t, std::string>> lines;
    // 按查询实际返回的行数预留容量。
    lines.reserve(result.size());
    // 顺序遍历结果集，使调用者看到数据库给出的排序。
    for (auto row : result) {
      // 第一列取整数主键，第二列复制为供 serde 解析的 JSON 文本。
      lines.push_back(std::make_pair(row[0].as<int64_t>(), row[1].as<std::string>()));
    }
    // 未匹配记录时同样成功返回，结果向量为空。
    return lines;
  }

 private:
  // 保留来自存储配置的表名，所有增删改查都使用该名称。
  std::string tableName_;
  // 共享引用延长会话寿命，操作之间没有在此表层加锁。
  std::shared_ptr<pqxx::connection> conn_;
};

// 管理一个 PostgreSQL 会话，并在该会话上为迁移存储创建表。
class PostgreSQL : public Database {
 public:
  // 用工厂已组装的 URI 同步构造连接，异常由 open 捕获。
  PostgreSQL(const std::string &uri)
      // 把连接放入共享对象，后续各表持有同一会话的引用。
      : conn_(std::make_shared<pqxx::connection>(uri)) {}

  // 将配置转换为 PostgreSQL 连接参数，返回数据库实例或建连错误。
  static Result<std::shared_ptr<PostgreSQL>> open(const DatabaseConfig &config) {
    // 依次拼入账号、密码、主机、端口和目标库名。
    auto uri = fmt::format("postgresql://{}:{}@{}:{}/{}",
                           config.username(),
                           // 对密码做 URI 转义，避免其中的分隔符改变连接串结构。
                           folly::uriEscape<std::string>(config.password()),
                           config.addr().ipStr(),
                           config.addr().port,
                           config.database());

    try {
      // 构造数据库时即尝试连接，成功后由返回类型接管共享所有权。
      return std::make_unique<PostgreSQL>(uri);
    // 连接构造抛出标准异常时，执行器无法继续打开迁移表。
    } catch (std::exception &e) {
      // 错误消息包含完整 URI，转义后的密码也会随消息进入日志和返回值。
      auto msg = fmt::format("postgres connect error: {}, uri: {}", e.what(), uri);
      XLOGF(ERR, msg);
      // 通过事务错误向初始化路径报告建连失败。
      return makeError(TransactionCode::kFailed, std::move(msg));
    }
  }

  // 在当前会话执行建表语句，成功后交出绑定该会话的表对象。
  Result<std::unique_ptr<InnerTable>> openInnerTable(const std::string &tableName,
                                                     bool create_if_missing,
                                                     bool temporary_table) final {
    // 用自增的 64 位主键标识行，用 JSONB 存放迁移对象的其余字段。
    auto sql = fmt::format("CREATE {} TABLE {} {}(id BIGSERIAL PRIMARY KEY, data JSONB);",
                           // 临时表只在创建它的会话中可见。
                           temporary_table ? "TEMPORARY" : "",
                           // 开启此选项才会容忍同名表存在，关闭时仍会尝试创建。
                           create_if_missing ? "IF NOT EXISTS" : "",
                           tableName);
    // 先构造表对象，以便复用其单语句事务入口执行建表。
    auto table = std::make_unique<PostgresTable>(tableName, conn_);
    // 建表或提交失败时提前返回，局部表对象释放持有的连接引用。
    RETURN_ON_ERROR(table->exec(sql));
    // 建表事务提交后才向类型化表转移所有权。
    return table;
  }

 private:
  // 由数据库和各表共享，最后一个引用释放时销毁连接对象。
  std::shared_ptr<pqxx::connection> conn_;
};

}  // namespace hf3fs::sql
