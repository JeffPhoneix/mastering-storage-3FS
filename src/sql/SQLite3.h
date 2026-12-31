#pragma once

#include "Database.h"
#include "Table.h"
#include "common/utils/Path.h"
#include "scn/scn.h"
#include "sqlite3/sqlite3.h"

namespace hf3fs::sql {

// 封装一次预编译语句的生命周期，连接由外部持有，语句由本对象独占。
class SQLite3Statement {
 public:
  // 在指定连接上准备第一条 SQL，成功后把语句所有权交给调用者。
  static Result<SQLite3Statement> prepare(sqlite3 *db, std::string_view sql) {
    // 先将输出指针置空，交由 SQLite 填入预编译句柄。
    sqlite3_stmt *stmt = nullptr;
    // 长度为 -1 时读取到空字符为止，调用方须传入以空字符结尾的 SQL，不能只靠视图长度截断。
    int rc = sqlite3_prepare_v2(db, sql.data(), -1, &stmt, nullptr);
    // 语句准备失败时不能继续绑定参数或执行。
    if (rc != SQLITE_OK) {
      // 从准备语句所用的连接取回错误详情。
      auto msg = fmt::format("sqlite prepare error: {}", sqlite3_errmsg(db));
      // 向建表或读写入口返回事务错误。
      return makeError(TransactionCode::kFailed, std::move(msg));
    }

    // 仅在准备成功后组装可移动的语句对象。
    SQLite3Statement ret;
    // 借用原连接供绑定和执行失败时查询错误信息。
    ret.db_ = db;
    // 接管语句句柄，后续任一返回路径都由删除器负责释放。
    ret.stmt_.reset(stmt);
    // 调用者取得语句后可依次绑定参数并执行。
    return ret;
  }

  // 按从一开始的参数序号绑定整数主键。
  Result<Void> bind(int idx, int64_t id) {
    // 以 64 位整数传入 id，供更新或删除的主键条件使用。
    int rc = sqlite3_bind_int64(stmt_.get(), idx, id);
    // 参数序号无效等绑定错误会阻止调用方继续执行。
    if (rc != SQLITE_OK) {
      auto msg = fmt::format("sqlite bind int64 error: {}", sqlite3_errmsg(db_));
      // 把整数绑定错误传回表操作，局部语句随后销毁。
      return makeError(TransactionCode::kFailed, std::move(msg));
    }
    // 此时仅完成参数设置，写入还需调用 exec。
    return Void{};
  }

  // 将记录正文或单个字段的 JSON 文本绑定到指定参数。
  Result<Void> bind(int idx, std::string_view data) {
    // 按字节长度借用文本，调用者须保持缓冲区有效直到语句释放或该参数重新绑定。
    int rc = sqlite3_bind_text(stmt_.get(), idx, data.data(), data.size(), SQLITE_STATIC);
    // 绑定失败时不能用缺失的 JSON 参数继续写入。
    if (rc != SQLITE_OK) {
      auto msg = fmt::format("sqlite bind text error: {}", sqlite3_errmsg(db_));
      // 返回文本绑定错误，由调用方提前结束本次操作。
      return makeError(TransactionCode::kFailed, std::move(msg));
    }
    // insert 和 update 在返回前销毁局部语句，此时上层传入的 JSON 临时字符串仍然有效。
    return Void{};
  }

  // 同步执行到结束，统一收集 SELECT 和写操作 RETURNING 产生的两列结果。
  Result<std::vector<std::pair<int64_t, std::string>>> exec() {
    // 暂存本次语句已读出的行，只有正常结束后才交给上层。
    std::vector<std::pair<int64_t, std::string>> rows;

    // 保留最后一次推进语句的返回码，以区分结束和出错。
    int rc = 0;
    // 每次取得一行就读取两列，即使 RETURNING 只预期一行也要继续推进到结束。
    while ((rc = sqlite3_step(stmt_.get())) == SQLITE_ROW) {
      // 按查询和 RETURNING 约定从第零列取数据库主键。
      auto id = sqlite3_column_int64(stmt_.get(), 0);
      // 下一次 step 前复制下标 1 的正文，直接构造字符串要求列指针非空，建表语句未约束 data 为 NOT NULL。
      std::string data = reinterpret_cast<const char *>(sqlite3_column_text(stmt_.get(), 1));
      // 按数据库返回顺序保存主键和正文，供上层校验行数或还原对象。
      rows.emplace_back(id, data);
    }
    // 只有 SQLITE_DONE 表示语句正常结束，忙或锁冲突等错误在此也不会重试。
    if (rc != SQLITE_DONE) {
      // 从当前连接提取执行失败的原因。
      auto msg = fmt::format("sqlite exec error: {}", sqlite3_errmsg(db_));
      // 丢弃已收集的部分行，将执行错误交给表操作。
      return makeError(TransactionCode::kFailed, std::move(msg));
    }

    // 成功时返回全部行，建表和无 RETURNING 的删除正常返回空向量。
    return rows;
  }

 private:
  // 为预编译句柄指定 SQLite 的释放方式。
  struct Deleter {
    // 语句离开作用域时调用 finalize，调用者不会收到该清理操作的返回码。
    void operator()(sqlite3_stmt *stmt) { sqlite3_finalize(stmt); }
  };
  // 仅借用连接指针，持有语句不会延长数据库对象的寿命。
  sqlite3 *db_ = nullptr;
  // 独占语句句柄，移动后由接收方负责最终释放。
  std::unique_ptr<sqlite3_stmt, Deleter> stmt_;
};

// 管理 SQLite 连接，建表时通过 shared_from_this 让表保留数据库实例。
class SQLite3 : public Database, public std::enable_shared_from_this<SQLite3> {
 public:
  // 按配置路径打开或创建数据库文件，向执行器返回共享实例。
  static Result<std::shared_ptr<SQLite3>> open(const DatabaseConfig &config) {
    // 先用裸指针接收 SQLite 的连接句柄，成功后再转入成员。
    sqlite3 *db = nullptr;
    // 将文件路径交给 SQLite，作业表和文件表随后共用此连接。
    int rc = sqlite3_open(config.path().c_str(), &db);
    // 打开失败时 SQLite 仍可能返回非空句柄，此分支未将它交给关闭逻辑。
    if (rc != SQLITE_OK) {
      // 在返回前从打开操作的输出句柄获取错误详情。
      auto msg = fmt::format("sqlite open error: {}", sqlite3_errmsg(db));
      // 初始化在此失败，后续建表不会执行。
      return makeError(TransactionCode::kFailed, std::move(msg));
    }
    // 用共享指针创建实例，使后续建表能取得自身的共享引用。
    auto ret = std::make_shared<SQLite3>();
    // 将成功打开的连接交给带关闭函数的独占指针。
    ret->db_.reset(db);
    // 把已接管连接的数据库交给上层工厂。
    return ret;
  }

  // 按表名和两个建表选项执行建表，返回保留当前连接的底层表。
  Result<std::unique_ptr<InnerTable>> openInnerTable(const std::string &tableName,
                                                     bool create_if_missing,
                                                     bool temporary_table) final;

  // 向语句对象借出当前连接，表操作须在连接仍有效时完成并释放语句。
  Result<SQLite3Statement> prepare(std::string_view sql) { return SQLite3Statement::prepare(db_.get(), sql); }

 private:
  // 为数据库连接设置区别于语句句柄的关闭方式。
  struct Deleter {
    // 销毁连接时调用 close，此处不检查仍有语句未释放等关闭错误。
    void operator()(sqlite3 *db) { sqlite3_close(db); }
  };
  // 只有数据库对象拥有原始连接，各表通过共享数据库间接使用它。
  std::unique_ptr<sqlite3, Deleter> db_;
};

// 把迁移记录的读写转换成 SQLite 语句，每次调用单独准备并释放语句。
class SQLite3Table : public InnerTable {
 public:
  // 复制表名并接管数据库共享引用，保持临时表所在连接有效。
  SQLite3Table(const std::string &tableName, std::shared_ptr<SQLite3> sqlite3)
      // 表名来自存储配置，后续直接嵌入 SQL。
      : tableName_(tableName),
        // 共享数据库对象，避免表在后续操作中使用已关闭的连接。
        sqlite3_(std::move(sqlite3)) {}

  // 插入对象正文并取得新主键，供 Table 回填调用者的对象。
  Result<int64_t> insert(const std::string &data) final {
    // json($1) 保留插入前的 id，恢复记录的正文可能仍含旧编号，读取时以新生成的主键列为准。
    auto sql = fmt::format("INSERT INTO {} (data) VALUES (json($1)) RETURNING id, data;", tableName_);
    // 先在表所属连接上准备插入语句，失败时不再绑定正文。
    CHECK_RESULT(stmt, sqlite3_->prepare(sql));
    // 将完整 JSON 绑定到首个参数，data 在本次调用内保持有效。
    RETURN_ON_ERROR(stmt.bind(1, data));
    // 读完 RETURNING 并确认语句结束，再检查结果行数。
    CHECK_RESULT(rows, stmt.exec());
    // 单条插入必须返回一行，否则无法确定应回填的主键。
    if (rows.size() != 1) {
      auto msg = fmt::format("sqlite3 insert return valid: row {}", rows.size());
      // 执行已结束，行数校验失败只返回错误，没有额外回滚步骤。
      return makeError(TransactionCode::kFailed, std::move(msg));
    }
    // 提取唯一结果的主键列，忽略随行返回的正文。
    return rows.front().first;
  }

  // 按主键替换指定 JSON 路径的值，迁移存储借此写入新的 state。
  Result<Void> update(int64_t id, std::string_view key, const std::string &value) final {
    // 更新 state 时用 json($1) 将文本解析为对象，后续 find 才能按 state 下的 status 和 updateTime 筛选。
    auto sql = fmt::format("UPDATE {} SET data = json_set(data, '$.{}', json($1)) WHERE id = $2 RETURNING id, data;",
                           tableName_,
                           key);
    // 准备带有字段路径和主键条件的语句，失败时不执行更新。
    CHECK_RESULT(stmt, sqlite3_->prepare(sql));
    // 首个参数绑定已序列化的字段值。
    RETURN_ON_ERROR(stmt.bind(1, value));
    // 第二个参数绑定目标主键，绑定失败时释放已绑定正文的语句。
    RETURN_ON_ERROR(stmt.bind(2, id));
    // 推进到语句完成，并取得实际匹配行的返回结果。
    CHECK_RESULT(rows, stmt.exec());
    // 要求恰好命中一行，主键不存在时返回零行也会触发错误。
    if (rows.size() != 1) {
      auto msg = fmt::format("sqlite3 update return valid: row {}", rows.size());
      // 向状态更新方返回行数异常，不自动创建记录。
      return makeError(TransactionCode::kFailed, std::move(msg));
    }
    // 确认目标行已返回，无需把正文再次解析为对象。
    return Void{};
  }

  // 按主键执行删除，调用者只获知语句是否成功结束。
  Result<Void> remove(int64_t id) final {
    // $2 是命名参数，数字属于名称，整条语句只有这一个参数。
    auto sql = fmt::format("DELETE FROM {} WHERE id = $2;", tableName_);
    CHECK_RESULT(stmt, sqlite3_->prepare(sql));
    // 唯一参数占第一个槽位，因此用序号一绑定待删除的主键。
    RETURN_ON_ERROR(stmt.bind(1, id));
    // 只检查执行是否正常结束，不读取实际删除行数。
    RETURN_ON_ERROR(stmt.exec());
    // 没有匹配记录时同样返回成功。
    return Void{};
  }

  // 返回满足迁移存储筛选条件的主键与正文，保留指定排序。
  Result<std::vector<std::pair<int64_t, std::string>>> query(const std::string &filter,
                                                             const std::string &orderBy) final {
    // 将过滤和排序片段直接拼入 SQL，选列顺序必须与 exec 的取列顺序一致。
    auto sql = fmt::format("SELECT id, data FROM {} WHERE {} ORDER BY {};", tableName_, filter, orderBy);
    // 在原连接上准备查询，表达式有语法错误时直接返回。
    CHECK_RESULT(stmt, sqlite3_->prepare(sql));
    // 交由通用执行循环收集所有行，执行失败时向上传递错误。
    return stmt.exec();
  }

 private:
  // 保留表名副本，后续生成语句不依赖配置字符串的寿命。
  std::string tableName_;
  // 共享数据库以维持连接寿命，表层没有为各次调用另设互斥锁。
  std::shared_ptr<SQLite3> sqlite3_;
};

// 为作业或文件记录创建 SQLite 表，再构造绑定当前数据库的表对象。
inline Result<std::unique_ptr<InnerTable>> SQLite3::openInnerTable(const std::string &tableName,
                                                                   bool create_if_missing,
                                                                   bool temporary_table) {
  // 让 SQLite 分配自增整数主键，迁移对象的序列化内容存入 data 列。
  auto sql = fmt::format("CREATE {} TABLE {} {} (id INTEGER PRIMARY KEY AUTOINCREMENT, data JSON);",
                         // 请求临时表时限定在当前连接中使用。
                         temporary_table ? "TEMPORARY" : "",
                         // 此选项只决定是否忽略同名表已存在的情况，两种取值都执行 CREATE。
                         create_if_missing ? "IF NOT EXISTS" : "",
                         tableName);
  // 在当前连接准备建表语句，失败时不生成表对象。
  CHECK_RESULT(stmt, prepare(sql));
  // 建表语句必须推进到 SQLITE_DONE，执行错误直接返回给初始化路径。
  RETURN_ON_ERROR(stmt.exec());
  // 把当前数据库的共享引用交给表，使后续读写沿用建表连接。
  return std::make_unique<SQLite3Table>(tableName, shared_from_this());
}

}  // namespace hf3fs::sql
