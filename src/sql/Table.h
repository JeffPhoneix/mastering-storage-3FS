#pragma once

#include "common/serde/Serde.h"
#include "common/utils/Result.h"

namespace hf3fs::sql {

// 两个数据库后端在这一层统一使用独立的整数主键和 JSON 正文。
class InnerTable {
 public:
  // 上层持有基类指针，销毁时需要释放具体表持有的连接引用。
  virtual ~InnerTable() = default;

  // insert a new row(id, data).
  // 接收序列化后的记录，成功时返回数据库生成的主键。
  virtual Result<int64_t> insert(const std::string &data) = 0;

  // update data[key] = value.
  // 按 id 查找行，用已编码的 JSON 值替换 key 指定的字段，未命中时返回错误。
  virtual Result<Void> update(int64_t id, std::string_view key, const std::string &value) = 0;

  // remove a row by id.
  // 按主键删除，两种实现都不要求实际删到一行。
  virtual Result<Void> remove(int64_t id) = 0;

  // query with filter.
  // 调用方提供 WHERE 条件和排序表达式，后端按查询顺序返回主键与正文。
  virtual Result<std::vector<std::pair<int64_t, std::string>>> query(const std::string &filter,
                                                                     const std::string &orderBy) = 0;
};

// 模板约束只检查 JSON 输出调用，查询还要求能默认构造对象、解析正文并从整数主键构造 id。
template <serde::SerializableToJson T>
class Table {
 public:
  // 接管具体后端创建的表，后续操作都沿用该表绑定的连接。
  Table(std::unique_ptr<InnerTable> inner)
      : inner_(std::move(inner)) {}

  // 将新主键写回传入对象，TypedStore 单条插入传副本，批量插入逐个传原对象。
  Result<Void> insert(T &obj) {
    // 先把完整对象编码为可读模式的 JSON，后端插入失败时保留对象原有的 id。
    CHECK_RESULT(id, inner_->insert(serde::toJsonString(obj)));
    // CopyTask 重新插入恢复记录时也会得到新 FileSyncId，后续状态更新指向新行，旧行仍在。
    obj.id = decltype(obj.id){id};
    // 单条作业插入则由 JobExecutor::submit 从返回的副本中取出 JobId 组装回执。
    return Void{};
  }

  // 由编译期成员指针选择更新范围，两个迁移存储都用它替换整个 state。
  template <auto FIELD>
  Result<Void> update(const T &obj) {
    // 成员名决定 JSON 路径，两个后端都只按主键匹配，后写入的作业快照会覆盖整份 state。
    return inner_->update(obj.id, nameof::nameof_member<FIELD>(), serde::toJsonString(obj.*FIELD));
  }

  // 将底层整数主键交给后端，直接向上传递删除结果。
  Result<Void> remove(int64_t id) { return inner_->remove(id); }

  // 省略筛选参数才使用 true，显式传入空串会让两个后端都生成缺少条件的 WHERE 子句。
  Result<std::vector<T>> query(const std::string &filter = "true", const std::string &orderBy = "id") {
    // TypedStore 已把空排序参数换成 id，作业轮询和文件恢复默认都按主键升序取回全部匹配行。
    CHECK_RESULT(rows, inner_->query(filter, orderBy));
    XLOGF(DBG5, "Processed query with filter '{}', order by '{}', got {} rows", filter, orderBy, rows.size());

    // 在局部容器中积累完整对象，避免向调用者交付部分解析结果。
    std::vector<T> objs;
    // 每行对应一个对象，按后端返回的行数预留空间。
    objs.reserve(rows.size());
    // 依次还原记录，保留数据库按 orderBy 排出的顺序。
    for (auto &row : rows) {
      // 为当前行单独构造对象，避免沿用上一行的字段值。
      T obj;
      // 先按可读模式解析正文，若其中的 id 无法解码，也会在主键列覆盖它之前报错。
      auto result = serde::fromJsonString(obj, row.second);
      // 任一行解析失败都终止本次查询，已转换的对象随局部容器释放。
      if (result.hasError()) {
        // 把无法还原的原始正文放入错误消息。
        auto msg = fmt::format("sql parse json failed: {}", row.second);
        // 向迁移存储层返回统一的事务失败码，替代反序列化错误。
        return makeError(TransactionCode::kFailed, std::move(msg));
      }
      // 以主键列为准，覆盖 SQLite 正文中的旧 id 或补上 PostgreSQL 移除的 id。
      obj.id = decltype(obj.id){row.first};
      // 主键和正文都已就绪，再把该对象移入结果集。
      objs.push_back(std::move(obj));
    }
    // 全部行转换成功后一次返回，未命中时得到空向量。
    return objs;
  }

 private:
  // 独占后端表对象，连接的共享引用由具体表维护。
  std::unique_ptr<InnerTable> inner_;
};

}  // namespace hf3fs::sql
