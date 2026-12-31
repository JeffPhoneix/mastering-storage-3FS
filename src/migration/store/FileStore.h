#pragma once

#include <limits>
#include <span>

#include "TypedStore.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/EnumFormat.h"
#include "fbs/migration/SerdeService.h"
#include "sql/Database.h"

namespace hf3fs::migration {

// 以同步记录编号区分各行，同一作业的文件通过 jobId 归组，更新时使用行号而非 inode 编号。
class FileStore : public TypedStore<FileSyncId, FileInSync> {
 public:
  // 显式选用此表达式才会按作业、文件状态和行号分组排序。
  const std::string kDefaultOrder = "data->>'jobId', data->'state'->>'status', id";

 public:
  // 复用基类构造函数保存数据库引用并接管文件表。
  using TypedStore::TypedStore;

  // 执行器打开作业表后，在同一数据库上按独立配置打开文件同步表。
  static Result<std::unique_ptr<FileStore>> open(std::shared_ptr<sql::Database> &db, const TypedStoreConfig &config) {
    // 按表名和建表选项取得能读写 FileInSync 的表，失败时向执行器返回后端错误。
    CHECK_RESULT(table,
                 db->openTable<FileInSync>(config.table_name(), config.create_if_missing(), config.temporary_table()));
    // 执行器独占返回的文件存储对象，复制和清理任务共享其引用。
    return std::make_unique<FileStore>(db, std::move(table));
  }

  // get syncing files of a migration job.
  // 复制任务查询可接续的记录，清理任务还会指定过渡期对应的时间上限。
  Result<std::vector<FileInSync>> find(const JobId &jobId,
                                       std::span<FileStatus> statuses,
                                       const UtcTime &maxUpdateTime = UtcTime{},
                                       const std::string &orderBy = "") {
    // 始终限定所属作业，将强类型作业编号转成数值写入筛选条件。
    std::vector<std::string> exprs = {fmt::format("data->>'jobId' = {}", jobId.toUnderType())};

    // 状态列表为空时查询该作业下所有符合时间条件的文件。
    if (!statuses.empty()) {
      // 按枚举名匹配任一状态，复制任务传入 Pending、Copying 和 CopyFailed。
      exprs.push_back(fmt::format("data->'state'->>'status' IN ('{}')", fmt::join(statuses, "', '")));
    }

    // 默认时间表示不限更新时刻，清理任务则传入当前时刻减去过渡秒数。
    if (maxUpdateTime != UtcTime{}) {
      // 按文本严格比较更新时间，上限格式化到秒，清理任务还会从结果中挑出已过期的 Copied 行。
      exprs.push_back(fmt::format("data->'state'->>'updateTime' < '{}'", maxUpdateTime));
    }

    // 用 AND 连接作业、状态和时间约束，至少保留作业编号条件。
    std::string filter = fmt::to_string(fmt::join(exprs, " AND "));
    // 按指定顺序返回匹配记录，未指定时按行号排列，查询错误交给相应任务提前返回。
    return query(filter, orderBy);
  }

  // 复制和清理任务在调用前设置文件状态，按值传入以便单独标记本次写入时间。
  Result<Void> updateState(FileInSync file) {
    // 给待写副本打上时间戳，后续清理查询据此判断复制完成后是否已过等待期。
    file.state.updateTime = UtcClock::now();
    // 按同步记录编号替换整个 state，保留路径和长度等字段，后端更新行数不为一时返回错误。
    return table_.update<&FileInSync::state>(file);
  }
};

}  // namespace hf3fs::migration
