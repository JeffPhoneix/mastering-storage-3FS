#pragma once

#include <limits>
#include <span>

#include "TypedStore.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/EnumFormat.h"
#include "fbs/migration/SerdeService.h"
#include "sql/Database.h"

namespace hf3fs::migration {

// 按作业编号保存请求和执行进度，供执行器轮询及复制、清理任务回写。
class JobStore : public TypedStore<JobId, JobInfo> {
 public:
  // 该表达式按请求优先级降序、行号升序排列，须显式传给查询才生效。
  const std::string kDefaultOrder = "data->'req'->>'priority' desc, id";

 public:
  // 沿用基类构造函数接收共享数据库和作业表句柄。
  using TypedStore::TypedStore;

  // 执行器初始化时先打开作业表，失败则不再打开文件表。
  static Result<std::unique_ptr<JobStore>> open(std::shared_ptr<sql::Database> &db, const TypedStoreConfig &config) {
    // 用作业表配置创建或复用表，后端报错时直接向初始化调用方返回错误。
    CHECK_RESULT(table,
                 db->openTable<JobInfo>(config.table_name(), config.create_if_missing(), config.temporary_table()));
    // 将表移交给执行器独占的存储对象，任务启动后只借用该对象。
    return std::make_unique<JobStore>(db, std::move(table));
  }

  // get jobs with cmd and status filters.
  // 执行器先查停止请求再查启动请求，两次查询分别指定可处理的作业状态。
  Result<std::vector<JobInfo>> find(std::span<Command> cmds,
                                    std::span<JobStatus> statuses,
                                    const std::string &orderBy = "") {
    // 收集本次轮询提供的条件，命令和状态分别取自请求及执行进度。
    std::vector<std::string> exprs;

    // 命令列表为空时不限制请求类型。
    if (!cmds.empty()) {
      // 用命令枚举名匹配请求中的 cmd，列表内任一命令命中即可。
      exprs.push_back(fmt::format("data->'req'->>'cmd' IN ('{}')", fmt::join(cmds, "', '")));
    }

    // 状态列表为空时保留所有执行阶段的作业。
    if (!statuses.empty()) {
      // 按当前状态筛选，例如停止请求只选 Running 或 Pending 的作业。
      exprs.push_back(fmt::format("data->'state'->>'status' IN ('{}')", fmt::join(statuses, "', '")));
    }

    // 两组条件同时提供时必须都满足，若两组均为空则产生空串，后端仍会拼接 WHERE。
    std::string filter = fmt::to_string(fmt::join(exprs, " AND "));
    // 执行器省略排序参数时各组按行号返回，查询失败会使本轮在安排下次轮询前退出。
    return query(filter, orderBy);
  }

  // update job state.
  // 执行器和两个任务都按值传入作业快照，调用方负责先修改状态、扫描位置或统计值。
  Result<Void> updateState(JobInfo info) {
    // 仅刷新待写副本的更新时间，调用方持有的作业对象不会同步得到这个时间。
    info.state.updateTime = UtcClock::now();
    // 按作业编号替换整个 state 并保留 req，未校验旧版本，并发写入的快照可能覆盖彼此的进度。
    return table_.update<&JobInfo::state>(info);
  }
};

}  // namespace hf3fs::migration
