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
  // 显式传入才按优先级降序、主键升序排列，execLoop 的两次查询都未指定此排序。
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
  // execLoop 先查停止请求再查启动请求，两次查询都成功后才按拼接顺序处理作业。
  Result<std::vector<JobInfo>> find(std::span<Command> cmds,
                                    std::span<JobStatus> statuses,
                                    const std::string &orderBy = "") {
    // 收集本次轮询提供的条件，命令和状态分别取自请求及执行进度。
    std::vector<std::string> exprs;

    // 命令列表为空时不限制请求类型。
    if (!cmds.empty()) {
      // 请求的 cmd 匹配列表中任一枚举名即可，执行器每次只传 Stop 或 Start。
      exprs.push_back(fmt::format("data->'req'->>'cmd' IN ('{}')", fmt::join(cmds, "', '")));
    }

    // 状态列表为空时保留所有执行阶段的作业。
    if (!statuses.empty()) {
      // Stop 只查 Running 和 Pending，Start 除这两种状态外还查 Stopped 和 New。
      exprs.push_back(fmt::format("data->'state'->>'status' IN ('{}')", fmt::join(statuses, "', '")));
    }

    // 两组条件同时提供时必须都满足，若两组均为空则产生空串，后端仍会拼接 WHERE。
    std::string filter = fmt::to_string(fmt::join(exprs, " AND "));
    // execLoop 默认在组内按主键升序处理，任一查询失败都会在安排下次轮询前退出。
    return query(filter, orderBy);
  }

  // update job state.
  // 复制和清理任务共用运行表中的 JobInfo，调用时按值复制整份作业，存储层不为取快照加锁。
  Result<Void> updateState(JobInfo info) {
    // 只刷新传入副本的时间，stopJob 改的是运行表中的状态，传来的查询结果仍带原状态。
    info.state.updateTime = UtcClock::now();
    // 按主键替换整个 state 并保留 req，未校验旧状态，较晚写入的快照可能覆盖另一任务的进度。
    return table_.update<&JobInfo::state>(info);
  }
};

}  // namespace hf3fs::migration
