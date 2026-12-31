#pragma once

#include <folly/executors/CPUThreadPoolExecutor.h>

#include "Task.h"
#include "client/meta/MetaClient.h"
#include "fbs/migration/SerdeService.h"
#include "migration/store/JobStore.h"

namespace hf3fs::migration {

// 等待过渡期结束，核对新旧布局后请求解除旧布局引用。
class CleanupTask : public Task {
 public:
  // 复用基类注入的客户端、路由和作业记录。
  using Task::Task;

  // 无合格文件时按计数决定是否写入 Succeeded，不等待复制任务的 Future 就绪。
  CoTryTask<Void> run() override;

 private:
  // 仅在副布局存在且为 STALE、两端累计校验值相等时请求移除副布局。
  CoTryTask<Void> clean(FileInSync &fileInSync);

  // 等待本批单文件操作结束后逐项更新清理统计和文件状态。
  CoTryTask<Void> clean(std::vector<FileInSync> &filesInSync);
};

}  // namespace hf3fs::migration
