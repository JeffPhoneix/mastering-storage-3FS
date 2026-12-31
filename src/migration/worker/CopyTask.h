#pragma once

#include <folly/executors/CPUThreadPoolExecutor.h>

#include "Task.h"
#include "client/meta/MetaClient.h"
#include "client/meta/RecursiveDirectoryIterator.h"
#include "fbs/migration/SerdeService.h"
#include "migration/store/JobStore.h"

namespace hf3fs::migration {

// 负责发现符合条件的文件，复制数据并请求元数据服务切换布局。
class CopyTask : public Task {
 public:
  // 沿用基类构造参数，和清理任务共享作业进度。
  using Task::Task;

  // 启动时一次取回 Pending、Copying 和 CopyFailed，首批有空位才从目录补入新文件。
  CoTryTask<Void> run() override;

 private:
  // 单文件协程按 inode 现状决定是否复制，已切换到 STALE 也向批次返回成功。
  CoTryTask<Void> copy(FileInSync fileInSync);

  // 批量接口借用文件数组，按输入顺序汇总结果并写回文件库。
  CoTryTask<Void> copy(std::vector<FileInSync> &filesInSync);
};

}  // namespace hf3fs::migration
