#include "CleanupTask.h"

#include <boost/core/ignore_unused.hpp>

namespace hf3fs::migration {

// 按文件记录重新确认布局，只有两端累计校验值一致才请求移除副布局。
CoTryTask<Void> CleanupTask::clean(FileInSync &fileInSync) {
  // get latest inode with file secondary layout

  // 用记录中的 inode 号直接查询，不拼接路径也不跟随末级符号链接。
  auto inodeRes = co_await metaClient_.stat(userInfo_, fileInSync.inodeId, std::nullopt, false);
  // 无法确认当前布局时停止清理该文件。
  CO_RETURN_AND_LOG_ON_ERROR(inodeRes);

  // 保留同一次查询的快照供两次异步列块使用。
  const auto inode = *inodeRes;
  // 文件中的主副布局此时应已由完成迁移操作交换。
  const auto &file = inode.asFile();

  // 只有仍存在且标记为过期的副布局才是本次清理对象。
  if (file.secondaryLayoutStatus != meta::SecondaryLayoutStatus::STALE || !file.secondaryLayout) {
    XLOGF(ERR, "File {} has unexpected secondary layout status: {}", fileInSync, file.secondaryLayoutStatus);
    // 即使旧布局已被移除，此处也按布局无效返回。
    co_return makeError(MetaCode::kInvalidFileLayout);
  }

  // list source chunks on all chains

  // 默认列举当前主布局，此时它承载复制后的新数据。
  auto listChunksRes = co_await listChunks(inode);
  // 主布局有链查询失败时不再检查旧布局。
  CO_RETURN_AND_LOG_ON_ERROR(listChunksRes);
  // 借用查询结果，下一次列举会覆盖这份结果。
  auto &srcChunks = *listChunksRes;
  // 先按块序合并新数据的校验值，保留独立副本用于比较。
  auto srcChunkChecksum = computeChecksum(srcChunks);

  // list destination chunks on all chains

  // 显式选择过期副布局，按旧版本块键查询原始数据。
  listChunksRes = co_await listChunks(inode, meta::LayoutType::SECONDARY);
  // 旧布局列块报错时不发送移除请求。
  CO_RETURN_AND_LOG_ON_ERROR(listChunksRes);
  // 取得旧布局的实际块集合，块数可以与新布局不同。
  auto &dstChunks = *listChunksRes;
  // 按旧块各自的实际长度合并校验值。
  auto dstChunkChecksum = computeChecksum(dstChunks);

  // 只比较累计校验值，不要求两套布局逐块对应。
  if (srcChunkChecksum != dstChunkChecksum) {
    XLOGF(ERR,
          "Checksums of src/dst chunks of file {} not equal: {} != {}",
          fileInSync,
          srcChunkChecksum,
          dstChunkChecksum);
    // 数据核对未通过时保留旧布局引用并上报校验错误。
    co_return makeError(StorageClientCode::kChecksumMismatch);
  }

  XLOGF(INFO, "Verified checksums of src/dst chunks of file {}: {}", fileInSync, dstChunkChecksum);

  // 元数据服务复查过期状态后清空副布局并存回 inode，此调用不直接删除物理块。
  auto removeLayoutRes = co_await metaClient_.removeSecondLayout(userInfo_, fileInSync.inodeId);
  // 远端报错时将该文件交给批次记为清理失败。
  CO_RETURN_AND_LOG_ON_ERROR(removeLayoutRes);

  XLOGF(INFO, "Remove second layout of file: {}", fileInSync);
  // 批次稍后才写入 Cleaned，若写库失败，再次清理时副布局可能已经不存在。
  co_return Void{};
}

// 批量清理借用输入数组，在所有单文件协程结束后汇总状态。
CoTryTask<Void> CleanupTask::clean(std::vector<FileInSync> &filesInSync) {
  // 按文件顺序保存异步句柄，逐项结果包含异常或业务返回值。
  std::vector<folly::SemiFuture<Result<Void>>> tasks;
  // 本批每个文件都会对应一个结果位置。
  tasks.reserve(filesInSync.size());

  // 遍历已通过状态和时间筛选的文件。
  for (auto &fileInSync : filesInSync) {
    // 单文件协程引用数组元素，汇合前不得使这些引用失效。
    tasks.push_back(clean(fileInSync).semi());
  }

  // 等待整批清理操作结束，之后才按容错策略处理失败。
  auto cleanRes = co_await folly::collectAll(std::move(tasks));

  // 按原顺序写回结果，避免把完成顺序误作输入顺序。
  for (size_t fileIdx = 0; fileIdx < filesInSync.size(); fileIdx++) {
    // 在批次原记录上修改状态，保留文件表主键。
    auto &fileInSync = filesInSync.at(fileIdx);
    // 使用相同下标取得该文件的异步结果。
    const auto &res = cleanRes.at(fileIdx);

    // 协程异常时不能解引用内层 Result。
    if (res.hasException()) {
      XLOGF(ERR, "Failed to clean source chunks of file {}, error: {}", fileInSync, res.exception().what());
      // doneClean 将抛出异常的文件也计入已处理数。
      job_.state.numFailedCleanups++;
      // 记录失败状态，后续选批只接纳已复制状态。
      fileInSync.state.status = FileStatus::CleanFailed;
    // 协程正常返回时还需检查校验和元数据操作是否成功。
    } else if (res->hasError()) {
      XLOGF(ERR, "Failed to clean source chunks of file {}, error: {}", fileInSync, res->error());
      // 清理业务失败与异常计入同一计数。
      job_.state.numFailedCleanups++;
      // 将失败写入当前记录，避免误记为已移除布局。
      fileInSync.state.status = FileStatus::CleanFailed;
    } else {
      // 成功清理一个文件，推进作业清理计数。
      job_.state.numFilesCleaned++;
      // 按扫描时的文件长度计量，不代表实际释放的存储空间。
      job_.state.bytesOfFilesCleaned += fileInSync.length;
      // 标记已清理，使后续候选查询排除该记录。
      fileInSync.state.status = FileStatus::Cleaned;
    }

    // 按文件主键写回本次结果，文件库同时更新状态时间。
    auto updateRes = fileStore_.updateState(fileInSync);
    // 文件库失败时直接退出，已执行的布局移除不会回滚。
    CO_RETURN_AND_LOG_ON_ERROR(updateRes);

    // 未开启容错时，首个未清理成功的结果会截断后续记账。
    if (fileInSync.state.status != FileStatus::Cleaned && !job_.req.continueOnErr) {
      // 批次返回通用 I/O 错误，其余单文件操作此时已经结束。
      co_return makeError(StatusCode::kIOError);
    }
  }

  // 容错开启时，失败项可随整批正常返回并参与作业统计。
  co_return Void{};
}

// 轮询已度过过渡期的文件，满足两组完成计数后写回作业终态。
CoTryTask<Void> CleanupTask::run() {
  XLOGF(CRITICAL, "Running cleanup task for job: {}, transition interval: {} secs", job_, job_.req.transitionSecs);

  // 每轮重新计算时间界限，让等待中的记录逐渐进入候选集。
  for (int loop = 1;; loop++) {
    // 查询同时覆盖复制成功和清理失败记录，下面还会收窄范围。
    std::array status{FileStatus::Copied, FileStatus::CleanFailed};
    // 过渡期从文件库写入 Copied 的时间算起，单位为秒，起点可能晚于布局交换。
    const auto maxUpdateTime = UtcClock::now() - std::chrono::seconds(job_.req.transitionSecs);

    // 文件库按作业和状态筛选，并用格式化的时间文本作排他上界。
    auto filesInSync = fileStore_.find(job_.id, status, maxUpdateTime);
    // 查询出错时退出清理协程，不把失败当作空批次。
    CO_RETURN_AND_LOG_ON_ERROR(filesInSync);

    // 为本轮实际要清理的记录保留独立副本。
    std::vector<FileInSync> filesToClean;

    // 顺序检查候选记录，入选数达到作业并发上限即停止。
    for (size_t fileIdx = 0; fileIdx < filesInSync->size() && filesToClean.size() < job_.req.concurrency; fileIdx++) {
      // 先只读检查候选项，避免改变查询返回的状态。
      const auto &fileInSync = filesInSync->at(fileIdx);
      // 只接纳严格早于上界的已复制项，查出的清理失败项不会在此重试。
      if (fileInSync.state.status == FileStatus::Copied && fileInSync.state.updateTime < maxUpdateTime) {
        // 批次只修改这份副本，入选时还未向文件库登记清理中的状态。
        filesToClean.push_back(fileInSync);
      }
    }

    XLOGF(INFO, "Current state of job {}: {}", job_, job_.state);

    // 本轮没有合格文件时，可能尚在复制或仍需等待过渡期。
    if (filesToClean.empty()) {
      // 发现数和复制成功数都须为正，分别等于复制和清理各自的成功数与失败数之和。
      if (job_.state.doneCopy() && job_.state.doneClean()) {
        XLOGF(CRITICAL, "Cleaned source chunks of files in '{}': {}", job_.req.path, job_.state);
        // 用当前时间记录清理方判定作业结束的时刻。
        job_.state.finishTime = UtcClock::now();
        // 此处不检查目录是否遍历完，批次间计数暂时相等或含失败项时也可能标为成功。
        job_.state.status = JobStatus::Succeeded;
        // 将结束时间、状态及累计进度一起写回作业表。
        auto updateRes = jobStore_.updateState(job_);
        // 写库失败时内存已标为成功，协程仍返回错误。
        CO_RETURN_AND_LOG_ON_ERROR(updateRes);
        // 正常结束清理循环，执行器可观察到任务就绪。
        co_return Void{};
      } else {
        // 全部复制失败时成功数为零，doneClean 始终不成立，若计数不变就会每十秒再查一次。
        co_await folly::futures::sleep(std::chrono::seconds{10});
        // 醒来后重新读取文件状态并计算过渡期上界。
        continue;
      }
    }

    XLOGF(INFO,
          "#{} Start to clean source chunks of {} files in '{}': '{}' ... '{}'",
          loop,
          filesToClean.size(),
          job_.req.path,
          filesToClean.front().relativePath,
          filesToClean.back().relativePath);

    // 等待本批移除布局并完成逐文件记账。
    auto cleanRes = co_await clean(filesToClean);
    // 批次失败直接结束协程，跳过随后的作业统计写回。
    CO_RETURN_AND_LOG_ON_ERROR(cleanRes);

    // 保存本批清理进度，复制协程也会写入同一作业的整份状态。
    auto updateRes = jobStore_.updateState(job_);
    // 写回失败不会撤销文件表中的清理结果。
    CO_RETURN_AND_LOG_ON_ERROR(updateRes);

    XLOGF(INFO, "#{} Finished cleaning source chunks of {} files in '{}'", loop, filesToClean.size(), job_.req.path);
  }

  co_return Void{};
}

}  // namespace hf3fs::migration
