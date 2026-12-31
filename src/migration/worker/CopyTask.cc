#include "CopyTask.h"

#include <boost/core/ignore_unused.hpp>

namespace hf3fs::migration {

// 单文件协程按记录中的 inode 迁移，文件库状态留给外层批次更新。
CoTryTask<Void> CopyTask::copy(FileInSync fileInSync) {
  // add file secondary layout (could fail if already exists)

  XLOGF(INFO, "Start migration of file: {}", fileInSync);

  // 用目标链表、每块字节数和条带宽度构造空布局，具体链由元数据服务分配。
  const auto dstLayout = meta::Layout::newEmpty(job_.req.dstTableId, job_.req.chunkSize, job_.req.stripeSize);
  // 请求创建迁移中的副布局，服务端会检查写权限、已有布局和写会话。
  auto startRes = co_await metaClient_.startMigration(userInfo_, fileInSync.inodeId, dstLayout);
  // 即使启动报错也继续查 inode，后续按现有布局处理，不核对它是否符合本次目标参数。
  XLOGF_IF(WARN, !startRes, "Cannot start migration of file {}, error: {}", fileInSync, startRes.error());

  // get latest inode with file secondary layout

  // 直接按 inode 号查询，不附加路径也不跟随末级符号链接。
  auto inodeRes = co_await metaClient_.stat(userInfo_, fileInSync.inodeId, std::nullopt, false);
  // 无法确认布局现状时不生成任何复制请求。
  CO_RETURN_AND_LOG_ON_ERROR(inodeRes);

  // 保留此次查询快照，后面用同一 inode 解析两套布局。
  const auto inode = *inodeRes;
  // 按查询所得文件长度和布局拆块，不沿用目录扫描时记录的长度。
  const auto file = inode.asFile();

  // 副布局已过期表示主副布局已交换，此分支假定副布局存在。
  if (file.secondaryLayoutStatus == meta::SecondaryLayoutStatus::STALE) {
    XLOGF(WARN, "File {} has already been copied to {}, skipping", fileInSync, file.secondaryLayout->tableId);
    // 将已切换的文件作为成功返回，跳过数据复制和再次切换。
    co_return Void{};
  // 除已切换外，仅允许在迁移进行中写副布局。
  } else if (file.secondaryLayoutStatus != meta::SecondaryLayoutStatus::MIGRATING) {
    XLOGF(ERR, "File {} has unexpected secondary layout status: {}", fileInSync, file.secondaryLayoutStatus);
    // 即使先前启动出错，此处返回的也是当前布局错误。
    co_return makeError(MetaCode::kInvalidFileLayout);
  // 状态已进入迁移但缺少目标布局时无法确定目标链和块大小。
  } else if (!file.secondaryLayout) {
    XLOGF(ERR, "File {} has no secondary layout, status: {}", fileInSync, file.secondaryLayoutStatus);
    // 在解引用目标布局前中止该文件。
    co_return makeError(MetaCode::kInvalidFileLayout);
  }

  // 主副布局使用同一张链表也可继续，块键仍由各自的布局版本区分。
  if (file.layout.tableId == file.secondaryLayout->tableId) {
    XLOGF(WARN,
          "Primary and secondary layouts of file {} on the same chain table: {}",
          fileInSync,
          file.layout.tableId);
  }

  // list source chunks on all chains

  // 切换前主布局保存源数据，按它列举实际存在的块。
  auto listChunksRes = co_await listChunks(inode);
  // 任一链查询失败都不能建立源块版本基准。
  CO_RETURN_AND_LOG_ON_ERROR(listChunksRes);
  // 借用查询结果做块号查找，重新赋值查询结果前完成所有源端访问。
  auto &srcChunks = *listChunksRes;
  // 提前保存源校验值，稍后目标查询会复用结果变量。
  auto srcChunkChecksum = computeChecksum(srcChunks);

  XLOGF(INFO, "Found {} src chunks of file {} with checksum: {}", srcChunks.size(), fileInSync, srcChunkChecksum);

  // generate source chain ids and chunk ids

  XLOGF(INFO,
        "Generating src/dst chunks of file {}: from {} to {}",
        fileInSync,
        file.layout.tableId,
        file.secondaryLayout->tableId);

  // 按逻辑块序号保存链号，同一链可以出现多次。
  std::vector<flat::ChainId> srcChainIds;
  // 与链号数组同下标保存块键，未列出的稀疏块也占一个位置。
  std::vector<storage::ChunkId> srcChunkIds;

  // 每轮定位一个源块，步长为主布局规定的块容量。
  for (uint64_t offset = 0; offset < file.length; offset += file.layout.chunkSize) {
    // 根据源条带和任务持有的路由确定读取链。
    auto chainId = file.getChainId(inode, offset, *routingInfo_, meta::LayoutType::PRIMARY);
    // 用当前主布局版本生成源块标识。
    auto chunkId = file.getChunkId(inode.id, offset, meta::LayoutType::PRIMARY);
    // 找不到源链时放弃整份复制计划。
    CO_RETURN_AND_LOG_ON_ERROR(chainId);
    // 块号无法编码时不向两个并行数组追加元素。
    CO_RETURN_AND_LOG_ON_ERROR(chunkId);
    // 记录该块的读取位置，供后续切片复用。
    srcChainIds.push_back(*chainId);
    // 将元数据块键打包成列块结果使用的存储标识。
    srcChunkIds.push_back(storage::ChunkId(chunkId->pack()));
  }

  // generate copy IOs

  // 源块容量决定何时切换到下一个源块。
  const uint32_t srcChunkSize = file.layout.chunkSize;
  // 目标块容量独立决定何时封装一个写请求。
  const uint32_t dstChunkSize = file.secondaryLayout->chunkSize;
  // 当前切片的源链号随源块序号一起变化。
  flat::ChainId srcChainId;
  // 当前源块标识也用作元数据表的查找键。
  storage::ChunkId srcChunkId;
  // 本轮使用的更新版本和数据长度来自列块结果或缺块占位值。
  storage::ChunkMeta srcChunkMeta;
  // 从第零个逻辑源块开始消费两张定位表。
  uint32_t srcChunkIdx = 0;
  // 记录当前源块内下一段的起始字节。
  uint32_t srcChunkOff = 0;
  // 累计当前目标块已覆盖的逻辑字节数。
  uint32_t dstChunkOff = 0;
  // 文件级字节游标同时用于判断尾块和定位目标块。
  uint64_t fileOffset = 0;
  // 按文件顺序收集拼成一个目标块所需的源片段。
  std::vector<storage::SourceChunk> sourceChunks;
  // 每个目标块对应一个复制操作，整份文件组装后一次提交。
  std::vector<storage::client::CopyIO> copyIOs;

  // 每轮只走到最近一个源块或目标块边界，允许两端块大小不同。
  while (fileOffset < file.length) {
    // 从同一逻辑下标取出读取链和块键。
    srcChainId = srcChainIds[srcChunkIdx];
    // 跨目标块拆分时可以再次使用同一个源块标识。
    srcChunkId = srcChunkIds[srcChunkIdx];
    // 未列出的块按版本零和整块长度描述，远端读到缺块时按零版本校验并补零。
    srcChunkMeta = srcChunks.count(srcChunkId)
                       ? srcChunks[srcChunkId]
                       : storage::ChunkMeta{.updateVer = storage::ChunkVer{0}, .length = srcChunkSize};

    // 两侧剩余容量中较小者决定游标步长，末轮可能跨过文件尾。
    auto stepSize = std::min(srcChunkSize - srcChunkOff, dstChunkSize - dstChunkOff);
    // 复制长度取步长与块内剩余字节数的较小值，偏移超过实际长度时无符号减法会回绕。
    auto copySize = std::min(stepSize, srcChunkMeta.length - srcChunkOff);
    // 即使当前目标块未填满，到达文件尾也要发出最后一次复制。
    bool lastChunk = fileOffset + stepSize >= file.length;

    // 携带源更新版本、块内偏移和长度，远端读取后会用提交版本核对。
    sourceChunks.push_back(storage::SourceChunk{srcChainId, srcChunkId, srcChunkMeta.updateVer, srcChunkOff, copySize});

    // 源块耗尽或本轮到达文件尾时结束对该块的引用。
    if (srcChunkOff + stepSize == srcChunkSize || lastChunk) {
      // 下一块从字节零开始，末轮也清空偏移以便检查。
      srcChunkOff = 0;
      // 已消费的源块数加一，尾块即使不满也计入。
      srcChunkIdx++;
    } else {
      // 仅到达目标边界时，下一轮继续使用本源块的后半段。
      srcChunkOff += stepSize;
    }

    // 目标块已满或文件结束时，把累计片段封装成一个操作。
    if (dstChunkOff + stepSize == dstChunkSize || lastChunk) {
      // 此时文件游标仍落在当前目标块内，按副布局查写入链。
      auto dstChainId = file.getChainId(inode, fileOffset, *routingInfo_, meta::LayoutType::SECONDARY);
      // 同一字节位置按目标块大小换算序号，并带上副布局版本。
      auto dstChunkId = file.getChunkId(inode.id, fileOffset, meta::LayoutType::SECONDARY);
      // 无法解析写入链时尚未提交已组装的操作。
      CO_RETURN_AND_LOG_ON_ERROR(dstChainId);
      // 目标键无效时整份文件停止组装。
      CO_RETURN_AND_LOG_ON_ERROR(dstChunkId);
      // CopyIO 以各片段的 copySize 之和作为写入长度，dstChunkSize 只表示目标块容量。
      copyIOs.push_back(
          storageClient_.createCopyIO(*dstChainId, storage::ChunkId(dstChunkId->pack()), dstChunkSize, sourceChunks));
      // 创建操作时片段按值传入，清空临时数组不会影响已入队的操作。
      sourceChunks.clear();
      // 下一个目标块重新从零累计。
      dstChunkOff = 0;
    } else {
      // 当前目标块尚有空间，保留已有片段等待下一源块。
      dstChunkOff += stepSize;
    }

    // 按逻辑步长推进文件位置，实际读取长度可能较短。
    fileOffset += stepSize;
  }

  // 源块内仍有未归零的偏移会触发致命日志。
  XLOGF_IF(FATAL, srcChunkOff != 0, "src chunk offset: {}", srcChunkOff);
  // 目标偏移非零意味着最后一组片段没有按预期收尾。
  XLOGF_IF(FATAL, dstChunkOff != 0, "dst chunk offset: {}", dstChunkOff);
  // 消费的源块数必须与按文件长度预生成的键数相等。
  XLOGF_IF(FATAL, srcChunkIdx != srcChunkIds.size(), "src chunk idx: {} of {}", srcChunkIdx, srcChunkIds.size());

  XLOGF(INFO,
        "Copying chunks of file {}: {:L} bytes, {} src chunks (each {:L} bytes) -> {} dst chunks (each {:L} bytes)",
        fileInSync,
        file.length,
        srcChunks.size(),
        srcChunkSize,
        copyIOs.size(),
        dstChunkSize);

  // 存储客户端默认向目标链头分批发送，可重试项由客户端重新选路，单项最终失败也可随整批成功返回。
  auto copyRes = co_await storageClient_.batchCopy(copyIOs, userInfo_);
  // 只检查批调用结果，客户端另行收集的逐项失败未在此读取。
  CO_RETURN_AND_LOG_ON_ERROR(copyRes);

  // list destination chunks on all chains

  // 按副布局重新列块，从存储返回值核对复制后的目标集合。
  listChunksRes = co_await listChunks(inode, meta::LayoutType::SECONDARY);
  // 无法重新列举时保留迁移状态，不请求交换布局。
  CO_RETURN_AND_LOG_ON_ERROR(listChunksRes);
  // 后续比较依据目标块键去重后的元数据表。
  auto &dstChunks = *listChunksRes;
  // 按目标块顺序重新合并校验值，允许源和目标块数不同。
  auto dstChunkChecksum = computeChecksum(dstChunks);

  XLOGF(INFO, "Found {} dst chunks of file {} with checksum: {}", dstChunks.size(), fileInSync, dstChunkChecksum);

  // 比较计划操作数与列出的目标块数，未逐一核对目标块键或区分本次写入和已有块。
  if (copyIOs.size() != dstChunks.size()) {
    XLOGF(ERR,
          "Numbers of copy IOs and dst chunks of file {} not equal: {} != {}",
          fileInSync,
          copyIOs.size(),
          dstChunks.size());
    // 数量异常按内部错误返回，不撤销已经写出的块。
    co_return makeError(StorageClientCode::kFoundBug);
  }

  // 数量符合预期后还要检查两端累计校验值是否一致。
  if (srcChunkChecksum != dstChunkChecksum) {
    XLOGF(ERR,
          "Checksums of src/dst chunks of file {} not equal: {} != {}",
          fileInSync,
          srcChunkChecksum,
          dstChunkChecksum);
    // 校验不一致时保持原主布局，不调用完成接口。
    co_return makeError(StorageClientCode::kChecksumMismatch);
  }

  XLOGF(INFO, "Verified checksums of src/dst chunks of file {}: {}", fileInSync, dstChunkChecksum);

  // 请求服务端交换主副布局并把原主布局标成过期。
  auto completeRes = co_await metaClient_.completeMigration(userInfo_, fileInSync.inodeId);
  // 客户端返回错误就按复制失败上报，若服务端已完成交换，再次处理时可走 STALE 分支。
  CO_RETURN_AND_LOG_ON_ERROR(completeRes);

  XLOGF(INFO, "Completed migration of file: {}", fileInSync);
  // 外层收到成功才把此文件记为已复制。
  co_return Void{};
}

// 批次负责登记在途状态、收集所有单文件结果并逐项记账。
CoTryTask<Void> CopyTask::copy(std::vector<FileInSync> &filesInSync) {
  // 依照输入次序保存异步句柄，使结果可按下标关联文件。
  std::vector<folly::SemiFuture<Result<Void>>> tasks;
  // 每条文件记录对应一个单文件协程。
  tasks.reserve(filesInSync.size());

  // 在汇合前为本批文件逐一登记复制状态。
  for (auto &fileInSync : filesInSync) {
    // 标为正在复制，任务重启时该状态仍可被检索。
    fileInSync.state.status = FileStatus::Copying;
    // 按文件记录主键写入状态，文件库在副本上刷新更新时间。
    auto updateRes = fileStore_.updateState(fileInSync);
    // 登记失败立即退出，之前写入的在途记录没有在此回滚。
    CO_RETURN_AND_LOG_ON_ERROR(updateRes);
    // 单文件协程取得当前记录副本，结果稍后统一收集。
    tasks.push_back(copy(fileInSync).semi());
  }

  // 等到整批操作都有结果再记账，单个文件失败不会在这里截断其他操作。
  auto copyRes = co_await folly::collectAll(std::move(tasks));

  // 按输入顺序处理结果，提前返回会留下尚未记账的后续项。
  for (size_t fileIdx = 0; fileIdx < filesInSync.size(); fileIdx++) {
    // 取批次数组中的原记录以更新最终状态。
    auto &fileInSync = filesInSync.at(fileIdx);
    // 同一位置的结果外层表示异常，内层表示业务成败。
    const auto &res = copyRes.at(fileIdx);

    // 协程异常时没有可读取的业务返回值。
    if (res.hasException()) {
      XLOGF(ERR, "Failed to copy file {}, error: {}", fileInSync, res.exception().what());
      // 把异常计入作业的复制失败次数。
      job_.state.numFailedCopies++;
      // 留下可供下次启动检索的失败状态。
      fileInSync.state.status = FileStatus::CopyFailed;
    // 正常返回的 Result 也可能携带布局或存储错误。
    } else if (res->hasError()) {
      XLOGF(ERR, "Failed to copy file {}, error: {}", fileInSync, res->error());
      // 业务失败同样计入复制完成条件中的失败项。
      job_.state.numFailedCopies++;
      // 该文件不会进入只接收已复制记录的清理批次。
      fileInSync.state.status = FileStatus::CopyFailed;
    } else {
      // 成功数决定后续需要清理的文件总量。
      job_.state.numFilesCopied++;
      // 按发现文件时记录的长度累计字节数。
      job_.state.bytesOfFilesCopied += fileInSync.length;
      // 文件库写入此状态后，清理任务可按更新时间筛选它。
      fileInSync.state.status = FileStatus::Copied;
    }

    // 先保存单文件结果，再决定是否继续处理后续结果。
    auto updateRes = fileStore_.updateState(fileInSync);
    // 写库失败时内存计数已变更，此处没有补偿。
    CO_RETURN_AND_LOG_ON_ERROR(updateRes);

    // 禁止容错时首个已登记的失败会终止本批记账。
    if (fileInSync.state.status == FileStatus::CopyFailed && !job_.req.continueOnErr) {
      // 整批协程已结束，但此处返回 I/O 错误会让后续文件仍登记为 Copying。
      co_return makeError(StatusCode::kIOError);
    }
  }

  // 容错模式下本批正常返回仍可能包含失败记录。
  co_return Void{};
}

// 先装载可恢复记录，再分批扫描目录、保存进度并发起复制。
CoTryTask<Void> CopyTask::run() {
  XLOGF(CRITICAL,
        "Running copy task for job: {}, cutoff time: {}, cutoff size: {:L} bytes, dst table: {}",
        job_,
        job_.req.cutoffTime,
        job_.req.cutoffSize,
        job_.req.dstTableId);

  // 恢复范围包含待处理、上次仍在复制及已报告复制失败的文件。
  std::array status{FileStatus::Pending, FileStatus::Copying, FileStatus::CopyFailed};
  // 仅按当前作业号和状态查找，不应用清理阶段的时间门槛。
  auto findRes = fileStore_.find(job_.id, status);
  // 查询失败就退出，避免跳过未处理记录直接推进目录游标。
  CO_RETURN_AND_LOG_ON_ERROR(findRes);

  // 将全部恢复记录作为首批起点，已有数量可能超过并发配置。
  std::vector<FileInSync> filesInSync(*findRes);
  // 预留空间不会截断已有记录，并发值只限制后续补入的文件。
  filesInSync.reserve(job_.req.concurrency);

  XLOGF_IF(INFO,
           !filesInSync.empty(),
           "Continue to copy {} files in '{}': '{}' ... '{}'",
           filesInSync.size(),
           job_.req.path,
           filesInSync.front().relativePath,
           filesInSync.back().relativePath);

  // 用作业根目录和当前用户身份创建递归迭代器。
  meta::client::RecursiveDirectoryIterator dirIter(metaClient_, userInfo_, job_.req.path);

  // 解析根目录 inode 并检查其目录类型，即使已有恢复记录也要先打开。
  auto openRes = co_await dirIter.open();
  // 根路径不可用时尚未开始处理首批文件。
  CO_RETURN_AND_LOG_ON_ERROR(openRes);

  // 每轮从作业保存的位置构造一批文件并等待该批结束。
  for (int loop = 1;; loop++) {
    // 每批重建遍历器的生成器，首次列根目录时用整条相对路径作排他游标。
    auto seekRes = co_await dirIter.seek(job_.state.lastFilePath);
    // 定位报错时不继续读取目录项。
    CO_RETURN_AND_LOG_ON_ERROR(seekRes);

    // 预置迭代结束标记，恢复记录已满时本轮可能不会调用下一项。
    Result<meta::client::DirEntryInode> dentry = makeError(MetaCode::kIterEnd);

    // 仅在批次还有空位时拉取目录项，迭代结束或出错都退出内层循环。
    while (filesInSync.size() < job_.req.concurrency && (dentry = co_await dirIter.next())) {
      // 只为文件建立迁移记录，目录递归由迭代器负责。
      if (dentry->entry.isFile()) {
        // 从同一目录项附带的 inode 读取文件长度。
        const auto &file = dentry->inode.asFile();
        // 修改时间须早于截止时刻，逻辑长度恰好等于 cutoffSize 字节也可入选。
        if (dentry->inode.mtime < job_.req.cutoffTime && file.length >= job_.req.cutoffSize) {
          // 只有命中筛选条件才推进待保存的相对路径。
          job_.state.lastFilePath = dentry->path;
          // 发现计数包含本轮新入选的文件，恢复项不在此重复累计。
          job_.state.numFilesFound++;
          // 汇总发现时的逻辑字节数，供作业进度使用。
          job_.state.bytesOfFilesFound += file.length;
          // 新记录默认待复制，插入文件表时才获得数据库主键。
          filesInSync.push_back(FileInSync{
              // 关联当前作业，隔离不同扫描任务的文件记录。
              .jobId = job_.id,
              // 后续布局操作按 inode 标识寻址。
              .inodeId = dentry->inode.id,
              // 保留根目录拼接后的完整文件路径。
              .fullPath = job_.req.path / dentry->path,
              // 相对路径用于批次定位和进度日志。
              .relativePath = dentry->path,
              // 固定本次发现时的长度，供复制与清理统计共用。
              .length = file.length,
          });
        }
      }
    }

    // 迭代结束属于正常边界，其他错误不能视为本批扫描完成。
    if (dentry.hasError() && dentry.error().code() != MetaCode::kIterEnd) {
      XLOGF(ERR, "Failed to iterate files in '{}', error: {}", job_.req.path, dentry.error());
      // 透传目录读取错误，此轮新发现的文件还没有入库。
      co_return makeError(dentry.error());
    }

    XLOGF(INFO, "Current state of job {}: {}", job_, job_.state);

    // 没有恢复项也没有新命中项时，检查累计数量能否收尾。
    if (filesInSync.empty()) {
      // 发现数必须大于零且等于复制成功与失败之和。
      if (job_.state.doneCopy()) {
        XLOGF(CRITICAL, "Found and copied all files in '{}': {}", job_.req.path, job_.state);
        // 仅结束复制协程，作业成功状态由清理协程写入。
        co_return Void{};
      } else {
        // 零命中或计数未闭合会走致命日志路径。
        XLOGF(FATAL, "No more files can be found in '{}': {}", job_.req.path, job_.state);
        // FATAL 通常会终止进程，调用方不能依赖收到下面的错误码。
        co_return makeError(StatusCode::kFoundBug);
      }
    }

    {
      // first save the filesInSync in database
      // 恢复项也会插入新行并换用新主键，后续更新不改旧行，下次启动仍可能查到旧记录。
      auto insertRes = fileStore_.batchInsert(filesInSync);
      // 部分插入后失败会阻止本轮继续保存作业游标。
      CO_RETURN_AND_LOG_ON_ERROR(insertRes);

      // then save the job in database
      // 文件记录写入后再保存发现计数和最后路径，两次写入分开进行。
      auto updateRes = jobStore_.updateState(job_);
      // 作业更新失败不会撤销已经插入的文件记录。
      CO_RETURN_AND_LOG_ON_ERROR(updateRes);
    }

    XLOGF(INFO,
          "#{} Start to copy {} files in '{}': '{}' ... '{}'",
          loop,
          filesInSync.size(),
          job_.req.path,
          job_.state.lastFilePath,
          filesInSync.back().relativePath);

    // 等待本批复制及逐文件状态回写完成。
    auto copyRes = co_await copy(filesInSync);
    // 批次报错时跳过本轮末尾的作业统计写回。
    CO_RETURN_AND_LOG_ON_ERROR(copyRes);

    // 将更新后的复制成功数、失败数和字节数随整份作业状态写回。
    auto updateRes = jobStore_.updateState(job_);
    // 写回失败时已经保存的逐文件结果仍可能存在。
    CO_RETURN_AND_LOG_ON_ERROR(updateRes);

    XLOGF(INFO, "#{} Finished copying {} files in '{}'", loop, filesInSync.size(), job_.req.path);
    // 仅在本批记账完成后清空数组，下一轮从保存的路径继续。
    filesInSync.clear();
  }

  co_return Void{};
}

}  // namespace hf3fs::migration
