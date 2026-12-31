#include "Task.h"

#include <boost/core/ignore_unused.hpp>

namespace hf3fs::migration {

// 两类任务都从执行器取得业务依赖，并绑定运行表中的同一份作业。
Task::Task(meta::client::MetaClient &metaClient,
           storage::client::StorageClient &storageClient,
           const std::shared_ptr<flat::RoutingInfo> &routingInfo,
           const flat::UserInfo &userInfo,
           JobStore &jobStore,
           FileStore &fileStore,
           JobInfo &job)
    // 保留客户端引用，跨挂起点仍由外部管理客户端寿命。
    : metaClient_(metaClient),
      storageClient_(storageClient),
      // 复制共享指针，使本任务计算链号时仍能访问这版路由。
      routingInfo_(routingInfo),
      // 身份按值保存，后续请求无需再查询命令行环境。
      userInfo_(userInfo),
      // 借用执行器打开的作业表和文件表。
      jobStore_(jobStore),
      fileStore_(fileStore),
      // 进度直接累加到调用者持有的作业上。
      job_(job),
      // 启动前没有可等待的运行结果。
      future_(folly::SemiFuture<Result<Void>>::makeEmpty()) {}

// 把派生类的运行协程绑定到线程池并保留完成信号。
Result<Void> Task::start(folly::Executor &executor) {
  // 保存带取消令牌的异步结果，调度期间用保活令牌持有执行器。
  future_ =
      co_withCancellation(cancel_.getToken(), run()).scheduleOn(folly::Executor::getKeepAliveToken(executor)).start();
  XLOGF(INFO, "Scheduled task {} of job: {}", fmt::ptr(this), job_);
  // 这里没有等待首批文件处理完毕。
  co_return Void{};
}

// 正常退出时仅等待协程结束，不发取消请求。
Result<Void> Task::join() {
  XLOGF(INFO, "Waiting task {} of job: {}", fmt::ptr(this), job_);
  // 跳过尚未启动的任务，等待操作不取出内部 Result。
  if (future_.valid()) future_.wait();
  XLOGF(INFO, "Finished task {} of job: {}", fmt::ptr(this), job_);
  // 即使运行结果含错误，等待结束仍向执行器返回成功。
  return Void{};
}

// 停止请求先通知协程，再等待它释放对任务成员的使用。
Result<Void> Task::terminate() {
  XLOGF(WARN, "Stopping task {} of job: {}", fmt::ptr(this), job_);
  // 令牌只传递取消意图，实际退出取决于下游等待点是否响应。
  cancel_.requestCancellation();
  // 有效任务结束前不能从执行器的任务表擦除。
  if (future_.valid()) future_.wait();
  XLOGF(WARN, "Canceled task {} of job: {}", fmt::ptr(this), job_);
  // 此处不更新数据库中的作业状态。
  return Void{};
}

// 根据文件长度和选定布局找出需要查询的链，再汇总实际返回的块。
CoTryTask<ChunkMetaMap> Task::listChunks(const meta::Inode &inode, meta::LayoutType layoutType) {
  // 调用者提供文件 inode，长度和两套布局取自同一次查询。
  auto file = inode.asFile();
  // 副布局分支直接解引用可选值，依赖复制或清理阶段的前置检查。
  const auto &layout = layoutType == meta::LayoutType::PRIMARY ? file.layout : *file.secondaryLayout;
  // 多个逻辑块可能落在同一条链上，每条链只需查询一次。
  std::set<flat::ChainId> chainIds;
  // 后面只用数组长度限制单链返回条数，不按这些块键过滤查询结果。
  std::vector<storage::ChunkId> chunkIds;

  // 以字节偏移逐块扫描，末尾不足一块也参与链定位。
  for (uint64_t offset = 0; offset < file.length; offset += layout.chunkSize) {
    // 按布局条带把逻辑块映射到路由中的实际链号。
    auto chainId = file.getChainId(inode, offset, *routingInfo_, layoutType);
    // 用 inode 号、布局版本和块序号生成该偏移的块键。
    auto chunkId = file.getChunkId(inode.id, offset, layoutType);
    // 链引用无法解析时终止，避免漏查整条链。
    CO_RETURN_AND_LOG_ON_ERROR(chainId);
    // 块大小非法或块号越界时不能据此统计查询上限。
    CO_RETURN_AND_LOG_ON_ERROR(chunkId);
    // 同一链上的后续块不会产生额外列举请求。
    chainIds.insert(*chainId);
    // 打包为存储层标识，保留逻辑块总数而非去重后的链数。
    chunkIds.push_back(storage::ChunkId(chunkId->pack()));
  }

  // 查询覆盖该 inode 的整个布局版本，文件长度只影响选链和条数上限，不截断键范围。
  const auto chunkRange = meta::ChunkId::range(inode.id, layout.version, 0);
  // 无法构造边界时不向存储端发起范围查询。
  CO_RETURN_AND_LOG_ON_ERROR(chunkRange);
  // 下界包含当前布局的首块。
  const storage::ChunkId chunkIdBegin(chunkRange->first.pack());
  // 上界使用范围函数给出的下一段起点。
  const storage::ChunkId chunkIdEnd(chunkRange->second.pack());
  // 汇集各链操作，返回的块元数据也写回这些操作。
  std::vector<storage::client::ListChunksOp> listChunksOps;
  // 每个去重后的链号对应一个操作。
  listChunksOps.reserve(chainIds.size());

  // 各链共用相同的 inode 和布局版本范围。
  for (auto chainId : chainIds) {
    // 每条链都传入全文件逻辑块数，接口用 32 位无符号整数接收这一上限。
    listChunksOps.push_back(storageClient_.createListChunksOp(chainId, chunkIdBegin, chunkIdEnd, chunkIds.size()));
  }

  // 用任务身份提交整批查询，挂起期间操作数组留在协程中。
  auto listChunksRes = co_await storageClient_.listChunks(listChunksOps, userInfo_);
  // 批量调用失败时不消费部分结果。
  CO_RETURN_AND_LOG_ON_ERROR(listChunksRes);

  // build a map of source chunks
  // 只收录存储端列出的块，不为缺失块补造元数据。
  ChunkMetaMap chunkMetaMap;

  // 批量调用返回后仍需逐链检查操作状态。
  for (const auto &op : listChunksOps) {
    // 任一链失败都不能用不完整的集合继续校验。
    CO_RETURN_AND_LOG_ON_ERROR(op.result.statusCode);
    // 只归并本次返回的元数据，即使 moreChunksInRange 为真也不续查。
    for (const auto &chunkMeta : op.result.chunkMetaVec) {
      // 若同一标识重复出现，后遍历到的元数据覆盖前值。
      chunkMetaMap[chunkMeta.chunkId] = chunkMeta;
    }
  }

  // 复制阶段还会按块标识查找实际长度及更新版本。
  co_return chunkMetaMap;
}

// 仅用块元数据推导累计校验值，不在迁移进程读取文件内容。
storage::ChecksumInfo Task::computeChecksum(const ChunkMetaMap &chunks) {
  // 空集合保留默认校验类型和值。
  storage::ChecksumInfo checksum;
  // 日志序号只统计列出的块，遇到空洞时不等于逻辑块号加一。
  size_t chunkIdx = 1;
  // 顺序取决于块键，不能按各条链应答到达的次序拼接。
  for (const auto &[id, meta] : chunks) {
    XLOGF(DBG5,
          "Chunk #{}/{} {}: version {}/{} {}, {:L} bytes, checksum {}",
          chunkIdx++,
          chunks.size(),
          id,
          meta.updateVer,
          meta.commitVer,
          meta.chunkState,
          meta.length,
          meta.checksum);
    // 按实际字节数合并，算法冲突会保留原累计值，这里忽略错误并继续处理下一块。
    checksum.combine(meta.checksum, meta.length);
  }
  // 两端比较的是累计结果，未单独传回合并状态。
  return checksum;
}

}  // namespace hf3fs::migration
