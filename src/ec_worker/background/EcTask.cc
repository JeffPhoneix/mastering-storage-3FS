#include "EcTask.h"

#include "client/storage/StorageClient.h"
#include "client/storage/StorageClientInMem.h"
#include "client/storage/blob/ErasureCode.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "ec_worker/service/EcWorkerOperatorImpl.h"

namespace hf3fs::ec_worker::server {

// 为一个源块保存跨协程挂起所需的输入，实际调度留给执行器登记后的启动步骤。
EcTask::EcTask(EcWorkerOperatorImpl *impl,
               net::RDMABufPool *rdmabufPool,
               flat::UserInfo userInfo,
               JobInfo job,
               erasure_coding::EncodingArgs args)
    // 借用服务实现，运行时从中取得节点编号和存储客户端。
    : impl_(impl),
      // 同一执行器的任务共用这个池，构造时尚不占用缓冲块。
      rdmabufPool_(rdmabufPool),
      // 复制存储身份供稍后发起编码事务使用。
      userInfo_(userInfo),
      // 先置为空，只有启动协程取得完成信号后才需要等待。
      future_(folly::SemiFuture<Result<Void>>::makeEmpty()),
      // 保存扫描时的源位置和目标链组快照，避免运行时再访问扫描器的容器。
      job_(job),
      // 把编码方案留给创建单块请求时使用。
      args_(args) {}

// 在同一协程内持有源数据缓冲区，等待客户端完成编码事务并报告单块结果。
CoTryTask<Void> EcTask::run() {
  // 默认按失败收尾，只有批量调用和单项状态都通过后才改为成功。
  bool success = false;
  // 先注册退出动作，让后面任一错误早退也能通知扫描器。
  SCOPE_EXIT {
    // 仅在提交方已安装回调时回写，空回调无需调用。
    if (completionCallback_) {
      // 退出时将最终标志写入共享记录，扫描器等待协程结束后再读取。
      completionCallback_(success);
    }
  };
  // 这里依赖服务配置选用 Blob 实现，强制转换不校验类型，客户端由服务器持有。
  auto storageClient =
      reinterpret_cast<storage::client::blob::StorageClientBlobImpl *>(impl_->getStorageClient().get());
  // 池中名额用尽时不限时等待，若等待抛出异常，退出回调仍按失败收尾。
  auto rdmabuf = co_await rdmabufPool_->allocate();
  // IOBuffer 共享这块内存，若分配失败得到空地址，客户端会在 validateDataRange 中标记单项错误。
  auto readBuffer = storage::client::IOBuffer{rdmabuf};
  // 在发起存储请求前记录编码尝试，事件本身不能证明分片已经写入。
  impl_->appendTraceLog(EcWorkerEventTrace{
      // 记录执行转换的工作节点，便于按节点追踪同一源块的操作。
      .nodeId = impl_->getNodeId(),
      // 将本次事件与同一服务发出的垃圾回收事件区分开。
      .eventType = EventType::Encode,
      // 源链和块编号共同标识本次尝试读取的原始数据。
      .chainId = job_.chainId,
      // 沿用扫描得到的块编号以便与客户端的 Blob 请求对应。
      .blobId = job_.chunkId,
  });
  // 以源 CR 链创建请求，客户端从该链读取数据和垃圾回收记录。
  auto encodeIo = storageClient->createEncodeIO(job_.chainId,
                                                // 客户端会先验证块编号，再从偏移零开始读取该块。
                                                job_.chunkId,
                                                // 把缓冲区起始地址作为本次源数据读取的写入位置。
                                                readBuffer.data(),
                                                // 这里传入可读入的最大字节数，若只读到源块的一部分，客户端会拒绝编码。
                                                readBuffer.size(),
                                                // 请求借用缓冲区对象检查地址范围并取得 RDMA 子区间，等待期间对象须保持有效。
                                                &readBuffer,
                                                // 读完整块后始终选用扫描时的编码参数，不再按读回长度筛选小块。
                                                args_,
                                                // 目标链表编号随编码元数据保存，供后续定位分片。
                                                job_.ecTableId,
                                                // 按扫描时的版本解析目标链表，避免仅凭编号选取不同版本的链。
                                                job_.ecTableVersion,
                                                // 从指定组的首个下标定位候选链，实际分片顺序还可能受客户端打乱策略影响。
                                                job_.ecChainStart);
  // 用单元素视图适配批量接口，客户端直接把事务结果填回局部请求对象。
  std::span<storage::client::blob::EncodeIO> encodeReq(&encodeIo, 1);
  // 以工作节点身份等待编码事务，正常路径写完分片后在源链批量删除原数据、写入元数据并清除回收记录。
  auto res = co_await storageClient->batchEncode(encodeReq, userInfo_);
  // 若批量接口本身报错则记录并返回，退出回调沿用默认失败值。
  CO_RETURN_AND_LOG_ON_ERROR(res);
  // 当前批量接口处理完事务即返回成功，仍须检查该块在校验或事务执行中留下的错误。
  if (encodeIo.failure()) {
    XLOGF(ERR, "Chunk {} from chain {} encode failed {}", job_.chunkId, job_.chainId, encodeIo.status());
    // 保持回调结果为失败，使扫描器在该记录处停止推进本链时间戳。
    success = false;
    // 任务不自行重试，若发布布局时源块标签已变，客户端将本次后台事务判为永久失败。
    co_return makeError(encodeIo.status());
  }
  // 若列举后源数据块已消失，encodeImpl 返回零字节成功，扫描器仍可越过该记录。
  success = true;
  // 离开协程作用域时先执行回调，等待方随后才能观察到任务完成。
  co_return Void{};
}

// 将执行器的停止令牌绑定到编码协程，取消是否生效取决于下游等待点。
Result<Void> EcTask::start(folly::Executor &executor, CancellationToken stopToken) {
  // 用线程池保活令牌调度并立即启动协程，保存返回的完成信号供同步等待。
  future_ =
      co_withCancellation(std::move(stopToken), run()).scheduleOn(folly::Executor::getKeepAliveToken(executor)).start();
  // XLOGF(INFO, "Scheduled task {} of job: {}", fmt::ptr(this), job_);
  // 启动接口不等待存储事务，也不在此读取编码状态。
  return Void{};
}

// 执行器取走本批任务后调用此处，等待期间任务对象仍由批次持有。
Result<Void> EcTask::join() {
  // XLOGF(INFO, "Waiting task {} of job: {}", fmt::ptr(this), job_);
  // 未启动时跳过等待，已启动时只等结果就绪而不提取其中的错误。
  if (future_.valid()) future_.wait();
  // XLOGF(INFO, "Finished task {} of job: {}", fmt::ptr(this), job_);
  // 等待完成统一返回成功，扫描进度取决于回调写入的布尔值。
  return Void{};
}

// 启动前接管回调及其捕获的共享记录，成员随任务销毁时释放这份引用。
void EcTask::setCompletionCallback(std::function<void(bool)> cb) { completionCallback_ = std::move(cb); }

}  // namespace hf3fs::ec_worker::server