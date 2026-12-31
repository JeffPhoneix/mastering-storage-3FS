#include "EcExecutor.h"

#include "erasure_coding/IErasureCode.h"

namespace hf3fs::ec_worker::server {

// 服务初始化时为周期扫描创建执行器，后续各轮共用线程和缓冲资源。
EcExecutor::EcExecutor(const EcConvertConfig &config, const flat::UserInfo &userInfo)
    // 提交路径仍需读取配置，因此这里保留服务配置的引用。
    : cfg_(config),
      // 复制服务准备好的存储身份，后续再按值传给每个任务。
      userInfo_(userInfo),
      // 按转换线程数创建线程池，任务等待缓冲区时可以挂起协程。
      cpuExecutor_(config.num_exec_threads()),
      // 以单块字节数和可同时借出的块数建池，实际内存可在首次借用时分配。
      rdmabufPool_(net::RDMABufPool::create(config.convert_buffer_size(), config.convert_buffer_num())) {}

// 扫描器逐项等待提交返回，整轮提交结束后才统一等待编码完成。
CoTryTask<Void> EcExecutor::submit(EcWorkerOperatorImpl *impl, std::shared_ptr<JobInfo> jobInfo) {
  // 先取源链和块编号，后续查重与登记必须使用同一个键。
  auto jobId = jobInfo->getId();
  // 解锁后用裸指针启动任务，若此时并发调用 join，尚未启动的任务可能被直接销毁。
  EcTask *taskRef = nullptr;
  {
    // 用同一把写锁串行化容量检查、查重、插入和等待方的整表交换。
    auto lockedSet = working_.wlock();
    // 取消源可在表锁之外被触发，此处只拒绝检查时已观察到停止的提交。
    if (stopSource_.isCancellationRequested()) {
      // 尚未登记任务，扫描器收到中断错误后该记录仍为未成功。
      co_return makeError(StatusCode::kInterrupted, "ec executor is stopped");
    }
    // 登记数达到缓冲块数的三十二倍就拒收，已结束但尚未取走的任务也计入。
    if (lockedSet->size() >= cfg_.convert_buffer_num() * 32) {
      // 满表检查先于查重，因此满表时重复提交也返回队列已满。
      co_return makeError(StatusCode::kQueueFull);
    // 同一源块已有任务时保留原任务及其回调，避免覆盖仍在运行的对象。
    } else if (lockedSet->find(jobId) != lockedSet->end()) {
      // 扫描器仍将这条新记录计入本轮配额，原任务的回调不会把它改为成功。
      co_return makeError(StatusCode::kQueueConflict);
    }
    // 从本次扫描选中的映射复制编码参数，任务运行时无需重新选择编码方案。
    auto args = jobInfo->encodingArgs;
    // 任务借用服务和缓冲池，复制身份与作业内容后可独立于扫描循环运行。
    auto task = std::make_unique<EcTask>(impl, rdmabufPool_.get(), userInfo_, *jobInfo, args);
    // 先记下对象地址，随后移交独占指针时对象本身不会移动。
    taskRef = task.get();
    // the callback shares ownership of the job info, so a task that outlives the scan
    // round which submitted it (e.g. the scan coroutine is cancelled during shutdown)
    // never writes to freed memory.
    // 将结果写回扫描器持有的原记录，按值捕获共享指针可延长记录的寿命。
    task->setCompletionCallback([jobInfo](bool success) { jobInfo->success = success; });
    // 先让表接管任务再释放写锁，后续提交才能据此识别重复块。
    (*lockedSet)[jobId] = std::move(task);
  }
  // 离开写锁作用域后才调度已登记的任务，后台执行无需持有表锁。
  if (taskRef) {
    // 即便停止请求发生在登记之后，取自同一取消源的令牌也能反映停止状态。
    auto res = taskRef->start(cpuExecutor_, stopSource_.getToken());
    // 这里只传播启动接口的错误，协程内的编码结果由回调另行传递。
    CO_RETURN_ON_ERROR(res);
  }
  // 扫描器可继续提交下一块，此时不能据此推进成功时间。
  co_return Void{};
}

// 将本批任务的所有权移到本地，逐个等待后随局部容器一起释放。
Result<Void> EcExecutor::join() {
  // move tasks out and wait without holding the lock, so a concurrent requestStop()
  // is not blocked behind the (potentially long) waits here.
  // 局部表在等待期间持有任务，避免成员协程使用的对象提前析构。
  robin_hood::unordered_map<JobInfo::JobId, std::unique_ptr<EcTask>> tasks;
  // 交换语句结束即释放写锁，此后登记的任务不属于本次等待范围。
  working_.wlock()->swap(tasks);
  // 遍历顺序只影响等待顺序，扫描器另按每条链的原始顺序消费结果。
  for (auto &[id, task] : tasks) {
    // 等待该任务退出并完成回调，任务自身的编码错误不会由这个接口返回。
    auto waitRes = task->join();
    // 若等待接口报错则记录并提前返回，当前实现等待完毕后总是返回成功。
    RETURN_AND_LOG_ON_ERROR(waitRes);
  }
  // 正常扫描随后按链检查共享记录，停机时由 terminate 调到这里则只等待，不推进扫描进度。
  return Void{};
}

// 直接触发共享取消源，无需获取任务表锁，已被等待方移出的任务也持有对应令牌。
void EcExecutor::requestStop() { stopSource_.requestCancellation(); }

// 服务等后台扫描器退出后再收尾，避免在提交方使用裸指针启动任务时回收对象。
Result<Void> EcExecutor::terminate() {
  XLOGF(WARN, "Terminating ec executor");
  // 先让后续提交看到停止状态，再取走余下的任务。
  requestStop();
  // 扫描遇到取消可能在批量等待前返回，这里负责等待仍登记在表中的任务。
  return join();
}

}  // namespace hf3fs::ec_worker::server