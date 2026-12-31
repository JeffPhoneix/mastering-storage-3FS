#include "storage/aio/AioReadWorker.h"

#include <folly/ScopeGuard.h>
#include <folly/logging/xlog.h>
#include <folly/system/ThreadName.h>

#include "common/monitor/Recorder.h"
#include "storage/aio/AioStatus.h"
#include "storage/aio/BatchReadJob.h"

namespace hf3fs::storage {

// 从切片计时起点量到出队，包含等待队列空位的时间。
monitor::LatencyRecorder batchReadInQueueRecorder{"storage.batch_read_in_queue.latency"};
// 用增减量统计未阻塞在取队列阶段的任务，等待磁盘时仍计入。
monitor::CountRecorder aioRunningThreadsCount{"storage.aio_running_threads.count", std::nullopt, false};

// 即使组件已显式停机，析构仍会再次投递退出标记并等待线程池。
AioReadWorker::~AioReadWorker() { stopAndJoin(); }

// 为各常驻任务初始化独立的环，并在调用线程汇总启动结果。
Result<Void> AioReadWorker::start() {
  // 初始化计数不会在停机时清零，同一工作器按一次启动使用。
  uint32_t numThreads = config_.num_threads();
  // 每轮向池中放入一个长期运行的消费者。
  for (auto i = 0u; i < numThreads; ++i) {
    // 闭包通过工作器访问队列和配置，停机需等待这些闭包退出。
    executors_.add([&]() {
      // 环的生命周期跟随当前任务，退出时由局部对象释放。
      IoUringStatus ioUringStatus;
      {
        // 无论正常离开初始化块还是失败早退，都要让启动方看到一次完成。
        SCOPE_EXIT { ++initialized_; };
        // 用每线程段数上限建环，失败时该任务无法消费队列。
        auto aioInitResult = ioUringStatus.init(config_.max_events());
        // 建环错误只结束当前任务，其余任务仍各自初始化。
        if (UNLIKELY(!aioInitResult)) {
          XLOGF(ERR, "aio status init failed: {}", aioInitResult.error());
          // 持锁替换共享结果，多次失败时保留最后一次写入的错误。
          *initResult_.lock() = std::move(aioInitResult);
          // 失败线程跳过读循环，退出作用域时仍递增初始化计数。
          return;
        }
      }
      // 先发布初始化完成再阻塞取任务，避免启动方等到首笔读才返回。
      run(ioUringStatus);
    });
  }
  // 这里只等建环结果，先成功的任务此时可能已在消费队列。
  // 任一任务失败也要等其余任务结束初始化，循环本身没有超时。
  for (int i = 0; initialized_ != numThreads; ++i) {
    XLOGF_IF(INFO, i % 5 == 0, "Waiting for AioReadWorker@{}::run start...", fmt::ptr(this));
    // 两次检查间让出线程一百毫秒。
    std::this_thread::sleep_for(100_ms);
  }
  // 加同一把锁读取汇总结果，失败直接返回，已运行的任务由停机路径回收。
  RETURN_AND_LOG_ON_ERROR(*initResult_.lock());
  // 所有任务均未写入错误时报告启动成功。
  return Void{};
}

// 将停止信号排在队列中，当前切片的在途读仍由原任务收尾。
Result<Void> AioReadWorker::stopAndJoin() {
  // 按配置数投递，每个消费者只取一个，建环失败的任务不会消费标记。
  for (auto i = 0u; i < config_.num_threads(); ++i) {
    // 入队会同步等空位，若消费者已全部退出，队列满后就没有线程再腾出空位。
    queue_.enqueue(AioReadJobIterator{});
  }
  // 等待各消费者离开读循环并析构其线程内的环。
  executors_.join();
  // 线程池返回后才向停机调用方报告完成。
  return Void{};
}

// 一个切片可跨多轮收集和回收，处理完才取下一个切片。
Result<Void> AioReadWorker::run(IoUringStatus &status) {
  // 进入循环前先把当前任务计为活跃。
  aioRunningThreadsCount.addSample(1);
  // 退出路径统一扣回活跃数，包括收到停止标记时的早退。
  auto guard = folly::makeGuard([] { aioRunningThreadsCount.addSample(-1); });

  // 外层循环以队列中的空迭代器为退出信号。
  while (true) {
    // 1. try to fetch a batch read job.
    // 取任务可能长期阻塞，等待期间不占活跃计数。
    aioRunningThreadsCount.addSample(-1);
    // 同步取走一个迭代器，同时归还队列槽位给生产者。
    auto it = queue_.dequeue();  // waiting.
    // 收到标记也先恢复计数，退出守卫会做最后一次扣减。
    aioRunningThreadsCount.addSample(1);
    // 这里只检查批次指针，生产者须在入队前剔除过滤后已耗尽的切片。
    if (it.isNull()) {
      XLOGF(DBG, "Stop AioReadWorker {}...", fmt::ptr(this));
      // 标记只终止当前消费者，不再取下一项。
      return Void{};
    }
    // 出队后按切片记录排队延迟，尚未开始准备物理读。
    batchReadInQueueRecorder.addSample(RelativeTime::now() - it.startTime());
    // 同批切片共享起点，最后一次重置之前的排队和读盘时间不计入批次延迟。
    it->batch().resetStartTime();

    // 保存切片游标，后续收集会推进它并记住跨轮的未排完读段。
    status.setAioReadJobIterator(it);

    // 至少收集一次，内联或缓存命中可能在收集阶段就全部完成。
    do {
      // 2. collect a batch of read jobs.
      // 按环容量准备读段，能同步返回的任务直接写结果。
      status.collect();

      // 3. submit a batch of read jobs.
      // 尝试提交本轮队列，部分提交留下的段仍计入在途数。
      status.submit();

      // 4. wait a batch of events.
      // 直到已提交和未被内核接收的段都结算后才补充新段。
      while (status.inflight()) {
        // 按最新等待阈值回收完成项，必要时重试排队段。
        status.reap(config_.min_complete());
      };
    // 游标未耗尽或单笔读尚有剩余段时继续使用同一个切片。
    } while (status.hasUnfinishedBatchReadJob());
  }

  return Void{};
}

}  // namespace hf3fs::storage
