#include "storage/update/UpdateWorker.h"

namespace hf3fs::storage {

// 按存储操作层传入的磁盘数建立两组队列，全部就绪后再启动消费者。
Result<Void> UpdateWorker::start(uint32_t numberOfDisks) {
  // 保存磁盘总数，供后续热更新计算线程总量并逐盘派发循环。
  numberOfDisks_ = numberOfDisks;

  // 预留每盘一个更新队列的位置，队列下标与目标的磁盘下标一致。
  queueVec_.reserve(numberOfDisks);
  // 逐盘创建独立的任务积压区，同盘的更新和丢弃共享容量。
  for (auto i = 0u; i < numberOfDisks; ++i) {
    // 按启动时的容量构造有界队列，消费者持有该队列对象的引用。
    queueVec_.emplace_back(std::make_unique<Queue>(config_.queue_size()));
  }

  // 为同一组磁盘另设写库队列，独立计算持久化和提交的可用槽位。
  commitQueueVec_.reserve(numberOfDisks);
  // 按与更新队列相同的顺序建立每盘的写库入口。
  for (auto i = 0u; i < numberOfDisks; ++i) {
    // 每盘的两类元数据任务共用这一条有界队列以便合批。
    commitQueueVec_.emplace_back(std::make_unique<Queue>(config_.queue_size()));
  }

  // 两组队列均已构造，调节函数现在可以向线程池派发常驻循环。
  setThreadsNum();
  // 启动返回只表示完成初始化和派发，没有等待任何业务任务。
  return Void{};
}

// 让各盘消费者从队列中读到退出标记，再收回两组执行器。
void UpdateWorker::stopAndJoin() {
  // 显式停机和析构都可能进入此处，只有首次设置标志者执行收尾。
  if (stopped_.test_and_set()) {
    // 重复调用不再投递退出标记，也不会等待首次调用结束。
    return;
  }

  // 将每盘两类循环的目标数量都降为零，按原计数发送空指针。
  setThreadsNum(true);
  // 等待更新池结束，避免仍有循环引用即将销毁的更新队列。
  executors_.join();
  // 写库池已收到退出标记，此处调用执行器的停止接口结束线程。
  commitExecutors_.stop();
}

// 一个常驻循环只服务一条磁盘更新队列，任务完成通知由存储目标发出。
void UpdateWorker::run(Queue &queue) {
  // 每轮处理一项，直到本消费者取到缩容或停机标记。
  while (true) {
    // 空队列上阻塞等待，取出指针即归还槽位，此时任务还未执行。
    auto job = queue.dequeue();
    // 空指针代表退出请求，不能当成业务任务访问目标。
    if (UNLIKELY(job == nullptr)) {
      XLOGF(DBG, "Storage worker {} stop...", fmt::ptr(this));
      // 只终止当前循环，同盘其他消费者各自等待自己的标记。
      break;
    }

    // 后继因访问时间戳不匹配或空间不足拒绝批次时，上游会投递丢弃任务。
    if (job->metadataOp() == UpdateJob::MetadataOp::Discard) {
      // 目标取走上下文链中的写块交给引擎丢弃，再以零或元数据错误唤醒调用方。
      job->target()->discardChunks(*job);
    } else {
      // 目标执行单块更新，成功时先把写块放入上下文，再发布本阶段结果。
      job->target()->updateChunk(*job);
    }
  }
}

// 先阻塞取首项再尝试凑批，同一轮可混合持久化和最终提交任务。
void UpdateWorker::writeDB(Queue &queue) {
  // 若收集途中收到退出标记，要先完成已取出的任务再停止下一轮。
  bool stop = false;
  // 每个循环最多暂存二百五十六个任务地址，实际块数取决于各任务的上下文链。
  std::array<UpdateJob *, 256> jobs;
  // 上一批未消耗退出标记时才继续等待下一批首项。
  while (!stop) {
    // 首项用阻塞出队，空闲时无需轮询或反复执行凑批延时。
    auto job = queue.dequeue();
    // 首项就是退出标记时没有待写任务，可直接结束循环。
    if (UNLIKELY(job == nullptr)) {
      // 标记此消费者停止，不把空指针计入批次。
      stop = true;
      // 跳过本轮写库调用，避免通过空首项访问目标。
      break;
    }
    // 保留首个有效任务，后面通过它的目标使用同盘共享引擎。
    jobs[0] = job;

    // 首项已经出队，即使配置上限为零也会处理这一项。
    size_t count = 1;
    // 每批只有一次等待新任务的机会，避免每次取空都追加延时。
    bool waitForNextItem = true;
    // 按本批读取的配置限制任务数，并用本地数组长度封顶。
    size_t limit = std::min(jobs.size(), config_.write_db_max_batch_size());
    // 从首项之后逐个补充任务，只有成功存入指针才递增有效计数。
    for (; count < limit; ++count) {
      // 尝试立即取下一项，返回值能区分队列暂空和取到了空指针。
      auto item = queue.try_dequeue();
      // 读取当前凑批延时，配置为零时不为新到任务停留。
      auto waitTime = config_.batch_commit_delay_time();
      // 本批尚未等过且队列暂空时才允许延时，取到退出标记不会进入等待。
      if (waitForNextItem && !item && waitTime != 0_ms) {
        // 暂停当前写库线程，让后续请求有机会加入已取出的这一批。
        std::this_thread::sleep_for(waitTime);
        // 延时后再试一次，仍取不到就提交已有任务。
        item = queue.try_dequeue();  // try one more time.
        // 即使重试取到了任务，本批后续遇到空队列也不再等待。
        waitForNextItem = false;
      }
      // 没有可取项只结束本次收集，写完后仍会等待下一批。
      if (!item) {
        // 保留当前计数，未填充的数组尾部不会交给引擎。
        break;
      }
      // 有出队结果时还要检查指针本身，只有非空任务才能参加批写。
      if (auto job = item.value()) {
        // 把有效指针紧接在前一项后面，交给循环递增批内计数。
        jobs[count] = job;
      } else {
        // 中途取到退出标记，记住写完本批后不能再阻塞取首项。
        stop = true;
        // 退出标记不计入有效范围，先前取出的任务仍需收到结果。
        break;
      }
    }

    // 只提交有效前缀，批写失败时引擎适配层给整批填入元数据错误，目标在结果就绪后逐项唤醒。
    job->target()->commitChunks(std::span<UpdateJob *>(jobs.data(), count));
  }
}

// 把启动、热更新或停机要求一次应用到更新池和写库池。
void UpdateWorker::setThreadsNum(bool stop /* = false */) {
  // 持锁完成两组计数比较和调节，避免回调与停机交错投递重复的循环或退出标记。
  auto lock = std::unique_lock(threadsNumMutex_);
  // 启动前配置回调可能先到，此时没有可供消费的磁盘队列。
  if (numberOfDisks_ == 0) {
    // 不派发任何循环，返回时由局部锁释放互斥量。
    return;
  }

  // 先按更新总预算调节逐项执行的消费者，停机则通知它们退出。
  setUpdateThreadsNum(stop);

  // 写库池直接使用每盘配置值，停机时忽略配置并将每盘目标降为零。
  setExecutorThreadsNum<&UpdateWorker::writeDB>(commitExecutors_,
                                                commitQueueVec_,
                                                currentCommitThreadsPerDisk_,
                                                stop ? 0 : config_.commit_threads_per_disk());
}

// 把本次计算出的单盘份额应用到所有更新队列，调用方已持有调节锁。
void UpdateWorker::setUpdateThreadsNum(bool stop /* = false */) {
  // 每轮调节都根据当前总预算和停机标志重新确定单盘份额。
  auto targetThreadsNumPerDisk = getTargetUpdateThreadsNumPerDisk(stop);
  // 为更新池绑定逐项消费入口及其每盘计数，写库池保留独立配额。
  setExecutorThreadsNum<&UpdateWorker::run>(executors_,
                                            queueVec_,
                                            currentUpdateThreadsPerDisk_,
                                            targetThreadsNumPerDisk);
}

// 把全局更新线程预算均分到各磁盘，使每盘获得相同数量的消费者。
uint32_t UpdateWorker::getTargetUpdateThreadsNumPerDisk(bool stop) const {
  // 停机要求所有更新循环退出，无盘时也必须在除法前返回。
  if (stop || numberOfDisks_ == 0) {
    // 零表示不需要更新消费者，执行器保留的空闲线程不计入此数。
    return 0;
  }

  // 把热更新后的总预算转换为与磁盘数和每盘计数相同的整数类型。
  auto numThreads = static_cast<uint32_t>(config_.num_threads());
  // 向上取整使正预算小于盘数时每盘仍有一个消费者，实际总数可能超过预算。
  return (numThreads + numberOfDisks_ - 1) / numberOfDisks_;
}

}  // namespace hf3fs::storage
