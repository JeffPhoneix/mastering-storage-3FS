#pragma once

#include <folly/executors/CPUThreadPoolExecutor.h>

#include "common/utils/BoundedQueue.h"
#include "common/utils/ConfigBase.h"
#include "storage/store/StorageTargets.h"
#include "storage/update/UpdateJob.h"

namespace hf3fs::storage {

// 按磁盘分开调度块更新和元数据批写，同盘的多个目标共享对应的两条队列。
class UpdateWorker {
 public:
  // 队列容量在启动时确定，线程数和批写策略可在运行期间调整。
  class Config : public ConfigBase<Config> {
    // 每条队列最多容纳的任务指针数，满时生产者要等消费者腾出槽位。
    CONFIG_ITEM(queue_size, 4096u);
    // 更新池按正数总线程预算配置，分摊到每盘时向上取整。
    CONFIG_HOT_UPDATED_ITEM(num_threads, 32ul, ConfigCheckers::checkPositive);

    // 按任务数限制每批规模，超过 256 按 256 取，设为零仍处理已出队的首项。
    CONFIG_HOT_UPDATED_ITEM(write_db_max_batch_size, 64ul);
    // 登记已废弃的配置名，当前持久化任务与提交任务共用写库线程。
    CONFIG_DEPRECATED(persist_threads_per_disk, bg_num_threads);
    // 所有磁盘采用相同的每盘写库线程数，设为零后执行器保留的线程不会主动消费队列。
    CONFIG_HOT_UPDATED_ITEM(commit_threads_per_disk, 2ul);
    // 首项出队后每批至多等待一次，默认零时仍会收集队列里已有的任务。
    CONFIG_HOT_UPDATED_ITEM(batch_commit_delay_time, 0_ms);
  };

  // 先创建两组线程池并订阅配置变化，具体消费循环等启动时按磁盘数派发。
  UpdateWorker(const Config &config)
      // 借用外部配置，后续调节线程和收集批次都要读取它。
      : config_(config),
        // 更新池先按总预算初始化，启动时再调整为各盘实际分配量之和。
        executors_(std::make_pair(config_.num_threads(), config_.num_threads()),
                   std::make_shared<folly::NamedThreadFactory>("Update")),
        // 写库池先保留一个线程，待磁盘数确定后按每盘配置扩展。
        commitExecutors_(std::make_pair(1, 1), std::make_shared<folly::NamedThreadFactory>("Commit")),
        // 配置回调重新计算两组消费者数量，守卫析构时解除注册。
        guard_(config_.addCallbackGuard([&] { setThreadsNum(); })) {}
  // 外层未显式停机时由析构路径发出退出信号并回收线程。
  ~UpdateWorker() { stopAndJoin(); }

  // StorageOperator 初始化时调用一次，按磁盘数建齐两组队列后才可投递任务。
  Result<Void> start(uint32_t numberOfDisks);
  // 调用方需先停止新投递，首次调用负责停止两组消费者，重复调用直接返回。
  void stopAndJoin();

  // 只等待队列接收借用的指针，调用协程还须等待任务完成才能释放它。
  CoTask<void> enqueue(UpdateJob *job) {
    // 目标的磁盘下标同时索引两套等长队列，越界说明启动布局与目标不匹配。
    assert(job->target()->diskIndex() < queueVec_.size());
    // 持久化和最终提交可由同一磁盘引擎合批写入元数据。
    if (job->metadataOp() == UpdateJob::MetadataOp::Persist || job->metadataOp() == UpdateJob::MetadataOp::Commit) {
      // 写库队列满时挂起投递协程，取得空位后放入任务并通知消费者。
      co_await commitQueueVec_[job->target()->diskIndex()]->co_enqueue(job);
    } else {
      // 普通更新和丢弃由更新线程逐个执行，不占用写库队列的槽位。
      co_await queueVec_[job->target()->diskIndex()]->co_enqueue(job);
    }
  }

 protected:
  // 有界队列只保存任务地址，空指针专供缩容或停机时退出一个消费循环。
  using Queue = BoundedQueue<UpdateJob *>;
  // 同盘多个循环可并发执行更新和丢弃，出队顺序不能用来推断完成顺序。
  void run(Queue &queue);

  // 从单盘队列收集一批持久化和提交任务，交由该盘引擎一起执行。
  void writeDB(Queue &queue);

  // 启动、热更新和停机共用调节入口，停机时两组目标数都取零。
  void setThreadsNum(bool stop = false);
  // 在调节锁内把更新池的总预算换算为每盘消费者数量并应用。
  void setUpdateThreadsNum(bool stop = false);

  // 返回单盘所需的更新循环数，无盘或停机时无需派发。
  uint32_t getTargetUpdateThreadsNumPerDisk(bool stop) const;

  // 用同一套扩缩容逻辑管理两组线程，模板参数指定每个常驻任务执行的消费循环。
  template <auto FUNC>
  void setExecutorThreadsNum(folly::CPUThreadPoolExecutor &executor,
                             std::vector<std::unique_ptr<Queue>> &queues,
                             uint32_t &currentThreadsNumPerDisk,
                             const uint32_t targetThreadsNumPerDisk) {
    // 引用对应线程池的每盘计数，调节完成后供下一次回调计算差额。
    auto &current = currentThreadsNumPerDisk;
    // 本轮所有磁盘都要达到同一个消费者数量。
    auto target = targetThreadsNumPerDisk;
    // 每盘数量没变时保留已有循环，避免重复投递常驻任务。
    if (current == target) {
      // 其他配置变化也会触发回调，此时无需改动线程池。
      return;
    // 只为新增份额派发循环，原有消费者继续读取各自的队列。
    } else if (current < target) {
      XLOGF(WARN, "increase threads num per disk {} -> {}", current, target);
      // 先为所有磁盘补足线程，已有常驻循环不会主动让出线程执行新任务。
      executor.setNumThreads(target * numberOfDisks_);
      // 每轮为所有磁盘各补一个消费者，直到补齐差额。
      for (auto t = current; t < target; ++t) {
        // 逐盘绑定队列，使新循环只处理所属磁盘的任务。
        for (auto i = 0u; i < numberOfDisks_; ++i) {
          // 捕获队列对象的引用而非循环下标，工作器和队列都须活到循环退出。
          executor.add([this, &queue = *queues[i]] { (this->*FUNC)(queue); });
        }
      }
      // 全部派发后更新已安排的每盘数量，供下次调节比较。
      current = target;
    } else {
      XLOGF(WARN, "decrease threads num per disk {} -> {}", current, target);
      // 按每盘要减少的循环数投递退出标记，此处不逐个等待退出确认。
      for (auto t = current; t > target; --t) {
        // 各盘队列互不消费对方的标记，必须逐盘投递。
        for (auto i = 0u; i < numberOfDisks_; ++i) {
          // 队满时持调节锁等空位，消费者出队归还槽位无需取得这把锁。
          queues[i]->enqueue(nullptr);
        }
      }
      // 这里记录发出退出标记后的目标数量，消费者此刻可能还在完成旧批次。
      current = target;
      // 先通知常驻循环退出再缩池，即使目标为零也给执行器保留至少一个线程。
      executor.setNumThreads(std::max(1u, target * numberOfDisks_));
    }
  }

 private:
  // 记录工作器对象的构造和析构，便于对照线程池的存续时间。
  ConstructLog<"storage::UpdateWorker"> constructLog_;
  // 配置由外部持有，需在回调注销和线程停止前保持有效。
  const Config &config_;
  // 按磁盘下标持有更新和丢弃队列，供常驻循环按引用访问。
  std::vector<std::unique_ptr<Queue>> queueVec_;
  // 运行单项更新与丢弃循环，线程数按所有磁盘的份额合计。
  folly::CPUThreadPoolExecutor executors_;
  // 原子标记只负责让一次停机调用执行收尾，投递路径不检查它。
  std::atomic_flag stopped_;

  // 串行化配置回调和停机对两组线程数的调整，防止按同一旧计数重复增减。
  std::mutex threadsNumMutex_;
  // 启动时写入的磁盘数决定两组队列的长度，初值零让早到的回调跳过调节。
  uint32_t numberOfDisks_ = 0;
  // 更新池每盘已安排的循环数，初值零表示尚未派发。
  uint32_t currentUpdateThreadsPerDisk_ = 0;

  // 写库池单独记录每盘循环数，持久化和提交共用这一份额度。
  uint32_t currentCommitThreadsPerDisk_ = 0;
  // 承载批量写库循环，独立于可能阻塞在块读写上的更新线程。
  folly::CPUThreadPoolExecutor commitExecutors_;
  // 同一磁盘的目标共用一个引擎，按盘分队列使批内任务能共用一次写库调用。
  std::vector<std::unique_ptr<Queue>> commitQueueVec_;

  // 守卫在析构函数体执行完后才注销回调，显式调用 stopAndJoin 不会解除订阅。
  std::unique_ptr<ConfigCallbackGuard> guard_;
};

}  // namespace hf3fs::storage
