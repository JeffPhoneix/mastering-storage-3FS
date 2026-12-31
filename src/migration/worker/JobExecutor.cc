#include "JobExecutor.h"

#include <boost/core/ignore_unused.hpp>
#include <csignal>
#include <folly/io/async/AsyncSignalHandler.h>

namespace hf3fs::migration {

// 把进程中断交给事件循环处理，使回调能调用执行器的停止流程。
class SignalHandler : public folly::AsyncSignalHandler {
 public:
  // 处理器在运行事件循环的栈帧内构造，借用当前执行器。
  SignalHandler(JobExecutor *exec)
      // 在调度作业的同一个事件循环上接收信号。
      : AsyncSignalHandler(&exec->eventBase_),
        // 保存回调要停止的执行器地址。
        exec_(exec) {}

  // This method will be called when a signal is caught
  // 事件循环分派信号时按信号编号决定是否停止。
  void signalReceived(int signum) noexcept override {
    fprintf(stderr, "Received signal: %s(%d)\n", strsignal(signum), signum);

    // 仅中断信号触发退出流程。
    if (signum == SIGINT) {
      fprintf(stderr, "Handling SIGINT (Ctrl+C), stopping executor.\n");
      // 请求停循环并等待任务取消，回调没有转交停止结果。
      exec_->terminate();
    }
  }

 private:
  // 指针不持有执行器，处理器随运行函数返回而销毁。
  JobExecutor *exec_;
};

// 管理命令创建执行器时注入运行环境，数据库稍后单独打开。
JobExecutor::JobExecutor(client::IMgmtdClientForAdmin &mgmtdClient,
                         meta::client::MetaClient &metaClient,
                         storage::client::StorageClient &storageClient,
                         const flat::UserInfo &userInfo,
                         const Config &config)
    // 管理客户端用于启动前校验路由，元数据和存储客户端继续传给任务。
    : mgmtdClient_(mgmtdClient),
      metaClient_(metaClient),
      storageClient_(storageClient),
      // 复制命令调用者身份，使两类任务以相同身份访问文件。
      userInfo_(userInfo),
      // 保留配置引用供初始化和后续每轮调度读取。
      config_(config),
      // 为当前执行器创建接收定时任务和信号的事件循环。
      eventBase_(),
      // 按配置创建线程池，后续所有作业共享这些工作线程。
      cpuExecutor_(config_.num_exec_threads()) {}

// 依次打开两个状态库，任一步失败都返回给管理命令。
Result<Void> JobExecutor::initialize() {
  // 打开数据库取得局部共享句柄，连接失败时不尝试打开表。
  CHECK_RESULT(db, sql::Database::open(config_.database()));
  {
    // 按作业表配置打开保存请求及作业进度的表。
    auto openRes = JobStore::open(db, config_.job_store());
    // 作业表不可用时跳过文件表初始化。
    RETURN_AND_LOG_ON_ERROR(openRes);
    // 接管作业库所有权，库内部保留数据库共享句柄。
    jobStore_ = std::move(openRes.value());
  }
  {
    // 在同一数据库中打开逐文件同步记录表。
    auto openRes = FileStore::open(db, config_.file_store());
    // 此步失败时已打开的作业库仍由执行器持有。
    RETURN_AND_LOG_ON_ERROR(openRes);
    // 成功后两个库都可供后台任务借用。
    fileStore_ = std::move(openRes.value());
  }
  // 调用者现在可以插入作业或直接轮询已有请求。
  return Void{};
}

// 管理命令在事件循环返回后等待尚未回收的任务。
Result<Void> JobExecutor::join() {
  // 先遍历复制任务，清理协程此时仍可以在线程池中运行。
  for (auto &[id, task] : copyTasks_) {
    // 等待当前复制任务就绪，不读取其业务结果。
    auto waitRes = task.join();
    // 等待接口本身报错才会中断后续等待。
    RETURN_AND_LOG_ON_ERROR(waitRes);
  }

  // 清理可能仍在等待过渡期或作业计数达到完成条件。
  for (auto &[id, task] : cleanupTasks_) {
    // 等待当前清理循环退出，不主动发出取消。
    auto waitRes = task.join();
    // 将等待接口错误返回给命令调用者。
    RETURN_AND_LOG_ON_ERROR(waitRes);
  }

  // migrateFiles 随后返回提交时组装的表格，表中没有两个协程的执行结果。
  return Void{};
}

// 中断处理先请求停止调度，再分别取消两个任务表中的工作。
Result<Void> JobExecutor::terminate() {
  XLOGF(WARN, "Stopping event loop of job executor");
  // 通知事件循环尽快退出，此调用不会替任务发出取消。
  eventBase_.terminateLoopSoon();

  // 逐个处理复制任务，前一项退出后才通知下一项。
  for (auto &[id, task] : copyTasks_) {
    // 请求该任务响应取消并等待其异步结果就绪。
    auto waitRes = task.terminate();
    // 停止接口出错会跳过剩余任务。
    RETURN_AND_LOG_ON_ERROR(waitRes);
  }

  // 复制任务停止后再遍历可能仍处于过渡期的清理任务。
  for (auto &[id, task] : cleanupTasks_) {
    // 对清理协程使用它自己绑定的取消源。
    auto waitRes = task.terminate();
    // 传播停止失败，不在这里强制销毁仍在运行的对象。
    RETURN_AND_LOG_ON_ERROR(waitRes);
  }

  // 此路径没有将数据库作业状态改成已停止。
  return Void{};
}

// 命令按路径逐个提交作业，插入成功后即可取得编号。
Result<JobRsp> JobExecutor::submit(const JobInfo &job) {
  // 作业库复制输入并把数据库生成的主键写入返回对象。
  auto insertRes = jobStore_->insert(job);
  // 插入失败时不构造响应，命令据此中止提交。
  RETURN_AND_LOG_ON_ERROR(insertRes);
  XLOGF(INFO, "Inserted new job into database: {}", *insertRes);
  // 响应取自插入结果，此时还未轮询或启动任务。
  return JobRsp{.id = insertRes->id, .status = insertRes->state.status};
}

// 复制和清理共用启动流程，具体任务类型由传入的表决定。
template <typename T>
  requires std::is_base_of_v<Task, T>
Result<Void> JobExecutor::startTask(JobInfo &job, std::map<JobId, T> &taskMap) {
  // 每次启动独立获取路由，两个阶段可能取得不同版本。
  auto routingInfo = mgmtdClient_.getRoutingInfo();

  // 路由包装对象及底层路由数据都必须存在。
  if (routingInfo == nullptr || routingInfo->raw() == nullptr) {
    XLOGF(CRITICAL, "Failed to get routing info");
    // 缺失时在插入任务前返回路由错误。
    return makeError(StorageClientCode::kRoutingError);
  }

  XLOGF(INFO, "Latest routing info obtained: {}", routingInfo->raw()->routingInfoVersion);

  // 路由中须有请求指定的目标链表，这一步尚未解析文件实际使用的链。
  const auto chainTableInfo = routingInfo->raw()->getChainTable(job.req.dstTableId);
  // 找不到目标表时连清理任务也不会启动。
  if (chainTableInfo == nullptr) {
    XLOGF(CRITICAL, "Failed to get chain table with id: {}", job.req.dstTableId);
    // 将目标表缺失作为路由问题交给作业启动方。
    return makeError(StorageClientCode::kRoutingError);
  }

  // 以作业号为键原位构造任务，避免替换已运行的同类任务。
  auto [taskIter, insertRes] = taskMap.try_emplace(job.id,
                                                   // 传入两个客户端引用，分别负责布局变更和块操作。
                                                   metaClient_,
                                                   storageClient_,
                                                   // 任务保留原始路由的共享指针用于计算链号。
                                                   routingInfo->raw(),
                                                   // 请求身份由执行器传入并在任务内复制。
                                                   userInfo_,
                                                   // 两个库分别保存作业进度和逐文件结果。
                                                   *jobStore_,
                                                   *fileStore_,
                                                   // 绑定运行表内的作业对象，两个阶段会读写同一份状态。
                                                   job);
  // 同一阶段已持有该编号时拒绝再次调度。
  if (!insertRes) {
    XLOGF(ERR, "Failed to create and insert {} for job: {}", nameof::nameof_type<T>(), job);
    // 重复插入不会替换原有任务。
    return makeError(StatusCode::kInvalidArg);
  }

  // 取出表内对象，异步运行期间由任务表持有。
  auto &[_, task] = *taskIter;
  // 在线程池上启动协程并让任务保存完成信号。
  auto startRes = task.start(cpuExecutor_);
  // 调度接口报错时刚插入的任务仍留在表中。
  if (!startRes) {
    XLOGF(ERR, "Failed to start {} for job: {}", nameof::nameof_type<T>(), job);
    // 启动错误被统一转换为未知错误返回。
    return makeError(StatusCode::kUnknown);
  }

  XLOGF(INFO, "Started {} for job: {}", nameof::nameof_type<T>(), job);
  // 任务已经调度，实际迁移结果要等协程运行。
  return Void{};
}

// 在请求副本上校验参数、登记运行状态并启动两个独立协程。
Result<JobRsp> JobExecutor::startJob(JobInfo job) {
  // 这里只检查块大小能否被四千零九十六字节整除，零值也能通过。
  if (job.req.chunkSize % 4_KB) {
    XLOGF(CRITICAL, "Chunk size is not a multiplier of 4KB: {}", job.req.chunkSize);
    // 未对齐的请求直接记为失败，不占用任务槽位。
    job.state.status = JobStatus::Failed;
    // 把参数失败状态写回原作业编号。
    auto updateRes = jobStore_->updateState(job);
    // 写库失败时优先返回数据库错误。
    RETURN_AND_LOG_ON_ERROR(updateRes);
    // 状态写入成功后仍向轮询方报告参数错误。
    return makeError(StatusCode::kInvalidArg);
  }

  // 只接受早于当前时刻的修改时间上界。
  if (job.req.cutoffTime >= UtcTime::now()) {
    XLOGF(CRITICAL, "Cutoff time is greater or equal to current time: {}", job.req.cutoffTime);
    // 将未来或恰好等于当前时间的截止值判为失败。
    job.state.status = JobStatus::Failed;
    // 保存失败状态以便后续查询区分无效作业。
    auto updateRes = jobStore_->updateState(job);
    // 无法记录失败时终止此次启动。
    RETURN_AND_LOG_ON_ERROR(updateRes);
    // 返回参数错误，后面的容量检查和任务创建都不会执行。
    return makeError(StatusCode::kInvalidArg);
  }

  // 容量按仍在表中的复制任务数计算，单独运行的清理任务不占此额度。
  if (copyTasks_.size() >= config_.max_running_jobs()) {
    // 容量已满时让请求留在可再次查询的待执行状态。
    job.state.status = JobStatus::Pending;
    // 将排队结果写回作业库。
    auto updateRes = jobStore_->updateState(job);
    // 无法保存排队状态时不返回正常响应。
    RETURN_AND_LOG_ON_ERROR(updateRes);
    // 排队成功也返回作业编号，本轮不会为它创建任务。
    return JobRsp{.id = job.id, .status = job.state.status};
  }

  // 仅首次启动填写开始时间，恢复作业保留原有时间。
  if (job.state.startTime == UtcTime{}) job.state.startTime = UtcClock::now();
  // 在实际调度前先将作业副本标记为运行中。
  job.state.status = JobStatus::Running;
  // 先写数据库，再登记本地作业，后面的失败不会自动撤销这次写入。
  auto updateRes = jobStore_->updateState(job);
  // 状态写入失败时还未创建本地任务。
  RETURN_AND_LOG_ON_ERROR(updateRes);

  // 将副本放入运行表，为异步任务提供跨调用有效的引用。
  auto [jobIter, insertRes] = runningJobs_.try_emplace(job.id, job);
  // 运行表已有相同编号时不覆盖原对象。
  if (!insertRes) {
    XLOGF(ERR, "Failed to create and insert running job: {}", job);
    // 即使该编号的任务已回收，残留的作业表项仍会导致此处报错。
    return makeError(StatusCode::kInvalidArg);
  }

  {
    // 先启动负责扫描目录和切换布局的复制任务。
    auto startRes = startTask(jobIter->second, copyTasks_);
    // 复制启动失败时保留已登记的作业，跳过清理启动。
    RETURN_AND_LOG_ON_ERROR(startRes);
  }

  {
    // 不等待复制结束就启动清理，由它轮询已复制文件。
    auto startRes = startTask(jobIter->second, cleanupTasks_);
    // 清理启动失败不会在这里停止已经启动的复制任务。
    RETURN_AND_LOG_ON_ERROR(startRes);
  }

  // 返回启动时的状态副本，不等待两个任务完成。
  return JobRsp{.id = job.id, .status = job.state.status};
}

// 依照传入任务表选择要停止的阶段，按作业号定位任务。
template <typename T>
  requires std::is_base_of_v<Task, T>
Result<Void> JobExecutor::stopTask(const JobInfo &job, std::map<JobId, T> &taskMap) {
  // 只在当前阶段的本地任务表中查找。
  auto taskIter = taskMap.find(job.id);
  // 任务可能已经由就绪回收流程移除。
  if (taskIter == taskMap.end()) {
    XLOGF(WARN, "Cannot find {} of {}", nameof::nameof_type<T>(), job);
    // 缺少任务时视为该阶段无需再停。
    return Void{};
  }

  // 保持表项存活，直到取消和等待操作完成。
  auto &[_, task] = *taskIter;
  // 请求协程取消并同步等待它退出。
  auto stopRes = task.terminate();
  // 停止接口失败时不擦除持有协程状态的对象。
  if (!stopRes) {
    XLOGF(ERR, "Failed to stop {} of {}", nameof::nameof_type<T>(), job);
    // 向停止作业的调用方保留原始错误。
    return makeError(stopRes.error());
  }

  XLOGF(INFO, "Stopped {} of {}", nameof::nameof_type<T>(), job);
  // 确认等待结束后才销毁任务对象。
  taskMap.erase(taskIter);
  // 本阶段已无对应任务，调用方可以继续停止另一阶段。
  return Void{};
}

// 处理轮询得到的停止请求，区分查询快照和本地运行记录。
Result<JobRsp> JobExecutor::stopJob(const JobInfo &job) {
  // 用数据库返回的作业号查找两个任务共享的本地对象。
  auto jobIter = runningJobs_.find(job.id);
  // 待执行作业等情况可能没有对应运行记录。
  if (jobIter == runningJobs_.end()) {
    XLOGF(ERR, "Cannot find running job: {}", job);
    // 此分支只返回已停止响应，不修改数据库。
    return JobRsp{.id = job.id, .status = JobStatus::Stopped};
  }

  {
    // 先结束该作业的复制任务，避免继续发现文件。
    auto stopRes = stopTask(job, copyTasks_);
    // 复制停止失败时不继续停止清理任务。
    RETURN_AND_LOG_ON_ERROR(stopRes);
  }

  {
    // 再结束仍持有同一作业引用的清理任务。
    auto stopRes = stopTask(job, cleanupTasks_);
    // 清理停止失败时跳过后续状态更新。
    RETURN_AND_LOG_ON_ERROR(stopRes);
  }

  // 已停止标记仅写入运行表对象，表项仍保留。
  jobIter->second.state.status = JobStatus::Stopped;
  // 写回的是停止前查到的整份状态，既不含刚设置的 Stopped，也可能覆盖等待期间写入的进度。
  auto updateRes = jobStore_->updateState(job);
  // 更新报错时两个任务可能已从本地表中删除。
  RETURN_AND_LOG_ON_ERROR(updateRes);

  // 响应也读取输入快照的状态，可能仍是运行中或待执行。
  return JobRsp{.id = job.id, .status = job.state.status};
}

/**
  the migration jobs are stored in:
    job_info schema: flattened struct JobInfo
  the migration state of each file is stored in meta inode instead of the SQL database

  running_workers = []

  once the migration program started, it enters the following loop:

  first move previous running jobs to pending status:
    UPDATE job_info SET status = Pending where status = Running

  while true:
    stop workers if stop requests found the queue:
      stopped_jobs = SELECT * from job_info where cmd = Stop and status in (Pending, Running)
      UPDATE job_info SET status = Stopped where cmd = Stop and status in (Pending, Running)

    for job in stopped_jobs:
      stop workers of job

    create new jobs for start requests found the queue:
      UPDATE job_info SET status = Pending where cmd = Start and status = New

    pending_jobs = SELECT * from job_info where status = Pending order by priority desc

    for job in pending_jobs:
      if len(running_works) >= max_running_worker:
        UPDATE job_info SET status = Pending where id = job.id
      else:
        UPDATE job_info SET status = Running where id = job.id
        running_workers += [CopyWorker(job), CleanWorker(job)]

    remaining_workers = []
    for worker in running_workers:
      if worker failed:
        UPDATE job_info SET status = Failed where id = worker.job.id
      elif worker is running:
        UPDATE job_info SET state = worker.state where id = worker.job.id
        remaining_workers += worker
      elif worker is CopyWorker and worker succeeded:
        UPDATE job_info SET state = worker.state where id = worker.job.id
      elif worker is CleanWorker and worker succeeded:
        UPDATE job_info SET status = Succeeded where id = worker.job.id
    running_workers = remaining_workers

 */
// 管理命令选择单轮或持续调度，逐文件状态实际由两个任务写入文件库。
Result<Void> JobExecutor::run(bool loopForever) {
  // 中断处理器的生命周期覆盖事件循环运行期间。
  SignalHandler signalHandler(this);
  // 注册中断信号，让命令可以请求协作式退出。
  signalHandler.registerSignalHandler(SIGINT);

  // 回调丢弃轮询结果，execLoop 若提前返回，run 收不到错误，也没有下一轮定时回调。
  eventBase_.scheduleAt([this]() { this->execLoop(); }, eventBase_.now());
  XLOGF(INFO, "Event loop started");
  // 根据命令传入的持续运行选项决定是否等待后续定时回调。
  if (loopForever)
    // 持续处理事件，直到收到退出请求。
    eventBase_.loopForever();
  else
    // 只运行一次事件循环，后台任务由调用者随后等待。
    eventBase_.loopOnce();
  XLOGF(INFO, "Event loop stopped");

  // 事件循环返回不表明作业已成功完成。
  return Void{};
}

// 两个阶段按各自的完成信号独立回收，不在这里判定作业成败。
template <typename T>
  requires std::is_base_of_v<Task, T>
Result<Void> JobExecutor::removeReadyTasks(std::map<JobId, T> &taskMap) {
  // 循环头没有递增操作，迭代位置只在擦除时更新。
  for (auto taskIter = taskMap.begin(); taskIter != taskMap.end();) {
    // 引用当前表项以检查对应协程的完成信号。
    auto &[_, task] = *taskIter;
    // 未就绪时在事件循环线程反复检查同一项，后面的停止查询和同一循环的信号回调都要等。
    if (task.isReady()) {
      XLOGF(INFO, "Removed stopped {} of {} from running task map", nameof::nameof_type<T>(), task.job());
      // 就绪后释放任务并取得下一位置，未读取业务结果或删除运行作业。
      taskIter = taskMap.erase(taskIter);
    }
  }

  // 只有遍历到表尾才将控制权交还给轮询流程。
  return Void{};
}

// 每轮先回收任务，再按停止优先的顺序分派数据库请求。
Result<Void> JobExecutor::execLoop() {
  // 先回收复制任务，使其不再占用启动额度。
  removeReadyTasks(copyTasks_);
  // 清理任务按自身完成信号回收，可能晚于同作业的复制任务。
  removeReadyTasks(cleanupTasks_);

  XLOGF(INFO, "Checking for new requests");
  // 两次查询共用一个顺序列表，全部查询完成后才开始执行。
  std::vector<JobInfo> jobs;

  {
    // 首次查询只选停止命令。
    std::array cmd{Command::Stop};
    // 只有运行中或排队中的作业进入停止候选集。
    std::array status{JobStatus::Running, JobStatus::Pending};

    // 作业库将命令条件与状态条件同时用于过滤。
    auto findRes = jobStore_->find(cmd, status);
    // 查询失败会在安排下一次定时回调之前返回。
    RETURN_AND_LOG_ON_ERROR(findRes);
    XLOGF(INFO, "Found {} stop requests", findRes->size());
    // 将停止请求放在列表前部，优先于本轮所有启动请求。
    jobs.insert(jobs.end(), findRes->begin(), findRes->end());
  }

  {
    // 第二次查询只选择启动命令。
    std::array cmd{Command::Start};
    // 已停止、运行中、待执行和新建记录都可能重新进入启动流程。
    std::array status{JobStatus::Stopped, JobStatus::Running, JobStatus::Pending, JobStatus::New};

    // 查询未排除本地运行表已有的编号。
    auto findRes = jobStore_->find(cmd, status);
    // 此次查询失败时前面收集的停止请求也尚未执行。
    RETURN_AND_LOG_ON_ERROR(findRes);
    XLOGF(INFO, "Found {} start requests", findRes->size());
    // 两次查询都省略排序参数，各组按行号升序处理，启动组不按作业优先级重排。
    jobs.insert(jobs.end(), findRes->begin(), findRes->end());
  }

  // 逐个分派请求，任一操作报错都会跳过本轮余下请求。
  for (const auto &job : jobs) {
    // 按数据库记录中的命令选择启动或停止流程。
    switch (job.req.cmd) {
      case Command::Start:
        // 启动成功时不使用响应内容，出错则直接结束本轮。
        RETURN_AND_LOG_ON_ERROR(startJob(job));
        break;
      case Command::Stop:
        // 停止响应中的状态在此没有继续写回或校验。
        RETURN_AND_LOG_ON_ERROR(stopJob(job));
        break;
      // 未定义命令不改变作业或任务表。
      case Command::Undefined:
        break;
    }
  }

  // 从本轮结束时刻起计算下一次轮询时间，前面的早退不会续排。
  eventBase_.scheduleAt([this]() { this->execLoop(); }, eventBase_.now() + config_.check_new_reqs_interval());
  // 返回时仅已安排下一轮，后台任务仍可继续执行。
  return Void{};
}

}  // namespace hf3fs::migration
