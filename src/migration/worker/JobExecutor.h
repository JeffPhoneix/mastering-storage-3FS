#pragma once

#include <folly/io/async/EventBase.h>

#include "client/meta/MetaClient.h"
#include "client/mgmtd/IMgmtdClientForAdmin.h"
#include "client/storage/StorageClient.h"
#include "fbs/migration/SerdeService.h"
#include "migration/store/FileStore.h"
#include "migration/store/JobStore.h"
#include "migration/worker/CleanupTask.h"
#include "migration/worker/CopyTask.h"

namespace hf3fs::migration {

// 管理命令通过执行器提交作业，由事件循环调度每个作业的复制和清理任务。
class JobExecutor : public folly::MoveOnly {
 public:
  // 将数据库、任务线程池和调度周期配置集中交给执行器。
  class Config : public hf3fs::ConfigBase<Config> {
   public:
    // 两个状态库共用的数据库连接配置。
    CONFIG_OBJ(database, sql::DatabaseConfig);
    // 作业表名称及建表选项，保存请求和作业进度。
    CONFIG_OBJ(job_store, TypedStoreConfig);
    // 文件表名称及建表选项，保存每个文件的阶段和更新时间。
    CONFIG_OBJ(file_store, TypedStoreConfig);
    // 运行两类任务协程的线程池大小，默认三十二个线程。
    CONFIG_ITEM(num_exec_threads, uint32_t{32});
    // 启动作业时按复制任务表大小判断容量，默认上限六十四。
    CONFIG_ITEM(max_running_jobs, uint32_t{64});
    // 每轮正常结束后延迟多久调度下一轮，默认十秒，实际查询还要等任务回收结束。
    CONFIG_ITEM(check_new_reqs_interval, 10_s);
  };

 public:
  // 借用三个客户端和配置，复制调用者身份，数据库由初始化接口打开。
  JobExecutor(client::IMgmtdClientForAdmin &mgmtdClient,
              meta::client::MetaClient &metaClient,
              storage::client::StorageClient &storageClient,
              const flat::UserInfo &userInfo,
              const Config &config);

  // 打开作业库和文件库，提交或轮询前须检查初始化结果。
  Result<Void> initialize();

  // 先等待复制再等待清理，返回值不汇总各任务的业务结果。
  Result<Void> join();

  // 请求事件循环退出，再逐个取消并等待仍在表中的任务。
  Result<Void> terminate();

  // 插入作业并返回数据库分配的编号及当前状态，实际调度由轮询触发。
  Result<JobRsp> submit(const JobInfo &job);

  // 默认只调用一次 loopOnce，返回后由命令调用 join，排队中的作业不在等待范围内。
  Result<Void> run(bool loopForever = false);

 private:
  // 校验请求副本，容量不足时置为待执行，否则登记并调度两类任务。
  Result<JobRsp> startJob(JobInfo job);

  // 按请求编号查找本地作业，停止两类任务后尝试更新作业表。
  Result<JobRsp> stopJob(const JobInfo &job);

  // 为指定任务表构造并调度一个派生任务，作业引用来自运行表。
  template <typename T>
    requires std::is_base_of_v<Task, T>
  Result<Void> startTask(JobInfo &job, std::map<JobId, T> &taskMap);

  // 在指定阶段按编号停止任务，未找到时也视作已停止。
  template <typename T>
    requires std::is_base_of_v<Task, T>
  Result<Void> stopTask(const JobInfo &job, std::map<JobId, T> &taskMap);

  // 按异步结果是否就绪回收任务对象，不读取任务返回值。
  template <typename T>
    requires std::is_base_of_v<Task, T>
  Result<Void> removeReadyTasks(std::map<JobId, T> &taskMap);

  // 先回收任务再查询停止和启动请求，成功走到末尾才安排下一轮。
  Result<Void> execLoop();

 private:
  // 信号处理器需要把中断回调绑定到本执行器的事件循环。
  friend class SignalHandler;

  // 启动每个任务时向管理客户端取路由并核对目标链表。
  client::IMgmtdClientForAdmin &mgmtdClient_;
  // 两类任务共用此客户端查询和变更 inode 布局。
  meta::client::MetaClient &metaClient_;
  // 存储客户端供列块和提交批量复制操作使用。
  storage::client::StorageClient &storageClient_;
  // 当前初始化使用局部数据库句柄交给两个状态库，未给此成员赋值。
  std::shared_ptr<sql::Database> db_;
  // 执行器持有作业库，后台任务借用它写入进度。
  std::unique_ptr<JobStore> jobStore_;
  // 执行器持有文件库，供复制登记和清理轮询共用。
  std::unique_ptr<FileStore> fileStore_;
  // 从命令行环境复制的请求身份，传给每个新任务。
  const flat::UserInfo userInfo_;
  // 配置由外部持有，轮询期间还会读取容量和时间间隔。
  const Config &config_;
  // 承载调度定时回调及中断信号的事件循环。
  folly::EventBase eventBase_;
  // 复制和清理协程共用此线程池，任务数可多于线程数。
  folly::CPUThreadPoolExecutor cpuExecutor_;
  // 两个任务共用表内作业，停止或回收任务都保留表项，同一执行器再次登记该编号会失败。
  std::map<JobId, JobInfo> runningJobs_;
  // 按作业号保存复制任务，其大小还用于判断是否允许启动。
  std::map<JobId, CopyTask> copyTasks_;
  // 清理任务可在复制结束后继续等待过渡期，单独跟踪其完成信号。
  std::map<JobId, CleanupTask> cleanupTasks_;
};

}  // namespace hf3fs::migration
