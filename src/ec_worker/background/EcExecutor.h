#pragma once

#include <folly/io/async/EventBase.h>

#include "client/meta/MetaClient.h"
#include "client/mgmtd/IMgmtdClientForAdmin.h"
#include "client/storage/StorageClient.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/RobinHood.h"
#include "ec_worker/background/EcTask.h"
#include "ec_worker/service/EcWorkerConfig.h"
#include "fbs/migration/SerdeService.h"

namespace hf3fs::ec_worker::server {

// 后台扫描器用同一个执行器登记本轮各源链的转换任务，并在读取结果前统一等待。
class EcExecutor : public folly::MoveOnly {
 public:
  // 配置须在执行器使用期间有效，存储请求身份则由执行器自行保存一份。
  EcExecutor(const EcConvertConfig &config, const flat::UserInfo &userInfo);

  // 提交成功只表示任务已调度，扫描器须等本轮所有 submit 返回后再调用 join。
  CoTryTask<Void> submit(EcWorkerOperatorImpl *impl, std::shared_ptr<JobInfo> jobInfo);
  // 取走当前登记的任务并同步等到它们结束，调用方随后逐项检查作业记录。
  Result<Void> join();
  // Reject new submissions and cancel all in-flight tasks, without waiting for them.
  // 停机时发出取消请求，已启动的任务何时退出取决于下游等待点。
  void requestStop();
  // 扫描器退出后调用，收回因扫描提前结束而留在表中的任务。
  Result<Void> terminate();

 private:
  // 保留服务的转换配置引用，提交时按缓冲区数量计算登记上限。
  const EcConvertConfig &cfg_;
  // 服务将此身份的用户编号设为 kEcWorkerUid，编码请求沿用该身份。
  flat::UserInfo userInfo_;
  // 承载编码协程的线程池与运行定时扫描的后台线程池分开。
  folly::CPUThreadPoolExecutor cpuExecutor_;
  // 写锁只保护任务表的查重、登记和移交，解锁后的启动与回收靠调用顺序错开。
  folly::Synchronized<robin_hood::unordered_map<JobInfo::JobId, std::unique_ptr<EcTask>>> working_;
  // 执行器持有转换专用的缓冲池，各任务按需借用其中一块读取源数据。
  std::shared_ptr<net::RDMABufPool> rdmabufPool_;
  // 所有批次共享同一取消源，发出停止请求后后续提交也会检查到该状态。
  CancellationSource stopSource_;
};

}  // namespace hf3fs::ec_worker::server