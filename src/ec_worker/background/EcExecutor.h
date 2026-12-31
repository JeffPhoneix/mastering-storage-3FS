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

  // 扫描器传入服务实现和共享作业记录，提交成功后仍须等待任务回写编码结果。
  CoTryTask<Void> submit(EcWorkerOperatorImpl *impl, std::shared_ptr<JobInfo> jobInfo);
  // 取走当前登记的任务并同步等到它们结束，调用方随后逐项检查作业记录。
  Result<Void> join();
  // Reject new submissions and cancel all in-flight tasks, without waiting for them.
  // 停机时先通知任务取消，让仍在等待本轮结果的扫描器有机会退出。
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
  // 写锁保护源链与块编号到任务的映射，任务即使已完成也占用表项直到批量取走。
  folly::Synchronized<robin_hood::unordered_map<JobInfo::JobId, std::unique_ptr<EcTask>>> working_;
  // 执行器持有转换专用的缓冲池，各任务按需借用其中一块读取源数据。
  std::shared_ptr<net::RDMABufPool> rdmabufPool_;
  // 所有批次共享同一取消源，发出停止请求后后续提交也会检查到该状态。
  CancellationSource stopSource_;
};

}  // namespace hf3fs::ec_worker::server