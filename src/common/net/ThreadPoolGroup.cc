#include "ThreadPoolGroup.h"

#include <folly/experimental/coro/Sleep.h>
#include <folly/experimental/coro/ViaIfAsync.h>
#include <folly/logging/xlog.h>

#include "common/monitor/Recorder.h"
#include "common/utils/Duration.h"

namespace hf3fs::net {

// 在后台执行器中定期读取四组线程状态，关停时通过休眠取消退出。
CoTask<void> ThreadPoolGroup::collectStatsPeriodically() {
  XLOGF(DBG3, "Collecting stats of thread pool group '{}'", fullname_);
  // 每轮先休眠再依次采样，上一轮报告耗时也会影响下一轮开始时间。
  while (true) {
    XLOGF(DBG3, "Scheduled a stats collection task for thread pool group '{}'", fullname_);
    // 挂起两秒并把等待异常转成可检查的结果，避免占住后台线程。
    auto result = co_await folly::coro::co_awaitTry(folly::coro::sleep(2_s));
    // 停机取消和其他休眠异常都会结束周期任务。
    if (result.hasException()) {
      // 跳过本轮报告，直接走协程完成路径。
      break;
    }
    // 汇总处理请求的执行器线程数和队列负载。
    procThreadPoolReporter_.report();
    // 单独采集异步收发任务积压，便于与业务处理队列区分。
    ioThreadPoolReporter_.report();
    // 记录承载当前协程的后台组整体负载。
    bgThreadPoolReporter_.report();
    // 从连接线程池读取事件线程及待执行任务的统计。
    connThreadPoolReporter_.report();
  }
  XLOGF(WARN, "Stop to collect stats of thread pool group '{}'", fullname_);
  // 结束协程，使停机方保存的等待结果就绪。
  co_return;
}

// 上层先停止借用执行器的组件，再由首次调用者汇合整个线程池组。
void ThreadPoolGroup::stopAndJoin() {
  XLOGF(WARN, "Stopping thread pool group '{}'", fullname_);
  // stop scheduled executor
  // 原子交换同时取得先前状态，只有读到未停止的调用者负责关闭。
  bool stopping = stopping_.exchange(true);
  // 若已有关闭者，不能再次等待同一个采样结果或重复汇合。
  if (stopping) {
    // 重复调用立即返回，不等待先前调用者完成关闭。
    return;
  }
  // 趁后台线程池仍可执行协程时请求中断采样休眠。
  cancel_.requestCancellation();
  // 只有构造时实际启动了采样才有有效的完成结果。
  if (future_.valid()) {
    // 等采样协程不再访问任何池后，才开始逐组汇合。
    future_.wait();
  }
  // join thread pools
  XLOGF(INFO, "thread pool group {} join procThreadPool", fullname_);
  // 先等待处理组各执行器结束，收发和连接执行器此时仍在。
  procThreadPool_.join();
  XLOGF(INFO, "thread pool group {} join ioThreadPool", fullname_);
  // 接着等待收发组完成，包括持有连接引用的读写任务。
  ioThreadPool_.join();
  XLOGF(INFO, "thread pool group {} join bgThreadPool", fullname_);
  // 采样已退出，此时可汇合后台任务所在的执行器组。
  bgThreadPool_.join();
  XLOGF(INFO, "thread pool group {} join connThreadPool", fullname_);
  // 最后汇合提供 EventBase 的连接线程池，完成首次调用者的关闭流程。
  connThreadPool_.join();
  XLOGF(WARN, "All thread pools of '{}' stopped", fullname_);
}

}  // namespace hf3fs::net
