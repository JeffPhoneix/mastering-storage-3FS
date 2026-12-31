#pragma once

#include <atomic>
#include <folly/Executor.h>
#include <variant>

#include "CPUExecutorGroup.h"
#include "Coroutine.h"
#include "CountDownLatch.h"
#include "Duration.h"

namespace hf3fs {
// 管理一批共用取消源的后台协程，每个登记项独立执行，停机时统一等候。
class BackgroundRunner {
 public:
  // 持有固定执行器的保活令牌，后续所有任务都调度到这里。
  explicit BackgroundRunner(folly::Executor::KeepAlive<> executor);
  // 借用执行器组并在每次启动时轮选，调用方须维持组的生命周期。
  explicit BackgroundRunner(CPUExecutorGroup &executor);

  // 仍有登记项时同步等待收尾，析构线程不能阻断这些任务继续执行。
  ~BackgroundRunner();

  // 每轮重新创建一个可等待的任务，上一轮返回后才会调用下一次。
  using TaskGetter = std::function<CoTask<void>()>;
  // 每轮正常完成后读取目标周期，截为整微秒后为零就结束本次登记。
  using IntervalGetter = std::function<Duration()>;
  // 以名称标识日志并登记周期任务，返回成功只表示已启动调度。
  bool start(String taskName, TaskGetter taskGetter, IntervalGetter intervalGetter);
  // 至多调用一次任务工厂，返回的协程可自行循环，停机后登记返回 false。
  bool startOnce(String taskName, TaskGetter taskGetter);
  // 关闭入口并请求协作取消，只跟踪登记的协程，回调另行投递的工作由接收方收尾。
  CoTask<void> stopAll();

 private:
  // 将固定令牌或轮选得到的线程池统一转换为调度所需的令牌。
  folly::Executor::KeepAlive<> getExecutor();
  // 按值保存名称和两个回调，使其跨越任务执行与睡眠期间的挂起点。
  CoTask<void> run(String taskName, TaskGetter taskGetter, IntervalGetter intervalGetter);

  // 初始允许启动，停止后不再复位，循环无需持互斥锁即可检查。
  std::atomic_bool stopping_ = false;
  // 固定模式持有令牌，组模式只存外部对象地址。
  std::variant<folly::Executor::KeepAlive<>, CPUExecutorGroup *> executor_;
  // 所有运行循环从同一来源取得令牌，一次请求即可通知整批任务。
  CancellationSource cancel_;
  // 统计尚未收尾的运行循环，计数粒度为登记项而非执行轮数。
  CountDownLatch<> latch_;
  // 串行化登记与停机请求，运行协程退出时不持这把锁。
  std::mutex mutex_;
};
}  // namespace hf3fs
