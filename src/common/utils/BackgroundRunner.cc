#include "BackgroundRunner.h"

#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/logging/xlog.h>

#include "UtcTime.h"

namespace hf3fs {
// 固定执行器模式在构造时接管调用方传入的保活令牌。
BackgroundRunner::BackgroundRunner(folly::Executor::KeepAlive<> executor) {
  // 空令牌无法作为调度目标，现有实现按致命错误处理。
  XLOGF_IF(FATAL, !executor, "empty executor!");
  // 将令牌保存在成员中供多次启动复用。
  executor_ = std::move(executor);
}

// 组模式仅记录地址，推迟到每次提交时选择线程池。
BackgroundRunner::BackgroundRunner(CPUExecutorGroup &executor) { executor_ = &executor; }

// 登记周期任务，名称用于追踪同一回调的各轮执行。
bool BackgroundRunner::start(String taskName, TaskGetter taskGetter, IntervalGetter intervalGetter) {
  // 从检查停止标志到发起调度都与 stopAll 互斥。
  auto lock = std::unique_lock(mutex_);
  // 停机一旦开始，即使旧任务都已退出也不再接受新任务。
  if (stopping_) {
    // 拒绝时未增加计数，无需另行通知等待者。
    return false;
  }
  // 先登记再提交，返回的旧计数为零表示开始新一批任务。
  if (auto n = latch_.increase(); n == 0) {
    // 清除已发布的旧信号，上一批从计数归零到投递 Baton 之间不受入口锁保护。
    latch_.reset();
  }
  // 将回调移入运行协程并绑定整批任务共用的取消令牌。
  co_withCancellation(cancel_.getToken(), run(std::move(taskName), std::move(taskGetter), std::move(intervalGetter)))
      // 固定本次循环的执行器，后续各轮不再重新选池。
      .scheduleOn(getExecutor())
      // 异步启动后由计数器跟踪退出，此处不等待返回的 future。
      .start();
  // 调度已发起，首轮可能尚未执行。
  return true;
}

// 一次性任务与周期任务共用同一套停止和计数协议。
bool BackgroundRunner::startOnce(String taskName, TaskGetter taskGetter) {
  // 持锁完成检查与登记，停止方须等本次提交结束后才能关闭入口。
  auto lock = std::unique_lock(mutex_);
  // 已发出停止请求时不再创建一次性协程。
  if (stopping_) {
    // 将拒绝结果直接交给调用者，回调不会进入运行循环。
    return false;
  }
  // 增加一个待收尾项，仅在此前没有任务时重置完成信号。
  if (auto n = latch_.increase(); n == 0) {
    // 复用计数器时去掉上次完成状态。
    latch_.reset();
  }
  // 传入空的间隔回调，使运行循环在首轮结束后退出。
  co_withCancellation(cancel_.getToken(), run(std::move(taskName), std::move(taskGetter), IntervalGetter{}))
      // 用与周期任务相同的规则选择本次执行位置。
      .scheduleOn(getExecutor())
      // 发起执行后无需调用者保存等待句柄。
      .start();
  // 表示接受登记，若随后停机则首轮也可能跳过。
  return true;
}

// 析构时兜底处理调用方尚未等完的后台任务。
BackgroundRunner::~BackgroundRunner() {
  // 快速检查计数，已归零时无需进入阻塞等待。
  if (!latch_.tryWait()) {
    // 同步驱动停止协程，等待运行循环结束对成员的使用。
    folly::coro::blockingWait(stopAll());
  }
  // 切换到空指针分支，释放固定令牌或解除对外部组的借用。
  executor_ = (CPUExecutorGroup *)nullptr;
  XLOGF(DBG, "BackgroundRunner: destructed");
}

// 根据构造时保存的执行器来源获取本次调度令牌。
folly::Executor::KeepAlive<> BackgroundRunner::getExecutor() {
  // 用重载分别处理持有令牌和借用执行器组两种情况。
  struct Visitor {
    // 按值返回令牌，保留成员中的原令牌供其他任务使用。
    folly::Executor::KeepAlive<> operator()(folly::Executor::KeepAlive<> executor) const noexcept { return executor; }

    // 从外部组轮选一个池并为本次任务取得保活令牌。
    folly::Executor::KeepAlive<> operator()(CPUExecutorGroup *executor) const noexcept { return &executor->pickNext(); }
  };
  // 只调用当前变体对应的重载。
  return std::visit(Visitor{}, executor_);
}

// 先禁止新登记，再等待已接受的所有循环自行退出。
CoTask<void> BackgroundRunner::stopAll() {
  XLOGF(DBG, "BackgroundRunner: start to execute stopAll");
  {
    // 与两个启动入口共用互斥锁，确保看到它们登记的计数。
    auto lock = std::unique_lock(mutex_);
    // 循环只在轮首检查停止标志，已通过检查的回调仍可能在此后启动。
    stopping_ = true;
    // 通知支持取消的等待点，正在执行的回调仍需自行返回。
    cancel_.requestCancellation();
  }
  // 解锁后检查计数，非零时等待 Baton 通知，恢复后不再复查计数。
  co_await latch_.wait();
  XLOGF(DBG, "BackgroundRunner: finish to execute stopAll");
}

// 串行执行每轮任务并从轮次起点计算剩余等待时间。
CoTask<void> BackgroundRunner::run(String taskName, TaskGetter taskGetter, IntervalGetter intervalGetter) {
// 两个等待点共用异常分流，取消跳出外层循环，其他捕获到的异常触发致命日志。
#define HANDLE_CO_TRY_EXCEPTION()                                                             \
  if (UNLIKELY(res.hasException())) {                                                         \
    if (res.hasException<OperationCancelled>()) {                                             \
      XLOGF(DBG, "BackgroundRunner: {} is cancelled.", taskName);                             \
      break;                                                                                  \
    }                                                                                         \
    XLOGF(FATAL, "BackgroundRunner: {} has exception: {}", taskName, res.exception().what()); \
  }

  XLOGF(INFO, "BackgroundRunner: {} start", taskName);
  // 首轮也检查停止标志，排队期间收到停止请求可直接进入收尾。
  for (int64_t i = 1; !stopping_; ++i) {
    XLOGF(DBG, "BackgroundRunner: {} round {} start", taskName, i);
    // 使用单调时钟记录轮次起点，把任务自身耗时计入周期。
    auto start = SteadyClock::now();
    // 先调用工厂再交给 co_awaitTry，工厂同步抛出的异常不经过下方分流。
    auto res = co_await co_awaitTry(taskGetter());
    // 若本轮因取消结束，跳过间隔回调并统一释放资源。
    HANDLE_CO_TRY_EXCEPTION();

    // 一次性任务没有间隔提供者。
    if (!intervalGetter) {
      // 完成唯一一轮后直接转入收尾。
      break;
    }

    // 即使任务执行期间收到停机请求，只要任务正常返回，仍会调用间隔函数。
    auto interval = intervalGetter().asUs();
    // 纳秒数向零截断，不足一微秒的正间隔也会结束循环。
    if (interval == 0_us) {
      // 本次登记就此结束，不会等待配置再次变为非零。
      break;
    }

    // 在任务和间隔回调结束后重新采样时钟。
    auto now = SteadyClock::now();
    // 任务已耗尽周期或换算后间隔为负时不睡眠，直接回到轮首复查停止标志。
    if (now < start + interval) {
      // 按采样时的剩余整微秒请求相对睡眠，实际恢复时间还受调度影响。
      auto sleepTime = std::chrono::duration_cast<std::chrono::microseconds>(start + interval - now);
      XLOGF(DBG, "BackgroundRunner: {} wait {}us for next round", taskName, sleepTime.count());
      // 协程睡眠期间让出执行线程，并允许取消令牌中断等待。
      auto res = co_await co_awaitTry(folly::coro::sleep(sleepTime));
      // 睡眠被取消时同样走循环外的计数归还路径。
      HANDLE_CO_TRY_EXCEPTION();
    }
  }
  // release all captured resources before stopAll finished
  // 先销毁任务闭包，释放它持有的业务对象引用。
  taskGetter = TaskGetter{};
  // 同时释放间隔闭包，防止等待方返回后仍持有配置相关资源。
  intervalGetter = IntervalGetter{};

  XLOGF(INFO, "BackgroundRunner: {} stopped", taskName);

  // 每个登记项只减一次，最后一个归还者通过 Baton 通知停机等待方。
  latch_.countDown();

#undef HANDLE_CO_TRY_EXCEPTION
}
}  // namespace hf3fs
