#pragma once

#include <cstddef>
#include <folly/Function.h>
#include <folly/executors/IOThreadPoolExecutor.h>
#include <folly/executors/thread_factory/NamedThreadFactory.h>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <utility>

#include "common/monitor/Recorder.h"

// 会话由主循环创建和销毁，通知器仅借用指针。
struct fuse_session;

namespace hf3fs::fuse {

// 把可能阻塞的内核通知移到专用线程，并为同步发送和关闭划定会话可用期。
class FuseNotifier {
 public:
  // 析构复用显式停机流程，已关闭时不会再等待线程池。
  ~FuseNotifier() { close(); }

  // 挂载初始化时按配置建立通知线程池，生产者须在启动后才投递。
  void start(size_t threads) {
    // 只有 add 投递的任务使用这个线程池，直接调用 notify 仍可能阻塞调用线程。
    executor_ =
        std::make_unique<folly::IOThreadPoolExecutor>(threads,
                                                      std::make_shared<folly::NamedThreadFactory>("NotifyInvalThread"));
  }

  // 主循环在创建会话成功后发布指针，销毁前由关闭流程撤回。
  void setSession(fuse_session *session) {
    // 独占锁等待所有借用旧指针的发送回调退出，避免在调用中途更换会话。
    std::unique_lock lock(mutex_);
    // 只更新发送目标，不接管 libfuse 的释放职责。
    session_ = session;
  }

  // fuse.notifier.task.current counts queued plus running tasks and stays above
  // zero while a task is stuck; succ_latency is enqueue to completion.
  // 把任务所有权交给执行器，调用方返回时任务可能仍在排队。
  void add(folly::Func task) {
    // 一次投递只记一个任务，即使它依次通知多个目录项并代为回复请求。
    static monitor::OperationRecorder recorder("fuse.notifier.task");
    // 入队前创建计时凭据并随可移动闭包保存，排队等待也计入耗时。
    executor_->add([task = std::move(task), guard = recorder.record()]() mutable {
      // 例如 Blob 删除任务在通知返回后才唤醒等待提交结果的协程。
      task();
      // 记录任务正常返回，单次内核通知的错误由 timedNotify 另行统计。
      guard.succ();
    });
  }

  // 同步借用会话调用发送函数，未安装会话或已关闭时跳过回调。
  template <typename Notify>
  void notify(Notify &&send) {
    // 共享锁覆盖检查和整个发送过程，允许多个通知并发，同时阻止关闭方清空指针。
    std::shared_lock lock(mutex_);
    // 仅在会话仍有效时就地调用，调用方可用栈上变量接收返回码。
    if (session_) std::forward<Notify>(send)(session_);
  }

  // Producers of queued work must stop first. Direct notifications may race
  // close(), but none can access the session after it returns.
  // 调用方须先停止投递，close 与 add 之间没有锁来保护执行器的生命周期。
  void close() {
    // 显式停止与析构共用一次关闭，后来的调用等待首次清理结束。
    std::call_once(closed_, [&] {
      // Queued tasks may own a FUSE reply or wake a waiting coroutine.
      // 仅等待已启动的执行器，等待期间不占会话锁，以便队内任务仍能发送。
      if (executor_) executor_->join();
      {
        // 队列排空后再独占会话锁，等并发直发的最后一次借用结束。
        std::unique_lock lock(mutex_);
        // 后续缓存通知将跳过发送，主循环还要单独关闭轮询通知才能销毁会话。
        session_ = nullptr;
      }
      // 离开会话临界区后释放已停止的线程池。
      executor_.reset();
    });
  }

 private:
  // 线程池只由通知器拥有，投递与销毁的顺序由外层停机流程约束。
  std::unique_ptr<folly::IOThreadPoolExecutor> executor_;
  // 读端覆盖会话借用，写端保护发布和撤回，不负责串行化任务入队。
  std::shared_mutex mutex_;
  // 空指针表示当前没有可借用的内核会话。
  fuse_session *session_ = nullptr;
  // 一次性关闭标记随通知器存活，重新安装会话不会重置它。
  std::once_flag closed_;
};

}  // namespace hf3fs::fuse
