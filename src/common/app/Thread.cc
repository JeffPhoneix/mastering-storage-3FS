#include "common/app/Thread.h"

#include <sys/signal.h>

namespace hf3fs {

/**
 * Block signals SIGINT and SIGTERM for the calling pthread.
 *
 * Note: Blocked signals will be inherited by child threads.
 *
 * Note: This is important to make, because Linux can direct a SIGINT to any thread that has a
 * handler registered; so we need this to make sure that only the main thread (and not the worker
 * threads) receive a SIGINT, e.g. if a user presses CTRL+C.
 */
// 应用在创建工作线程前屏蔽退出信号，FUSE 还会在会话循环返回时重新屏蔽它们。
bool Thread::blockInterruptSignals() {
  sigset_t signalMask;  // signals to block

  // 从空集开始，避免屏蔽无关信号。
  sigemptyset(&signalMask);

  // 只把中断和终止加入待屏蔽集合，SIGUSR1 和 SIGUSR2 沿用原掩码。
  sigaddset(&signalMask, SIGINT);
  sigaddset(&signalMask, SIGTERM);

  // 把两项并入当前掩码，不保存旧掩码供以后恢复。
  int sigmaskRes = pthread_sigmask(SIG_BLOCK, &signalMask, nullptr);

  // 这里只报告 pthread 操作结果，应用基类没有据此中断启动。
  return (sigmaskRes == 0);
}

/**
 * Unblock the signals (e.g. SIGINT) that were blocked with blockInterruptSignals().
 */
// 默认主循环装好处理函数后，在本线程重新允许中断与终止信号。
bool Thread::unblockInterruptSignals() {
  sigset_t signalMask;  // signals to unblock

  // 清空集合，以便保留其他信号原有的屏蔽状态。
  sigemptyset(&signalMask);

  sigaddset(&signalMask, SIGINT);
  sigaddset(&signalMask, SIGTERM);

  // 直接移除两项，即使进入应用前它们已被屏蔽也会解除。
  int sigmaskRes = pthread_sigmask(SIG_UNBLOCK, &signalMask, nullptr);

  // 默认主循环忽略失败，FUSE 会话循环则在解除失败时返回 1。
  return (sigmaskRes == 0);
}

}  // namespace hf3fs
