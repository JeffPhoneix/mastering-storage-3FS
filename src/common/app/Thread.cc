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
// 在派生工作线程之前调整调用者的掩码，让新线程继承这两项屏蔽。
bool Thread::blockInterruptSignals() {
  // 临时集合只描述本次要追加的信号。
  sigset_t signalMask;  // signals to block

  // 从空集开始，避免屏蔽无关信号。
  sigemptyset(&signalMask);

  // 屏蔽终端中断，避免新建的工作线程接收进程级中断。
  sigaddset(&signalMask, SIGINT);
  // 终止请求也交给之后解除屏蔽的线程接收。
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
  // 单独构造要解除屏蔽的集合，无须访问工作线程的掩码。
  sigset_t signalMask;  // signals to unblock

  // 清空集合，以便保留其他信号原有的屏蔽状态。
  sigemptyset(&signalMask);

  // 恢复接收终端中断的能力。
  sigaddset(&signalMask, SIGINT);
  // 同时允许进程终止请求送达本线程。
  sigaddset(&signalMask, SIGTERM);

  // 直接移除两项，即使进入应用前它们已被屏蔽也会解除。
  int sigmaskRes = pthread_sigmask(SIG_UNBLOCK, &signalMask, nullptr);

  // 返回零才表示解除成功，其他线程仍保留各自的掩码。
  return (sigmaskRes == 0);
}

}  // namespace hf3fs
