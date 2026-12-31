#include "FuseSessionLoop.h"

#include <csignal>
#include <folly/ScopeGuard.h>
#include <folly/logging/xlog.h>

// 选择支持独立循环配置对象的 libfuse 低层接口版本。
#define FUSE_USE_VERSION 312
#include <fuse_lowlevel.h>

#include "common/app/Thread.h"

namespace hf3fs::fuse {

// 在挂载前将停机信号交给 libfuse，使信号能够请求当前会话退出。
bool installFuseSignalHandlers(fuse_session *session) {
  // 只修改调用线程的掩码，框架入口在 run 开头已尝试屏蔽，这里再次检查操作结果。
  if (!Thread::blockInterruptSignals()) {
    XLOG(ERR, "Failed to block FUSE shutdown signals");
    // 主循环已创建会话，返回失败会销毁会话并跳过挂载。
    return false;
  }

  // folly::init() installs a fatal SIGTERM handler. libfuse only replaces
  // SIG_DFL, so hand SIGTERM over while it is still blocked, including any
  // stop request that arrived during application initialization.
  // 信号处置由进程共享，这里只重置 SIGTERM，之前的屏蔽操作不会改变其他已有线程的掩码。
  if (std::signal(SIGTERM, SIG_DFL) == SIG_ERR) {
    XLOG(ERR, "Failed to reset the SIGTERM handler for FUSE");
    // 重置失败时跳过后续安装，当前线程仍屏蔽中断和终止信号。
    return false;
  }
  // 仅当 libfuse 返回零时主循环才登记移除动作，安装失败时本函数不会恢复原 SIGTERM 处理器。
  return fuse_set_signal_handlers(session) == 0;
}

// 在会话可接收请求期间开放停机信号，并把循环结果转换为进程状态。
int runFuseSessionLoop(fuse_session *session, fuse_loop_config *config, bool singlethread) {
  // 先登记退出动作，让解除屏蔽失败的早退也经过同一收尾路径。
  SCOPE_EXIT {
    // Keep further stop requests from terminating the process between handler
    // removal, session destruction, and FuseApplication::stop().
    // 调用方卸载前重新屏蔽 SIGINT 和 SIGTERM，不恢复进入时的旧掩码，操作失败也不改退出码。
    Thread::blockInterruptSignals();
  };

  // 挂载已经完成，此时才允许当前线程接收挂载准备期间积压的停机信号。
  if (!Thread::unblockInterruptSignals()) {
    XLOG(ERR, "Failed to unblock FUSE shutdown signals");
    // 无法解除屏蔽时不进入阻塞收包，返回失败让调用方卸载。
    return 1;
  }

  // 单线程只限制 libfuse 的收包分发，读写回调仍可向 AsyncFuse 的协程池投递任务。
  const int ret = singlethread ? fuse_session_loop(session) : fuse_session_loop_mt(session, config);
  // libfuse returns the positive signal number for an orderly signal exit.
  // 只有零和这三个正信号编号映射为成功，负错误码和其他返回值一律转为 1。
  return ret == 0 || ret == SIGINT || ret == SIGTERM || ret == SIGHUP ? 0 : 1;
}

}  // namespace hf3fs::fuse
