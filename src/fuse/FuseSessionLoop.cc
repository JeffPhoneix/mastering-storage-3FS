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
  // 这里修改调用线程的信号掩码，屏蔽失败就停止切换处理器。
  if (!Thread::blockInterruptSignals()) {
    XLOG(ERR, "Failed to block FUSE shutdown signals");
    // 通知挂载入口放弃创建挂载，避免在信号处理尚未就绪时接收请求。
    return false;
  }

  // folly::init() installs a fatal SIGTERM handler. libfuse only replaces
  // SIG_DFL, so hand SIGTERM over while it is still blocked, including any
  // stop request that arrived during application initialization.
  // 保持屏蔽时恢复默认处置，让 libfuse 能接管原先由 folly 处理的终止信号。
  if (std::signal(SIGTERM, SIG_DFL) == SIG_ERR) {
    XLOG(ERR, "Failed to reset the SIGTERM handler for FUSE");
    // 重置失败时跳过后续安装，当前线程仍屏蔽中断和终止信号。
    return false;
  }
  // 只有 libfuse 返回零才视为安装成功，调用方据此登记移除动作。
  return fuse_set_signal_handlers(session) == 0;
}

// 在会话可接收请求期间开放停机信号，并把循环结果转换为进程状态。
int runFuseSessionLoop(fuse_session *session, fuse_loop_config *config, bool singlethread) {
  // 先登记退出动作，让解除屏蔽失败的早退也经过同一收尾路径。
  SCOPE_EXIT {
    // Keep further stop requests from terminating the process between handler
    // removal, session destruction, and FuseApplication::stop().
    // 返回调用方前尝试重新屏蔽中断和终止信号，此处不再据此修改退出码。
    Thread::blockInterruptSignals();
  };

  // 挂载已经完成，此时才允许当前线程接收挂载准备期间积压的停机信号。
  if (!Thread::unblockInterruptSignals()) {
    XLOG(ERR, "Failed to unblock FUSE shutdown signals");
    // 无法解除屏蔽时不进入阻塞收包，返回失败让调用方卸载。
    return 1;
  }

  // 单线程直接分发，多线程使用调用方设置的描述符克隆策略和线程上限。
  const int ret = singlethread ? fuse_session_loop(session) : fuse_session_loop_mt(session, config);
  // libfuse returns the positive signal number for an orderly signal exit.
  // 正常返回或由中断、终止、挂断信号退出均记为成功，其余结果统一映射为失败。
  return ret == 0 || ret == SIGINT || ret == SIGTERM || ret == SIGHUP ? 0 : 1;
}

}  // namespace hf3fs::fuse
