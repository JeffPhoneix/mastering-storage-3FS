#include "suicide.h"

#include <signal.h>
#include <unistd.h>

namespace hf3fs {
// 两条核心服务关闭入口都将请求中的 graceful 原样传入。
Result<Void> suicide(bool graceful) {
  // 对当前进程发信号，正常关闭走 SIGTERM，强制关闭用无法捕获的 SIGKILL。
  if (::kill(getpid(), graceful ? SIGTERM : SIGKILL) != 0) {
    // 发送失败时保留信号名和系统错误，关闭协程据此提前返回。
    return MAKE_ERROR_F(StatusCode::kUnknown,
                        "send {} to self failed. errno={}. msg={}",
                        graceful ? "SIGTERM" : "SIGKILL",
                        errno,
                        strerror(errno));
  }
  // 能执行到这里仅说明发送成功，进程可能在关闭响应送达前退出。
  return Void{};
}
}  // namespace hf3fs
