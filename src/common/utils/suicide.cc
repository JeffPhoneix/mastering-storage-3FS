#include "suicide.h"

#include <signal.h>
#include <unistd.h>

namespace hf3fs {
// ShutdownOperation 和 NewCoreService 都在尝试构造关闭响应前向自身发信号。
Result<Void> suicide(bool graceful) {
  // 默认主循环装好处理函数后，SIGTERM 会请求退出循环，SIGKILL 则无法被捕获。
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
