#pragma once

#include "common/app/ApplicationBase.h"
#include "common/utils/suicide.h"
#include "core/utils/ServiceOperation.h"
#include "fbs/core/service/Rpc.h"

namespace hf3fs::core {

// CoreService 的关闭操作向承载服务的整个进程发信号，影响同进程内的其他服务。
struct ShutdownOperation : ServiceOperationWithMetric<"CoreService", "Shutdown", "op"> {
  // graceful 默认为真，允许应用主循环接到退出通知后执行清理。
  ShutdownReq req_;

  // 保存入口传入的关闭方式，直到服务协程调用 handle 时才发送信号。
  explicit ShutdownOperation(ShutdownReq req)
      : req_(std::move(req)) {}

  // 基类用 Shutdown 和请求编号标记发起关闭的日志，进程退出前可能来不及记录完成。
  String toStringImpl() const final { return "Shutdown"; }

  // 只检查向自身发送信号的结果，服务协程不等待主循环退出。
  CoTryTask<ShutdownRsp> handle() {
    // 默认主循环安装的 SIGTERM 处理器置位 exitLoop 并通知等待者，主循环返回后才由 run 调用 stop。
    // 强制关闭改发 SIGKILL，跳过应用清理；任一信号发送失败都返回 kUnknown。
    CO_RETURN_ON_ERROR(suicide(req_.graceful));
    // 信号发送成功才尝试返回空响应，进程终止可能早于客户端收到应答。
    co_return ShutdownRsp::create();
  }
};

}  // namespace hf3fs::core
