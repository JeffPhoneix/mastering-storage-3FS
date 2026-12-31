#pragma once

// 会话由挂载主循环持有，信号安装和请求分发只借用它。
struct fuse_session;
// 多线程循环借用调用方配置，单线程路径无需读取该对象。
struct fuse_loop_config;

namespace hf3fs::fuse {

// Install before mounting, leaving SIGINT/SIGTERM blocked until the loop runs.
// The caller must remove the handlers before destroying the session.
// 会话创建后、挂载前调用，成功时当前线程仍屏蔽 SIGINT 和 SIGTERM，调用方须在销毁会话前移除处理器。
bool installFuseSignalHandlers(fuse_session *session);

// Requires installFuseSignalHandlers(). Returns a process exit status, leaving
// SIGINT/SIGTERM blocked during caller cleanup.
// 安装处理器并挂载成功后调用，解除屏蔽失败也返回 1，调用方仍须卸载。
int runFuseSessionLoop(fuse_session *session, fuse_loop_config *config, bool singlethread);

}  // namespace hf3fs::fuse
