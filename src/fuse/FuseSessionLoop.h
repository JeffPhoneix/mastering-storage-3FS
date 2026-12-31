#pragma once

// 会话由挂载主循环持有，信号安装和请求分发只借用它。
struct fuse_session;
// 多线程循环借用调用方配置，单线程路径无需读取该对象。
struct fuse_loop_config;

namespace hf3fs::fuse {

// Install before mounting, leaving SIGINT/SIGTERM blocked until the loop runs.
// The caller must remove the handlers before destroying the session.
// 挂载前在当前线程屏蔽中断和终止信号，成功后调用方负责在销毁会话前移除处理器。
bool installFuseSignalHandlers(fuse_session *session);

// Requires installFuseSignalHandlers(). Returns a process exit status, leaving
// SIGINT/SIGTERM blocked during caller cleanup.
// 安装处理器后才可进入分发循环，返回进程退出码前会尝试重新屏蔽两个停机信号。
int runFuseSessionLoop(fuse_session *session, fuse_loop_config *config, bool singlethread);

}  // namespace hf3fs::fuse
