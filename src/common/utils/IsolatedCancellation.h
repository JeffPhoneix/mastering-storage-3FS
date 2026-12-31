#pragma once

#include <folly/CancellationToken.h>
#include <utility>

#include "common/utils/Coroutine.h"

namespace hf3fs {

// Link a long-lived task to its parent with one callback. Descendants register
// callbacks on the task-local state instead of contending on the parent. The
// task must not already have an explicit cancellation-token override.
// 为未显式覆盖取消令牌的任务隔离回调，FUSE 为每个长期运行的环形队列工作协程包装一次。
template <typename T>
CoTask<T> withIsolatedCancellation(CoTask<T> task) {
  // 取消源随包装协程帧存活，让同一工作协程的子操作共享本地取消状态。
  folly::CancellationSource local;
  // 在父令牌上只挂一个转发回调，FUSE 停止时由 cancelIos 发出取消请求。
  folly::CancellationCallback link(co_await folly::coro::co_current_cancellation_token,
                                   // 回调只向本地传播取消，先析构的 link 会在 local 销毁前解除引用关系。
                                   [&local] { local.requestCancellation(); });
  // Destruction removes the link before releasing local, including exceptions
  // and a parent cancellation racing task completion.
  // 将任务移交给本地令牌并等待其结束，父方仍须等待工作协程退出才能回收资源。
  co_return co_await folly::coro::co_withCancellation(local.getToken(), std::move(task));
}

}  // namespace hf3fs
