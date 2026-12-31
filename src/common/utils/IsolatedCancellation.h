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
  // 每个工作协程单独持有取消源，子操作在本地令牌上注册回调，减少对父令牌的争用。
  folly::CancellationSource local;
  // 在父令牌上只挂一个转发回调，FUSE 停止时由 cancelIos 发出取消请求。
  folly::CancellationCallback link(co_await folly::coro::co_current_cancellation_token,
                                   // 只向下转发取消，正常返回或异常退出时都先销毁回调，再销毁它引用的取消源。
                                   [&local] { local.requestCancellation(); });
  // Destruction removes the link before releasing local, including exceptions
  // and a parent cancellation racing task completion.
  // 透传任务结果，FuseClients::stop 发出取消后还会逐个等待工作协程的 future，再清理共享内存表。
  co_return co_await folly::coro::co_withCancellation(local.getToken(), std::move(task));
}

}  // namespace hf3fs
