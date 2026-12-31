#pragma once

#include <common/utils/Result.h>
#include <folly/Unit.h>
#include <folly/experimental/coro/Task.h>
#include <folly/experimental/coro/WithCancellation.h>
#include <type_traits>

namespace hf3fs {
// 将异步操作表示为 Folly 任务，调用方通过等待或显式调度驱动执行并取得 T。
template <typename T>
using CoTask = folly::coro::Task<T>;

// 把业务错误放入协程返回的 Result，无载荷成功时用 Void 占位以保留错误通道。
template <typename T>
using CoTryTask = CoTask<std::conditional_t<std::is_void_v<T>, hf3fs::Result<Void>, hf3fs::Result<T>>>;

// 默认将回调返回值按同步类型处理。
template <typename T>
struct IsCoTask : std::false_type {};

// 仅匹配直接的任务类型，带 Result 的任务也走异步分支。
template <typename T>
struct IsCoTask<CoTask<T>> : std::true_type {};

// 供 EcWorkerOperatorImpl 等在编译期选择是否需要等待回调。
template <typename T>
inline constexpr bool IsCoTaskV = IsCoTask<T>::value;

// 推导包装函数的返回类型时，普通值无需解包。
template <typename T>
struct RemoveCoroutine {
  // 原样保留同步回调的结果类型。
  using type = T;
};

// 对协程只剥去最外层任务，使调用者能区分等待后返回值与无返回值。
template <typename T>
struct RemoveCoroutine<CoTask<T>> {
  // 若任务返回 Result，这里仍保留完整的业务状态。
  using type = T;
};

// 等待方通过令牌接收取消请求，多个任务可以共享同一来源。
using CancellationToken = folly::CancellationToken;
// 发起方持有取消源并向已关联的操作发出停止请求。
using CancellationSource = folly::CancellationSource;
// 后台循环据此区分协作取消和需要报告的其他异常。
using OperationCancelled = folly::OperationCancelled;

}  // namespace hf3fs
