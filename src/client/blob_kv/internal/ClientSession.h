#pragma once

#include <algorithm>
#include <chrono>
#include <folly/experimental/coro/Sleep.h>
#include <folly/logging/xlog.h>

#include "client/mgmtd/IMgmtdClientForClient.h"

namespace hf3fs::blob_kv::internal {

// 自动续期可能已先行登记会话，运行时仍要等自己的显式续期成功才继续启动。
/// Establish the initial client session across transient mgmtd failures.
/// Subsequent renewals are handled by MgmtdClientForClient's background task.
inline CoTryTask<void> establishClientSession(client::IMgmtdClientForClient &mgmtdClient) {
  // 首次失败后协程等待十毫秒，构造线程仍阻塞在 blockingWait。
  auto retryInterval = std::chrono::milliseconds(10);
  // 单次退避最多一秒，管理请求自身的耗时另计。
  constexpr auto maxRetryInterval = std::chrono::milliseconds(1000);
  // 每次调用覆盖上次结果，耗尽次数时仍能向构造方交回最后的错误。
  Result<Void> result = Void{};
  // 每个存储角色最多显式调用四十次，管理客户端内部重发和后台续期不占此额度。
  for (int retryCount = 0; retryCount < 40; ++retryCount) {
    // 显式和后台续期在同一队列串行执行，版本过旧时下层修正下次请求，当前调用仍报错。
    result = co_await mgmtdClient.extendClientSession();
    // 收到成功结果即可结束启动等待，无须等下一轮后台续期。
    if (result) break;
    XLOGF(CRITICAL, "Try to establish client session failed: {}\nretryCount: {}", result.error(), retryCount);
    // 对所有返回错误都退避，第四十次失败也要等完最后一秒才退出。
    co_await folly::coro::sleep(retryInterval);
    // 将下一次等待翻倍并限制上界，避免持续失败时无限延长。
    retryInterval = std::min(2 * retryInterval, maxRetryInterval);
  }
  // makeMgmtdClient 将耗尽尝试后的最后一个错误转为构造异常。
  co_return result;
}

}  // namespace hf3fs::blob_kv::internal
