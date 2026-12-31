#pragma once

#include <algorithm>
#include <chrono>
#include <folly/experimental/coro/Sleep.h>
#include <folly/logging/xlog.h>

#include "client/mgmtd/IMgmtdClientForClient.h"

namespace hf3fs::blob_kv::internal {

// 启动方等待一次明确成功的会话应答，后台自动续期是否启用由管理客户端配置决定。
/// Establish the initial client session across transient mgmtd failures.
/// Subsequent renewals are handled by MgmtdClientForClient's background task.
inline CoTryTask<void> establishClientSession(client::IMgmtdClientForClient &mgmtdClient) {
  // 首次失败只让出协程十毫秒，后续连续失败再延长间隔。
  auto retryInterval = std::chrono::milliseconds(10);
  // 单次退避最多一秒，管理请求自身的耗时另计。
  constexpr auto maxRetryInterval = std::chrono::milliseconds(1000);
  // 每次调用覆盖上次结果，耗尽次数时仍能向构造方交回最后的错误。
  Result<Void> result = Void{};
  // 首次调用也计入四十次上限，这一层不按错误码筛选重试。
  for (int retryCount = 0; retryCount < 40; ++retryCount) {
    // 复用已设置身份的管理客户端，版本过旧时下层会调整缓存的会话版本供下次使用。
    result = co_await mgmtdClient.extendClientSession();
    // 收到成功结果即可结束启动等待，无须等下一轮后台续期。
    if (result) break;
    XLOGF(CRITICAL, "Try to establish client session failed: {}\nretryCount: {}", result.error(), retryCount);
    // 最后一轮失败也会先等待，随后才从循环返回错误。
    co_await folly::coro::sleep(retryInterval);
    // 将下一次等待翻倍并限制上界，避免持续失败时无限延长。
    retryInterval = std::min(2 * retryInterval, maxRetryInterval);
  }
  // 由创建管理客户端的同步入口决定是否中止整个运行时的构造。
  co_return result;
}

}  // namespace hf3fs::blob_kv::internal
