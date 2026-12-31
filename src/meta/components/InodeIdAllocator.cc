#include "meta/components/InodeIdAllocator.h"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <fmt/core.h>
#include <folly/Likely.h>
#include <folly/ScopeGuard.h>
#include <folly/Unit.h>
#include <folly/experimental/coro/CurrentExecutor.h>
#include <folly/experimental/coro/Promise.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/experimental/coro/Timeout.h>
#include <folly/io/async/Request.h>
#include <folly/logging/xlog.h>
#include <mutex>
#include <optional>

#include "common/kv/KeyPrefix.h"
#include "common/utils/Coroutine.h"
#include "common/utils/FaultInjection.h"
#include "common/utils/Result.h"

#define FAULT_INJECTION_INODE_ID_ALLOCATOR true

namespace hf3fs::meta::server {

// 在单键命名空间下隔离 inode 批号，所有实例须使用相同的持久前缀。
std::string InodeIdAllocator::kAllocatorKeyPrefix = fmt::format("{}-inode-alloc", kv::toStr(kv::KeyPrefix::Single));

// 缓存未命中后等待一个编号，同时保留截止时刻已出队的结果。
CoTryTask<meta::InodeId> InodeIdAllocator::allocateSlow(std::chrono::microseconds timeout) {
  // 先尝试启动生产者，避免空队列上只有等待者。
  tryStartAllocateTask(co_await folly::coro::co_current_executor);
  // timeoutNoDiscard is required: plain folly::coro::timeout discards the result when the
  // timer fired, dropping an InodeId dequeued right at the deadline.
  // 超时触发取消时仍接收出队操作的最终结果，并将异常收进 Try。
  auto result = co_await folly::coro::co_awaitTry(folly::coro::timeoutNoDiscard(queue_.dequeue(), timeout));
  // 等待以异常结束时没有可交付的编号，统一按取号失败返回。
  if (UNLIKELY(result.hasException())) {
    // 仅结束本次领号，不撤销其他请求仍依赖的后台补号。
    co_return makeError(MetaCode::kInodeIdAllocFailed);
  }
  // 等待期间其他消费者也可能取号，成功后再检查半批水位。
  if (UNLIKELY(queue_.size() < kAllocateBatch / 2)) {
    // 若上一批已结束则争取下一轮启动权，否则交给生产者收尾复查。
    tryStartAllocateTask(co_await folly::coro::co_current_executor);
  }

  // 将实际出队的编号交回外层检查保留位。
  co_return result.value();
}

// 在后台把一个事务分配的批号转换成可被并发请求逐个领取的编号。
CoTask<void> InodeIdAllocator::allocateFromDB() {
  // 独立事务提交后才取得批号，值为递增前的分片计数乘 32 再加分片号。
  auto result = co_await allocator_.allocate();
  // 不可重试的错误和重试耗尽都走这里，等待出队的请求不会直接收到数据库错误。
  if (UNLIKELY(result.hasError())) {
    XLOGF(CRITICAL, "Failed to allocate InodeId {}", result.error().describe());
    // allocation failed, wait sometime and retry in new task
    // 保持忙标志直接派发后继任务，后继任务取得实例后会用新的事务重试额度取批号。
    startAllocateTask(co_await folly::coro::co_current_executor);
    // 当前任务退出，避免执行成功路径的清标志操作。
    co_return;
  }

  // 左移前检查全部高位，批号越界会触发致命错误并阻止整批入队。
  if (UNLIKELY((result.value() & ~kAllocatorMask) != 0)) {
    XLOGF(FATAL, "InodeId allocation would enter the reserved bit range, counter {}", result.value());
  }

  // 低位清零得到本批首号，末号为首号加 4095。
  auto first = result.value() << kAllocatorShift;
  XLOGF(DBG,
        "Get {} from IdAllocator, corresponding to InodeId {} - {}",
        result.value(),
        meta::InodeId(first),
        meta::InodeId(first + kAllocateBatch - 1));
  // 依次覆盖所有低位组合，消费者可在这一批尚未发完时开始领号。
  for (uint64_t i = 0; i < kAllocateBatch; i++) {
    // 本地偏移严格小于批大小，不会进位到下一批。
    meta::InodeId id(first + i);
    // 等到队列接纳这个编号才继续，背压期间仍保留补号权。
    co_await queue_.enqueue(id);
  }
  // 整批入队后先释放启动权，让并发消费者也能发起下一批。
  allocating_.store(false);

  // 若队列在清标志前已降至不足 2048 个，消费者当时无法启动补号，这里需再查一次。
  if (UNLIKELY(queue_.size() < kAllocateBatch / 2)) {
    // 再次竞争启动权，避免与刚触发补号的消费者重复派发。
    tryStartAllocateTask(co_await folly::coro::co_current_executor);
  }
}

}  // namespace hf3fs::meta::server
