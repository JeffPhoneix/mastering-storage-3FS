#pragma once

#include <cstdint>
#include <optional>
#include <vector>

#include "client/blob_kv/ChunkBufAllocator.h"
#include "client/blob_kv/Deadline.h"
#include "client/blob_kv/DispatchResult.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/Coroutine.h"
#include "common/utils/UtcTime.h"

namespace hf3fs::blob_kv {

// 读写双方用前缀界定已有逐项结果的计划，再处理未派发的后缀。
struct BufferedRoundsResult {
  // Every plan in [0, resolvedPrefix) has a terminal per-plan result.
  // 按写块或读箱计数，包含失败项，不能当作成功的键数或实际派发的操作数。
  size_t resolvedPrefix = 0;

  // Set only when the current round explicitly proved that none of its plans
  // were dispatched. If unset and resolvedPrefix < numPlans, buffer allocation
  // stopped before the next round, so the remaining suffix was also not dispatched.
  // 仅回调明确报告整轮未派发时携带原因，取不到首块缓冲时保持空值。
  std::optional<Status> notDispatchedError{};
};

// 调用方须保证前几轮结束后剩余计划仍可直接执行，调度器只移动游标，不重新分组。
/// Multi-round buffer allocation loop shared by the put and get paths.
///
/// The caller holds a fixed sequence of `numPlans` buffer-sized plans (chunk
/// plans for put, read bins for get) with the suffix-reuse property:
/// plans[cursor..) stays a valid plan after plans[0..cursor) are executed.
///
/// Each round blocks on the pool for the first buffer (semaphore wait, woken
/// as soon as a buffer is released — capped by `deadline`), then greedily
/// tryAlloc()s more for the remaining plans, and invokes
///   exec(cursor, round, bufs)   // execute plans[cursor .. cursor + bufs.size())
/// exec must return one explicit outcome:
/// - resolved(): every covered plan has a terminal result (success or failure);
///   only then does this helper advance the resolved prefix.
/// - notDispatched(error): the callback proves no covered plan was dispatched;
///   this helper returns that top-level error without advancing the prefix or
///   allocating another buffer.
///
/// Outcome-unknown execution is deliberately not representable. A callback
/// whose lower layer may have dispatched work before returning an error must
/// first resolve that uncertainty into per-plan terminal results, or this
/// helper must gain an explicit unknown outcome before that callback is used.
/// Every resolved round makes progress (>= 1 plan), so the loop is bounded by
/// numPlans; the only wait is while holding zero buffers, so pool sharing cannot
/// deadlock.
///
/// Returns both the resolved prefix and an optional explicit not-dispatched
/// error. This preserves already-resolved rounds when a later round is not dispatched.
/// When notDispatchedError is unset, plans in [resolvedPrefix, numPlans) were
/// definitely not dispatched because the next buffer could not be obtained.
template <typename ExecFn>
// 各轮等待首块时共用同一截止点，回调自行向存储层传递期限并保存逐项结果。
CoTask<BufferedRoundsResult> runBufferedRounds(ChunkBufAllocator &allocator,
                                               Deadline deadline,
                                               size_t numPlans,
                                               ExecFn exec) {
  // 前缀长度也是下一轮首个计划在原序列中的下标。
  size_t resolvedPrefix = 0;
  // 轮次从零起供回调统计，不能用它推算本轮起点。
  uint32_t round = 0;

  // 空计划直接结束，每轮至少取得一个缓冲才调用执行方。
  while (resolvedPrefix < numPlans) {
    // Block for the first buffer of this round, up to the deadline.
    // 未持有本轮缓冲时才等待配额，避免占住部分配额再等齐全批。
    auto first = co_await allocator.alloc(deadline.timePoint());
    // 到期、等待失败或池中新建缓冲失败都返回空值，余下计划未进入回调。
    if (!first) {
      // 保留之前各轮的终态，由调用者按前缀差额处理超时。
      break;
    }

    // 本轮每个计划独占一个注册缓冲，生命周期随后由回调接管。
    std::vector<net::RDMABuf> bufs;
    // 只预留剩余计划的句柄空间，此处不占用池中配额。
    bufs.reserve(numPlans - resolvedPrefix);
    // 转移首个缓冲后，即使池已空也能执行一项。
    bufs.push_back(std::move(*first));

    // Greedily grab buffers for the remaining plans (non-blocking).
    // 后续只尝试补足未处理的计划数，避免多占其他请求的缓冲。
    while (bufs.size() < numPlans - resolvedPrefix) {
      // 非阻塞地领取当前空闲的下一块。
      auto buf = allocator.tryAlloc();
      // 追加分配失败只缩小本轮规模，已取得的缓冲仍可交给回调。
      if (!buf) break;
      // 按领取顺序与本轮连续的计划逐一配对。
      bufs.push_back(std::move(*buf));
    }

    // 移交容器前记下覆盖数，回调结束后据此推进下标。
    size_t got = bufs.size();
    // 等待执行方处理从前缀末端开始的这一段，期间不启动下一轮。
    auto result = co_await exec(resolvedPrefix, round, std::move(bufs));
    // 只有确定整轮均未派发，才能把本轮连同后缀交回调用方。
    if (result.isNotDispatched()) {
      // 附带原始错误立即结束，保留此前各轮结果。
      co_return BufferedRoundsResult{.resolvedPrefix = resolvedPrefix, .notDispatchedError = result.error()};
    }
    // 按本轮覆盖数推进，批量写中因所属组已放弃而跳过的块也已有结论。
    resolvedPrefix += got;
    // 一轮可能覆盖多项，轮号只增加一次。
    ++round;
  }

  // 错误字段为空时仍需比较前缀和总数，才能区分全部完成与分配中断。
  co_return BufferedRoundsResult{.resolvedPrefix = resolvedPrefix};
}

}  // namespace hf3fs::blob_kv
