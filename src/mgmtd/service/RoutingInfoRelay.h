#pragma once

#include <atomic>
#include <folly/experimental/coro/Mutex.h>
#include <memory>
#include <optional>
#include <string_view>

#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/UtcTime.h"
#include "fbs/mgmtd/MgmtdLeaseInfo.h"
#include "fbs/mgmtd/RoutingInfo.h"

namespace hf3fs::mgmtd {
// 确认轮次借用管理节点状态访问租约、配置、存储和上游连接工厂。
struct MgmtdState;

// Lets a follower answer GetRoutingInfo without holding any authority of its own (the scheme is
// Raft's ReadIndex). The follower keeps the last snapshot it fetched from the primary, and before
// answering a request it asks the primary, in a round started after that request arrived, a
// GetRoutingInfoForRelay (GetRoutingInfo answered by the primary only) with the snapshot's version:
// "no change" confirms that the primary was at that version at some moment within the request, a
// newer snapshot replaces the kept one. The answer is then what the primary would have answered at
// that moment, so it is never older than the primary was when the request was sent. A request whose
// round fails gets no answer from the follower.
//
// There is no clock, staleness bound or background task here, and nothing is read from MgmtdData:
// a snapshot is only served right after the primary confirmed it, so it does not matter how old it
// is or under which lease it was fetched.
//
// The lease only says whom to ask, never what may be answered: the primary answers the round only
// if it passes the same ensureSelfIsPrimary check, so picking a wrong or outdated target can only
// fail the round. The lease in memory is the first choice; when it exists and this node's clock no
// longer trusts it, a follower also reads the stored lease, so that it keeps asking a primary that
// extended its lease, and asks a new primary as soon as that one is ready, instead of waiting for
// its own ExtendLease task to learn it (which may be stuck). That read never writes the lease back:
// the lease slot has a single writer (the ExtendLease task).
// 从节点把并发路由查询合并为向主节点发起的确认轮次，只有确认成功才可应答。
class RoutingInfoRelay {
 public:
  // 共享持有主节点返回的路由对象，空指针表示本轮没有可交付的快照。
  using Snapshot = std::shared_ptr<flat::RoutingInfo>;

  // Returns the snapshot confirmed by a round started after this call, or null if that round
  // failed. Concurrent callers share rounds: a caller waits for at most the round in flight when
  // it arrived plus one more.
  // 只接受到达后启动的确认，失败返回空指针，成功后仍由查询操作比较客户端版本。
  CoTask<Snapshot> confirm(MgmtdState &state);

  // Requests inside confirm().
  // 统计尚未退出确认流程的请求，包括正在执行上游调用的请求。
  int64_t waiters() const { return waiters_.load(); }

  // Counts how a follower answered a request it took: null, snapshot, round_failed, hint_ahead.
  // 由查询操作记录最终应答类别，多个请求可对同一确认结果作出不同应答。
  static void recordAnswer(std::string_view result);

  // Test-only fault: also answer from a successful round that started before the request arrived,
  // which makes answers stale. Lets tests show that their freshness checks catch it.
  void acceptEarlierRoundForTest(bool accept) { acceptEarlierRound_ = accept; }

  // Test-only: how long a read of the stored lease is cached and the least time between two read
  // attempts after a failure; 0 disables both, so every round that needs a target reads. The cache
  // uses the state's clock (the one the trustworthiness check uses), so a test with a virtual clock
  // sets it to 0.
  void setLeaseReadCacheForTest(Duration ttl, Duration minInterval) {
    leaseCacheTtlForTest_ = ttl;
    leaseReadMinIntervalForTest_ = minInterval;
  }

  // Test-only: legacy behavior, i.e. never read the store when the local slot is no
  // longer trusted, so every such round fails with no_lease. The chaos test sets it for all nodes.
  void setFdbReadDisabledForTest(bool disable) { disableFdbReadForTest_ = disable; }

 private:
  // 区分读取失败、成功但租约不存在和成功取得租约三种结果。
  struct StoredLease {
    // 事务创建、读取或等待失败时置位，供缓存限制重试频率。
    bool failed = false;
    // 读取成功仍可能没有租约，不能仅凭空值断定存储故障。
    std::optional<flat::MgmtdLeaseInfo> lease;
  };

  // One confirmation by the primary. Called with mu_ held.
  // 调用方持有轮次锁，选择上游后用已持有的版本请求确认。
  CoTask<Snapshot> runRound(MgmtdState &state);

  // Reads the stored lease, bounded in time: the transaction is owned here so that a watchdog can
  // cancel it, and both the read and the watchdog are awaited before this returns.
  // 用独立只读事务读取存储租约，等读取和超时监护都结束后才释放事务。
  CoTask<StoredLease> readStoredLease(MgmtdState &state);
  // The same, cached for a short TTL and rate limited. Called with mu_ held.
  // 在轮次锁内检查有效期和失败冷却时间，必要时才发起存储读取。
  CoTask<StoredLease> readStoredLeaseCached(MgmtdState &state);

  // 排队前记下已启动的轮次号，拿锁时完成号必须严格大于它才能共享结果。
  std::atomic<uint64_t> started_{0};  // rounds started
  // 进入确认时递增，作用域守卫在所有退出路径递减。
  std::atomic<int64_t> waiters_{0};
  std::atomic<bool> acceptEarlierRound_{false};

  // 同一从节点同一时刻只运行一轮，跨存储和 RPC 等待保护结果及租约缓存。
  folly::coro::Mutex mu_;  // held by the round in flight; guards the fields below
  // 失败也推进完成号，启动前已排队的请求可共享失败，启动后才到的请求仍需新一轮。
  uint64_t done_ = 0;      // the latest finished round
  // 对应 done_ 的结果，失败时必须为空，不能用历史成功结果替代。
  Snapshot last_;          // its result: relay_ as of its end, or null if it failed
  // 跨轮次保存版本最高的完整快照，后续请求只需向主节点报告其版本。
  Snapshot relay_;         // the latest snapshot fetched from a primary; only moves to a higher version

  // The last read of the stored lease. Guarded by mu_ like the fields above; the clock is
  // state.utcNow(), the same one the trustworthiness check uses.
  // 从本次读取开始计算的缓存截止时刻，空租约和失败结果也受此限制。
  UtcTime leaseValidUntil_{};      // the cached value (a lease or a failure) is valid before this
  // 失败时从读前时刻另算重试期限，两个期限都到达才可重读，成功则清零。
  UtcTime leaseReadRetryAfter_{};  // after a failed read: no read before this
  // 区分缓存的是读取错误还是成功读到的空租约。
  bool leaseReadFailed_ = false;
  // 最近读取的可选租约只用来选取上游，不回写续租任务维护的租约槽。
  std::optional<flat::MgmtdLeaseInfo> leaseValue_;
  std::optional<Duration> leaseCacheTtlForTest_;
  std::optional<Duration> leaseReadMinIntervalForTest_;
  bool disableFdbReadForTest_ = false;  // test-only, set before the node serves
};
}  // namespace hf3fs::mgmtd
