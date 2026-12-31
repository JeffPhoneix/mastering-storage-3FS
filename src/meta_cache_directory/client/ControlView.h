#pragma once

#include <array>
#include <atomic>
#include <folly/ThreadLocal.h>
#include <folly/concurrency/AtomicSharedPtr.h>
#include <functional>
#include <memory>
#include <mutex>

#include "common/utils/BackgroundRunner.h"
#include "common/utils/Duration.h"
#include "meta_cache_directory/common/ControlStore.h"

namespace hf3fs::meta_cache_directory::client {

// A time-limited local copy of one shard's control record. The mode decides the
// path: BYPASS commits directly, every other mode registers with the recorded
// instance; only ACTIVE authorizes cache reads.
// 写尝试保存分片许可副本，之后刷新不会为旧副本续期。
struct Permit {
  // 截止点按本机启动时钟计算，默认时间点不授予新许可。
  BootTime deadline{};
  // 空指针表示扫描确认记录缺失，与没有取得许可分开表示。
  std::shared_ptr<const Control> control;  // empty: record absent, implicit BYPASS
  // 到达截止点即失效，提交前仍须复查已取得的许可。
  bool valid() const { return BootClock::now() < deadline; }
  // 有效许可中，缺键和显式旁路都可跳过目录登记，常规写入仍保留控制键冲突。
  bool bypass() const { return !control || control->mode == Control::Mode::Bypass; }
  // 只写、激活和排空都指向记录中的实例，写登记与读会话路由共用此判断。
  const ShardDescriptor *writeTarget() const { return bypass() ? nullptr : &control->descriptor; }
  // 这里只判断模式是否允许缓存读，时间条件由调用方另查。
  bool canCacheRead() const { return control && control->mode == Control::Mode::Active; }
};

// Retry bounds of one ControlView::refresh(). Maybe-committed errors are always
// retried: the refresh only reads, and FDB classifies cluster_version_changed as
// maybe committed. Backoff waits add up to about 2.6s with the defaults; the
// time of each attempt's reads comes on top of that.
// 每次全量刷新独立使用一份重试预算。
struct ControlRefreshRetry {
  // 限制单次退避时长，事务读取本身的耗时另计。
  Duration maxBackoff = 500_ms;
  // 首次尝试之外允许重新执行只读事务的次数。
  size_t maxRetries = 10;
};

// The client side's single entry point to the control plane: one fresh kv
// snapshot covering every shard, refreshed as a unit. It serves three views:
//   - permit(shard): the write authorization (BYPASS commits directly, every
//     other mode registers with the recorded instance);
//   - readPermit(shard): the permit a cache read may use, present only while
//     the snapshot is fresh and the record is ACTIVE;
//   - observe(shard): the latest observation, including expired ones, for the
//     failure detector.
// Descriptors are published in the control record together with the mode, so
// there is no separate descriptor RPC or client-side registry.
//
// Only fresh control reads create permits. Copies held by attempts keep their
// original deadline even after a later observation replaces the cache. The
// latest observation (even expired) stays readable for controllers.
// Store and executor must outlive this object; stop before destroying either.
// 将控制库的全量读取同时提供给写方、缓存校验和故障探测。
class ControlView {
 public:
  // 控制器可按过期观察安排探测，实际变更仍由控制库复核。
  struct Observation {
    // 记录发起刷新时刻，同一批分片共用这一时间。
    BootTime started{};  // local time the refresh was issued (BootClock::now)
    // 共享当时的模式和实例，新快照发布后仍可读取。
    std::shared_ptr<const Control> control;
    // 已扫描但没有控制键时仍为真，用来识别隐式旁路。
    bool valid = false;  // false: never observed
  };

  // A reader pins one immutable generation across all shard lookups and awaits.
  // 固定同一代的所有分片，允许校验协程跨等待借用其中的描述符。
  struct Snapshot {
    // 按逻辑分片号获取可独立保存的写许可，包括旁路许可。
    std::optional<Permit> permit(uint32_t shard) const {
      // 越界、尚未刷新和超时都不能据此决定写入路径。
      if (shard >= permits.size() || !permits[shard] || !permits[shard]->valid()) return std::nullopt;
      // 复制截止点并共享控制记录，使写尝试无需保留整份快照。
      return permits[shard];
    }
    // 需要脱离快照持有读许可时才复制。
    std::optional<Permit> readPermit(uint32_t shard) const {
      // 复用借用接口的时间和模式检查。
      const auto *result = readPermitRef(shard);
      // 不可读时返回空结果，避免构造默认许可。
      return result ? std::optional<Permit>(*result) : std::nullopt;
    }
    // readPermit() without copying the permit (and its shared control record):
    // the pointer is valid while this snapshot is held. Holding the snapshot
    // does not extend the permit's own deadline.
    // 批量校验直接借用数组元素，调用方须持有本代快照。
    const Permit *readPermitRef(uint32_t shard) const {
      // 先检查分片范围与槽位，初始空快照也可查询。
      if (shard >= permits.size() || !permits[shard]) return nullptr;
      // 引用槽内许可，避免逐桶增加控制记录的引用计数。
      const auto &permit = *permits[shard];
      // 即使旧快照仍存活，也只交出未到期的激活许可。
      return permit.valid() && permit.canCacheRead() ? &permit : nullptr;
    }

   private:
    // 由视图发布者填充两组分片数据。
    friend class ControlView;
    // 初值低于所有合法事务读版本，首轮读取可直接发布。
    int64_t version = -1;
    // 读版本相同时用请求起点决定哪一轮更新。
    BootTime started{};
    // 按分片号保存观察，过期后仍供控制器查询。
    std::array<Observation, Layout::shardCount()> observations{};
    // 空槽表示尚无授权，缺键则填入控制指针为空的许可。
    std::array<std::optional<Permit>, Layout::shardCount()> permits{};
  };
  // The latest published snapshot. Each thread keeps its own owner of it and
  // replaces that owner only after a publication, so readers share no
  // reference count: a returned pointer counts on the calling thread's owner.
  // A thread's owner keeps the last snapshot it saw alive until its next call
  // or exit; that costs memory only, since permits carry their own deadlines.
  // 取得本线程缓存的快照所有权，返回值可跨协程挂起保存。
  std::shared_ptr<const Snapshot> snapshot() const {
    // 每个线程独立维护外层引用，避免每次查询都竞争全局计数。
    auto &cached = *threadSnapshot_;
    // 配对发布后的释放操作，看到新代号时快照已写入。
    const auto generation = generation_.load(std::memory_order_acquire);
    // 仅首次访问或又有刷新发布时重新加载全局指针。
    if (cached.generation != generation) {
      // 外层对象持有内层快照指针，线程换代后旧调用仍可继续使用。
      cached.owner = std::make_shared<const std::shared_ptr<const Snapshot>>(snapshot_.load());
      // 记下读取前的代号，若期间又发布则下次再检查。
      cached.generation = generation;
    }
    // 别名指针指向快照本体，引用计数归本线程创建的外层对象。
    return std::shared_ptr<const Snapshot>(cached.owner, cached.owner->get());
  }

  // 借用控制库并复制重试配置，构造时尚未读取控制记录。
  explicit ControlView(ControlStore &store, ControlRefreshRetry retry = {})
      : store_(store),
        retry_(retry) {}
  // 析构会等待后台刷新退出，执行器须保持可用。
  ~ControlView();
  // One fresh snapshot for every shard; never installs a partially failed refresh.
  // Retryable transaction errors are retried a bounded number of times.
  // 尝试发布完整一代，失败时原许可仍按原截止点失效。
  CoTryTask<void> refresh();
  // Writer 逐片取许可，片间可能换代，提交前由 TrackedTransaction 复查所有副本的期限。
  std::optional<Permit> permit(uint32_t shard) const { return snapshot()->permit(shard); }
  // The permit a cache read may use for `shard` (its descriptor), or
  // nullopt when the cache must not be read now: missing/expired snapshot,
  // BYPASS, DRAIN or WRITE_ONLY. Callers wait for the next refresh or take the
  // uncached path; observe() tells those apart.
  // 按当前快照返回可独立持有的激活许可。
  std::optional<Permit> readPermit(uint32_t shard) const { return snapshot()->readPermit(shard); }
  // 控制器即使在许可过期后仍可据此安排探测，变更实例前由控制库复核。
  Observation observe(uint32_t shard) const {
    // 固定本次查询的快照，防止取数组元素时被替换释放。
    auto current = snapshot();
    // 越界返回未观察状态，控制器不会据此发起退役。
    return shard < current->observations.size() ? current->observations[shard] : Observation{};
  }
  // 在给定执行器上调度周期刷新，返回值只表示启动结果。
  bool start(CPUExecutorGroup &executor);
  // 等待后台循环停止，已发出的许可仍保留原截止点。
  CoTask<void> stop();
  // 控制器按对象身份核对观察来源和写入目标。
  bool belongsTo(const ControlStore &store) const { return &store_ == &store; }
  // While `required()` returns true, a refresh that observes a control record
  // other than BYPASS terminates the process. See Writer::Config. Install
  // before start(); the assignment is not synchronized with the refresh thread.
  // 启动前安装动态配置检查，跳过写栅栏时要求所有分片旁路。
  void requireBypassWhen(std::function<bool()> required) { bypassRequired_ = std::move(required); }

 private:
  // 控制库提供独立事务与统一的许可有效期。
  ControlStore &store_;
  // 刷新使用的退避上限和重试次数在构造后固定。
  const ControlRefreshRetry retry_;
  // 未安装回调时不额外限制分片模式。
  std::function<bool()> bypassRequired_;
  // Serializes publishers only; readers never acquire this mutex.
  // 串行化周期刷新与控制器刷新之间的版本比较和替换，读方无需持锁。
  std::mutex publishMutex_;
  // 原子保存完整快照，初始代没有任何分片许可。
  folly::atomic_shared_ptr<const Snapshot> snapshot_{std::make_shared<const Snapshot>()};
  // Bumped after every publication of snapshot_, invalidating the per-thread owners.
  // 本地发布序号从一开始，与线程初值错开以触发首次加载。
  std::atomic<uint64_t> generation_{1};
  // 每个线程记录最近加载的代号及对应的所有权。
  struct ThreadSnapshot {
    // 零表示本线程尚未从全局快照取得指针。
    uint64_t generation = 0;
    // 外层供别名指针共享，内层延长全局快照寿命。
    std::shared_ptr<const std::shared_ptr<const Snapshot>> owner;
  };
  // 只读查询也会更新所在线程的缓存。
  mutable folly::ThreadLocal<ThreadSnapshot> threadSnapshot_;
  // 持有周期任务，停止并等到回调退出后才释放。
  std::unique_ptr<BackgroundRunner> runner_;
};

}  // namespace hf3fs::meta_cache_directory::client
