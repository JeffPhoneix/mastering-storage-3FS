#include "client/storage/blob/DmaPoolAllocator.h"

#include <algorithm>
#include <folly/CancellationToken.h>
#include <folly/ScopeGuard.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/Result.h>
#include <folly/experimental/coro/Timeout.h>
#include <folly/logging/xlog.h>
#include <limits>

#include "client/storage/StorageClient.h"

namespace hf3fs::storage::client::blob {

bool DmaPoolAllocator::sTestMode_ = false;

namespace {
// State metrics — sampled periodically in tick()
// 仅统计已注册活动块中被占用的字节，创建中的预留尚未计入。
monitor::ValueRecorder dma_live_bytes{"blob_client.dma_pool.live_bytes"};
// 用块表容量近似映射量，包含空块、占位和未清理的失败块。
monitor::ValueRecorder dma_mapped_bytes{"blob_client.dma_pool.mapped_bytes"};
// 以活动块容量为分母观察其中的空间利用率。
monitor::ValueRecorder dma_pool_utilization_pct{"blob_client.dma_pool.pool_utilization_pct"};
// 以活动块已用字节为分母观察容量放大比例。
monitor::ValueRecorder dma_bloat_factor_pct{"blob_client.dma_pool.bloat_factor_pct"};
// 采样仍在等待整批准入的请求数。
monitor::ValueRecorder dma_waiters{"blob_client.dma_pool.waiters"};
// 队列非空时记录当前队首自入队起等待的秒数。
monitor::ValueRecorder dma_wait_head_seconds{"blob_client.dma_pool.wait_head_seconds"};

// Event counters
// 快慢路径均在成功构造整批结果后计一次。
monitor::CountRecorder dma_alloc_requests{"blob_client.dma_pool.alloc_requests", true};
// 记录等待结束后未获授权且未停机的次数。
monitor::CountRecorder dma_alloc_timeout{"blob_client.dma_pool.alloc_timeout", true};
// 本批自行注册失败或依赖的块注册失败时计数。
monitor::CountRecorder dma_alloc_failed{"blob_client.dma_pool.alloc_failed", true};  // chunk materialization failed

// Latency
// 从合法请求进入分配流程计时，慢路径包含等待和注册耗时。
monitor::LatencyRecorder dma_alloc_latency{"blob_client.dma_pool.alloc_latency"};
// 每个对外切片采样一次实际字节数，含组尾吸收的余量。
monitor::DistributionRecorder dma_alloc_size{"blob_client.dma_pool.alloc_size"};
}  // namespace

// Internal-corruption assert: aborts in debug builds, logs in release builds.
// Unit tests silence it (setTestMode) to exercise these paths without dying.
// 内部账目异常在调试构建中可致命，发布构建记录诊断后继续走对应分支。
#define DMA_DFATAL(...)                          \
  do {                                           \
    if (!sTestMode_) XLOGF(DFATAL, __VA_ARGS__); \
  } while (0)

// 复制共享注册内存的视图给存储客户端，封装过程不重新注册。
storage::client::IOBuffer DmaBlock::asIOBuffer() const { return storage::client::IOBuffer(buf_); }

// 借用外部配置并固定块长，确保以后新旧块使用同一套偏移和计费单位。
DmaPoolAllocator::DmaPoolAllocator(const DmaPoolAllocatorConfig &config)
    : config_(config),
      chunkBytes_(static_cast<uint32_t>(config_.chunk_bytes())) {
  // 缩窄后与原值不一致会破坏整块边界，构造时直接报致命错误。
  XLOGF_IF(FATAL,
           config_.chunk_bytes() != chunkBytes_,
           "chunk_bytes {} does not fit in uint32_t (truncated to {})",
           config_.chunk_bytes(),
           chunkBytes_);
  // 并发访问开始前先初始化容量，即使没有后台执行器也能执行准入检查。
  refreshGeometryLocked();  // seed effectiveCapBytes_/admitCapBytes_; safe before any concurrent use
}

// 析构同步等待停机，调用方仍须事先结束借用池的分配与归还操作。
DmaPoolAllocator::~DmaPoolAllocator() { folly::coro::blockingWait(stop()); }

// 启动前校验配置，有执行器时再安排后台维护。
CoTryTask<void> DmaPoolAllocator::start(folly::Executor::KeepAlive<> executor) {
  // Runs before any concurrent use of the allocator; no locking needed here.
  // 零长度无法切分，超过偏移表示范围的配置也不能启动。
  if (config_.chunk_bytes() == 0 || config_.chunk_bytes() > std::numeric_limits<uint32_t>::max()) {
    // 将非法块长以配置错误返回，跳过后台任务创建。
    co_return MAKE_ERROR_F(StatusCode::kInvalidConfig,
                           "dma_pool: chunk_bytes {} must be positive and fit in uint32_t",
                           config_.chunk_bytes());
  }
  // 未提供执行器时保留同步分配能力，容量快照不会周期刷新。
  if (executor) {
    // 让运行器持有执行器引用，供周期任务调度和停机等待。
    bgRunner_ = std::make_unique<BackgroundRunner>(executor);
    // 注册捕获池指针的任务，因此析构前必须等待任务退出。
    bgRunner_->start(
        "DmaPoolTick",
        [this]() -> CoTask<void> {
          // 每轮先重读容量，再检查空块回收和采样。
          tick();
          co_return;
        },
        // 传递取值函数，使运行器能在每轮结束后读取最新间隔。
        config_.tick_interval_getter());
  }
  // 校验通过即返回成功，此处未检查运行器的启动返回值。
  co_return Void{};
}

// 关闭新申请入口并停止周期任务，不主动收回调用方仍在使用的区间。
CoTask<void> DmaPoolAllocator::stop() {
  // Contract (see header): no alloc()/free() in flight and no live blocks by now.
  // Waiters found here are a caller bug; wake them so they fail fast instead of hanging.
  {
    // 与准入、授权和取消共用池锁，使停机标记和清空队列不可交错。
    std::lock_guard lock(mu_);
    // 后续进入临界区的新申请将收到内存错误。
    stopping_ = true;
    // 按停机约定队列应已清空，残留节点说明仍有人等待准入。
    if (!waitQ_.empty()) DMA_DFATAL("dma_pool: stop called with {} waiters still queued", waitQ_.size());
    // 非零占用还可能来自已授权但尚未完成的申请。
    if (allocBytes_ > 0) DMA_DFATAL("dma_pool: stop called with {} alloc bytes still live", allocBytes_);
    // 逐个摘下残留请求，避免它们无限期等待不会再发出的授权。
    while (!waitQ_.empty()) {
      // 节点由申请方持有，摘链后仍可通过引用通知。
      auto &w = waitQ_.front();
      // 先脱离队列，使随后取得锁的取消回调不再重复摘链。
      waitQ_.pop_front();
      // 保持未授权标志唤醒，完成协程会检查停机状态。
      w.baton.post();
    }
  }
  // 未启动后台任务或已经停止时无需再次等待。
  if (bgRunner_) {
    // 已退出池锁再等待后台任务结束，允许正在执行的维护轮次取得池锁。
    co_await bgRunner_->stopAll();
    // 任务不再访问池后释放运行器及其执行器引用。
    bgRunner_.reset();
  }
}

// coalesceSizes: two-pass. Pass 1 emits large entries (> 2*coalesce_bytes)
// directly and pools the rest. Pass 2 greedily batches the pooled small entries
// into groups of ≥ coalesce_bytes.
//
// Returns {merged, groupOf}. groupOf[i] is the index into `merged` that the
// i-th original size was assigned to, so the result builder can splice placements
// back into per-size DmaBlocks without reconstructing the mapping.
// 先独立安置大项，再把剩余小项成组申请，同时记录如何恢复原顺序。
DmaPoolAllocator::CoalescedSizes DmaPoolAllocator::coalesceSizes(std::span<const uint32_t> sizes,
                                                                 uint32_t coalesce_bytes) {
  // 阈值为零时跳过合并，仍产生统一的组号映射供后续切片使用。
  if (coalesce_bytes == 0) {
    CoalescedSizes r;
    // 每个原始长度直接对应一次区间切分。
    r.merged.assign(sizes.begin(), sizes.end());
    // 为每个输入下标保留一个组号位置。
    r.groupOf.resize(sizes.size());
    // 逐项建立恒等映射，后续无需区分是否启用了合并。
    for (size_t i = 0; i < r.groupOf.size(); ++i) r.groupOf[i] = static_cast<uint32_t>(i);
    // 直接返回原顺序，避免进入小项收集流程。
    return r;
  }
  // 仅严格超过两倍阈值的项单独分配，等于边界的项仍可合并。
  const uint32_t largeThreshold = 2 * coalesce_bytes;

  // Pass 1: emit large entries, collect small ones with their original positions.
  CoalescedSizes r;
  // 预先按原始项数分配映射表，允许分两轮乱序填写。
  r.groupOf.resize(sizes.size());
  // 暂存小项的来源和大小，大项穿插其中也不会丢失原始位置。
  struct SmallEntry {
    // 回填组号时使用输入下标而非小项列表下标。
    uint32_t origIdx;
    // 保存本项对合并区间贡献的字节数。
    uint32_t size;
  };
  // 依照遇到的顺序收集小项，允许跨过独立大项组批。
  std::vector<SmallEntry> smalls;
  // 遍历全部输入，第一轮只给大项确定最终组号。
  for (size_t i = 0; i < sizes.size(); ++i) {
    // 取本项字节数与独立分配边界比较。
    uint32_t s = sizes[i];
    // 大项独占一区间，避免再把其他小项拼到其后。
    if (s > largeThreshold) {
      // 追加前的组数正好是新组的零基下标。
      r.groupOf[i] = static_cast<uint32_t>(r.merged.size());
      // 单独保存原长度，后续准入先为这些大项寻找连续空间。
      r.merged.push_back(s);
    } else {
      // 小项保留下标和长度，等第二轮确定同组成员。
      smalls.push_back({static_cast<uint32_t>(i), s});
    }
  }

  // Pass 2: batch small entries greedily. Emit a group only when acc reaches
  // coalesce_bytes; defer the trailing remainder to avoid small tail fragments.
  // 累计尚未提交的一组小项字节数。
  uint32_t acc = 0;
  // 记录当前组第一个小项的位置，供成组后批量回填。
  size_t batchStart = 0;
  // 顺序消费小项，未达阈值的组跨轮继续累加。
  for (size_t j = 0; j < smalls.size(); ++j) {
    // 整项加入本组，不会为凑齐阈值而拆开一个业务切片。
    acc += smalls[j].size;
    // 达到目标即结束本组，所以组长可能超过目标值。
    if (acc >= coalesce_bytes) {
      // 新组接在已生成的大项和小项组之后。
      uint32_t groupIdx = static_cast<uint32_t>(r.merged.size());
      // 用累计长度申请一次连续区间。
      r.merged.push_back(acc);
      // 从本组首项到刚跨过阈值的当前项逐一登记。
      for (size_t k = batchStart; k <= j; ++k) {
        // 通过原始下标将不一定相邻的输入指向同一组。
        r.groupOf[smalls[k].origIdx] = groupIdx;
      }
      // 清空本组累计量，下一项从零开始计数。
      acc = 0;
      // 下一组从尚未消费的首个小项开始。
      batchStart = j + 1;
    }
  }

  // Trailing remainder: if it can fold into the previous group without exceeding
  // 2*coalesce_bytes (the "small" threshold from Pass 1), merge it in to avoid a
  // tiny lone group. Otherwise emit as a new group.
  // 只有最后一批未达到阈值时才需要安排尾组。
  if (acc > 0) {
    // 必须已有前组且合并后不超过两倍阈值，独立大项自然不满足此条件。
    if (!r.merged.empty() && r.merged.back() + acc <= 2 * coalesce_bytes) {
      // 扩大上一组的申请长度，省去一次小区间切分。
      r.merged.back() += acc;
      // 上一组的编号保持不变，已有成员无需改写。
      uint32_t tailGroupIdx = static_cast<uint32_t>(r.merged.size() - 1);
      // 遍历尚未登记组号的全部尾项。
      for (size_t k = batchStart; k < smalls.size(); ++k) {
        // 把尾项映射到已扩大的前组，切片时接在原成员之后。
        r.groupOf[smalls[k].origIdx] = tailGroupIdx;
      }
    } else {
      // 无可合并的前组时为尾项另开一个组号。
      uint32_t groupIdx = static_cast<uint32_t>(r.merged.size());
      // 保留不足阈值的实际长度，不补齐到目标大小。
      r.merged.push_back(acc);
      // 将剩余小项全部纳入新尾组。
      for (size_t k = batchStart; k < smalls.size(); ++k) {
        // 按输入下标记录独立尾组的位置。
        r.groupOf[smalls[k].origIdx] = groupIdx;
      }
    }
  }
  // 返回内部申请序列和恢复业务顺序所需的反向映射。
  return r;
}

// Continuation state of a pending startAlloc(): everything finishAlloc needs
// after the synchronous admission phase. Heap-allocated behind AllocHandle so
// the intrusive Waiter address stays stable while the handle moves around.
// 将跨阶段数据放在堆上，句柄移动时队列仍能指向同一个等待节点。
struct DmaPoolAllocator::PendingState {
  // 保存原始长度副本，等待恢复后无需再访问调用方的数组。
  std::vector<uint32_t> sizes;  // owned copy of the caller's sizes
  // 保存准入使用的合并长度和交付时使用的组号。
  CoalescedSizes cs;
  // 仅限制等待队列授权的阶段，未指定时不设置定时器。
  std::optional<Duration> timeout;
  // 从同步入口开始计量，包含调用方延后启动等待任务的时间。
  SteadyClock::time_point allocBegin;
  // 直接准入时立即填充，排队时等授权后再从节点移入。
  Reservation rsv;               // filled iff admitted directly in startAlloc
  // 只有实际排过队才构造节点，出队后仍保存授权结果。
  std::optional<Waiter> waiter;  // engaged iff queued in startAlloc
};

// startAlloc (Phase 1): admission under one lock acquisition, no suspension.
// mu_ is never held across anything slow; the fast path builds the result
// lock-free like alloc() always did.
// 同步完成校验、分组和准入，供批处理调用方判断是否需要挂起。
Result<DmaPoolAllocator::AllocHandle> DmaPoolAllocator::startAlloc(std::span<const uint32_t> sizes,
                                                                   std::optional<Duration> timeout) {
  // 没有任何切片的请求无法形成有效分配结果。
  if (sizes.empty()) {
    // 在创建排队状态前直接拒绝空列表。
    return makeError(StatusCode::kInvalidArg);
  }
  // 用宽计数器累计总量，再与单块容量比较。
  uint64_t total = 0;
  // 逐项校验，避免零长度区间进入空闲索引。
  for (uint32_t s : sizes) {
    // 任意一项为空即拒绝整批，不交付前面的有效项。
    if (s == 0) {
      // 将非法长度报告给调用方，无需回滚池内资源。
      return makeError(StatusCode::kInvalidArg);
    }
    // 累加原始需求，尚不包括切分时可能吸收的尾段。
    total += s;
  }
  // A single request must fit within one chunk's worth of bytes. This bounds the
  // whole request to chunk_bytes, which (since both caps are clamped to ≥
  // chunk_bytes) guarantees an empty pool can always satisfy it in one fresh
  // chunk — both on quota and placement. So there is no "never satisfiable"
  // outcome to reject up front, and the wait-queue head always converges.
  // 即使池可登记多个大块，单批需求仍限定在一块容量以内。
  if (total > chunkBytes_) {
    XLOGF(ERR, "dma_pool: requested total {} bytes exceeds chunk_bytes {}", total, chunkBytes_);
    // 返回参数错误，避免超大请求进入队首阻塞后续请求。
    return MAKE_ERROR_F(StatusCode::kInvalidArg, "total {} bytes > chunk_bytes {}", total, chunkBytes_);
  }
  // 保留未经尾段扩大的总字节数用于准入异常诊断。
  const auto totalBytes = total;

  // 在获取池锁前准备可直接移交给句柄的状态。
  auto st = std::make_unique<PendingState>();
  // 从此处开始记录分组、争锁和后续完成耗时。
  st->allocBegin = SteadyClock::now();
  // 保存相对时长，真正排队等待时才启动超时机制。
  st->timeout = timeout;
  // 复制输入以便同步返回后仍能按原长度切片。
  st->sizes.assign(sizes.begin(), sizes.end());
  // Coalesce small entries: internally batch into fewer extent allocations.
  // tryAdmit sees `merged`; the result builder later slices placements back to
  // per-size DmaBlocks using `groupOf` to map each original size to its placement.
  // 在锁外完成分组，减少锁内查找和切分空闲段的次数。
  st->cs = coalesceSizes(st->sizes, config_.coalesce_bytes());

  {
    // 把队列检查、额度检查和区间预留放在同一临界区，防止插队或重复切分。
    std::lock_guard g(mu_);
    // 停机已开始时不能再增加区间占用或排入新节点。
    if (stopping_) {
      // 同步失败不会进入完成协程，在返回前单独记录耗时。
      dma_alloc_latency.addSample(SteadyClock::now() - st->allocBegin);
      // 向上层报告池已停止接收申请。
      return makeError(StorageClientCode::kMemoryError, "allocator is stopping");
    }
    // 存在先到者时短路跳过准入，否则只有整批预留失败才走排队分支。
    if (!waitQ_.empty() || !tryAdmit(st->cs.merged, st->rsv)) {
      // 没有在用字节便不能指望后续归还推动队列，将此情况视为异常。
      if (allocBytes_ == 0) {
        DMA_DFATAL(
            "pool is completely free but tryAdmit failed for {} blocks ({} bytes) — request is geometrically "
            "impossible",
            st->cs.merged.size(),
            totalBytes);
        // 该请求不会入队，直接结束延迟统计。
        dma_alloc_latency.addSample(SteadyClock::now() - st->allocBegin);
        // 报告空池仍不能满足的申请，避免等待不存在的释放事件。
        return MAKE_ERROR_F(StorageClientCode::kMemoryError,
                            "dma_pool: {} blocks ({} bytes) unsatisfiable despite empty pool",
                            st->cs.merged.size(),
                            totalBytes);
      }
      // 让节点独立保存重试所需的合并长度，原映射留给构造结果使用。
      auto &w = st->waiter.emplace(st->cs.merged);  // copy: cs.merged is still needed by the result builder
      // 从真正入队前开始计量队首等待时间。
      w.enqueueTime = SteadyClock::now();
      // 节点按到达顺序挂到队尾，其存储仍由待完成状态持有。
      waitQ_.push_back(w);
      // 将状态交给句柄，此时请求尚未取得区间。
      return AllocHandle(std::move(st), *this);
    }
    // Admitted directly. Ready only if no chunk work remains: spawned
    // placeholders need slow materialization and kCreating placements suspend
    // on another request's baton — both continue in finishAlloc.
    // 本批只要新建过占位块，就必须由慢路径完成注册。
    bool needsChunkWork = !st->rsv.spawned.empty();
    // 即使没有新块，也要检查是否借用了其他请求正在创建的块。
    for (auto &p : st->rsv.placements) {
      // 已确定需要慢路径后，不再扫描剩余位置。
      if (needsChunkWork) break;
      // 只有活动块已发布可直接切片的底层视图。
      needsChunkWork = p.chunk->state.load() != Chunk::State::kActive;
    }
    // 已取得额度和区间仍可能缺少可用的注册内存。
    if (needsChunkWork) {
      // 保留本批预留，把注册或等待责任移交给句柄。
      return AllocHandle(std::move(st), *this);
    }
  }

  // 预留阻止大块被淘汰，离开池锁后即可构造业务切片。
  auto result = buildResult(st->sizes, st->cs, st->rsv);
  // 整批结果构造完成才计为成功申请。
  dma_alloc_requests.addSample(1);
  // 同步路径在交出句柄前结束计时。
  dma_alloc_latency.addSample(SteadyClock::now() - st->allocBegin);
  // 交给调用方直接取走，未取走时由句柄归还。
  return AllocHandle(std::move(result), *this);
}

// finishAlloc (Phases 2-3): continuation for a pending handle. mu_ is never
// held across co_await — every suspension point is guarded by explicit
// unlock/relock so no coroutine can deadlock on its own thread.
// 完成排队授权和所有依赖块的注册，任一块失败都撤销本批预留。
CoTryTask<DmaAllocResult> DmaPoolAllocator::finishAlloc(std::unique_ptr<PendingState> st) {
  // 用作用域退出统一覆盖慢路径的成功和错误返回。
  SCOPE_EXIT { dma_alloc_latency.addSample(SteadyClock::now() - st->allocBegin); };

  // 直接获得预留的请求无需等待队列授权。
  if (st->waiter) {
    // 借用待完成状态中的节点，整个等待期间其地址不变。
    auto &waiter = *st->waiter;
    // 不持池锁挂起，让归还路径和取消回调都能操作队列。
    co_await waitForGrant(waiter, st->timeout);
    // 唤醒也可能来自停机或取消，不能仅凭收到通知就使用预留。
    if (!waiter.granted.load()) {
      // 与授权者互斥后复查节点，处理首次读取标志后发生的竞争。
      std::lock_guard g(mu_);
      // Defensive, pairs with the DFATAL in waitForGrant: if an unexpected
      // exception path returned while we are still linked, unlink here; and if
      // a racing drain() granted us in the meantime, return the reservation
      // instead of leaking it.
      // 异常返回时若仍挂在队中，必须在销毁节点前摘链。
      if (waiter.hook.is_linked()) {
        // 只移除当前请求，保留其他等待者的相对顺序。
        waitQ_.erase(waitQ_.iterator_to(waiter));
      }
      // 争锁期间若恰好已获授权，节点里已有需要退还的占用。
      if (waiter.granted.load()) {
        // 归还刚取得的整批区间并通知依赖其占位块的请求。
        rollbackAll(waiter.rsv);
      }
      // 原队首离开后，即使没有释放内存也可能轮到可满足的小请求。
      drain();
      // 停机清队导致的唤醒优先按池不可用处理。
      if (stopping_) {
        // 区别于普通排队超时，告知上层池已关闭。
        co_return makeError(StorageClientCode::kMemoryError, "allocator is stopping");
      }
      // 统计未获授权且未停机的等待结束事件。
      dma_alloc_timeout.addSample(1);
      // 将这类未授权结果统一报告为等待超时。
      co_return makeError(StorageClientCode::kTimeout, "dma_pool: alloc wait timed out");
    }
    // 授权者已在通知前填好预留，恢复后直接转移，无需再次争抢额度。
    st->rsv = std::move(waiter.rsv);  // rsv filled by drain() before baton.post(), visible without lock
  }
  // 此后直接准入和排队准入共用同一份预留。
  auto &rsv = st->rsv;

  // --- Phase 2: materialize own placeholder chunks ---
  // 先完成自己负责的所有新块，其他共享者可能正等候这些块。
  for (auto *c : rsv.spawned) {
    // 在池锁外分配并注册整块内存，让其他请求仍可预留剩余空间。
    auto result = c->materialize();  // slow, lock-free
    // 任一新块注册失败，整批结果都不能交付。
    if (!result) {
      // 重新持锁后才能改变块状态、空闲索引和已用额度。
      std::lock_guard g(mu_);
      // 先禁止后续请求再从失败块切分区间。
      c->state.store(Chunk::State::kFailed);
      // 通知共享者并撤销本批全部占用，包括先前已成功注册的块上的区间。
      rollbackAll(rsv);
      // 按失败请求计数，不按回滚区间数计数。
      dma_alloc_failed.addSample(1);
      // 透传底层分配失败时生成的错误信息。
      co_return makeError(result.error());
    }
    {
      // 以池锁串行化注册结果发布和其他请求的选块操作。
      std::lock_guard g(mu_);
      // Our own extents are still held — freeBytes can never be chunk_bytes.
      // 创建者仍持有至少一段预留，整块空闲说明区间账目异常。
      XLOGF_IF(FATAL,
               c->freeBytes == chunkBytes_,
               "chunk {} fully free at materialize time — our extents should still be held",
               c->id);
      // Publish c->buf for lock-free reads in Phase 3.
      // 底层视图写入完成后才发布活动状态，锁外读者此后可安全切片。
      c->state.store(Chunk::State::kActive);
    }
    // 释放池锁再通知依赖者，已挂起者恢复时能看到最终状态。
    c->materializeBaton.post();  // waiters blocked on the baton get ordering from post/await
  }

  // --- Phase 3: wait for chunks other requests are responsible for ---
  // 逐个核对预留所在块，自建块此时已完成，其他块仍可能在注册。
  for (auto &p : rsv.placements) {
    // 本段预留尚未退还，所属块在检查期间不能被淘汰。
    auto *c = p.chunk;
    // Check materialization outcome published by Phase 2 / rollbackAll.
    // 只在创建者尚未发布结论时挂起，已完成的块直接检查结果。
    if (c->state.load() == Chunk::State::kCreating) {
      // 等待共享块的注册通知，此阶段不再使用队列超时参数。
      co_await c->materializeBaton;  // baton post happens after state is finalized
      // 恢复后重新读取状态，不能沿用挂起前的创建中状态。
      auto s = c->state.load();
      // 仍持有预留时收到通知只应对应注册成功或失败。
      XLOGF_IF(FATAL,
               s != Chunk::State::kActive && s != Chunk::State::kFailed,
               "chunk {} state is {} after materializeBaton — expected kActive or kFailed",
               c->id,
               (int)s);
    }
    // 同时覆盖等待后得知失败和检查前已经失败两种情况。
    if (c->state.load() == Chunk::State::kFailed) {
      // 在池锁内统一撤销本批对各块的占用。
      std::lock_guard g(mu_);
      // 最后一段预留退还时可能连同失败块对象一起删除。
      rollbackAll(rsv);
      // 依赖者也按一次申请失败计数。
      dma_alloc_failed.addSample(1);
      // 返回共享块注册错误，此处读取块号依赖回滚后对象仍然存活。
      co_return MAKE_ERROR_F(StorageClientCode::kMemoryError, "chunk {} materialization failed", c->id);
    }
  }

  // 全部预留都已有可用的注册内存，才按原始顺序生成切片。
  auto allocResult = buildResult(st->sizes, st->cs, rsv);
  // 慢路径与同步路径共用成功计数口径。
  dma_alloc_requests.addSample(1);
  // 将整批切片和归还记录交给等待任务的调用方。
  co_return allocResult;
}

// buildResult: slice a fully-materialized reservation into the caller-visible
// blocks.
// bufs: one RDMABuf per original size (sliced from coalesced placements).
// freeHandle: one DmaBlock per merged placement — the actual extents to free.
// The caller gets N bufs (one per size) and frees all at once via freeHandle.
// 用同一份预留生成按输入顺序访问的视图和按实际区间归还的凭据。
DmaAllocResult DmaPoolAllocator::buildResult(std::span<const uint32_t> sizes,
                                             const CoalescedSizes &cs,
                                             const Reservation &rsv) {
  // 合并长度只包含申请量，可与实际占用相减得到额外尾段。
  auto &merged = cs.merged;
  // 输入下标经此映射找到预留位置，不能直接当作组号。
  auto &groupOf = cs.groupOf;
  // 每组对应一段连续预留和一条归还记录。
  const size_t nGroups = merged.size();
  // 各组单独维护已切出的字节数，允许不同组的输入交错出现。
  std::vector<uint32_t> groupOff(nGroups, 0);
  // 为每组记录最后一个原始输入下标。
  std::vector<size_t> lastInGroup(nGroups, 0);
  // 顺序覆盖同组下标，最终留下唯一可接收尾段的成员。
  for (size_t i = 0; i < sizes.size(); ++i) lastInGroup[groupOf[i]] = i;

  DmaAllocResult allocResult;
  // 业务视图按原始项数预留空间。
  allocResult.bufs.reserve(sizes.size());
  // 归还记录只需按实际切分的组数保留空间。
  allocResult.freeHandle.reserve(nGroups);

  // 按原请求顺序依次交付，确保 EC 读能按约定取首块作为数据区。
  for (size_t i = 0; i < sizes.size(); ++i) {
    // 查出本项对应的合并区间。
    uint32_t g = groupOf[i];
    // 组号必须落在预留数组对应的范围内。
    XLOGF_IF(FATAL, g >= nGroups, "groupOf[{}]={} out of range ({})", i, g, nGroups);
    // 取出该组所在大块、起始偏移和实际占用长度。
    auto &p = rsv.placements[g];
    // 普通成员只占原请求长度，避免挤占下一成员。
    uint32_t sz = sizes[i];
    // 仅组尾接收额外字节，保证同组视图互不重叠。
    if (i == lastInGroup[g]) sz += p.bytes - merged[g];  // fold absorbed slack into last buf
    // 将块内起点与组内游标相加，切出共享注册内存的子视图。
    allocResult.bufs.push_back(p.chunk->buf.subrange(p.offset + groupOff[g], sz));
    // 只按原长度推进游标，额外尾段之后不会再有同组成员。
    groupOff[g] += sizes[i];
    // 统计调用方实际拿到的切片长度。
    dma_alloc_size.addSample(sz);
  }

  // Build freeHandle from placements: one block per merged group.
  // 逐组生成整段归还凭据，不为同组的各个子视图重复登记。
  for (auto &p : rsv.placements) {
    // 每轮单独组装一条可定位到原块的记录。
    DmaBlock blk;
    // 保留覆盖组内全部成员及尾段的注册视图。
    blk.buf_ = p.chunk->buf.subrange(p.offset, p.bytes);
    // 缓存整段首地址，直接对应块起点加预留偏移。
    blk.addr = blk.buf_.ptr();
    // 归还时用实际占用量恢复空闲字节和额度。
    blk.bytes = p.bytes;
    // 保存稳定编号，释放时通过块表重新定位对象。
    blk.chunkId = p.chunk->id;
    // 记录整组起点，不能使用组内最后一个切片的偏移。
    blk.byteOff = p.offset;
    // 将已填完的凭据移入本批归还列表。
    allocResult.freeHandle.push_back(std::move(blk));
  }
  // 两个列表长度可能不同，必须作为同一批结果管理。
  return allocResult;
}

// cancelPending: roll back a pending allocation whose handle was dropped
// without awaiting wait(). Mirrors the timeout cleanup in finishAlloc: unlink
// the waiter if still queued, otherwise return the (possibly just-granted)
// reservation.
// 句柄在启动等待任务前被丢弃时，撤销仍归它负责的申请。
void DmaPoolAllocator::cancelPending(std::unique_ptr<PendingState> st) {
  // 与并发授权互斥，避免在判断节点状态后又被转入预留。
  std::lock_guard g(mu_);
  // 曾经入队的申请可能仍在等待，也可能刚刚获准。
  if (st->waiter) {
    // 仅仍在队列中的节点需要主动摘链。
    if (st->waiter->hook.is_linked()) {
      // 在待完成状态销毁之前移除队列对它的借用。
      waitQ_.erase(waitQ_.iterator_to(*st->waiter));
    }
    // 已获授权的节点即使已经摘链也持有实际区间。
    if (st->waiter->granted.load()) {
      // 退回由队列授予、尚未转入完成协程的预留。
      rollbackAll(st->waiter->rsv);
    }
  } else {
    // 直接准入后还未注册的请求，其预留保存在请求自身。
    rollbackAll(st->rsv);
  }
  // 移除队首或释放区间后立即尝试推进后继请求。
  drain();
}

// alloc: allocate one block per entry in `sizes`, all or nothing.
// 为不需要同步分流的调用者封装一次完整的整批申请。
CoTryTask<DmaAllocResult> DmaPoolAllocator::alloc(std::span<const uint32_t> sizes, std::optional<Duration> timeout) {
  // 先同步检查入参并尝试占用整批空间。
  auto handle = startAlloc(sizes, timeout);
  // 参数错误、停机或无法准入的异常直接传给调用方。
  CO_RETURN_ON_ERROR(handle);
  // 全部区间都在已注册块上时无需挂起。
  if (handle->ready()) {
    // 取走结果，使局部句柄析构时不再归还这些区间。
    co_return handle->take();
  }
  // 将待完成状态交给协程并等待最终结果。
  co_return co_await handle->wait();
}

// tryAdmit: quota + placement, all-or-nothing. Any shortfall undoes the
// partial reservation exactly; no side effects escape a failed attempt.
// Since alloc() bounds a request's total to chunk_bytes and both caps are clamped
// to ≥ chunk_bytes, this is guaranteed to succeed against a completely empty pool,
// so the wait-queue head always converges.
// 在池锁内试分配所有组，成功才统一记账，失败则撤销部分成果。
bool DmaPoolAllocator::tryAdmit(std::span<const uint32_t> sizes, Reservation &rsv) {
  // 合并不改变总需求，先按未吸收尾段的长度检查额度。
  const uint64_t total = totalBytes(sizes);
  // 已有实际占用加本批需求超过准入额度时不再尝试切分。
  if (allocBytes_ + total > admitCapBytes()) {
    // 保留原有块表和空闲索引，交给调用者决定排队或等待下次重试。
    return false;
  }

  // 一次尝试共用同一尾段阈值，后续重试会重新读取配置。
  const uint32_t minExt = config_.min_extent_bytes();
  // 缓存上一组所用的块，首组需要重新选块。
  Chunk *c = nullptr;
  // 另计实际切出量，吸收尾段后可能超过本次额度检查使用的需求量。
  uint64_t actualTotal = 0;
  // 每个合并组必须落在同一段连续空间中，各组可以分属不同大块。
  for (uint32_t bytes : sizes) {
    // Reuse the last chunk while it can still fit `bytes`, avoiding a full
    // pickChunk scan (O(num_chunks)) for every block.
    // 首组或当前块最长空闲段不足时才扫描整张块表。
    if (!c || c->largestRun < bytes) {
      // 按状态和剩余空间挑选能容纳本组的块。
      c = pickChunk(bytes);
    }
    // 现有块均不合适时才考虑扩大池内登记容量。
    if (!c) {
      // 新增一整块会超过容量上限时，即便尚有字节额度也不能继续。
      if (mappedBytes() + chunkBytes_ > effectiveCapBytes()) {
        // 此时尚未统一记账，只撤销已切区间和本轮创建的占位。
        undoReservation(rsv);
        // 让请求保持整批未获准的状态，不能交付部分结果。
        return false;
      }
      // 先在锁内登记可切分空间，耗时的内存注册留到锁外。
      c = createPlaceholderChunk();
      // 记录创建责任，供完成阶段注册或失败时清理。
      rsv.spawned.push_back(c);
    }
    // 从最适合的空闲段头部切出本组，同时得到含尾段的实际长度。
    auto [off, actual] = c->alloc(bytes, minExt);
    // 按合并组顺序保存切分结果，方便切片和精确回滚。
    rsv.placements.push_back({c, off, actual});
    // 计入被吸收的零碎空间，避免它脱离池的占用账目。
    actualTotal += actual;
  }

  // 全部组均已放置才计费，此处没有按扩大后的长度再次检查额度。
  allocBytes_ += actualTotal;
  // 成功只代表取得预留，底层内存可能仍需注册。
  return true;
}

// undoReservation: exact rollback of a partial tryAdmit (quota was not charged yet).
// 撤销锁内尚未计费的试分配，不扣减其他请求的在用额度。
void DmaPoolAllocator::undoReservation(Reservation &rsv) {
  // 遍历本轮已成功切出的部分区间。
  for (auto &p : rsv.placements) {
    // 按实际长度退回，必要时把重新空出的活动块转回空闲状态。
    releaseExtent(p.chunk, p.offset, p.bytes);
  }
  // 清除已失效的位置，队首下次重试从空预留开始。
  rsv.placements.clear();

  // 新占位尚未离开本次临界区，不会有其他请求持有其中的区间。
  for (auto *c : rsv.spawned) {
    // 确认本轮切出的所有字节均已归还才能移除占位。
    XLOGF_IF(FATAL, c->freeBytes != chunkBytes_, "spawned chunk {} not free on undo", c->id);
    // 删除占位并恢复可登记容量，此时还未发生底层注册。
    chunks_.erase(c->id);
  }
  // 删除已失效的借用指针，避免下轮误当作待注册块。
  rsv.spawned.clear();
}

// rollbackAll: called AFTER quota has been charged by tryAdmit. Releases
// placements to the free index, marks spawned chunks Failed (waking any
// waiters blocked on their Baton), releases the quota, and calls drain() to
// wake the next waiter. Used by: alloc() after materialization failure or
// timeout/cancellation, and by stop() to clean up a waiter that was still
// queued after the caller violated the shutdown contract.
//
// undoReservation: called DURING tryAdmit when a partial reservation cannot
// be completed — quota has NOT been charged yet (allocBytes_ not incremented),
// so only placements and spawned chunks need to be cleaned up. No drain()
// needed because the global state is unchanged from the caller's perspective.
// rollbackAll: release all resources in a reservation and cascade wakeups.
// Computes the actual reserved bytes from placements (p.bytes may exceed the
// requested sizes due to min_extent_bytes absorption), so allocBytes_ stays
// accurate even when absorption occurred.
// 回滚已计费的预留，先发布共享块失败，再退还区间并重试队首。
void DmaPoolAllocator::rollbackAll(Reservation &rsv) {
  // Own placeholder chunks: mark failed and wake reservers so they roll back.
  // 只处理本请求负责注册的块，不能替其他创建者判定失败。
  for (auto *c : rsv.spawned) {
    // 对未完成的占位发布失败，已经成功注册的活动块仍可复用。
    if (c->state.load() == Chunk::State::kCreating) c->state.store(Chunk::State::kFailed);
    // 唤醒依赖失败块的所有请求，让它们分别撤销自身预留。
    if (c->state.load() == Chunk::State::kFailed) c->materializeBaton.post();
  }
  // 后续归还最后一段可能删除失败块，先清空创建者的指针列表。
  rsv.spawned.clear();

  // 从实际切分记录重算本批应退额度。
  uint64_t actualReserved = 0;
  // 逐段归还，包括借用其他请求创建的块上的区间。
  for (auto &p : rsv.placements) {
    // 用实际占用长度抵消准入记账，避免吸收的尾段永久占用额度。
    actualReserved += p.bytes;
    // 释放最后一段可能同时移除失败块，此后不能再借该段访问块对象。
    releaseExtent(p.chunk, p.offset, p.bytes);
  }
  // 防止同一批位置再次参与回滚。
  rsv.placements.clear();

  // 扣账前检查本批占用没有超过池内总额，避免无符号减法下溢。
  XLOGF_IF(FATAL,
           actualReserved > allocBytes_,
           "rollbackAll: reserved {} bytes (actual) but allocBytes_ is only {}",
           actualReserved,
           allocBytes_);
  // 先恢复可用额度，使队首能看到本次释放的容量。
  allocBytes_ -= actualReserved;
  // 仍在池锁内按序授权，后到请求不能抢先拿走刚退回的空间。
  drain();
}

// pickChunk: single-pass, priority Active (fullest first) > Creating
// (fullest first) > Empty (always lowest priority, newest first).
// 单次扫描挑选可放置本组的大块，优先复用已经在用的注册内存。
DmaPoolAllocator::Chunk *DmaPoolAllocator::pickChunk(uint32_t bytes) {
  // 尚未遇到符合连续长度要求的候选块。
  Chunk *best = nullptr;
  // 遍历块表，每轮只保留到目前为止最合适的候选。
  for (auto &[_, c] : chunks_) {
    // 在池锁保护下读取状态，和本轮空间检查对应同一时刻。
    auto s = c->state.load();
    // 失败块只为等待其余预留撤销而保留，不允许再分配。
    if (s == Chunk::State::kFailed) continue;
    // 即使空闲总量充足，最长连续段不足也无法放下本组。
    if (c->largestRun < bytes) continue;
    // 首个合格块直接作为后续比较的基准。
    if (!best) {
      // 暂借表中对象，不改变它的所有权或状态。
      best = c.get();
      // 跳过与自身的优先级比较。
      continue;
    }
    // 取现有候选状态，与当前块按同一规则排序。
    auto bestState = best->state.load();
    // 把可选状态映射为数值越小越优先的等级。
    auto prio = [](Chunk::State s) -> int {
      // 活动块可直接切片，创建中块需等待，最后才动用完整空块。
      return s == Chunk::State::kActive ? 0 : s == Chunk::State::kCreating ? 1 : 2;
    };
    // 先比较状态等级，只有同级才比较空闲量或空闲时间。
    int pBest = prio(bestState), pCur = prio(s);
    // 更高优先级覆盖旧候选，不受剩余空间多少影响。
    if (pCur < pBest) {
      // 保存当前块供下一轮继续比较。
      best = c.get();
    // 同一状态下再决定怎样集中占用或保留空块。
    } else if (pCur == pBest) {
      // 空块容量相同，使用空闲起点区分复用顺序。
      if (s == Chunk::State::kEmpty) {
        // 优先取最近变空的块，使较早空出的块仍有机会到期淘汰。
        if (c->emptySince > best->emptySince) best = c.get();  // newest first
      } else {
        // 活动或创建中的块选剩余字节较少者，把占用集中到更少的块上。
        if (c->freeBytes < best->freeBytes) best = c.get();  // fullest first
      }
    }
  }

  // 只激活最终选中的空块，扫描中被替换的候选仍可正常淘汰。
  if (best && best->state.load() == Chunk::State::kEmpty) {
    // 复核被选空块能提供所需连续长度，否则索引与选择结果矛盾。
    XLOGF_IF(FATAL,
             best->largestRun < bytes,
             "pickChunk: empty chunk {} largestRun {} < {}",
             best->id,
             best->largestRun,
             bytes);
    // 在同一临界区内恢复活动状态，随后由准入流程切出区间。
    best->state.store(Chunk::State::kActive);
    // 清除上一轮空闲起点，下次整块归还再重新计时。
    best->emptySince = SteadyClock::time_point{};
  }

  // 没有合格候选时返回空指针，由准入流程检查能否创建新块。
  return best;
}

// ---- Chunk methods ----------------------------------------------------------

// 用固定容量初始化空闲总量和最长段，整块仍处于待注册状态。
DmaPoolAllocator::Chunk::Chunk(uint64_t id_, uint32_t chunkBytes)
    : id(id_),
      capacity_(chunkBytes),
      freeBytes(chunkBytes),
      largestRun(chunkBytes) {
  // 偏移索引先登记从零开始、覆盖整块的空闲段。
  freeByOffset[0] = chunkBytes;
  // 长度索引登记同一区间，使尚未注册的块也能参与切分。
  freeBySize.insert({chunkBytes, 0});
}

// Best-fit extent allocation from free lists. Returns {offset, actual_bytes}.
// With min_extent_bytes > 0, absorbs remainders smaller than min_extent_bytes.
// 从最短可用空闲段的头部切分，维护两个索引及连续空间统计。
std::pair<uint32_t, uint32_t> DmaPoolAllocator::Chunk::alloc(uint32_t bytes, uint32_t min_extent_bytes) {
  // 按长度下界寻找最小适配段，同长度时取起点最靠前的段。
  auto it = freeBySize.lower_bound({bytes, 0});
  // 上层已核对最长段，查找失败表明索引与统计不一致。
  XLOGF_IF(FATAL, it == freeBySize.end(), "no suitable extent in chunk {}", id);

  // 删除索引节点前复制原段边界，供计算残余区间使用。
  auto [length, offset] = *it;
  // 从长度索引移除整段，防止后续选中已切出的部分。
  freeBySize.erase(it);
  // 同步从偏移索引删除旧边界，后续只插入保留的尾段。
  auto erasedOffset = freeByOffset.erase(offset);
  // 两个索引应一一对应，偏移记录缺失属于内部错误。
  XLOGF_IF(FATAL, erasedOffset != 1, "freeByOffset missing offset {} in chunk {}", offset, id);

  // 默认只占用申请字节，吸收尾部时才扩大。
  uint32_t actual = bytes;
  // 恰好用完时无需重建空闲段，只有正余量需要决定去留。
  if (uint32_t remain = length - bytes; remain > 0) {
    // 启用吸收且尾段严格小于阈值才整段取走，等于阈值则保留。
    if (min_extent_bytes > 0 && remain < min_extent_bytes) {
      // 将短尾计入本次实际占用，归还时也要一并退回。
      actual = length;  // absorb the tiny remainder
    } else {
      // 保留尾段从本次申请区间的结束位置起算。
      uint32_t remOffset = offset + bytes;
      // 按新起点登记剩余字节，供后续归还查找邻居。
      freeByOffset[remOffset] = remain;
      // 同步恢复长度索引，使余段可被下一次分配选中。
      freeBySize.insert({remain, remOffset});
    }
  }

  // 扣除实际占用量，吸收的尾段不再算作空闲。
  freeBytes -= actual;
  // 原最长段可能已被切短，从长度索引末端重新取值，无剩余时记零。
  largestRun = freeBySize.empty() ? 0 : freeBySize.rbegin()->first;

  // 交回原段起点和实际长度，供预留记录精确记账。
  return {offset, actual};
}

// Insert a freed extent, eagerly merging with adjacent free neighbors.
// Returns false (leaving the index untouched) when the extent is not currently
// live — a double free or an overlap with an existing free extent. Both checks
// read off the same neighbors we already need for coalescing, so detection adds
// no extra lookup.
// 先排除与空闲段重叠的归还，再将左右相接的空闲段合为一段。
bool DmaPoolAllocator::Chunk::mergeExtent(uint32_t byteOff, uint32_t bytes) {
  // rightIt: first free extent starting at or after byteOff.
  // 找出起点不小于归还起点的首个空闲段，由它定位两侧邻居。
  auto rightIt = freeByOffset.lower_bound(byteOff);

  // A live extent can never reach into a free extent. So rightIt (if any) must
  // start at or after byteOff+bytes: rightIt->first == byteOff is an exact double
  // free, and byteOff < rightIt->first < byteOff+bytes is an overlap.
  // 右邻起点落在归还区间内部或与其同起点，说明包含已空闲字节。
  if (rightIt != freeByOffset.end() && rightIt->first < byteOff + bytes) {
    // 在修改任何索引前拒绝，调用者不会增加空闲量。
    return false;
  }
  // The preceding free extent must end at or before byteOff; ending past it means
  // byteOff falls inside an already-free extent (double free).
  // 右邻迭代器前还有记录时才存在左邻，右邻为尾后位置也适用。
  const bool hasLeft = rightIt != freeByOffset.begin();
  // 无左邻时使用尾后标记，避免对首迭代器向前移动。
  auto leftIt = hasLeft ? std::prev(rightIt) : freeByOffset.end();
  // 左邻末端超过归还起点，说明归还区间从空闲段内部开始。
  if (hasLeft && leftIt->first + leftIt->second > byteOff) {
    // 保留两份索引原样，拒绝重复或重叠归还。
    return false;
  }

  // 未与左侧相接时，新空闲段从本次归还起点开始。
  uint32_t mergedStart = byteOff;
  // 先只计本次归还长度，再加入原来就空闲的邻段。
  uint32_t mergedLen = bytes;

  // Coalesce the left neighbor if it abuts byteOff.
  // 左邻末端恰好等于归还起点时，两段之间没有在用字节。
  if (hasLeft && leftIt->first + leftIt->second == byteOff) {
    // 合并后的起点向左扩展到左邻首字节。
    mergedStart = leftIt->first;
    // 合并长度纳入左邻，但这部分不能重复增加空闲总量。
    mergedLen += leftIt->second;
    // 用原长度和原起点删除左邻的旧排序键。
    auto n1 = freeBySize.erase({leftIt->second, leftIt->first});
    // 必须恰好移除一条对应记录，否则两个索引已失配。
    XLOGF_IF(FATAL, n1 != 1, "freeBySize erase failed for ({}, {}) in chunk {}", leftIt->second, leftIt->first, id);
    // 删除左邻的偏移记录，右邻迭代器仍可继续使用。
    freeByOffset.erase(leftIt);  // does not invalidate rightIt
  }
  // Coalesce the right neighbor if it abuts byteOff+bytes.
  // 向左合并不改变右边界，仍用原归还末端判断能否接上右邻。
  if (rightIt != freeByOffset.end() && byteOff + bytes == rightIt->first) {
    // 将右邻整段纳入最终的连续空间。
    mergedLen += rightIt->second;
    // 在写入新长度前移除右邻原有的长度键。
    auto n1 = freeBySize.erase({rightIt->second, rightIt->first});
    // 检查长度索引中确实存在对应的右邻。
    XLOGF_IF(FATAL, n1 != 1, "freeBySize erase failed for ({}, {}) in chunk {}", rightIt->second, rightIt->first, id);
    // 清掉已被合入的右邻起点，避免出现相互覆盖的记录。
    freeByOffset.erase(rightIt);
  }

  // 将最终连续段按最左起点登记一次。
  freeByOffset[mergedStart] = mergedLen;
  // 同步插入合并后的长度键，供最小适配查找。
  freeBySize.insert({mergedLen, mergedStart});
  // 归还只可能增大最长连续空间，无需重新扫描其他段。
  largestRun = std::max(largestRun, mergedLen);
  // 告知上层可以增加本次实际归还的空闲字节数。
  return true;
}

// Slow (memalign + ibv_reg_mr) — call outside mu_.
// 在池锁外为占位块取得可供各切片共享的注册内存。
Result<Void> DmaPoolAllocator::Chunk::materialize() {
  // 底层先分配整块内存，再逐设备注册并缓存远程密钥。
  auto newBuf = net::RDMABuf::allocate(capacity_);
  // 分配或注册任一步失败都会得到无效视图。
  if (!newBuf) {
    // 将失败映射为客户端内存错误，由创建者负责通知和回滚。
    return MAKE_ERROR_F(StorageClientCode::kMemoryError, "RDMABuf::allocate failed for chunk {}", id);
  }
  // 将成功注册的整块视图移入占位对象，稍后再发布活动状态。
  buf = std::move(newBuf);
  // 这里只确认底层资源就绪，等待者由完成协程另行通知。
  return Void{};
}

// ---- allocator extent management --------------------------------------------

// Return one live extent to the free index; advance chunk lifecycle if fully free.
// `bytes` comes from the caller (DmaBlock handle / reservation); mergeExtent
// validates it against the free index and rejects a double free without mutating
// state, in which case we leave freeBytes untouched and report 0 freed.
// 在池锁内归还一段实际占用，只有空闲索引接受后才更新计数。
uint32_t DmaPoolAllocator::releaseExtent(Chunk *c, uint32_t offset, uint32_t bytes) {
  // 若与已有空闲段重叠，不能再次把同一批字节计为空闲。
  if (!c->mergeExtent(offset, bytes)) {
    DMA_DFATAL("releaseExtent: offset {} ({} bytes) in chunk {} is not a live extent (double free?)",
               offset,
               bytes,
               c->id);
    // 返回零使批量释放不会重复扣减池内占用。
    return 0;
  }
  // 只加回本次归还长度，合并进来的邻段原本就已计入。
  c->freeBytes += bytes;
  // 整块再无预留时，才允许进入空闲或删除流程。
  if (c->freeBytes == chunkBytes_) {
    // 按状态处理最后一段归还，失败块可能在此被销毁。
    onChunkFullyFree(c);
  }
  // 将成功退回的字节数交给上层汇总扣账。
  return bytes;
}

// 在最后一段归还时根据注册进度决定整块的去留。
void DmaPoolAllocator::onChunkFullyFree(Chunk *c) {
  // 取得整块空闲时的状态，区分正常归还和预留撤销。
  auto s = c->state.load();
  // 已注册的块可缓存，未注册的块由相应清理路径接手。
  switch (s) {
    // 活动块的最后一个使用者已退出。
    case Chunk::State::kActive:
      // 保留底层注册并记录空闲起点，供复用或延迟淘汰。
      c->markEmpty();
      break;
    // 失败块已无其他请求靠预留维持其生存期。
    case Chunk::State::kFailed:
      // 立即移除失败块并释放容量预算，传入指针随之失效。
      chunks_.erase(c->id);
      break;
    // 锁内试分配撤销时新占位仍处于创建中，留给撤销流程统一删除。
    case Chunk::State::kCreating:
      break;
    // 已经空闲的块不应再有可归还的区间。
    case Chunk::State::kEmpty:
      // 报告重复状态转换，避免重新设置空闲计时。
      DMA_DFATAL("chunk {} released an extent while already EMPTY", c->id);
      break;
  }
}

// free: free an entire alloc() result, holding mu_ across the batch.
// 通过内部归还记录整批释放，业务切片的数量不参与扣账。
void DmaPoolAllocator::free(const DmaAllocResult &result) {
  // 持锁覆盖整批归还和后续授权，其他申请看不到中途释放的部分空间。
  std::lock_guard lock(mu_);
  // 只遍历实际切分区间，每个合并组退回一次。
  freeBlocks(result.freeHandle);
}

// --- AllocHandle ---

// 同步完成时保存结果，调用方未取走前由句柄负责归还。
DmaPoolAllocator::AllocHandle::AllocHandle(DmaAllocResult result, DmaPoolAllocator &pool)
    : pool_(&pool),
      result_(std::move(result)) {}

// 慢路径只移入状态指针，保持已挂入队列的节点地址不变。
DmaPoolAllocator::AllocHandle::AllocHandle(std::unique_ptr<PendingState> st, DmaPoolAllocator &pool)
    : pool_(&pool),
      pending_(std::move(st)) {}

// 句柄离开作用域时回收未取结果或取消未开始等待的申请。
DmaPoolAllocator::AllocHandle::~AllocHandle() { reset(); }

// 移交池指针并清空来源，使移出对象析构时跳过清理。
DmaPoolAllocator::AllocHandle::AllocHandle(AllocHandle &&o) noexcept
    : pool_(std::exchange(o.pool_, nullptr)),
      result_(std::move(o.result_)),
      pending_(std::move(o.pending_)) {}

// 用另一申请替换当前句柄，同时保证旧申请不会遗留占用。
DmaPoolAllocator::AllocHandle &DmaPoolAllocator::AllocHandle::operator=(AllocHandle &&o) noexcept {
  // 自移动时保留原状态，避免先撤销自己即将接管的申请。
  if (this != &o) {
    // 覆盖前先按旧池归还结果或取消排队。
    reset();
    // 接管新池的清理责任并解除来源绑定。
    pool_ = std::exchange(o.pool_, nullptr);
    // 转移可能存在的同步结果和相应归还凭据。
    result_ = std::move(o.result_);
    // 转移慢路径状态的所有权，队列中的节点无需重新挂接。
    pending_ = std::move(o.pending_);
  }
  return *this;
}

// 根据句柄尚未交出的资源选择撤销或正常归还。
void DmaPoolAllocator::AllocHandle::reset() {
  // 移出后的句柄已经失去清理责任。
  if (!pool_) return;
  // 仍持有慢路径状态说明等待任务尚未接管它。
  if (pending_) {
    // 交给池在锁内区分仍在排队和刚获授权两种情况。
    pool_->cancelPending(std::move(pending_));
  // 只有仍持有归还记录的同步结果需要释放。
  } else if (!result_.freeHandle.empty()) {
    // 通过原池退回整批区间并推动等待队列。
    pool_->free(result_);
    // 丢弃视图和归还凭据，避免清理时再次归还。
    result_ = DmaAllocResult{};
  }
}

// 从同步完成的句柄中移出结果，之后由接收方管理区间。
DmaAllocResult DmaPoolAllocator::AllocHandle::take() {
  // 待完成状态尚无可交付结果，直接取走违反接口约定。
  XLOGF_IF(FATAL, pending_ != nullptr, "AllocHandle::take called on a pending handle");
  // 连同归还凭据一起移出，供上层构造自动归还对象。
  return std::move(result_);
}

// 创建负责慢路径的任务，调用本函数时就转移待完成状态。
CoTryTask<DmaAllocResult> DmaPoolAllocator::AllocHandle::wait() {
  // 已就绪或已消费的句柄没有可交给任务的状态。
  XLOGF_IF(FATAL, pending_ == nullptr, "AllocHandle::wait called on a ready or consumed handle");
  // Not a coroutine: the returned task owns the pending state, so the handle
  // may be destroyed before the task is awaited.
  // 返回任务拥有排队节点，调用者必须等待它执行完清理或交付。
  return pool_->finishAlloc(std::move(pending_));
}

// freeBlocks: release a list of extents. Requires mu_ held. Called from free()
// and from white-box tests that construct DmaBlocks manually.
// 在一次临界区内核对归还凭据，按成功释放的总量更新额度。
void DmaPoolAllocator::freeBlocks(std::span<const DmaBlock> blocks) {
  // 从零累计本批实际退回的字节，异常记录不参与扣账。
  uint64_t freedBytes = 0;

  // 每条凭据描述一个真实区间，可能对应多个业务视图。
  for (const auto &b : blocks) {
    // 通过稳定块号查表，不依赖调用方提供的裸地址。
    auto it = chunks_.find(b.chunkId);
    // 找不到所属块时无法验证区间，也无法向空闲索引归还。
    if (it == chunks_.end()) {
      DMA_DFATAL("free: unknown chunk {} (offset {}, {} bytes)", b.chunkId, b.byteOff, b.bytes);
      // 诊断后若继续运行则跳过该条，仍尝试释放其余合法区间。
      continue;
    }
    // 按原偏移和实际长度退回，重叠归还贡献零字节。
    freedBytes += releaseExtent(it->second.get(), b.byteOff, b.bytes);
  }

  // 检查成功释放量不超过池内占用，避免扣账下溢。
  XLOGF_IF(FATAL, freedBytes > allocBytes_, "free: freed {} bytes but allocBytes_ is only {}", freedBytes, allocBytes_);
  // 一次扣除本批真正归还的字节，使额度与空闲索引一致。
  allocBytes_ -= freedBytes;
  // 在释放池锁前优先把可用空间授予已排队请求。
  drain();
}

// --- Allocation RAII wrapper ---

// 接收完整分配结果并借用原池，业务方只需维持包装对象的生命周期。
Allocation::Allocation(DmaAllocResult result, DmaPoolAllocator &pool)
    : result_(std::move(result)),
      pool_(&pool) {}

// 业务作用域结束或错误提前返回时自动退回整批区间。
Allocation::~Allocation() { reset(); }

// 连同归还责任一起移动结果，来源对象不再指向原池。
Allocation::Allocation(Allocation &&o) noexcept
    : result_(std::move(o.result_)),
      pool_(std::exchange(o.pool_, nullptr)) {}

// 替换持有的批次时先释放旧批次，允许来源属于另一个池。
Allocation &Allocation::operator=(Allocation &&o) noexcept {
  // 自移动时不能提前释放仍需使用的区间。
  if (this != &o) {
    // 使用旧池归还旧结果，再覆盖内部成员。
    reset();
    // 接管新批次的视图和归还记录。
    result_ = std::move(o.result_);
    // 关联新批次所属池，并让来源对象析构时跳过归还。
    pool_ = std::exchange(o.pool_, nullptr);
  }
  return *this;
}

// 主动结束本批独占使用，归还后即使还保留视图副本也不能继续访问。
void Allocation::reset() {
  // 只有同时绑定池且持有归还记录时才有实际占用需要释放。
  if (pool_ && !result_.freeHandle.empty()) {
    // 归还过程中池就可能把同一区间授予下一请求。
    pool_->free(result_);
    // 解除原池绑定，使重复清理不再触及池。
    pool_ = nullptr;
    // 清空本地视图和凭据，释放本对象持有的共享引用。
    result_ = DmaAllocResult{};
  }
}

// drain: grant-based FIFO wakeup. Stops at the first head that cannot
// be fully admitted — strict FIFO, large requests cannot starve.
// 在池锁内连续为队首预留整批资源，先完成授权再通知等待者。
void DmaPoolAllocator::drain() {
  // 每轮只考虑当前队首，直到队列清空或一个正常请求暂时无法满足。
  while (!waitQ_.empty()) {
    // 借用请求持有的节点，出队后仍可通知该节点。
    auto &w = waitQ_.front();
    // 使用当前可用额度和连续空间重试，失败时本轮部分切分已撤销。
    if (!tryAdmit(w.sizes, w.rsv)) {
      // 没有任何已用字节仍无法准入时，后续归还无法解除阻塞。
      if (allocBytes_ == 0) {
        DMA_DFATAL("drain: pool is completely free but can't admit head waiter ({} blocks, {} bytes) — bug?",
                   w.sizes.size(),
                   totalBytes(w.sizes));
        // 异常诊断后若继续执行，摘除无法满足的队首。
        waitQ_.pop_front();
        // 不设置授权标志，等待者恢复后走未获准分支。
        w.baton.post();
        // 让后续请求仍有机会获得资源。
        continue;
      }
      // 正常资源不足时保留队首，禁止后面较小的请求绕过它。
      break;
    }
    // 预留已完整写入节点，发布授权使等待者无需再次申请。
    w.granted.store(true);
    // 先摘链再通知，随后取得锁的取消回调会发现授权方已经处理。
    waitQ_.pop_front();
    // 唤醒等待者接管预留，此时它仍可能需要完成底层注册。
    w.baton.post();
  }
}

// waitForGrant: wait for baton with timeout and cancellation support.
// Called with mu_ released; the cancellation callback acquires mu_ independently.
// Returns with mu_ still released; caller re-locks and checks w.granted.
//
// `timeout` covers only the queue-wait time, not the entire alloc() call.
// nullopt means wait indefinitely; 0 means try-once (immediate timeout).
// 在池锁外等待授权通知，超时分支借助取消回调与授权方竞争摘链。
CoTask<void> DmaPoolAllocator::waitForGrant(Waiter &w, std::optional<Duration> timeout) {
  // 将同一套节点等待逻辑用于有无定时器的两条路径。
  auto waitImpl = [&]() -> CoTask<void> {
    // 读取当前等待任务的取消令牌，使外部取消或定时器能触发摘队。
    const auto &ct = co_await folly::coro::co_current_cancellation_token;
    // 仅由成功摘链的取消回调标记，区分取消和其他通知来源。
    bool cancelled = false;
    {
      // 在挂起前注册回调，退出作用域时结束对局部变量的借用。
      folly::CancellationCallback cb{ct, [&] {
                                       {
                                         // 与授权、停机共用池锁，确保只有一方能摘除当前节点。
                                         std::lock_guard g(mu_);
                                         // 已出队说明其他路径负责通知，取消方不能再覆盖授权结果。
                                         if (!w.hook.is_linked()) return;
                                         // 取消方取得摘链权，阻止后续分配继续向该节点写入预留。
                                         waitQ_.erase(waitQ_.iterator_to(w));
                                         // 记录本次唤醒由取消引起，供等待恢复后传播。
                                         cancelled = true;
                                       }
                                       // 解除池锁再通知，让恢复后的清理路径能够重新加锁。
                                       w.baton.post();
                                     }};
      // 等待授权、停机或取消中的一方发出通知。
      co_await w.baton;
    }
    // 回调已退出作用域，只有取消成功摘链时才走取消传播路径。
    if (cancelled) {
      // 向包裹等待过程的协程报告取消，让外层决定如何接收。
      co_yield folly::coro::co_cancelled;
    }
  };

  // 未指定时长则直接等待，不额外包裹定时器或捕获取消异常。
  if (!timeout) {
    // 仍使用当前任务的取消令牌，未设置时限也可以被取消。
    co_await waitImpl();
    // 结束无限期等待分支，跳过下方超时处理。
    co_return;
  }
  // 将相对时长转换为微秒，零时长也通过定时器路径处理。
  auto timeoutDur = std::chrono::duration_cast<std::chrono::microseconds>(*timeout);
  // co_awaitTry captures any exception from timeoutNoDiscard. After this,
  // w.granted tells us: true = granted by drain(), false = timeout/cancel.
  // 捕获限时等待的结果，授权与超时竞争时由调用方复查节点的授权标志。
  auto result = co_await folly::coro::co_awaitTry(folly::coro::timeoutNoDiscard(waitImpl(), timeoutDur));
  // 仅等待任务报告异常时才需要辨别异常来源。
  if (result.hasException()) {
    // 取出异常信息以区分正常超时、取消和意外失败。
    auto &exc = result.exception();
    // 超时和操作取消属于预期结束方式，其他异常需要额外诊断。
    if (!exc.is_compatible_with<folly::FutureTimeout>() && !exc.is_compatible_with<folly::OperationCancelled>()) {
      // 记录意外异常，若继续执行则由完成协程检查节点是否仍在队中。
      DMA_DFATAL("dma_pool: waitForGrant unexpected exception: {}", exc.what().toStdString());
    }
  }
}

// createPlaceholderChunk: insert a CREATING chunk whose space is
// immediately placeable.
// 锁内登记整块逻辑空间，使后续请求能在注册完成前预留其余区间。
DmaPoolAllocator::Chunk *DmaPoolAllocator::createPlaceholderChunk() {
  // 取递增前的编号作为新键，撤销占位也不回退编号。
  uint64_t id = nextChunkId_.fetch_add(1);
  // 只构造空闲索引和状态，尚未调用底层内存分配。
  auto c = Chunk::create(id, chunkBytes_);
  // 转移所有权前保存对象地址，供本轮预留记录借用。
  Chunk *ptr = c.get();
  // 由块表独占对象，从现在起整块容量已计入上限。
  chunks_[ptr->id] = std::move(c);
  // 返回非拥有指针，由本次准入流程登记创建责任。
  return ptr;
}

// refreshGeometryLocked: snapshot cap_bytes / frag_headroom_pct into the
// tick-latched caps, mirroring the construction formula. Returns true if either
// value changed. Requires mu_ held; the constructor calls it before any
// concurrent use. Relaxed stores pair with the lock-free relaxed loads in the
// alloc() entry check — the value can be momentarily stale there, but the
// tick-time drain (on a geometry change) is the backstop, so a torn read is the
// only real hazard.
// 构造时或后台持锁时刷新两项上限，供准入流程使用同一轮配置。
bool DmaPoolAllocator::refreshGeometryLocked() {
  // 即使配置缩到一块以下，也为登记一个完整大块留出容量。
  const uint64_t newEff = std::max<uint64_t>(config_.cap_bytes(), chunkBytes_);
  // 按百分比扣除碎片余量并向下取整，再确保额度至少容纳一块。
  const uint64_t newAdmit = std::max<uint64_t>(newEff * (100 - config_.frag_headroom_pct()) / 100, chunkBytes_);
  // 两种上限任一改变都可能影响队首，写入前先与旧值比较。
  const bool changed = newEff != effectiveCapBytes_.load(std::memory_order_relaxed) ||
                       newAdmit != admitCapBytes_.load(std::memory_order_relaxed);
  // 发布新增整块时使用的容量快照，已有块不会因此被强制移除。
  effectiveCapBytes_.store(newEff, std::memory_order_relaxed);
  // 发布新申请使用的字节额度，不追溯调整已获准请求。
  admitCapBytes_.store(newAdmit, std::memory_order_relaxed);
  // 返回变化标志，让后台只在额度或容量变化时主动重试队列。
  return changed;
}

// tick: refresh tick-latched geometry, drain the wait queue on a geometry
// change, decay empty chunks, and sample metrics.
//
// Geometry: cap_bytes / frag_headroom_pct are latched here. On a change we
// drain the queue — a grow may newly admit quota-blocked waiters. A shrink can
// never strand a waiter: every request is bounded to chunk_bytes, and both caps
// are clamped to ≥ chunk_bytes, so any queued request stays satisfiable.
// Absent a geometry change, decay is capacity-neutral for placement (destroying
// an empty chunk frees exactly the headroom to create one back) and every other
// unblocking event already drains at its source (free / rollbackAll / timed-out
// waiter), so no unconditional drain is needed here.
//
// Decay at most one chunk per tick to avoid thrash — a burst of frees that
// empties many chunks should not immediately unmap them all, since they may be
// reused shortly.
// 每轮刷新容量、尝试淘汰一个空块并采集队列与内存状态。
void DmaPoolAllocator::tick() {
  // 在临界区外保留待释放对象的所有权，避免锁内执行设备注销。
  std::unique_ptr<Chunk> victim;
  {
    // 与分配和释放互斥，确保选中的空块在摘除前不会重新投入使用。
    std::lock_guard lock(mu_);

    // 每轮都刷新配置，仅在上限变化且仍有排队请求时尝试授权。
    if (refreshGeometryLocked() && !waitQ_.empty()) {
      // 扩容可能直接满足队首，无需再等下一笔归还。
      drain();  // a cap grow may newly admit quota-blocked waiters
    }

    // 读取本轮允许长期保留的空块数。
    const auto keepEmpty = config_.resident_empty_chunks();
    // 取得空块进入淘汰候选所需的最短空闲时间。
    auto decayDur = config_.decay_time();
    // 用同一单调时钟采样点计算空闲年龄和队首等待时长。
    const auto now = SteadyClock::now();

    // Count empties and find the oldest one past decay.
    // 统计所有空块，尚未到期的也计入保留数量比较。
    size_t emptyCnt = 0;
    // 暂存最早变空的候选，初始没有可淘汰对象。
    Chunk *oldest = nullptr;
    // 扫描块表一次，同时计算数量与最早空闲时刻。
    for (auto &[_, c] : chunks_) {
      // 只有已注册且无预留的块才能被后台淘汰。
      if (c->state.load() == Chunk::State::kEmpty) {
        // 增加空块计数，后面据此判断是否超过常驻数。
        ++emptyCnt;
        // 首次命中或发现更早变空的块时更新候选。
        if (!oldest || c->emptySince < oldest->emptySince) oldest = c.get();
      }
    }

    // 同时满足超出保留量、存在候选且空闲到期才移除一块。
    if (emptyCnt > keepEmpty && oldest && now - oldest->emptySince >= decayDur) {
      // 锁内从块表摘除，后续准入不再能选中它，容量预算随即释放。
      auto node = chunks_.extract(oldest->id);
      // 将大块所有权移出临界区，延后释放底层注册引用。
      victim = std::move(node.mapped());
    }

    // Report wait time of the head waiter.
    // 队列非空才更新等待时长，空队列时此处不写零。
    if (!waitQ_.empty()) {
      // 取当前队首的入队时刻计算等待秒数，保留小数部分。
      double sec = std::chrono::duration<double>(now - waitQ_.front().enqueueTime).count();
      // 上报队首当前等待年龄，不代表已完成申请的平均延迟。
      dma_wait_head_seconds.set(sec);
    }

    // 在锁内采集摘除后的块表和授权后的队列状态。
    sampleMetrics();
  }

  // 本轮实际移除了空块才需要执行锁外清理。
  if (victim) {
    // 释放池的整块视图，若仍有其他共享引用则底层注销还会延后。
    victim->destroy();
  }
}

// sampleMetrics: snapshot pool state for monitoring. Caller holds mu_.
// 持锁汇总池内状态，活动块利用率与全池登记容量采用不同口径。
void DmaPoolAllocator::sampleMetrics() {
  // 累计活动块中已经切出的字节。
  uint64_t liveBytes = 0;
  // 单独累计活动块总容量，排除常驻空块的影响。
  uint64_t mappedActive = 0;

  // 逐块检查状态，构造利用率和容量放大比例的共同输入。
  for (auto &[_, c] : chunks_) {
    // 跳过创建中、失败和空闲块，避免把未就绪容量计为活动容量。
    if (c->state.load() != Chunk::State::kActive) continue;
    // 每个活动块贡献一整块已注册容量。
    mappedActive += chunkBytes_;
    // 从块长扣除空闲量，得到含尾段的实际占用。
    liveBytes += chunkBytes_ - c->freeBytes;
  }

  // 上报活动块中的在用字节，可能小于全池已准入字节。
  dma_live_bytes.set(liveBytes);
  // 上报整个块表占用的容量预算，包含尚未完成注册的占位。
  dma_mapped_bytes.set(mappedBytes());
  // 只上报仍挂在准入队列中的节点数。
  dma_waiters.set(waitQ_.size());

  // 活动容量为零时跳过更新，避免分母为零。
  if (mappedActive > 0) {
    // 计算活动块内真正被区间占用的容量百分比。
    dma_pool_utilization_pct.set(100.0 * liveBytes / mappedActive);
  }
  // 没有活动占用时不计算每字节对应的容量放大比例。
  if (liveBytes > 0) {
    // 用活动容量除以实际占用，满载时为百分之一百。
    dma_bloat_factor_pct.set(100.0 * mappedActive / liveBytes);
  }
}

// stats: consistent snapshot under the pool lock.
// 在一次加锁期间生成调用方可独立持有的池状态快照。
DmaPoolAllocator::Stats DmaPoolAllocator::stats() const {
  // 阻止准入、归还和后台摘块穿插到各项统计之间。
  std::lock_guard lock(mu_);
  // 从全零快照开始累加，未出现的状态保留零计数。
  Stats s;
  // 记录整张块表对应的容量预算。
  s.mappedBytes = mappedBytes();
  // 复制已经扣账的实际占用，包含未完成注册的预留。
  s.allocBytes = allocBytes_;
  // 记录仍在等待准入的请求数，不含已授权未恢复者。
  s.waiters = waitQ_.size();

  // 遍历同一时刻的所有大块，分别汇总空闲量和状态数量。
  for (auto &[_, c] : chunks_) {
    // 在区分状态前加总，失败块的空闲段也计入该字段。
    s.freeBytes += c->freeBytes;
    // 每个块只按当前状态归入一个分支。
    switch (c->state.load()) {
      // 已完成注册且尚有占用的块计入活动数。
      case Chunk::State::kActive:
        ++s.activeChunks;
        break;
      // 可整块复用的注册内存计入空块数。
      case Chunk::State::kEmpty:
        ++s.emptyChunks;
        break;
      // 已占用块表容量但注册尚未发布的块单独计数。
      case Chunk::State::kCreating:
        ++s.creatingChunks;
        break;
      // 失败块没有独立计数字段，但仍计入前面的容量和空闲量。
      case Chunk::State::kFailed:
        break;
    }
  }
  // 按值交付快照，返回后池内状态可继续变化。
  return s;
}

#undef DMA_DFATAL

}  // namespace hf3fs::storage::client::blob
