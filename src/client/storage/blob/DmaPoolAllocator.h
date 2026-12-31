#pragma once

#include <atomic>
#include <cstdint>
#include <folly/IntrusiveList.h>
#include <folly/Utility.h>
#include <folly/experimental/coro/Baton.h>
#include <gtest/gtest_prod.h>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <vector>

#include "common/net/ib/RDMABuf.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/Result.h"
#include "common/utils/Size.h"
#include "common/utils/UtcTime.h"

#define ALL_FRIEND_TESTS()                                                  \
  FRIEND_TEST(TestDmaPoolAllocator, CreatePlaceholderChunk);                \
  FRIEND_TEST(TestDmaPoolAllocator, AllocFromChunkExactFit);                \
  FRIEND_TEST(TestDmaPoolAllocator, AllocFromChunkBestFit);                 \
  FRIEND_TEST(TestDmaPoolAllocator, MergeInsertNoNeighbors);                \
  FRIEND_TEST(TestDmaPoolAllocator, MergeInsertLeft);                       \
  FRIEND_TEST(TestDmaPoolAllocator, MergeInsertRight);                      \
  FRIEND_TEST(TestDmaPoolAllocator, MergeInsertBoth);                       \
  FRIEND_TEST(TestDmaPoolAllocator, PickChunkActiveFullest);                \
  FRIEND_TEST(TestDmaPoolAllocator, PickChunkEmptyLatest);                  \
  FRIEND_TEST(TestDmaPoolAllocator, PickChunkCreating);                     \
  FRIEND_TEST(TestDmaPoolAllocator, TryAdmitSuccess);                       \
  FRIEND_TEST(TestDmaPoolAllocator, TryAdmitQuotaExceeded);                 \
  FRIEND_TEST(TestDmaPoolAllocator, TryAdmitCapExceeded);                   \
  FRIEND_TEST(TestDmaPoolAllocator, TryAdmitUndoReservation);               \
  FRIEND_TEST(TestDmaPoolAllocator, FreeBasic);                             \
  FRIEND_TEST(TestDmaPoolAllocator, FreeDoubleDetected);                    \
  FRIEND_TEST(TestDmaPoolAllocator, FreeUnknownChunkDetected);              \
  FRIEND_TEST(TestDmaPoolAllocator, FreeEmptiesChunk);                      \
  FRIEND_TEST(TestDmaPoolAllocator, DrainGrantsMultiple);                   \
  FRIEND_TEST(TestDmaPoolAllocator, DrainStopsAtHead);                      \
  FRIEND_TEST(TestDmaPoolAllocator, RollbackAllReleasesResources);          \
  FRIEND_TEST(TestDmaPoolAllocator, StatsSnapshot);                         \
  FRIEND_TEST(TestDmaPoolAllocator, AllocRegFailureRollback);               \
  FRIEND_TEST(TestDmaPoolAllocator, AllocRegFailureRollbackWithAbsorption); \
  FRIEND_TEST(TestDmaPoolAllocator, RollbackAllSpawnedChunkFailed);         \
  FRIEND_TEST(TestDmaPoolAllocator, RollbackAllSpawnedChunkInUse);          \
  FRIEND_TEST(TestDmaPoolAllocator, PreallocFailureCleanup);                \
  FRIEND_TEST(TestDmaPoolAllocator, UndoReservationClearsLive);             \
  FRIEND_TEST(TestDmaPoolAllocator, RollbackMarksSpawnedFailedAndWakes);    \
  FRIEND_TEST(TestDmaPoolAllocator, RollbackLastReserverErasesFailedChunk); \
  FRIEND_TEST(TestDmaPoolAllocator, DecayUnmapsAfterTimeout);               \
  FRIEND_TEST(TestDmaPoolAllocator, KeepEmptyRetained);                     \
  FRIEND_TEST(TestDmaPoolAllocator, GeometryGrowDrainsBlockedWaiter);       \
  FRIEND_TEST(TestDmaPoolAllocator, GeometryShrinkKeepsWaiterSatisfiable);  \
  FRIEND_TEST(TestDmaPoolAllocator, AllocWithMinExtentAbsorbs);             \
  FRIEND_TEST(TestDmaPoolAllocator, StartAllocPendingOnCreatingChunk);      \
  FRIEND_TEST(TestDmaPoolAllocator, RandomizedInvariants);                  \
  FRIEND_TEST(TestDmaPoolAllocator, FuzzTest);                              \
  FRIEND_TEST(TestDmaPoolAllocator, FuzzWithCoalesce);                      \
  FRIEND_TEST(TestDmaPoolAllocator, ConcurrentFuzzTest);                    \
  FRIEND_TEST(TestDmaPoolAllocator, ConcurrentFuzzWithCoalesce)

namespace hf3fs::storage::client {
// 前置声明存储客户端的缓冲区类型，具体封装留到实现文件。
class IOBuffer;
}

namespace hf3fs::storage::client::blob {

// 允许下方的区间描述符指定负责填充它的池类型。
class DmaPoolAllocator;

// Internal: one allocated extent within a chunk. Used by the pool to track
// allocations and by freeHandle to release memory.
// 记录一次实际切出的连续区间，多个业务切片可以共用这一条归还记录。
struct DmaBlock {
  // 指向区间首字节，归还后池可立即把同一地址分给别的请求。
  uint8_t *addr = nullptr;
  // 实际占用长度包含切分时吸收的零碎尾部，退还额度也按此计。
  uint32_t bytes = 0;
  // 归还时用编号查找所属大块，编号从零开始，零也是合法值。
  uint64_t chunkId = 0;
  // 相对大块起点的字节偏移，用于在空闲索引中定位左右邻居。
  uint32_t byteOff = 0;

  // 导出这段地址、长度和设备远程密钥，描述符本身不能阻止池复用区间。
  net::RDMARemoteBuf toRemoteBuf() const { return buf_.toRemoteBuf(); }
  // 按设备编号取得底层注册区域，设备注册覆盖整块内存。
  net::RDMABufMR getMR(int devId) const { return buf_.getMR(devId); }
  // 复制共享底层注册的区间视图，无需复制数据。
  net::RDMABuf asRDMABuf() const { return buf_; }
  // 将整段包装成存储客户端可用的视图，仍由原分配结果负责归还。
  storage::client::IOBuffer asIOBuffer() const;

 private:
  // 只有池需要直接设置归还记录中的注册内存视图。
  friend class DmaPoolAllocator;
  // 持有整段的共享引用，底层内存的存活期与区间的独占使用期不同。
  net::RDMABuf buf_;
};

// Result of an alloc() call. `bufs[i]` is the RDMA buffer for `sizes[i]`; the
// caller reads/writes bufs[i].ptr() for bufs[i].size() bytes. The entire
// allocation must be freed together by passing this struct to free().
// 同一批分配同时保留业务访问顺序和池内实际切分边界。
struct DmaAllocResult {
  // 每个输入长度对应一个视图，组内最后一项可能多出被吸收的尾部。
  std::vector<net::RDMABuf> bufs;    // bufs[i].size() >= sizes[i]
  // 每个合并组只归还一次，不能按业务视图数拆开释放。
  std::vector<DmaBlock> freeHandle;  // internal; passed back to free() unchanged
};

// 下方的自动归还对象只需持有池的非拥有指针。
class DmaPoolAllocator;

// RAII wrapper around DmaAllocResult: calls pool->free() on destruction.
// Move-only. An empty Allocation (default-constructed or moved-from) is a no-op.
// 由 EC 读结果或编码协程持有，所有使用切片的操作结束后才能释放。
class Allocation {
 public:
  // 空对象尚未接管任何区间。
  Allocation() = default;
  // 接管整批结果，调用方须保证原池比本对象活得久。
  Allocation(DmaAllocResult result, DmaPoolAllocator &pool);
  // 析构时把仍持有的区间一次归还给原池。
  ~Allocation();

  // 移动构造转交唯一的归还责任。
  Allocation(Allocation &&o) noexcept;
  // 移动赋值先归还自身旧批次，再接管来源批次。
  Allocation &operator=(Allocation &&o) noexcept;

  // 以业务视图列表非空判断是否有可用结果。
  explicit operator bool() const { return !result_.bufs.empty(); }
  // 供读路径按序取出数据区和额外分片缓冲区。
  std::vector<net::RDMABuf> &bufs() { return result_.bufs; }
  // 只读访问整批视图，不转交归还责任。
  const std::vector<net::RDMABuf> &bufs() const { return result_.bufs; }
  // 按输入下标取切片，调用方须自行保证下标有效。
  net::RDMABuf &operator[](size_t i) { return result_.bufs[i]; }
  // 单项请求可直接取首项，空对象不能调用。
  net::RDMABuf &buf() { return result_.bufs[0]; }  // single-block convenience
  // 返回业务切片数，合并后实际占用的区间数可能更少。
  size_t size() const { return result_.bufs.size(); }
  // 借用完整结果查看归还记录，不能再自行交给池重复释放。
  const DmaAllocResult &handle() const { return result_; }

  // 提前结束本批次的独占使用，之后析构无需再次归还。
  void reset();

 private:
  // 将对外切片和内部归还凭据保存在同一对象中。
  DmaAllocResult result_;
  // 借用原池执行释放，默认构造和移出后均不绑定池。
  DmaPoolAllocator *pool_ = nullptr;
};

// 区分构造时固定的大块大小、周期生效的容量和每次分配读取的切分参数。
class DmaPoolAllocatorConfig : public ConfigBase<DmaPoolAllocatorConfig> {
  // chunk_bytes is effectively static: it fixes the RDMA registration / decay
  // granularity and the size of every chunk already mapped, so the allocator
  // snapshots it at construction and never re-reads it.
  // cap_bytes / frag_headroom_pct are dynamic but "tick-latched": the allocator
  // snapshots them into effectiveCapBytes_/admitCapBytes_ only inside tick(),
  // never re-reading config on the hot path. Both caps are clamped to ≥
  // chunk_bytes and every request is bounded to chunk_bytes, so a shrink can
  // never strand a queued waiter; tick() just drains on a geometry change to
  // admit waiters a grow may have unblocked.
  // 每次注册和淘汰都以一整块为单位，已构造的池不会随热更新改变块长。
  CONFIG_HOT_UPDATED_ITEM(chunk_bytes, 128_MB, [](auto v) {
    // 此处只限制偏移表示范围，零值由启动检查拒绝。
    return v < std::numeric_limits<uint32_t>::max();
  });  // RDMA registration / decay granularity; must fit in uint32_t
  // 限制新增大块时的总容量，缩容不会强行收回在用区间。
  CONFIG_HOT_UPDATED_ITEM(cap_bytes, 512_MB, [](auto v) {
    // 排除零容量并为后续百分比乘法保留数值空间。
    return v > 0 && v <= 1_TB;
  });  // hard cap on mapped memory; bounded to 1TB to prevent overflow in headroom calculation
  // Admission discount: quota = cap_bytes * (100 - pct) / 100. The slack keeps
  // placement satisfiable when the quota is sold out.
  // 最多预留一半容量应对碎片，扣减后的准入额度仍至少容纳一整块。
  CONFIG_HOT_UPDATED_ITEM(frag_headroom_pct, 5u, [](auto v) { return v <= 50; });

  // 从最后一个区间归还起计算，空闲达到此时长才可淘汰。
  CONFIG_HOT_UPDATED_ITEM(decay_time, 15_s);  // empty-chunk return delay
  // 保留指定数量的空块供突发请求复用，设为零允许全部淘汰。
  CONFIG_HOT_UPDATED_ITEM(resident_empty_chunks, 1u);
  // 后台每轮重新读取周期，返回零时运行器结束循环。
  CONFIG_HOT_UPDATED_ITEM(tick_interval, 1_s);

  // --- allocation tuning ---
  // Coalesce consecutive small entries (≤ 2*coalesce_bytes) into groups of
  // ≥ coalesce_bytes, reducing extent-carving overhead when the caller passes
  // many tiny fragments (e.g. EC parity). 0 disables coalescing.
  // 小项累计到该字节数后成组切分，零表示各项独立分配。
  CONFIG_HOT_UPDATED_ITEM(coalesce_bytes, 256_KB, [](auto v) {
    // 限制阈值以便用两倍阈值区分大项。
    return v <= 1_MB;
  });  // bounded to 1MB to prevent overflow in 2*coalesce_bytes
  // When carving an extent, absorb the remainder if it is smaller than this
  // threshold instead of leaving a useless tiny free block. 0 disables absorption.
  // 切分后小于此字节数的非空尾段并入本次占用，零关闭该行为。
  CONFIG_HOT_UPDATED_ITEM(min_extent_bytes, 16_KB, [](auto v) {
    // 校验只设固定上限，未与当前块长比较。
    return v <= 1_MB;
  });  // bounded to 1MB, must be far below chunk_bytes
};

// DMA memory pool: an extent allocator over RDMA-registered chunks.
//
// - alloc() takes a list of per-block sizes and is all-or-nothing per request,
//   strict FIFO across requests: a single grant-based wait queue transfers the
//   whole reservation (quota + extents + placeholder chunks) to a waiter before
//   waking it. Returned blocks correspond one-to-one, in order, to the
//   requested sizes.
// - One mutex guards all metadata; slow operations (mmap, ibv_reg_mr/dereg_mr)
//   always run outside the lock.
// - Empty chunks decay back to the OS after decay_time via the background tick.
// 按请求整批预留注册内存，在同一把锁下协调空闲区间、额度和排队顺序。
class DmaPoolAllocator {
  // 跨越同步准入和异步完成两个阶段保存请求及其排队节点。
  struct PendingState;  // continuation state of a pending startAlloc (defined in .cc)

 public:
  // 同一时刻的池内账目，包含已预留但还没交付的区间。
  struct Stats {
    // 按池中大块总数折算字节数，含创建中和失败待清理的块。
    uint64_t mappedBytes = 0;
    // 已准入的实际字节数，含吸收的尾段及已授权尚未恢复的请求。
    uint64_t allocBytes = 0;
    // 汇总所有块的空闲字节，失败块的空闲部分也计入但不可分配。
    uint64_t freeBytes = 0;
    // 已注册且仍有区间在用的大块数。
    uint64_t activeChunks = 0;
    // 已注册并可整块复用的大块数。
    uint64_t emptyChunks = 0;
    // 已占用容量预算但尚未发布注册结果的大块数。
    uint64_t creatingChunks = 0;
    // 只统计仍在准入队列中的请求，等待共享块注册的请求不在其中。
    uint64_t waiters = 0;
  };

  // 借用配置并固定块长，在首次分配前设置两项容量上限。
  explicit DmaPoolAllocator(const DmaPoolAllocatorConfig &config);
  // 同步等待后台任务停止，外部须先结束所有借用池的操作。
  ~DmaPoolAllocator();

  // 校验块长，传入有效执行器才启用周期回收和容量刷新。
  CoTryTask<void> start(folly::Executor::KeepAlive<> executor);
  // Stops the background tick. Contract: callers must stop issuing alloc()/free()
  // and free every block BEFORE calling stop(). stop() does not join in-flight
  // alloc() calls; any waiter still queued (a contract violation, DFATAL'ed) is
  // woken with an error. The allocator must not be destroyed while any
  // alloc()/free() call may still be running.
  // 停止接收申请并等待后台退出，调用者须事先归还所有在用区间。
  CoTask<void> stop();

  // Allocate one block per entry in `sizes` — all or nothing. The returned vector
  // has the same length and order as `sizes`; result[i].bytes >= sizes[i] (may be
  // larger due to min_extent_bytes slack absorption on the last block of a
  // coalesced group, see DmaPoolAllocatorConfig).
  //
  // Config-driven tuning (see DmaPoolAllocatorConfig):
  //   coalesce_bytes  — internally batches small entries into fewer extent
  //                     allocations, then slices the result back to per-size
  //                     DmaBlocks (transparent to the caller: block count and
  //                     per-block sizes always match `sizes`).
  //   min_extent_bytes — if a free-extent remainder after carving is < this
  //                     threshold, absorbs it instead of leaving a tiny free
  //                     block. The absorbed slack is assigned to the last block
  //                     of a coalesced group.
  //
  // timeout: nullopt = wait indefinitely; 0 = try-only; otherwise wait upper bound.
  // Errors: kInvalidArg (empty list, zero size, total > chunk_bytes),
  // kMemoryError (never satisfiable / stopping / chunk materialization failed),
  // kTimeout (deadline or cancellation).
  //
  // `sizes` is copied up front (in startAlloc), so it only needs to stay valid
  // until the first suspension point.
  //
  // Implemented as startAlloc() + AllocHandle::wait().
  // 一次申请全部切片，超时仅用于等候准入，成功结果须整批归还。
  CoTryTask<DmaAllocResult> alloc(std::span<const uint32_t> sizes, std::optional<Duration> timeout = std::nullopt);

  // Result of startAlloc(): either the allocation completed synchronously
  // (ready(), fetch it with take()) or it is pending (co_await wait() exactly
  // once). RAII: dropping a handle frees an untaken ready result and rolls back
  // a pending reservation (including unlinking a queued waiter). Move-only.
  // 封装同步结果或待完成状态，丢弃未消费的句柄会撤销其占用。
  class AllocHandle {
   public:
    // 清理尚未取走的结果或尚未交给等待任务的预留。
    ~AllocHandle();
    // 转移状态指针，已入队节点的地址保持不变。
    AllocHandle(AllocHandle &&o) noexcept;
    // 覆盖前先清理目标句柄原来持有的资源。
    AllocHandle &operator=(AllocHandle &&o) noexcept;

    // True when startAlloc completed the allocation without any suspension point.
    // 初次分流时表示无需等待，消费后也可能为空，不能据此重复取值。
    bool ready() const { return pending_ == nullptr; }
    // Valid iff ready(): moves the result out; the handle becomes inert.
    // 只对同步完成的句柄调用一次，取走结果后由调用者归还。
    DmaAllocResult take();
    // Valid iff !ready(): runs the slow path (queue wait, chunk materialization).
    // Consumes the handle state — call at most once and co_await the returned
    // task (dropping it unawaited leaks a queued waiter). Same errors as alloc().
    // 立即转移待完成状态，返回的任务必须被等待才能执行排队和预留清理。
    CoTryTask<DmaAllocResult> wait();

   private:
    // 由池根据是否还需排队或注册来选择构造方式。
    friend class DmaPoolAllocator;
    // 保存可直接取走的结果和未取走时的归还入口。
    AllocHandle(DmaAllocResult result, DmaPoolAllocator &pool);
    // 接管堆上状态，允许句柄移动而不破坏侵入式队列。
    AllocHandle(std::unique_ptr<PendingState> st, DmaPoolAllocator &pool);
    // 根据当前持有的状态撤销申请或归还已完成结果。
    void reset();

    // 借用发起准入的池，移出后置空以免重复清理。
    DmaPoolAllocator *pool_ = nullptr;
    // 仅同步完成且尚未取走时持有有效的归还记录。
    DmaAllocResult result_;
    // 独占慢路径状态，调用等待接口后交给完成协程。
    std::unique_ptr<PendingState> pending_;
  };

  // Admission phase of alloc() — synchronous, one mutex acquisition, never
  // suspends. When the pool is warm (no queued waiters, quota fits and every
  // placement lands on an already-materialized chunk) the allocation completes
  // here and the returned handle is ready(); callers driven by a batch
  // collector can then skip the Blocked/Resumed round-trip entirely. Otherwise
  // the handle is pending and wait() continues where startAlloc left off.
  // 同步复制长度并尝试准入，返回成功句柄仍可能需要异步注册。
  Result<AllocHandle> startAlloc(std::span<const uint32_t> sizes, std::optional<Duration> timeout = std::nullopt);

  // Free an allocation returned by alloc(). The DmaAllocResult must be passed
  // back unchanged — this guarantees that all blocks carved by the same alloc()
  // are freed atomically. Safe to call concurrently with alloc().
  // 按原始归还记录在锁内整批释放，调用前必须结束对各切片的访问。
  void free(const DmaAllocResult &result);

  // Consistent snapshot under the pool lock.
  // 在池锁内汇总各块和队列，避免跨时刻拼接统计值。
  Stats stats() const;

  // Suppress DFATAL aborts during unit tests.
  static void setTestMode(bool v) { sTestMode_ = v; }

  // Sum of all requested block sizes. alloc() caps a request's total at
  // chunk_bytes, so the sum always fits in uint64_t (and in fact in uint32_t).
  // 汇总各组申请字节，供准入检查使用，尚未计入尾段。
  static uint64_t totalBytes(std::span<const uint32_t> sizes) {
    // 用宽于单项长度的计数器累加。
    uint64_t t = 0;
    // 每个合并组只计一次，合并不改变请求总量。
    for (uint32_t s : sizes) t += s;
    return t;
  }

  // 保存内部切分顺序与调用方原始顺序之间的对应关系。
  struct CoalescedSizes {
    // 按实际申请区间的顺序排列，独立大项排在小项组之前。
    std::vector<uint32_t> merged;   // sizes for tryAdmit (fewer than input if coalesced)
    // 以输入下标查组号，组号同时索引合并长度和预留位置。
    std::vector<uint32_t> groupOf;  // groupOf[i] = index into merged for original sizes[i]
  };

  // Merge small entries (≤ 2*coalesce_bytes) into groups of ≥ coalesce_bytes.
  // Two-pass: large entries pass through individually, small entries are pooled
  // and greedily batched. Returns CoalescedSizes with the merged list and the
  // per-original-entry group assignment.
  // When coalesce_bytes is zero, merged == sizes and groupOf == [0,1,2,…].
  // 跨过大项汇集小项，末尾不足一组时尝试并入前组。
  static CoalescedSizes coalesceSizes(std::span<const uint32_t> sizes, uint32_t coalesce_bytes);

 private:
  // One RDMA-registered region of chunk_bytes, carved into extents.
  //
  // Lifecycle: kCreating --materialize ok--> kActive / kEmpty (owner)
  //            kCreating --materialize fail--> kFailed --last extent returned--> erased
  //            kActive <-> kEmpty (first placement / last extent returned)
  //            kEmpty --decay timeout--> destroyed (tick)
  //
  // Invariants (under mu_):
  //  - freeByOffset and freeBySize mirror the same free-extent set; adjacent
  //    free extents are always merged eagerly (mergeInsert).
  //  - Free extents and live extents exactly partition [0, chunk_bytes).
  //  - freeBytes == sum of free extents; largestRun == longest free extent (0 if none).
  //  - buf is valid iff the chunk has materialized (kActive / kEmpty).
  // 管理一次注册覆盖的整块地址空间，注册完成前也能预留其中的区间。
  class Chunk {
   public:
    // 创建中可预留，活动块可交付，空块可淘汰，失败块只等待剩余预留撤销。
    enum class State { kCreating, kActive, kEmpty, kFailed };

    // 将整块初始化为一个空闲区间，暂不申请底层内存。
    Chunk(uint64_t id, uint32_t chunkBytes);

    // 创建由池独占的元数据对象，供锁内登记占位。
    static std::unique_ptr<Chunk> create(uint64_t id, uint32_t chunkBytes) {
      // 单独分配对象使后续转移所有权时预留中的指针保持有效。
      return std::make_unique<Chunk>(id, chunkBytes);
    }

    // Returns {offset, actual_bytes}. With min_extent_bytes > 0, actual_bytes
    // may exceed `bytes` if the free-extent remainder was < min_extent_bytes
    // (absorbed to avoid a useless tiny free block).
    // 切出能容纳请求的最短空闲段，返回块内偏移及实际占用字节数。
    std::pair<uint32_t, uint32_t> alloc(uint32_t bytes, uint32_t min_extent_bytes = 0);
    // Returns false if [byteOff, byteOff+bytes) is not a currently-live extent
    // (double free / overlap), detected from the free-index neighbors without any
    // extra lookup; on false the index is left untouched.
    // 检查与空闲邻居的重叠并合并相邻区间，调用方仍须提供准确的归还边界。
    bool mergeExtent(uint32_t byteOff, uint32_t bytes);

    // 最后一段归还后启动空闲计时，保留注册供再次使用。
    void markEmpty() {
      // 使该块进入后台淘汰的候选集合。
      state.store(State::kEmpty);
      // 记录单调时钟时刻，复用后再次变空会重新计时。
      emptySince = SteadyClock::now();
    }

    // 由创建者在池锁外分配并注册整块内存，失败交给完成协程回滚。
    Result<Void> materialize();

    // 放弃池持有的注册引用，最后一个共享引用消失时才真正注销。
    void destroy() { buf = net::RDMABuf{}; }

   private:
    // 池在同一临界区内协调区间索引和整块状态。
    friend class DmaPoolAllocator;

    // 稳定编号用于归还查表，移除后不会分给新块。
    uint64_t id = 0;  // stable identifier, never reused
    // 构造时确定的整块字节数，决定底层注册长度。
    uint32_t capacity_ = 0;
    // 创建者写入整块视图，发布活动状态后其他请求才可切片。
    net::RDMABuf buf;
    // 所有空闲段的字节总和，等于块长时触发状态转换。
    uint32_t freeBytes = 0;
    // 最长连续空闲段的字节数，零表示无空闲空间。
    uint32_t largestRun = 0;
    // State writes happen under mu_. Lock-free reads in alloc() Phase 3 are
    // sequenced via Baton (post/await) — the store happens before the post,
    // so any reader that observed kActive/kFailed through the Baton sees the
    // final `buf`.
    // 原子状态供锁外等待者判断是否可以读取注册结果。
    std::atomic<State> state{State::kCreating};
    // 仅空闲状态下用于比较淘汰先后，重新启用时清零。
    SteadyClock::time_point emptySince{};  // valid while kEmpty; cleared on transition to kActive
    // 创建者发布成败后通知所有借用该块的请求。
    folly::coro::Baton materializeBaton;   // posted once materialization succeeded or failed

    // Free extent index (out-of-band metadata)
    // 以起始字节偏移查长度，归还时只需检查前后两个邻居。
    std::map<uint32_t, uint32_t> freeByOffset;           // offset -> length (bytes)
    // 先按长度再按偏移排序，支持最小适配查找和最长段查询。
    std::set<std::pair<uint32_t, uint32_t>> freeBySize;  // (length, offset)

    ALL_FRIEND_TESTS();
  };

  // Resources reserved for one request by tryAdmit: when a Reservation is handed
  // over, the quota is already charged and all extents are already carved.
  // 记录一批准入取得的全部区间，以及本请求额外承担的注册责任。
  struct Reservation {
    // One carved extent. Each placement carries its own size, since a single
    // request may mix block sizes (rollback releases each by its own length).
    // 每个合并组对应一条预留，记录回滚所需的准确边界。
    struct Placement {
      // 借用池中大块，未归还的区间阻止该块被淘汰。
      Chunk *chunk = nullptr;
      // 相对整块首地址的起始字节位置。
      uint32_t offset = 0;
      // 记录实际切出长度，回滚时必须连同吸收的尾部一起退还。
      uint32_t bytes = 0;
    };
    // 下标对应合并组号，构造业务视图时按组取出。
    std::vector<Placement> placements;
    // 仅列本次新建的占位块，其他请求创建的块只需等候通知。
    std::vector<Chunk *> spawned;  // placeholder chunks owned by this request
  };

  // Wait-queue node living on the waiting alloc()'s coroutine frame.
  // Unlinked exactly once under mu_: by the granter (granted = true), by the
  // cancellation callback (timeout), or by stop().
  // Non-movable: once linked into the wait queue the address must remain stable.
  // 节点内嵌在堆上的待完成状态中，队列只借用其稳定地址。
  struct Waiter : folly::NonCopyableNonMovable {
    // 授权、取消和停机都可唤醒等待者，恢复后还要检查授权标志。
    folly::coro::Baton baton;
    // 保留合并长度副本，队首重试不依赖调用方的输入内存。
    std::vector<uint32_t> sizes;  // per-block sizes (after coalescing); owned copy
    // 成功出队前由池填好，等待者恢复后接管整批预留。
    Reservation rsv;
    // 初值为未授权，只有整批准入成功才在通知前置位。
    std::atomic<bool> granted{false};       // true after drain() transfers reservation; safe to read after baton
    // 从入队起计算队首等待时长，与启动等待任务的时刻可能不同。
    SteadyClock::time_point enqueueTime{};  // set when linked into waitQ_
    // 锁内检查是否仍挂在队列上，决定哪条路径有权摘链。
    folly::SafeIntrusiveListHook hook;

    // 接管重试所需的各组长度，节点本身不随句柄移动。
    explicit Waiter(std::vector<uint32_t> sizes)
        : sizes(std::move(sizes)) {}
  };

  // Total mapped bytes. Counts kCreating placeholders and kFailed chunks too —
  // conservative on purpose. Requires mu_ held (called only internally by
  // stats/tryAdmit/sampleMetrics).
  // 锁内按表中块数计费，避免并发创建重复使用同一份容量预算。
  uint64_t mappedBytes() const { return chunks_.size() * (uint64_t)chunkBytes_; }

  // Effective cap clamped to at least chunk_bytes, so the pool always has room for one chunk.
  // Tick-latched snapshot of cap_bytes; refreshed only in tick().
  // 读取最近一次刷新后的整块容量上限，供新增占位时检查。
  uint64_t effectiveCapBytes() const { return effectiveCapBytes_.load(std::memory_order_relaxed); }

  // Admission quota: cap minus fragmentation headroom, but never below
  // one chunk so that a single block of up to chunk_bytes stays admissible.
  // Tick-latched snapshot; refreshed only in tick().
  // 读取扣除碎片预留后的额度，比较的是本批申请量与已有实际占用之和。
  uint64_t admitCapBytes() const { return admitCapBytes_.load(std::memory_order_relaxed); }

  // All private methods below require mu_ held (no co_await inside them).
  // The co_await boundary is only in alloc() itself, which explicitly
  // unlocks/re-locks mu_ around every suspension point.

  // alloc() phases
  // 在池锁外等待准入，取消回调会自行加锁摘除节点。
  CoTask<void> waitForGrant(Waiter &w, std::optional<Duration> timeout);  // lock-free, called with mu_ released
  // Continuation of startAlloc for a pending handle: queue wait, chunk
  // materialization (Phase 2/3), result building.
  // 接管慢路径状态，在所有引用块注册成功后才交付切片。
  CoTryTask<DmaAllocResult> finishAlloc(std::unique_ptr<PendingState> st);
  // Roll back a pending allocation whose handle was dropped without wait().
  // 未启动等待任务就丢弃句柄时，撤销排队或已经获得的预留。
  void cancelPending(std::unique_ptr<PendingState> st);
  // Build the caller-visible result from a fully-materialized reservation.
  // Lock-free: the reservation's live extents pin every referenced chunk, and
  // chunk buffers are immutable once active.
  // 借助尚未归还的区间在锁外切片，同时生成按组合并的归还记录。
  static DmaAllocResult buildResult(std::span<const uint32_t> sizes, const CoalescedSizes &cs, const Reservation &rsv);

  // Admission & placement — all require mu_ held
  // 锁内先查额度再逐组切分，全部成功才增加占用账目。
  bool tryAdmit(std::span<const uint32_t> sizes, Reservation &rsv);
  // 从可容纳连续区间的大块中优先选活动块，其次选创建中和空闲块。
  Chunk *pickChunk(uint32_t bytes);
  // 撤销尚未计费的部分切分，本轮新建占位尚未对其他请求可见。
  void undoReservation(Reservation &rsv);
  // 撤销已计费的整批预留，并通知依赖本批未完成注册的其他请求。
  void rollbackAll(Reservation &rsv);

  // Extent release & chunk state — require mu_ held
  // 归还一个区间并返回实际释放字节，检测到重叠时返回零。
  uint32_t releaseExtent(Chunk *c, uint32_t offset, uint32_t bytes);
  // 根据整块状态决定保留空块、删除失败块或交由占位撤销路径处理。
  void onChunkFullyFree(Chunk *c);
  // 遍历归还记录后统一扣账并重试队首。
  void freeBlocks(std::span<const DmaBlock> blocks);  // requires mu_ held

  // Wait queue — require mu_ held
  // 在锁内按先来先服务顺序整批授权，正常受阻时保留队首。
  void drain();

  // Tick-latched geometry — require mu_ held (constructor exempt: pre-concurrency)
  // 刷新两项容量快照，任一变化都提示后台重新检查等待队列。
  bool refreshGeometryLocked();  // snapshot caps from config; returns true if either changed

  // Chunk lifecycle — require mu_ held
  // 先在块表登记可预留的地址范围，实际注册由创建请求在锁外执行。
  Chunk *createPlaceholderChunk();

  // Background decay & metrics sampling
  // 周期刷新容量并至多移除一个空块，离开临界区后释放注册引用。
  void tick();
  // 持锁采样，利用率只比较活动块的占用和容量。
  void sampleMetrics();

  // 配置由外部持有，周期任务和每次分配都可能再次读取。
  const DmaPoolAllocatorConfig &config_;
  // Admission geometry. chunkBytes_ is frozen at construction; the two caps
  // are tick-latched snapshots of config, refreshed only in tick(). Atomic
  // because the alloc() entry check reads them lock-free while tick() writes them.
  // 池内统一块长，构造后保持不变，也是单批申请量上限。
  uint32_t chunkBytes_ = 0;
  // 允许登记的大块总字节上限，缩小时不撤销已有预留。
  std::atomic<uint64_t> effectiveCapBytes_{0};
  // 控制新请求准入的字节额度，与整块容量上限分开计算。
  std::atomic<uint64_t> admitCapBytes_{0};
  // 串行化准入、归还、摘队和淘汰，避免同一区间被重复分配。
  mutable std::mutex mu_;
  // 按入队次序借用等待节点，节点所有权留在各请求的待完成状态中。
  folly::CountedIntrusiveList<Waiter, &Waiter::hook> waitQ_;  // strict-FIFO wait queue
  // 按编号独占大块对象，空块淘汰时将所有权转交锁外局部变量。
  std::map<uint64_t, std::unique_ptr<Chunk>> chunks_;

  // 按实际区间长度记账，已授权但未恢复的等待者同样占用额度。
  uint64_t allocBytes_ = 0;               // admitted bytes (incl. granted-but-not-yet-woken)
  // 从零递增分配块号，保留已删除块和新块的身份区别。
  std::atomic<uint64_t> nextChunkId_{0};  // monotonically increasing chunk id, never reused
  // 停机时置位，后续准入在锁内拒绝新请求。
  std::atomic<bool> stopping_{false};

  // 仅在提供执行器时持有，停止时等待周期任务退出再释放。
  std::unique_ptr<BackgroundRunner> bgRunner_;

  static bool sTestMode_;

  ALL_FRIEND_TESTS();
};

#undef ALL_FRIEND_TESTS

}  // namespace hf3fs::storage::client::blob
