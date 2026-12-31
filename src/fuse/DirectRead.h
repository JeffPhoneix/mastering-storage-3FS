#pragma once

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <folly/lang/Align.h>
#include <folly/logging/xlog.h>
#include <utility>

#include "fbs/meta/Schema.h"

namespace hf3fs::fuse {

// Newer truncate versions win; equal versions keep the longer length. Unlike VersionedLength::mergeHint, a newer
// version may discard a longer old length.
// 合并两个带截断版本的文件末尾，供挂载端更新已应答写入的长度记录。
inline meta::VersionedLength joinVersionedLength(meta::VersionedLength a, meta::VersionedLength b) {
  // 截断可能缩短文件，不同版本的长度不能直接取最大值。
  if (a.truncateVer != b.truncateVer) {
    // 保留较新版本的整条记录，避免旧写入重新撑大截断后的文件。
    return a.truncateVer > b.truncateVer ? a : b;
  }
  // 同一截断版本内按最远写入末尾合并，较早结束的写即使晚完成也不会缩短记录。
  a.length = std::max(a.length, b.length);
  // 返回合并后的副本，由调用方更新对应的长度字段。
  return a;
}

// The length direct reads zero-fill holes up to: the metadata-confirmed length, raised by the end of the writes this
// mount acknowledged at the same truncate version. A failed write does not lower it.
// 直读用 confirmedLength 和 ackedEnd 计算补零上界，属性应答另计的 bufferedAckedEnd 不直接扩大此范围。
inline uint64_t zeroFillBound(meta::VersionedLength confirmed, meta::VersionedLength acked) {
  // 只有截断版本一致时才允许写末尾扩大边界，版本不符时单用确认长度。
  return acked.truncateVer == confirmed.truncateVer ? std::max(confirmed.length, acked.length) : confirmed.length;
}

// Loaded before a direct read reaches storage, in member order.
// 保存一次访问存储前的逐项采样，读完还需复查截断序号和写启动数。
struct DirectReadSample {
  // 记录本地截断序号，奇数表示采样时截断尚未收尾。
  uint64_t truncateSeq = 0;
  // 先采集已结束的本地写总数，作为判断是否有在途写的基准。
  uint64_t writesFinished = 0;
  // 再采集已开始的本地写总数，读后还要检查是否有新写进入。
  uint64_t writesStarted = 0;
  // 保存采样时允许补零到的绝对字节偏移，零表示没有已知可补范围。
  uint64_t bound = 0;
};

// Whether no local write was in flight from the sample until after the storage read.
// 按本挂载点的写票据判断读期间是否有写入交错，截断由调用方另查序号。
inline bool localWritesQuiet(const DirectReadSample &before, uint64_t writesStartedAfter) {
  // 读前两数相等排除未结束的写，启动数未变还可排除读期间开始又结束的写。
  return before.writesStarted == before.writesFinished && writesStartedAfter == before.writesStarted;
}

// The end of the reply to a direct read of [off, off + size) whose storage data ends at dataEnd, holes inside it
// already zeroed: bytes from dataEnd up to the returned end are zero-filled, data beyond it is dropped. The reply
// stops at the bound sampled before the read. Storage data beyond it may be a local write still in flight, landed in
// any order; only when no local write was in flight across the read can it come from another mount alone, and is
// then replied.
// 根据读前边界和存储返回的数据末尾计算回复的排他终点，实际补零或裁短由调用方完成。
inline uint64_t directReadEnd(uint64_t off,
                              uint64_t size,
                              uint64_t dataEnd,
                              const DirectReadSample &before,
                              uint64_t writesStartedAfter) {
  // 先把请求末尾限制在采样边界内，避免按读期间才增长的长度补零。
  auto end = std::min(off + size, before.bound);
  // 无法排除并发写时，界外数据可能只是先到的写片段，此时保留上面的限制。
  if (localWritesQuiet(before, writesStartedAfter)) {
    // 排除本地写干扰后保留实际读出的更远数据，允许看到其他挂载点写出的部分。
    end = std::max(end, dataEnd);
  }
  // 起点已越过可回复范围时返回起点，让调用方相减得到零长度而不发生下溢。
  return std::max(end, off);
}

// Lock-free state of the direct reads of an inode (FOPEN_DIRECT_IO handles, O_DIRECT and USRBIO). Every write of
// the inode updates it, so it has a cache line of its own.
// - bound: zeroFillBound() of the inode, stored under the dynamicAttr exclusive lock; readers only load it.
// - truncateSeq: advanced only by truncate(), under the IO gate held exclusively. It is odd while storage or the
//   bound may change; a direct read that sees it odd or changed reads again holding the gate shared.
// - writesStarted, writesFinished: local writes, counted before their first storage IO and after their acknowledged
//   end is in the bound. Equal counts mean no local write is in flight.
// Writers increment before sending storage or meta RPCs, and readers load after observing their effect in storage.
// The order is assumed to carry over the RPCs: the increments are sequentially consistent, RDMA doorbells and
// completion polling are fenced, and the read coroutine resumes through a synchronizing executor.
// 每个 inode 独立保存直读共享状态，按缓存行对齐以减少频繁写计数对相邻数据的干扰。
struct alignas(folly::hardware_destructive_interference_size) DirectReadState {
  // 动态属性的写方在独占锁内发布补零边界，直读无需拿该锁即可读取。
  std::atomic<uint64_t> bound{0};
  // 本地截断在持有独占 IO 门锁时进出各递增一次，与元数据截断版本分开使用。
  std::atomic<uint64_t> truncateSeq{0};
  // 每次 WriteTicket::start 计一次，缓冲写首次填满时登记整笔写，flushBuf 每次准入成功还会另行登记。
  std::atomic<uint64_t> writesStarted{0};
  // 累计已结清的写操作次数，失败也须结清，不能把它当作成功写入数。
  std::atomic<uint64_t> writesFinished{0};

  // 无锁读若遇到奇数序号或读后序号改变，调用方会持共享门锁重新采样再读，期间仍允许普通写入。
  DirectReadSample sample() const {
    // 用局部副本跨越异步存储等待，后续状态变化不会改写已采的值。
    DirectReadSample s;
    // 先记截断序号，使随后读取边界期间的截断也能在复查时被发现。
    s.truncateSeq = truncateSeq.load(std::memory_order_acquire);
    // 先读完成数，避免把稍后才完成的写误算成采样前已经结束。
    s.writesFinished = writesFinished.load(std::memory_order_acquire);
    // 后读启动数，采样间隙开始的写也会使两数不等。
    s.writesStarted = writesStarted.load(std::memory_order_acquire);
    // 最后读取发布的边界，使已观察到完成的写所发布的长度先于本次取值。
    s.bound = bound.load(std::memory_order_acquire);
    // 返回分次采集的样本，各字段并非一次原子快照。
    return s;
  }

  // The caller holds the dynamicAttr exclusive lock.
  // 调用方在 dynamicAttr 独占锁内根据最新属性更新直读可见的边界。
  void publish(uint64_t value) {
    // 更新者已由锁串行化，宽松读取仅用于跳过相同值的重复发布。
    if (bound.load(std::memory_order_relaxed) != value) {
      // 发布新偏移供读方获取，截断后此值也可以变小。
      bound.store(value, std::memory_order_release);
    }
  }

  // 一次结清若干本地写，既可对应单张票据，也可对应随缓冲区收尾的多笔尾段。
  void finishWrites(uint64_t n) {
    // 没有待结清尾段时省去对共享计数的原子修改。
    if (!n) return;
    // 这里只增加完成数，需要更新边界时由 finishWriteLocked 在调用前发布。
    auto finished = writesFinished.fetch_add(n, std::memory_order_acq_rel) + n;
    // 读取已登记总数，校验本次结清后是否仍与启动记录匹配。
    auto started = writesStarted.load(std::memory_order_acquire);
    // 完成数超过启动数意味着计数失衡，可能使直读无法正确识别在途写。
    XLOGF_IF(DFATAL, finished > started, "{} local writes finished, only {} started", finished, started);
  }
};

// Brackets the changes a truncate makes to storage and the bound. The truncate holds the IO gate exclusively from
// before the guard until after end(); end() runs on destruction if not called.
// 在调用方独占 IO 门锁期间标记截断影响存储和直读边界的整个区间。
class TruncateGuard {
 public:
  // 借用 inode 状态，门锁和 inode 的生命周期均由外层截断流程维持。
  explicit TruncateGuard(DirectReadState &state)
      : state_(&state) {
    // 在发出可能改变数据的请求前将序号推进到奇数，快速直读见到后转入共享锁路径。
    state.truncateSeq.fetch_add(1, std::memory_order_seq_cst);
  }
  // 禁止复制守卫，避免同一次截断被两个析构函数重复结束。
  TruncateGuard(const TruncateGuard &) = delete;
  // 禁止赋值覆盖尚未配对结束的截断状态。
  TruncateGuard &operator=(const TruncateGuard &) = delete;
  // 提前返回时也要恢复偶数序号，避免后续读一直走慢路径。
  ~TruncateGuard() { end(); }

  // Call after the new length is published to the bound.
  // 截断成功发布长度或失败清理完成后，调用方可在释放独占门锁前主动结束标记。
  void end() {
    // 显式结束后析构再进入时指针已清空，不再修改序号。
    if (state_) {
      // 先取走结束责任再以释放语义推进到偶数，跨越此次截断的读会发现序号变化。
      std::exchange(state_, nullptr)->truncateSeq.fetch_add(1, std::memory_order_release);
    }
  }

 private:
  // 非空时指向仍需结束截断标记的 inode 状态，守卫不拥有该对象。
  DirectReadState *state_;
};

// A local write counted as started. It counts as finished on finish() or destruction, so every exit of a write path
// keeps the counts balanced.
// 用可移动票据跟踪一次本地写，正常完成和错误退出都要配平启动计数。
class WriteTicket {
 public:
  // 空票据未登记写入，可供尚未触发首次刷写的缓冲路径占位。
  WriteTicket() = default;
  // 移动构造把唯一的结清责任交给新对象，源对象析构时不再计数。
  WriteTicket(WriteTicket &&o) noexcept
      : state_(std::exchange(o.state_, nullptr)),
        // 随票据保留写入开始时的截断版本，不能改用完成时的版本。
        truncateVer_(o.truncateVer_) {}
  // 替换票据时先处理自身已有的登记，再接管源对象。
  WriteTicket &operator=(WriteTicket &&o) noexcept {
    // 自移动时保持原登记，避免把仍在使用的写提前结清。
    if (this != &o) {
      // 在覆盖旧指针之前结清本对象原来负责的写。
      finish();
      // 取走源指针并置空源对象，防止双方析构时重复完成。
      state_ = std::exchange(o.state_, nullptr);
      // 同步转移与这笔写对应的版本号。
      truncateVer_ = o.truncateVer_;
    }
    // 返回已经接管新登记的对象。
    return *this;
  }
  // 未显式完成或移交的票据在离开作用域时自动结清，包括错误返回。
  ~WriteTicket() { finish(); }

  // Counted before the write's first storage IO.
  // 在首次存储操作前登记写入，使并发直读能够识别可能只写入了部分数据的阶段。
  static WriteTicket start(DirectReadState &state, uint64_t truncateVer) {
    // 先递增启动数，读后复查即使遇到已经结束的新写也能发现计数变化。
    state.writesStarted.fetch_add(1, std::memory_order_seq_cst);
    // 将状态地址与本次传入的截断版本一起交给负责收尾的票据。
    return WriteTicket(&state, truncateVer);
  }

  // 非空代表仍负责结清一次写，缓冲写据此判断是否已在首次满缓冲时登记。
  explicit operator bool() const { return state_ != nullptr; }
  // The truncate version the write started at.
  // 供写完成路径给已应答末尾标注版本，以便与截断后的长度区分。
  uint64_t truncateVer() const { return truncateVer_; }

  // Call only after the write's acknowledged end has been published to the bound.
  // 刷写失败且丢弃缓冲时，finishWriteLocked 也会先合并已应答末尾并发布边界，再结清票据。
  void finish() {
    // 空票据、已移动或已移交的票据都没有剩余责任。
    if (state_) {
      // 取走指针后只增加一次完成数，后续析构不会再次增加。
      std::exchange(state_, nullptr)->finishWrites(1);
    }
  }

  // Hand the finish over to the caller, who counts it with DirectReadState::finishWrites().
  // handleWrite 先递增 pendingFinish 再解除票据，刷写失败若保留缓冲，这笔登记也留到下次刷写。
  void detach() { state_ = nullptr; }

 private:
  // 仅由 start 在启动数增加后构造带责任的票据。
  WriteTicket(DirectReadState *state, uint64_t truncateVer)
      : state_(state),
        truncateVer_(truncateVer) {}

  // 借用 inode 内的状态，空值表示析构时无需改变任何计数。
  DirectReadState *state_ = nullptr;
  // 保存登记时传入的截断版本，默认零值本身不能判断票据是否有效。
  uint64_t truncateVer_ = 0;
};

}  // namespace hf3fs::fuse
