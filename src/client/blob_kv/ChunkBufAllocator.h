#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>

#include "common/net/ib/RDMABuf.h"
#include "common/utils/Coroutine.h"
#include "common/utils/UtcTime.h"

namespace hf3fs::blob_kv {

/// Wraps an RDMABufPool with tryAlloc / deadline-bounded alloc.
/// Shared by read and write paths (single pool; callers only block while
/// holding zero buffers, so there is no deadlock).
/// Memory is lazy-allocated: the pool is created at construction but actual memalign + ibv_reg_mr
/// happens on the first tryAlloc(); subsequent calls recycle from the free list.
// 读写和维护共用定长 RDMA 缓冲池，按可借出的块数限制在途内存。
class ChunkBufAllocator {
 public:
  // bufSize 和 totalBudget 均按字节传入，预算只能折算成整数个缓冲区。
  ChunkBufAllocator(uint64_t bufSize, uint64_t totalBudget);

  /// Non-blocking allocation attempt. Returns nullopt if pool is temporarily exhausted.
  // runBufferedRounds 拿到首块后只尝试追加，名额用尽或新建失败就用已借到的块执行本轮。
  std::optional<net::RDMABuf> tryAlloc();

  /// Blocking allocation (semaphore wait, woken on buffer release), bounded by
  /// `deadline`. Returns nullopt if no buffer is obtained.
  // 单调时钟截止点限制等待令牌的时间，最大时间点表示不限时，取得令牌后的内存注册不受此限。
  CoTask<std::optional<net::RDMABuf>> alloc(SteadyClock::time_point deadline);

  /// Single buffer size (= chunk_size, typically 16MiB).
  // 写入按计划块长使用这段容量，读取可把多个区间装入同一个缓冲区。
  uint64_t bufSize() const { return bufSize_; }

  /// Number of currently free buffers in the pool.
  // 返回当前可获取的令牌数，读取此值不会为后续分配预留名额。
  size_t freeCount() const;

  /// Total number of buffers in the pool.
  // 返回池容量上限，包含尚未实际创建的缓冲区名额。
  size_t totalCount() const;

 private:
  // 保存建池时的块大小，同一池中的缓冲区规格一致。
  uint64_t bufSize_;
  // 分配器持有池，借出的缓冲区通过弱引用在最后一次释放时尝试归还。
  std::shared_ptr<net::RDMABufPool> pool_;
};

}  // namespace hf3fs::blob_kv
