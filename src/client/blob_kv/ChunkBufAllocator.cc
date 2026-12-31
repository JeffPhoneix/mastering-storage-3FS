#include "client/blob_kv/ChunkBufAllocator.h"

#include <folly/logging/xlog.h>

namespace hf3fs::blob_kv {

// Client 用表的块大小和客户端总预算建立共享池。
ChunkBufAllocator::ChunkBufAllocator(uint64_t bufSize, uint64_t totalBudget)
    // 记录单块字节数，供调用方查询容量。
    : bufSize_(bufSize) {
  // 零块长无法换算池容量，现有实现以致命日志终止。
  if (bufSize == 0) [[unlikely]] {
    XLOGF(FATAL, "ChunkBufAllocator: bufSize must not be 0 (totalBudget={})", totalBudget);
  }
  // 按整块向下取整，预算不足一块时先建零容量池，随后 Client::start 会在配置校验时拒绝启动。
  size_t count = totalBudget / bufSize;
  // 先建立令牌和空闲链表，池在借出时才按需创建实际缓冲区。
  pool_ = net::RDMABufPool::create(bufSize, count);
}

// 不排队等令牌，取得令牌后若锁内未找到空闲块，仍需在锁外同步分配并注册内存。
std::optional<net::RDMABuf> ChunkBufAllocator::tryAlloc() { return pool_->tryAllocate(); }

// 分轮读写等首块、压实单独借块时，都只用各自操作期限内的剩余时间等令牌。
CoTask<std::optional<net::RDMABuf>> ChunkBufAllocator::alloc(SteadyClock::time_point deadline) {
  // 默认不传超时，池耗尽时可挂起等待其他使用者归还。
  std::optional<folly::Duration> timeout;
  // 最大时间点是无限等待标记，跳过时间差换算。
  if (deadline != SteadyClock::time_point::max()) {
    // 每轮重新取单调时间，前面轮次已花掉的时间不能重复使用。
    auto now = SteadyClock::now();
    // 到期即停止，即便此刻有可用令牌也不再尝试。
    if (now >= deadline) {
      // 分轮调度保留已处理前缀，压实读写则直接将空结果转成超时错误。
      co_return std::nullopt;
    }
    // 仅将剩余预算交给池的信号量等待。
    timeout = std::chrono::duration_cast<folly::Duration>(deadline - now);
  }
  // 池先尝试取令牌，限时等待用 timeoutNoDiscard 保留与超时同时到达的令牌。
  auto buf = co_await pool_->allocate(timeout);
  // 底层限时等待失败或新建缓冲区失败都可能得到无效句柄。
  if (!buf) {
    // 新建失败时池已退还令牌，调用方从空结果无法区分创建失败和等待超时。
    co_return std::nullopt;
  }
  // 最后一个共享视图释放时，仍存活的池先收回整块再归还令牌。
  co_return buf;
}

// 读取信号量的可用令牌数，其他协程可在返回后立即借走。
size_t ChunkBufAllocator::freeCount() const { return pool_->freeCnt(); }

// 底层在池锁内读取配置容量，实际创建数量可低于此值。
size_t ChunkBufAllocator::totalCount() const { return pool_->bufCnt(); }

}  // namespace hf3fs::blob_kv
