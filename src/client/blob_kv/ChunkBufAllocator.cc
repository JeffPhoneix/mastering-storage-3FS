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
  // 向下取整舍弃不足一块的余量，预算小于块长时容量为零。
  size_t count = totalBudget / bufSize;
  // 先建立令牌和空闲链表，池在借出时才按需创建实际缓冲区。
  pool_ = net::RDMABufPool::create(bufSize, count);
}

// 池不等待令牌，取到令牌后在互斥锁下摘取空闲块，创建失败则退还令牌并返回空值。
std::optional<net::RDMABuf> ChunkBufAllocator::tryAlloc() { return pool_->tryAllocate(); }

// 将请求共享的绝对截止点转换为本轮等待首块的剩余时间。
CoTask<std::optional<net::RDMABuf>> ChunkBufAllocator::alloc(SteadyClock::time_point deadline) {
  // 默认不传超时，池耗尽时可挂起等待其他使用者归还。
  std::optional<folly::Duration> timeout;
  // 最大时间点是无限等待标记，跳过时间差换算。
  if (deadline != SteadyClock::time_point::max()) {
    // 每轮重新取单调时间，前面轮次已花掉的时间不能重复使用。
    auto now = SteadyClock::now();
    // 到期即停止，即便此刻有可用令牌也不再尝试。
    if (now >= deadline) {
      // 让分轮调度器停在已处理的前缀，剩余计划由上层判定超时。
      co_return std::nullopt;
    }
    // 仅将剩余预算交给池的信号量等待。
    timeout = std::chrono::duration_cast<folly::Duration>(deadline - now);
  }
  // 池先尝试取令牌，限时等待用 timeoutNoDiscard 保留与超时同时到达的令牌。
  auto buf = co_await pool_->allocate(timeout);
  // 底层限时等待失败或新建缓冲区失败都可能得到无效句柄。
  if (!buf) {
    // 对外统一表示未取得缓冲区，不把空句柄包装成成功结果。
    co_return std::nullopt;
  }
  // 交给本轮使用，最后一个引用释放时由仍存活的池回收并唤醒等待方。
  co_return buf;
}

// 读取信号量的可用令牌数，其他协程可在返回后立即借走。
size_t ChunkBufAllocator::freeCount() const { return pool_->freeCnt(); }

// 底层在池锁内读取配置容量，实际创建数量可低于此值。
size_t ChunkBufAllocator::totalCount() const { return pool_->bufCnt(); }

}  // namespace hf3fs::blob_kv
