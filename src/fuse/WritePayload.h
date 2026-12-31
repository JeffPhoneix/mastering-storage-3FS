#pragma once

#include <cstddef>
#include <cstring>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/fibers/Semaphore.h>
#include <memory>
#include <optional>
#include <utility>

#include "common/monitor/Recorder.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/Result.h"

namespace hf3fs::fuse {

// A FUSE WRITE payload, copied out of libfuse's receive buffer, which libfuse reuses once the write callback returns.
// A payload of at least io_bufs.write_pool_threshold goes into a registered buffer of the write pool: the buffer
// stays faulted in across writes, and the direct and virtual write paths hand it to storage without another copy.
// Smaller payloads are heap copies, as are large ones that find no free buffer and do not wait for one.
// 持有从 libfuse 接收区复制出的写数据，回调返回后排队的写协程仍可独立使用它。
class WritePayload {
 public:
  // With waitWhenFull, a large payload waits on the calling thread while every pool buffer is in use; buffers come back
  // when queued writes finish, which never depends on this thread. It becomes a heap copy instead without
  // waitWhenFull, or when no waitLimit token is free: waitLimit caps how many threads wait at once. Fails if the
  // payload is larger than a pool buffer (max_buf_size, the negotiated max_write, which the kernel never exceeds), or,
  // with waitWhenFull, if a new buffer cannot be allocated and registered; without it, that too becomes a heap copy.
  // 在回调线程内完成复制，按字节阈值、池可用性和等待策略选择注册缓冲区或堆内存。
  static Result<WritePayload> copy(net::RDMABufPool &pool,
                                   size_t threshold,
                                   const char *data,
                                   size_t size,
                                   bool waitWhenFull = true,
                                   folly::fibers::Semaphore *waitLimit = nullptr) {
    // 统计进入阻塞分配路径的次数，实际等待时长可能为零。
    static monitor::CountRecorder waits("fuse.write_payload.waits");
    // 统计达到池化阈值却最终改用堆副本的次数，不含正常的小写入。
    static monitor::CountRecorder heapFallbacks("fuse.write_payload.heap_fallbacks");
    // 单独记录因等待名额耗尽而回退的次数，便于区分限额和分配问题。
    static monitor::CountRecorder waitLimitFallbacks("fuse.write_payload.wait_limit_fallbacks");
    // 先把本次写入字节数与单个池缓冲区容量比较，走堆复制也受同一上限约束。
    if (size > pool.bufSize()) {
      // 超限直接返回参数错误，FUSE 回调据此回复 EINVAL，写任务不会入队。
      return MAKE_ERROR_F(StatusCode::kInvalidArg, "write of {} bytes exceeds max_write {}", size, pool.bufSize());
    }
    // 只有严格小于阈值的写直接走堆，等于阈值时仍尝试注册池。
    if (size < threshold) {
      // 小写入先保存在堆上，需要直接提交存储时再由 registeredPayload 复制到注册区。
      return heapCopy(data, size);
    }
    // nullopt: every buffer is in use, or a new one could not be allocated and registered.
    // tryAllocate 不等池名额，但拿到名额后若没有空闲块，仍会在回调线程同步分配并注册。
    auto buffer = pool.tryAllocate();
    // 池满和新块注册失败都会得到空值，允许等待时两者都可再尝试一次 allocate。
    if (!buffer && waitWhenFull) {
      // hf3fs_write 传入的信号量只允许最多 maxThreads / 2 个回调线程同时进入等待分配路径。
      if (waitLimit && !waitLimit->try_wait()) {
        // 记录拒绝等待的原因，后续仍由公共回退分支完成堆复制。
        waitLimitFallbacks.addSample(1);
      // 未配置限额或已取得名额时可进入等待分配路径。
      } else {
        // 在调用阻塞分配前计数，分配失败也会留下这次尝试。
        waits.addSample(1);
        // 同步等待池槽或新分配结果，已排队的写任务可在其他线程释放缓冲区。
        auto waited = folly::coro::blockingWait(pool.allocate());
        // 分配一返回就归还等待名额，名额限制的是等待线程数而非持有缓冲区的写数。
        if (waitLimit) waitLimit->signal();
        // allocate() returns an invalid buffer only when it cannot allocate and register a new one.
        // 此次分配未设超时，返回无效句柄表示未能分配并注册新缓冲区。
        if (!waited) {
          // 等待路径分配失败直接交给回调回复 ENOMEM，不再尝试堆副本。
          return makeError(StatusCode::kNotEnoughMemory, "cannot allocate a registered write payload buffer");
        }
        // 接管等待得到的注册缓冲区，与首次尝试成功的路径共用复制步骤。
        buffer = std::move(waited);
      }
    }
    // 禁止等待或等待名额不足时，首次未取得缓冲区的请求在此回退。
    if (!buffer) {
      // 只计一次大写入的堆回退，等待名额不足时还会命中前面的专项计数。
      heapFallbacks.addSample(1);
      // 在回调返回前复制数据，避免异步任务继续借用即将复用的接收区。
      return heapCopy(data, size);
    }
    // 从注册区首地址开始放置有效载荷，直接写路径可沿用这块内存。
    std::memcpy(buffer->ptr(), data, size);
    // 构造即将移交给写协程的载荷对象。
    WritePayload payload;
    // 仅记录本次有效字节数，池缓冲区剩余容量不参与写入。
    payload.size_ = size;
    // 移入注册句柄，使局部分配结果离开作用域时数据仍由载荷持有。
    payload.registered_ = std::move(*buffer);
    // 调用方将成功结果移入 handleWrite 的协程参数再排队。
    return payload;
  }

  // 允许载荷随写请求移动，避免入队时再复制整段数据。
  WritePayload(WritePayload &&) noexcept = default;
  // 移动赋值用新载荷替换旧资源，旧句柄按自身的引用规则释放。
  WritePayload &operator=(WritePayload &&) noexcept = default;
  // 禁止复制构造，堆副本始终由一个载荷对象拥有。
  WritePayload(const WritePayload &) = delete;
  // 禁止复制赋值，调用方须显式移交载荷。
  WritePayload &operator=(const WritePayload &) = delete;

  // 返回当前存储方式下的只读起点，零长度堆副本可能返回空指针。
  const char *data() const { return registered_ ? (const char *)registered_->ptr() : heap_.get(); }
  // 返回用户提交的有效字节数，供写协程确定复制和应答长度。
  size_t size() const { return size_; }
  // The registered buffer holding the payload at its start, or nullptr for a heap copy.
  // 直写和虚拟文件写由 registeredPayload 复用此句柄，缓冲写直接从 data() 复制到节点写缓冲。
  const net::RDMABuf *registered() const { return registered_ ? &*registered_ : nullptr; }

 private:
  // 限制空载荷的构造入口，由两条复制路径负责配对设置长度和存储。
  WritePayload() = default;

  // 为小写入和未取得池缓冲区的大写入创建独立堆副本。
  static WritePayload heapCopy(const char *data, size_t size) {
    // 从未持有注册句柄的空载荷开始，后续访问将选择堆地址。
    WritePayload payload;
    // 保存原始请求大小，空写也能正确返回零长度。
    payload.size_ = size;
    // 空写无需分配，也避免对空地址调用内存复制。
    if (size) {
      // 只分配本次写入所需的字节数，由载荷中的独占指针负责释放。
      payload.heap_.reset(new char[size]);
      // 趁 libfuse 接收区仍有效，将数据完整复制到协程可持有的数组。
      std::memcpy(payload.heap_.get(), data, size);
    }
    // 移交堆数组所有权，后续是否再复制取决于实际写入路径。
    return payload;
  }

  // 注册路径持有的缓冲区句柄，最后一个共享引用释放时才可交还仍存活的池。
  std::optional<net::RDMABuf> registered_;  // returns to its pool when destroyed
  // 堆路径独占的字节数组，注册路径下保持为空。
  std::unique_ptr<char[]> heap_;
  // 两种存储共用的有效长度，单位为字节，默认空载荷长度为零。
  size_t size_ = 0;
};

}  // namespace hf3fs::fuse
