#include "common/net/MessageHeader.h"

#include "common/net/Allocator.h"

namespace hf3fs::net {
namespace {

// 常规接收块走线程及全局缓存，超过默认块大小时单独分配。
using InnerAllocator = net::Allocator<kMessageReadBufferSize, 64, 64 * 64>;  // at most 128MB in global cache.
// 最后一份共享引用释放时，按接管时记录的容量归还底层内存。
void freeFunction(void *buf, void *userData) {
  // 从回调参数还原申请大小，供分配器选择回池或释放数组。
  InnerAllocator::deallocate(reinterpret_cast<uint8_t *>(buf), reinterpret_cast<size_t>(userData));
}

}  // namespace

// 创建可直接向尾部接收数据的空缓冲。
IOBufPtr MessageWrapper::allocate(size_t size) {
  // 把原始容量随释放回调保存，后续裁剪有效区不影响回收方式。
  return IOBuf::takeOwnership(InnerAllocator::allocate(size), size, 0, 0, freeFunction, reinterpret_cast<void *>(size));
}

// 为下一轮续读分离残帧，使旧缓冲能独立交给消息处理器。
IOBufPtr MessageWrapper::createFromRemain(size_t minSize) {
  // 只有完整头部才能给出整帧需求，默认容量不够时一次扩到目标长度。
  if (headerComplete() && minSize < messageLength()) {
    // 容量须同时容纳已收到的头部与尚未到齐的正文。
    minSize = messageLength();
  }

  // 即使恰好读完一批也要给下一次接收准备空缓冲。
  auto newBuf = MessageWrapper::allocate(minSize);
  // 当前游标之前的完整帧不参与复制。
  size_t remainSize = length();
  // 正好落在帧边界时跳过复制和裁剪。
  if (remainSize) {
    // 从有效区起点复制尾部碎片，给后续接收留出连续空间。
    ::memcpy(newBuf->writableBuffer(), buf_->data(), remainSize);
    // 将复制的字节计入有效长度，下次接收从它们之后开始。
    newBuf->append(remainSize);
    // 从旧区去掉残帧，回退游标后只会暴露完整消息。
    buf_->trimEnd(remainSize);
  }
  // 新区由连接读任务持有，旧区的生命周期交给原包装对象。
  return newBuf;
}

}  // namespace hf3fs::net
