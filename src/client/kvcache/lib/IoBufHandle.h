#pragma once

#include "client/kvcache/lib/KvCacheLib.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/StatusCode.h"

namespace hf3fs::kvcache::lib {

// 公开接口只暴露句柄，内部把注册内存的视图和批次调度所需的节点号放在一起。
struct IoBufHandle {
  // 切片和内部请求各持一份视图，最后一份释放时才尝试注销，底层字节区仍由用户管理。
  net::RDMABuf rdmaBuf;
  // 记录用户指定的 NUMA 节点，启用按节点调度时同批带缓冲区的请求须指向同一活跃节点。
  int numa_node;

  // 接收整块注册区或它的切片，构造句柄本身不重新注册内存。
  explicit IoBufHandle(net::RDMABuf buf, int numa)
      // 移入视图以保留它的起点、长度和对注册记录的引用。
      : rdmaBuf(std::move(buf)),
        // 原样保存节点号，是否可调度由读写批次提交前检查。
        numa_node(numa) {}

  // 只读访问从本视图首字节开始，切片已包含相对父区的偏移。
  const uint8_t *ptr() const { return rdmaBuf.ptr(); }
  // 重叠切片指向同一段用户内存，共享注册记录不会串行化对这些字节的读写。
  uint8_t *ptr() { return rdmaBuf.ptr(); }
  // 返回当前视图的字节容量，实际对象长度另由写请求或读响应提供。
  uint64_t size() const { return rdmaBuf.size(); }
};

/// Register user buffer as RDMA buffer (call at startup).
/// Internally calls RDMABuf::createFromUserBuffer(), which registers MR with all IB devices.
/// @param numa_node  NUMA node the buffer is allocated on (-1 if unspecified).
// 为调用方提供的连续内存创建共享句柄，用户须让这段内存活到所有视图释放。
inline Result<std::shared_ptr<IoBufHandle>> registerIoBuf(uint8_t *buf, uint64_t size, int numa_node) {
  // 以 buf 为起点按 size 字节向各 IB 设备注册，节点号不参与设备选择。
  auto rdmaBuf = net::RDMABuf::createFromUserBuffer(buf, size);
  // 某个设备注册失败时底层返回空视图，临时注册对象析构会注销先前成功的部分。
  if (!rdmaBuf) {
    // 将失败归为参数错误，外层 register_io_buf 记录原因后向用户返回空指针。
    return Status{.code_ = static_cast<int32_t>(StatusCode::kInvalidArg), .message = "failed to register RDMA buffer"};
  }
  // 非空视图表示取得了底层对象，设备列表为空时注册循环也会成功返回。
  return std::make_shared<IoBufHandle>(std::move(rdmaBuf), numa_node);
}

/// Slice a sub-region from a registered IO buffer (zero-cost, shared_ptr + pointer arithmetic).
/// Inherits the parent handle's numa_node.
// 按父视图内的字节偏移截取子区，调用方须确保 offset 与 length 相加不溢出且不超过父视图容量。
inline std::shared_ptr<IoBufHandle> sliceIoBuf(const IoBufHandle &buf, uint64_t offset, uint64_t length) {
  // subrange 检出越界时空视图仍包装成非空句柄，启用 NUMA 调度后也要校验继承的节点号。
  return std::make_shared<IoBufHandle>(buf.rdmaBuf.subrange(offset, length), buf.numa_node);
}

}  // namespace hf3fs::kvcache::lib
