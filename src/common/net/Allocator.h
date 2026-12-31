#pragma once

#include <folly/Likely.h>
#include <memory>
#include <utility>

#include "common/utils/ObjectPool.h"

namespace hf3fs::net {

// A memory allocator with TLS cache support.
// 网络缓冲按请求大小选择定长池或独立数组，两个缓存参数分别控制本地和全局缓存规模。
template <size_t DefaultSize = 1_KB, size_t NumTLSCachedItem = 1024, size_t NumGlobalCachedItem = 64 * 1024>
class Allocator {
 public:
  // 向上层公开单个池块的字节容量。
  static constexpr auto kDefaultSize = DefaultSize;

  // 调用者接管裸指针并需保留分配大小，释放时据此找回分配路径。
  static std::uint8_t *allocate(size_t size) {
    // 包括恰好装满一块的请求都能复用同规格的存储。
    if (LIKELY(size <= DefaultSize)) {
      // 解除池指针的自动回收，让消息跨线程传递后仍持有这块内存。
      return Pool::get().release()->data();
    }
    // 大于池块的消息按实际字节数分配连续数组。
    return new uint8_t[size];
  }

  // MessageWrapper 的释放回调传回原始大小，不能改用裁剪后的消息长度。
  static void deallocate(uint8_t *buf, size_t size) {
    // 按分配时的边界区分池块和独立数组。
    if (LIKELY(size <= DefaultSize)) {
      // 从首字节地址恢复池对象，局部指针析构时把存储交给释放线程的缓存。
      auto autoRelease = typename Pool::Ptr{reinterpret_cast<Memory *>(buf)};
      // 池删除器已接管这块内存，跳过数组释放。
      return;
    }
    // 仅回收大块路径创建的独立数组。
    delete[] buf;
  }

 private:
  // 每个池对象都能容纳完整的默认缓冲区。
  using Memory = std::array<uint8_t, DefaultSize>;
  // 同一模板实例的线程缓存按批次与共享池交换空闲块。
  using Pool = ObjectPool<Memory, NumTLSCachedItem, NumGlobalCachedItem>;
};

// 同步客户端可通过同一缓冲接口直接向系统申请数组。
template <size_t DefaultSize = 1_KB>
class SystemAllocator {
 public:
  // 默认大小供上层选择起始容量，不参与释放分流。
  static constexpr auto kDefaultSize = DefaultSize;
  // 无论消息大小都按所需字节数分配独立数组。
  static std::uint8_t *allocate(size_t size) { return new uint8_t[size]; }
  // 分配来源唯一，释放时无需根据容量还原池类型。
  static void deallocate(uint8_t *buf, size_t) { delete[] buf; }
};

}  // namespace hf3fs::net
