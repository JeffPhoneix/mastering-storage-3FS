#pragma once
#include <cstddef>

// 动态库须按这个确切名称导出工厂，加载器通过 dlsym 查找它。
#define GET_MEMORY_ALLOCATOR_FUNC_NAME "getMemoryAllocator"

namespace hf3fs::memory {

// 多个线程共用工厂返回的实例，分配和释放调用没有全局锁，同一块也可能由其他线程归还。
class MemoryAllocatorInterface {
 public:
  // 接口支持多态析构，全局分配器的 shutdown 路径没有删除插件对象。
  virtual ~MemoryAllocatorInterface() = default;
  // 按字节申请普通块，启用大小记录时 size 已含全局分配器预留的头部。
  virtual void *allocate(size_t size) = 0;
  // 归还普通或对齐分配所得的原始地址，调用方已去掉用户指针的偏移。
  virtual void deallocate(void *mem) = 0;
  // 按 alignment 指定的字节边界分配，size 已计入调用方为保持对齐预留的空间。
  virtual void *memalign(size_t alignment, size_t size) = 0;
  // 将供日志打印的状态字符串写入调用者提供的 size 字节缓冲区。
  virtual void logstatus(char *buf, size_t size) = 0;
  // 按 active 请求切换采样并返回执行结果，关闭时调用方可传空前缀指针。
  virtual bool profiling(bool active, const char *prefix) = 0;
};

// 工厂返回空指针时加载器关闭库句柄，后续分配沿用系统后端，不再调用工厂。
using GetMemoryAllocatorFunc = MemoryAllocatorInterface *(*)();

}  // namespace hf3fs::memory
