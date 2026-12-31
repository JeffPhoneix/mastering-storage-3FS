#pragma once
#include <cerrno>
#include <cstddef>
#include <cstdio>
#include <cstdlib>

#include "MemoryAllocatorInterface.h"

namespace hf3fs::memory {

// OVERRIDE 和 OVERRIDE_WITH_SIZE 共用进程级后端，只有后者保存块长并统计释放量。
#ifdef OVERRIDE_CXX_NEW_DELETE

// 申请 size 字节可用空间，返回的地址可能已经越过内部块头。
void *allocate(size_t size);

// 只接受 allocate 或 memalign 返回的原指针或空指针，不能用偏移后的切片地址释放整块。
void deallocate(void *mem);

// 按 alignment 字节对齐申请 size 字节，使用系统 aligned_alloc 时须计入前缀后再核对长度要求。
void *memalign(size_t alignment, size_t size);

// 把已加载插件的状态或未加载提示写入容量为 size 的缓冲区。
void logstatus(char *buf, size_t size);

// 向已加载插件转发采样开关与文件前缀，没有插件时返回失败。
bool profiling(bool active, const char *prefix);

// 主循环结束后请求插件停采并禁止后续计数上报，已有块仍可释放。
void shutdown();

#else

// 默认模式直接交给系统分配，不附加块头也不累计分桶指标。
inline void *allocate(size_t size) { return std::malloc(size); }

// 普通块和 posix_memalign 返回的块都可直接由系统释放。
inline void deallocate(void *mem) { return std::free(mem); }

// A copy of folly::aligned_malloc() from third_party/folly/folly/Memory.h
// 将 POSIX 对齐分配的返回码转换为调用方使用的指针和 errno。
inline void *memalign(size_t alignment, size_t size) {
  // use posix_memalign, but mimic the behaviour of memalign
  // 输出地址由系统函数填写，失败时不向调用方暴露它。
  void *ptr = nullptr;
  // 对齐边界和申请字节数原样传入，由 POSIX 接口校验对齐要求。
  int rc = posix_memalign(&ptr, alignment, size);
  // 成功时清除旧错误，失败时把返回码存入 errno 并交回空指针。
  return rc == 0 ? (errno = 0, ptr) : (errno = rc, nullptr);
}

// 用固定提示区分编译时未启用替换与运行时插件未加载。
inline void logstatus(char *buf, size_t size) { std::snprintf(buf, size, "C++ new/delete not overridden"); }

// 默认实现没有插件可切换采样，任何开关值都返回失败。
inline bool profiling(bool /*active*/, const char * /*prefix*/) { return false; }

// 默认模式没有本模块的插件和线程计数上报需要停用。
inline void shutdown() {}

#endif

}  // namespace hf3fs::memory
