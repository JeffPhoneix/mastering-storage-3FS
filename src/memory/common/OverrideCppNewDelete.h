#pragma once

#include <cstdalign>
#include <cstdlib>

#include "GlobalMemoryAllocator.h"

// 只有启用全局替换的程序才在引入此头的入口文件中定义以下四个重载。
#ifdef OVERRIDE_CXX_NEW_DELETE

// Override global new/delete with custom memory allocator.
// 单对象分配直接透传字节数和返回指针，此处没有额外的失败转换。
void *operator new(size_t size) { return hf3fs::memory::allocate(size); }

// 对象析构后将存储地址交还全局分配器，由它决定是否回退到块头。
void operator delete(void *mem) noexcept { hf3fs::memory::deallocate(mem); }

// 数组分配传入的是整块所需字节数，分配器无需知道元素个数。
void *operator new[](size_t size) { return hf3fs::memory::allocate(size); }

// 数组存储也走同一释放入口，释放时无需调用者再提供长度。
void operator delete[](void *mem) noexcept { hf3fs::memory::deallocate(mem); }

#endif
