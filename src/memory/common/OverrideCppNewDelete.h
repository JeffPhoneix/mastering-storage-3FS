#pragma once

#include <cstdalign>
#include <cstdlib>

#include "GlobalMemoryAllocator.h"

// 启用替换时由程序入口引入这四个全局定义，这里没有定义带 std::align_val_t 的对齐重载。
#ifdef OVERRIDE_CXX_NEW_DELETE

// Override global new/delete with custom memory allocator.
// 关闭断言后若 allocate 返回空指针，此重载直接返回，不调用 new_handler 或抛出 bad_alloc。
void *operator new(size_t size) { return hf3fs::memory::allocate(size); }

// 对象析构后将存储地址交还全局分配器，由它决定是否回退到块头。
void operator delete(void *mem) noexcept { hf3fs::memory::deallocate(mem); }

// 数组分配传入的是整块所需字节数，分配器无需知道元素个数。
void *operator new[](size_t size) { return hf3fs::memory::allocate(size); }

// 数组存储也走同一释放入口，释放时无需调用者再提供长度。
void operator delete[](void *mem) noexcept { hf3fs::memory::deallocate(mem); }

#endif
