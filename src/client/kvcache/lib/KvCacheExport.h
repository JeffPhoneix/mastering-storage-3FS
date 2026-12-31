#pragma once

// Marks the public API of libhf3fs_kvcache.so. The library is built with hidden visibility, so
// only marked declarations are exported; marking a class also exports its vtable and typeinfo.
// 共享库默认隐藏符号，链接时还会用 hf3fs_kvcache.map 限制可导出的命名空间。
#if defined(__GNUC__)
// 在支持 GNU 属性的编译器上公开标记的函数和类，包含类的虚表与类型信息。
#define HF3FS_KVCACHE_API __attribute__((visibility("default")))
#else
// 其余编译器保留同一套声明语法，宏本身不改变符号可见性。
#define HF3FS_KVCACHE_API
#endif
