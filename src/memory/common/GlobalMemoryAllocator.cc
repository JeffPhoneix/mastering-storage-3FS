#include "GlobalMemoryAllocator.h"

#include <cstdio>
#include <cstdlib>
#include <dlfcn.h>
#include <folly/logging/xlog.h>
#include <mutex>

#include "AllocatedMemoryCounter.h"
#include "common/monitor/Monitor.h"

namespace hf3fs::memory {

// 默认模式使用头文件中的内联实现，只有替换模式才维护下列进程和线程状态。
#ifdef OVERRIDE_CXX_NEW_DELETE

// 普通分配与对齐分配共用一次加载机会，加载函数正常返回后即使用系统后端也不重试。
static std::once_flag gInitOnce;
// 并发首次分配时，对这个普通布尔值的读写可能竞争，跳过 call_once 的线程也得不到它的同步保证。
static bool gAllocatorInited = false;
// 工厂返回的对象供后续分配与释放共用，空值选择系统后端。
static MemoryAllocatorInterface *gAllocator = nullptr;
// 每个线程分别积攒自己的分配和释放量，跨线程释放记在执行释放的线程上。
static thread_local hf3fs::memory::AllocatedMemoryCounter gMemCounter;

// 以最大基础对齐量作为固定头长，普通块跳过头部后仍保持该对齐。
static const size_t kHeaderSize = alignof(max_align_t);
// 头部需要同时容纳后端申请字节数和原始地址两个槽位。
static_assert(kHeaderSize >= 2 * sizeof(size_t), "kHeaderSize < 2 * sizeof(size_t)");
// 原始指针要转存为 size_t，编译时先检查槽位宽度。
static_assert(sizeof(void *) <= sizeof(size_t), "sizeof(void *) > sizeof(size_t)");

// 在首次分配时尝试装入插件，任一常规失败都留下空后端指针。
static void loadMemoryAllocatorLib() {
  // 插件就绪后用栈上缓冲区接收状态文本。
  char logBuf[512] = {0};
  // 保留打开的库句柄，以便查找工厂失败时关闭它。
  void *mallocLib = nullptr;
  // 只有查到约定符号后才能按接口声明调用工厂。
  GetMemoryAllocatorFunc getMemoryAllocatorFunc = nullptr;

  // If environment variable is not defined, fall back to system malloc.
  // 进程从环境变量指定插件路径，后续配置热更新不重新选择动态库。
  const char *mallocLibPath = std::getenv("MEMORY_ALLOCATOR_LIB_PATH");
  // 未设置路径或路径为空时直接采用系统分配函数。
  if (mallocLibPath == nullptr || mallocLibPath[0] == '\0') {
#ifndef NDEBUG
    fprintf(stderr, "No memory allocator lib path specified\n");
#endif
    // 此时没有打开句柄，公共退出段不会调用 dlclose。
    goto exit;
  }

  // 立即解析库依赖，并使库符号对随后加载的对象可见。
  mallocLib = ::dlopen(mallocLibPath, RTLD_NOW | RTLD_GLOBAL);
  // 打开失败时无法继续查找工厂，错误详情由动态加载器提供。
  if (mallocLib == nullptr) {
    fprintf(stderr, "Cannot load dynamic library, error: %s, path: %s\n", dlerror(), mallocLibPath);
    // 让本次初始化正常结束，调用方随后按系统路径分配。
    goto exit;
  }

  // 在已打开的库中按约定名称取得无参分配器工厂。
  getMemoryAllocatorFunc = (GetMemoryAllocatorFunc)::dlsym(mallocLib, GET_MEMORY_ALLOCATOR_FUNC_NAME);
  // 库可打开但缺少入口时仍不能用它分配内存。
  if (getMemoryAllocatorFunc == nullptr) {
    fprintf(stderr,
            "Cannot find function '%s' in dynamic library, error: %s, path: %s\n",
            GET_MEMORY_ALLOCATOR_FUNC_NAME,
            dlerror(),
            mallocLibPath);
    // 转到公共清理段释放已经取得的库句柄。
    goto exit;
  }

  // 保存工厂交回的接口指针，之后两类分配都通过它选择后端。
  gAllocator = getMemoryAllocatorFunc();
  // 找到工厂也可能拿不到实例，此时不能调用插件的虚方法。
  if (gAllocator == nullptr) {
    fprintf(stderr,
            "Cannot get memory allocator by calling '%s', path: %s\n",
            GET_MEMORY_ALLOCATOR_FUNC_NAME,
            mallocLibPath);
    // 工厂未提供可用对象，退出时关闭动态库。
    goto exit;
  }

  // 取得实例后才查询插件状态，成功路径保留动态库供后续调用。
  gAllocator->logstatus(logBuf, sizeof(logBuf));
  fprintf(stderr, "Memory allocator loaded: %s\n", logBuf);

exit:
  // If failed to get allocator, free dynamic library before return.
  // 只关闭已打开却没有提供实例的库，成功时接口仍依赖库内代码。
  if (gAllocator == nullptr && mallocLib != nullptr) {
    fprintf(stderr, "Memory allocator unloaded: %s\n", mallocLibPath);
    // 释放这次打开所持的引用，后续分配回落到系统实现。
    ::dlclose(mallocLib);
  }
}

// 全局 new、new[] 和 RobinHood 容器都从这里申请普通块。
void *allocate(size_t size) {
  // 首次普通分配也可能与对齐分配同时进入初始化路径。
  if (!gAllocatorInited) {
    // 进入同一 call_once 的调用者要等负责加载的调用正常返回。
    std::call_once(gInitOnce, loadMemoryAllocatorLib);
    // 即使插件缺失也标记尝试结束，后续按 gAllocator 是否为空分流。
    gAllocatorInited = true;
  }

#ifdef SAVE_ALLOCATE_SIZE
  // 记录大小时在用户区前额外申请一个固定头部。
  const size_t headerSize = kHeaderSize;
#else
  // 不保存大小时后端只收到调用者要求的字节数。
  const size_t headerSize = 0;
#endif

  // 分配和计数都使用包含可选头部的长度，此处没有检查加法溢出。
  const size_t allocateSize = size + headerSize;
  void *mem;

  // 插件未就绪时用系统堆承接同样的块布局。
  if (gAllocator == nullptr)
    // 从系统申请整块，释放时须把基址交还 free。
    mem = std::malloc(allocateSize);
  else
    // 插件负责提供整块存储，用户区偏移仍由本层管理。
    mem = gAllocator->allocate(allocateSize);

  // 启用断言时分配失败会在此中止。
  assert(mem != nullptr);
  // 关闭断言后直接返回空指针，插件分配失败也不会改用 malloc 重试。
  if (mem == nullptr) return nullptr;

  // 只累计成功交给后端分配的字节数，不查询后端内部取整后的容量。
  gMemCounter.add(allocateSize);

#ifdef SAVE_ALLOCATE_SIZE
  // 普通块的头部从后端基址开始，没有额外的对齐填充。
  void *header = (uint8_t *)mem;
  // 第一个槽位供释放时恢复同口径的字节数。
  auto sizePtr = static_cast<size_t *>(header);
  // 第二个槽位与对齐块共用相同的基址读取方式。
  auto memPtr = static_cast<size_t *>(header) + 1;
  // 保存含头长度，使释放方无需从对象类型推算大小。
  *sizePtr = allocateSize;
  // 普通块的原始地址恰好等于头部起点。
  *memPtr = size_t(mem);
  // 把用户可写区放在两个内部槽位之后。
  return static_cast<uint8_t *>(mem) + headerSize;
#else
  // 无头模式下调用者拿到的就是后端基址。
  return mem;
#endif
}

// 统一释放普通块和对齐块，有头时先恢复后端地址和计数字节数。
void deallocate(void *mem) {
  // 空指针没有可读头部，也无需调用后端。
  if (mem == nullptr) return;

#ifdef SAVE_ALLOCATE_SIZE
  // 两类块的头都紧邻用户区，即使对齐填充更大也只回退固定长度。
  uint8_t *header = static_cast<uint8_t *>(mem) - kHeaderSize;
  // 按写入布局从首槽定位本次释放应扣除的大小。
  auto sizePtr = reinterpret_cast<size_t *>(header);
  // 次槽存有真正的块起点，可跨过头部之前的对齐填充。
  auto memPtr = reinterpret_cast<size_t *>(header) + 1;
  // 后端只接受最初返回的地址，不能直接释放偏移后的用户指针。
  mem = reinterpret_cast<uint8_t *>(*memPtr);
  // 普通块基址等于头地址，对齐块基址还可能位于头之前。
  assert(mem <= header);
  // 归还存储前取出包含头部和填充的原申请长度。
  size_t allocateSize = *sizePtr;
  // 在调用后端前就记入释放量，样本不能证明后端已回收这块内存。
  gMemCounter.sub(allocateSize);
#endif

  // 块内没有后端标识，释放依赖进程沿用分配时选定的后端。
  if (gAllocator == nullptr) {
    // 系统普通分配与对齐分配都以原始地址调用 free。
    return free(mem);
  }

  // 插件分配的两类块统一交给同一实例回收。
  return gAllocator->deallocate(mem);
}

// 为 IBSocket 和 RDMABuf 分配对齐存储，调用方另用用户地址和原请求长度注册设备内存。
void *memalign(size_t alignment, size_t size) {
  // 首个请求可能直接来自按页对齐的缓冲区分配。
  if (!gAllocatorInited) {
    // 与普通分配共用加载标志，避免两条路径分别打开插件。
    std::call_once(gInitOnce, loadMemoryAllocatorLib);
    // 标记加载尝试已结束，插件是否可用仍由接口指针决定。
    gAllocatorInited = true;
  }

#ifdef SAVE_ALLOCATE_SIZE
  // 对合法的二次幂对齐值，前缀既要放得下固定头又要保持用户地址对齐。
  const size_t alignedHeaderSize = std::max(alignment, kHeaderSize);
#else
  // 无头模式不移动后端已经对齐的地址。
  const size_t alignedHeaderSize = 0;
#endif

  // 只加前缀长度，不会把用户请求向上取整到 alignment 的倍数。
  const size_t allocateSize = size + alignedHeaderSize;
  void *mem;

  // 系统 aligned_alloc 要求加上前缀后的总字节数是 alignment 的整数倍。
  if (gAllocator == nullptr)
    // 系统返回的块基址已经按 alignment 对齐。
    mem = std::aligned_alloc(alignment, allocateSize);
  else
    // 把对齐边界与扩展后的总长度一起交给插件。
    mem = gAllocator->memalign(alignment, allocateSize);

  // 断言启用时后端返回空指针会触发断言。
  assert(mem != nullptr);
  // 关闭断言后直接返回空指针，IBSocket 和 RDMABuf 都会跳过设备注册。
  if (mem == nullptr) return nullptr;

  // 对齐填充也占用申请空间，按总长度选桶并累计。
  gMemCounter.add(allocateSize);

#ifdef SAVE_ALLOCATE_SIZE
  // 把头部放在前缀末尾，释放时无需知道原对齐边界。
  void *header = (uint8_t *)mem + (alignedHeaderSize - kHeaderSize);
  // 从固定头首槽写入长度，位置与普通块的读取约定一致。
  auto sizePtr = static_cast<size_t *>(header);
  // 保留次槽以找回填充区之前的块起点。
  auto memPtr = static_cast<size_t *>(header) + 1;
  // 释放时需同时扣除用户区、固定头和额外填充。
  *sizePtr = allocateSize;
  // 保存后端基址，避免把前缀内部的头地址传给释放函数。
  *memPtr = size_t(mem);
  // 跳过整个对齐前缀，使调用者拿到的缓冲区仍按要求对齐。
  return static_cast<uint8_t *>(mem) + alignedHeaderSize;
#else
  // 未保存头部时无需再调整用户地址。
  return mem;
#endif
}

// 查询当前后端状态，查询本身不会触发首次加载。
void logstatus(char *buf, size_t size) {
  // 只有工厂已返回对象时才能获取插件自己的状态。
  if (gAllocator)
    // 把调用方缓冲区及其容量一并传给插件。
    gAllocator->logstatus(buf, size);
  else
    // 尚未初始化与加载失败都会得到相同的未加载提示。
    snprintf(buf, size, "Memory allocator unloaded");
}

// 仅对现有插件请求采样变更，并将处理结果返回调用方。
bool profiling(bool active, const char *prefix) {
  // 采样控制不会为了启用采样而另行加载插件。
  if (gAllocator)
    // 开关和可空前缀原样透传，由插件决定如何处理。
    return gAllocator->profiling(active, prefix);
  else
    // 系统回退路径没有可调用的插件采样接口。
    return false;
}

// ApplicationBase::run 在 stop 前请求停采并关闭上报，服务收尾时仍可使用原后端。
void shutdown() {
  // 只有加载成功的实例需要接收停止采样请求。
  if (gAllocator) {
    // 为插件返回的状态文本预留空间。
    char logBuf[512] = {0};
    // 以空前缀请求关闭采样，返回失败也会继续执行收尾。
    gAllocator->profiling(false /*active*/, nullptr /*prefix*/);
    // 在请求停采之后读取插件状态供退出日志使用。
    gAllocator->logstatus(logBuf, sizeof(logBuf));
    fprintf(stderr, "Memory allocator shutdown: %s\n", logBuf);
  }

  // 无论插件是否存在都关闭计数上报，此处不遍历线程补报余量。
  memory::AllocatedMemoryCounter::shutdown();
}

#endif  // OVERRIDE_CXX_NEW_DELETE

}  // namespace hf3fs::memory
