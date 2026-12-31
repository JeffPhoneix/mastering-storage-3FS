#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

// Batched synchronous read/write on files under a 3FS fuse mount, backed by a
// thread pool of usrbio (iov/ior) workers. Ship with libhf3fs_api_shared.so;
// link with -lhf3fs_api_shared, no other 3FS libraries are needed.
//
// Constructing the pool initializes the process-wide hf3fs logging once
// (level from env HF3FS_HL_FUSE_IO_LIB_LOG, default WARN).
namespace hf3fs::high_level_fuse_io {

// 初始化时按值传给各工作线程，后续修改调用方的配置不会调整已创建的环。
struct Config {
  // 数据缓冲区和两个方向的环都通过这个挂载点向同一 FUSE 实例登记。
  std::string hf3fs_mount_point;
  // 每个线程独占一套共享内存资源，增加线程数也会增加所需的缓冲区总容量。
  int num_threads = 16;  // worker threads, each owns a private iov + read/write ior pair
  // 队列按整次读写调用计数，满时提交线程阻塞，不能用它限制单次请求数。
  int queue_capacity = 2048;
  // 每线程的数据区字节数既限制子批总量，也决定单项是否改走系统调用。
  size_t iov_size = 32 << 20;  // per-worker shm buffer; iocbs larger than this fall back to pread/pwrite
  // 单次提交最多容纳这么多条准备成功的请求，读环和写环分别按此值创建。
  int ior_entries = 1024;      // io ring depth, caps the batch size submitted at once
  // 数据区和两个环共用此 NUMA 节点号，负值表示不指定节点。
  int numa = -1;
};

// 一项描述一个文件区间和对应的用户内存，结果按它在输入向量中的下标返回。
struct Iocb {
  // 从文件起点计算的字节偏移，连续调用无需共享或推进文件游标。
  size_t offset = 0;
  // 请求传输的字节数，为零时工作线程直接返回零并跳过描述符检查。
  uint64_t nbytes = 0;
  // 排队只复制指针，返回前须保持连续的 nbytes 字节可用，写入源数据要等工作线程取用。
  void *buf = nullptr;  // must stay valid until the read/write call returns
  // 使用已登记且打开方向匹配的挂载文件，调用期间不能关闭或复用该编号。
  int fd = -1;          // must be under the mount point and registered via reg_fd
};

// 把一批同步请求交给一个工作线程，多个并发调用可由不同线程分别执行。
class Client {
 public:
  // 构造只分配实现对象，使用前还需显式初始化线程池。
  Client();
  // 析构会等待池中线程退出，调用方应先结束对该对象的并发访问。
  ~Client();

  // 禁止复制构造以维持线程池的唯一所有权。
  Client(const Client &) = delete;
  // 禁止通过复制赋值共享另一客户端的实现对象。
  Client &operator=(const Client &) = delete;

  // 移动构造接管实现，移出对象已没有可供接口转发的实现指针。
  Client(Client &&) noexcept;
  // 移动赋值接管源对象的实现，目标原有的线程池会随旧实现一起回收。
  Client &operator=(Client &&) noexcept;

  // Returns 0 on success, -errno on failure. Must succeed before any other call.
  // 初始化须与读写错开，重复初始化时参数预检失败保留旧池，新池的线程报错则不再有可用池。
  int init(Config config);

  // Blocks until the whole batch completes; one result per iocb, bytes
  // transferred (>= 0) or a negative error code. Each call is handled by a
  // single worker (intra-batch parallelism comes from the io ring); issue
  // concurrent calls from multiple threads to use more workers. Thread-safe.
  // 返回前已复制成功读取的字节，短读不会覆盖缓冲区剩余部分。
  std::vector<int64_t> read(const std::vector<Iocb> &iocbs);
  // 结果按输入顺序返回，超出 iov_size 的写可能先于前面的环请求执行，重叠写不能依赖此顺序。
  // 每项须单独检查短写和负错误码，整批没有原子性，也不附带文件同步。
  std::vector<int64_t> write(const std::vector<Iocb> &iocbs);

  // Register a 3FS fd before using it in iocbs. Returns 0 or a negative error code.
  // 进程内各客户端共用注册表，同一编号重复登记返回 -EINVAL，调用方须自行核对文件所属挂载点。
  int reg_fd(int fd);
  // 所有使用该编号的操作结束后先注销再自行关闭文件，销毁客户端不会代为注销。
  void dereg_fd(int fd);

 private:
  // 把工作线程和底层环的实现依赖留在共享库内部。
  class Impl;
  // 唯一持有实现对象，其销毁也触发已初始化线程池的停机。
  std::unique_ptr<Impl> impl_;
};

}  // namespace hf3fs::high_level_fuse_io
