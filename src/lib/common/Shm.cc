#include "Shm.h"

#include <fcntl.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <numa.h>
#include <sys/mman.h>
#include <unistd.h>

namespace hf3fs::lib {
// 客户端走具名创建路径时，在发起虚拟符号链接注册前先建立本地映射。
ShmBuf::ShmBuf(const Path &p, size_t sz, size_t bsz, int numa, meta::Uid u, int pr, int pp, bool useShmOpen)
    // 保存后续打开、共享和删除所需的名称或路径。
    : path(p),
      // 按请求的总字节数设置文件和映射长度。
      size(sz),
      // 块长为零时按整段分配一个槽，若总长度也为零，下面计算槽数就会除以零。
      blockSize(bsz ? bsz : sz),
      // 新建对象从文件首字节开始映射。
      off(0),
      // 记录客户端传入的创建用户号。
      user(u),
      // 保存发起创建的进程号。
      pid(pr),
      // 同时保留创建时的父进程号。
      ppid(pp),
      // 为本次创建分配新标识，随后写入注册名和客户端的 IOV 句柄。
      id(Uuid::random()),
      // 成员固定为真，下面传给 mapBuf 的同名形参仍可为假。
      useShmOpen(true),
      // 此实例负责独占创建并在清理时尝试删除名称。
      owner_(true),
      // 保留调用方选择的节点，待取得映射地址后再设置内存放置策略。
      numaNode_(numa),
      // 向上取整分配注册槽，末尾不足一块也要单独注册。
      memhs_((size + blockSize - 1) / blockSize),
      // 等待通知与注册槽一一对应，使请求只需等自己的块。
      memhBatons_((size + blockSize - 1) / blockSize) {
  // 块长是无符号数，实际能触发此检查的是块长超过总长度，检查发生在槽数计算之后。
  if (bsz < 0 || bsz > sz) {
    // hf3fs_iovcreate_general 的路径分支只捕获 runtime_error，无法把此异常转换成 -EIO。
    throw std::invalid_argument(fmt::format("invalid block size {} total bytes {}", bsz, sz));
  }

  // 按调用者指定的方式创建并映射对象，失败时不会进入节点放置步骤。
  mapBuf(useShmOpen);

  // 负节点号表示沿用默认内存策略。
  if (numaNode_ >= 0) {
    // 对整段映射请求节点放置，构造函数不检查页面最终落在哪个节点。
    numa_tonode_memory(bufStart, size, numaNode_);
  }
}

// 客户端打开已有文件或 FUSE 按路径登记时，复用原缓冲区标识和布局。
ShmBuf::ShmBuf(const Path &p, off_t o, size_t sz, size_t bsz, Uuid u, bool useShmOpen)
    // 保留原路径，供守护进程生成虚拟链接属性。
    : path(p),
      // 只映射调用方指定的字节数，不调整原文件长度。
      size(sz),
      // 块长为零时以本次映射的全长作为注册单位。
      blockSize(bsz ? bsz : sz),
      // 文件偏移只在建立映射时使用，之后块号从映射起点重新计算。
      off(o),
      //      user(0),
      // 沿用注册名中的 UUID，使环请求能定位同一缓冲区。
      id(u),
      // 记录实际打开方式，供后续解析文件路径使用。
      useShmOpen(useShmOpen),
      // 只打开现有对象，析构不删除创建者的名称。
      owner_(false),
      // 附加映射不重新指定 NUMA 节点。
      numaNode_(-1),
      // 本进程要为自己的虚拟地址建立注册槽，不能沿用创建进程的句柄。
      memhs_((size + blockSize - 1) / blockSize),
      // 为每个槽准备独立的等待信号，包括可能存在的尾部短块。
      memhBatons_((size + blockSize - 1) / blockSize) {
  // 在打开已有对象前拒绝超过映射长度的块长，无符号块长不会小于零。
  if (bsz < 0 || bsz > sz) {
    // IovTable::addIov 已按文件大小预检块长，hf3fs_iovopen 则直接传入调用者给出的长度和块长。
    throw std::invalid_argument(fmt::format("invalid block size {} total bytes {}", bsz, sz));
  }

  XLOGF(DBG, "this {} buf start {} off {}", (void *)this, (void *)bufStart, off);

  // 使用保存的文件偏移映射已有内容，普通路径由 open 打开。
  mapBuf(useShmOpen);

  XLOGF(DBG, "this {} buf start {} off {}", (void *)this, (void *)bufStart, off);
}

// 按描述符注册时双方各自完成 mmap，这里直接接管调用方已建立的映射。
ShmBuf::ShmBuf(uint8_t *buf, size_t sz, size_t bsz, Uuid u, int fd)
    // 保存交来的首地址，析构时按同一地址解除映射。
    : bufStart(buf),
      // 长度由映射方核实，此构造路径不再查询文件大小。
      size(sz),
      // 块长为零仍使用整段，调用方需先排除空映射。
      blockSize(bsz ? bsz : sz),
      // 接管的映射以自身首字节为起点。
      off(0),
      // 客户端生成的标识经注册名传给 FUSE，两端共用该标识。
      id(u),
      // 这条路径没有需要用 shm_open 打开的名称。
      useShmOpen(false),
      // 两端构造时都省略 fd，只有客户端数据区在链接登记成功后才接管 memfd。
      memfd(fd),
      // 拥有映射的清理责任，但没有需要删除的具名对象。
      owner_(false),
      // 节点放置由建立映射的一方处理。
      numaNode_(-1),
      // 按实际映射长度预留注册句柄，最后一个槽可对应短块。
      memhs_((size + blockSize - 1) / blockSize),
      // 每个注册槽均有等待点，构造本身不启动注册。
      memhBatons_((size + blockSize - 1) / blockSize) {}

// 客户端删除句柄或 FUSE 释放最后一个共享引用时收回本进程资源。
ShmBuf::~ShmBuf() {
  XLOGF(DBG, "calling dtor of shm {}", (void *)this);

  // 同步等待注销协程结束，若 FUSE 自定义删除器已注销，协程会立即返回。
  folly::coro::blockingWait(deregisterForIO());

  // if (owner_) {
  //   auto res = ftruncate(fd_, 0);
  //   XLOGF_IF(ERR, res < 0, "ftruncate shm file to 0 failed {}", res);
  // }

  // 释放句柄引用后再解除地址映射，已由删除器解除时此调用跳过。
  unmapBuf();
  // 只有接管或随后保存了有效描述符的实例才需要关闭它。
  if (memfd >= 0) {
    // 释放客户端为再次共享数据缓冲区而保留的描述符。
    close(memfd);
  }
}

// 撤销本对象持有的各块注册引用，供 FUSE 删除器和析构函数共用。
CoTask<void> ShmBuf::deregisterForIO() {
  XLOGF(DBG, "regging {} memhs {}", regging_.load(), memhs_.size());

  // 环映射、未启动注册的客户端映射及已注销的对象都无需等待。
  if (!regging_) {
    // 直接结束也避免等待一个从未投递过的任务。
    co_return;
  }

  // 末槽非空就跳过等待，此时后台任务仍可能在执行统计回调或发送通知。
  if (!memhs_.back().load()) {
    // 末槽为空时等待整轮结束，即使末块注册失败也能收到此通知。
    co_await memhBaton_;
  }

  // 将状态切回未注册，后续查询不再因为空槽等待注册信号。
  regging_ = false;

  // 遍历所有槽，包括本轮注册失败而保持为空的槽。
  for (auto &memh : memhs_) {
    // 最后一个底层注册引用释放时尝试逐设备注销，用户映射仍由 ShmBuf 单独管理。
    memh.store(std::shared_ptr<storage::client::IOBuffer>());
  }

  // 注销路径到此已清空本对象的句柄，解除映射由调用者继续执行。
  co_return;
}

// IovTable 只为数据区启动注册，投递后即可发布 UUID 索引，请求按需等待各自的块。
CoTask<void> ShmBuf::registerForIO(folly::Executor::KeepAlive<> exec,
                                   storage::client::StorageClient &sc,
                                   std::function<void()> &&recordMetrics) {
  // 若之前已启动注册，先等上一轮遍历结束再复用槽位。
  if (regging_) {
    // 整轮信号在任务末尾发出，即使有块失败也能继续。
    co_await memhBaton_;
  }

  // 标记注册已启动，让遇到空槽的请求转入按块等待。
  regging_ = true;
  // 只重置整轮信号，曾成功的块若再次注册，读者可能因旧通知直接读到本轮的空槽。
  memhBaton_.reset();

  // 重新注册前遍历旧槽，防止把旧句柄当作本轮结果。
  for (auto &memh : memhs_) {
    // 原子清空单个槽，下一次发布由注册任务完成。
    memh.store(std::shared_ptr<storage::client::IOBuffer>());
  }

  // 任务接管统计回调，只借用映射对象和存储客户端，执行期间两者都须存活。
  auto f = [this, &sc, recordMetrics = std::move(recordMetrics)]() {
    // 按地址顺序逐块尝试，某块失败不阻止后续块注册。
    for (size_t i = 0; i < memhs_.size(); ++i) {
      // 从当前块起点注册用户内存，尾块长度取剩余字节数与块长的较小值。
      auto res = sc.registerIOBuffer(bufStart + blockSize * i, std::min(size - blockSize * i, blockSize));
      // 失败只记日志，不重试也不通知该块，首次等待该块的协程可能一直挂起。
      if (!res) {
        XLOGF(ERR,
              "failed to register buffer @{} seg #{} with bytes {} block size {} code {} msg {}",
              (void *)bufStart,
              i,
              size,
              blockSize,
              res.error().code(),
              res.error().message());
      } else {
        // 先发布句柄，新到的请求此时就能取用，已经挂起的请求还要等下面的逐块通知。
        memhs_[i].store(std::make_shared<storage::client::IOBuffer>(std::move(*res)));
        // IovTable 按固定块长记一次成功样本，短尾块也按整块计，耗时从整轮投递前算起。
        recordMetrics();
        // 仅唤醒等待当前块的请求，无需等后面的块注册完成。
        memhBatons_[i].post();
      }
    }

    // 通知等待整轮遍历的协程，此信号不会唤醒等待失败块的请求。
    memhBaton_.post();
  };
  // 执行器是否有效决定注册在后台运行还是由当前协程直接完成。
  if (exec) {
    // 投递后即可返回，调用方等待此协程并不意味着各块均已就绪。
    exec.get()->add(std::move(f));
  } else {
    // 没有执行器时在原地遍历全部块后返回。
    f();
  }
}

// 释放本地映射并按创建者身份尝试清理名称，允许删除器和析构先后调用。
void ShmBuf::unmapBuf() {
  // 首地址已清空时跳过重复清理。
  if (bufStart) {
    // 按原映射长度解除本进程的地址关联，不影响另一进程的独立映射。
    munmap(bufStart, size);

    // 附加方只解除映射，名称清理由具名创建方负责。
    if (owner_) {
      // 此处固定调用 shm_unlink，即使创建时通过普通路径打开也不切换接口。
      shm_unlink(path.c_str());
    }

    // 无论系统调用是否成功都清空地址，后续析构不会再尝试解除映射。
    bufStart = nullptr;
  }
}

// 按请求相对映射起点的字节偏移查找一个注册块。
CoTask<std::shared_ptr<storage::client::IOBuffer>> ShmBuf::memh(size_t off) {
  // 调用方须保证起点位于映射内，这里直接用商作为槽下标。
  auto idx = off / blockSize;
  // 仅在已启动注册且该块尚无句柄时等待，已发布的块可立即使用。
  if (regging_ && !memhs_[idx].load()) {
    // 首次注册失败的块没有通知，整轮结束也不会让这里返回空指针或错误码。
    co_await memhBatons_[idx];
  }

  // 重新原子读取并返回共享引用，未启动注册或槽已清空时结果可为空。
  co_return memhs_[idx].load();
}

// 根据名称类型和创建权限打开后端对象，在当前进程建立共享映射。
void ShmBuf::mapBuf(bool useShmOpen) {
  // 临时描述符仅用于调整大小和建立映射，不存入供再次共享的 memfd。
  int fd = -1;
  // 形参为真时把路径解释为 POSIX 共享内存名称。
  if (useShmOpen) {
    // 创建者用独占创建避免覆盖同名对象，附加方只读写打开已有对象。
    fd = shm_open(path.c_str(), O_RDWR | (owner_ ? O_CREAT | O_EXCL : 0), 0666);
  } else {
    // 指定文件系统目录时改用普通文件接口，并沿用相同的独占创建条件。
    fd = open(path.c_str(), O_RDWR | (owner_ ? O_CREAT | O_EXCL : 0), 0666);
  }
  // 打开失败时还没有描述符需要释放。
  if (fd < 0) {
    // 先保存系统错误码，避免后续查询用户身份时改变诊断信息。
    auto err = errno;
    // 向构造调用方报告打开失败，FUSE 按路径登记时将其转换为共享内存错误。
    throw std::runtime_error(fmt::format("failed to shm_open {} is owner {} errno {} euid {} uid {} useShmOpen {}",
                                         path.native(),
                                         owner_,
                                         err,
                                         geteuid(),
                                         getuid(),
                                         useShmOpen));
  }

  // 从这里起正常返回和异常退出都关闭临时描述符，成功的映射可独立存续。
  SCOPE_EXIT { close(fd); };

  // 只有创建者设置文件大小，附加方不得截断其他进程正在使用的对象。
  if (owner_) {
    // 将新文件的逻辑长度设为映射字节数，这一步不保证已为每页分配空间。
    auto res = ftruncate(fd, size);
    // 设置长度失败时不再建立映射，退出作用域会关闭描述符。
    if (res < 0) {
      // 构造失败不会执行本对象的析构，此处也没有删除已建名称。
      throw std::runtime_error("failed to ftruncate");
    }
  }
  // 由内核选择虚拟地址，从文件偏移 off 开始建立双方可读写的共享映射。
  bufStart = (uint8_t *)mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, off);
  // 按 mmap 的失败哨兵判断结果，不能用空指针代替。
  if (bufStart == MAP_FAILED) {
    // 向上报告映射失败，作用域清理只关闭描述符，不回滚已创建的文件。
    throw std::runtime_error("failed to mmap");
  }

  XLOGF(DBG, "this {} owner {} buf start {} size {} off {}", (void *)this, owner_, (void *)bufStart, size, off);
}
}  // namespace hf3fs::lib
