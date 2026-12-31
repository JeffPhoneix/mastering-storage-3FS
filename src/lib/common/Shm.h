#pragma once

#include <atomic>
#include <folly/concurrency/AtomicSharedPtr.h>
#include <forward_list>
#include <optional>
#include <shared_mutex>
#include <vector>

#include "client/storage/StorageClient.h"
#include "common/utils/Path.h"
#include "fbs/meta/Schema.h"

namespace hf3fs::lib {

// FUSE 从注册名解析环的可选参数，建环时把它们传给 IoRing。
struct IorAttrs {
  // 注册名的 t 后缀以毫秒计，负深度模式下凑不满一批时按此等待，零表示不等。
  Duration timeout{Duration::zero()};
  // f 后缀按二进制解析，置位可选择严格分批、禁止读空洞等行为。
  uint64_t flags = 0;
};

// 封装本进程的一段共享映射，数据缓冲区还按块保存供存储客户端使用的 RDMA 句柄。
struct ShmBuf {
  // 客户端独占创建具名对象，记录创建者身份并按指定 NUMA 节点放置映射。
  ShmBuf(const Path &p, size_t sz, size_t bsz, int numa, meta::Uid u, int pid, int ppid, bool useShmOpen = true);
  // 按已有对象的标识映射从字节偏移 o 开始的 sz 字节，不取得删除名称的权限。
  ShmBuf(const Path &p, off_t o, size_t sz, size_t bsz, Uuid u, bool useShmOpen = true);
  // adopts `buf`, a shared mapping of `sz` bytes made by the caller, and `fd`,
  // its memory file kept open until destruction (-1 for none); has no shm file
  // 接管已映射的地址和可选描述符，调用方须提前核实长度及分块大小。
  ShmBuf(uint8_t *buf, size_t sz, size_t bsz, Uuid u, int fd = -1);
  // 析构时依次撤销本对象的注册引用、解除映射并关闭保留的描述符。
  ~ShmBuf();

  // 借助存储客户端逐块注册，每块成功后调用一次回调，有执行器时返回只表示已投递。
  CoTask<void> registerForIO(folly::Executor::KeepAlive<> exec,
                             storage::client::StorageClient &sc,
                             std::function<void()> &&recordMetrics);
  // 按映射内字节偏移取块句柄，注册期间可能挂起，未注册时可能返回空指针。
  CoTask<std::shared_ptr<storage::client::IOBuffer>> memh(size_t off);

  // 仅比较缓冲区的 UUID，访问者身份另由环处理逻辑核对。
  bool checkId(const Uuid &uid) const { return id == uid; }

  // 等待尚未发布末块的注册任务结束，再释放各槽持有的句柄引用。
  CoTask<void> deregisterForIO();
  // 解除本进程的映射，调用方应先结束对映射的访问并撤销注册。
  void unmapBuf();
  // 允许创建者在映射仍有效时提前删除名称，已打开的映射仍可使用。
  bool maybeUnlinkShm() {
    // 附加映射和接管的映射都不负责删除原对象的名称。
    if (owner_) {
      // 依据对象保存的打开方式选择删除接口。
      if (useShmOpen) {
        // 按 POSIX 共享内存名称删除目录项。
        shm_unlink(path.c_str());
      } else {
        // 普通文件需要按文件系统路径删除。
        unlink(path.c_str());
      }
    }

    // 返回的是名称归属，两个删除调用的错误码均未向外传递。
    return owner_;
  }

  // 具名映射保存名称或路径，FUSE 对按描述符注册的对象另填链接目标。
  Path path;
  // 本进程映射的首地址，解除映射后置空以免析构再次解除。
  uint8_t *bufStart{nullptr};
  // 映射总字节数，限定尾块注册长度和解除映射的范围。
  size_t size{0};
  // 每个注册块的字节数，构造时把传入的零替换为整段长度。
  size_t blockSize{0};

  // for client lib
  // 传给 mmap 的文件内起点，与请求相对 bufStart 的偏移分开计算。
  off_t off;

  // for global shm to do acl
  // FUSE 登记注册者的用户号，查询条目和环内访问检查都用它比对身份。
  meta::Uid user{0};
  // for global shm to be freed after owning process is gone
  // FUSE 记录注册进程号，最后一个目录句柄释放时据此筛选待回收条目。
  int pid{0};
  // 具名创建时记录父进程号，FUSE 回收匹配使用的是注册进程本身。
  int ppid{0};
  // start time of the owning process, to tell apart reused pids; 0 if unknown
  // 与进程号一起区分复用同一编号的进程，无法取得启动时间时为零。
  uint64_t pidStartTime{0};
  // 客户端把该标识写入请求的 bufId，FUSE 用它从 shmsById 找到表槽。
  Uuid id;

  // for fuse
  // 保留含分块、环参数等后缀的完整注册名，供列目录和按名移除使用。
  std::string key;
  // daemon-side: this registration came from hf3fs_iovshare() (the key has the
  // '.s' share suffix), so removing it must not unlink the owner's shm file
  // 共享注册只借用原文件，进程退出清扫时须保留原文件名。
  bool isShared = false;
  // 建环成功后发布环表下标，初值负一表示尚未取得下标，移除时按此定位。
  std::atomic<int> iorIndex{-1};
  // 为真时映射承载提交和完成队列，FUSE 跳过数据块注册，客户端拒绝再次共享。
  bool isIoRing = false;
  // 环注册名中 r 对应读环，w 对应写环，决定后续批量操作的方向。
  bool forRead = true;
  // 普通分批时正值要求凑齐指定条数，负值以绝对值为上限，零按可用条目取批。
  int ioDepth = 0;
  // 解析到环属性后才有值，建环时读取其中的超时和标志位。
  std::optional<IorAttrs> iora;
  // 供删名和拼接共享路径使用，创建构造函数固定存真，实际打开方式另由入参决定。
  bool useShmOpen = false;
  // client side: the memfd of a buffer registered by fd, kept for further
  // registrations (hf3fs_iovshare()); -1 otherwise
  // 客户端保留数据映射的文件描述符供跨挂载注册，负一表示无需关闭。
  int memfd = -1;
  // daemon side: registered by fd, so there is no shm file to unlink
  // 守护进程按描述符映射后置真，退出清扫时跳过路径删除。
  bool fdRegistered = false;

 private:
  // 按参数选用共享内存名或普通路径打开，建立可读写的共享映射。
  void mapBuf(bool useShmOpen);

 private:
  // 仅具名创建者设为真，控制独占创建、设置长度和删除名称。
  bool owner_;
  // 非负值指定创建映射后的 NUMA 放置目标，负值跳过放置调用。
  int numaNode_;
  //  int fd_;

  // RDMA registration shared by FUSE and the client library
  // 按块号原子发布句柄，注册任务写入，环请求读取，注销逐槽清空。
  std::vector<folly::atomic_shared_ptr<storage::client::IOBuffer>> memhs_;
  // 每块独立通知等待该块的协程，其他块注册完毕不会唤醒它。
  std::vector<folly::coro::Baton> memhBatons_;
  // 整轮遍历结束时通知注销或下一轮注册，不能据此断定每块都成功。
  folly::coro::Baton memhBaton_;
  // 从启动注册到注销前保持为真，读写该标志本身不会串行化多个注册调用。
  std::atomic<bool> regging_;
};

// 把单条环请求的缓冲区偏移和映射引用绑定，供 IoRing 组装存储请求。
class ShmBufForIO {
 public:
  // 接收按 UUID 查到的共享引用和请求中的 bufOff，释放保护 shmsById 的读锁后仍持有映射。
  ShmBufForIO(std::shared_ptr<ShmBuf> buf, off_t off)
      // 将引用移入请求视图，避免移除表项时提前销毁映射。
      : buf_(std::move(buf)),
        // 只保存映射内偏移，文件读写位置由环请求另行提供。
        off_(off) {}
  // 取得当前进程可访问的请求起点，调用方须确保范围在映射内。
  uint8_t *ptr() const {
    XLOGF(DBG, "buf start {} off {} ptr {}", (void *)buf_->bufStart, off_, (void *)(buf_->bufStart + off_));
    // 用本地基址还原地址，无需客户端与守护进程把同一内存映射到相同地址。
    return buf_->bufStart + off_;
  }
  // 为长度为 len 字节的请求借出一个注册句柄，使用期间须保持映射和注册有效。
  CoTryTask<storage::client::IOBuffer *> memh(size_t len) const {
    XLOGF(DBG, "shm buf for io off {} buf ptr {}", off_, (void *)buf_.get());
    XLOGF(DBG, "shm block size {}", buf_->blockSize);
    // 非空区间按首尾字节判断是否同块，减一使恰好结束在块边界的请求仍归前一块。
    if (len && off_ / buf_->blockSize != (off_ + len - 1) / buf_->blockSize) {
      // 单个句柄无法覆盖跨块区间，交由 IoRing 记录该条请求的参数错误。
      co_return makeError(StatusCode::kInvalidArg);
    }
    // 等待起点所在块并借用槽中对象，返回空指针时由环处理逻辑报告共享内存错误。
    co_return (co_await buf_->memh(off_)).get();
  }
  // 提供缓冲区注册者的用户号，供 IoRing 与环注册者的用户号比对。
  meta::Uid user() const { return buf_->user; }

 private:
  // 批处理期间持有共享引用，使裸地址和借出的句柄有对应的映射对象。
  std::shared_ptr<ShmBuf> buf_;
  // 相对映射首地址的字节偏移，同时用于计算数据指针和选择注册块。
  off_t off_;
};

}  // namespace hf3fs::lib
