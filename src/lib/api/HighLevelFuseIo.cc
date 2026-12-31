#include "HighLevelFuseIo.h"

#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <folly/MPMCQueue.h>
#include <folly/logging/xlog.h>
#include <future>
#include <iostream>
#include <memory>
#include <thread>

#include "common/logging/LogInit.h"
#include "common/utils/RobinHood.h"
#include "lib/api/hf3fs_fuse_io.h"

// this lib may be built against an older platform-distributed hf3fs_fuse_io.h that predates the
// flag; define it locally so the .so always registers without dup'ing the fd. libs whose reg_fd
// predates the flag simply ignore it and dup as before, which is still handled by dereg_fd.
// 兼容缺少该常量的旧头文件，实际是否复制描述符由链接的注册实现决定。
#ifndef HF3FS_REG_FD_NO_DUPFD
#define HF3FS_REG_FD_NO_DUPFD 1
#endif

// same story for the strict batch flag: with it, sqes are only published to the fuse daemon at
// submit time and each submitted batch is processed as one job. environments that predate the
// flag ignore it and fall back to the old per-sqe pickup behavior.
// 为旧头文件补齐严格批次标志，只有支持该位的底层才按提交边界取任务。
#ifndef HF3FS_IOR_STRICT_BATCH
#define HF3FS_IOR_STRICT_BATCH 4
#endif

namespace {
// 在创建工作线程前完成高层库的日志初始化。
bool tryInitHf3fs() {
  // 函数局部静态量让并发构造的多个线程池共用一次初始化结果。
  static auto inited = [] {
    // 只在首次进入时读取高层库专用的日志级别。
    auto v = getenv("HF3FS_HL_FUSE_IO_LIB_LOG");
    // 环境变量缺失或为空时采用 WARN，初始化失败由日志库自身处理。
    hf3fs::logging::tryInitOrDie(v && *v ? v : "WARN");
    // 只有日志初始化调用返回后才保存成功标记。
    return true;
  }();
  // 后续建池直接复用该标记，不重新读取环境变量。
  return inited;
}

// pread/pwrite may transfer fewer bytes than requested (signal interruption,
// kernel per-call limits) without it being an error. Loop until the request is
// complete, EOF is hit (read), or a real error occurs. Returns bytes
// transferred, or -errno if nothing was transferred, matching the sign
// convention of the usrbio cqe results.
// 单项读超过共享区容量时，直接向用户缓冲区分段读取指定文件区间。
int64_t preadFull(int fd, void *buf, uint64_t nbytes, size_t offset) {
  // 累计已读字节，遇到后续错误时仍要向调用者报告这段有效数据。
  uint64_t done = 0;
  // 每轮只请求尚未填满的后缀，短读本身不会结束循环。
  while (done < nbytes) {
    // 目标指针和文件偏移同步前移，避免下一轮覆盖已读前缀。
    ssize_t r = ::pread(fd, static_cast<char *>(buf) + done, nbytes - done, offset + done);
    // 只有系统调用失败时才依据 errno 判断能否继续。
    if (r < 0) {
      // 信号中断没有产生本轮进度，可以用相同参数重试。
      if (errno == EINTR) {
        // 保留之前各轮的字节数，重新读取当前后缀。
        continue;
      }
      // 已有数据就返回短读长度，尚未读到任何字节才返回负错误码。
      return done > 0 ? static_cast<int64_t>(done) : -errno;
    }
    // 到达文件末尾后剩余空间保持原样。
    if (r == 0) {  // EOF
      // 即使尚未读满也结束，避免在相同偏移反复读到零。
      break;
    }
    // 只按系统调用实际返回的长度推进下一轮起点。
    done += r;
  }
  // 返回累计长度，起始位置就在文件末尾时结果为零。
  return static_cast<int64_t>(done);
}

// 单项写无法装入共享区时，直接从调用方内存按文件偏移补写。
int64_t pwriteFull(int fd, const void *buf, uint64_t nbytes, size_t offset) {
  // 记录已经写入的前缀，后续失败不会撤销这些字节。
  uint64_t done = 0;
  // 只要尚有剩余数据就继续尝试，允许一次请求经历多次短写。
  while (done < nbytes) {
    // 跳过已写源数据并同步更新目标位置，防止重写前缀。
    ssize_t r = ::pwrite(fd, static_cast<const char *>(buf) + done, nbytes - done, offset + done);
    // 写失败后区分可原地重试的中断与必须返回的错误。
    if (r < 0) {
      // 本轮被信号打断时仍可从原偏移继续。
      if (errno == EINTR) {
        // 不改变累计长度，下一轮仍提交同一段数据。
        continue;
      }
      // 有进度时报告实际写入量，调用方需自行判断是否补写剩余部分。
      return done > 0 ? static_cast<int64_t>(done) : -errno;
    }
    // 非空请求若没有任何进展，继续循环可能永远无法写完。
    if (r == 0) {  // should not happen for nbytes > 0; avoid spinning forever
      // 退出后以当前累计值报告短写。
      break;
    }
    // 下一轮从本次实际写入的末尾开始。
    done += r;
  }
  // 返回传输量，这条回退路径没有额外调用 fsync。
  return static_cast<int64_t>(done);
}
}  // namespace

namespace hf3fs::high_level_fuse_io {

// 队列把批量读写和线程退出通知放在同一条消费路径上。
enum class TaskType {
  // 环上读到的数据要从共享区拷回，超大项则直接读入用户缓冲区。
  READ,
  // 走写环的请求引用共享区副本，超大项直接从用户缓冲区写出。
  WRITE,
  // 每个停止任务只使取到它的一个线程退出。
  STOP,
};

// 一个普通任务对应一次同步调用，子批拆分留给取到任务的线程。
struct Task {
  // 同批请求共用一个方向，停止任务无需携带文件区间。
  TaskType type;
  // 描述符向量由任务持有，其中的缓冲区仍由调用方管理。
  std::vector<Iocb> iocbs;
  // 工作线程用 set_value 一次交付整批结果，调用线程在配对的 future 上等待。
  std::promise<std::vector<int64_t>> prom;
};

// 多个调用线程通过有界队列分派整批任务，各工作线程独占自己的环和数据区。
class ThreadPool {
 public:
  // 先启动全部工作线程，再汇总每套共享内存资源的创建状态。
  ThreadPool(Config config)
      // 队列容量限制待领取的任务数，工作线程取走任务后会腾出位置。
      : tasks_(config.queue_capacity) {
    // 在并发创建共享内存前初始化日志，以便报告每个线程的失败原因。
    tryInitHf3fs();
    // 初始化结果与业务结果分开传递，建池方只等待每个线程的启动状态。
    std::vector<std::future<int>> init_futs;
    // 每个工作线程对应一个等待端，预留空间以便按创建顺序收集。
    init_futs.reserve(config.num_threads);
    // 逐个启动线程，先不等待前一个线程完成资源注册。
    for (int i = 0; i < config.num_threads; i++) {
      // 每轮创建独立的初始化通知，避免不同线程覆盖彼此的结果。
      std::promise<int> init_prom;
      // 在发送端移入线程前保留建池方的等待端。
      init_futs.push_back(init_prom.get_future());
      // 将配置和序号按值带入线程，构造函数返回后仍可使用。
      workers_.emplace_back(
          // 将初始化通知的发送端移交给当前线程，工作循环用它向构造方报告资源状态。
          [this, config, i, prom = std::move(init_prom)]() mutable { worker_loop(i, config, std::move(prom)); });
    }
    // 即使先收到失败也等其余线程报告，确保清理时所有线程都已走完初始化。
    for (auto &fut : init_futs) {
      // 在这里阻塞到对应线程公布初始化结果。
      auto err = fut.get();
      // 按等待端排列顺序保留首个负错误码，后续成功不会掩盖失败。
      if (err < 0 && init_error_ == 0) {
        // 由客户端据此决定是否拆除整个线程池。
        init_error_ = err;
      }
    }
  }

  // first error encountered while creating per-worker iov/ior resources, 0 if all succeeded
  // 零表示全部线程就绪，负值供初始化入口原样返回。
  int init_error() const { return init_error_; }

  // 经由任务队列通知停机，等待线程自行释放私有环和共享区。
  ~ThreadPool() {
    // 正常线程和初始化失败的线程都在消费队列，各需一条停止通知。
    for (size_t i = 0; i < workers_.size(); ++i) {
      // 单独构造控制任务，无需等待业务结果。
      Task t;
      // 让消费者在下一次取到此标记时跳出循环。
      t.type = TaskType::STOP;
      // 队列满时等待空位，不能丢弃停止通知，否则后续回收可能一直等待。
      tasks_.blockingWrite(std::move(t));
    }

    // 发完所有停止通知后逐个等待线程结束。
    for (auto &t : workers_) {
      // 仅对仍关联执行线程的对象执行等待。
      if (t.joinable()) {
        // 确保工作线程不再访问队列后才允许成员随线程池销毁。
        t.join();
      }
    }
  }

  // 工作线程捕获了当前池的地址，不能复制到另一个池中。
  ThreadPool(const ThreadPool &) = delete;
  // 禁止通过赋值替换运行中线程所依赖的队列和所有权。
  ThreadPool &operator=(const ThreadPool &) = delete;

  // 将指定方向的一整批描述符交给一个消费者，返回该任务专属的等待端。
  std::future<std::vector<int64_t>> submit(TaskType type, const std::vector<Iocb> &iocbs) {
    // 每次调用独立持有结果通道，多个提交者无需共用结果表。
    Task t;
    // 消费者按此方向选择读环或写环。
    t.type = type;
    // 复制请求元数据以脱离输入向量，用户内存不会随任务一起复制。
    t.iocbs = iocbs;
    // 入队会移走任务中的 promise，须先取得与它配对的 future。
    auto fut = t.prom.get_future();
    // 有界队列满时提交者在此等待，入队成功只代表任务已交接。
    tasks_.blockingWrite(std::move(t));
    // 同步入口还要等待工作线程交付整批结果。
    return fut;
  }

 private:
  // 保存所有线程以便析构时逐一等待，线程序号也用于定位初始化错误。
  std::vector<std::thread> workers_;
  // 多个提交者和工作线程通过此队列转移任务所有权，无需共享某个线程的环。
  folly::MPMCQueue<Task> tasks_;
  // 仅建池方汇总各线程报告，构造结束后客户端读取此值。
  int init_error_ = 0;

  // 单独报告本线程的初始化结果，失败的线程也要留在队列上接收停机通知。
  void worker_loop(int idx, Config config, std::promise<int> init_prom) {
    // 顺序创建资源，一旦出现错误就保留该错误并跳过依赖它的步骤。
    int init_err = 0;
    // 分别记录已取得的资源，部分初始化失败时只能销毁成功的部分。
    bool iov_ok = false, ior_read_ok = false, ior_write_ok = false;

    // 本线程的读写任务轮流复用这块共享数据区。
    hf3fs_iov iov;
    // 块大小传零使 ShmBuf 默认把整个数据区视为一块，子批内各项再按字节偏移分用它。
    int res = hf3fs_iovcreate(&iov, config.hf3fs_mount_point.c_str(), config.iov_size, 0, config.numa);
    // 数据区不可用时两个方向都无法准备请求。
    if (res < 0) {
      XLOGF(ERR, "Thread {} iovcreate failed with {}", idx, res);
      // 把底层负错误码带到启动通知和失败任务的逐项结果中。
      init_err = res;
    } else {
      // 记下已取得的数据区，即使后续建环失败也要释放。
      iov_ok = true;
    }

    // 读环只接受指向共享区内目标地址的读请求。
    hf3fs_ior ior_read;
    // 数据区登记成功后才为读操作分配环。
    if (init_err == 0) {
      // 严格读环按显式提交的批尾领取任务，传零的 io_depth 不参与拆批。
      res = hf3fs_iorcreate4(&ior_read,
                             config.hf3fs_mount_point.c_str(),
                             config.ior_entries,
                             true,
                             0,
                             0,
                             config.numa,
                             HF3FS_IOR_STRICT_BATCH);
      // 读环初始化失败时保留数据区供统一清理，跳过写环创建。
      if (res < 0) {
        XLOGF(ERR, "Thread {} read iorcreate failed with {}", idx, res);
        // 将读环错误传给建池方，避免留下只能写的工作线程。
        init_err = res;
      } else {
        // 后续若写环创建失败，仍需撤销这个读环的登记。
        ior_read_ok = true;
      }
    }

    // 写请求使用独立环，避免将写方向传给只读环。
    hf3fs_ior ior_write;
    // 仅在前两项资源可用时继续构建完整的读写能力。
    if (init_err == 0) {
      // 写环沿用相同挂载点、容量和 NUMA 设置，方向传假，按严格批次提交。
      res = hf3fs_iorcreate4(&ior_write,
                             config.hf3fs_mount_point.c_str(),
                             config.ior_entries,
                             false,
                             0,
                             0,
                             config.numa,
                             HF3FS_IOR_STRICT_BATCH);
      // 写环失败意味着本线程不能承接任意方向的任务。
      if (res < 0) {
        XLOGF(ERR, "Thread {} write iorcreate failed with {}", idx, res);
        // 向构造方报告失败，已成功的读环和数据区稍后分别释放。
        init_err = res;
      } else {
        // 写环创建成功后才具备销毁其句柄的条件。
        ior_write_ok = true;
      }
    }

    // 每个线程只通知一次初始化状态，构造方不必等到任务循环退出。
    init_prom.set_value(init_err);

    // 任一资源缺失就进入只回报错误的消费循环，避免访问未初始化的句柄。
    if (init_err != 0) {
      // resources are unusable; fail every task instead of touching uninitialized iov/ior.
      // keep consuming so a racing submit before the pool is torn down cannot hang.
      // 持续消费直到收到停止标记，避免池被拆除时提交者或析构方阻塞在队列上。
      while (true) {
        // 接收队列移交的任务，以便通过该任务自己的结果通道报告初始化错误。
        Task task;
        // 等待业务任务或建池失败后析构方发来的退出通知。
        tasks_.blockingRead(task);
        // 停止通知没有等待业务结果的调用者。
        if (task.type == TaskType::STOP) {
          // 退出失败循环后统一释放此前取得的部分资源。
          break;
        }
        // 每个请求都返回同一个初始化错误，保持与输入相同的结果长度。
        std::vector<int64_t> results(task.iocbs.size(), init_err);
        // 通知提交者本批无法执行，避免其一直等待。
        task.prom.set_value(std::move(results));
      }
      // 写环建立失败时读环可能已经存在。
      if (ior_read_ok) {
        // 撤销成功创建的读环并释放其映射。
        hf3fs_iordestroy(&ior_read);
      }
      // 写环是最后一步，当前初始化顺序下进入失败分支时此标记恒为假。
      if (ior_write_ok) {
        hf3fs_iordestroy(&ior_write);
      }
      // 数据区创建失败时没有有效映射可供释放。
      if (iov_ok) {
        // 环清理之后再释放本线程已登记的数据区。
        hf3fs_iovdestroy(&iov);
      }
      // 部分初始化的线程到此结束，不进入正常收发路径。
      return;
    }

    // batch holds the iocb indices prepped into the ring for the current sub-batch,
    // so that a submit/wait failure can be reported on every affected iocb instead
    // of leaving their results at the zero-initialized value (indistinguishable
    // from a successful 0-byte IO for the caller)
    // 提交当前子批并按原任务下标回填结果，读任务还要用共享区偏移表拷回数据。
    auto fill_res = [&idx](const std::vector<size_t> &batch,
                           const hf3fs_ior &ior,
                           const hf3fs_iov &iov,
                           Task &task,
                           std::vector<int64_t> &results,
                           const std::vector<int64_t> &offsets) {
      // 只等待准备成功的请求，零长度、系统调用回退和准备失败项都不产生完成项。
      int io_entries = static_cast<int>(batch.size());
      // 为本次提交的每条请求预留一个完成项位置。
      std::vector<hf3fs_cqe> cqes(io_entries);
      // 严格模式下此处才发布准备好的提交项并通知 FUSE，返回成功仍需等待处理结果。
      auto res = hf3fs_submit_ios(&ior);
      // 当前提交实现只在环或句柄无效时返回负值，门铃写入失败不会从这里报出。
      if (res < 0) {
        XLOGF(ERR, "Thread {} hf3fs_submit_ios error with {}", idx, res);
        // 只遍历本次准备成功的下标，保留其他子批和回退路径的结果。
        for (auto i : batch) {
          // 把提交失败写到每个受影响的结果槽，避免被误读为传输了零字节。
          results[i] = res;
        }
        // 结束本次收集，外层仍可继续处理同一任务的后续请求。
        return;
      }
      // 两个计数都取子批大小且不设截止时间，底层每次定时等待结束都会复查完成队列。
      res = hf3fs_wait_for_ios(&ior, cqes.data(), io_entries, io_entries, nullptr);
      // 等待接口失败时不能按完成数组中的内容向用户复制数据。
      if (res < 0) {
        XLOGF(ERR, "Thread {} hf3fs_wait_for_ios error with {}", idx, res);
        // 将等待错误限定在当前子批，之前完成的请求仍保留原结果。
        for (auto i : batch) {
          // 记录负错误码，此处不重提可能已经执行的写入。
          results[i] = res;
        }
      } else {
        // 当前等待参数要求收齐整批，以下分支防御底层提前返回部分结果的情况。
        if (res != io_entries) {
          // should not happen with min_results == io_entries and no timeout; report EIO on the
          // iocbs whose cqes are missing instead of aborting the process this lib is linked into
          XLOGF(ERR, "Thread {} hf3fs_wait_for_ios cqe num not match: got {}, expected {}", idx, res, io_entries);
          // 先把所有待确认的原请求标成失败，再由实际收到的完成项逐个覆盖。
          for (auto i : batch) {
            // 未收到完成项的请求最终保留输入输出错误。
            results[i] = -EIO;
          }
          // 缩到实际返回的条数，避免把未填写的槽当成第零项的结果。
          cqes.resize(res);
        }
        // 逐条消费完成项，结果位置由提交时保存的下标决定。
        for (auto &cqe : cqes) {
          // cqe.index 是底层已归还的参数槽号，原任务下标取自 userdata，空指针表示第零项。
          auto iocb_idx = reinterpret_cast<size_t>(cqe.userdata);
          // 按输入顺序存放实际传输字节数或负错误码，和完成顺序无关。
          results[iocb_idx] = cqe.result;
          // 仅正长度读有数据需要复制，写完成、读失败和到达文件末尾都跳过。
          if (task.type == TaskType::READ && cqe.result > 0) {
            // only copy the bytes actually read: a short read (e.g. at EOF) returns
            // result < nbytes, and copying nbytes would write garbage from the shm
            // iov past the valid data into the user buffer
            // 同时受实际读到的字节数和用户声明的目标容量限制。
            auto copy_len = std::min(static_cast<uint64_t>(cqe.result), task.iocbs[iocb_idx].nbytes);
            // 从该项本轮占用的共享区起点复制，下一子批可以从头复用这块空间。
            memcpy(task.iocbs[iocb_idx].buf, iov.base + offsets[iocb_idx], copy_len);
          }
        }
      }
    };

    // 正常线程一次处理完整个任务，再取下一批，两个方向不会同时使用本线程的数据区。
    while (true) {
      // 本轮独占取出的描述符和结果通道，处理完才开始领取下一项任务。
      Task task;
      // 队列空时等待，领取后由当前线程独自负责该任务的结果通知。
      tasks_.blockingRead(task);

      // 停机标记必须在选择读写环之前识别。
      if (task.type == TaskType::STOP) {
        // 跳出任务循环，转到本线程的资源清理阶段。
        break;
      // 读任务先在共享区预留目标区间，完成后再拷回用户内存。
      } else if (task.type == TaskType::READ) {
        // 仅保存本轮已成功准备的原始下标，供提交失败时逐项定位。
        std::vector<size_t> batch;
        // 从共享区起点累计本轮已预留的字节数。
        int64_t io_size = 0;
        // 用任务下标记录每项在共享区的起点，文件偏移不能用于定位这块内存。
        std::vector<int64_t> iov_offsets(task.iocbs.size());
        // 预留整批结果，各子批和直接读取路径写回各自的槽位。
        std::vector<int64_t> results(task.iocbs.size());
        // 按输入次序尝试准备每个区间，遇到容量边界才提交已积累的请求。
        for (size_t i = 0; i < task.iocbs.size(); i++) {
          // 当前描述符给出文件区间及读完成后的用户目标。
          auto &iocb = task.iocbs[i];
          // 底层拒绝空区间，高层将零长度读直接视为成功。
          if (iocb.nbytes == 0) {  // hf3fs_prep_io rejects zero-length ios with EINVAL
            // 该项没有提交到环，也无需等待完成项。
            results[i] = 0;
            // 跳过容量检查和文件访问，不消耗本轮空间。
            continue;
          }
          // 单项超过整个共享区时，即使清空子批也无法容纳。
          if (iocb.nbytes > config.iov_size) {
            // 直接读入用户内存，此时前面已准备的环请求可能尚未提交。
            auto pres = preadFull(iocb.fd, iocb.buf, iocb.nbytes, iocb.offset);
            // 系统调用路径的短读或负错误码也按原下标返回。
            results[i] = pres;
            XLOGF_IF(ERR,
                     pres < 0,
                     "Thread {} pread error with {}, fd {}, buf {}, nbytes {}, offset {}",
                     idx,
                     pres,
                     iocb.fd,
                     iocb.buf,
                     iocb.nbytes,
                     iocb.offset);
            // 该项已经有结果，不计入本轮等待的完成数。
            continue;
          }
          // 条目数到顶或剩余字节不够时，先完成现有子批再安放当前项。
          if (static_cast<int>(batch.size()) == config.ior_entries || io_size + iocb.nbytes > config.iov_size) {
            // 等待读环并拷回本批有效字节，防止下轮覆盖未取走的数据。
            fill_res(batch, ior_read, iov, task, results, iov_offsets);
            // 后续提交失败只应影响新子批中的请求。
            batch.clear();
            // 从共享区起点重新分配读目标。
            io_size = 0;
          }
          // 保存分配前的起点供完成时查找，准备失败的项不会使用此偏移。
          iov_offsets[i] = io_size;
          // 用读环登记共享目标和文件区间，把任务下标放入随完成项返回的用户字段。
          res = hf3fs_prep_io(&ior_read,
                              &iov,
                              true,
                              iov.base + io_size,
                              iocb.fd,
                              iocb.offset,
                              iocb.nbytes,
                              reinterpret_cast<void *>(i));
          // 未登记返回 -EBADF，打开模式不允许读返回 -EACCES，环满返回 -EAGAIN。
          if (res < 0) {
            // 即使是 -EAGAIN 也不重试，已准备的其他项仍留在本批等待提交。
            results[i] = res;
            XLOGF(ERR,
                  "Thread {} hf3fs_prep_io error with {}, fd {}, buf {}, nbytes {}, offset {}",
                  idx,
                  res,
                  iocb.fd,
                  iocb.buf,
                  iocb.nbytes,
                  iocb.offset);
          } else {
            // 准备成功后才将原下标加入本轮提交集合。
            batch.push_back(i);
            // 按请求上限为读结果留足空间，实际长度要等完成项返回才知道。
            io_size += iocb.nbytes;
          }
        }
        // 最后一批可能尚未达到任一容量上限，非空时仍需提交。
        if (!batch.empty()) {
          // 收齐尾批并完成最后一次向用户缓冲区的复制。
          fill_res(batch, ior_read, iov, task, results, iov_offsets);
        }
        // 所有读取路径均已给出结果后一次唤醒等待此任务的线程。
        task.prom.set_value(std::move(results));
      // 写任务先将数据复制到本线程共享区，再让守护进程按区间取用。
      } else if (task.type == TaskType::WRITE) {
        // 记录已准备的写请求下标，提交或等待失败时按此范围填错。
        std::vector<size_t> batch;
        // 累计本轮共享区内已被写请求引用的字节数。
        int64_t io_size = 0;
        // 各写入结果独立保存，单项失败不会回滚其他项。
        std::vector<int64_t> results(task.iocbs.size());
        // 顺序查看源缓冲区，按环容量和共享区剩余空间拆成多个子批。
        for (size_t i = 0; i < task.iocbs.size(); i++) {
          // 当前描述符提供源地址和目标文件的写入范围。
          auto &iocb = task.iocbs[i];
          // 零长度写无需触碰源指针，也避免底层返回参数错误。
          if (iocb.nbytes == 0) {  // hf3fs_prep_io rejects zero-length ios with EINVAL
            // 以零字节完成此项，不产生写入副作用。
            results[i] = 0;
            // 下一项仍从相同共享区位置开始。
            continue;
          }
          // 单个源区间放不进共享区时改用定位写。
          if (iocb.nbytes > config.iov_size) {
            // 直接写可能先于尚未提交的前序环请求执行，不能依赖输入顺序覆盖同一区间。
            auto pres = pwriteFull(iocb.fd, iocb.buf, iocb.nbytes, iocb.offset);
            // 保留已写前缀长度或负错误码，调用者可据此识别短写。
            results[i] = pres;
            XLOGF_IF(ERR,
                     pres < 0,
                     "Thread {} pwrite error with {}, fd {}, buf {}, nbytes {}, offset {}",
                     idx,
                     pres,
                     iocb.fd,
                     iocb.buf,
                     iocb.nbytes,
                     iocb.offset);
            // 直接写已经结束，不再把同一份数据送入写环。
            continue;
          }
          // 已无条目或当前数据会越过共享区末端时，必须先提交前一批。
          if (static_cast<int>(batch.size()) == config.ior_entries || io_size + iocb.nbytes > config.iov_size) {
            // 等待写完成后再复用源区，写操作不需要读回偏移表。
            fill_res(batch, ior_write, iov, task, results, {});
            // 清掉已收集结果的写下标，隔离下一轮的错误范围。
            batch.clear();
            // 允许下一项从共享区首字节开始覆盖。
            io_size = 0;
          }
          // 将用户数据复制到共享内存，守护进程可通过缓冲区标识和偏移访问这份副本。
          memcpy(iov.base + io_size, iocb.buf, iocb.nbytes);
          // 按写方向准备文件区间，传入共享副本地址并用原下标关联完成结果。
          res = hf3fs_prep_io(&ior_write,
                              &iov,
                              false,
                              iov.base + io_size,
                              iocb.fd,
                              iocb.offset,
                              iocb.nbytes,
                              reinterpret_cast<void *>(i));
          // 准备失败不重试，也不把该项计入稍后等待的完成数。
          if (res < 0) {
            // 记录该项错误，后续写可直接覆盖本次未被引用的副本。
            results[i] = res;
            XLOGF(ERR,
                  "Thread {} hf3fs_prep_io error with {}, fd {}, buf {}, nbytes {}, offset {}",
                  idx,
                  res,
                  iocb.fd,
                  iocb.buf,
                  iocb.nbytes,
                  iocb.offset);
          } else {
            // 只有获得提交槽的请求才需要参与本批等待。
            batch.push_back(i);
            // 推进下一段源数据的起点，确保已准备的副本在提交前互不覆盖。
            io_size += iocb.nbytes;
          }
        }
        // 扫描结束后仍有已准备的写项才需要最后一次提交。
        if (!batch.empty()) {
          // 等待尾批写结果，空偏移表在写路径上不会被访问。
          fill_res(batch, ior_write, iov, task, results, {});
        }
        // 发布完整结果向量，调用者此时可结束对源缓冲区的保留。
        task.prom.set_value(std::move(results));
      } else {
        // 未识别的任务类型直接跳过，此分支没有显式交付结果。
        continue;
      }
    }

    // 收到停止通知后先解除读环登记，线程不会再提交新读请求。
    hf3fs_iordestroy(&ior_read);
    // 解除写环登记并释放对应的环内存。
    hf3fs_iordestroy(&ior_write);
    // 两个方向都停止使用数据区后释放共享映射。
    hf3fs_iovdestroy(&iov);
  }
};

// 将公开的同步接口适配到工作队列和进程级文件注册表。
class Client::Impl {
 public:
  // 校验建池参数并等待所有工作线程完成初始化，失败时回收新池。
  int init(Config config) {
    // 至少需要一个消费者、一个队列位置、一个环条目和非空数据区。
    if (config.num_threads <= 0 || config.queue_capacity <= 0 || config.ior_entries <= 0 || config.iov_size == 0) {
      // 在替换池之前拒绝无效配置，若已有旧池则它仍在。
      return -EINVAL;
    }
    // 先等新池所有线程报告，再替换并销毁旧池，此时还没有检查新池的初始化结果。
    pool_ = std::make_unique<ThreadPool>(config);
    // 读取按线程创建顺序汇总的首个初始化错误。
    auto err = pool_->init_error();
    // 任一线程未就绪都拒绝使用整个新池。
    if (err < 0) {
      // 触发停机并等待所有线程回收各自已创建的资源。
      pool_.reset();
      // 此时没有旧池可回退，重新初始化成功前读写会逐项返回 -EINVAL。
      return err;
    }
    // 所有线程均能处理读写任务后才报告成功。
    return 0;
  }

  // 将同步读调用转换为一个队列任务，并在调用线程等待整批结果。
  std::vector<int64_t> read(const std::vector<Iocb> &iocbs) {
    // 尚未建池或建池失败后没有线程可以领取读任务。
    if (!pool_) {  // init not called or failed
      // 每个输入位置都报告参数错误，仍保持返回向量与输入等长。
      return std::vector<int64_t>(iocbs.size(), -EINVAL);
    }
    // 整批只排队一次，由领取它的线程决定如何拆分读请求。
    auto fut = pool_->submit(TaskType::READ, iocbs);
    // 阻塞至工作线程完成读回复制并交付结果向量。
    auto results = fut.get();
    // 按调用方传入的顺序返回每个区间的读取结果。
    return results;
  }

  // 通过与读任务共用的队列派发写入，在调用方同步等待。
  std::vector<int64_t> write(const std::vector<Iocb> &iocbs) {
    // 没有可用池时不能把写任务交给消费者。
    if (!pool_) {  // init not called or failed
      // 逐项拒绝本次写入，避免调用方把空结果误作已完成。
      return std::vector<int64_t>(iocbs.size(), -EINVAL);
    }
    // 一次提交整组写描述符，排队期间仍需保留各源缓冲区。
    auto fut = pool_->submit(TaskType::WRITE, iocbs);
    // 等待直接写和所有环子批都结束，入队本身不代表写入完成。
    auto results = fut.get();
    // 交还逐项结果，由调用者检查负错误码和短写。
    return results;
  }

  // 将底层描述符登记的返回约定转换为高层统一的零或负错误码。
  int reg_fd(int fd) {
    // 请求不复制描述符，底层只用魔数识别 3FS，登记时不与线程池配置的挂载点比对。
    auto ret = hf3fs_reg_fd(fd, HF3FS_REG_FD_NO_DUPFD);
    // 底层以正 errno 表示注册失败，包括同一编号已被登记的情况。
    if (ret > 0) {
      // 改用负值，使调用者能用与读写结果一致的符号判断错误。
      return -ret;
    }
    // 兼容旧库以负数返回复制描述符的成功情况，高层只报告成功。
    return 0;
  }

  // 底层按登记对象比对后清除表项，原文件描述符仍由调用方关闭。
  void dereg_fd(int fd) { hf3fs_dereg_fd(fd); }

 private:
  // 初始化成功后独占工作池，重置指针即启动线程回收。
  std::unique_ptr<ThreadPool> pool_;
};

// 先创建空实现，资源注册推迟到能向调用方返回错误的初始化阶段。
Client::Client()
    : impl_(std::make_unique<Impl>()) {}

// 在实现类型完整处销毁唯一指针，连带等待工作池退出。
Client::~Client() = default;

// 移动只转交实现指针，已启动线程引用的池对象地址保持不变。
Client::Client(Client &&) noexcept = default;

// 接收源实现时释放目标原先持有的实现及其工作池。
Client &Client::operator=(Client &&) noexcept = default;

// 将配置交给实现层建池，原样返回参数或资源初始化错误。
int Client::init(Config config) { return impl_->init(config); }

// 同步转发整批读请求，调用者获取按原下标排列的字节数或错误。
std::vector<int64_t> Client::read(const std::vector<Iocb> &iocbs) { return impl_->read(iocbs); }

// 同步转发写请求，返回时各项结果已经汇总。
std::vector<int64_t> Client::write(const std::vector<Iocb> &iocbs) { return impl_->write(iocbs); }

// 通过实现层登记调用者持有的文件，并统一错误码符号。
int Client::reg_fd(int fd) { return impl_->reg_fd(fd); }

// 转交注销请求，不隐式关闭调用方的文件。
void Client::dereg_fd(int fd) { return impl_->dereg_fd(fd); }

}  // namespace hf3fs::high_level_fuse_io