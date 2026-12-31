#pragma once

#include <algorithm>
#include <cstdint>
#include <folly/ScopeGuard.h>
#include <folly/container/F14Set.h>
#include <folly/small_vector.h>
#include <memory>
#include <optional>
#include <semaphore.h>
#include <type_traits>
#include <utility>
#include <vector>

#include "DirectRead.h"
#include "IoRingPoll.h"
#include "IovTable.h"
#include "UserConfig.h"
#include "client/storage/StorageClient.h"
#include "common/utils/AtomicSharedPtrTable.h"
#include "common/utils/Coroutine.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"
#include "fbs/meta/Schema.h"
#include "lib/api/hf3fs_fuse_io.h"
#include "lib/common/Shm.h"

namespace hf3fs::fuse {
// 工作协程通过强引用保留打开文件的本地状态。
struct RcInode;
// 文件快照还带刷新时间，供缺块时判断布局是否可能过期。
struct InodeWithTime;
// 客户端在共享参数槽写入一次请求，领取完成项后才归还该槽。
struct IoArgs {
  // 注册缓冲区的十六字节标识，守护进程据此查找本地映射。
  uint8_t bufId[16];
  // 从共享缓冲区起点到本次数据区的字节偏移。
  size_t bufOff;

  // 已注册文件对应的节点号，也可指向特殊的对象控制文件。
  uint64_t fileIid;
  // 普通文件和对象读使用各自的字节偏移，对象写入或删除要求此值为零。
  size_t fileOff;

  // 低 63 位是请求字节数（对象请求包含记录头和填充），最高位标记严格批尾。
  uint64_t ioLen;

  // 客户端准备参数时保存的用户指针，完成路径回传提交项中的副本。
  void *userdata;

  // 只改批尾标记，保留请求长度。
  void setSubmit(bool submit) {
    // 严格提交时只给本批最后一项置位。
    if (submit) {
      // 扫描到此处才能确定批长，完成队列还须容得下整批。
      ioLen |= (1ULL << 63);
    } else {
      // 准备时已写入新长度，先清最高位，等提交时再标记末项。
      ioLen &= ~(1ULL << 63);
    }
  }
  // 严格领取路径用最高位判断当前批次是否完整。
  bool getSubmit() const { return (ioLen >> 63) & 1; }
  // 做边界检查和拆分存储请求前必须去掉批尾位。
  uint64_t getIoLen() const { return ioLen & ((1ULL << 63) - 1); }
};

// 提交队列中的轻量描述符，领取后复制到任务中。
struct IoSqe {
  // 指向共享参数区的槽号，与提交队列位置独立。
  int32_t index;
  // 随任务副本传递的用户标记，守护进程只原样回传。
  void *userdata;
};

// 完成队列记录由守护进程发布，客户端取走后释放对应参数槽。
struct IoCqe {
  // 对应原始参数槽，允许不同任务乱序完成。
  int32_t index;
  // 共享布局中的保留字段，发布结果时不赋值。
  int32_t reserved;
  // 非负值为完成字节数，失败值为负的系统错误号。
  int64_t result;
  // 取自提交副本，客户端可用它关联原请求。
  void *userdata;
};

// 任务通过共享引用使环及其映射跨越排队和执行阶段。
class IoRing;

// 一次领取对应一个可移动任务，同环不同任务允许并发执行。
struct IoRingJob {
  // 小批次直接容纳四个描述符，更多请求可扩展到外部分配。
  using Sqes = folly::small_vector<IoSqe, 4>;

  // 领取时先构造空任务，再填入所属环和提交副本。
  IoRingJob() = default;
  // 禁止复制任务，避免同一份预留被重复执行。
  IoRingJob(const IoRingJob &) = delete;
  // 已有任务也不能通过复制接收另一批完成责任。
  IoRingJob &operator=(const IoRingJob &) = delete;
  // 入队和出队时转移环引用及提交副本。
  IoRingJob(IoRingJob &&) = default;
  // 工作协程可用新领的任务替换已经完成的任务。
  IoRingJob &operator=(IoRingJob &&) = default;

  // 返回包含出队追加项在内的当前请求数。
  int size() const { return static_cast<int>(sqes.size()); }

  // 即使注册表已摘除该环，任务仍持有其共享区和通知资源。
  std::shared_ptr<IoRing> ior;
  // 领取时分配环内序号，零表示尚未分配。
  uint64_t id = 0;
  // 保存领取前的提交尾标，用于还原该批在环中的起点。
  int sqeProcTail = 0;
  // 保存提交描述符副本，参数本体仍留在共享区。
  Sqes sqes;
  // 用单调时钟记录构造时刻，工作协程出队后计算排队耗时。
  SteadyClock::time_point createTime = SteadyClock::now();
};

// Owned by one worker coroutine, never by a ring or an executor thread.
// 每个工作协程独占一份跨批复用的临时空间，挂起换线程时仍随协程使用。
struct IoRingProcessState {
  // 清理后容器容量超过此值就释放分配，不限制可接受的批长。
  static constexpr size_t kMaxRetainedIos = 1024;

  // 保存普通文件请求的拆分输入，重读时仍可定位原始结果槽。
  struct PiovArgs {
    // 任务内部下标，部分请求被过滤后也保持不变。
    size_t idx;
    // 文件内的字节偏移，交给布局计算目标块。
    off_t off;
    // 已去掉批尾标志的请求字节数。
    size_t len;
    // 借用共享缓冲区的注册句柄，缓冲区引用需覆盖异步执行。
    storage::client::IOBuffer *memh;
  };

  // 在处理入口创建作用域守卫，让各条返回路径都清空本批状态。
  auto clearOnExit() {
    // 守卫析构时调用当前协程状态的清理函数。
    return folly::makeGuard([this] { clear(); });
  }

  // 复制本轮读取选项，按环标志允许读取未提交数据。
  const storage::client::ReadOptions &prepareReadOptions(const storage::client::ReadOptions &source,
                                                         bool allowReadUncommitted) {
    // Assignment preserves the per-instance TLS caches. This worker owns the
    // snapshot until its awaited IO finishes, even when it resumes on another thread.
    // 每轮从配置重新赋值，避免上一环的选项泄露到下一环。
    readOptions_ = source;
    // 标志为真时强制开启，未设置时沿用配置值。
    if (allowReadUncommitted) readOptions_.set_allowReadUncommitted(true);
    // 返回协程私有快照的引用，等待批量读取期间保持有效。
    return readOptions_;
  }

  // 为本任务统计不同文件和缓冲区，连续相同的标识跳过哈希查找。
  void addDistinctIds(uint64_t file, const Uuid &buf) {
    // 清空后的首项必须入集，即使它恰好等于上一批末项。
    if (distinctFiles.empty() || lastFile_ != file) {
      // 非连续重复的文件仍由集合去重。
      distinctFiles.insert(file);
      // 缓存当前文件号供下一项快速比较。
      lastFile_ = file;
    }
    // 缓冲区与文件可独立变化，分别判断是否需要插入。
    if (distinctBufs.empty() || lastBuf_ != buf) {
      // 同一注册区的不同偏移只计一个缓冲区。
      distinctBufs.insert(buf);
      // 记下本次缓冲区标识，减少连续访问时的查表。
      lastBuf_ = buf;
    }
  }

  // 按文件数、缓冲区数的顺序返回本批去重统计。
  std::pair<size_t, size_t> distinctCounts() const { return {distinctFiles.size(), distinctBufs.size()}; }

  // 与任务内提交顺序对齐，发布前保存字节数或内部负状态码。
  std::vector<ssize_t> res;
  // 逐项持有本地节点，查不到时保留空指针占位。
  std::vector<std::shared_ptr<RcInode>> inodes;
  // 每项包含带偏移的映射引用或查找错误，保证与结果下标对齐。
  std::vector<Result<lib::ShmBufForIO>> bufs;
  // Empty where preparation failed before the write could be submitted.
  // 写入取得的计数凭据，写收尾或析构时平衡本地在途写计数。
  std::vector<WriteTicket> writeTickets;
  // 保留本轮拆块使用的节点快照和更新时间。
  std::vector<std::shared_ptr<InodeWithTime>> inodeWithTimes;
  // 本轮待交给向量读写的请求，可只包含原批次的子集。
  std::vector<PiovArgs> piovArgsVec;
  // 收集布局确有变化的项，下一轮交换到执行列表。
  std::vector<PiovArgs> piovArgsRetry;
  // 按原始下标记录本轮是否读到缺失块，供布局过期检查。
  std::vector<bool> hasChunkNotFound;
  // Direct reads: each one's sample, the reads of the first pass, and those read again under the IO gate.
  // 保存存储读取前的截断序号、写计数和长度边界。
  std::vector<DirectReadSample> readSamples;
  // 留存首轮读列表，执行列表在布局重试中会被交换清空。
  std::vector<PiovArgs> readArgs;
  // 读前已在截断的项延迟首读，读后截断序号变化的项重读，两者都在共享锁内执行。
  std::vector<PiovArgs> slowReads;
  // 本批出现过的文件节点号集合。
  folly::F14FastSet<uint64_t> distinctFiles;
  // 本批使用过的注册区标识集合。
  folly::F14FastSet<Uuid> distinctBufs;

 private:
  // 协程独占的读取配置副本，可跨挂起点传给存储客户端。
  storage::client::ReadOptions readOptions_;
  // 最近处理的文件号，集合为空时不依赖此缓存值。
  uint64_t lastFile_ = 0;
  // 最近处理的缓冲区标识，零值也要通过集合判定首项。
  Uuid lastBuf_ = Uuid::zero();

  // 逐批释放请求引用，只保留大小适中的容器存储。
  void clear() {
    // 对不同类型的向量使用同一容量回收规则。
    auto release = [](auto &v) {
      // Release request-owned references even while this worker is idle. Large
      // batches are accepted, but must not permanently grow every worker's cache.
      // 先析构元素，使空闲协程不再持有文件或共享内存。
      v.clear();
      // 按已分配容量判断是否曾被大批次撑大。
      if (v.capacity() > kMaxRetainedIos) {
        // 与空向量交换，让临时对象析构时释放旧分配。
        std::decay_t<decltype(v)>().swap(v);
      }
    };
    // Tickets point into the inodes.
    // 先销毁仍指向节点内部计数器的写凭据。
    release(writeTickets);
    // 清除结果，防止下批误用上批的错误或字节数。
    release(res);
    // 写凭据已释放，此时可放下本批节点引用。
    release(inodes);
    // 异步读写结束后释放带偏移的共享区引用。
    release(bufs);
    // 放下为拆块保留的旧布局快照。
    release(inodeWithTimes);
    // 清空普通请求和布局重试使用的参数列表。
    release(piovArgsVec);
    release(piovArgsRetry);
    // 清除按原始下标记录的缺块状态。
    release(hasChunkNotFound);
    // 清掉直接读采样和两轮读参数，避免下批沿用旧截断序号。
    release(readSamples);
    release(readArgs);
    release(slowReads);
    // 哈希集合按桶数衡量保留空间，不能用清空后的元素数判断。
    auto releaseIds = [](auto &ids) {
      // 让下一批首个标识重新参与统计。
      ids.clear();
      // 仅在桶数超过保留阈值时丢弃底层分配。
      if (ids.bucket_count() > kMaxRetainedIos) {
        // 空集合接管旧桶并在语句结束时释放。
        std::decay_t<decltype(ids)>().swap(ids);
      }
    };
    // 分别回收文件号和缓冲区标识的去重表。
    releaseIds(distinctFiles);
    releaseIds(distinctBufs);
  }
};

// we allow multiple io workers to process the same ioring, but different ranges
// so 1 ioring can be used to submit ios processed in parallel
// howoever, we don't allow multiple threads to prepare ios in the same ioring
// or batches may be mixed and things may get ugly
// 客户端与守护进程按同一布局访问共享环，各自的互斥锁只协调本进程线程。
class IoRing : public std::enable_shared_from_this<IoRing> {
 public:
  // 计算一个共享游标占用的对齐字节数。
  static int ringMarkerSize() {
    // 以原子引用对底层整数要求的对齐量为准。
    auto n = std::atomic_ref<int32_t>::required_alignment;
    // 将四字节游标向上取整，使下一个游标仍满足对齐。
    return (4 + n - 1) / n * n;
  }
  // allocate 1 more slot for queue emptiness/fullness checking
  // 从共享区总字节数反推客户端可用请求数，不含判满用的空位。
  static int ioRingEntries(size_t bufSize) {
    // 用与构造函数相同的游标间距扣除头部。
    auto n = ringMarkerSize();
    // too small for even one usable entry, also keeps the subtraction below from wrapping
    // 小于一个有效请求所需空间时不能继续做无符号减法。
    if (bufSize < bytesRequired(1)) {
      // 返回零供客户端在构造环之前拒绝该缓冲区。
      return 0;
    }
    // n * 4 for sqe/cqe head/tail markers
    // 扣除固定开销后按三种记录的合计大小折算，限制整数范围再减去空槽。
    return (int)std::min((size_t)std::numeric_limits<int>::max(),
                         (bufSize - 4096 - n * 4 - sizeof(sem_t)) / (sizeof(IoArgs) + sizeof(IoCqe) + sizeof(IoSqe))) -
           1;
  }
  // 为指定可用深度计算包含额外槽和固定余量的共享区大小。
  static size_t bytesRequired(int entries) {
    // 四个队列游标各占一段对齐空间。
    auto n = ringMarkerSize();
    // n * 4 for sqe/cqe head/tail markers
    // 三个数组都多分配一个位置，另计完成信号量和四千零九十六字节余量。
    return n * 4 + sizeof(sem_t) + (sizeof(IoArgs) + sizeof(IoCqe) + sizeof(IoSqe)) * ((size_t)entries + 1) + 4096;
  }

 public:
  // 领取任务时从已注册的环取得强引用。
  using std::enable_shared_from_this<IoRing>::shared_from_this;

  // the shm arg is used to keep it from being destroyed when the iov link is removed
  // 在调用方给出的共享区上绑定两组游标和三个数组，只有创建方初始化信号量。
  IoRing(std::shared_ptr<lib::ShmBuf> shm,
         std::string_view nm,
         const meta::UserInfo &ui,
         bool read,
         uint8_t *buf,
         size_t size,
         int iod,
         Duration to,
         uint64_t flags,
         bool owner = true)
      // 复制注册名称，避免依赖调用方字符串视图的寿命。
      : name(nm),
        // 物理数组长度包含区分满和空的额外位置。
        entries(ioRingEntries(size) + 1),
        // 记录提交方选定的批量领取策略。
        ioDepth(iod),
        // 保存负深度短批允许等待的时长。
        timeout(to),
        // 保存严格批次、读空洞和未提交读等选项。
        flags(flags),
        // 共享区起始处放提交生产游标。
        sqeHead_((int32_t *)buf),
        // 第二个对齐位置放提交消费游标。
        sqeTail_((int32_t *)(buf + ringMarkerSize())),
        // 第三个位置由守护进程发布完成进度。
        cqeHead_((int32_t *)(buf + ringMarkerSize() * 2)),
        // 最后一个游标由客户端推进以回收完成槽。
        cqeTail_((int32_t *)(buf + ringMarkerSize() * 3)),
        // 四个原子引用直接绑定共享区中的整数，双方可观察对方发布的位置。
        sqeHead(*sqeHead_),
        sqeTail(*sqeTail_),
        cqeHead(*cqeHead_),
        cqeTail(*cqeTail_),
        // 游标之后依次排列参数区、完成区和提交区。
        ringSection((IoArgs *)(buf + ringMarkerSize() * 4)),
        // 跳过整个参数数组后得到完成项起址。
        cqeSection((IoCqe *)(ringSection + entries)),
        // 跳过完成数组后才是提交项起址。
        sqeSection((IoSqe *)(cqeSection + entries)),
        // 参数槽分配器只发放可用容量内的编号。
        slots(entries - 1),
        // 守护进程接管共享区引用，客户端视图可传空引用。
        shm_(std::move(shm)),
        // 保存注册者身份供异步权限检查和存储调用使用。
        userInfo_(ui),
        // 同一环内所有请求使用注册时指定的读写方向。
        forRead_(read) {
    // 此处指针加法按 IoSqe 个数前移 sizeof(sem_t) 步，检查范围大于信号量实际字节数。
    XLOGF_IF(FATAL,
             (uintptr_t)(sqeSection + entries + sizeof(sem_t)) > (uintptr_t)(buf + size),
             "sem has a bad address {}, after whole shm starts at {} with {} bytes",
             (void *)(sqeSection + entries + sizeof(sem_t)),
             (void *)buf,
             size);
    // 完成信号量紧接在提交数组末端，双方按同一地址偏移访问。
    auto sem = (sem_t *)(sqeSection + entries);
    // 仅创建方初始化，客户端附着时不重置已有通知计数。
    if (owner) {
      // 初始化为进程间共享且初始无通知的信号量。
      sem_init(sem, 1, 0);
    }
    // owner 只控制初始化，两端的删除器都会对绑定的地址调用 sem_destroy。
    cqeSem.reset(sem);
  }
  // 按提交方标出的批尾领取完整任务，完成空间不足时保留整批。
  std::vector<IoRingJob> jobsToProcStrict(int maxJobs);
  // holdIfQueued: don't claim from an io_depth-0 ring while it has a claimed job not yet
  // started by a worker, startJob folds the sqes into that job instead
  // 按深度和当前负载领取任务，后三个参数控制自动模式下的并发、最小批量与合批。
  std::vector<IoRingJob> jobsToProc(int maxJobs,
                                    int maxOutstanding = 0,
                                    int minClaimIos = 0,
                                    bool holdIfQueued = false);
  // Fold new submissions into the latest claimed job before it starts running,
  // up to maxIos IOs and maxBytes bytes in total (0 = no byte limit).
  // 工作协程在执行前调用一次，退出排队状态并尝试吸收相邻提交项。
  void startJob(IoRingJob &job, int maxIos, size_t maxBytes);
  // 分别读取两个游标估算未读项数，多个消费者仍须逐项竞争完成尾标。
  int cqeCount() const { return (cqeHead.load() + entries - cqeTail.load()) % entries; }
  // 头尾不等表示还有未领取项，是否能成批仍由领取策略决定。
  bool hasUnclaimedSqes() const { return sqeHead.load() != sqeTail.load(); }

  // 使用工作协程提供的文件与缓冲区查询回调执行任务，逐项发布结果并通知等待者。
  CoTask<void> process(
      const IoRingJob &job,
      IoRingProcessState &state,
      storage::client::StorageClient &storageClient,
      const storage::client::IoOptions &storageIo,
      UserConfig &userConfig,
      std::function<CoTask<void>(std::vector<std::shared_ptr<RcInode>> &, const IoArgs *, const IoSqe *, int)>
          &&lookupFiles,
      std::function<void(std::vector<Result<lib::ShmBufForIO>> &, const IoArgs *, const IoSqe *, int)> &&lookupBufs);

 public:
  // 普通模式在 hf3fs_prep_io 内就发布单项，扫描线程可能在 hf3fs_submit_ios 通知前领取。
  bool addSqe(int idx, void *userdata) {
    // 串行同进程提交者的选槽与发布，守护进程通过原子游标观察结果。
    std::lock_guard lock(sqeMtx_);
    // 读取下一个可写的提交位置。
    auto h = sqeHead.load();
    XLOGF(DBG, "entries {} sqe head {} tail {}", entries, h, sqeTail.load());
    // 若再推进一步就追上尾标，必须保留这个空位用于判满。
    if ((h + 1) % entries == sqeTail.load()) {
      // 调用方归还已申请的参数槽并向上返回暂时不可用。
      return false;
    }

    // 在发布头标前先填完共享提交描述符。
    auto &sqe = sqeSection[h];
    // 关联已准备好的参数槽，位置无需与提交槽相同。
    sqe.index = idx;
    // 保存用户标记供完成时原样带回。
    sqe.userdata = userdata;

    XLOGF(DBG, "to update sqe head from {} to {}", h, (h + 1) % entries);
    // 描述符写完再原子发布，扫描线程从此可领取该项。
    sqeHead.store((h + 1) % entries);

    // 这里只确认已进入提交队列，实际结果要从完成队列领取。
    return true;
  }
  // 严格模式由单个准备者按批内偏移填槽，暂不向守护进程发布。
  bool addSqeOnly(int idx, void *userdata, int submitted) {
    // 共享头标在整批提交前保持在本批起点。
    auto h = sqeHead.load();
    XLOGF(DBG, "entries {} sqe head {} tail {}", entries, h, sqeTail.load());
    // 将本批已准备但尚未发布的项也计入判满距离。
    if ((h + submitted + 1) % entries == sqeTail.load()) {
      // 没有新空位时保留此前已经准备的批次前缀。
      return false;
    }

    // 从批首向后跳过已填项，跨物理末端时回绕。
    auto &sqe = sqeSection[(h + submitted) % entries];
    // 写入参数索引，批尾标记也将通过此索引设置。
    sqe.index = idx;
    // 保存本项的用户标记，供领取时复制。
    sqe.userdata = userdata;

    // 调用方据此增加待提交计数，共享头标尚未推进。
    return true;
  }
  // 严格模式仅对非空批次调用，先标明末项再一次发布整批。
  void submit(int n) {
    // 取此前暂存提交项所依据的批首。
    auto h = sqeHead.load();
    // 定位本批最后一个提交槽，调用者保证项数大于零。
    auto idx = (h + n + entries - 1) % entries;
    // 沿提交索引找到对应参数，将长度最高位置为批尾。
    ringSection[sqeSection[idx].index].setSubmit(true);
    // 整批准备完成后才使新的提交范围对守护进程可见。
    sqeHead.store((h + n) % entries);
  }
  // 以当前提交头为参照，比较两个候选尾标在环上的先后。
  bool sqeTailAfter(int a, int b) {
    // 比较过程中固定头标，避免两次读取跨越一次提交。
    auto h = sqeHead.load();
    // 候选位置已经追上头标时直接视为最新。
    if (a == h) {  // caught up with head, must be the last
      // 即使两者都等于头标也会走此分支。
      return true;
    }
    // 判断两个位置是否分别处于大于头标的回绕区间。
    auto ah = a > h, bh = b > h;
    // 在同一侧时可以直接按物理下标比较。
    if (ah == bh) {  // both after or before head, bigger is after
      // 数值更大的位置在这一段内更靠后。
      return a > b;
    } else {  // the one before head is after
      // 分处两侧时，第二个位置大于头标意味着第一个已经回绕。
      return bh;
    }
  }

 public:
  // 环的注册名称，用于关联权限告警和注册记录。
  std::string name;
  // 挂载点名称，供批量处理及扩批指标区分来源。
  std::string mountName;
  // 每个共享数组的物理长度，可用容量比它少一。
  int entries;
  // 非严格模式下，正值固定批长，零按余量领取，负值的绝对值是目标批长。
  int ioDepth;
  // 注册时由毫秒换算，负深度下为零可立即取短批，非零只在后续领取时检查是否到期。
  Duration timeout;
  // 注册时提供的位标志，同时影响领取边界和读取语义。
  uint64_t flags;

 private:
  // 指向客户端写入的提交头标。
  int32_t *sqeHead_;
  // 指向守护进程领取后更新的提交尾标。
  int32_t *sqeTail_;
  // 指向守护进程发布结果的完成头标。
  int32_t *cqeHead_;
  // 指向客户端领取结果时竞争推进的完成尾标。
  int32_t *cqeTail_;
  // 在领取锁内记录首次发现短批的时间，空值表示尚未计时。
  std::optional<SteadyTime> lastCheck_;

 public:
  // 原子发布新提交范围，严格模式一次推进整批。
  std::atomic_ref<int32_t> sqeHead;
  // 任务复制完描述符后推进，允许提交槽立即复用。
  std::atomic_ref<int32_t> sqeTail;
  // 每写完一条就推进，即使是严格批次，客户端也可能先取走前几条结果。
  std::atomic_ref<int32_t> cqeHead;
  // 客户端以比较交换领取结果，成功后才计入输出。
  std::atomic_ref<int32_t> cqeTail;
  // 按参数槽号访问请求内容，其生命周期覆盖存储执行。
  IoArgs *ringSection;
  // 按完成头尾游标传递结果，可以与提交顺序不同。
  IoCqe *cqeSection;
  // 按提交头尾游标传递参数索引和用户标记。
  IoSqe *sqeSection;
  // 指向共享区内的完成信号量，删除器销毁信号量而不单独释放地址。
  std::unique_ptr<sem_t, std::function<void(sem_t *)>> cqeSem{nullptr, [](sem_t *p) { sem_destroy(p); }};

 public:
  // 客户端分配参数槽，入队失败或成功取走完成项后归还。
  AvailSlots slots;
  // 管理本环轮询描述符的绑定、就绪查询和完成通知。
  IoRingPoll poll;
  // a ring registered by fd keeps its client's doorbell pipe attached
  // 持有按描述符注册的管道句柄，路径注册时可为空。
  std::shared_ptr<void> doorbell;
  // 通过 ioctl 将已打开的轮询文件绑定到环时核对映射身份，防止表下标复用后误绑。
  bool usesShm(const std::shared_ptr<lib::ShmBuf> &shm) const { return shm_ == shm; }

 private:
  friend struct IoRingTestAccess;

  // Called under cqeMtx_; publish SQ consumption only after the job owns the copy.
  // 在完成锁内创建任务，登记预留槽数和排队状态。
  IoRingJob claimJob(int spt, int count);
  // 将可能跨越环末端的提交范围复制到既有任务后再更新尾标。
  void appendSqes(IoRingJob &job, int spt, int count);
  // 把内部状态转换为客户端结果并按批唤醒信号量等待者。
  void completeSqes(const IoRingJob::Sqes &sqes, const std::vector<ssize_t> &res);
  // 按环形距离统计已发布但尚未被任务领取的请求。
  int sqeCount() const { return (sqeHead.load() + entries - sqeTail.load()) % entries; }
  // 在完成锁内写入一项结果，调用方必须检查预留空间是否足够。
  [[nodiscard]] bool addCqe(int idx, ssize_t res, void *userdata) {
    // 当前完成头标指向下一条结果的写入位置。
    auto h = cqeHead.load();
    // 再进一步若会与消费尾标重合，则不能覆盖未读结果。
    if ((h + 1) % entries == cqeTail.load()) {
      // 向完成路径报告预留与实际空间失配。
      return false;
    }

    // 在头标发布之前填充客户端需要的三个字段。
    auto &cqe = cqeSection[h];
    // 返回原参数槽号，让客户端知道应归还哪一槽。
    cqe.index = idx;
    // 保存实际字节数或已转换的负错误号。
    cqe.result = res;
    // 将提交时的用户指针随结果返还。
    cqe.userdata = userdata;

    // 先写完结果再推进头标，客户端此后可以取走该项。
    cqeHead.store((h + 1) % entries);
    // 成功表示结果已发布，整批通知由外层统一发送。
    return true;
  }

 private:  // for fuse
  // 注册表撤销后，存活任务仍通过环保持共享区映射。
  std::shared_ptr<lib::ShmBuf> shm_;
  // 按注册者身份查询用户配置、打开权限和缓冲区归属。
  meta::UserInfo userInfo_;
  // 真值走文件读路径，假值走写入及写凭据收尾路径。
  bool forRead_;
  // 普通提交者在此锁内连续完成判满、填槽和发布。
  std::mutex sqeMtx_;        // serializes the submitter threads of a process, never taken by the daemon
  // 同环领取、扩批与完成发布共用此锁，统一维护完成容量账目。
  std::mutex cqeMtx_;        // serializes submission claims and completion publication
  // 每次新领取递增，只有最新序号对应的任务允许追加。
  uint64_t lastJobId_ = 0;   // distinguishes jobs across SQ wraparound
  // 按请求计数，已占用完成配额但尚未完成发布结算。
  int processing_ = 0;       // claimed IOs reserving CQ capacity until completion publication
  // 按任务计数，从领取持续到整批结果发布完毕。
  int outstandingJobs_ = 0;  // queued and running jobs, independent of SQ consumption
  // 尚未开始执行的任务数，无需扩批的出队路径可在锁外原子递减。
  std::atomic<int> queuedJobs_{0};
};

// 挂载内的环注册表，同时提供传统客户端唤醒扫描线程的命名信号量。
struct IoRingTable {
  // 建立提交信号量和给定容量的环表。
  void init(int cap) {
    // 为系统信号量接口补上前导斜杠。
    auto sp = "/" + semOpenPath();
    // 按名称打开或创建计数初值为零的信号量，保存名称供析构清理。
    sem = {sem_open(sp.c_str(), O_CREAT, 0666, 0), [sp](sem_t *p) {
             // 释放当前进程对命名信号量的打开引用。
             sem_close(p);
             // 移除系统名称，已打开的其他引用仍可存活。
             sem_unlink(sp.c_str());
           }};
    // 显式设置共享内存目录下信号量文件的读写权限。
    chmod(semPath().c_str(), 0666);
    // 预分配环表和可回收下标，扫描线程按槽原子加载。
    ioRings = std::make_unique<AtomicSharedPtrTable<IoRing>>(cap);
  }
  // 为新注册的共享环分配表槽，完成所有字段初始化后才对扫描线程可见。
  Result<int> addIoRing(const Path &mountName,
                        std::shared_ptr<lib::ShmBuf> shm,
                        std::string_view name,
                        const meta::UserInfo &ui,
                        bool forRead,
                        uint8_t *buf,
                        size_t size,
                        int ioDepth,
                        const hf3fs::lib::IorAttrs &attrs,
                        std::shared_ptr<void> doorbell = {}) {
    // 从空闲表槽中申请一个可复用的编号。
    auto idxRes = ioRings->alloc();
    // 表容量耗尽时不能发布新环。
    if (!idxRes) {
      // 返回打开数量超限错误，虚拟目录随后尝试撤销已登记的共享区。
      return makeError(ClientAgentCode::kTooManyOpenFiles, "too many io rings");
    }

    // 保留分配到的编号，供注册方后续关联和移除。
    auto idx = *idxRes;

    // 按共享区布局构造守护进程视图，并沿用注册请求的超时与标志。
    auto ior =
        std::make_shared<IoRing>(std::move(shm), name, ui, forRead, buf, size, ioDepth, attrs.timeout, attrs.flags);
    // 在环可被扫描前保存挂载点名称。
    ior->mountName = mountName.native();
    // 将共享管道句柄的持有责任转交给环。
    ior->doorbell = std::move(doorbell);
    // 原子发布完整环对象，之后扫描线程可独立取得强引用。
    ioRings->table[idx].store(ior);

    // 返回表下标供虚拟目录维护共享区与环之间的关联。
    return idx;
  }
  // 先停止轮询通知注册，再摘除表引用并回收编号。
  void rmIoRing(int idx) {
    // 忽略无效下标，避免在关闭轮询前越界访问。
    if (idx < 0 || idx >= (int)ioRings->table.size()) return;
    // 仍有环时先让等待者能观察到挂断。
    if (auto ring = ioRings->table[idx].load()) ring->poll.shutdown();
    // 原子清空表项并归还槽号，已领取任务持有的环不会随之立即销毁。
    ioRings->remove(idx);
  }
  // 传统提交路径与工作协程共用的扫描唤醒信号量。
  std::unique_ptr<sem_t, std::function<void(sem_t *)>> sem;
  // 管理各环的原子共享引用和可复用编号。
  std::unique_ptr<AtomicSharedPtrTable<IoRing>> ioRings;

 private:
  // 构造系统信号量的基础名称，打开和路径查询使用同一标识。
  static std::string semOpenPath() {
    // 首次使用时生成一次随机标识，后续查询沿用。
    static Uuid semId = Uuid::random();
    // 用固定前缀和十六进制标识拼出名称主体。
    return fmt::format("hf3fs-submit-ios.{}", semId.toHexString());
  }

 public:
  // ring priorities are gone, but released clients still look up the per-priority names
  // (".ph" high, ".pl" low): keep them as aliases of the one semaphore
  // 兼容旧客户端查找的高、中、低三个提交入口。
  static std::string semName(int alias) {
    // 中间优先级使用无后缀名称，其他别名仍指向同一信号量。
    return fmt::format("submit-ios{}", alias == 1 ? "" : alias == 0 ? ".ph" : ".pl");
  }
  // 将系统信号量名映射为共享内存目录下的文件路径。
  static Path semPath() { return Path("/dev/shm") / ("sem." + semOpenPath()); }
  // 为指定别名构造虚拟符号链接属性。
  static VirtAttrs lookupSem(int alias) {
    // 各别名具有各自的虚拟节点号，链接目标统一指向本进程的提交信号量。
    return makeVirtSymlink(meta::InodeId::iovSem(alias), semPath().native(), 0666);
  }
};
}  // namespace hf3fs::fuse
