#include "common/net/NodeSharedConcurrency.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <fcntl.h>
#include <folly/ScopeGuard.h>
#include <sys/file.h>
#include <sys/random.h>
#include <sys/sem.h>
#include <sys/stat.h>
#include <unistd.h>

#include "common/net/NodeSharedPermissions.h"

namespace hf3fs::net {
namespace {

// 第零号信号量初值也是调用者可采用的最大并发数。
constexpr short kCapacity = 4096;
// 完整记录必须带有本版格式标识，避免按错误布局解释内核编号。
constexpr uint32_t kFormat = 0x33465301;
// 同一目录的所有设备共用此登记文件，退出时保留其 inode。
constexpr char kFilename[] = "hf3fs_rdma_concurrency_v1";
// 尚未声明创建意图，不能据此接管同键的现存集合。
constexpr int32_t kInactive = -1;
// 已写入创建意图但尚未确认编号，允许无其他成员时接续初始化。
constexpr int32_t kCreating = -2;

// Persist the random key before creating anything in the kernel. Even if the creator is
// killed between semget and initialization, the next opener can find the same set.
// 文件记录把目录中的固定入口与内核中按随机键查找的集合绑定。
struct Record {
  // 打开已有文件时用格式号识别记录版本。
  uint32_t format;
  // 用于查找或排他创建集合，不能取每次都会新建集合的私有键。
  key_t key;
  // 非负值是上次确认的内核编号，负值区分未创建和创建中。
  int32_t semid;
  // 当前版本不读取此保留字段。
  uint32_t reserved;
  // 随机值同时提供候选键和集合身份校验片段。
  uint64_t cookie;
  // 设备号与 inode 一起识别实际打开的文件。
  uint64_t fileDevice;
  // 拷贝到另一 inode 的记录不能沿用原集合。
  uint64_t fileInode;
};

// sem[0] is capacity minus in-flight. The other semaphores identify this particular
// rendezvous file. All values, including the cookie, are initialized in one atomic semop.
// 一个可变计数、一个固定签名和四个随机值片段组成集合。
constexpr size_t kSemaphoreCount = 6;
// 固定签名使已初始化的集合可与全零集合区分。
constexpr unsigned short kSignature = 0x3346;
// 数组布局与内核一次读出全部信号量的顺序一致。
using Values = std::array<unsigned short, kSemaphoreCount>;

// 保留失败操作名和调用时的系统错误号，供上层区分系统故障与配置冲突。
auto osError(const char *op, int error = errno) {
  return makeError(StatusCode::kOSError, fmt::format("RDMA concurrency {} failed (errno {})", op, error));
}

// 在目录锁内读取登记信息，只有独占成员锁的打开者可以补写短记录。
Result<Record> readRecord(int fd, bool first, const struct stat &info) {
  // 排除非普通文件和比已知布局更长的文件，避免覆盖未知格式。
  if (!S_ISREG(info.st_mode) || info.st_size > static_cast<off_t>(sizeof(Record))) {
    return makeError(StatusCode::kInvalidConfig, "invalid RDMA concurrency rendezvous file");
  }
  // 从零初始化的记录开始读，短读后由首位成员重填身份字段。
  Record record{};
  // 固定从文件头读一条记录，信号中断时重试。
  ssize_t size = TEMP_FAILURE_RETRY(pread(fd, &record, sizeof(record), 0));
  // 读取失败不能当成空文件重新创建。
  if (size < 0) {
    return osError("read rendezvous file");
  }
  // 读满后即使当前没有成员也必须验证原有身份。
  if (size == sizeof(record)) {
    // 版本、可复用键、文件身份或编号范围不符时拒绝接管。
    if (record.format != kFormat || record.key == IPC_PRIVATE || record.fileDevice != info.st_dev ||
        record.fileInode != info.st_ino || record.semid < kCreating) {
      return makeError(StatusCode::kInvalidConfig, "invalid RDMA concurrency rendezvous record");
    }
    // 沿用完整记录，让后续检查判断集合是否仍然存在。
    return record;
  }
  // 有其他成员持锁时，短记录意味着正在使用的登记信息不完整。
  if (!first) {
    return makeError(StatusCode::kInvalidConfig, "incomplete active RDMA concurrency file");
  }

  // A short record can only be an interrupted first write. No semaphore is created until
  // the entire record has been written. Never replace a complete record during reattach.
  // 为首次写入或中断后的补写设置当前格式。
  record.format = kFormat;
  // 绑定本次打开文件所在设备。
  record.fileDevice = info.st_dev;
  // 记录实际 inode，供下次打开时与文件属性比对。
  record.fileInode = info.st_ino;
  // 先保存未创建状态，内核创建由后续步骤单独登记。
  record.semid = kInactive;
  // 候选键已占用或无权探测时重新取随机值。
  do {
    // 必须取得完整随机值才能同时生成键和身份片段。
    if (TEMP_FAILURE_RETRY(getrandom(&record.cookie, sizeof(record.cookie), 0)) != sizeof(record.cookie)) {
      return osError("getrandom");
    }
    // 截取低三十一位作为非负的系统通信键。
    record.key = static_cast<key_t>(record.cookie & 0x7fffffff);
    // 跳过私有键，探测时不带创建标志以免留下无记录的集合。
    if (record.key != IPC_PRIVATE && semget(record.key, 0, 0) == -1) {
      // 只有内核明确报告不存在才选用这个键。
      if (errno == ENOENT) {
        break;
      }
      // 无访问权视为键已占用，其余探测错误直接上报。
      if (errno != EACCES) {
        return osError("probe IPC key");
      }
    }
  } while (true);
  // 先完整写回随机键和文件身份，短写时禁止继续创建集合。
  if (TEMP_FAILURE_RETRY(pwrite(fd, &record, sizeof(record), 0)) != sizeof(record)) {
    return osError("write rendezvous file");
  }
  // 后续按刚写入的同一份记录打开内核对象。
  return record;
}

// 生成初始化值，也为重新加入时的身份验证提供基准。
Values initialValues(const Record &record) {
  // 第零项初始全空闲，第一项固定为协议签名。
  Values values{kCapacity, kSignature};
  // 在局部副本上拆分随机值，保留原记录供后续登记。
  uint64_t cookie = record.cookie;
  // 其余四项依次容纳随机值低六十位。
  for (size_t i = 2; i < values.size(); ++i) {
    // 每项取值为零到 32767，可作为初始化时的非负增量。
    values[i] = cookie & 0x7fff;
    // 下一项继续取尚未使用的高位。
    cookie >>= 15;
  }
  return values;
}

// 为信号量控制命令提供与操作相匹配的参数布局。
union Semun {
  // 查询属性和升级权限时传递内核描述结构。
  semid_ds *buf;
  // 读取全部计数时指向连续的短整数数组。
  unsigned short *array;
};

// 仅改写记录中的编号字段，保留此前选定的键和随机值。
Result<Void> saveId(int fd, int32_t id) {
  // 编号必须完整写入指定偏移，失败时让调用者停止状态转换。
  if (TEMP_FAILURE_RETRY(pwrite(fd, &id, sizeof(id), offsetof(Record, semid))) != sizeof(id)) {
    return osError("journal semaphore identity");
  }
  return Void{};
}

// 按登记信息打开集合，在首个成员接入时恢复尚未完成的创建。
Result<int> openSet(int fd, Record record, bool first, bool rootOwnedRecord) {
  // 先按键查找，避免直接创建掩盖编号被替换的情况。
  int id = semget(record.key, 0, 0);
  // 仅当键确实空闲且没有活跃成员才允许新建。
  if (id < 0 && errno == ENOENT && first) {
    // Journal the creation intent before semget. Preserve the old ID until we
    // know its key is vacant, so a recycled key always fails the identity check.
    // 先让后继打开者能识别创建中断，再向内核申请集合。
    RETURN_ON_ERROR(saveId(fd, kCreating));
    // 同步更新本次校验用的记录副本。
    record.semid = kCreating;
    // 排他创建防止探测后被其他创建者抢占同一键。
    id = semget(record.key, kSemaphoreCount, IPC_CREAT | IPC_EXCL | kNodeSharedMode);
    // 创建竞争失败时不能把胜出者当作自己的中断现场。
    if (id < 0 && errno == EEXIST) {
      // 撤销创建意图，阻止下次打开误初始化对方的集合。
      RETURN_ON_ERROR(saveId(fd, kInactive));
      return makeError(StatusCode::kInvalidConfig, "RDMA concurrency IPC key was claimed by another creator");
    }
  }
  // 活跃期间集合消失或创建失败都直接返回系统错误。
  if (id < 0) {
    return osError("semget");
  }
  // 只有首位成员恢复创建时才允许尚未登记当前编号。
  if (record.semid != id && !(first && record.semid == kCreating)) {
    return makeError(StatusCode::kInvalidConfig, "RDMA concurrency semaphore ID changed");
  }
  // 读取集合规模、操作时间及权限，决定能否初始化或迁移。
  semid_ds stat{};
  // 属性不可读时无法判断集合是否仍为初始状态。
  if (semctl(id, 0, IPC_STAT, Semun{.buf = &stat}) == -1) {
    return osError("IPC_STAT");
  }
  // 数量不符说明键对应其他布局，不能按本地数组读取。
  if (stat.sem_nsems != kSemaphoreCount) {
    return makeError(StatusCode::kInvalidConfig, "RDMA concurrency IPC key collides with another semaphore set");
  }

  // 从登记文件重算签名和随机值片段。
  const auto initial = initialValues(record);
  // 单独保存内核快照，避免混淆预期值和当前空闲量。
  Values values{};
  // 一次读取所有项，失败时不尝试重置。
  if (semctl(id, 0, GETALL, Semun{.array = values.data()}) == -1) {
    return osError("GETALL");
  }
  // 跳过随请求变化的第零项，只比较身份部分。
  if (!std::equal(initial.begin() + 1, initial.end(), values.begin() + 1)) {
    // 仅首位成员可以修复创建中、从未操作且全零的集合。
    if (!first || record.semid != kCreating || stat.sem_otime != 0 || values != Values{}) {
      return makeError(StatusCode::kInvalidConfig, "RDMA concurrency semaphore identity mismatch");
    }

    // Linux initializes new semaphores to zero. A creator killed just after semget leaves
    // a pristine set. Test for zero and stamp the whole set atomically, so this operation
    // never overwrites active admissions or clears the kernel's SEM_UNDO entries.
    // 将全零检查和写入编成一个不可分割的操作数组。
    std::array<sembuf, kSemaphoreCount * 2> init{};
    // 每项各生成一条检查和一条增量操作。
    for (unsigned short i = 0; i < kSemaphoreCount; ++i) {
      // 前半段要求所有值仍为零，变化时立即失败。
      init[i] = {i, 0, IPC_NOWAIT};
      // 后半段从零累加到预期初值，不登记进程退出撤销。
      init[i + kSemaphoreCount] = {i, static_cast<short>(initial[i]), IPC_NOWAIT};
    }
    // 任一检查失败都不会留下部分初始化的签名或容量。
    if (TEMP_FAILURE_RETRY(semop(id, init.data(), init.size())) == -1) {
      return osError("initialize semaphore set");
    }
  }
  // 身份确认后才把创建中标记替换为实际编号。
  if (record.semid != id) RETURN_ON_ERROR(saveId(fd, id));
  // 登记文件属主和集合创建者都为 root 时才继续检查当前属主与旧权限。
  if (rootOwnedRecord && stat.sem_perm.cuid == 0 &&
      shouldUpgradeNodeSharedPermissions(stat.sem_perm.uid, stat.sem_perm.mode)) {
    // 只改权限模式，沿用刚读取的属主和属组。
    stat.sem_perm.mode = kNodeSharedMode;
    // 更新失败向打开者报错，已确认的集合编号仍保留。
    if (semctl(id, 0, IPC_SET, Semun{.buf = &stat}) == -1) {
      return osError("upgrade semaphore permissions");
    }
  }
  // 返回通过身份检查的编号供后续申请和归还使用。
  return id;
}

}  // namespace

// 为节点限流器建立一个独立成员，目录锁覆盖文件创建到加入的全过程。
Result<std::shared_ptr<NodeSharedConcurrency>> NodeSharedConcurrency::open(const Path &directory) {
  // 按目录打开并在执行新程序时关闭，后续文件操作以此描述符为基准。
  FdWrapper dir(::open(directory.c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC));
  // 目录不可用时不能退到另一个计数域。
  if (!dir.valid()) {
    return osError("open directory");
  }
  // 串行化各句柄的加入和最后退出，防止刚验证的集合被删除。
  if (TEMP_FAILURE_RETRY(flock(dir, LOCK_EX)) == -1) {
    return osError("lock directory");
  }
  // 保存原始描述符，便于包装器移入返回对象后仍能解锁。
  int directoryFd = dir;
  // 无论哪一步返回都结束目录临界区。
  SCOPE_EXIT { flock(directoryFd, LOCK_UN); };
  // 拒绝跟随末级符号链接，非阻塞打开后再核实文件类型。
  constexpr int flags = O_RDWR | O_NONBLOCK | O_CLOEXEC | O_NOFOLLOW;
  // 排他创建可区分新文件与其他成员留下的登记文件。
  FdWrapper membership(openat(directoryFd, kFilename, flags | O_CREAT | O_EXCL, kNodeSharedMode));
  // 仅创建者立即修正新文件模式。
  if (membership.valid()) {
    // Joining users need write access even if the creator has a restrictive umask.
    // 消除创建掩码影响，失败时不继续加入。
    if (fchmod(membership, kNodeSharedMode) != 0) {
      return osError("chmod rendezvous file");
    }
  // 已存在时沿用原文件，保留其成员锁和身份记录。
  } else if (errno == EEXIST) {
    // Linux protected_regular can reject O_CREAT on another user's file in /dev/shm.
    // 去掉创建标志后按现有读写权限打开。
    membership = openat(directoryFd, kFilename, flags);
  }
  // 统一处理创建和重新打开失败。
  if (!membership.valid()) {
    return osError("open rendezvous file");
  }
  // 能立即取得排他锁说明没有其他成员持有共享锁。
  bool first = TEMP_FAILURE_RETRY(flock(membership, LOCK_EX | LOCK_NB)) == 0;
  // 只有锁竞争代表已有成员，其他错误不能据此推断成员状态。
  if (!first && errno != EWOULDBLOCK) {
    return osError("check active participants");
  }
  // 以下属性取自已打开的描述符，避免再次按路径查找。
  struct stat info {};
  // 取不到文件身份时无法安全核验登记信息。
  if (fstat(membership, &info) == -1) {
    return osError("stat rendezvous file");
  }
  // 根据是否独占决定能否补写被中断的首条记录。
  auto record = readRecord(membership, first, info);
  // 读写登记失败时不进入集合创建或恢复流程。
  RETURN_ON_ERROR(record);
  // 文件属主决定是否允许尝试升级对应集合的权限。
  auto id = openSet(membership, *record, first, info.st_uid == 0);
  // 集合身份或权限检查失败时由局部描述符退出成员锁。
  RETURN_ON_ERROR(id);
  // 验证完成后再迁移旧文件权限，失败时不交付句柄。
  if (shouldUpgradeNodeSharedPermissions(info.st_uid, info.st_mode) && fchmod(membership, kNodeSharedMode) != 0) {
    return osError("upgrade rendezvous permissions");
  }
  // 首位成员降为共享锁，后续成员也以共享锁登记存活。
  if (TEMP_FAILURE_RETRY(flock(membership, LOCK_SH)) == -1) {
    return osError("join semaphore set");
  }
  // 两个描述符随句柄保留，目录锁在本函数退出时释放。
  return std::shared_ptr<NodeSharedConcurrency>(new NodeSharedConcurrency(*id, std::move(dir), std::move(membership)));
}

// 绑定内核编号和打开进程，供正常退出与派生进程区分清理责任。
NodeSharedConcurrency::NodeSharedConcurrency(int semid, FdWrapper directory, FdWrapper membership)
    : semid_(semid),
      // 以创建句柄时的进程号为准判断后续操作是否合法。
      pid_(getpid()),
      // 保留同一目录以便退出时与其他打开者互斥。
      directory_(std::move(directory)),
      // 保持登记文件打开，使共享成员锁跨越请求生命周期。
      membership_(std::move(membership)) {}

// 尝试归还残留占用，并在没有其他成员时移除内核集合。
NodeSharedConcurrency::~NodeSharedConcurrency() {
  // fork inherits open file descriptions but does not inherit the parent's SEM_UNDO
  // ledger. Children open their own handle. Do not convert the inherited parent's lock.
  // 子进程只让成员包装器自然析构，不转换父进程持有的文件锁。
  if (getpid() != pid_) {
    return;
  }
  // 只补还这个句柄仍记账的名额，避免影响同进程其他句柄。
  if (auto held = held_.load(std::memory_order_relaxed); held != 0) {
    // 用相反增量抵消这些申请对应的内核撤销记录。
    sembuf release{0, static_cast<short>(held), SEM_UNDO | IPC_NOWAIT};
    // 析构不能返回错误，归还失败后仍继续尝试成员清理。
    if (TEMP_FAILURE_RETRY(semop(semid_, &release, 1)) == -1) {
      XLOGF(ERR, "RDMA concurrency failed to return outstanding permits, errno {}", errno);
    }
  }

  // 未能串行化退出时跳过显式删除，避免与新成员接入竞争。
  if (TEMP_FAILURE_RETRY(flock(directory_, LOCK_EX)) == -1) {
    XLOGF(ERR, "RDMA concurrency failed to lock directory for cleanup, errno {}", errno);
    return;
  }
  // Serialize departure with both attach and other departures, including when multiple
  // clients live in this process. The last clean closer removes the set. SIGKILL drops
  // membership locks and returns permits; the next opener reuses the journaled set.
  // 在目录锁内尝试把成员共享锁转为排他锁，仍有其他成员时跳过删除。
  if (TEMP_FAILURE_RETRY(flock(membership_, LOCK_EX | LOCK_NB)) == 0) {
    // 最后离开的用户未必有权删除集合，除已删除或编号失效外的错误都记日志。
    if (semctl(semid_, 0, IPC_RMID) == -1 && errno != EIDRM && errno != EINVAL) {
      XLOGF(ERR, "RDMA concurrency failed to remove semaphore set {}, errno {}", semid_, errno);
    }
  // 锁竞争是正常的非末位退出，只有其他错误需要报告。
  } else if (errno != EWOULDBLOCK) {
    XLOGF(ERR, "RDMA concurrency failed to check membership, errno {}", errno);
  }
  // Drop membership before unlocking the directory, so the next departing process
  // observes an accurate membership count. Do not unlink the rendezvous inode.
  // 先撤掉本句柄的成员身份，让下一位退出者看到准确状态。
  membership_.close();
  // 成员关系稳定后才允许下一次加入或离开。
  flock(directory_, LOCK_UN);
}

// 按调用者当前上限尝试占用一个跨进程名额，全程不等待空位。
Result<bool> NodeSharedConcurrency::tryAcquire(uint32_t callerLimit) {
  // 子进程没有继承父进程的撤销账目，必须重新打开句柄。
  if (getpid() != pid_) {
    return makeError(StatusCode::kInvalidArg, "RDMA concurrency handle inherited across fork");
  }
  // 零上限暂停新申请，排队协程退避后重读配置，已有名额不受影响。
  if (callerLimit == 0) {
    return false;
  }
  // 超出物理容量的配置按集合容量截断。
  auto limit = std::min<uint32_t>(callerLimit, kCapacity);
  // 空闲数至少为容量减上限加一，等价于当前在途数严格小于上限。
  short required = static_cast<short>(kCapacity - limit + 1);
  // Looking at (and restoring) 'required' free slots and then taking one is atomic.
  // Only the final decrement changes the process's undo ledger.
  // 先试扣所需空位，再原数还回，最后只实际扣一个并登记退出撤销。
  sembuf ops[] = {{0, static_cast<short>(-required), IPC_NOWAIT},
                  {0, required, IPC_NOWAIT},
                  {0, -1, SEM_UNDO | IPC_NOWAIT}};
  // 三步在一次内核操作中完成，竞争者不能插入检查与占用之间。
  if (TEMP_FAILURE_RETRY(semop(semid_, ops, std::size(ops))) == -1) {
    // 空位不足是可轮询的结果，不当作系统故障。
    if (errno == EAGAIN) {
      return false;
    }
    // 其他错误交给准入协程终止此次申请。
    return osError("acquire");
  }
  // 内核扣减成功后才增加本句柄可归还的数量。
  held_.fetch_add(1, std::memory_order_relaxed);
  // 外层复查期限和取消标记，过期就地归还，否则交给传输许可。
  return true;
}

// 先认领本句柄的一次归还权，再把空位交回内核。
Result<Void> NodeSharedConcurrency::release() {
  // 禁止派生进程代还父进程的名额。
  if (getpid() != pid_) {
    return makeError(StatusCode::kInvalidArg, "RDMA concurrency handle inherited across fork");
  }
  // 读取本地未归还数，后续比较交换会在竞争时刷新该值。
  uint32_t held = held_.load(std::memory_order_relaxed);
  // 多线程同时归还时，每轮都重新判断是否还有名额。
  do {
    // 没有对应占用时拒绝增加内核空闲数。
    if (held == 0) {
      return makeError(StatusCode::kInvalidArg, "RDMA concurrency handle has no permit to release");
    }
  // 只有成功减一的线程才能继续，失败则用新值重试。
  } while (!held_.compare_exchange_weak(held, held - 1, std::memory_order_relaxed));
  // 给第零项加一，同时抵消申请时的退出撤销量。
  sembuf op{0, 1, SEM_UNDO | IPC_NOWAIT};
  // 内核归还失败时实际空位没有增加。
  if (TEMP_FAILURE_RETRY(semop(semid_, &op, 1)) == -1) {
    // 恢复本句柄的未归还计数，后续归还或析构仍能处理该名额。
    held_.fetch_add(1, std::memory_order_relaxed);
    return osError("release");
  }
  // 本地和内核都已完成这次归还。
  return Void{};
}

}  // namespace hf3fs::net
