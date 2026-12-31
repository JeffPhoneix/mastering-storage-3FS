#include "common/net/NodeSharedRDMABandwidth.h"

#include <cmath>
#include <fcntl.h>
#include <folly/ScopeGuard.h>
#include <folly/lang/Bits.h>
#include <limits>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <time.h>

#include "common/net/NodeSharedPermissions.h"
#include "common/utils/TokenBucketRateLimiter.h"

namespace hf3fs::net {
namespace {

// The mapped ABI contains naturally aligned integers only. Linux's native lock-free
// atomic operations operate on the same physical word at any mapping address.
// 映射中的计数必须能用原生无锁原子指令跨进程访问。
static_assert(__atomic_always_lock_free(sizeof(uint64_t), nullptr));
// 用固定标识拒绝按当前布局读取其他版本的端口文件。
constexpr uint64_t kMagic = 0x3346534257303032;  // 3FSBW002

// 策略以两个整数保存，读者可以分别原子复制并复核版本。
struct Policy {
  // 实际补充速率以字节每秒表示，零表示不限制带宽。
  uint64_t rate;
  // 保存突发秒数的浮点位模式，避免在共享布局中直接操作浮点数。
  uint64_t burstBits;
  // 两个字段都相同才算同一策略，加入和热更新共用此判定。
  bool operator==(const Policy &) const = default;
};

// 启动时要求匹配，运行中加入允许跟随现行策略。
enum class JoinMode { RequireMatch, FollowPublished };

// 把本端线速和配置换算成可以跨成员比较的实际策略。
Result<Policy> makePolicy(uint64_t lineRate, double ratio, double burstSeconds) {
  // 比例必须在零到一之间，突发秒数必须有限、非负且不超过纳秒范围。
  if (!std::isfinite(ratio) || ratio < 0 || ratio > 1 || !std::isfinite(burstSeconds) || burstSeconds < 0 ||
      burstSeconds > static_cast<double>(std::numeric_limits<int64_t>::max()) / 1e9) {
    // 无效参数在取得成员身份或发布之前返回配置错误。
    return makeError(StatusCode::kInvalidConfig, "invalid shared RDMA bandwidth ratio or burst");
  }
  // 用较高精度做乘法，再截取每秒整数个字节。
  uint64_t rate = static_cast<uint64_t>(static_cast<long double>(lineRate) * ratio);
  // 正比例若换算成零会被误作不限速，因此拒绝未知或过低的速率。
  if (ratio > 0 && rate == 0) {
    return makeError(StatusCode::kInvalidConfig, "shared RDMA bandwidth requires a known positive port rate");
  }
  // 把正负零统一后保留秒数位模式，使相同的零窗口比较相等。
  return Policy{rate, folly::bit_cast<uint64_t>(burstSeconds == 0 ? 0.0 : burstSeconds)};
}

// 对目录或端口文件取得排他锁，序列化相应的初始化或更新操作。
Result<Void> lockFile(int fd) {
  // 被信号打断时继续等待同一把文件锁。
  while (flock(fd, LOCK_EX) != 0) {
    // 其他加锁失败不能继续访问需要串行修改的状态。
    if (errno != EINTR) {
      return MAKE_ERROR_F(StatusCode::kIOError, "lock shared RDMA bandwidth file: errno {}", errno);
    }
  }
  return Void{};
}

// The exclusive flock serializes joins and policy updates. Each participating open
// file description holds its own read lock, which the kernel also drops on exit.
// 构造首字节范围锁，用独立打开文件描述的寿命表示成员存活期。
struct flock membershipLock(short type) {
  // 零初始化使起始偏移为零并满足打开文件描述锁对进程号的要求。
  struct flock lock {};
  // 查询用写锁探测，加入用读锁，退出用解锁操作。
  lock.l_type = type;
  // 从文件头计算成员锁的位置。
  lock.l_whence = SEEK_SET;
  // 只锁首字节，各成员共享相同探测范围。
  lock.l_len = 1;
  return lock;
}

// 在排他文件锁内判断是否有其他打开者仍参与此端口策略。
Result<bool> hasOtherParticipants(int fd) {
  // 假设申请写锁，以检测与其他成员读锁的冲突。
  auto probe = membershipLock(F_WRLCK);
  // 只查询冲突而不改变当前描述符已持有的锁。
  if (fcntl(fd, F_OFD_GETLK, &probe) != 0) {
    return MAKE_ERROR_F(StatusCode::kIOError, "query shared RDMA bandwidth membership: errno {}", errno);
  }
  // 返回未锁定表示没有其他描述符阻挡，本句柄的读锁不会被计入。
  return probe.l_type != F_UNLCK;
}

// 切换本描述符的成员锁，独立于短期保护策略更新的排他锁。
Result<Void> setMembership(int fd, bool participating) {
  // 参与时持有可并存的读锁，退出时仅撤销自己的锁。
  auto lock = membershipLock(participating ? F_RDLCK : F_UNLCK);
  // 非阻塞更新失败时报告错误，调用者不能提前修改本地参与标记。
  if (fcntl(fd, F_OFD_SETLK, &lock) != 0) {
    return MAKE_ERROR_F(StatusCode::kIOError, "change shared RDMA bandwidth membership: errno {}", errno);
  }
  return Void{};
}

}  // namespace

// 每个端口文件映射一份状态，策略发布和流量扣费各有独立的同步方式。
struct NodeSharedRDMABandwidth::State {
  // 零值允许无人使用的新文件初始化，其他未知值拒绝接入。
  uint64_t magic;
  // 每次发布递增，低位决定当前可见的策略槽。
  uint64_t generation;
  // 写者填充另一槽，在发布前保留旧策略可读。
  Policy slots[2];
  // 单独对齐频繁竞争的理论到达时间，单位为单调时钟纳秒。
  alignas(64) uint64_t tat;

  // A single store publishes the complete inactive slot. If a writer dies before
  // publication, readers continue using the previous policy. The generation also
  // detects a second update that recycles the slot while a reader is copying it.
  // 无需取得文件锁即可读取同一代的速率和突发窗口。
  Policy policy() const {
    // 保存复制前的完整代号，区分连续两次切换回同一槽的情况。
    uint64_t before;
    // 先在本地拼好快照，只有版本稳定才交给预留逻辑。
    Policy copy;
    // 若复制期间发生发布，下一轮重新读取两个字段。
    do {
      // 以本轮开始时的代号选择可见策略。
      before = __atomic_load_n(&generation, __ATOMIC_SEQ_CST);
      // 偶数代使用首槽，奇数代使用次槽。
      const auto &slot = slots[before % 2];
      // 原子读出字节速率，允许写者在后续代复用此槽。
      copy.rate = __atomic_load_n(&slot.rate, __ATOMIC_SEQ_CST);
      // 读取同一槽的突发秒数位模式。
      copy.burstBits = __atomic_load_n(&slot.burstBits, __ATOMIC_SEQ_CST);
    // 必须复核完整代号，单看槽号无法发现槽被再次使用。
    } while (__atomic_load_n(&generation, __ATOMIC_SEQ_CST) != before);
    // 返回经过复核的策略副本，之后的发布不改变本次快照。
    return copy;
  }

  // 写者在文件排他锁下发布策略，不重置此前已扣费的时间。
  void publish(const Policy &policy) {
    // 计算下一代，由外层锁排除其他发布者。
    auto next = __atomic_load_n(&generation, __ATOMIC_SEQ_CST) + 1;
    // 复用当前代以外的槽，仍在复制旧代的读者会在复核代号时重读。
    auto &slot = slots[next % 2];
    // 先准备新的每秒字节预算。
    __atomic_store_n(&slot.rate, policy.rate, __ATOMIC_SEQ_CST);
    // 补齐同一版本的突发窗口。
    __atomic_store_n(&slot.burstBits, policy.burstBits, __ATOMIC_SEQ_CST);
    // 最后切换代号，让两个字段一起对新读者可见。
    __atomic_store_n(&generation, next, __ATOMIC_SEQ_CST);
  }

  // 在文件锁内决定拒绝、跟随或发布，并把是否匹配返回给端口状态机。
  Result<bool> join(int fd, const Policy &requested, bool hasParticipants, JoinMode mode) {
    // 比较的是换算后的实际速率和窗口，而非原始配置比例。
    bool differs = policy() != requested;
    // 仅有成员仍在使用的不同策略才构成冲突。
    bool conflict = differs && hasParticipants;
    // 严格加入不能静默采用别人的配置，报错前不改成员锁。
    if (conflict && mode == JoinMode::RequireMatch) {
      return makeError(StatusCode::kInvalidConfig, "shared RDMA bandwidth policy mismatch");
    }
    // 先登记成员，锁失败时不得改变当前发布值。
    RETURN_ON_ERROR(setMembership(fd, true));
    // 无活跃成员才能在加入时替换旧策略，保留已有带宽预留。
    if (differs && !hasParticipants) publish(requested);
    // 跟随冲突策略时返回假，调用者仍须记住已经加入。
    return !conflict;
  }
};

// 为具体设备端口建立映射，允许本地模式启动时只预备文件。
Result<std::unique_ptr<NodeSharedRDMABandwidth>> NodeSharedRDMABandwidth::open(const Path &directory,
                                                                               std::string_view deviceName,
                                                                               uint8_t portNum,
                                                                               uint64_t lineRateBytesPerSec,
                                                                               double ratio,
                                                                               double burstSeconds,
                                                                               bool participate) {
  // 设备名必须是非空单个路径分量且不含截断字符，端口从一开始编号。
  if (deviceName.empty() || deviceName.find('/') != std::string_view::npos ||
      deviceName.find('\0') != std::string_view::npos || portNum == 0) {
    return makeError(StatusCode::kInvalidConfig, "invalid RDMA device name or port number");
  }
  // 即使暂不参与也先校验按本端线速折算的策略。
  auto requested = makePolicy(lineRateBytesPerSec, ratio, burstSeconds);
  // 配置无效时避免创建共享文件。
  RETURN_ON_ERROR(requested);
  // 同名设备的不同端口分别计费，不依赖进程内设备编号。
  auto filename = fmt::format("hf3fs_rdma_bandwidth_{}_{}", deviceName, portNum);
  // 保留完整路径以便定位打开或初始化失败的文件。
  auto path = directory / filename;
  // Serialize creation and fchmod so a concurrent opener never sees the creator's umask.
  // 固定共享目录描述符供相对打开和创建期间加锁。
  FdWrapper dir(::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
  // 目录无法访问时把路径和系统错误交给启动逻辑。
  if (!dir.valid()) {
    return MAKE_ERROR_F(StatusCode::kIOError, "open shared RDMA bandwidth directory {}: errno {}", directory, errno);
  }
  // 持有目录锁直到文件已验证并完成必要的权限修正。
  RETURN_ON_ERROR(lockFile(dir));
  // 映射需要读写权限，同时拒绝跟随末级符号链接。
  constexpr int flags = O_RDWR | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC;
  // 排他创建用于确认本次是否负责修正创建掩码。
  FdWrapper fd(openat(dir, filename.c_str(), flags | O_CREAT | O_EXCL, kNodeSharedMode));
  // 新文件尚未对其他遵守目录锁的打开者开放。
  if (fd.valid()) {
    // 恢复跨用户共享所需的权限，失败则中止初始化。
    if (fchmod(fd, kNodeSharedMode) != 0) {
      return MAKE_ERROR_F(StatusCode::kIOError, "chmod shared RDMA bandwidth file {}: errno {}", path, errno);
    }
  // 打开已有文件时不截断，是否替换策略留到检查成员锁后决定。
  } else if (errno == EEXIST) {
    // /dev/shm is sticky. Open an existing participant's file using its normal access permissions.
    // 不带创建标志重新打开，按原文件的访问权限检查。
    fd = openat(dir, filename.c_str(), flags);
  }
  // 任何未取得有效描述符的路径都不能继续映射。
  if (!fd.valid()) {
    return MAKE_ERROR_F(StatusCode::kIOError, "open shared RDMA bandwidth file {}: errno {}", path, errno);
  }
  // 记下原始编号，包装器移动后仍可释放短期排他锁。
  const int rawFd = fd;
  // 在目录锁内再锁端口文件，排除已有句柄正在进行的策略切换。
  RETURN_ON_ERROR(lockFile(rawFd));
  // 函数返回即放开排他锁，长期成员读锁独立保留。
  SCOPE_EXIT { flock(rawFd, LOCK_UN); };

  // 在判断能否初始化空文件之前查询活跃成员。
  auto hasParticipants = hasOtherParticipants(fd);
  // 探测失败不能按无人参与处理。
  RETURN_ON_ERROR(hasParticipants);
  // 从同一文件描述符取得映射长度、类型和属主。
  struct stat info {};
  // 读取属性失败时避免猜测文件布局。
  if (fstat(fd, &info) != 0) {
    return MAKE_ERROR_F(StatusCode::kIOError, "stat shared RDMA bandwidth file {}: errno {}", path, errno);
  }
  // 已有文件必须恰好容纳一份状态，仅无人参与时允许空文件。
  bool validSize = info.st_size == sizeof(State) || (info.st_size == 0 && !*hasParticipants);
  // 拒绝特殊文件或异常长度，避免截断其他对象。
  if (!S_ISREG(info.st_mode) || !validSize) {
    return MAKE_ERROR_F(StatusCode::kInvalidConfig, "invalid shared RDMA bandwidth file {}", path);
  }
  // Reserve backing storage before first access through mmap. A sparse mapping on
  // a full tmpfs could otherwise SIGBUS when the initializer writes the header.
  // 只为尚未分配的空文件准备后备空间。
  if (info.st_size == 0) {
    // 预分配失败直接使用返回的错误号，避免首次写映射时才发现空间不足。
    if (auto error = posix_fallocate(fd, 0, sizeof(State))) {
      return MAKE_ERROR_F(StatusCode::kIOError, "allocate shared RDMA bandwidth file {}: errno {}", path, error);
    }
  }
  // 共享读写映射让不同进程对同一时间字段执行原子更新。
  auto *state = static_cast<State *>(mmap(nullptr, sizeof(State), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0));
  // 映射失败时描述符按作用域关闭，无需解除映射。
  if (state == MAP_FAILED) {
    return MAKE_ERROR_F(StatusCode::kIOError, "map shared RDMA bandwidth file {}: errno {}", path, errno);
  }
  // 在对象接管前的任何失败都由守卫撤销映射。
  auto unmap = folly::makeGuard([&] { munmap(state, sizeof(State)); });
  // 没有活跃成员且标识为零时才写入初始格式。
  if (!*hasParticipants && state->magic == 0) {
    // Zero-filled files start with an unlimited policy and no reservations.
    // 发布格式标识，零初始化的策略与预留时间保持不变。
    __atomic_store_n(&state->magic, kMagic, __ATOMIC_RELEASE);
  // 活跃文件缺少标识或版本未知时拒绝覆盖。
  } else if (state->magic != kMagic) {
    return MAKE_ERROR_F(StatusCode::kInvalidConfig, "unknown shared RDMA bandwidth file format {}", path);
  }
  // 仅迁移满足旧模式与属主要求的文件，失败时撤销本次映射。
  if (shouldUpgradeNodeSharedPermissions(info.st_uid, info.st_mode) && fchmod(fd, kNodeSharedMode) != 0) {
    return MAKE_ERROR_F(StatusCode::kIOError,
                        "upgrade shared RDMA bandwidth file {} permissions: errno {}",
                        path,
                        errno);
  }
  // 文件准备完毕后先放开目录锁，端口锁仍覆盖加入步骤。
  dir.close();
  // 本地模式只保留映射，不约束其他参与者的策略选择。
  if (participate) {
    // 启动即参与时严格比对策略，冲突错误附带端口文件路径。
    RETURN_ON_ERROR_MSG_WRAP(state->join(fd, *requested, *hasParticipants, JoinMode::RequireMatch),
                             "attach to {}",
                             path);
  }
  // 将描述符、映射和初始成员状态一起交给新对象。
  auto bucket = std::unique_ptr<NodeSharedRDMABandwidth>(
      new NodeSharedRDMABandwidth(std::move(fd), state, lineRateBytesPerSec, participate));
  // 转移成功后撤销临时清理，避免返回悬空映射。
  unmap.dismiss();
  // 调用者独占本地包装对象，共享的是文件中的状态。
  return bucket;
}

// 先解除本地映射，再由描述符析构释放成员锁。
NodeSharedRDMABandwidth::~NodeSharedRDMABandwidth() { munmap(state_, sizeof(State)); }

// 热切换只改变成员关系和必要的策略，保留映射供已选共享路径的请求使用。
Result<bool> NodeSharedRDMABandwidth::setParticipating(bool participate, double ratio, double burstSeconds) {
  // 先串行化同一句柄的切换和发布，再申请跨句柄文件锁。
  std::lock_guard guard(updateMutex_);
  // 已经休眠时再次退出无需访问共享文件。
  if (!participate && !participating_) return true;
  // 排除其他成员在探测和加入之间发布不同策略。
  RETURN_ON_ERROR(lockFile(fd_));
  // 成功或失败都释放本轮更新锁，不影响成员读锁。
  SCOPE_EXIT { flock(fd_, LOCK_UN); };
  // 退出不需要重新验证比例或突发窗口。
  if (!participate) {
    // 先让其他打开者能观察到本成员退出。
    RETURN_ON_ERROR(setMembership(fd_, false));
    // 内核解锁成功后才更新本地标记。
    participating_ = false;
    // 退出成功与当前策略是否匹配无关。
    return true;
  }
  // 用附着时保存的端口线速换算热加入请求。
  auto requested = makePolicy(lineRateBytesPerSec_, ratio, burstSeconds);
  // 无效配置不能改变已有成员关系。
  RETURN_ON_ERROR(requested);
  // 查询其他打开描述符是否仍约束发布值。
  auto hasParticipants = hasOtherParticipants(fd_);
  // 查询失败时保留本地原状态。
  RETURN_ON_ERROR(hasParticipants);
  // 自身已参与时也要保护现行策略，不能把重新加入当作首次发布。
  auto joined = state_->join(fd_, *requested, participating_ || *hasParticipants, JoinMode::FollowPublished);
  // 成员锁变更失败时不写入已参与标记。
  RETURN_ON_ERROR(joined);
  // 即使采用其他成员的策略，本句柄也已持有成员锁。
  participating_ = true;
  // 返回匹配情况让上层区分已配置和跟随两种状态。
  return *joined;
}

// 尝试在最长等待时间内为本次字节数预留端口带宽。
std::optional<Duration> NodeSharedRDMABandwidth::reserve(uint64_t bytes, Duration maxWait) const {
  // 一次预留只取一份策略快照，竞争失败后仍按这份速率和突发窗口重算等待时间。
  auto policy = state_->policy();
  // 空负载和不限速策略均无需推进虚拟时间。
  if (bytes == 0 || policy.rate == 0) {
    // 零等待表示立即通过，与未能预留的空结果不同。
    return Duration::zero();
  }
  // 所有进程以同一主机单调时钟衡量预留进度。
  struct timespec now {};
  // 取时失败时不能计算可靠的等待间隔。
  if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) {
    // 返回未预留，由准入层根据是否有期限决定重试。
    return std::nullopt;
  }
  // 将秒和余下纳秒合并到与共享时间字段相同的单位。
  uint64_t nanos = static_cast<uint64_t>(now.tv_sec) * 1'000'000'000 + now.tv_nsec;
  // 只等待新队尾超出突发窗口的部分，窗口至少抵扣本次字节数折算的纳秒数。
  return TokenBucketRateLimiter::reserveWithin(
      bytes,
      policy.rate,
      // 从整数位模式恢复参与突发预算计算的秒数。
      folly::bit_cast<double>(policy.burstBits),
      maxWait,
      nanos,
      // 以当前虚拟到达时间为首次尝试的基准。
      __atomic_load_n(&state_->tat, __ATOMIC_RELAXED),
      // 令牌桶通过回调提交新时间，竞争失败时用回填值重新核算。
      [&](uint64_t &tat, uint64_t next) {
        // 等待超限或队尾溢出时不会调用此处，交换成功后即使并发准入失败也不撤销预留。
        return __atomic_compare_exchange_n(&state_->tat, &tat, next, true, __ATOMIC_RELAXED, __ATOMIC_RELAXED);
      });
}

// 对已加入端口执行带旧值校验的策略更新，允许多个客户端重复应用同一变更。
Result<Void> NodeSharedRDMABandwidth::updatePolicy(double oldRatio,
                                                   double oldBurstSeconds,
                                                   double newRatio,
                                                   double newBurstSeconds) {
  // 把调用者上次接受的参数换算为预期旧值。
  auto oldPolicy = makePolicy(lineRateBytesPerSec_, oldRatio, oldBurstSeconds);
  // 不能构造比较基准时拒绝更新。
  RETURN_ON_ERROR(oldPolicy);
  // 按同一条端口线速计算期望发布的新值。
  auto newPolicy = makePolicy(lineRateBytesPerSec_, newRatio, newBurstSeconds);
  // 先排除非法新值，避免无效更新进入写临界区。
  RETURN_ON_ERROR(newPolicy);

  // 与同句柄退出操作互斥，使参与检查覆盖后续发布。
  std::lock_guard guard(updateMutex_);
  // 休眠映射不持成员锁，不能替活跃成员修改策略。
  if (!participating_) {
    return makeError(StatusCode::kInvalidConfig, "dormant shared RDMA bandwidth mapping cannot update policy");
  }
  // 跨进程串行执行读取、比较和发布。
  RETURN_ON_ERROR(lockFile(fd_));
  // 包括冲突早退在内，离开时都撤销排他锁。
  SCOPE_EXIT { flock(fd_, LOCK_UN); };
  // 在锁内读取最新发布值，不能沿用加锁前的观察。
  auto published = state_->policy();
  // 其他成员已完成相同变更时直接成功，避免无意义地递增代号。
  if (published != *newPolicy) {
    // 当前值既非目标也非预期旧值时拒绝覆盖并发变更。
    if (published != *oldPolicy) {
      return makeError(StatusCode::kInvalidConfig, "conflicting shared RDMA bandwidth policy update");
    }
    // 只有比较通过的写者才切换可见策略槽。
    state_->publish(*newPolicy);
  }
  // 新策略已经可见，原有时间预留无需重新计算。
  return Void{};
}

}  // namespace hf3fs::net
