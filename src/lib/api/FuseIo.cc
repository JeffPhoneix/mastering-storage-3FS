#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <fmt/format.h>
#include <folly/File.h>
#include <folly/ScopeGuard.h>
#include <folly/logging/xlog.h>
#include <iostream>
#include <map>
#include <mutex>
#include <numa.h>
#include <stdexcept>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include "common/logging/LogInit.h"
#include "common/utils/Duration.h"
#include "common/utils/Path.h"
#include "fuse/IoRing.h"
#include "lib/api/fuse.h"
#include "lib/api/hf3fs.h"
#include "lib/api/hf3fs_fuse_io.h"
#include "lib/common/Shm.h"

namespace {
// 让各个独立的 C 接口共用一次日志初始化。
bool tryInitHf3fs() {
  // 函数局部静态量串行化首次初始化，后续入口只读取结果。
  static auto inited = [] {
    // 从进程环境读取库的日志级别。
    auto v = getenv("HF3FS_FUSE_IO_LIB_LOG");
    // 环境变量缺失或为空时使用 WARN 作为初始日志级别。
    hf3fs::logging::tryInitOrDie(v && *v ? v : "WARN");
    // 初始化正常返回后记录完成，后续环境变化不会重新配置。
    return true;
  }();
  // 各入口只借此触发初始化，不按返回值分支。
  return inited;
}
}  // namespace

// 用进程内常驻的目录描述符维持各挂载上的注册者身份。
struct Hf3fsLibAliveness {
  // 保护路径查询、首次打开和写回，避免并发注册重复持有目录。
  std::mutex mtx;
  // 按传入的挂载路径保存目录 fd，单个缓冲区销毁时不移除。
  std::map<std::string, int> mountFds;
};

// 同一进程创建数据区、环和跨挂载共享时共用这张表。
static Hf3fsLibAliveness alive;

// Opening <mount>/3fs-virt/iovs is not fd bookkeeping. IovsNode::opendir()
// counts open handles per (pid, start time) and sweeps that pid's iov
// registrations when its last releasedir arrives. Holding this fd until the
// process exits therefore enrolls this process in the target mount's iov owner
// tracking, so the daemon drops the '.s' share registration when the process
// exits. Without it, an abruptly exiting sharer would leak the registration:
// the daemon would never learn that the pid is gone.
// fail closed: callers creating a share registration must enroll before creating
// it, so a failure to open the target dir leaves no registration behind. returns
// 0 if the dir was already opened, -errno otherwise.
// 打开目标注册目录，让守护进程能在最后一个目录句柄释放时清理登记。
static int rememberIovDir(const char *mount) {
  // 锁覆盖查表到保存 fd 的整个过程，提前返回也会释放。
  std::lock_guard lock(alive.mtx);
  // 按路径原文查找，别名路径可能分别打开目录。
  auto it = alive.mountFds.find(mount);
  // fork 后子进程若命中继承的缓存，就不会为自己再触发一次 opendir。
  if (it != alive.mountFds.end()) {
    // 此处只确认路径已缓存，未核对守护端记录的进程号和启动时间。
    return 0;
  }
  // 只接受目录并设置执行时关闭，避免替换进程映像后继续占用句柄。
  auto fd = open(fmt::format("{}/3fs-virt/iovs", mount).c_str(), O_DIRECTORY | O_CLOEXEC);
  // 打开失败时不缓存无效描述符，后续调用仍可重试。
  if (fd < 0) {
    // 在写日志前保存系统错误，供共享接口决定是否停止。
    auto err = errno;
    XLOGF(ERR, "failed to open iovs dir for mount {}, errno {}", mount, err);
    // 返回负错误码，普通创建路径可选择保留已经完成的登记。
    return -err;
  }
  // 保存成功打开的目录，保持到进程关闭该描述符。
  alive.mountFds[mount] = fd;
  XLOGF(INFO, "fd {} for mount {}", fd, mount);
  // 首次建立跟踪与复用已有目录都报告成功。
  return 0;
}

namespace {
// The usrbio registration protocol of a mount. A daemon that lists "fd-reg" in
// <mount>/3fs-virt/iovs/features takes registrations by file descriptor:
// "fd:<n>" names a memfd buffer, and an io ring adds ",<m>", its doorbell pipe,
// written to instead of posting the /dev/shm submit semaphore. The daemon opens
// both from this process through /proc, so neither side needs the other's
// /dev/shm. Other daemons, and processes with HF3FS_USRBIO_FD_REG=0, keep the
// /dev/shm protocol.
// 记录单个挂载的注册协议及所有按描述符注册的环共用的唤醒管道。
struct IovRegMode {
  // 默认按路径登记，首次探测确认支持后才改用描述符。
  bool byFd = false;
  // one doorbell pipe per process and mount. both ends stay open for the life of
  // the process: the daemon opens the read end at every ring registration, and
  // this reader keeps a write from raising SIGPIPE once the daemon lets go
  // 负值表示尚未建管道，创建后供守护进程从调用进程打开读端。
  int doorbellRead = -1;
  // 各环借用写端通知守护进程，销毁单个环时不关闭它。
  int doorbellWrite = -1;
};

// 协议探测、降级和管道创建共用此锁，避免读到只初始化了一端的状态。
std::mutex regModesMutex;
// 以挂载路径隔离能力缓存，某处降级不改变其他路径的协议。
std::map<std::string, IovRegMode> regModes;

// the mode of `mount`, probed on first use; called with regModesMutex held
// 调用方持锁取得缓存项，仅在首次插入该路径时访问虚拟特性链接。
IovRegMode &regModeLocked(const std::string &mount) {
  // 先放入按路径注册的默认项，探测失败仍有可用协议。
  auto [it, inserted] = regModes.try_emplace(mount);
  // 已缓存的结果包含运行中发生的降级，不能重新探测并覆盖它。
  if (!inserted) {
    // 返回表中对象的引用，便于持锁调用方更新管道或协议。
    return it->second;
  }

  // 区分主动禁用、读取失败和守护进程未声明支持的原因。
  std::string why;
  // 查询当前进程是否要求沿用共享文件路径。
  auto env = getenv("HF3FS_USRBIO_FD_REG");
  // 只有精确的字符串零会跳过能力探测。
  if (env && !strcmp(env, "0")) {
    // 保留默认协议并在首次日志中说明环境配置。
    why = "disabled by HF3FS_USRBIO_FD_REG=0";
  } else {
    // 为特性列表和结尾空字符预留固定空间。
    char features[256];
    // 读取虚拟符号链接本身，目标文本是逗号分隔的能力列表。
    auto n = readlink(fmt::format("{}/3fs-virt/iovs/features", mount).c_str(), features, sizeof(features) - 1);
    // 老守护进程缺少该入口或访问失败时都沿用路径注册。
    if (n < 0) {
      // 记录读取错误，后续同路径调用直接复用本次选择。
      why = fmt::format("not supported by the daemon ({})", strerror(errno));
    } else {
      // readlink 不附带终止符，补齐后才能安全用于字符串日志。
      features[n] = '\0';
      std::vector<std::string_view> list;
      // 先按逗号拆分，避免能力名称的子串被误认成完整标志。
      folly::split(',', std::string_view(features, n), list);
      // 仅找到独立的 fd-reg 项才允许向该挂载传递描述符。
      it->second.byFd = std::find(list.begin(), list.end(), "fd-reg") != list.end();
      // 成功读到列表仍可能未开启描述符协议。
      if (!it->second.byFd) {
        // 保留实际列表以区分能力缺失和读取失败。
        why = fmt::format("disabled by the daemon (features '{}')", features);
      }
    }
  }
  // one line per process and mount, telling which protocol the process uses
  XLOGF(INFO,
        "usrbio on '{}': registering buffers {}",
        mount,
        it->second.byFd ? std::string("by fd") : fmt::format("by /dev/shm path, fd registration {}", why));
  // 返回已完成首次探测的项，后续选择受显式降级影响。
  return it->second;
}

// 在锁内复制当前协议，让耗时的映射和注册在锁外执行。
bool regByFd(const char *mount) {
  // 与并发降级互斥，确保读取的是一次完整选择。
  std::lock_guard lock(regModesMutex);
  // 只带出布尔快照，不在解锁后继续访问缓存项。
  return regModeLocked(mount).byFd;
}

// the daemon of `mount` turned down an fd registration (EOPNOTSUPP), e.g. it
// cannot reach this process through /proc: use /dev/shm paths there from now on
// 将拒绝描述符注册的挂载切换到路径协议，what 标明触发降级的对象。
void fallBackToShmPath(const char *mount, std::string_view what) {
  // 串行修改该路径的协议，避免多个失败请求重复切换。
  std::lock_guard lock(regModesMutex);
  // 取得与初次能力探测相同的缓存项。
  auto &mode = regModeLocked(mount);
  // 其他线程可能已经降级，只在首次转换时记录警告。
  if (mode.byFd) {
    // 后续默认创建走文件路径，已建环仍持有原管道写端。
    mode.byFd = false;
    XLOGF(WARN,
          "usrbio on '{}': the daemon turned down fd registration of {}, registering by /dev/shm path from now on",
          mount,
          what);
  }
}

// the doorbell of `mount`: returns the read end to register and sets *write,
// or returns -errno
// 为环取得同一挂载共用的读写端，读端随注册传出，写端留给提交方。
int doorbellOf(const char *mount, int *write) {
  // 锁住首次创建和两端的发布，防止并发建环各自分配管道。
  std::lock_guard lock(regModesMutex);
  // 管道与挂载能力放在同一缓存项中，按路径复用。
  auto &mode = regModeLocked(mount);
  // 首个使用描述符的环负责创建管道，普通数据区不需要它。
  if (mode.doorbellRead < 0) {
    int p[2];
    // 采用非阻塞管道，待处理唤醒积压时提交线程无需等待空间。
    if (pipe2(p, O_CLOEXEC | O_NONBLOCK) < 0) {
      // 创建失败保持读端为负，下次建环可重新尝试。
      return -errno;
    }
    // 缓存守护进程将经由进程文件系统重新打开的读端。
    mode.doorbellRead = p[0];
    // 写端留在进程级缓存中供各环借用。
    mode.doorbellWrite = p[1];
  }
  // 输出写端给本地环句柄，后续提交只写一个字节。
  *write = mode.doorbellWrite;
  // 返回读端编号供注册链接编码，零也是有效描述符。
  return mode.doorbellRead;
}

// name of an iov or io ring registration under <mount>/3fs-virt/iovs
// 按 IovTable 解析规则把 UUID、分块及环属性编码到虚拟目录项名中。
std::string iovRegKey(const hf3fs::Uuid &id,
                      size_t block_size,
                      bool is_io_ring,
                      bool for_read,
                      int io_depth,
                      int timeout,
                      uint64_t flags) {
  // 名称与链接目标分工，前者描述用途，后者定位实际内存。
  return fmt::format("{}{}{}{}{}",
                     // 将 UUID 转成守护进程能从注册名首段解析的十六进制文本。
                     id.toHexString(),
                     // 块大小为零时省略分段后缀，由映射方按整区注册。
                     block_size ? fmt::format(".b{}", block_size) : std::string(),
                     // 仅环携带读写方向及有符号深度，普通数据区可同时服务读写。
                     is_io_ring ? fmt::format(".{}{}", for_read ? 'r' : 'w', io_depth) : std::string(),
                     // 即使超时为零也给环编码毫秒字段，以便销毁时重建同名路径。
                     is_io_ring ? fmt::format(".t{}", timeout) : std::string(),
                     // 非零标志按二进制输出，匹配守护进程的解析进制。
                     is_io_ring && flags != 0 ? fmt::format(".f{:b}", flags) : std::string());
}

// creates a memfd buffer and registers it by fd. returns 0, -EOPNOTSUPP when
// the daemon turns it down (the caller falls back to a /dev/shm path), or
// another -errno. sets *doorbell to the write end of an io ring's doorbell
// 创建固定长度的匿名共享映射，通过虚拟链接将描述符交给挂载端。
int iovcreateByFd(struct hf3fs_iov *iov,
                  const char *hf3fs_mount_point,
                  size_t size,
                  size_t block_size,
                  int numa,
                  bool is_io_ring,
                  bool for_read,
                  int io_depth,
                  int timeout,
                  uint64_t flags,
                  int *doorbell) {
  // 空映射或大于整个映射的注册块无法用于此协议。
  if (!size || block_size > size) {
    // 参数错误不触发共享文件回退。
    return -EINVAL;
  }
  // 以同一随机标识关联本地映射、注册名和后续请求。
  auto id = hf3fs::Uuid::random();
  // 允许后续封印文件长度，执行新程序时不继承此内存文件。
  int fd = memfd_create(fmt::format("hf3fs-iov-{}", id.toHexString()).c_str(), MFD_CLOEXEC | MFD_ALLOW_SEALING);
  // 创建失败时还没有映射或守护进程登记需要撤销。
  if (fd < 0) {
    // 保存系统错误以区分内核缺少支持和资源耗尽。
    auto err = errno;
    XLOGF(ERR, "memfd_create failed: {}", strerror(err));
    // 仅将缺少系统调用转换为协议不支持，其他错误交给调用方。
    return err == ENOSYS ? -EOPNOTSUPP : -err;
  }
  // 暂由局部对象持有 fd，后续任一早退都能关闭它。
  folly::File file(fd, true);
  // either side mapping a file that later shrank would fault on the lost pages
  // 先扩到所需字节数，再禁止增减长度及继续添加封印，保留共享写入能力。
  if (ftruncate(fd, size) < 0 || fcntl(fd, F_ADD_SEALS, F_SEAL_SHRINK | F_SEAL_GROW | F_SEAL_SEAL) < 0) {
    // 记下调整大小或添加封印中首先失败的操作所报错误。
    auto err = errno;
    XLOGF(ERR, "failed to size iov memfd to {} bytes: {}", size, strerror(err));
    // 文件尚未交给守护进程，退出时关闭即可。
    return -err;
  }
  // 建立双方可见的可读写映射，读结果和写入源数据都通过这些页传递。
  auto *buf = (uint8_t *)mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  // 映射失败时不能把无效地址交给 NUMA 或注册逻辑。
  if (buf == MAP_FAILED) {
    // 在诊断输出前保留映射失败原因。
    auto err = errno;
    XLOGF(ERR, "failed to map iov memfd of {} bytes: {}", size, strerror(err));
    // 报告映射错误并由局部文件对象回收描述符。
    return -err;
  }
  // 负节点表示沿用系统放置策略。
  if (numa >= 0) {
    // 按调用方指定节点为整个映射设置 NUMA 策略。
    numa_tonode_memory(buf, size, numa);
  }
  // 让 ShmBuf 接管映射，后续注册失败时由临时智能指针触发解除映射。
  auto shm = std::make_unique<hf3fs::lib::ShmBuf>(buf, size, block_size, id);

  // 链接目标给出本进程中的内存文件编号，守护进程按调用者身份打开它。
  auto target = fmt::format("fd:{}", fd);
  // 普通数据区不产生提交事件，写端初值表示没有管道。
  int doorbellWrite = -1;
  // 只有环需要额外登记唤醒源，数据注册不能附带管道。
  if (is_io_ring) {
    // 取得要传给守护进程的读端，同时为本地提交保留写端。
    auto doorbellRead = doorbellOf(hf3fs_mount_point, &doorbellWrite);
    // 读端为负时不能构造合法的环注册目标。
    if (doorbellRead < 0) {
      XLOGF(ERR, "failed to create the usrbio doorbell: {}", strerror(-doorbellRead));
      // 原样传播建管道的错误，局部映射与文件在返回时释放。
      return doorbellRead;
    }
    // 第二个描述符让守护进程把该环关联到唤醒管道。
    target += fmt::format(",{}", doorbellRead);
  }
  // 在指定挂载的虚拟目录下构造登记路径，属性编码与删除时一致。
  auto link = fmt::format("{}/3fs-virt/iovs/{}",
                          hf3fs_mount_point,
                          iovRegKey(id, block_size, is_io_ring, for_read, io_depth, timeout, flags));
  // 创建链接触发 IovsNode 映射内存并区分数据区与环，数据区的分段注册可在后台继续。
  if (symlink(target.c_str(), link.c_str()) < 0) {
    // 保存守护进程返回的错误，上层据此判断能否回退。
    auto err = errno;
    XLOGF(ERR, "failed to register iov '{}' to hf3fs '{}': {}", target, link, strerror(err));
    // 未向调用方交付句柄，离开作用域回收本地资源。
    return -err;
  }
  // a ring is never registered again; a data iov keeps its memfd for hf3fs_iovshare()
  // 环已由两侧映射，只有数据区以后可能还要向另一个挂载出示 fd。
  if (!is_io_ring) {
    // 将关闭责任从临时文件对象转给数据区，直至 ShmBuf 析构。
    shm->memfd = file.release();
  }
  // 保留真实用途，阻止将环内存作为普通数据区共享。
  shm->isIoRing = is_io_ring;

  // 公开此进程的地址，准备请求时据此求相对偏移。
  iov->base = buf;
  // 登记成功后才把映射对象移交给调用方持有的结构。
  iov->iovh = shm.release();
  // 保存原始 UUID 字节，供请求引用和注销时重建键名。
  memcpy(iov->id, id.data, sizeof(iov->id));
  // 记住本次注册所在挂载，路径长度已由公共入口检查。
  strcpy(iov->mount_point, hf3fs_mount_point);
  // 保存映射边界供后续请求校验。
  iov->size = size;
  // 保留调用方传入的零值，确保注销时同样省略块大小后缀。
  iov->block_size = block_size;
  // 记录创建时的节点选择，跨挂载借用时沿用该信息。
  iov->numa = numa;
  // 仅需要唤醒通道的调用方提供输出地址。
  if (doorbell) {
    // 将写端借给本地环，进程级缓存仍拥有管道。
    *doorbell = doorbellWrite;
  }
  // 至此已完成映射和虚拟登记，尚未提交任何数据请求。
  return 0;
}
}  // namespace

// 用文件描述符向 FUSE 查询魔数，供文件注册入口排除不匹配的文件系统。
bool hf3fs_is_hf3fs(int fd) {
  tryInitHf3fs();

  // 预置非匹配值，只有收到约定魔数才承认此文件。
  uint32_t magic = 0;

  // 让处理该 fd 的文件系统填写魔数，无需根据路径猜测挂载类型。
  auto res = ioctl(fd, hf3fs::lib::fuse::HF3FS_IOC_GET_MAGIC_NUM, &magic);
  // 查询未成功时，即使输出缓冲区有内容也不采用。
  if (res) {
    XLOGF(ERR, "hf3fs_is_hf3fs failed: res {}, errno {}", res, errno);
    // 将查询错误折叠为识别失败，注册入口据此返回 EBADF。
    return false;
  }

  // 与公开头文件中的常量比较，排除其他响应同一命令的文件系统。
  if (magic == HF3FS_SUPER_MAGIC) {
    // 魔数匹配后允许注册入口继续查 inode。
    return true;
  } else {
    XLOGF(ERR, "hf3fs_is_hf3fs failed: magic {}", magic);
    // 调用成功但魔数不同也拒绝登记。
    return false;
  }
}

// 从本进程可见的挂载信息中找出包含给定路径的注册根目录。
int hf3fs_extract_mount_point(char *hf3fs_mount_point, int size, const char *path) {
  tryInitHf3fs();

  // 读取是否允许跳过文件系统类型过滤的进程配置。
  auto s = getenv("HF3FS_FUSE_IO_DONT_CHECKFS_FOR_MP");
  // 只有显式设为 yes 才放宽类型限制，仍须找到虚拟目录。
  auto checkFs = !(s && !strcmp(s, "yes"));

  //  XLOGF(INFO, "check fs {}", checkFs);

  // 用有序集合去重，供后面从后向前查找嵌套挂载。
  std::set<boost::filesystem::path> mps;

  // 读取当前进程所在挂载命名空间的视图。
  auto fp = fopen("/proc/self/mountinfo", "r");
  // 这里把无法打开挂载信息视为致命错误，不走未匹配返回值。
  XLOGF_IF(FATAL, !fp, "cannot read system mount info");
  // 无论提前命中还是扫描结束，都关闭挂载信息流。
  SCOPE_EXIT { fclose(fp); };

  // 每轮从流中最多取一个固定缓冲区的文本。
  char line[4096];
  // 复用字段容器，下一轮拆分前清掉上一条记录。
  std::vector<std::string> parts;
  // 逐条收集候选根，扫描完再处理可能嵌套的路径。
  while (true) {
    // 读取下一段挂载记录，供字段位置检查。
    auto cp = fgets(line, sizeof(line), fp);
    // 到达文件末尾或读取失败时停止扩充候选集合。
    if (!cp) {
      // 保留此前已找到的挂载供下阶段匹配。
      break;
    }

    //    XLOGF(INFO, "line {}", line);

    // there are two kinds of mounts:
    // 1. directly mount the whole hf3fs
    // 2. mount some subdirectories separately
    // for case 1, we find the root of the fs directly in the mountinfo
    // for case 2, we find the parent of the 3fs-virt dir

    // 清空旧字段，避免本条记录的列号偏移。
    parts.clear();
    // 以空格分列并忽略空项，挂载点取第五列。
    folly::split(' ', line, parts, true);
    //    XLOGF(INFO, "line {} split into {}", line, parts.size());

    // 跳过字段不足的记录，避免把无效位置当作挂载点或类型。
    if (parts.size() < 10) {
      // 此记录不提供候选根，继续读下一条。
      continue;
    }

    // 从末尾定位文件系统类型，避开中间数量不固定的可选字段。
    if (checkFs && parts[parts.size() - 3] != "fuse.hf3fs") {
      // 启用类型检查时排除其他文件系统。
      continue;
    }

    // 按词法折叠冗余路径分量，再判断虚拟目录是否单独挂载。
    auto mp = boost::filesystem::path(parts[4]).lexically_normal();
    // 单独绑定虚拟目录时，接口所需的挂载前缀是其父路径。
    if (mp.filename() == "3fs-virt") {
      // 保存父目录，后续接口会自行追加虚拟目录名称。
      mps.insert(mp.parent_path());
    } else {
      try {
        // 对普通挂载点确认能从其下访问注册所需的虚拟目录。
        if (boost::filesystem::exists(mp / "3fs-virt")) {
          // 收录整个挂载根，重复出现的路径只保留一份。
          mps.insert(mp);
        }
      // 单个候选目录查询异常时跳过它，继续检查其他记录。
      } catch (const boost::filesystem::filesystem_error &) {
        // ignore
      }
    }
  }

  // std::vector<boost : fileystem::path> mpv(mps.begin(), mps.end());
  // std::sort(mpv.begin(), mpv.end(), [](const auto &a, const auto &b) { return a.size() > b.size(); });

  // 解析输入路径中的符号链接后再比较，解析异常不在上面的候选检查中捕获。
  auto rp = boost::filesystem::canonical(boost::filesystem::path(path)).lexically_normal();
  //  for (const auto &mp : mpv) {
  // 逆序遍历有序路径，同一前缀下较深的候选优先匹配。
  for (auto it = mps.crbegin(); it != mps.crend(); ++it) {
    // 引用当前候选以便逐分量比较并返回其原始字节长度。
    auto &mp = *it;
    XLOGF(DBG, "got hf3fs mount point {}", mp);
    // 按完整路径分量找首个差异，避免把同名前缀的兄弟目录当作子目录。
    auto [mpm, rpm] = std::mismatch(mp.begin(), mp.end(), rp.begin(), rp.end());
    // 候选分量全部耗尽说明它是输入路径本身或其祖先。
    if (mpm == mp.end()) {
      // 字符数必须严格小于容量，才能容纳结尾空字符。
      if ((int)mp.size() < size) {
        // 仅在完整放得下时写入，避免留下截断的挂载名。
        strcpy(hf3fs_mount_point, mp.c_str());
      }
      // 即使未写入也报告含终止符的长度，供调用方扩容。
      return mp.size() + 1;
    }
  }

  // 所有候选均不包含输入路径，返回约定的未匹配值。
  return -1;
}

// 统一创建数据区和环，按路径要求及挂载能力选择共享内存协议。
int hf3fs_iovcreate_general(struct hf3fs_iov *iov,
                            const char *hf3fs_mount_point,
                            size_t size,
                            size_t block_size,
                            int numa,
                            bool is_io_ring,
                            bool for_read,
                            int io_depth,
                            int timeout = 0,
                            uint64_t flags = 0,
                            const char *shm_path = nullptr,
                            int *doorbell = nullptr) {
  tryInitHf3fs();

  // 调用方必须提供接收映射及登记信息的结构。
  if (!iov) {
    // 无输出位置时直接失败，尚未分配共享内存。
    return -EINVAL;
  }

  // 创建前检查固定数组是否能保存路径及终止符。
  if (strlen(hf3fs_mount_point) >= sizeof(iov->mount_point)) {
    XLOGF(ERR, "mount point too long '{}'", hf3fs_mount_point);
    // 不截短路径，以免销毁时定位到其他挂载。
    return -EINVAL;
  }

  // 建环入口会传入接收管道写端的位置。
  if (doorbell) {
    // 先约定使用提交信号量，只有描述符方式成功建环才覆盖此值。
    *doorbell = -1;  // no doorbell: post the /dev/shm submit semaphore
  }
  // a caller-chosen shm_path asks for that file system, so it stays a path
  // 显式目录必须使用路径，否则优先采用该挂载已经协商的描述符协议。
  if (!shm_path && regByFd(hf3fs_mount_point)) {
    // 把大小、分段、节点和批次参数一起交给匿名映射注册流程。
    auto res = iovcreateByFd(iov,
                             hf3fs_mount_point,
                             size,
                             block_size,
                             numa,
                             is_io_ring,
                             for_read,
                             io_depth,
                             timeout,
                             flags,
                             doorbell);
    // 只有协议不支持才允许再次创建，参数及资源错误均到此为止。
    if (res != -EOPNOTSUPP) {
      // 已经登记成功才需要让挂载端跟踪本进程。
      if (res == 0) {
        // 跟踪失败只影响进程退出后的清扫，不撤销已交付的注册。
        rememberIovDir(hf3fs_mount_point);
      }
      // 原样返回成功或不可回退的错误，避免重复登记。
      return res;
    }
    // 本机缺少 memfd_create 或挂载端拒绝登记都可走到这里，本次及后续默认创建改走路径。
    fallBackToShmPath(hf3fs_mount_point, is_io_ring ? "an io ring" : "an iov");
  }

  // 无指定目录时使用 POSIX 共享内存名，否则按普通文件路径打开。
  bool use_shm_open = (shm_path == nullptr);
  // 保存创建方所需的名称，稍后另行生成守护进程可打开的路径。
  std::string p;
  // 根据打开方式决定是否把目录放入创建名称。
  if (use_shm_open) {
    // 为默认共享内存对象分配随机名称，与稍后注册用的 UUID 分开。
    p = fmt::format("/hf3fs-iov-{}", hf3fs::Uuid::random());
  } else {
    // 在指定目录内生成独立文件名，避免复用已有数据区。
    p = fmt::format("{}/hf3fs-iov-{}", shm_path, hf3fs::Uuid::random());
  }

  // 先由本函数管理映射对象，登记成功后才交给外层句柄。
  hf3fs::lib::ShmBuf *shm;
  try {
    // 创建并映射共享文件，按块数预分配槽位，实际的存储缓冲区注册由守护端执行。
    shm = new hf3fs::lib::ShmBuf(p,
                                 size,
                                 block_size,
                                 numa,
                                 // 保存创建用户及进程信息，供 ShmBuf 记录本地所有者。
                                 hf3fs::meta::Uid(getuid()),
                                 getpid(),
                                 getppid(),
                                 // 选择共享内存接口或普通文件接口创建底层对象。
                                 use_shm_open);
  // 这里只转换 runtime_error，块长超过总长时构造函数抛出的 invalid_argument 不在捕获范围内。
  } catch (const std::runtime_error &e) {
    XLOGF(ERR, "failed to create/map shm for iov {}", e.what());
    // 此时没有可供调用方销毁的句柄。
    return -EIO;
  }

  // 用成功标志区分临时持有和已移交给调用方的映射。
  bool succ = false;
  // 在执行后续注册前安排失败清理。
  SCOPE_EXIT {
    // 只有尚未移交映射时才回收，避免成功返回后地址失效。
    if (!succ) {
      // 析构本地 ShmBuf，解除本次建立的映射。
      delete shm;
    }
  };

  // 链接目标必须能由守护进程按文件路径打开。
  hf3fs::Path target;
  // POSIX 共享内存名需要对应到共享内存文件系统。
  if (use_shm_open) {
    // 拼出守护进程可见的共享文件位置。
    target = hf3fs::Path("/dev/shm") / p;
  } else {
    // 自定义目录创建的文件沿用创建时的路径。
    target = hf3fs::Path(p);
  }
  // 把注册属性写在虚拟目录项名中，与描述符协议使用同一套后缀。
  auto link = fmt::format("{}/3fs-virt/iovs/{}{}{}{}{}",
                          hf3fs_mount_point,
                          // 使用映射对象生成的标识，后续 SQE 通过它查找数据区。
                          shm->id.toHexString(),
                          // 非零块大小指导守护进程按段注册内存。
                          block_size ? fmt::format(".b{}", block_size) : std::string(),
                          // 环用方向字母和深度指定领取方式，数据区省略这段。
                          is_io_ring ? fmt::format(".{}{}", for_read ? 'r' : 'w', io_depth) : std::string(),
                          // 超时按毫秒写入环名，负深度时用于决定何时领取不足一批的请求。
                          is_io_ring ? fmt::format(".t{}", timeout) : std::string(),
                          // 只有带标志的环才追加二进制选项，注销时须完全复现。
                          is_io_ring && flags != 0 ? fmt::format(".f{:b}", flags) : std::string());
  // 通过符号链接请求 FUSE 打开映射，环还会被加入守护进程的环表。
  auto lres = symlink(target.c_str(), link.c_str());
  // 注册失败时保持未移交状态，由退出清理回收对象。
  if (lres < 0) {
    XLOGF(ERR, "failed to register iov '{}' to hf3fs '{}'", target, link);
    // 将系统错误以负值返回，调用方不能使用本次输出。
    return -errno;
  }
  // 环只需两侧已建立的映射，数据区仍可能被其他进程按名打开。
  if (is_io_ring) {
    // 尝试提前删除环的共享文件名，已经建立的两侧映射仍然有效。
    shm->maybeUnlinkShm();
  }
  // let hf3fs_iovshare() recognise that this handle belongs to an io ring and
  // refuse to share it as a data iov
  // 记录用途供共享入口拒绝将队列页当作数据页登记。
  shm->isIoRing = is_io_ring;

  // 发布本地映射起点，供数据偏移换算或构造环视图。
  iov->base = shm->bufStart;
  // 保存内部对象以便销毁时解除映射。
  iov->iovh = shm;
  // 将注册时采用的 UUID 复制到公开句柄中。
  memcpy(iov->id, shm->id.data, sizeof(iov->id));

  // 记下撤销登记时要访问的挂载前缀。
  strcpy(iov->mount_point, hf3fs_mount_point);
  // 数据请求的地址检查和环容量换算都依赖此字节数。
  iov->size = size;
  // 保存原始分块参数以便重新拼出相同的注册名。
  iov->block_size = block_size;
  // 共享视图需要继承创建者的节点信息。
  iov->numa = numa;

  // 撤销失败清理，后续映射生命周期由句柄控制。
  succ = true;

  // enroll this process in the mount's iov-owner tracking so the daemon sweeps
  // this process's registrations when it exits. a failure only costs that sweep,
  // so the registration stands and
  // rememberIovDir() has already logged the error.
  // 尝试建立退出清扫所需的目录引用，失败不改变本次创建结果。
  rememberIovDir(hf3fs_mount_point);

  // 数据区登记成功只表示守护端已受理，首笔访问仍可能等待对应块的注册句柄。
  return 0;
}

// 根据创建时的属性移除虚拟注册，再释放本进程持有的映射。
void hf3fs_iovdestroy_general(struct hf3fs_iov *iov,
                              bool is_io_ring,
                              bool for_read,
                              int io_depth,
                              int timeout = 0,
                              uint64_t flags = 0) {
  tryInitHf3fs();

  // 空结构指针没有可撤销的注册。
  if (!iov) {
    // 允许调用方在部分初始化的清理路径跳过空对象。
    return;
  }

  // 缺少内部对象时没有本地映射所有权，也不能据此删除虚拟登记。
  if (!iov->iovh) {  // not allocated by hf3fs_iovalloc(), cannot be freed by hf3fs_iovfree()
    // 对普通数据区报告误销毁，外部包装的环则允许仅释放环视图。
    if (!is_io_ring) {
      XLOGF(ERR, "cannot iovfree() an iov created by iovwrap()");
    }
    // 保留借用的底层内存，由原持有方管理。
    return;
  }

  hf3fs::Uuid id;
  // 从二进制字段恢复 UUID，避免将中间的零字节误作结尾。
  memcpy(id.data, iov->id, sizeof(id.data));

  // 逐项复现原注册名，方向、深度、超时和标志均来自建环时的记录。
  auto link = fmt::format("{}/3fs-virt/iovs/{}{}{}{}{}",
                          iov->mount_point,
                          id.toHexString(),
                          // 保留零块大小时省略后缀的约定，确保名称一致。
                          iov->block_size ? fmt::format(".b{}", iov->block_size) : std::string(),
                          // 普通数据区不会带有方向或批深度。
                          is_io_ring ? fmt::format(".{}{}", for_read ? 'r' : 'w', io_depth) : std::string(),
                          // 环名始终带超时，包括默认的零毫秒。
                          is_io_ring ? fmt::format(".t{}", timeout) : std::string(),
                          // 非零选项必须沿用创建时的二进制表示。
                          is_io_ring && flags != 0 ? fmt::format(".f{:b}", flags) : std::string());
  // iovopen 也沿用创建者的登记名，删除成功会使原 UUID 失去查找入口，失败仍继续本地释放。
  unlink(link.c_str());

  // 取回创建或打开阶段留下的映射对象。
  auto *shm = static_cast<hf3fs::lib::ShmBuf *>(iov->iovh);
  // 路径环已在创建后尝试删除文件名，普通数据区到销毁阶段才处理。
  if (!is_io_ring) {
    // 具名创建者才尝试删文件，iovopen 的映射和 memfd 映射均跳过这一步。
    shm->maybeUnlinkShm();
  }
  // 析构时释放映射并关闭为跨挂载共享保留的 memfd。
  delete (hf3fs::lib::ShmBuf *)iov->iovh;
  // 清空内部指针阻止重复释放，原 base 值已不能继续使用。
  iov->iovh = nullptr;
}

// 创建可供读环或写环引用的普通数据区。
int hf3fs_iovcreate(struct hf3fs_iov *iov, const char *hf3fs_mount_point, size_t size, size_t block_size, int numa) {
  tryInitHf3fs();

  // 关闭环模式后方向和深度不进入登记名，默认按挂载能力选择协议。
  return hf3fs_iovcreate_general(iov, hf3fs_mount_point, size, block_size, numa, false, true, 0);
}

// 在普通创建基础上允许调用方指定共享文件所在目录。
int hf3fs_iovcreate2(struct hf3fs_iov *iov,
                     const char *hf3fs_mount_point,
                     size_t size,
                     size_t block_size,
                     int numa,
                     const char *shm_path) {
  tryInitHf3fs();

  // 只要传入非空指针就绕过描述符协议，空字符串也会参与拼接文件名。
  return hf3fs_iovcreate_general(iov, hf3fs_mount_point, size, block_size, numa, false, true, 0, 0, 0, shm_path);
}

// 根据已有数据登记重新映射共享文件，不再创建第二个虚拟登记。
int hf3fs_iovopen(struct hf3fs_iov *iov,
                  const uint8_t id[16],
                  const char *hf3fs_mount_point,
                  size_t size,
                  size_t block_size,
                  int numa) {
  tryInitHf3fs();

  hf3fs::Uuid uuid;
  // 还原创建方给出的十六字节标识以重建目录项名。
  memcpy(uuid.data, id, sizeof(uuid.data));

  // 只查普通登记名，环和跨挂载共享项的后缀都不在查找键中。
  auto link = fmt::format("{}/3fs-virt/iovs/{}{}",
                          hf3fs_mount_point,
                          uuid.toHexString(),
                          // 调用方须沿用创建时的块大小，零值对应无后缀名称。
                          block_size ? fmt::format(".b{}", block_size) : std::string());
  // 只取短前缀即可辨别描述符协议，无需在此容纳完整路径。
  char target[16];
  // 先检查链接文本，避免把描述符编号当作本地文件名解析。
  auto n = readlink(link.c_str(), target, sizeof(target));
  // 至少读到三个字节才可判断是否为匿名映射。
  if (n >= 3 && !memcmp(target, "fd:", 3)) {
    XLOGF(ERR, "hf3fs_iovopen: iov '{}' is registered by fd and has no shm file to open", link);
    // 匿名映射没有可重新打开的共享文件，明确报告该方式不支持。
    return -EOPNOTSUPP;
  }
  // 对其他目标解析完整实路径，前缀读取失败时也由此步骤报告路径错误。
  auto shm_path_c = realpath(link.c_str(), nullptr);
  // 路径不存在或解析失败时尚未创建本地映射。
  if (!shm_path_c) {
    XLOGF(ERR, "hf3fs_iovopen realpath failed with errno {}", errno);
    // 返回路径解析的负错误码，保留原注册。
    return -errno;
  }
  // 先复制完整路径，让映射构造不依赖系统分配的缓冲区。
  auto shm_path = std::string(shm_path_c);
  // 释放由 realpath 分配的字符串。
  free(shm_path_c);

  hf3fs::lib::ShmBuf *shm;
  try {
    // 从文件起点按调用方给出的长度映射，沿用原标识且不取得文件所有权。
    shm = new hf3fs::lib::ShmBuf(shm_path, 0, size, block_size, uuid, false);
  // 对打开已有共享文件时的运行时错误做接口转换。
  } catch (const std::runtime_error &e) {
    XLOGF(ERR, "hf3fs_iovopen failed to map shm for iov {}", e.what());
    // 映射未建成时以通用输入输出错误返回。
    return -EIO;
  }

  // 等待公开字段全部填妥再交付本地映射。
  bool succ = false;
  // 安排在交付中断时释放新映射，不影响原创建者。
  SCOPE_EXIT {
    // 成功移交后由调用方负责释放，退出时跳过删除。
    if (!succ) {
      // 仅销毁这次打开得到的非所有者映射对象。
      delete shm;
    }
  };

  // 相同文件在不同进程可以有不同的映射起点。
  iov->base = shm->bufStart;
  // 保存本地映射管理对象，与仅包装地址的借用视图区分。
  iov->iovh = shm;
  // 保留原注册标识，使守护进程能识别后续请求。
  memcpy(iov->id, shm->id.data, sizeof(iov->id));

  // 保存调用方提供的挂载路径，此入口未另行检查数组容量。
  strcpy(iov->mount_point, hf3fs_mount_point);
  // 记录本次映射的可用字节范围。
  iov->size = size;
  // 保留查找原注册所用的块大小。
  iov->block_size = block_size;
  // 此处只记录节点参数，打开已有文件的构造路径不重新绑页。
  iov->numa = numa;

  // 映射已移交，退出保护不再删除它。
  succ = true;

  // 成功后可使用新基址和原 UUID 准备请求。
  return 0;
}

// 单独尝试移除共享文件名，保留虚拟登记和本地映射。
void hf3fs_iovunlink(struct hf3fs_iov *iov) {
  tryInitHf3fs();

  // a wrapped handle (hf3fs_iovwrap) and a shared handle (hf3fs_iovshare) both
  // have an empty iovh: they do not own the shm and must not unlink it
  // 空句柄和借用视图都没有可供操作的内部映射对象。
  if (!iov || !iov->iovh) {
    // 静默跳过，避免误删源数据区的共享文件。
    return;
  }

  // 由内部对象判断本地句柄是否拥有共享文件。
  auto *shm = static_cast<hf3fs::lib::ShmBuf *>(iov->iovh);
  // 具名创建者的 useShmOpen 固定为真，自定义目录也会尝试 shm_unlink，此处不报告删除结果。
  shm->maybeUnlinkShm();
}

// 释放普通数据区的本地资源及其对应的无环后缀登记。
void hf3fs_iovdestroy(struct hf3fs_iov *iov) {
  tryInitHf3fs();

  // 使用与普通创建相同的非环参数，避免构造环注册名。
  hf3fs_iovdestroy_general(iov, false, true, 0);
}

// 复用两端共同的布局公式，计入额外槽位、四个游标和完成信号量。
size_t hf3fs_ior_size(int entries) { return hf3fs::fuse::IoRing::bytesRequired(entries); }

// 为外部已登记的内存建立本地借用描述，不创建文件或虚拟链接。
int hf3fs_iovwrap(struct hf3fs_iov *iov,
                  void *buf,
                  const uint8_t id[16],
                  const char *hf3fs_mount_point,
                  size_t size,
                  size_t block_size,
                  int numa) {
  tryInitHf3fs();

  // 包装必须有接收借用描述的结构。
  if (!iov) {
    // 缺少输出结构时不能记录外部地址与注册标识。
    return -EINVAL;
  }

  // 检查挂载名及结尾空字符能否一并放入固定字段。
  if (strlen(hf3fs_mount_point) >= sizeof(iov->mount_point)) {
    XLOGF(ERR, "mount point too long '{}'", hf3fs_mount_point);
    // 路径过长时不改动调用方的结构。
    return -EINVAL;
  }

  // 用空内部指针标记借用关系，禁止按所有者释放或再次共享。
  iov->iovh = nullptr;

  // 直接引用外部地址，调用方须维持映射有效。
  iov->base = (uint8_t *)buf;
  // 原样复制外部登记标识，此处不向守护进程验证其存在性。
  memcpy(iov->id, id, sizeof(iov->id));

  // 记录该外部登记所属挂载，供后续接口识别。
  strcpy(iov->mount_point, hf3fs_mount_point);
  // 以调用方声明的长度作为本地请求边界。
  iov->size = size;
  // 保留与外部登记匹配的分段大小。
  iov->block_size = block_size;
  // 保存节点选择，负值也用来表示本次不重新绑定。
  iov->numa = numa;

  // 仅显式指定节点时才调整外部映射的内存策略。
  if (numa >= 0) {
    // 对传入地址的整个区间请求节点绑定，共享入口传负值跳过此步。
    numa_tonode_memory(buf, size, numa);
  }

  // 返回成功仅说明本地描述已填好。
  return 0;
}

namespace {
// name of an iov registration under <mount>/3fs-virt/iovs, without the mount
// prefix: <uuid>[.b<block_size>][.s]. the trailing '.s' marks a share
// registration created by hf3fs_iovshare(); the daemon only drops the link for
// those and never unlinks the owner's shm file.
// 构造普通数据区或借用登记的文件名，供共享和撤销共享共同使用。
std::string iovLinkName(const hf3fs::Uuid &id, size_t block_size, bool shared = false) {
  // 让两种登记沿用同一个 UUID 和分段约定。
  return fmt::format("{}{}{}",
                     id.toHexString(),
                     // 零值不生成块大小后缀，与原始创建协议一致。
                     block_size ? fmt::format(".b{}", block_size) : std::string(),
                     // 仅借用登记带共享标记，供守护进程退出清扫时区分所有者。
                     shared ? ".s" : "");
}

// st_dev of the directory that actually holds a mount's iov registrations.
// hf3fs_extract_mount_point() may return the local parent directory of a
// separately bind-mounted 3fs-virt, so the mount point's own device says nothing
// about which daemon serves it. <mount>/3fs-virt/iovs is the namespace the
// registration lands in, so it identifies the daemon. returns false when it
// cannot be stat'ed.
// 查询实际注册目录的设备号，识别指向同一守护进程的不同挂载路径。
bool iovsDirDevice(const char *mount, dev_t &dev) {
  struct stat st {};
  // 只检查虚拟目录，外层父目录可能位于另一个本地文件系统。
  if (::stat(fmt::format("{}/3fs-virt/iovs", mount).c_str(), &st) != 0) {
    XLOGF(DBG, "cannot stat iovs dir of hf3fs mount '{}', errno {}", mount, errno);
    // 设备号不可用时通知调用方退回路径判断。
    return false;
  }
  // 仅查询成功才写出设备号，防止两个失败结果被当成相同设备。
  dev = st.st_dev;
  // 调用方可将此值与另一端的有效设备号比较。
  return true;
}

}  // namespace

// 在另一挂载登记同一数据区，向调用方交付不拥有底层内存的视图。
int hf3fs_iovshare(struct hf3fs_iov *iov, const struct hf3fs_iov *src, const char *hf3fs_mount_point) {
  tryInitHf3fs();

  // 需要独立输出、有效源结构和非空目标路径才能定位共享双方。
  if (!iov || !src || !hf3fs_mount_point || !*hf3fs_mount_point) {
    // 缺少这些信息时不访问任何挂载。
    return -EINVAL;
  }
  // iov == src would overwrite the source handle while building the shared one,
  // destroying the caller's owner iov
  // 输出与源重叠会在包装时清空唯一的内部映射指针。
  if (iov == src) {
    XLOGF(ERR, "cannot share an iov to itself");
    // 保留源结构不变，要求另备输出空间。
    return -EINVAL;
  }
  // 在创建目标登记之前确认路径可完整写入借用句柄。
  if (strlen(hf3fs_mount_point) >= sizeof(iov->mount_point)) {
    XLOGF(ERR, "mount point too long '{}'", hf3fs_mount_point);
    // 路径过长时无需建立跟踪或回滚目标链接。
    return -EINVAL;
  }
  // 包装及共享句柄都缺少可供目标重新打开的内部文件信息。
  if (!src->iovh) {
    XLOGF(ERR, "cannot share an iov with no registered shm (wrapped iov)");
    // 拒绝从借用视图继续派生新的共享登记。
    return -EINVAL;
  }

  // 从源对象读取真实用途、UUID 和底层文件信息。
  auto *shm = static_cast<hf3fs::lib::ShmBuf *>(src->iovh);
  // 即使传入的是环内嵌的 iov，也不能把队列当作普通数据注册。
  if (shm->isIoRing) {
    XLOGF(ERR, "cannot share an io ring buffer");
    // 各挂载应独立建环，只共享请求指向的数据页。
    return -EINVAL;
  }
  // 逐字节比对公开标识和映射对象标识，避免以错误的键登记内存。
  if (memcmp(shm->id.data, src->id, sizeof(src->id)) != 0) {
    XLOGF(ERR, "iov id mismatch, refusing to share");
    // 标识不一致时停止，防止后续查表命中无关映射。
    return -EINVAL;
  }

  // self-share: sharing an iov back to its own mount would register a second
  // entry for the same shm in one daemon (the daemon indexes buffers by uuid, so
  // the second registration would overwrite the owner's entry). compare the path
  // first, then the iovs directories' device ids, so a differently spelled path
  // or a bind mount of the same daemon is rejected too; if either iovs dir
  // cannot be stat'ed, fall back to the path comparison.
  // 先用路径完全相等判断最直接的重复登记。
  bool sameMount = strcmp(hf3fs_mount_point, src->mount_point) == 0;
  // 路径不同仍可能通过绑定挂载指向同一注册表。
  if (!sameMount) {
    dev_t srcDev = 0;
    dev_t dstDev = 0;
    // 获取源端实际保存注册项的目录设备号。
    bool srcIovs = iovsDirDevice(src->mount_point, srcDev);
    // 独立查询目标端，任一查询失败都不能仅凭初值判同。
    bool dstIovs = iovsDirDevice(hf3fs_mount_point, dstDev);
    // 只有两次查询都成功且设备相同才认定为别名。
    sameMount = srcIovs && dstIovs && srcDev == dstDev;
  }
  // 同一守护进程按 UUID 索引，再注册会干扰源条目。
  if (sameMount) {
    XLOGF(ERR, "cannot share iov '{}' to its own mount '{}'", src->mount_point, hf3fs_mount_point);
    // 在创建共享链接前拒绝同挂载操作。
    return -EINVAL;
  }

  hf3fs::Uuid uuid;
  // 跨挂载保持标识不变，两个守护进程分别维护自己的 UUID 表。
  memcpy(uuid.data, src->id, sizeof(uuid.data));
  // a buffer registered by fd has no shm file: the target daemon must take fd registrations too
  // 依据源对象实际保留的 fd 决定共享方式，不能只看当前协议缓存。
  bool byFd = shm->memfd >= 0;
  // 匿名映射没有可替代的文件路径，目标必须也支持按描述符登记。
  if (byFd && !regByFd(hf3fs_mount_point)) {
    XLOGF(ERR,
          "cannot share iov to '{}': the buffer is registered by fd and that mount takes /dev/shm paths only "
          "(HF3FS_USRBIO_FD_REG=0 keeps usrbio buffers in /dev/shm)",
          hf3fs_mount_point);
    // 报告协议不兼容，源映射和已有请求仍可使用。
    return -EOPNOTSUPP;
  }
  // 选择源 memfd 编号或已有共享文件路径，避免复制数据页。
  auto shmPath = byFd ? hf3fs::Path(fmt::format("fd:{}", shm->memfd))
                      // 具名创建者的 useShmOpen 固定为真，自定义目录也走 /dev/shm 分支，这里未显式拒绝。
                      : (shm->useShmOpen ? (hf3fs::Path("/dev/shm") / shm->path) : shm->path);
  // 目标只增加带共享后缀的登记，不改变源挂载上的名称。
  auto link = fmt::format("{}/3fs-virt/iovs/{}", hf3fs_mount_point, iovLinkName(uuid, src->block_size, true));

  // enroll in the target mount's pid tracking *before* creating the
  // registration: a share link is only swept when this process exits if the
  // daemon knows the process as an owner of that iovs dir. if the open fails,
  // fail closed and create no registration at all.
  // 先持有目标目录，让守护进程能在共享进程退出时发现并清扫遗留登记。
  auto dirRes = rememberIovDir(hf3fs_mount_point);
  // 无法建立跟踪时必须停止，避免进程退出后遗留共享项。
  if (dirRes < 0) {
    // 返回打开目录的错误，此时还没有新增链接。
    return dirRes;
  }

  // roll back our own registration if the wrap below fails: a failed
  // hf3fs_iovshare() must not leave a '.s' link behind, or a retry would get
  // -EEXIST for a share that never worked.
  // 初始没有本次创建的登记，不能误删其他调用建立的同名项。
  bool linked = false;
  // 将登记和本地包装之间的失败清理绑定到作用域。
  SCOPE_EXIT {
    // 只有链接已创建且尚未成功交付时才尝试回滚。
    if (linked) {
      // 仅撤销目标端共享条目，不删除源文件。
      ::unlink(link.c_str());
    }
  };

  // 让目标 FUSE 打开同一底层对象并为该挂载注册数据页。
  if (symlink(shmPath.c_str(), link.c_str()) < 0) {
    // 保存登记失败原因，区分重复共享和协议拒绝。
    auto err = errno;
    // 同名项已存在时本次没有取得它的清理权。
    if (err == EEXIST) {  // keep the existing link: the caller learns it is already shared to this mount
      // only a pre-existing share registration produces -EEXIST; self-share and
      // same-daemon aliases are rejected with -EINVAL above
      XLOGF(ERR, "iov '{}' is already shared to hf3fs '{}'", shmPath, hf3fs_mount_point);
      // 向调用方明确报告冲突，不能把已有登记当作本次新建。
      return -EEXIST;
    }
    XLOGF(ERR, "failed to share iov '{}' to hf3fs '{}': {}", shmPath, link, strerror(err));
    // 目标拒绝描述符时，只能为以后的创建调整协议。
    if (byFd && err == EOPNOTSUPP) {
      // 记住目标挂载的降级状态，现有匿名数据区不能原地改为文件。
      fallBackToShmPath(hf3fs_mount_point, "a shared iov");
    }
    // 本次共享失败，未激活回滚，也未移交借用视图。
    return -err;
  }
  // 从此处到包装成功之间，提前返回都要尝试删除新链接。
  linked = true;

  // pass -1 instead of src->numa: the pages already belong to the owner, and
  // numa_tonode_memory() would walk the whole buffer (GBs in practice) just to
  // re-bind pages that are already on the right node. the shared handle only
  // inherits the owner's numa id after the wrap.
  // 沿用源基址、标识及大小，仅将借用句柄关联到目标挂载。
  auto res = hf3fs_iovwrap(iov,
                           src->base,
                           reinterpret_cast<const uint8_t *>(src->id),
                           hf3fs_mount_point,
                           src->size,
                           src->block_size,
                           // 用负节点跳过对现有共享页的重复绑定。
                           -1);
  // 目标端已登记但本地视图构造失败时仍须撤销登记。
  if (res < 0) {
    XLOGF(ERR, "failed to wrap shared iov for hf3fs '{}': {}", hf3fs_mount_point, res);
    // 保留包装错误并让退出保护尝试清除新条目。
    return res;  // SCOPE_EXIT drops the registration created above
  }
  // 交付成功后取消回滚，后续由调用方显式撤销共享。
  linked = false;
  // 补回源节点信息，无需再次遍历内存页。
  iov->numa = src->numa;

  XLOGF(INFO, "shared iov '{}' to hf3fs '{}' as '{}'", shmPath, hf3fs_mount_point, link);
  // 两个挂载现在可以各自通过独立的环引用这段数据。
  return 0;
}

// 按显式指定的目标路径撤销共享，允许用源句柄提供登记标识。
int hf3fs_iovunshare(struct hf3fs_iov *iov, const char *hf3fs_mount_point) {
  tryInitHf3fs();

  // 需要可读取标识的句柄和非空的目标挂载。
  if (!iov || !hf3fs_mount_point || !*hf3fs_mount_point) {
    // 参数不全时不尝试拼接或删除路径。
    return -EINVAL;
  }
  // 保持与共享入口相同的挂载名称长度限制。
  if (strlen(hf3fs_mount_point) >= sizeof(iov->mount_point)) {
    XLOGF(ERR, "mount point too long '{}'", hf3fs_mount_point);
    // 超长路径下不改变本地句柄。
    return -EINVAL;
  }

  // remove only the share registration '<uuid>[.b<size>].s'; the shm itself
  // belongs to the source iov and is left untouched. either the shared handle
  // returned by hf3fs_iovshare() or the source/owner iov (same uuid and block
  // size) may be passed. if the mount has no such registration, return -ENOENT:
  // the iov was never shared there, was already unshared, or is unrelated.
  hf3fs::Uuid uuid;
  // 源和借用视图的 UUID 相同，两者都能定位目标登记。
  memcpy(uuid.data, iov->id, sizeof(uuid.data));
  // 强制使用共享后缀，防止撤销同标识的普通登记。
  auto link = fmt::format("{}/3fs-virt/iovs/{}", hf3fs_mount_point, iovLinkName(uuid, iov->block_size, true));
  // 只按显式目标删除，不核对句柄中的挂载路径，传借用句柄时应指向它对应的目标。
  if (unlink(link.c_str()) < 0) {
    // 保留删除失败的具体错误，供调用方决定是否重试。
    auto err = errno;
    // 未曾共享和已被撤销都会表现为条目不存在。
    if (err == ENOENT) {
      XLOGF(ERR, "no share registration '{}' on '{}' (never shared or already unshared)", link, hf3fs_mount_point);
    // 其他失败单独输出系统原因，不能据此认定登记已删除。
    } else {
      XLOGF(ERR, "failed to unshare iov '{}' from hf3fs '{}': {}", link, hf3fs_mount_point, strerror(err));
    }
    // 所有失败分支都保持调用方传入的结构不变。
    return -err;
  }
  XLOGF(INFO, "removed share registration '{}' from hf3fs '{}'", link, hf3fs_mount_point);

  // clear the passed handle only when it is a shared/wrapped handle
  // (iovh == nullptr): it owns no shm, so unshare is its only cleanup and the
  // caller never needs hf3fs_iovdestroy() for it. an owner handle (iovh !=
  // nullptr, e.g. the source iov was passed instead of the shared one) must be
  // left intact: the caller keeps using it and destroys it with
  // hf3fs_iovdestroy().
  // 仅清空传入的借用视图，若传源句柄，调用方仍须自行停用此前取得的目标视图。
  if (!iov->iovh) {
    // 清除借用地址，后续准备请求会因缺少基址被拒绝。
    iov->base = nullptr;
    // 清掉旧注册标识，避免继续引用刚撤销的登记。
    memset(iov->id, 0, sizeof(iov->id));
    // 将原目标挂载名标为空字符串。
    iov->mount_point[0] = '\0';
    // 不再声明可用的映射范围。
    iov->size = 0;
    // 一并清除原登记的分段信息。
    iov->block_size = 0;
    // 恢复未指定 NUMA 节点的标记。
    iov->numa = -1;
  }
  // 目标共享已撤销，源映射的释放仍由源持有者负责。
  return 0;
}

// 集中保存本进程特有的环视图、批次进度和两类通知资源。
struct Hf3fsIorHandle {
  // 本地视图引用共享队列，底层映射由外层 iov 或外部调用方管理。
  std::unique_ptr<hf3fs::fuse::IoRing> ior;
  // 路径注册的环借此唤醒挂载端，与共享内存内的完成信号量分开。
  sem_t *submitSem;
  // 严格模式中已准备但尚未发布的条数，只由负责该批的线程更新。
  int submitted;
  // 首次绑定成功后缓存完成通知文件，随此句柄析构而关闭。
  folly::File pollFd;
  // write end of the mount's doorbell pipe for a ring registered by fd, which
  // has no submit semaphore; -1 otherwise
  // 借用挂载级管道写端，负值表示改用提交信号量。
  int doorbell = -1;
};

// tells the daemon to look at the rings: submitted IOs or freed CQ slots
// 提醒守护进程重新扫描环，既可报告新增请求也可报告完成队列腾出空间。
static inline void ringDoorbell(Hf3fsIorHandle &iorh) {
  // 按该环创建时保存的通道选择，后续协议降级不会切换已有环。
  if (iorh.doorbell >= 0) {
    // 字节本身不携带请求编号，实际工作由共享队列游标描述。
    char c = 0;
    // EAGAIN means the pipe is full of wakeups the daemon has yet to consume
    // 非阻塞写入不检查返回值，管道已满说明仍有唤醒等待消费。
    [[maybe_unused]] auto n = ::write(iorh.doorbell, &c, 1);
  } else {
    // 路径注册的环通过挂载级命名信号量提示扫描。
    sem_post(iorh.submitSem);
  }
}

// 读取挂载端公布的提交信号量名称，供没有管道的环使用。
static int cqeSem(sem_t *&sem, const char *hf3fs_mount_point) {
  tryInitHf3fs();

  // 所有路径注册的环都从同一个虚拟入口取得提交信号量名，旧优先级不参与选择。
  auto link = fmt::format("{}/3fs-virt/iovs/submit-ios", hf3fs_mount_point);
  // 预留零初始化的尾部空间，供后续按路径解析链接目标。
  std::vector<char> target(256);

  // 当前实现只接受一次读取就能完整容纳的名称。
  while (true) {
    // 获取虚拟链接指向的共享信号量文件路径。
    auto lres = readlink(link.c_str(), target.data(), target.size());
    // 读取失败时还没有可供提交使用的信号量。
    if (lres < 0) {
      // 传播系统错误，让建环入口撤销此前的环登记。
      return -errno;
    // 读满缓冲区意味着可能被截断，也没有预留字符串结尾。
    } else if (lres >= (ssize_t)target.size()) {
      XLOGF(ERR, "hf3fs reports strange link target for submit sem");
      // target.resize(target.size() * 2);
      // continue;
      // 拒绝无法确认完整性的目标，不用截断名称打开信号量。
      return -EIO;
    } else {
      // 目标长度合适，结束读取并校验目录结构。
      break;
    }
  }

  // 先消去多余路径分量再验证共享内存目录前缀。
  auto semPath = hf3fs::Path(target).lexically_normal();
  // 只接受约定目录下的命名信号量文件。
  static const auto devShm = hf3fs::Path("/dev/shm");

  // 逐分量比较目录，第二个迭代器指向尚未匹配的目标部分。
  auto [sm, pm] = std::mismatch(devShm.begin(), devShm.end(), semPath.begin(), semPath.end());
  // 复制位置做层级检查，保留原位置供提取文件名。
  auto it = pm;
  // 要求前缀完整、恰有一个下级文件且文件名在 sem. 后还有实际名称。
  if (sm != devShm.end() || it == semPath.end() || ++it != semPath.end() || pm->native().size() <= 4 ||
      pm->native().substr(0, 4) != "sem.") {
    XLOGF(ERR, "invalid submit sem name from hf3fs '{}'", semPath);
    // 结构不符时按协议错误退出，防止使用无关的命名对象。
    return -EIO;
  }

  // 去掉文件系统中的 sem. 前缀并补上 POSIX 信号量名称的起始斜杠。
  auto semName = std::string("/") + (pm->c_str() + 4);
  XLOGF(DBG, "sem name from hf3fs '{}'", semName);
  // 仅打开守护进程已创建的信号量，客户端不自行创建替代对象。
  sem = sem_open(semName.c_str(), 0);
  // 若未取得可用指针，环不能通过路径协议通知守护进程。
  if (!sem) {
    // 向包装流程返回打开失败原因。
    return -errno;
  }

  // 输出引用现已保存提交所需的信号量。
  return 0;
}

// `doorbell` >= 0 for a ring registered by fd, otherwise the ring posts the
// mount's /dev/shm submit semaphore
// 在已登记的队列页上构造客户端视图，并确定提交时使用的通知通道。
static int iorwrapImpl(struct hf3fs_ior *ior,
                       void *buf,
                       const char *hf3fs_mount_point,
                       size_t size,
                       bool for_read,
                       int io_depth,
                       int priority,
                       int timeout,
                       uint64_t flags,
                       int doorbell) {
  // 拒绝空输出、空映射、无挂载、容不下一个可用槽的布局或负超时。
  if (!ior || !buf || !hf3fs_mount_point || !*hf3fs_mount_point || !hf3fs::fuse::IoRing::ioRingEntries(size) ||
      timeout < 0) {
    // 校验失败时尚未建立本地视图，底层登记由创建方处理。
    return -EINVAL;
  }

  // 先由局部智能指针管理环句柄，后续失败无需向调用方交付半成品。
  auto iorh = std::make_unique<Hf3fsIorHandle>(
      // 根据共享布局定位游标、参数区和两条队列，并初始化本进程的空槽表。
      Hf3fsIorHandle{std::make_unique<hf3fs::fuse::IoRing>(
                         // 本地视图不另持 ShmBuf 引用，映射须由外层维持。
                         std::shared_ptr<hf3fs::lib::ShmBuf>{},
                         "",
                         // 以进程有效用户和组填写本地环的身份信息。
                         hf3fs::meta::UserInfo{hf3fs::meta::Uid{geteuid()}, hf3fs::meta::Gid{getegid()}, ""},
                         for_read,
                         // 从给定首地址按双方约定的布局解释共享字节。
                         (uint8_t *)buf,
                         size,
                         io_depth,
                         // 将接口毫秒值换成内部纳秒时长，保持与挂载端解析一致。
                         hf3fs::Duration(std::chrono::nanoseconds((uint64_t)timeout * 1000000)),
                         flags,
                         // 客户端不重复初始化守护进程已在共享页中建立的完成信号量。
                         false),
                     // 提交信号量初始为空，只有路径方式才需另行打开。
                     nullptr,
                     // 尚未准备任何严格批次条目。
                     0,
                     // 轮询文件在调用方首次请求通知时再打开。
                     {},
                     // 记录这次登记实际选择的管道写端或负值。
                     doorbell});
  // 复制前确认外层环描述能够容纳完整挂载名。
  if (strlen(hf3fs_mount_point) >= sizeof(ior->mount_point)) {
    XLOGF(ERR, "mount point too long '{}'", hf3fs_mount_point);
    // 返回时局部环对象自行释放，调用方仍负责底层映射。
    return -EINVAL;
  }

  // 没有管道的环必须找到挂载端的提交信号量。
  if (doorbell < 0) {
    // 从虚拟目录读取并打开已有信号量，保存到本地句柄中。
    auto res = cqeSem(iorh->submitSem, hf3fs_mount_point);
    // 通知通道打开失败时不能把环交给提交方。
    if (res < 0) {
      // 透传错误，创建路径会继续回滚映射登记。
      return res;
    }
  }

  // 仅在本地视图和通知通道都就绪后交出句柄。
  ior->iorh = iorh.release();

  // 记录后续打开完成通知文件所需的挂载路径。
  strcpy(ior->mount_point, hf3fs_mount_point);
  // 准备请求时用环方向拒绝混入反向操作。
  ior->for_read = for_read;
  // 保留原有符号的深度，销毁时据此重建注册键。
  ior->io_depth = io_depth;
  // 保存旧接口参数以兼容调用方，不参与当前调度。
  ior->priority = priority;
  // 保留毫秒原值，避免注销时从内部时长反向换算。
  ior->timeout = timeout;
  // 保存创建时的完整标志位供撤销登记使用。
  ior->flags = flags;
  // 外部包装也需提供映射字节数，才能查询可用条数。
  ior->iov.size = size;
  // 此时调用方可以准备请求，尚未申请轮询文件。
  return 0;
}

// 为外部已按路径登记的环创建视图，调用方负责保持共享页可用。
int hf3fs_iorwrap(struct hf3fs_ior *ior,
                  void *buf,
                  const char *hf3fs_mount_point,
                  size_t size,
                  bool for_read,
                  int io_depth,
                  int priority,
                  int timeout,
                  uint64_t flags) {
  tryInitHf3fs();
  // the caller registered the ring itself, by path: it posts the submit semaphore
  // 包装只写内嵌 iov 的 size，借用方应预先置空 iovh，需轮询时还须填入已登记的环 UUID。
  return iorwrapImpl(ior, buf, hf3fs_mount_point, size, for_read, io_depth, priority, timeout, flags, -1);
}

// 将建环分成共享映射登记和客户端包装两步，第二步失败时撤销第一步。
static int iorcreateImpl(struct hf3fs_ior *ior,
                         const char *hf3fs_mount_point,
                         int entries,
                         bool for_read,
                         int io_depth,
                         int priority,
                         int timeout,
                         int numa,
                         uint64_t flags) {
  // 把期望的可用条数转换成双方一致的共享布局大小。
  auto iov_size = hf3fs_ior_size(entries);
  // 默认没有管道，由实际采用的注册方式回填。
  int doorbell = -1;
  // 将队列映射直接登记到外层环内嵌的 iov 中。
  auto res = hf3fs_iovcreate_general(&ior->iov,
                                     hf3fs_mount_point,
                                     iov_size,
                                     // 环内存无需按数据缓冲区分段注册。
                                     0,
                                     numa,
                                     // 打开环模式，使守护进程按方向及批次属性建立消费端。
                                     true,
                                     for_read,
                                     io_depth,
                                     timeout,
                                     flags,
                                     // 不指定文件目录，允许按挂载能力选择匿名映射。
                                     nullptr,
                                     // 接收本次登记实际使用的通知写端。
                                     &doorbell);
  // 登记阶段失败时尚未创建本地环视图。
  if (res < 0) {
    XLOGF(ERR, "ioring create failed: hf3fs_iovcreate_general failed {}", res);
    // 保留创建或登记错误，避免再按未初始化的基址包装。
    return res;
  }

  // 在刚登记的同一地址范围上建立客户端视图，沿用同一组调度参数。
  res = iorwrapImpl(ior,
                    ior->iov.base,
                    hf3fs_mount_point,
                    ior->iov.size,
                    for_read,
                    io_depth,
                    priority,
                    timeout,
                    flags,
                    // 将登记阶段选定的通道交给包装阶段，防止两端唤醒方式不一致。
                    doorbell);
  // 即使客户端包装失败，守护进程也可能已经登记这个环。
  if (res < 0) {
    // 按原属性尝试撤销登记，unlink 失败也会释放本地映射，返回值仍取包装错误。
    hf3fs_iovdestroy_general(&ior->iov, true, for_read, io_depth, timeout, flags);
    XLOGF(ERR, "ioring create failed: hf3fs_iorwrap failed {}", res);
    // 返回触发清理的包装错误。
    return res;
  }

  // 两端已共享同一队列布局，后续由销毁接口统一清理。
  return 0;
}

// 保留最初只接受方向、深度和节点的建环入口。
int hf3fs_iorcreate(struct hf3fs_ior *ior,
                    const char *hf3fs_mount_point,
                    int entries,
                    bool for_read,
                    int io_depth,
                    int numa) {
  // 用零填补旧版未提供的优先级，再沿兼容入口创建。
  return hf3fs_iorcreate2(ior, hf3fs_mount_point, entries, for_read, io_depth, 0, numa);
}

// 接收历史优先级参数并沿用默认的凑批等待策略。
int hf3fs_iorcreate2(struct hf3fs_ior *ior,
                     const char *hf3fs_mount_point,
                     int entries,
                     bool for_read,
                     int io_depth,
                     int priority,
                     int numa) {
  // 将超时设为零，负深度环无需等待凑满上限。
  return hf3fs_iorcreate3(ior, hf3fs_mount_point, entries, for_read, io_depth, priority, 0, numa);
}

// 兼容同时提供旧优先级和毫秒超时的调用方。
int hf3fs_iorcreate3(struct hf3fs_ior *ior,
                     const char *hf3fs_mount_point,
                     int entries,
                     bool for_read,
                     int io_depth,
                     int priority,
                     int timeout,
                     int numa) {
  tryInitHf3fs();

  // 检查输出和挂载路径，避免负毫秒值被转成无符号时长。
  if (!ior || !hf3fs_mount_point || !*hf3fs_mount_point || timeout < 0) {
    // 参数不合法时尚未申请共享页。
    return -EINVAL;
  }

  // 该版本没有标志参数，默认使用普通发布方式。
  return iorcreateImpl(ior, hf3fs_mount_point, entries, for_read, io_depth, priority, timeout, numa, 0);
}

// 创建可显式指定批次及读策略标志的环，供高层读写封装使用。
int hf3fs_iorcreate4(struct hf3fs_ior *ior,
                     const char *hf3fs_mount_point,
                     int entries,
                     bool for_read,
                     int io_depth,
                     int timeout,
                     int numa,
                     uint64_t flags) {
  tryInitHf3fs();

  // 要求有效环结构、非空挂载名和非负的凑批超时。
  if (!ior || !hf3fs_mount_point || !*hf3fs_mount_point || timeout < 0) {
    // 不把无效参数编码进注册路径。
    return -EINVAL;
  }

  // 旧优先级固定为零，深度、超时和标志原样传给两端。
  return iorcreateImpl(ior, hf3fs_mount_point, entries, for_read, io_depth, 0, timeout, numa, flags);
}

// 以每次显式提交为批次边界，调用方无需指定凑批深度和超时。
int hf3fs_iorcreate5(struct hf3fs_ior *ior,
                     const char *hf3fs_mount_point,
                     int entries,
                     bool for_read,
                     int numa,
                     uint64_t flags) {
  tryInitHf3fs();
  // 强制开启严格批次，同时保留调用方指定的其他读策略。
  flags |= HF3FS_IOR_STRICT_BATCH;

  // 仍需提供可写的环结构和能定位注册目录的挂载路径。
  if (!ior || !hf3fs_mount_point || !*hf3fs_mount_point) {
    // 缺失必要信息时不进行任何登记。
    return -EINVAL;
  }

  // 深度、优先级和超时全部置零，由提交标记决定领取边界。
  return iorcreateImpl(ior, hf3fs_mount_point, entries, for_read, 0, 0, 0, numa, flags);
}

// 调用方停止访问并收完结果后，撤销环登记并释放进程内视图。
void hf3fs_iordestroy(struct hf3fs_ior *ior) {
  tryInitHf3fs();

  // 清理尚未分配的环时允许传入空指针。
  if (!ior) {
    // 无外层结构就没有可定位的资源。
    return;
  }

  // 先按建环属性尝试移除注册并释放自建映射，外部借用映射会跳过释放。
  hf3fs_iovdestroy_general(&ior->iov, true, ior->for_read, ior->io_depth, ior->timeout, ior->flags);

  // 只在本地环句柄仍存在时执行析构。
  if (ior->iorh) {
    // 析构关闭轮询文件，挂载级管道留在进程缓存中，路径环的 submitSem 在这里没有配对的 sem_close。
    delete (Hf3fsIorHandle *)ior->iorh;
    // 清除已释放的指针，让后续准备和等待接口能拒绝失效的环。
    ior->iorh = nullptr;
  }
}

// 用一份共享记录把原始 fd 和可选副本映射到登记时的 inode 及打开方式。
struct Hf3fsRegisteredFd {
  // 固化本次注册取得的文件身份，准备请求时无需再次按路径查询。
  Hf3fsRegisteredFd(int f, int df, hf3fs::meta::InodeId i, int s)
      : fd(f),
        dupfd(df),
        iid(i),
        status(s) {}
  // 直到注册表和并发读取者都释放引用后才回收库持有的副本。
  ~Hf3fsRegisteredFd() {
    // 默认模式没有复制文件，原始描述符始终由调用方关闭。
    if (dupfd >= 0) {
      // 关闭库创建的副本，结束它对打开文件的额外引用。
      close(dupfd);
    }
  }

  // 调用方原始文件号，也是注销时应使用的索引。
  int fd;
  // 库保留的第二个文件号，负值表示没有复制。
  int dupfd;
  // 登记时读取的 inode 编号，准备请求时写入共享参数区。
  hf3fs::meta::InodeId iid;
  // 缓存 F_GETFL 结果，准备时按访问模式检查读写方向。
  int status;
};

// 读取进程文件描述符数量硬限制，决定注册表一次分配多少槽。
static int noFiles() {
  // 注册表在静态初始化阶段建好，此处也会触发日志初始化。
  tryInitHf3fs();

  struct rlimit lim;
  // 同时读取软硬限制，下面使用允许上调到的最大值。
  auto ret = getrlimit(RLIMIT_NOFILE, &lim);
  // 无法取得上限时没有采用备用容量的分支。
  if (ret < 0) {
    // 注册表初始化将因致命日志终止，无法从普通注册接口返回错误。
    XLOGF(FATAL, "cannot get limit of numer of open files");
  }

  // 以硬限制为表长，后续按描述符数值直接寻址。
  return lim.rlim_max;
}

// 每个表项可原子发布共享指针，注销时已读取记录的线程仍能保有快照。
using Hf3fsRegisteredFds = std::vector<folly::atomic_shared_ptr<Hf3fsRegisteredFd>>;
// 进程内各环共用同一张表，注册无需逐环重复进行。
static Hf3fsRegisteredFds regfds(noFiles());

// 仅为失败诊断解析文件号对应的路径，实际请求依赖注册时取得的 inode。
std::string get_path_from_fd(int fd) {
  char linkPath[64];
  // 构造当前进程的描述符链接名，避免依赖调用方保留原路径。
  std::snprintf(linkPath, sizeof(linkPath), "/proc/self/fd/%d", fd);

  // 预留路径缓冲区及字符串结尾空间。
  std::array<char, PATH_MAX> buf{};

  // 读取内核公布的链接目标，末尾留一个字节写终止符。
  ssize_t len = ::readlink(linkPath, buf.data(), buf.size() - 1);
  // 文件可能已经关闭，诊断路径也可能无法获得。
  if (len == -1) {
    std::cerr << "readlink failed for fd " << fd << ": " << std::strerror(errno) << '\n';
    // 以空字符串代替不可用路径，让上层继续报告注册失败。
    return {};
  }

  // 按实际读取长度补上 readlink 未提供的结尾。
  buf[len] = '\0';
  // 复制到独立字符串，使日志不依赖栈上缓冲区。
  return std::string(buf.data());
}

// 为后续准备请求登记文件身份，使用正错误码区分可选的负副本句柄。
int hf3fs_reg_fd(int fd, uint64_t flags) {
  tryInitHf3fs();

  // 先验证文件系统魔数，无效文件号也会在查询时失败。
  auto is3fs = hf3fs_is_hf3fs(fd);
  // 排除未通过识别或超出固定表长的文件号，避免无效索引。
  if (!is3fs || fd >= (int)regfds.size()) {
    XLOGF(ERR, "hf3fs_reg_fd {}: EBADF is3fs={} regfds={} path={}", fd, is3fs, regfds.size(), get_path_from_fd(fd));
    // 将识别失败和不能寻址都报告为正的坏文件描述符错误。
    return EBADF;
  // 原子读取已占用的槽，提前拒绝重复登记或关闭后遗留的旧记录。
  } else if (regfds[fd].load()) {
    XLOGF(ERR, "hf3fs_reg_fd {}: registered", fd);
    // 不替换旧 inode，须先注销原登记才能复用此编号。
    return EINVAL;
  }

  struct statx stx;
  // 按已打开的 fd 查询 inode，允许使用缓存属性且无需重新解析文件名。
  auto sres = statx(fd, "", AT_EMPTY_PATH | AT_STATX_DONT_SYNC, STATX_INO, &stx);
  // 未取得 inode 时不能向共享参数区提供可靠的文件标识。
  if (sres < 0) {
    XLOGF(ERR, "hf3fs_reg_fd {}: statx failed {}, path={}", fd, errno, get_path_from_fd(fd));
    // 将查询失败以正错误码传给注册调用方。
    return errno;
  }

  // 负值表示默认只登记原始文件，不额外延长其打开时间。
  int dupfd = -1;
  // 只有显式请求复制且没有同时禁止复制时才进入兼容模式。
  if ((flags & HF3FS_REG_FD_DUPFD) && !(flags & HF3FS_REG_FD_NO_DUPFD)) {
    // 获取指向同一打开文件的第二个描述符，稍后与原号共享一份记录。
    dupfd = dup(fd);
    // 复制失败时还没有向注册表发布原号。
    if (dupfd < 0) {
      XLOGF(ERR, "hf3fs_reg_fd {}: dupfd failed {}", fd, errno);
      // 返回复制错误，调用方仍持有原文件。
      return errno;
    // 新分配的系统文件号在库表中仍可能残留旧注册。
    } else if (regfds[dupfd].load()) {
      // 拒绝复用前先归还本次刚取得的描述符。
      close(dupfd);
      XLOGF(ERR, "hf3fs_reg_fd {}: dupfd {} registered", fd, dupfd);
      // 报告槽位冲突，不改动旧记录。
      return EINVAL;
    }
  }

  // 快照打开状态供准备阶段检查访问模式，此处未单独处理查询失败。
  int status = fcntl(fd, F_GETFL);

  // 空指针作为原子比较的期望值，只允许占用空槽。
  std::shared_ptr<Hf3fsRegisteredFd> empty;
  // 将 inode、访问模式和可选副本绑定到同一引用计数对象。
  auto regfd = std::make_shared<Hf3fsRegisteredFd>(fd, dupfd, hf3fs::meta::InodeId{stx.stx_ino}, status);
  // 首次查空后可能有并发登记，只有原子替换成功者取得原号槽位。
  if (!regfds[fd].compare_exchange_strong(empty, regfd)) {
    XLOGF(ERR, "hf3fs_reg_fd {}: compare_exchange_strong fd failed", fd);
    // 竞争失败时局部记录释放自身的副本，不覆盖获胜者。
    return EINVAL;  // already registered by another thread
  }
  // 副本模式还要发布第二个索引，两次发布之间原号已可被读取。
  if (dupfd >= 0 && !regfds[dupfd].compare_exchange_strong(empty, regfd)) {
    // 比较失败会带回冲突记录，先清空它才能用作回滚值。
    empty.reset();
    // 清掉已发布的原号槽，这里直接写空，未再次比较原记录。
    regfds[fd].store(empty);
    XLOGF(ERR, "hf3fs_reg_fd {}: compare_exchange_strong dupfd {} failed", fd, dupfd);
    // 报告副本发布冲突，本次记录随最后一个引用释放。
    return EINVAL;
  }

  // 无副本时返回零，有副本时取负，准备接口会还原其绝对编号。
  return dupfd >= 0 ? -dupfd : 0;
}

// 按调用方原始文件号注销，移除表项后才允许关闭并复用该编号。
void hf3fs_dereg_fd(int fd) {
  tryInitHf3fs();

  // 负副本句柄或超出表长的编号都不能作为注销索引。
  if (fd < 0 || fd >= (int)regfds.size()) {
    // 无效索引直接忽略，不尝试关闭任何文件。
    return;
  }

  // 空共享指针是两个索引撤销时的目标值。
  std::shared_ptr<Hf3fsRegisteredFd> empty;
  // 先持有当前记录，即使其他线程同时注销也能读取副本号。
  auto regfd = regfds[fd].load();
  // 槽位已经为空时没有剩余登记需要处理。
  if (!regfd) {
    // 对未注册或已注销的原号重复调用不产生额外动作。
    return;
  }
  // 单独保留副本槽的比较值，比较失败不会改变原号的期望记录。
  auto regfd2 = regfd;
  // 只有兼容模式需要同时撤销第二个入口。
  if (regfd->dupfd >= 0) {
    // 单独比较副本槽，避免误清已经换成别的记录的索引。
    regfds[regfd->dupfd].compare_exchange_strong(regfd2, empty);
  }
  // 原号仍指向最初读出的记录时才清空，已取得快照的准备线程可继续使用它。
  regfds[fd].compare_exchange_strong(regfd, empty);
}

// 从共享页字节数扣除布局开销和保留槽，得到总容量而非瞬时空闲量。
int hf3fs_io_entries(const struct hf3fs_ior *ior) { return hf3fs::fuse::IoRing::ioRingEntries(ior->iov.size); }

// 校验一笔文件读写并填充参数槽，按环模式决定是否立即把提交项发布给 FUSE。
int hf3fs_prep_io(struct hf3fs_ior *ior,
                  const struct hf3fs_iov *iov,
                  bool read,
                  void *ptr,
                  int fd,
                  size_t off,
                  uint64_t len,
                  void *userdata) {
  tryInitHf3fs();

  // 把读目的或写来源转为字节指针，使后续差值直接表示字节偏移。
  auto p = (uint8_t *)ptr;
  // 兼容注册返回的负副本句柄，按非负文件号索引进程表。
  auto afd = abs(fd);
  // 方向须与环一致且长度须为正，地址只校验映射总范围，跨块请求可在入队后被 ShmBufForIO::memh 拒绝。
  if (!ior || !ior->iorh || read != ior->for_read || !iov || len <= 0 || !iov->base || p < iov->base ||
      p + len > iov->base + iov->size || afd >= (int)regfds.size()) {
    // 基本校验失败时没有占用参数槽，调用方须修正输入。
    return -EINVAL;
  }

  XLOGF(DBG, "iov {} base {} size {}", (void *)iov, (void *)iov->base, iov->size);

  // 原子取得登记快照，后续注销不会使本次读取的记录悬空。
  auto regfd = regfds[afd].load();
  // 即使编号在表内，也必须已经通过文件注册。
  if (!regfd) {  // fd not registered
    // 未登记时无法解析 inode，返回负的坏文件描述符错误。
    return -EBADF;
  }

  // 使用登记时缓存的访问模式，不重新查询可能已复用的文件号。
  int status = regfd->status;
  // 本地先拒绝只写文件上的读和只读文件上的写，守护进程还可检查用户打开记录。
  if ((read && (status & O_ACCMODE) == O_WRONLY) || (!read && (status & O_ACCMODE) == O_RDONLY)) {
    // 权限方向冲突时不占用环资源。
    return -EACCES;
  }

  // 取回当前进程保存的批次计数和环视图。
  auto &iorh = *(Hf3fsIorHandle *)ior->iorh;
  // 参数区和队列位于共享页，空槽分配器只属于本地视图。
  auto &ring = *iorh.ior;

  // 在分配器内部锁下独占一个参数槽，直至回收对应完成项或入队失败。
  auto idx = ring.slots.alloc();
  // 所有参数槽仍在使用时不能覆盖任何在途请求。
  if (!idx) {  // ring is full
    // 此次尚未准备成功，可先提交已有请求并回收结果再试。
    return -EAGAIN;
  }

  // 用分配到的槽号定位参数，提交队列只需携带该索引及用户上下文。
  auto &args = ring.ringSection[*idx];
  // 环所在的守护进程按 UUID 查表，此处不比较挂载路径，跨挂载使用前须先在目标端登记。
  memcpy(args.bufId, iov->id, sizeof(iov->id));
  // 传递相对偏移，使守护进程可以从不同虚拟基址定位同一段数据。
  args.bufOff = p - iov->base;
  // 将进程本地文件号转换成 FUSE 能识别的 inode 编号。
  args.fileIid = regfd->iid.u64();
  // 文件起始字节位置独立于前面的共享内存偏移。
  args.fileOff = off;
  // 保存请求字节数，最高位另用于标识严格批次的末项。
  args.ioLen = len;
  // 这里保存一份上下文，完成项实际取自下方写入的 SQE，守护端无需解引用该指针。
  args.userdata = userdata;
  // 清除复用槽上可能遗留的批尾位，只有显式提交才设置新批尾。
  args.setSubmit(false);

  XLOGF(DBG, "sqe head before add {} to add {}", ring.sqeHead.load(), *idx);

  {
    // 从建环标志判断是否要把本次发布推迟到整批提交。
    auto strictBatch = ring.flags & HF3FS_IOR_STRICT_BATCH;
    // 严格模式按未提交数偏移写入，普通模式在进程内队列锁下写项并推进共享队头。
    auto res = strictBatch ? ring.addSqeOnly(*idx, userdata, iorh.submitted) : ring.addSqe(*idx, userdata);
    // 参数槽与提交队列分别检查容量，后者满时本次请求未发布。
    if (!res) {
      // Out-of-order completions can free args before the oldest job retires SQEs.
      // 只归还本次参数槽，严格环此前准备的条目和待提交计数都保留。
      ring.slots.dealloc(*idx);
      // 返回暂时无空间，调用方仍须自行重试这笔请求。
      return -EAGAIN;
    }
    // only strict batch mode reads this counter; in non-strict mode nothing resets
    // it, so keeping it would overflow eventually
    // 普通环已发布队头，只有严格环要累计尚不可见的请求数。
    if (strictBatch) {
      // 让下一次准备写到本批的下一个位置，此计数要求单线程维护。
      iorh.submitted++;
    }
  }

  XLOGF(DBG,
        "sqe head after add {} added {}",
        ring.sqeHead.load(),
        ring.sqeSection[(ring.sqeHead.load() - 1 + ring.entries) % ring.entries].index);

  hf3fs::Uuid id;
  memcpy(id.data, ior->iov.id, sizeof(id.data));
  XLOGF(DBG, "added sqe to job");

  for (int i = 0; i < 4; ++i) {
    XLOGF(DBG, "sqe #{} {}", i, ring.sqeSection[i].index);
  }

  // 返回参数槽号，普通环在推进队头时就已发布，守护端可在本函数返回前领取该项。
  return *idx;
}

// 发布严格批次并唤醒挂载端，返回值不表示存储读写已完成。
int hf3fs_submit_ios(const struct hf3fs_ior *ior) {
  tryInitHf3fs();

  // 未创建或已销毁的环没有可用的通知通道。
  if (!ior || !ior->iorh) {
    // 拒绝提交，不访问共享队列。
    return -EINVAL;
  }

  // 借用该环的批次进度及创建时选择的通知方式。
  auto &iorh = *(Hf3fsIorHandle *)ior->iorh;

  // 读取本地视图中的环标志以决定是否需要推进队头。
  auto &ring = *iorh.ior;
  for (int i = 0; i < 4; ++i) {
    XLOGF(DBG, "sqe #{} {} {}", i, ring.sqeSection[i].index, (void *)&ring.sqeSection[i]);
  }

  // 普通环已在准备阶段发布，只有严格环需要补写结束标记。
  if (ring.flags & HF3FS_IOR_STRICT_BATCH) {
    // submit(0) would re-mark a stale sqe whose slot may have been reused
    // 空批不能标记前一个位置，否则可能改写已复用的参数槽。
    if (iorh.submitted > 0) {
      // 先设置末项长度的最高位，再一次推进队头，守护进程由此识别完整批次。
      ring.submit(iorh.submitted);
    }
    // only strict batches count their IOs, other rings may be submitted from several threads
    // 清零本地待发布数，让下一批从新的共享队头开始。
    iorh.submitted = 0;
  }
  // 即使没有新批次也提示重新扫描，唤醒写入结果不会转成逐项状态。
  ringDoorbell(iorh);

  // 请求结果必须另从完成队列取得。
  return 0;
}

// 为当前环延迟绑定一个可供事件循环监视的完成通知文件。
int hf3fs_ior_get_fd(const struct hf3fs_ior *ior) {
  tryInitHf3fs();
  // 无有效句柄时无法缓存或复用绑定文件。
  if (!ior || !ior->iorh) return -EINVAL;
  // 缺少登记 UUID 的外部视图无法让守护进程定位环。
  if (memcmp(ior->iov.id, hf3fs::Uuid::zero().data, sizeof(ior->iov.id)) == 0) return -EOPNOTSUPP;
  // 轮询文件归本地句柄，调用方应串行执行绑定和销毁。
  auto &handle = *(Hf3fsIorHandle *)ior->iorh;
  // 重复查询返回同一借用描述符，避免向守护进程重复绑定。
  if (handle.pollFd.fd() >= 0) return handle.pollFd.fd();
  // 所有环共用虚拟入口，具体绑定由后续 ioctl 指定。
  auto path = fmt::format("{}/3fs-virt/iovs/poll-ior", ior->mount_point);
  // 非阻塞打开并禁止执行新程序时继承，文件只供观察就绪状态。
  int fd = open(path.c_str(), O_RDONLY | O_NONBLOCK | O_CLOEXEC);
  // 缺少该节点表示挂载端不支持轮询，其他打开错误保持原义。
  if (fd < 0) return errno == ENOENT ? -EOPNOTSUPP : -errno;
  // 临时持有新文件，绑定失败时自动关闭，允许后续重新尝试。
  folly::File file(fd, true);
  hf3fs::lib::fuse::Hf3fsIoctlIorPollArg arg;
  // 将环的二进制标识装入绑定参数，区别于请求携带的数据区标识。
  memcpy(arg.id, ior->iov.id, sizeof(arg.id));
  // 守护进程核对环归属、存活状态和已有绑定，拒绝时不缓存此文件。
  if (ioctl(fd, hf3fs::lib::fuse::HF3FS_IOC_IOR_POLL, &arg) < 0) return -errno;
  // 绑定成功才将关闭责任转入环句柄。
  handle.pollFd = std::move(file);
  // 调用方只监视可读事件，真正的结果仍由等待接口取出。
  return fd;
}

// 优先抽取可见的完成项，不足最低条数时以短时等待反复检查共享队列。
int hf3fs_wait_for_ios(const struct hf3fs_ior *ior,
                       struct hf3fs_cqe *cqes,
                       int cqec,
                       int min_results,
                       const struct timespec *abs_timeout) {
  tryInitHf3fs();

  // 调用方必须提供正的输出容量及仍有效的环句柄。
  if (cqec <= 0 || !ior || !ior->iorh) {
    // 无可用输出空间或队列时不消费任何完成项。
    return -EINVAL;
  }

  // 最低要求超过输出容量时，本次调用不可能一次装下。
  if (min_results > cqec) {
    // 将等待目标收窄到输出数组能容纳的最大条数。
    min_results = cqec;
  }

  // 取得释放完成空间后通知守护进程所需的本地通道。
  auto &iorh = *(Hf3fsIorHandle *)ior->iorh;
  // 通过共享视图读取完成队列和挂载端发布结果后使用的信号量。
  auto &ring = *iorh.ior;

  // 只累计本次成功取得消费权的记录，超时也会返回该数。
  int filled = 0;
  // 每轮先查队列，即使最低条数为零或截止时间已过也可取走现有结果。
  do {
    // 从共享头尾游标计算当前可见条数，其他消费者随后仍可能推进尾部。
    auto done = ring.cqeCount();
    // 已有结果时先尝试取完本轮可容纳的部分，避免不必要的等待。
    if (done) {
      // 限制为输出数组剩余空间，防止多轮回收越界。
      done = std::min(done, cqec - filled);
      // 依次竞争这一轮可见的完成项，每成功一次才占用一个输出位置。
      for (auto i = 0; i < done; ++i) {
        // 每次重新读取尾部，不能假设上一条之后的槽仍由本线程消费。
        auto t = ring.cqeTail.load();
        // 其他消费者可能已取空快照中的结果，此时不能再读旧槽。
        if (t == ring.cqeHead.load()) {  // empty, drained by another consumer?
          // 结束本轮抽取，回到外层重新判断队列。
          break;
        }
        // 暂时引用候选完成项，推进尾部后该位置可被生产者复用。
        const auto &cqe = ring.cqeSection[t];

        XLOGF(DBG, "filled {} t {} idx {} res {}", filled, t, cqe.index, cqe.result);

        // first record the info in curr cqe tail, if we inc first, the info may be overwritten
        // Python 绑定按此槽号取回 prepare 时保留的 IOV 引用。
        cqes[filled].index = cqe.index;
        // 保留实际传输长度或守护进程换算后的负错误码。
        cqes[filled].result = cqe.result;
        // 高层线程池把任务下标编码在这里，按它回填结果，短读时只拷回实际读到的字节。
        cqes[filled].userdata = cqe.userdata;

        // then we inc the tail, to make sure we're the only one taking it as output
        // 仅当共享尾部仍等于刚读的下标时才取得消费权，下一位置按环长回绕。
        if (!ring.cqeTail.compare_exchange_strong(
                t,
                (t + 1) % ring.entries)) {  // another thread is also popping out cqe, we'll yield
          // 竞争失败不递增输出计数，下一轮可覆盖刚才暂存的候选结果。
          break;
        }

        // if we own the cqe, we can add it to our output
        // if inc'ing cqe tail failed in the prev step, discard the recorded cqe info by not inc'ing filled
        // 成功推进尾部后，暂存记录才属于本次返回的有效前缀。
        ++filled;
        // 此处仍从共享完成项读取参数槽号，尾部推进后生产者可能复用该位置。
        ring.slots.dealloc(cqe.index);
      }

      // post sem to signal the available slots in cqe section
      // do NOT call hf3fs_submit_ios() here: in strict batch mode it would publish
      // sqes prepped but not yet submitted by another thread, and race on iorh.submitted
      // 只提示完成队列已有空间，避免替准备线程发布尚未结束的严格批次。
      ringDoorbell(iorh);
      // 输出尚未填满时再次检查队列，可能已有新的完成项。
      continue;
    }

    // 队列暂空且已满足最低要求时立即结束，零下限对应非阻塞回收。
    if (filled >= min_results) {  // no more immediate results and we've got enough
      // 返回已领取条数，单项失败仍须查看各自的结果字段。
      return filled;
    }

    struct timespec start;
    // 使用与定时信号量等待一致的实时时钟来比较绝对截止时间。
    if (clock_gettime(CLOCK_REALTIME, &start) < 0) {
      // 读时钟失败时不使用未初始化的时间值，回到队列检查。
      continue;
    }
    // 以当前时刻为基准准备下一次短等待的绝对时刻。
    auto ts = start;

    // 有截止时间时先比较秒，再在同一秒内比较纳秒，恰好到期也停止等待。
    if (abs_timeout &&
        (abs_timeout->tv_sec < ts.tv_sec ||
         (abs_timeout->tv_sec == ts.tv_sec && abs_timeout->tv_nsec <= ts.tv_nsec))) {  // already timed out
      // 只返回已经领取的部分，剩余请求仍在途或等待下次回收。
      return filled;
    }

    // 把本轮等待期限设在采样时刻后一毫秒，即使没有新通知也会重新检查队列。
    auto nsec = ts.tv_nsec + 1000000;  // 1 ms
    // 将纳秒部分归一到一秒之内。
    ts.tv_nsec = nsec % 1000000000;
    // 跨秒时把纳秒的进位加入秒字段。
    ts.tv_sec = ts.tv_sec + nsec / 1000000000;
    // 候选唤醒时刻进入截止秒或更晚时，限制本轮等待终点。
    if (abs_timeout && ts.tv_sec >= abs_timeout->tv_sec) {
      // 将秒字段收窄到调用方指定的绝对截止秒。
      ts.tv_sec = abs_timeout->tv_sec;
      // 在截止秒内也不允许纳秒部分晚于用户给出的值。
      ts.tv_nsec = std::min(ts.tv_nsec, abs_timeout->tv_nsec);
    }

    // wait for cqe sem, don't care if it succeeds, times out, or even fails
    // we check the cqe section again in any case
    // 成功、超时或中断都重新读共享游标，信号量次数不能代替完成条数。
    sem_timedwait(ring.cqeSem.get(), &ts);
  // 一旦填满输出数组便停止抽取，避免继续竞争无法返回的记录。
  } while (filled < cqec);

  // FUSE notifies once per batch; pass the notification on if our output filled before the CQ emptied.
  // 本次已满但队列仍有结果时，其他等待者可能没有收到独立通知。
  if (ring.cqeCount() > 0) {
    int pending = 0;
    // 仅在成功读到信号量且没有待消费提示时尝试补发。
    if (sem_getvalue(ring.cqeSem.get(), &pending) == 0 && pending <= 0) {
      // 转交一次唤醒，让下一位等待者检查同一批尚未取完的结果。
      sem_post(ring.cqeSem.get());
    }
  }

  // 返回有效记录数，调用方可再次调用以继续排空队列。
  return filled;
}

// 从已有文件的描述符发起硬链接请求，目标目录以 inode 和末级名称传递。
int hf3fs_hardlink(const char *target, const char *link_name) {
  tryInitHf3fs();

  // 只读打开已有文件，让 FUSE 从 ioctl 所在的文件识别源 inode。
  int fd = open(target, O_RDONLY);
  // 源文件打不开时无需查询新链接的父目录。
  if (fd == -1) {
    // 此接口用正 errno 报告失败，区别于环接口的负错误码。
    return errno;
  }
  // 后续查询或 ioctl 任一失败都会关闭本次临时打开的文件。
  SCOPE_EXIT { close(fd); };
  // 拆分新路径，以便分别传递父目录标识和新目录项名称。
  std::filesystem::path link_path(link_name);
  // 使用与 FUSE 硬链接命令一致的固定布局封装参数。
  hf3fs::lib::fuse::Hf3fsIoctlHardlinkArg arg;
  struct stat buf;
  // 查询新链接所在父目录，取得元数据服务需要的父 inode。
  auto res = stat(link_path.parent_path().c_str(), &buf);
  // 无法定位父目录时不能仅凭末级文件名创建链接。
  if (res != 0) {
    // 保留目录查询错误并由退出保护关闭源 fd。
    return errno;
  }
  // 传的是新链接的父目录编号，源文件编号已由打开的 fd 提供。
  arg.ino = buf.st_ino;
  // 只复制末级名称，调用方须确保含终止符的名称能放入固定数组。
  strcpy(arg.str, link_path.filename().c_str());
  // FUSE 检查只读策略后调用元数据客户端的 hardLink，并将应答传回此处。
  res = ioctl(fd, hf3fs::lib::fuse::HF3FS_IOC_HARDLINK, &arg);
  // 系统或挂载端拒绝操作时向调用者报告错误。
  if (res != 0) {
    // 返回 ioctl 的正错误码，临时文件仍会自动关闭。
    return errno;
  }
  // 挂载端已应答硬链接操作成功。
  return 0;
}

// 将多个文件字节区间合并成一次打洞命令，文件描述符仍由调用方持有。
int hf3fs_punchhole(int fd, int n, const size_t *start, const size_t *end, size_t flags) {
  tryInitHf3fs();

  // 协议数组最多容纳一千对边界，Python 绑定会先检查条数和两数组等长，直接调用者须自行检查。
  hf3fs::lib::fuse::Hf3fsIoctlPunchHoleArg arg;
  // 记录有效区间数，挂载端按此数量检查对齐并遍历。
  arg.n = n;
  // 原样传递选项，当前移除循环按文件布局和区间计算块号。
  arg.flags = flags;
  // 逐对复制起止位置，要求两个输入数组都至少含有 n 项。
  for (int i = 0; i < n; i++) {
    // 起点包含在移除范围内，需按该文件的块大小对齐。
    arg.start[i] = start[i];
    // 终点为不包含的字节边界，守护进程只移除起点小于它的块。
    arg.end[i] = end[i];
  }
  // FUSE 先校验所有边界，再按路由生成逐块移除操作并分轮执行。
  auto res = ioctl(fd, hf3fs::lib::fuse::HF3FS_IOC_PUNCH_HOLE, &arg);
  // 某一轮失败会停止后续移除，先前已完成的轮次不会回滚。
  if (res != 0) {
    // 只返回正 errno，不报告已移除的块数，重试整个区间前须考虑期间是否有新写入。
    return errno;
  }
  // 守护进程已成功处理本次命令涉及的移除批次。
  return 0;
}
