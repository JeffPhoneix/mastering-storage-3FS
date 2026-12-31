#include "fuse/IovFdRegister.h"

#include <cerrno>
#include <charconv>
#include <fcntl.h>
#include <fmt/format.h>
#include <linux/magic.h>
#include <sys/stat.h>
#include <sys/vfs.h>

#include "common/utils/StatusCode.h"

namespace hf3fs::fuse {
namespace {
// 按十进制读取一个完整的描述符字段，避免把带尾缀的数字当作有效编号。
std::optional<int> parseFdNum(std::string_view s) {
  // 先放入无效编号，只有转换成功且范围合法才交给调用方。
  int fd = -1;
  // 字段可能只是链接目标中的一段，按视图边界解析以免读到逗号后的内容。
  auto [end, ec] = std::from_chars(s.data(), s.data() + s.size(), fd);
  // 转换失败、未消费完整字段或结果为负时都不能据此访问调用线程的文件表。
  if (ec != std::errc{} || end != s.data() + s.size() || fd < 0) {
    // 用空值把非法字段与有效的零号描述符区分开。
    return std::nullopt;
  }
  // 这里只确认编号格式，文件是否存在要等守护进程重新打开时才知道。
  return fd;
}
}  // namespace

// 区分路径和描述符两种注册协议，并保留描述符协议内部的解析错误。
std::optional<Result<IovFdTarget>> parseIovFdTarget(std::string_view target) {
  // 没有协议前缀的目标交给路径映射分支，文件名中的逗号无需拆分。
  if (!target.starts_with(kIovFdTargetPrefix)) {
    // 让创建链接的调用方跳过描述符打开和校验。
    return std::nullopt;
  }
  // 去掉协议标记后，剩余文本应为内存编号及可选的通知管道编号。
  auto rest = target.substr(kIovFdTargetPrefix.size());
  // 只取首个逗号作为分隔符，多余逗号会使第二个字段无法完整解析。
  auto comma = rest.find(',');
  // 没有逗号时整段都是必填的共享内存编号。
  auto mem = parseFdNum(rest.substr(0, comma));
  // 用有值的负一表示省略管道，空值专门表示给出的编号解析失败。
  std::optional<int> doorbell = -1;
  // 一旦出现逗号就必须提供第二个编号，不能再沿用省略值。
  if (comma != std::string_view::npos) {
    // 将逗号后的全部字符作为管道字段，空串也会被判为非法。
    doorbell = parseFdNum(rest.substr(comma + 1));
  }
  // 任一显式字段无效都应拒绝整次注册。
  if (!mem || !doorbell) {
    // 返回参数错误，调用方不会把格式错误的目标改作共享内存路径。
    return makeError(StatusCode::kInvalidArg, fmt::format("malformed fd registration target '{}'", target));
  }
  // 是否需要管道取决于注册名中的环标记，由上层拿到映射结果后核对。
  return IovFdTarget{*mem, *doorbell};
}

// 在调用线程的文件表中定位对象，并以守护进程的凭据重新打开。
Result<folly::File> openCallerFd(pid_t tgid, pid_t tid, int fd, int flags) {
  // 进程号或线程号不可见时无法在当前进程命名空间定位调用者。
  if (tgid <= 0 || tid <= 0) {
    // 报告描述符协议不可用，允许客户端改用双方可见的共享内存路径。
    return makeError(StatusCode::kNotSupported, "registering process is not visible in the daemon's pid namespace");
  }
  // the calling thread's own table: it is the one that just created the fd, and
  // it stays reachable even if the thread group leader has exited
  // 按线程组和实际发起请求的线程定位文件表，兼容组长已退出的情形。
  auto path = fmt::format("/proc/{}/task/{}/fd/{}", tgid, tid, fd);
  // 内存按读写方式打开，管道按非阻塞只读方式打开，新描述符不跨程序执行继承。
  int res = ::open(path.c_str(), flags | O_CLOEXEC);
  // 权限不足或目标已不可达时，守护进程拿不到独立的文件引用。
  if (res < 0) {
    // 保留打开失败的系统原因，并向注册方报告此方式不可用。
    return makeError(StatusCode::kNotSupported, fmt::format("open {} failed: {}", path, strerror(errno)));
  }
  // 把新描述符的关闭责任交给返回对象，调用线程原有的编号仍归它自己管理。
  return folly::File(res, true);
}

// 在建立可写共享映射前，限制守护进程可代注册者打开的内存对象。
Result<size_t> checkIovMemory(int fd, uid_t uid) {
  struct stat st {};
  struct statfs sfs {};
  // 从同一个已打开文件取得属主、长度、文件类型和文件系统类型。
  if (::fstat(fd, &st) < 0 || ::fstatfs(fd, &sfs) < 0) {
    // 缺少任一项元数据都无法确认映射资格，拒绝继续使用此描述符。
    return makeError(StatusCode::kNotSupported, fmt::format("cannot stat iov memory: {}", strerror(errno)));
  }
  // 只允许普通文件作为映射来源，设备等特殊对象不能通过这一步。
  if (!S_ISREG(st.st_mode)) {
    // 把不支持的文件类型返回给注册方，保留模式位供定位。
    return makeError(StatusCode::kNotSupported, fmt::format("iov memory is not a regular file, mode {:o}", st.st_mode));
  }
  // 普通文件还必须位于内存文件系统或大页文件系统上。
  if (sfs.f_type != TMPFS_MAGIC && sfs.f_type != HUGETLBFS_MAGIC) {
    // 拒绝其他文件系统中的文件，避免把普通磁盘文件纳入此注册协议。
    return makeError(StatusCode::kNotSupported,
                     fmt::format("iov memory is on file system {:#x}, not tmpfs or hugetlbfs", (uint64_t)sfs.f_type));
  }
  // 重新打开使用守护进程权限，因此还要核对文件属主与发起请求的用户。
  if (st.st_uid != uid) {
    // 即便打开成功，也不允许注册其他用户拥有的文件。
    return makeError(StatusCode::kNotSupported,
                     fmt::format("iov memory is owned by uid {}, not by the registering uid {}", st.st_uid, uid));
  }
  // 返回此时的字节数，建表时还会重新查询长度并拒绝空文件。
  return (size_t)st.st_size;
}

// 校验供守护进程读取通知的管道，并提取与进程内编号无关的身份。
Result<std::pair<dev_t, ino_t>> checkIovDoorbell(int fd, uid_t uid) {
  struct stat st {};
  struct statfs sfs {};
  // 同时查询管道的模式、归属和文件系统，单看先进先出类型无法排除命名管道。
  if (::fstat(fd, &st) < 0 || ::fstatfs(fd, &sfs) < 0) {
    // 无法确认管道身份时终止描述符注册，避免挂接未知的通知源。
    return makeError(StatusCode::kNotSupported, fmt::format("cannot stat ior doorbell: {}", strerror(errno)));
  }
  // anonymous pipes only: draining a named fifo the caller can merely write to
  // would steal another reader's data
  // 要求同时满足管道类型和匿名管道文件系统标记，避免读走命名管道中别人的数据。
  if (!S_ISFIFO(st.st_mode) || sfs.f_type != PIPEFS_MAGIC) {
    // 不符合匿名管道约束时不交给事件监听器。
    return makeError(StatusCode::kNotSupported, "ior doorbell is not an anonymous pipe");
  }
  // 用请求用户核对管道属主，限制守护进程代为读取的范围。
  if (st.st_uid != uid) {
    // 属主不符时拒绝挂接，即使内存描述符已经通过检查。
    return makeError(StatusCode::kNotSupported,
                     fmt::format("ior doorbell is owned by uid {}, not by the registering uid {}", st.st_uid, uid));
  }
  // 同一管道可在不同线程使用不同编号，监听表按设备号和索引节点号识别它。
  return std::make_pair(st.st_dev, st.st_ino);
}
}  // namespace hf3fs::fuse
