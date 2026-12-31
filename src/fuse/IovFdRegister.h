#pragma once

#include <folly/File.h>
#include <optional>
#include <string_view>
#include <sys/types.h>
#include <utility>

#include "common/utils/Result.h"

namespace hf3fs::fuse {
// fd registration: instead of a /dev/shm path both sides must see, an iov
// registration symlink may name its memory by a file descriptor of the
// registering thread, "fd:<n>"; an io ring adds its doorbell pipe, "fd:<n>,<m>".
// The daemon opens them through /proc/<tgid>/task/<tid>/fd while the
// registering symlink() call is in flight. A daemon accepting them lists
// kIovFdRegFeature in the 3fs-virt/iovs/features symlink.
// 客户端读取 iovs 目录下这个虚拟链接，探测当前挂载支持的注册方式。
inline constexpr std::string_view kIovFeaturesName = "features";
// 启用描述符注册时，守护进程把此标记放入能力列表供客户端匹配。
inline constexpr std::string_view kIovFdRegFeature = "fd-reg";
// 只有以此前缀开头的链接目标才按调用线程的描述符编号解释。
inline constexpr std::string_view kIovFdTargetPrefix = "fd:";

// 两个编号都属于发起 symlink 的线程，守护进程须在该调用返回前重新打开文件。
struct IovFdTarget {
  // 共享内存编号必须提供，负初值不能作为有效的映射来源。
  int memFd = -1;
  // 普通缓冲区省略通知管道，按描述符注册的环必须另带管道编号。
  int doorbellFd = -1;  // -1 when the target names no doorbell
};

// nullopt for a target that is not an fd registration (a path); kInvalidArg for
// a malformed one
// 外层为空时走路径注册，内层错误表示已识别前缀但编号不合法。
std::optional<Result<IovFdTarget>> parseIovFdTarget(std::string_view target);

// Every failure below is kNotSupported: the registering library then falls
// back to the /dev/shm protocol.
// 新建 IOV 遇到 EOPNOTSUPP 可改走路径，跨挂载共享已有 memfd 时只能返回该错误。

// opens descriptor `fd` of thread `tid` of process `tgid` through /proc
// 返回的文件由守护进程独立持有，关闭它不影响调用线程的原描述符。
Result<folly::File> openCallerFd(pid_t tgid, pid_t tid, int fd, int flags);

// memory an fd registration may map: a regular file on tmpfs or hugetlbfs
// (memfd_create() and /dev/shm files) owned by `uid`. The daemon reopens the
// caller's descriptor with its own credentials, so the owner check stands in
// for the caller's write permission.
// 按内核报告的原始 UID 核对文件属主，返回检查时的字节数，允许为零。
Result<size_t> checkIovMemory(int fd, uid_t uid);

// a doorbell: an anonymous pipe owned by `uid`; returns the pipe's identity
// 只接受原始 UID 拥有的匿名管道，返回设备号和 inode 号供多个环复用监听。
Result<std::pair<dev_t, ino_t>> checkIovDoorbell(int fd, uid_t uid);
}  // namespace hf3fs::fuse
