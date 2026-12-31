#pragma once

#include <sys/stat.h>
#include <unistd.h>

namespace hf3fs::net {

// 同目录的不同用户都需要读写共享文件及操作信号量，创建后还要消除文件创建掩码的影响。
inline constexpr mode_t kNodeSharedMode = 0666;

// 仅在打开旧资源时判断当前进程能否把权限迁移到共享模式。
inline bool shouldUpgradeNodeSharedPermissions(uid_t owner, mode_t mode) {
  // 去掉文件类型位，保留特殊权限位以免把其他模式误认成旧值。
  auto permissions = mode & 07777;
  // A 0022 umask turned the old 0660 creation mode into 0640 for files.
  // 只有普通文件接受掩码留下的 0640，信号量只认另外两种旧权限。
  bool legacyMode = permissions == 0600 || permissions == 0660 || (S_ISREG(mode) && permissions == 0640);
  // 资源所有者和当前有效用户都必须是 root，其他情况保留原权限。
  return owner == 0 && legacyMode && geteuid() == 0;
}

}  // namespace hf3fs::net
