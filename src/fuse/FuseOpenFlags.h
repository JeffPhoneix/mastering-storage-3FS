#pragma once

#include <fcntl.h>

namespace hf3fs::fuse {

// hf3fs_open 在尝试快速打开前据此设置 noflush，省去 FLUSH 后仍由 RELEASE 回收句柄。
inline bool shouldDisableFlushOnClose(int open_flags) {
  // A read-only access mode can still request creation or truncation.
  // O_RDONLY 的值为零，须掩出访问模式再比较，另有创建、排他、截断或追加标志时保留 FLUSH。
  return (open_flags & O_ACCMODE) == O_RDONLY && !(open_flags & (O_CREAT | O_EXCL | O_TRUNC | O_APPEND));
}

}  // namespace hf3fs::fuse
