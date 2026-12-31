#pragma once

#include <fcntl.h>

namespace hf3fs::fuse {

// 普通 OPEN 在分派前据此填写 noflush，关闭时即使省略 FLUSH 仍由 RELEASE 回收句柄。
inline bool shouldDisableFlushOnClose(int open_flags) {
  // A read-only access mode can still request creation or truncation.
  // 只读模式值为零，须先掩出访问模式，再排除创建、独占、截断和追加意图。
  return (open_flags & O_ACCMODE) == O_RDONLY && !(open_flags & (O_CREAT | O_EXCL | O_TRUNC | O_APPEND));
}

}  // namespace hf3fs::fuse
