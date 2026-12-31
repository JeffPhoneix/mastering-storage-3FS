#pragma once

// 在引入低层接口前选择 libfuse 3.12 的接口版本。
#define FUSE_USE_VERSION 312
#include <fuse_lowlevel.h>

namespace hf3fs::fuse {

// 在 AsyncFuse 初始化连接时调整并行目录操作请求位，返回值供启动日志使用。
inline bool configureParallelDirops(fuse_conn_info &conn, bool enabled) {
  // 只有挂载配置允许且内核声明支持时才请求并行目录操作。
  if (enabled && (conn.capable & FUSE_CAP_PARALLEL_DIROPS)) {
    // 仅置位目录并行能力，保留之前选定的其他连接能力。
    conn.want |= FUSE_CAP_PARALLEL_DIROPS;
  } else {
    // 配置关闭或内核不支持时也清除 libfuse 可能预设的请求位。
    conn.want &= ~FUSE_CAP_PARALLEL_DIROPS;
  }
  // 从修改后的请求掩码取值，反映本端请求而非内核最终执行情况。
  return (conn.want & FUSE_CAP_PARALLEL_DIROPS) != 0;
}

// Splice read, splice move and splice write all follow enable_splice. Returns the splice capabilities requested.
// 一次调整三个管道传输能力，调用方可分别记录各位状态。
inline unsigned configureSplice(fuse_conn_info &conn, bool enabled) {
  // 限定本次修改涉及的读、移动和写三个位。
  constexpr unsigned kSplice = FUSE_CAP_SPLICE_READ | FUSE_CAP_SPLICE_MOVE | FUSE_CAP_SPLICE_WRITE;
  // 启用时按内核逐项公布的能力追加请求。
  if (enabled) {
    // 只新增双方支持的位，按位或不会清除原有请求。
    conn.want |= conn.capable & kSplice;
  } else {
    // 关闭时清空三个位，包括库默认请求的部分。
    conn.want &= ~kSplice;
  }
  // 仅返回管道传输相关的请求位，屏蔽目录操作等无关能力。
  return conn.want & kSplice;
}

}  // namespace hf3fs::fuse
