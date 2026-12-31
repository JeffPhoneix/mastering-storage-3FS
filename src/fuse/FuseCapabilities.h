#pragma once

// 在引入低层接口前选择 libfuse 3.12 的接口版本。
#define FUSE_USE_VERSION 312
#include <fuse_lowlevel.h>

namespace hf3fs::fuse {

// AsyncFuse::handleInit 用返回值记录目录并行请求，连接上的 want 才是交给 libfuse 的设置。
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
// handleInit 在日志调用前修改连接，关闭日志也会执行，返回的掩码仅供分项记录。
inline unsigned configureSplice(fuse_conn_info &conn, bool enabled) {
  // 限定本次修改涉及的读、移动和写三个位。
  constexpr unsigned kSplice = FUSE_CAP_SPLICE_READ | FUSE_CAP_SPLICE_MOVE | FUSE_CAP_SPLICE_WRITE;
  // 开启时追加可用位，不像目录并行开关那样主动清除未获支持的预设位。
  if (enabled) {
    conn.want |= conn.capable & kSplice;
  } else {
    // 关闭时清空三个位，包括库默认请求的部分。
    conn.want &= ~kSplice;
  }
  // 仅返回管道传输相关的请求位，屏蔽目录操作等无关能力。
  return conn.want & kSplice;
}

}  // namespace hf3fs::fuse
