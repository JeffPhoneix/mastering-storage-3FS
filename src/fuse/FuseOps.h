#pragma once

#include "AsyncFuse.h"
#include "FuseClients.h"

namespace hf3fs::fuse {
// 向主循环提供静态回调表，主循环复制后传给 fuse_session_new。
const fuse_lowlevel_ops &getFuseOps();
}  // namespace hf3fs::fuse
