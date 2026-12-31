#pragma once

#include "AsyncFuse.h"
#include "FuseClients.h"

namespace hf3fs::fuse {
// 由 fuseMainLoop 在启动时串行取表，按挂载配置调整副本后传给 fuse_session_new。
const fuse_lowlevel_ops &getFuseOps();
}  // namespace hf3fs::fuse
