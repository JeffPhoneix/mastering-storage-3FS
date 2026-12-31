#pragma once

#include "common/utils/StrongType.h"

namespace hf3fs::flat {
// 路由表以此 32 位无符号编号为键，显式注册和心跳自动注册都拒绝零号节点。
STRONG_TYPEDEF(uint32_t, NodeId);
}
