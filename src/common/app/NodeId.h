#pragma once

#include "common/utils/StrongType.h"

namespace hf3fs::flat {
// 用独立的 32 位类型标识路由表中的节点，注册和心跳入口都会检查零值。
STRONG_TYPEDEF(uint32_t, NodeId);
}
