#pragma once

#include <cstdint>

namespace hf3fs {
// 本地初始为 NORMAL，复查无差异或跳过比较也记为 NORMAL，发现差异记为 DIRTY，重建期望配置失败记为 FAILED。
// 管理端统计节点和客户端时，版本为零计入 UNKNOWN，非零且落后计入 STALE，只有最新的非零版本才按上报状态计数。
enum class ConfigStatus : uint8_t { NORMAL = 0, DIRTY = 1, FAILED = 2, UNKNOWN = 3, STALE = 4 };
}
