#pragma once

#include <vector>

#include "common/utils/String.h"

namespace hf3fs::fuse {
// 调用方先启动客户端和请求池，返回后仍须负责停机，尤其要覆盖会话创建前的失败。
// 返回 0 表示正常退出，返回 1 表示准备或分发失败，返回前按逆序执行已登记的清理动作。
int fuseMainLoop(const String &programName,
                 bool allowOther,
                 const String &mountpoint,
                 size_t maxbufsize,
                 const String &clusterId,
                 const std::vector<String> &extraArgs);
}
