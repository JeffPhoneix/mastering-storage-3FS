#pragma once

#include <vector>

#include "common/utils/String.h"

namespace hf3fs::fuse {
// 调用前须初始化客户端和请求池，返回时已执行本次挂载登记的清理动作，零表示正常退出。
int fuseMainLoop(const String &programName,
                 bool allowOther,
                 const String &mountpoint,
                 size_t maxbufsize,
                 const String &clusterId,
                 const std::vector<String> &extraArgs);
}
