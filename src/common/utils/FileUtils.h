#pragma once

#include <string>

#include "common/utils/Path.h"
#include "common/utils/Result.h"

namespace hf3fs {
// 按原内容读取本地文件，空结果也可能来自打开失败，调用方需自行区分。
Result<std::string> loadFile(const Path &path);

// 以覆盖方式写入完整字符串，成功结果不保证数据已持久化。
Result<Void> storeToFile(const Path &path, const std::string &content);

}  // namespace hf3fs
