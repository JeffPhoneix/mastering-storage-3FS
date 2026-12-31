#pragma once

#include <string>

#include "common/utils/Path.h"
#include "common/utils/Result.h"

namespace hf3fs {
// 返回已读到的内容，仅凭成功返回的空串无法区分空文件和打开失败。
Result<std::string> loadFile(const Path &path);

// 尝试覆盖写入，打开或写入失败若只设置流状态位，仍会返回成功。
Result<Void> storeToFile(const Path &path, const std::string &content);

}  // namespace hf3fs
