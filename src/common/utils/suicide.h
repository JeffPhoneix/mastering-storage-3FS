#pragma once

#include "Result.h"

namespace hf3fs {
// 向本进程发信号，graceful 为真时发 SIGTERM，否则发 SIGKILL，调用方不等待停服完成。
Result<Void> suicide(bool graceful);
}
