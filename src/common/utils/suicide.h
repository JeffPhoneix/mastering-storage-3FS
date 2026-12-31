#pragma once

#include "Result.h"

namespace hf3fs {
// 向本进程发送终止信号，graceful 为真时允许信号处理程序参与收尾。
Result<Void> suicide(bool graceful);
}
