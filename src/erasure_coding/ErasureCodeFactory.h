#pragma once

#include <memory>

#include "IErasureCode.h"

namespace hf3fs::erasure_coding {

// 集中创建持有 liberasurecode 描述符的实现，缓存和加锁由 Blob 层负责。
class ErasureCodeFactory {
 public:
  // 每次调用都新建实例，只有取得正描述符才返回共享指针，否则返回空指针。
  static std::shared_ptr<IErasureCode> createErasureCode(const EncodingArgs &args);
};

}  // namespace hf3fs::erasure_coding