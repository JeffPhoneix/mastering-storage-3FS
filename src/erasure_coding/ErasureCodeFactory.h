#pragma once

#include <memory>

#include "IErasureCode.h"

namespace hf3fs::erasure_coding {

// 集中创建持有 liberasurecode 描述符的实现，缓存和加锁由 Blob 层负责。
class ErasureCodeFactory {
 public:
  // 按 args 建立共享实例，描述符无效时返回空指针供上层跳过缓存。
  static std::shared_ptr<IErasureCode> createErasureCode(const EncodingArgs &args);
};

}  // namespace hf3fs::erasure_coding