#include "ErasureCodeFactory.h"

#include "ErasureCode.h"

namespace hf3fs::erasure_coding {

// Blob 工厂在写锁内复查未命中才调用这里，避免同键并发创建后又销毁多余的库实例。
std::shared_ptr<IErasureCode> ErasureCodeFactory::createErasureCode(const EncodingArgs &args) {
  // 由友元调用私有构造并立即建立共享所有权，编码结果随后可持有同一实例。
  std::shared_ptr<ErasureCode> ec(new ErasureCode(args));
  // 只接受正描述符，未识别算法留下的初值和库创建错误都会被拦截。
  if (ec->desc() <= 0) {
    // Instance creation failed, return nullptr so callers won't cache or use a
    // broken instance whose every operation fails with EBACKENDNOTAVAIL.
    // Blob 工厂不缓存空指针，BlobMeta 将本次失败转为 kInvalidArg，后续请求仍可重新创建。
    return nullptr;
  }
  // 以接口指针交给调用方，具体实现仍能通过 shared_from_this 延长寿命。
  return ec;
}

}  // namespace hf3fs::erasure_coding