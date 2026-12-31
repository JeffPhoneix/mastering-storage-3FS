#pragma once

#include <memory>

#include "common/kv/ITransaction.h"

namespace hf3fs::kv {
// 工厂把事务交给调用方独占，MemTransaction 借用引擎内的表，使用期间须保留引擎。
class IKVEngine {
 public:
  // 允许持有接口指针的服务在退出时释放具体引擎的资源。
  virtual ~IKVEngine() = default;

  // FDB 和 MemKV 都把读写事务作为只读接口返回，FDB 数据库无效时这里也会返回空指针。
  virtual std::unique_ptr<IReadOnlyTransaction> createReadonlyTransaction() = 0;
  // FDB 数据库无效时返回空指针，拿到非空对象后仍可能在首次操作时创建原生事务失败。
  virtual std::unique_ptr<IReadWriteTransaction> createReadWriteTransaction() = 0;
};
}  // namespace hf3fs::kv
