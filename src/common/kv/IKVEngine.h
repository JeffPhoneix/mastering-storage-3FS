#pragma once

#include <memory>

#include "common/kv/ITransaction.h"

namespace hf3fs::kv {
// 元数据和管理服务通过同一工厂接口取得事务，具体引擎决定底层存储和跟踪方式。
class IKVEngine {
 public:
  // 允许持有接口指针的服务在退出时释放具体引擎的资源。
  virtual ~IKVEngine() = default;

  // 调用方独占返回的事务，只暴露读取接口，FDB 实现复用读写事务对象。
  virtual std::unique_ptr<IReadOnlyTransaction> createReadonlyTransaction() = 0;
  // 返回可累积变更并显式提交的事务，FDB 数据库无效时会返回空指针。
  virtual std::unique_ptr<IReadWriteTransaction> createReadWriteTransaction() = 0;
};
}  // namespace hf3fs::kv
