#pragma once

#include <folly/Likely.h>
#include <gtest/gtest_prod.h>

#include "FDB.h"
#include "FDBTransaction.h"
#include "common/kv/IKVEngine.h"

namespace hf3fs {

namespace meta {
template <typename KV>
class MetaTestBase;
}

namespace kv {
// 将一个 FDB 数据库适配为通用事务工厂，供业务池或控制路径持有。
class FDBKVEngine : public IKVEngine {
 public:
  // 接管传入句柄并改用共享持有，让延迟创建的事务仍能访问数据库。
  FDBKVEngine(fdb::DB db)
      : db_(std::make_shared<fdb::DB>(std::move(db))) {}

  // 只读接口限制调用者可见的方法，底层仍复用同一种事务实现。
  std::unique_ptr<IReadOnlyTransaction> createReadonlyTransaction() override { return createReadWriteTransaction(); }

  // The native FDB transaction is created lazily on first use.
  // 返回绑定本库的包装对象，首次操作由 FDBTransaction::prepare 创建原生事务。
  std::unique_ptr<IReadWriteTransaction> createReadWriteTransaction() override {
    // DB 创建码非零才返回空指针，prepare 的失败会保存在已返回的事务中，reset 也不会重建。
    return *db_ ? std::make_unique<FDBTransaction>(db_) : nullptr;
  }

 private:
  template <typename KV>
  friend class hf3fs::meta::MetaTestBase;

  FRIEND_TEST(TestFDBTransaction, Readonly);

  void setReadonly(bool rdonly) { db_->readonly_ = rdonly; }

  // 包装事务共享 DB，但不持有 FDBContext，停网前仍须由调用方结束所有事务。
  std::shared_ptr<fdb::DB> db_;
};
}  // namespace kv

}  // namespace hf3fs
