#pragma once

#include "MemKV.h"
#include "MemTransaction.h"
#include "common/kv/IKVEngine.h"

namespace hf3fs::kv {

// 内存引擎把同一实例创建的所有事务接到同一份多版本键值表。
class MemKVEngine : public IKVEngine {
 public:
  // 默认构造从空表和版本零开始，另建引擎会隔离数据和冲突记录。
  MemKVEngine() = default;

  // 只读调用方拿到受接口限制的事务，底层仍沿用读写事务的选版和范围读取规则。
  std::unique_ptr<IReadOnlyTransaction> createReadonlyTransaction() override { return createReadWriteTransaction(); }

  // 每次创建都独立保存读集和待写项，由返回的独占指针管理事务生命期。
  std::unique_ptr<IReadWriteTransaction> createReadWriteTransaction() override {
    // 构造时借用本引擎的表并读取当前版本，引擎须活到事务使用结束。
    return std::make_unique<MemTransaction>(mem_);
  }

  // 直接访问底层表可对同一份历史执行备份和回退，返回引用不转移所有权。
  mem::MemKV &getKV() { return mem_; }

 private:
  // 业务写入与控制事务须共享此成员，控制键的更新才能使旧读集发生冲突。
  mem::MemKV mem_;
};

}  // namespace hf3fs::kv
