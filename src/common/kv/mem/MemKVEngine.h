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

  // 只读接口也构造 MemTransaction，普通读仍会登记依赖，但调用方无法通过该接口提交。
  std::unique_ptr<IReadOnlyTransaction> createReadonlyTransaction() override { return createReadWriteTransaction(); }

  // 每次创建都独立保存读集和待写项，由返回的独占指针管理事务生命期。
  std::unique_ptr<IReadWriteTransaction> createReadWriteTransaction() override {
    // 构造时借用本引擎的表并读取当前版本，引擎须活到事务使用结束。
    return std::make_unique<MemTransaction>(mem_);
  }

  // 直接访问底层表可对同一份历史执行备份和回退，返回引用不转移所有权。
  mem::MemKV &getKV() { return mem_; }

 private:
  // HybridKvEngine 的内存模式复用此引擎，Writer 登记的读键才能匹配控制事务发布的写屏障。
  mem::MemKV mem_;
};

}  // namespace hf3fs::kv
