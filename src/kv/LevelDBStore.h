#pragma once

#include <folly/ThreadLocal.h>
#include <leveldb/cache.h>
#include <leveldb/db.h>
#include <leveldb/write_batch.h>

#include "LevelDBLogger.h"
#include "kv/KVStore.h"

namespace hf3fs::kv {

// 将本地 LevelDB 的状态、批次和游标转换为统一键值接口。
class LevelDBStore : public KVStore {
 public:
  // 构造只借用配置，读写前还须由工厂成功打开数据库。
  LevelDBStore(const Config &config)
      : config_(config) {}

  // get value corresponding to key.
  // 按完整键读取独立值，区分记录缺失和引擎读取失败。
  Result<std::string> get(std::string_view key) final;

  // get the first key which is greater than input key.
  // 从前缀下界开始回调，达到限额且仍匹配时才填写续读键。
  Result<Void> iterateKeysWithPrefix(std::string_view prefix,
                                     uint32_t limit,
                                     IterateFunc func,
                                     std::optional<std::string> *nextValidKey = nullptr) final;

  // put a key-value pair.
  // 写入时允许调用方在配置之外单独要求同步。
  Result<Void> put(std::string_view key, std::string_view value, bool sync = false) final;

  // remove a key-value pair.
  // 按当前配置提交删除，不额外查询键是否存在。
  Result<Void> remove(std::string_view key) final;

  // batch operations.
  // 用原生写批次积累变更，提交时才访问所属库。
  class LevelDBBatchOperations : public BatchOperations {
   public:
    // 记录目标实例，后续提交从该实例读取同步策略。
    LevelDBBatchOperations(LevelDBStore &db)
        : db_(db) {}
    // put a key-value pair.
    // 在操作序列尾部记录键值覆盖。
    void put(std::string_view key, std::string_view value) override;
    // remove a key.
    // 将删除排在此前暂存的操作之后。
    void remove(std::string_view key) override;
    // clear a batch operations.
    // 丢弃整个操作序列，为复用同一批次准备空列表。
    void clear() override { writeBatch_.Clear(); }
    // commit a batch of operations.
    // 由一次引擎写返回批次结果，提交本身不清空列表。
    Result<Void> commit() override;
    // destroy self.
    // 由池的删除器析构批次并回收存储空间。
    void destroy() override;

   private:
    // 引用所属库的配置和句柄，不延长库的生命周期。
    LevelDBStore &db_;
    // 持有尚可再次提交的原生操作序列。
    leveldb::WriteBatch writeBatch_;
  };
  // 从对象池取得绑定当前库的新批次。
  BatchOptionsPtr createBatchOps() override;

  // iterator.
  // 包装原生游标，分别暴露位置有效性与读取错误。
  class LevelDBIterator : public Iterator {
   public:
    // 接管底层迭代器，随包装对象析构释放。
    LevelDBIterator(std::unique_ptr<leveldb::Iterator> it)
        : iterator_(std::move(it)) {}
    // 从目标键的下界开始读取。
    void seek(std::string_view key) override;
    // 定位最小键后仍需检查库是否为空。
    void seekToFirst() override;
    // 请求最后一条记录，空库没有有效位置。
    void seekToLast() override;
    // 从当前有效项前移，原有键值视图随之失效。
    void next() override;
    // 把原生遍历失败转换为统一读错误。
    Result<Void> status() const override;
    // 判断当前位置能否读取，不包含错误详情。
    bool valid() const override;
    // 借出当前键，移动游标前应复制需保留的数据。
    std::string_view key() const override;
    // 借出当前值，调用方不拥有其底层内存。
    std::string_view value() const override;
    // 释放原生迭代器并将包装对象的内存归池。
    void destroy() override;

   private:
    // 独占遍历资源，底层数据库应在它之后关闭。
    std::unique_ptr<leveldb::Iterator> iterator_;
  };
  // 根据当前缓存填充策略创建未定位游标。
  IteratorPtr createIterator() override;

  // create a LevelDB instance.
  // 打开失败时记录上下文并返回空指针。
  static std::unique_ptr<LevelDBStore> create(const Config &config, const Options &options);

 protected:
  // initialize leveldb.
  // 用调用方的建库许可和路径打开库，失败保留引擎错误文本。
  Result<Void> init(const Options &optionsIn);

 private:
  // 保存外部配置引用以便写入和扫描时读取热更新值。
  const Config &config_;
  // 成员逆序析构时先释放日志适配器和私有缓存，关闭数据库时这两个借用指针可能已失效。
  std::unique_ptr<leveldb::DB> db_;
  // 仅非共享模式在实例内持有缓存，传给引擎的是裸指针。
  std::unique_ptr<leveldb::Cache> cache_;
  // 启用日志集成时持有回调对象，供引擎通过 info_log 借用。
  std::unique_ptr<LevelDBLogger> logger_;
};

}  // namespace hf3fs::kv
