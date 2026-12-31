#pragma once

#include <folly/ThreadLocal.h>
#include <rocksdb/db.h>
#include <rocksdb/write_batch.h>

#include "kv/KVStore.h"

namespace hf3fs::kv {

// 对外提供本地 RocksDB 的点查、前缀扫描和批量写接口。
class RocksDBStore : public KVStore {
 public:
  // 仅保存外部配置引用，工厂还需调用初始化流程取得句柄。
  RocksDBStore(const Config &config)
      : config_(config) {}

  // get value corresponding to key.
  // 精确查找返回自有值，缺键和引擎故障使用不同错误码。
  Result<std::string> get(std::string_view key) final;

  // get the first key which is greater than input key.
  // 以完整前缀筛选至多 limit 项，只有剩余匹配项才会改写续读键。
  Result<Void> iterateKeysWithPrefix(std::string_view prefix,
                                     uint32_t limit,
                                     IterateFunc func,
                                     std::optional<std::string> *nextValidKey = nullptr) final;

  // put a key-value pair.
  // 配置或本次请求任一要求同步时按同步方式覆盖键值。
  Result<Void> put(std::string_view key, std::string_view value, bool sync = false) final;

  // remove a key-value pair.
  // 直接提交删除，写入策略取自调用时的配置。
  Result<Void> remove(std::string_view key) final;

  // batch operations.
  // 将多次修改收集到绑定本库的 RocksDB 写批次中。
  class RocksDBBatchOperations : public BatchOperations {
   public:
    // 绑定提交目标，追加操作时无需接触数据库句柄。
    RocksDBBatchOperations(RocksDBStore &db)
        : db_(db) {}
    // put a key-value pair.
    // 暂存覆盖操作，此接口不返回单项追加状态。
    void put(std::string_view key, std::string_view value) override;
    // remove a key.
    // 删除标记与其他变更按追加顺序保存在一起。
    void remove(std::string_view key) override;
    // clear a batch operations.
    // 清除批次内的历史记录，不修改已写入的数据库。
    void clear() override { writeBatch_.Clear(); }
    // commit a batch of operations.
    // 只报告 Write 的结果，无法据此确认此前每次 Put 和 Delete 都成功加入了批次。
    Result<Void> commit() override;
    // destroy self.
    // 将包装对象交回专用池，未提交的内容随析构丢弃。
    void destroy() override;

   private:
    // 所属库提供提交句柄与同步配置，批次不持有其所有权。
    RocksDBStore &db_;
    // 累积当前操作序列，提交后仍可显式清空。
    rocksdb_internal::WriteBatch writeBatch_;
  };
  // 领取本实例专用的空批次并交由调用方独占。
  BatchOptionsPtr createBatchOps() override;

  // iterator.
  // 持有原生迭代器，供调用方逐步定位、读取并检查状态。
  class RocksDBIterator : public Iterator {
   public:
    // 移入引擎创建的迭代器，外层对象承担释放责任。
    RocksDBIterator(std::unique_ptr<rocksdb_internal::Iterator> it)
        : iterator_(std::move(it)) {}
    // 直接调用原生 Seek，创建游标时未显式要求跨前缀的全序查找。
    void seek(std::string_view key) override;
    // 请求从起点访问记录，定位后还需检查有效性。
    void seekToFirst() override;
    // 请求尾项位置，空库无法给出有效记录。
    void seekToLast() override;
    // 由有效位置推进一步，调用方需重新取键值视图。
    void next() override;
    // 将引擎遍历故障映射为读取失败。
    Result<Void> status() const override;
    // 区分可读取的位置与未定位或已耗尽的位置。
    bool valid() const override;
    // 暴露当前键的借用视图，不复制引擎数据。
    std::string_view key() const override;
    // 当前值由游标提供，跨步使用应先复制。
    std::string_view value() const override;
    // 析构原生资源后复用外层对象的内存。
    void destroy() override;

   private:
    // 迭代器由包装对象独占，使用期间底层库必须存活。
    std::unique_ptr<rocksdb_internal::Iterator> iterator_;
  };
  // 建立按当前预读量配置的游标，底层创建失败时返回空指针。
  IteratorPtr createIterator() override;

  // create a RocksDB instance.
  // 返回已完成初始化的实例，打开失败不交出半初始化对象。
  static std::unique_ptr<RocksDBStore> create(const Config &config, const Options &options);

 protected:
  // initialize rocksdb.
  // 组装数据库与块表参数，失败时返回带原因的打开错误。
  Result<Void> init(const Options &optionsIn);

 private:
  // 在实例存活期间借用配置，写入和扫描可以读取新设置。
  const Config &config_;
  // 持有打开成功的原生数据库，实例释放时一并关闭。
  std::unique_ptr<rocksdb_internal::DB> db_;
};

}  // namespace hf3fs::kv
