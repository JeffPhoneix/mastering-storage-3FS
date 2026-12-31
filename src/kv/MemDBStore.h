#pragma once

#include <map>
#include <mutex>

#include "kv/KVStore.h"

namespace hf3fs::kv {

// 每个实例用一张有序表保存全部键值，实例销毁即丢弃数据。
class MemDBStore : public KVStore {
 public:
  // 构造时只绑定配置，无需打开目录或恢复历史记录。
  MemDBStore(const Config &config)
      : config_(config) {}

  // get value corresponding to key.
  // 在同一临界区完成精确查找和值复制。
  Result<std::string> get(std::string_view key) final {
    // 与覆盖、删除及批量提交互斥，避免取值时节点被改写或移除。
    auto lock = std::unique_lock(mutex_);
    // 按视图的完整长度构造查询键，保留其中的零字节。
    auto it = map_.find(std::string{key});
    // 尾后位置表示没有完全相同的键。
    if (it == map_.end()) {
      // 返回缺键错误，局部锁随早退释放。
      return makeError(StatusCode::kKVStoreNotFound);
    }
    // 返回值持有副本，解锁后其他线程改表不影响本次结果。
    return it->second;
  }

  // get the first key which is greater than input key.
  // 按键序访问连续的前缀区间，可选地返回下一条未处理记录的键。
  Result<Void> iterateKeysWithPrefix(std::string_view prefix,
                                     uint32_t limit,
                                     IterateFunc func,
                                     std::optional<std::string> *nextValidKey = nullptr) final {
    // 整段扫描连同回调都占用本库的非递归锁，回调不可重入同库加锁操作。
    auto lock = std::unique_lock(mutex_);
    // 从不小于前缀的第一项起步，包含与前缀完全相等的键。
    auto it = map_.lower_bound(std::string{prefix});
    // 每次成功回调才计数并前移，零限额时保留初始位置供续读检查。
    for (auto i = 0u; i < limit && it != map_.end(); ++i, ++it) {
      // 下界只保证顺序，还要逐项确认键以指定字节串开头。
      if (it->first.starts_with(prefix)) {
        // 在锁内借出节点内容，回调出错直接解锁返回并跳过续读键赋值。
        RETURN_ON_ERROR(func(it->first, it->second));
      } else {
        // 有序表中匹配项连续，遇到首个不匹配项即可结束。
        break;
      }
    }
    // 仅在请求续读且当前位置仍匹配时写出，其他情况保留调用方原值。
    if (nextValidKey && it != map_.end() && it->first.starts_with(prefix)) {
      // 复制键使其在解锁和节点删除后仍可使用。
      *nextValidKey = it->first;
    }
    // 正常到尾、前缀耗尽或达到限额都算成功。
    return Void{};
  }

  // put a key-value pair.
  // 内存写没有落盘阶段，因此忽略接口传入的同步标志。
  Result<Void> put(std::string_view key, std::string_view value, bool) final {
    // 用整表锁防止扫描看到插入与赋值之间的状态。
    auto lock = std::unique_lock(mutex_);
    // 表内保存键值副本，同键再写直接替换原值。
    map_[std::string{key}] = value;
    // 退出临界区后其他加锁读者即可观察此次修改。
    return Void{};
  }

  // remove a key-value pair.
  // 只在持锁期间删除当前记录，重复删除也会移除两次调用间重新写入的值。
  Result<Void> remove(std::string_view key) final {
    // 与持有节点视图的扫描互斥，避免提前销毁节点。
    auto lock = std::unique_lock(mutex_);
    // 忽略移除计数，缺键也返回成功。
    map_.erase(std::string{key});
    return Void{};
  }

  // batch operations.
  // 用有序操作列表保留同一键在批次内的多次变更。
  class MemBatchOperations : public BatchOperations {
   public:
    // 只借用目标库，构造批次时还不需要占用表锁。
    MemBatchOperations(MemDBStore &db)
        : db_(db) {}
    // put a key-value pair.
    // 将覆盖操作留到提交时执行，追加阶段不影响查询。
    void put(std::string_view key, std::string_view value) override {
      // 同时复制键和值，使批次独立于调用方的临时缓冲区。
      writeBatch_.emplace_back(std::string{key}, std::string{value});
    }
    // remove a key.
    // 用缺失的可选值标记删除，空字符串仍可作为正常值写入。
    void remove(std::string_view key) override { writeBatch_.emplace_back(std::string{key}, std::nullopt); }
    // clear a batch operations.
    // 清空待执行列表不会回滚上一次提交。
    void clear() override { writeBatch_.clear(); }
    // commit a batch of operations.
    // 一次锁定目标表并顺序执行全部变更。
    Result<Void> commit() override {
      // 表锁排除同库读写，调用方仍需避免在提交期间并发追加或清空本批次。
      auto lock = std::unique_lock(db_.mutex_);
      // 按追加顺序重放，后续同键操作可以覆盖前面的效果。
      for (auto &pair : writeBatch_) {
        // 仅凭可选值是否存在区分写入与删除。
        if (pair.second.has_value()) {
          // 将暂存值复制到表中，批次自身仍保留该值。
          db_.map_[std::string{pair.first}] = pair.second.value();
        } else {
          // 删除标记也能移除本批前面刚插入的键。
          db_.map_.erase(std::string{pair.first});
        }
      }
      // 返回时释放表锁但保留列表，再次提交会重复执行。
      return Void{};
    }
    // destroy self.
    // 批次由普通堆分配，销毁时只释放列表及对象本身。
    void destroy() override { delete this; }

   private:
    // 非持有引用用于在提交时找到对应的表和互斥量。
    MemDBStore &db_;
    // 每项由自有键和可选值组成，允许同一个键出现多次。
    std::vector<std::pair<std::string, std::optional<std::string>>> writeBatch_;
  };
  // 为每次调用创建独立的暂存列表。
  BatchOptionsPtr createBatchOps() override {
    // 将堆对象交给接口指针，后续通过虚拟销毁入口释放。
    return BatchOptionsPtr{std::make_unique<MemBatchOperations>(*this).release()};
  }

  // iterator.
  // 游标直接引用原表，整个存活期间独占该库的互斥量。
  class MemIterator : public Iterator {
   public:
    // 先锁住目标库再取得表引用和初始位置。
    MemIterator(MemDBStore &db)
        // 锁随游标保存，构造完成后仍会阻塞同库的点查和提交。
        : lock_(db.mutex_),
          // 借用受锁保护的原表，避免为遍历复制全部键值。
          map_(db.map_),
          // 初始位置无效，调用方必须先定位。
          iterator_(map_.end()) {}
    // 定位到首个不小于目标的键，超出范围则停在尾后。
    void seek(std::string_view key) override { iterator_ = map_.lower_bound(std::string{key}); }
    // 空表的起点等于尾后，可由 valid 识别。
    void seekToFirst() override { iterator_ = map_.begin(); }
    // 仅非空表允许递减尾后迭代器，这里没有空表保护。
    void seekToLast() override { iterator_ = --map_.end(); }
    // 只能从有效节点推进，越过最后一个节点后需重新定位。
    void next() override { ++iterator_; }
    // 内存游标没有引擎读错误，是否到尾另由 valid 表示。
    Result<Void> status() const override { return Void{}; }
    // 未定位和已耗尽都以尾后位置表示。
    bool valid() const override { return iterator_ != map_.end(); }
    // 从有效节点借出键，释放锁后节点可能被删除。
    std::string_view key() const override { return iterator_->first; }
    // 返回节点内的值视图，跨游标保存需自行复制。
    std::string_view value() const override { return iterator_->second; }
    // 删除游标也会析构成员锁，让阻塞的同库操作继续。
    void destroy() override { delete this; }

   private:
    // 由加锁线程在销毁游标时释放，持锁期间不能重入同库读写。
    std::unique_lock<std::mutex> lock_;
    // 引用所属库的键值表，库必须晚于游标销毁。
    std::map<std::string, std::string> &map_;
    // 记录下次读取的节点，尾后位置不可解引用。
    std::map<std::string, std::string>::iterator iterator_;
  };
  // 从创建到销毁一直持有表锁，即使 valid() 已返回假，也要先释放游标才能重入同库读写。
  IteratorPtr createIterator() override { return IteratorPtr{std::make_unique<MemIterator>(*this).release()}; }

 private:
  // 为统一构造接口保留配置引用，内存路径未读取磁盘参数。
  [[maybe_unused]] const Config &config_;
  // 每库一把互斥量，覆盖点查、修改、整批提交与遍历。
  std::mutex mutex_;
  // 自有字符串按键排序，使相同前缀的记录构成连续区间。
  std::map<std::string, std::string> map_;
};

}  // namespace hf3fs::kv
