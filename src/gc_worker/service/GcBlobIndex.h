#pragma once

#include <cstddef>
#include <string_view>

#include "GcWorkerTypes.h"
#include "common/utils/RobinHoodUtils.h"

namespace hf3fs::gc_worker::server {

/// Non-owning index used only while merging replica metadata. Indexed entries
/// must stay at the same addresses, and their physical table/key must not change
/// until the index is destroyed. Other metadata may be updated through find().
// mergeAccessTimesFromOtherTargets 跨分页等待复用同一索引，返回后 evictByRules 才能原地排序清单。
class GcBlobIndex {
 public:
  // find 只在查找期间借用表名和页内键，索引不会保存这两个视图。
  struct Lookup {
    // 使用副本实际列出的物理表名，避免虚拟表映射把不同来源的同名键合并。
    std::string_view table;
    // 对应 KvBlobKey 的完整逻辑键，单用根键无法区分同根下的多个对象。
    std::string_view key;
  };

  // 按头副本列出的条目数预留桶位，减少批量建索引时的扩容。
  explicit GcBlobIndex(size_t expectedSize) { entries_.reserve(expectedSize); }

  // 借用清单中地址稳定的条目，合并期间不得改写参与哈希的表名和键。
  void insert(BlobEntry *entry) {
    // 集合按物理表和逻辑键判重，即使指针不同也可能命中已有条目。
    auto [it, inserted] = entries_.insert(entry);
    // 同一指针重复插入无需操作，只有同键指向另一条记录时才替换。
    if (!inserted && *it != entry) {
      // Keep the last entry for a duplicate physical key, as the old index did.
      // 只移除旧指针，旧条目仍留在清单中，computeAccessStats 遍历时仍会采样。
      entries_.erase(it);
      // 后续副本的访问数据只会合并到最后插入的同键记录。
      entries_.insert(entry);
    }
  }

  // 合并协程按目标逐页查找，命中后由 BlobEntry::mergeAccessStats 分别更新主次时间戳和次数的最大值。
  BlobEntry *find(Lookup key) const {
    // 直接以物理表和逻辑键探测指针集合，无需构造临时 BlobEntry。
    auto it = entries_.find(key);
    // 头副本未列出的键返回空指针，合并方跳过它而不补建删除候选。
    return it == entries_.end() ? nullptr : *it;
  }

  // 返回不同物理表与逻辑键组合的数量，重复插入不会增加此值。
  size_t size() const { return entries_.size(); }

 private:
  // 统一从清单条目提取查找键，排除会在合并过程中变化的访问字段。
  static Lookup lookup(const BlobEntry *entry) { return {entry->physicalTable, entry->blobKey.key}; }

  // 使清单指针和副本查询视图对同一物理对象产生相同的哈希值。
  struct Hash {
    // 允许集合用存储类型之外的 Lookup 参与哈希查找。
    using is_transparent = void;

    // 按表名再按键内容组合哈希，字符串的存储地址不影响结果。
    size_t operator()(Lookup key) const { return robinhoodCombineHash(key.table, key.key); }
    // 插入指针时也走视图的哈希路径，保证查询能定位到同一组桶。
    size_t operator()(const BlobEntry *entry) const { return (*this)(lookup(entry)); }
  };

  // 哈希冲突时按两个字符串的内容判等，兼容插入和异构查询。
  struct Equal {
    // 向集合声明比较器接受指针与查询视图的混合参数。
    using is_transparent = void;

    // 只有物理表和逻辑键同时相同才算同一对象。
    bool operator()(Lookup lhs, Lookup rhs) const { return lhs.table == rhs.table && lhs.key == rhs.key; }
    // 建索引时按键内容识别来自不同地址的重复条目。
    bool operator()(const BlobEntry *lhs, const BlobEntry *rhs) const { return (*this)(lookup(lhs), lookup(rhs)); }
    // 存储项在左时仅需将左侧指针转为视图。
    bool operator()(const BlobEntry *lhs, Lookup rhs) const { return (*this)(lookup(lhs), rhs); }
    // 查询项在左时沿用相同的判等条件，保持比较对称。
    bool operator()(Lookup lhs, const BlobEntry *rhs) const { return (*this)(lhs, lookup(rhs)); }
  };

  // Only an entry pointer is stored per bucket; table and key bytes stay in the
  // blob list. At large blob counts, 90% occupancy avoids doubling 2^25 buckets.
  // 按最高九成装载率保存非拥有指针，集合销毁时不会释放后续统计仍需的条目。
  robin_hood::unordered_flat_set<BlobEntry *, Hash, Equal, 90> entries_;
};

}  // namespace hf3fs::gc_worker::server
