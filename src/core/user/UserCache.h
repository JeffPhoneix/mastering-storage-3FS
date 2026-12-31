#pragma once

#include "common/utils/ConfigBase.h"
#include "common/utils/LockManager.h"
#include "common/utils/RobinHood.h"
#include "common/utils/UtcTime.h"
#include "fbs/core/user/User.h"

namespace hf3fs::core {
// 附加组以协议中的组号随用户属性一起缓存。
using flat::Gid;
// 用户号同时用作桶选择参数和桶内查找键。
using flat::Uid;
// 查到用户时缓存整份属性，令牌校验和按用户号查询组信息共用这份记录。
using flat::UserAttr;
// 请求身份由认证层填充，缓存只按用户号存储属性。
using flat::UserInfo;

// 每个 UserStoreEx 持有一份本地缓存，分别记录查到用户和确认用户不存在的结果。
class UserCache {
 public:
  // 构造时确定分桶规模，查询时按当前配置判断两类记录是否过期。
  struct Config : ConfigBase<Config> {
    // 桶数要求为正素数，默认让锁和映射共用 127 个下标。
    CONFIG_ITEM(buckets, 127u, ConfigCheckers::isPositivePrime<uint32_t>);
    // 默认五分钟内可重复使用已查到的属性，期间数据库变更可能尚不可见。
    CONFIG_HOT_UPDATED_ITEM(exist_ttl, 5_min);
    // 缺失标记默认十秒后过期，期间即使已创建用户，查询仍可能返回不存在。
    CONFIG_HOT_UPDATED_ITEM(inexist_ttl, 10_s);
  };

  // 构造后仍需读取热更新的有效期，调用方须保持配置对象存活。
  explicit UserCache(const Config &cfg)
      // 借用原配置，使已有条目也按最新时限判断。
      : cfg_(cfg),
        // 每个桶分配一把互斥锁，同桶的不同用户也会串行访问。
        lockManager_(cfg.buckets()),
        // 按相同数量创建映射，锁下标可直接定位受保护的桶。
        buckets_(cfg.buckets()) {}

  // 用属性和缺失标记区分命中、已知不存在以及需要查询数据库三种情况。
  struct GetResult {
    // 有值时持有属性副本，离开桶锁后仍可供调用方使用。
    std::optional<UserAttr> attr;
    // 属性为空时，true 表示已查过且不存在，false 表示还需查库。
    bool marked = false;

    // 未缓存或已过期时允许调用方重新查询。
    static GetResult unmarkedNotExist() { return {std::nullopt, false}; }
    // 已确认用户不存在，时限内无需重复读取同一个键。
    static GetResult markedNotExist() { return {std::nullopt, true}; }
    // 将命中的属性交给结果对象，清除缺失语义。
    static GetResult exist(UserAttr attr) { return {std::move(attr), false}; }
  };

  // 按用户号查询并顺便淘汰过期记录，所有返回路径都会释放桶锁。
  GetResult get(Uid id) {
    // 查询可能删除过期项，须与同桶写入和清理互斥。
    auto lock = lockManager_.lock(id);
    // 拿锁后再读取时钟，使等待锁的时间也计入缓存年龄。
    auto now = SteadyClock::now();
    // 用与加锁相同的哈希取模规则定位映射。
    auto &bucket = buckets_[lockManager_.idx(id)];

    // 只查找已有记录，避免为未查询过的用户创建缺失标记。
    auto it = bucket.find(id);
    // 桶中无记录时无法断定数据库中也没有用户。
    if (it == bucket.end()) return GetResult::unmarkedNotExist();

    // 借用桶内条目直到复制属性或删除记录。
    auto &entry = it->second;
    // 正向结果和缺失标记分别按各自时限检查。
    if (expired(entry, now)) {
      // 在锁内删除旧项，避免误删并发写入的新值。
      bucket.erase(it);
      // 两类记录过期后都按未命中返回，由调用方在锁外查库。
      return GetResult::unmarkedNotExist();
    }

    // 只有有效的正向记录才能提供认证所需的属性。
    if (entry.attr)
      // 锁内复制属性，后续清理不会使返回值失效。
      return GetResult::exist(*entry.attr);
    else
      // 有效空项让上层直接返回用户不存在。
      return GetResult::markedNotExist();
  }

  // 将一次成功查询的结果写回，空值表示该用户确实不存在。
  void set(Uid id, std::optional<UserAttr> attr) {
    // 与查询和清空共用桶锁，使时间戳与属性成对更新。
    auto lock = lockManager_.lock(id);
    // 只改动该用户哈希对应的映射。
    auto &bucket = buckets_[lockManager_.idx(id)];
    // 同一用户的并发查库可能乱序完成，最后写回的结果覆盖前值，不比较事务读版本。
    auto &entry = bucket[id];
    // 从本地写入时刻起计算有效期，不计入此前的事务等待。
    auto now = SteadyClock::now();
    // 即使写回的仍是空值也重置计时起点。
    entry.setTs = now;
    // 移入查询结果，可在正向记录和缺失标记之间切换。
    entry.attr = std::move(attr);
  }

  // 供元数据服务按用户移除当前缓存结论。
  void clear(Uid id) {
    // 只排斥同桶操作，已离开缓存去读库的请求仍可稍后回填。
    auto lock = lockManager_.lock(id);
    // 与查询使用相同下标，避免遍历无关桶。
    auto &bucket = buckets_[lockManager_.idx(id)];
    // 无论原先是否存在属性，都移除该用户的缓存记录。
    bucket.erase(id);
  }

  // 全量清理逐桶生效，已清过的桶可在本次遍历结束前再次写入。
  void clear() {
    // 每轮处理一个锁下标，离开循环体即释放当前锁。
    for (uint32_t i = 0; i < lockManager_.numBuckets(); ++i) {
      // 按桶号直接取锁，与按用户号定位到此桶的读写互斥。
      auto lock = lockManager_.lock_at(i);
      // 仅访问本轮锁保护的映射。
      auto &bucket = buckets_[i];
      // 同时清除用户属性和不存在标记。
      bucket.clear();
    }
  }

  // 分两轮收集和复查过期项，两轮之间允许其他请求更新缓存。
  void clearRetired() {
    // 候选表只保存用户号，不保留可能因解锁而失效的迭代器。
    std::vector<Uid> uids;
    // 第一轮依次收集各桶的过期用户号。
    for (uint32_t i = 0; i < lockManager_.numBuckets(); ++i) {
      // 遍历期间阻止同桶增删导致迭代器失效。
      auto lock = lockManager_.lock_at(i);
      // 本轮只读取当前锁对应的桶。
      auto &bucket = buckets_[i];
      // 同一桶的候选项共用一次单调时钟采样。
      auto now = SteadyClock::now();
      // 逐项检查属性和缺失标记，暂不改动映射。
      for (const auto &[id, entry] : bucket) {
        // 只把此刻达到时限的用户号加入跨桶候选表。
        if (expired(entry, now)) uids.push_back(id);
      }
    }
    // 没有候选项时跳过第二轮加锁。
    if (!uids.empty()) {
      // 第二轮重新走过所有桶，候选表并未按桶拆分。
      for (uint32_t i = 0; i < lockManager_.numBuckets(); ++i) {
        // 重新取得该桶的锁，第一轮解锁后记录可能已被替换或删除。
        auto lock = lockManager_.lock_at(i);
        // 复查范围局限于当前映射，其他桶的记录在这里不可见。
        auto &bucket = buckets_[i];
        // 重新采样以判断最新条目的存活时间。
        auto now = SteadyClock::now();
        // 对每个桶都遍历完整候选表，其中可能包含其他桶的用户号。
        for (auto id : uids) {
          // 用户号属于其他桶或已被清除时，查找会返回尾迭代器。
          auto it = bucket.find(id);
          // 此处直接解引用查找结果，即使没有并发删除，跨桶查找未命中也会解引用尾迭代器。
          if (expired(it->second, now)) bucket.erase(it);
        }
      }
    }
  }

 private:
  // 一个用户号对应一次查库结论及其在本进程的写入时刻。
  struct Entry {
    // 空属性表示已知不存在，与桶中完全没有该键含义不同。
    std::optional<UserAttr> attr;
    // 单调时间只用于计算缓存年龄，令牌截止时间另用 UTC 判断。
    SteadyTime setTs;
  };

  // 用本轮采样时间减去最近一次写入时间，读取命中不会续期。
  bool expired(const Entry &entry, SteadyTime now) const {
    // 根据是否保存属性选取热更新时限，并统一换算为微秒。
    auto timeout = entry.attr ? cfg_.exist_ttl().asUs() : cfg_.inexist_ttl().asUs();
    // 恰好达到时限即视为过期。
    return now - entry.setTs >= timeout;
  }

  // 每个映射独立保存分配给该桶的用户记录。
  using Bucket = robin_hood::unordered_node_map<Uid, Entry>;

  // 配置由外部持有，缓存不复制热更新项。
  const Config &cfg_;
  // 互斥锁只覆盖本地桶访问，不跨越异步查库。
  UniqueLockManager lockManager_;
  // 桶向量在构造时定长，与锁数组按下标一一对应。
  std::vector<Bucket> buckets_;
};
}  // namespace hf3fs::core
