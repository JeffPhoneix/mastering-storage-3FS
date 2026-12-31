#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <folly/container/EvictingCacheMap.h>
#include <folly/hash/Hash.h>
#include <optional>

#include "common/utils/Duration.h"
#include "common/utils/Shards.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"
#include "fbs/meta/Schema.h"

namespace hf3fs::meta::server {

// Best-effort replay of committed sync/close results; eviction or restart permits reexecution.
// 同步和关闭重试可重放本机保存的成功应答，过期、淘汰或进程重启后仍可能重新执行。
class ResultCache {
 public:
  // 按请求编号散列到 64 个独立加锁的分片。
  static constexpr size_t kNumShards = 64;
  // 默认上限为整个实例一百万条结果。
  static constexpr size_t kDefaultMaxEntries = 1'000'000;
  // 限制单条结果的最长重放窗口，访问不会延长该窗口。
  static constexpr Duration kMaxTtl = 10_min;

  // 同一请求编号用于同步和关闭时分别匹配各自的应答。
  enum class Method : uint8_t { Sync, Close };

  // 批处理从原请求提取五个字段，只有完整身份一致才能复用结果。
  struct Key {
    // 客户端实例编号隔离不同来源的请求。
    Uuid clientId;
    // 请求编号既用于重试匹配，也单独决定分片位置。
    Uuid requestId;
    // 区分同步与关闭的应答语义。
    Method method;
    // 限定结果所属的目标文件。
    InodeId inode;
    // 按请求用户隔离相同文件上的操作。
    flat::Uid user;

    // 哈希相同时仍要逐字段比较，不能仅凭请求编号命中。
    bool operator==(const Key &) const = default;
  };

  // 容量为零时禁用重放，否则将配置的有效期截到十分钟以内。
  explicit ResultCache(size_t maxEntries = kDefaultMaxEntries, Duration ttl = kMaxTtl)
      : ttl_(maxEntries ? std::min(ttl, kMaxTtl) : 0_s) {
    // 非正有效期不分配任何结果表。
    if (ttl_ <= 0_s) return;
    // 逐片分配总条数，避免每片向上取整导致超出总额。
    for (size_t i = 0; i < kNumShards; ++i) {
      // 整除后的余数分给最前面的若干片，每片多一条。
      auto quota = maxEntries / kNumShards + (i < maxEntries % kNumShards);
      // folly interprets zero capacity as unlimited; leave zero-quota shards empty.
      // 仅在有配额的片锁内构造淘汰表，避免零容量被解释为无限。
      if (quota) shards_.withLockAt([&](auto &cache) { cache.emplace(quota); }, i);
    }
  }

  // 入队前和批次取得执行权后都可查重，后一次可命中排队期间前批发布的应答。
  std::optional<meta::Inode> get(const Key &key,
                                 std::optional<SteadyTime> now = std::nullopt,
                                 bool *timesCommitted = nullptr) {
    // 禁用或身份不完整时直接让批处理继续执行原请求。
    if (ttl_ <= 0_s || !valid(key)) return std::nullopt;
    // 按请求编号锁定单片，查找、过期删除与结果复制期间不能被另一次发布替换。
    return shards_.withLock(
        [&](auto &cache) -> std::optional<meta::Inode> {
          // 请求落到零配额片时无法重放。
          if (!cache) return std::nullopt;
          // 用传入时刻或锁内取得的单调时间判断是否过期。
          const auto timestamp = now.value_or(SteadyClock::now());
          // 用完整键查找，同时提升记录的最近使用顺序。
          auto iter = cache->find(key);
          // 已被淘汰的结果与从未发布的结果都按未命中处理。
          if (iter == cache->end()) return std::nullopt;
          // 到达截止时刻即失效，不能再用旧应答跳过执行。
          if (iter->second.expiresAt <= timestamp) {
            // 持锁清除过期记录，释放该片的一个名额。
            cache->erase(iter);
            return std::nullopt;
          }
          // 仅命中且调用方需要时写回时间状态，失败不改输出参数。
          if (timesCommitted) *timesCommitted = iter->second.timesCommitted;
          // 锁内复制原应答的属性，调用方据此重建响应，原响应的版本标签未保存在这里。
          return iter->second.inode;
        },
        // 分片只取请求编号，同片内再区分其他身份字段。
        key.requestId);
  }

  // Publish only after commit. Hits promote recency, never replace the result or renew expiry.
  // 等待项在唤醒调用者前尝试保存成功应答，返回假不影响本次应答。
  bool put(const Key &key,
           const meta::Inode &inode,
           std::optional<SteadyTime> now = std::nullopt,
           bool timesCommitted = true) {
    // 拒绝无效身份或目标编号不符的应答，防止重试拿到其他文件的状态。
    if (ttl_ <= 0_s || !valid(key) || inode.id != key.inode) return false;
    // 片锁覆盖检查旧结果和插入全过程，两个重复发布者不能同时通过检查。
    return shards_.withLock(
        [&](auto &cache) {
          // 零配额分片直接放弃保存，本次提交结果仍可正常应答。
          if (!cache) return false;
          // 以本次发布时间为新记录计算有效期。
          const auto timestamp = now.value_or(SteadyClock::now());
          // 同键查找会提升旧记录的最近使用顺序。
          auto iter = cache->find(key);
          // 已有记录时先区分仍可重放的结果与到期残留。
          if (iter != cache->end()) {
            // 保留窗口内首次发布的结果及截止时刻。
            if (iter->second.expiresAt > timestamp) return false;
            // 移除过期副本后才允许同键开启新的重放窗口。
            cache->erase(iter);
          }
          // DataSync 快速路径也会走到这里，重放的长度可能是延迟确认值，不能据此回填持久化属性。
          cache->set(key, Entry{timestamp + ttl_, inode, timesCommitted});
          // 仅实际写入新记录才报告成功。
          return true;
        },
        key.requestId);
  }

  // MetaOperator 每分钟发起一次清理，各片按同一时刻判断过期，返回本轮删除总数。
  size_t pruneExpired(SteadyTime now = SteadyClock::now()) {
    // 跨片累计实际删除的记录数。
    size_t removed = 0;
    // 逐片持锁扫描，切换分片时前一片已允许读写。
    shards_.iterate([&](auto &cache) {
      // 跳过未分配结果表的分片。
      if (!cache) return;
      // LRU promotion means expiry order differs from recency order: inspect every entry.
      // 最近访问顺序与过期顺序不同，遇到有效记录也要继续扫描。
      for (auto iter = cache->begin(); iter != cache->end();) {
        // 使用与查询相同的到期边界，恰好到期也要删除。
        if (iter->second.expiresAt <= now) {
          // 删除后用返回的后继继续，避免递增失效迭代器。
          iter = cache->erase(iter);
          ++removed;
        } else {
          ++iter;
        }
      }
    });
    return removed;
  }

  // 汇总当前占用条数，包含尚未清理的过期记录。
  size_t size() const {
    size_t entries = 0;
    // 依次获取各片锁，合计值不代表全表同一瞬间的快照。
    shards_.iterate([&](const auto &cache) {
      // 只累加已经构造的结果表。
      if (cache) entries += cache->size();
    });
    return entries;
  }

 private:
  // 一条记录保存还原应答所需的状态与独立的失效时间。
  struct Entry {
    // 单调时钟上的绝对截止时刻，命中不刷新。
    SteadyTime expiresAt;
    // 保留原请求完成时的属性，即使文件随后变化也重放当时结果。
    meta::Inode inode;
    // 同步重放时恢复原确认位，无时间事件也可为真，关闭应答忽略此位。
    bool timesCommitted;
  };

  // 分片内按完整请求身份散列，字段与相等比较一致。
  struct KeyHash {
    // 将方法枚举按底层整数参与组合哈希。
    size_t operator()(const Key &key) const {
      return folly::hash::hash_combine(key.clientId,
                                       key.requestId,
                                       static_cast<uint8_t>(key.method),
                                       key.inode,
                                       key.user);
    }
  };

  // 只接受能够标识客户端和单次请求的同步或关闭操作。
  static bool valid(const Key &key) {
    // 任一编号全零都无法可靠区分重试与新请求。
    return key.clientId != Uuid::zero() && key.requestId != Uuid::zero() &&
           (key.method == Method::Sync || key.method == Method::Close);
  }

  // 每片用最近使用顺序限制驻留条数。
  using Cache = folly::EvictingCacheMap<Key, Entry, KeyHash>;
  // 构造时确定统一有效期，非正值同时关闭查询和发布。
  const Duration ttl_;
  // 可选表表示分片是否有配额，常量统计接口也需要逐片加锁。
  mutable Shards<std::optional<Cache>, kNumShards> shards_;
};

}  // namespace hf3fs::meta::server
