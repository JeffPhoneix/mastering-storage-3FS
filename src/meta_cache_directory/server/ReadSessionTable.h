#pragma once

#include <cstddef>
#include <cstdint>
#include <folly/sorted_vector_types.h>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <vector>

#include "meta_cache_directory/common/ReadSessionLayout.h"

namespace hf3fs::meta_cache_directory::server {

// The read sessions of one shard: inode key -> last receipt second. Stamps are
// BootClock seconds rounded up, so protection never ends early.
//
// ReadSessionLayout spreads inodes over 2^18 buckets per shard; each bucket is a
// folly::sorted_vector_map<uint32_t, uint32_t>, 8 bytes per inode. Buckets stay
// small, so lookups are a short binary search and inserts a short memmove.
// A full bucket first drops its expired entries and then grows by 1.25x rather
// than the vector's 2x; sweeps trim spare capacity. Lock stripes each cover 256
// contiguous buckets, so a sweep takes one lock per stripe.
// 单个逻辑分片的内存表只保存每个 inode 最近的接收秒，多个读者共用一条记录。
class ReadSessionTable {
 public:
  // 分片号和桶号由低 25 位置换得到，桶内用 57 位 inode 号的高 32 位作键，值为接收秒。
  using Bucket = folly::sorted_vector_map<uint32_t, uint32_t>;
  // 桶号右移八位得到锁下标，连续 256 个桶共享一把互斥锁。
  static constexpr uint32_t kStripeShift = 8;

  // An entry with `stamp + ttlSeconds <= now` is expired.
  // 建表时固定保护秒数并分配桶头和锁，各桶的条目空间按需申请。
  explicit ReadSessionTable(uint32_t ttlSeconds);

  // Ids must not exceed ReadSessionLayout::kMaxId. A stamp only moves forward.
  // 调用方先核对分片归属，now 是整批向上取整的接收秒，已有记录只取两次上报中较晚的值。
  void record(std::span<const uint64_t> inodes, uint32_t now);
  // The stamp regardless of expiry, or nullopt when absent.
  // 返回接收秒的副本，查询方用本批时间判定有效性，无须等待清扫。
  std::optional<uint32_t> find(uint64_t inode) const;

  // 汇集各锁分区检查时的用量，各分区的采样时刻可以不同。
  struct Usage {
    // 累计仍占用桶内位置的键数，未清扫时可能包含已过期记录。
    size_t entries = 0;
    // 按字节累计桶头、互斥锁和已分配槽位，包含空闲容量。
    size_t bytes = 0;  // bucket headers, lock stripes and allocated entry capacity
  };
  // Drops expired entries, trims spare capacity, and reports the remaining usage.
  // 传入向下取整的启动时钟秒，清除截至该秒已到期的记录并统计剩余空间。
  Usage sweep(uint32_t now);
  // Current usage without sweeping, for tests and diagnostics.
  Usage usage() const;

 private:
  // 此处的 now 已向下取整，满桶插入用的是向上取整的接收秒，不能复用这个含等号的判断。
  bool expired(uint32_t stamp, uint32_t now) const { return uint64_t(stamp) + ttlSeconds_ <= now; }
  // 读写和清扫都由桶号定位同一把锁，防止遍历时底层向量搬移。
  std::mutex &stripe(size_t bucket) const { return stripes_[bucket >> kStripeShift]; }
  // 调用方持有对应锁并确认键不存在，只有桶满时才顺带清理该桶的过期记录。
  void insert(Bucket &bucket, uint32_t key, uint32_t now);
  // 清扫在锁内按剩余条目数决定释放空桶或收缩过大的向量。
  static void trim(Bucket &bucket);
  // 计算与条目数量无关的桶头和锁数组字节数。
  size_t fixedBytes() const;

  // 表内所有接收秒都按该固定时长推算保护截止点。
  const uint32_t ttlSeconds_;
  // 按分片内桶号直接寻址，桶数组长度固定，桶内有序向量可扩缩。
  std::vector<Bucket> buckets_;
  // 本表独占锁数组，锁的生命周期覆盖所有桶内查找和容量调整。
  std::unique_ptr<std::mutex[]> stripes_;
};

}  // namespace hf3fs::meta_cache_directory::server
