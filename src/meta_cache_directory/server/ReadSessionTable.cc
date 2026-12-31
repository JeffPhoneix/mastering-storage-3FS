#include "meta_cache_directory/server/ReadSessionTable.h"

#include <algorithm>

namespace hf3fs::meta_cache_directory::server {

// 分片首次收到有效请求时建立内存表，后续实例沿用同一套桶和锁。
ReadSessionTable::ReadSessionTable(uint32_t ttlSeconds)
    // 保存目录服务已向上取整的保护秒数，插入回收和后台清扫共用它。
    : ttlSeconds_(ttlSeconds),
      // 一次分配布局规定的全部桶头，后续按分片内桶号直接访问。
      buckets_(ReadSessionLayout::bucketsPerShard()),
      // 每 256 个连续桶分配一把锁，清扫可按同样的边界分段放行前台请求。
      stripes_(std::make_unique<std::mutex[]>(ReadSessionLayout::bucketsPerShard() >> kStripeShift)) {}

// 统计即使没有读者也会常驻的表结构开销。
size_t ReadSessionTable::fixedBytes() const {
  // 固定部分只统计桶头和互斥锁数组，桶内动态容量在扫描时另计。
  return buckets_.size() * sizeof(Bucket) + (buckets_.size() >> kStripeShift) * sizeof(std::mutex);
}

// 调用者在锁内确认键缺失后插入，槽位不足时先尝试复用过期记录的空间。
void ReadSessionTable::insert(Bucket &bucket, uint32_t key, uint32_t now) {
  // 有空位就跳过清理，首次写入容量为零的桶也会进入下面的扩容分支。
  if (bucket.size() == bucket.capacity()) {
    // Reclaim expired entries of a bucket that is being written anyway before allocating more.
    // `now` is a receipt stamp, rounded up, so the true time may be up to a second earlier:
    // keep entries that expire exactly at `now`.
    // 例如在 400.2 秒收到上报时 now 为 401，截止于 401 秒的旧记录仍受保护，只能删除截止秒小于 401 的记录。
    erase_if(bucket, [&](const auto &entry) { return uint64_t(entry.second) + ttlSeconds_ < now; });
    // Grow by 1.25x instead of the vector's 2x to bound spare capacity.
    // 回收后仍满才扩容，按当前大小的四分之一向下取整且至少增加四个槽位。
    if (bucket.size() == bucket.capacity()) bucket.reserve(bucket.size() + std::max<size_t>(bucket.size() / 4, 4));
  }
  // 在清理或扩容完成后重新定位插入点，避免使用向量搬移前的迭代器。
  bucket.emplace_hint(bucket.lower_bound(key), key, now);
}

// 逐个合并本批 inode 的接收秒，单个键的查找与更新在同一临界区完成。
void ReadSessionTable::record(std::span<const uint64_t> inodes, uint32_t now) {
  // 每轮只持有一个锁分区，整批更新对并发查询逐键可见。
  for (auto inode : inodes) {
    // 分片归属已经由上层验证，这里只需定位桶和桶内唯一键。
    const auto location = ReadSessionLayout::locate(inode);
    // 与查询和清扫互斥，防止检查键是否存在后又被其他线程插入或删除。
    std::lock_guard lock(stripe(location.bucket));
    // 桶数组长度固定，持锁期间可以安全修改该桶的有序向量。
    auto &bucket = buckets_[location.bucket];
    // 同一 inode 的所有读者共用一个键，续报只更新接收秒，不累计读者数。
    auto it = bucket.find(location.key);
    // 只有键缺失时才需要为这次上报寻找新槽位。
    if (it == bucket.end()) {
      // 沿用当前锁完成必要的回收和插入，避免重复创建同一条记录。
      insert(bucket, location.key, now);
    // 已有记录只接受更晚的接收秒，防止迟获锁的旧上报缩短保护期。
    } else if (it->second < now) {
      // Reports may take the lock in a different order from their stamps.
      it->second = now;
    }
  }
}

// 从指定 inode 所在桶复制接收秒，把是否仍受保护留给查询方判断。
std::optional<uint32_t> ReadSessionTable::find(uint64_t inode) const {
  // 沿用上报时的布局拆分编号，确保查找落到写入时的桶和键。
  const auto location = ReadSessionLayout::locate(inode);
  // 读操作也需持锁，插入扩容和清扫收缩都可能使迭代器失效。
  std::lock_guard lock(stripe(location.bucket));
  // 只读访问目标桶，不为未命中的查询分配条目。
  const auto &bucket = buckets_[location.bucket];
  // 在有序桶中按键搜索，查找本身不清理过期项。
  auto it = bucket.find(location.key);
  // 未上报或已被清除都返回缺失，避免用可能有效的秒值充当哨兵。
  if (it == bucket.end()) return std::nullopt;
  // 解锁前复制时间戳，调用者不持有可能随清扫失效的引用。
  return it->second;
}

// 清扫后释放空桶的条目空间，非空桶允许保留一步扩容所需的余量。
void ReadSessionTable::trim(Bucket &bucket) {
  // 以删除后的实际键数计算下一次扩容的步长。
  const auto size = bucket.size();
  // 空桶无需为后续插入保留上次高峰时申请的空间。
  if (size == 0) {
    // 把旧存储交换给临时空桶，由临时对象析构释放底层容量。
    Bucket().swap(bucket);
  // 非空桶只有富余容量超过一次扩容步长才收缩，等于阈值时保持原状。
  } else if (bucket.capacity() > size + std::max<size_t>(size / 4, 4)) {
    // Shrink only past one growth step, so a stable bucket is not reallocated every sweep.
    // 在锁内请求收缩向量，避免并发查找访问搬移中的条目。
    bucket.shrink_to_fit();
  }
}

// 按统一截止秒逐段清理整张分片表，顺带采集回收后的用量。
ReadSessionTable::Usage ReadSessionTable::sweep(uint32_t now) {
  // 先计入所有桶头和锁，即使没有分配过条目也有这部分开销。
  Usage usage{0, fixedBytes()};
  // 按锁下标使用的位移还原每把锁覆盖的桶数。
  constexpr size_t kPerStripe = size_t{1} << kStripeShift;
  // 每轮跨过一个完整锁分区，进入下一轮前释放上一把锁。
  for (size_t begin = 0; begin < buckets_.size(); begin += kPerStripe) {
    // 起始桶对应的锁覆盖本轮全部桶，其他分区仍可独立上报和查询。
    std::lock_guard lock(stripe(begin));
    // 布局的桶总数是分区大小的整数倍，内层恰好扫到本分区末尾。
    for (size_t i = begin; i < begin + kPerStripe; ++i) {
      // 直接修改表内桶，使删除和容量调整在解锁后对查找可见。
      auto &bucket = buckets_[i];
      // 容量为零的桶没有条目或动态开销，桶头已计入固定字节数。
      if (bucket.capacity() == 0) continue;
      // 清扫时间已向下取整，截止秒等于本轮时间的记录也已失效。
      erase_if(bucket, [&](const auto &entry) { return expired(entry.second, now); });
      // 先根据保留的键数释放多余空间，再统计实际留下的容量。
      trim(bucket);
      // 在锁内累计清扫后仍留在该桶的记录数。
      usage.entries += bucket.size();
      // 按实际容量而非有效键数计算动态字节数，计入预留的空槽。
      usage.bytes += bucket.capacity() * sizeof(Bucket::value_type);
    }
  }
  // 各分区依次解锁，返回值反映各自清扫时的用量，不能当作同一时刻的快照。
  return usage;
}

ReadSessionTable::Usage ReadSessionTable::usage() const {
  Usage usage{0, fixedBytes()};
  constexpr size_t kPerStripe = size_t{1} << kStripeShift;
  for (size_t begin = 0; begin < buckets_.size(); begin += kPerStripe) {
    std::lock_guard lock(stripe(begin));
    for (size_t i = begin; i < begin + kPerStripe; ++i) {
      usage.entries += buckets_[i].size();
      usage.bytes += buckets_[i].capacity() * sizeof(Bucket::value_type);
    }
  }
  return usage;
}

}  // namespace hf3fs::meta_cache_directory::server
