#pragma once

#include <cstdint>

#include "meta_cache_directory/common/Protocol.h"

namespace hf3fs::meta_cache_directory {

// Read sessions record which inodes clients still have open, so ordinary GC can
// postpone their reclamation. Each inode is owned by exactly one directory
// shard; Meta forwards reports and GC queries there.
//
// A real inode id has 57 significant bits. Its low 25 bits are uniform over
// allocation batches but may repeat strides (for example directories and files
// created alternately), so they pass through a fixed bijection. The top 7 bits
// of the result select the shard, the other 18 a bucket within it, and the
// remaining high 32 id bits are the key stored in that bucket. Because
// (shard, bucket, key) maps back to exactly one inode, answers are exact.
//
// Like the cache bucket mapping, this is a cluster-wide contract: changing it
// requires a new format version.
// Meta 分组与目录查表共用这套映射，避免同一 inode 的续报和回收查询落到不同分片。
struct ReadSessionLayout {
  // 真实 inode 号只取 57 位，超出范围会使桶内键截断。
  static constexpr uint32_t kIdBits = 57;
  // 低 25 位决定存放位置，高位原样保留以区分同一位置上的 inode。
  static constexpr uint32_t kPartitionBits = 25;
  // 分片号占去置换结果的高 7 位，余下 18 位索引读会话桶。
  static constexpr uint32_t kBucketBits = kPartitionBits - Layout::shardBits;
  // ReadSessionStore 在写表或查询前拒绝超过此上限的编号。
  static constexpr uint64_t kMaxId = (uint64_t{1} << kIdBits) - 1;
  // 固定桶内键宽，防止改动分区位数后静默丢失身份信息。
  static_assert(kIdBits - kPartitionBits == 32, "read-session keys are 32-bit");

  // ReadSessionTable 据此分配每片的桶数组并计算分段锁数量。
  static constexpr uint64_t bucketsPerShard() { return uint64_t{1} << kBucketBits; }

  // 三个坐标合起来唯一标识一个合法 inode，单独的桶号不能判断是否仍被持有。
  struct Location {
    // 客户端用此下标从同一份控制快照取目标实例。
    uint32_t shard = 0;
    // ReadSessionTable 将桶号右移 8 位选锁，每 256 个相邻桶共用一把锁，整批续报不会一次锁住所有桶。
    uint32_t bucket = 0;  // within the shard
    // 桶内按原编号的高 32 位查找接收时间，乱序写入时保留较大的启动时钟秒数。
    uint32_t key = 0;
  };

  // A bijection on 25-bit values: xor-shifts and odd multiplications modulo 2^25.
  // 将规律分配的低位打散，同时保留从分区号反推低位的能力。
  static constexpr uint32_t permute(uint32_t x) {
    // 每轮乘法仅保留低 25 位，使结果始终可拆为分片号和片内桶号。
    constexpr uint64_t mask = (uint64_t{1} << kPartitionBits) - 1;
    // 例如编号 1 和 33554433 只有第 25 位不同（从零计），分片和桶相同，桶内键分别为 0 和 1。
    uint64_t v = x & mask;
    // 右移异或把分区高位混入低位，且可从高位逐步还原。
    v ^= v >> 12;
    // 奇数乘数在模二的幂下可逆，截断后不同分区仍互不重合。
    v = (v * 0x9E3779B97F4A7C15ull) & mask;
    // 改变移位距离，让第一轮乘积的高位参与下一轮混合。
    v ^= v >> 13;
    // 第二轮仍在同一取值范围内置换，避免用有碰撞的摘要替代位置。
    v = (v * 0xBF58476D1CE4E5B9ull) & mask;
    // 最后一次异或继续打散桶下标，又不会产生第 26 位。
    v ^= v >> 12;
    // 掩码已限定结果宽度，转回 32 位不会再丢失分区信息。
    return static_cast<uint32_t>(v);
  }

  // `id` must not exceed kMaxId.
  // 调用方负责校验上限，记录与查询都从原始编号重算相同位置。
  static constexpr Location locate(uint64_t id) {
    // 只置换低位，保留其余 32 位供桶内精确比较。
    const auto partition = permute(static_cast<uint32_t>(id & ((uint64_t{1} << kPartitionBits) - 1)));
    // 取置换结果的高位选择负责该 inode 的目录分片。
    return Location{partition >> kBucketBits,
                    // 低位掩码把数组下标限制在当前分片内。
                    partition & static_cast<uint32_t>(bucketsPerShard() - 1),
                    // 原编号去掉分区输入后正好装入桶内键。
                    static_cast<uint32_t>(id >> kPartitionBits)};
  }
  // 客户端分组和服务端归属检查都复用完整定位算法的分片部分。
  static constexpr uint32_t shardOf(uint64_t id) { return locate(id).shard; }
};

}  // namespace hf3fs::meta_cache_directory
