#pragma once

#include <array>
#include <folly/hash/Hash.h>
#include <mutex>

#include "RobinHoodUtils.h"

namespace hf3fs {

// 把 T 分成 N 个独立加锁的实例，同一组键按相同顺序散列到同一分片。
template <class T, std::size_t N>
class Shards {
 public:
  // 依次组合各键的哈希并对非零分片数取余，返回值可供后续按位置加锁。
  auto position(auto &&...args) { return folly::hash::hash_combine_generic(RobinHoodHasher{}, args...) % N; }

  // 已有分片号时直接执行回调，调用者需保证 pos 小于 N。
  auto withLockAt(auto &&f, std::size_t pos) {
    // 只锁定目标下标，其他分片仍可并发访问，回调中不能再次锁定本片。
    auto lock = std::unique_lock(locks_[pos]);
    // 在锁内取得返回值，ReliableUpdate 用别名 shared_ptr 持有客户端状态，清扫删表后仍可访问通道记录。
    return f(array_[pos]);
  }

  // ReliableUpdate::update 按客户端编号选片，退出回调后另取目标通道锁才检查缓存序号。
  auto withLock(auto &&f, auto &&...args) { return withLockAt(f, position(args...)); }

  // 逐片执行维护操作，遍历期间其他线程仍可改变已访问过的分片。
  void iterate(auto &&f) {
    // 按下标各访问一次，即使分片内容为空也会调用回调。
    for (std::size_t idx = 0; idx < N; ++idx) {
      // 本轮回调返回即释放当前锁，进入下一片时不同时持有两把锁。
      withLockAt(f, idx);
    }
  }

 private:
  // 每个互斥量只保护同下标的数据，读写入口都使用独占锁。
  std::array<std::mutex, N> locks_;
  // 每片各自保存一个 T，键的插入、查找和删除由回调完成。
  std::array<T, N> array_;
};

}  // namespace hf3fs
