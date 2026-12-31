#pragma once
#include <algorithm>
#include <climits>
#include <cstddef>

#include "common/monitor/Recorder.h"

namespace hf3fs::memory {

// 全局分配器在每个线程各持有一份计数器，先按大小归集字节数，达到阈值再交给记录器。
class AllocatedMemoryCounter {
 public:
  // 构造时尝试初始化共享记录器，并保存当前线程的名称标签。
  AllocatedMemoryCounter();

  // 线程退出时尝试提交未达阈值的余量，进程已停报时跳过。
  ~AllocatedMemoryCounter();

  // 首个取得初始化资格的调用者负责读取环境变量并创建全部桶。
  static void initialize();

  // 设置进程级停报标志，后续析构也不再向监控写样本。
  static void shutdown();

  // 成功分配后按后端收到的申请长度记账，包含可选的头部和填充。
  void add(size_t size) {
    // 零号桶汇总所有大小的分配字节数，供上报阈值判断使用。
    allocatedMemory_[0] += size;
    // 同一笔字节数再记入唯一的大小桶，便于区分不同规模的申请。
    allocatedMemory_[calcBucket(size)] += size;
    // 两个桶都更新后才检查是否需要提交这一批。
    tryReport();
  }

  // 释放方从块头取回原申请长度，在当前线程累计正的释放字节数。
  void sub(size_t size) {
    // 总释放量也参与阈值判断，即使当前线程没有分配过该块。
    deallocatedMemory_[0] += size;
    // 以原申请长度选桶，让跨线程释放也能在进程汇总时抵消分配。
    deallocatedMemory_[calcBucket(size)] += size;
    // 单靠释放流量达到阈值也能触发上报。
    tryReport();
  }

 private:
  // 按非零字节数的二进制位宽选桶，保留索引零给总量。
  static size_t calcBucket(size_t size) {
    // 无头模式下若后端对零字节申请返回非空地址，这里会以零调用 __builtin_clzll，行为未定义。
    size_t sizeWidth = SIZE_WIDTH - __builtin_clzll(size);
    // 位宽不超过九位的申请都进首桶，从 512 字节起每翻倍进入下一桶。
    size_t bucket = sizeWidth > kMinBucketSizeWidth ? sizeWidth - kMinBucketSizeWidth + 1 : 1;
    // 从 64 MiB 起都归入第 19 号桶，更大的申请也沿用该桶标签。
    return std::min(bucket, kMaxNumBuckets - 1);
  }

  // 从非零桶号反推标签字节数，首桶标为 256B 也包含更小的申请。
  static size_t calcBucketSize(size_t bucketIndex) { return 1ULL << (kMinBucketSizeWidth + bucketIndex - 2); }

  // 从进程环境读取按字节计的上报阈值和线程明细开关。
  static void initFromEnvVars();

  // 为总量及各大小桶分配带实例标签的共享记录器。
  static void initBucketTagSets();

  // 在构造时复制线程名，后续上报复用该标签。
  void initThreadTagSet();

  // force 只放宽总量和大小桶的提交门槛，线程明细仍须达到阈值。
  void tryReport(bool force = false);

 public:
  // 首桶覆盖到九位二进制数的最大值，即 511 字节。
  static constexpr size_t kMinBucketSizeWidth = 9;
  // 首桶标签取九位数的最低值，不代表最小可申请长度。
  static constexpr size_t kMinBucketSizeBytes = 1 << (kMinBucketSizeWidth - 1);  // 256 bytes
  // 二十个槽位包含一个总量桶和十九个大小桶。
  static constexpr size_t kMaxNumBuckets = 20;

 private:
  // 线程明细按名称合并，同名线程没有独立的数字标识。
  monitor::TagSet threadTagSet_;
  // 当前对象的标签准备好后才允许上报，区别于进程级初始化状态。
  bool initialized_;
  // 记录器自身分配内存时用此标志阻止同一线程递归上报。
  bool reporting_;

  // 各桶自上次取走样本以来的分配字节数，初始没有待报数据。
  ssize_t allocatedMemory_[kMaxNumBuckets] = {0};
  // 各桶独立积攒释放字节数，提交时再与分配量相减。
  ssize_t deallocatedMemory_[kMaxNumBuckets] = {0};
};

}  // namespace hf3fs::memory
