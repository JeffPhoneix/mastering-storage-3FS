#pragma once

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <folly/MPMCQueue.h>
#include <folly/Random.h>
#include <folly/Utility.h>
#include <folly/logging/xlog.h>
#include <limits>
#include <memory>
#include <optional>
#include <utility>

#include "common/net/ib/RDMABuf.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Size.h"

namespace hf3fs::meta_cache_directory::client {

// Fixed, pre-registered storage for directory read results. Each shard has its
// own arena and free-index ring. Acquiring a slot never allocates memory,
// registers an MR or waits for another reader. The pool must outlive its leases
// and all submitted reads.
// 为目录单边读预注册落点，池地址固定以便租约跨协程挂起持有分片指针。
class ReadBufferPool : public folly::NonCopyableNonMovable {
 public:
  // 队列传递分片内槽号，实际地址由所属分片和槽号共同确定。
  using Index = uint32_t;
  // 每槽预留 128 字节，单桶读也独占一槽。
  static constexpr size_t kSlotBytes = 128;
  // 每波每槽最多接收 16 个八字节公开字，远端桶号无需连续。
  static constexpr size_t kWordsPerSlot = kSlotBytes / sizeof(uint64_t);
  // 默认将空闲索引分散在八个独立队列中。
  static constexpr uint32_t kDefaultShardCount = 8;
  // 每片默认注册 8 MiB，容量按片计算。
  static constexpr size_t kDefaultBytesPerShard = 8 * 1024 * 1024;

  // 校验单片字节数能否完整划分成可编号的槽。
  static bool validSize(size_t bytesPerShard) {
    // 至少容纳一个槽且末尾不能残留不完整的槽。
    return bytesPerShard >= kSlotBytes && bytesPerShard % kSlotBytes == 0 &&
           // 限制槽数以便初始化时安全转换成队列索引类型。
           bytesPerShard / kSlotBytes <= std::numeric_limits<Index>::max();
  }

  // RpcDirectory 构造时读取池大小，后续租借不扩容。
  struct Config : ConfigBase<Config> {
    // Fixed arenas and queues allocated at startup. Slots are 128 bytes.
    // 按字节校验单片注册容量，排除无法整分的配置。
    CONFIG_ITEM(bytes_per_shard, Size(kDefaultBytesPerShard), [](Size v) { return validSize(v.toInt()); });
    // 随机选片需要至少一个候选队列。
    CONFIG_ITEM(shards, kDefaultShardCount, ConfigCheckers::checkPositive);
  };

 private:
  // 此分片划分本地内存，与远端目录的业务分片无绑定关系。
  struct Shard {
    // Separate registrations also separate RDMABuf view reference counts.
    // 同片所有槽共享这块注册内存，分片之间独立持有引用计数。
    net::RDMABuf memory;
    // MPMCQueue aligns its counters and the containing shard to cache lines.
    // 并发读者从队列取走槽号，归还责任随唯一的租约转移。
    folly::MPMCQueue<Index> free;
  };

 public:
  // 租约独占一个槽，析构或被移动赋值覆盖时归还原槽。
  class Lease : public folly::MoveOnly {
   public:
    // 从源对象取走分片指针，令其析构时不再归还。
    Lease(Lease &&other) noexcept
        : shard_(std::exchange(other.shard_, nullptr)),
          // 槽号随所属分片一起转移。
          index_(other.index_) {}
    // 覆盖已有租约前必须先归还它原先占用的槽。
    Lease &operator=(Lease &&other) noexcept {
      // 自移动时保留现有占用关系。
      if (this != &other) {
        // 先释放目的对象的旧槽，避免丢失可用容量。
        reset();
        // 清空源对象唯一的归还凭据。
        shard_ = std::exchange(other.shard_, nullptr);
        // 新槽号只能配合刚接管的分片使用。
        index_ = other.index_;
      }
      return *this;
    }
    // 正常完成和错误早退都由析构归还仍持有的槽。
    ~Lease() { reset(); }

    // 用槽号计算字节起点，供目录层在读完成后复制结果。
    uint8_t *data() const { return shard_->memory.ptr() + size_t(index_) * kSlotBytes; }
    // Views share the shard's registration, not the slot lease. Keep this lease
    // until every read using a view has consumed its terminal completion.
    // 视图只共享内存注册，调用方须收齐使用该槽的 RDMA 读完成通知后才能归还租约。
    net::RDMABuf buffer(size_t offset, size_t bytes) const {
      // 先检查偏移再用剩余容量检查长度，避免跨槽写入。
      assert(offset <= kSlotBytes && bytes <= kSlotBytes - offset);
      // 以槽首地址为基准，把槽内偏移换成相对整片起点的字节数。
      return shard_->memory.subrange(size_t(index_) * kSlotBytes + offset, bytes);
    }

   private:
    // 只有池从队列取到空闲编号后才能签发租约。
    friend class ReadBufferPool;
    // 借用所属分片并保存本次出队的槽号。
    Lease(Shard &shard, Index index)
        : shard_(&shard),
          index_(index) {}
    // 归还前先断开归属，使移动后的空对象可安全析构。
    void reset() {
      // 只有取到非空旧指针的路径才能把槽号写回队列。
      if (auto *shard = std::exchange(shard_, nullptr)) ReadBufferPool::release(*shard, index_);
    }
    // 非空表示本对象仍负责归还，池必须比所有租约活得更久。
    Shard *shard_;
    // 从零开始的片内编号，失去分片指针后不再使用。
    Index index_;
  };

  // 将配置中的容量转换为字节数，复用显式容量构造路径。
  explicit ReadBufferPool(const Config &config)
      : ReadBufferPool(config.bytes_per_shard().toInt(), config.shards()) {}

  // 启动时逐片分配队列和注册内存，后续请求只借用已有槽。
  explicit ReadBufferPool(size_t bytesPerShard = kDefaultBytesPerShard, uint32_t shardCount = kDefaultShardCount)
      : shardCount_(shardCount) {
    // 直接构造也必须排除零分片，否则随机选片无有效范围。
    XLOGF_IF(FATAL, shardCount_ == 0, "Directory read buffer shard count must be positive");
    // 非法字节数会破坏队列容量与槽偏移的对应关系，按致命错误处理。
    XLOGF_IF(FATAL, !validSize(bytesPerShard), "Invalid directory read buffer shard capacity: {}", bytesPerShard);
    // 一次分配固定数组，后续租约持有的分片地址不会因扩容改变。
    shards_ = std::make_unique<Shard[]>(shardCount_);
    // 将单片字节容量换算成可同时借出的槽数。
    const auto slotCount = bytesPerShard / kSlotBytes;
    // 独立初始化每片，一片注册失败仍可继续准备其他片。
    for (uint32_t shardIndex = 0; shardIndex < shardCount_; ++shardIndex) {
      // 后续队列和注册内存必须归属于同一片。
      auto &shard = shards_[shardIndex];
      // 队列能容纳本片全部空闲槽号。
      shard.free = folly::MPMCQueue<Index>(slotCount);
      // 注册允许本地写入的内存，供网卡接收远端桶值。
      shard.memory = net::RDMABuf::allocate(bytesPerShard, IBV_ACCESS_LOCAL_WRITE);
      // 注册失败时不向该片发布任何可借用的编号。
      if (!shard.memory) {
        XLOGF(ERR, "Cannot register {} bytes for directory read buffer shard {}", bytesPerShard, shardIndex);
        // 保留空队列，借用时可自然跳过这一片。
        continue;
      }
      // 注册成功后逐个发布片内槽号，每个编号只入队一次。
      for (size_t index = 0; index < slotCount; ++index) {
        // 把已校验范围的索引压入空闲队列。
        const bool added = shard.free.write(static_cast<Index>(index));
        // 初始队列应能容纳所有槽，失败表示容量约束被破坏。
        XLOGF_IF(FATAL, !added, "Cannot initialize directory read buffer ring");
      }
    }
  }
  // 尝试借出一个槽，不能立即取得时允许调用方绕过缓存。
  std::optional<Lease> tryAcquire() {
    // Folly uses a thread-local PRNG, without a shared selection counter.
    // 随机选择起点，减少多个线程同时争用首个队列。
    auto shardIndex = folly::Random::rand32(shardCount_);
    // 最多扫描一圈，不等待其他读请求释放内存。
    for (uint32_t checked = 0; checked < shardCount_; ++checked) {
      // 只检查当前候选片的空闲队列。
      auto &shard = shards_[shardIndex];
      // 出队成功后该编号才属于本次读取。
      Index index;
      // read() does not wait for an in-progress enqueue. Try each shard at most
      // once so one busy ring need not force a cache bypass.
      // 成功取走编号即返回租约，暂时无法出队则尝试下一片。
      if (shard.free.read(index)) return Lease(shard, index);
      // 走到数组末尾后从第零片继续，覆盖随机起点之前的候选片。
      if (++shardIndex == shardCount_) shardIndex = 0;
    }
    // readMany 凑不齐一波所需的槽时，归还本组新借的槽并向整组返回 kRDMANoBuf。
    return std::nullopt;
  }

 private:
  // 按原分片归还索引，即使协程已在另一线程恢复也不重新选片。
  static void release(Shard &shard, Index index) {
    // Return to the owning shard, including after a coroutine changes threads.
    // A checked-out slot guarantees capacity. This can synchronize with an
    // in-progress dequeue, but never waits for another buffer to return.
    // 在借槽时腾出的容量中写回编号，可能与正在进行的出队同步。
    const bool returned = shard.free.writeIfNotFull(index);
    // 仍持有租约时队列不应已满，失败意味着归还约束被破坏。
    XLOGF_IF(FATAL, !returned, "Directory read buffer returned twice: {}", index);
  }

  // 固定片数同时限定随机起点和单次扫描次数。
  const uint32_t shardCount_;
  // 池独占所有队列和注册内存，销毁前必须结束使用这些槽的读取。
  std::unique_ptr<Shard[]> shards_;
};

}  // namespace hf3fs::meta_cache_directory::client
