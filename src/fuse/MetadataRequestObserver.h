#pragma once

#include <array>
#include <cstdint>
#include <mutex>
#include <sys/stat.h>
#include <utility>

#include "common/utils/RobinHood.h"
#include "common/utils/UtcTime.h"

namespace hf3fs::fuse {

// Observes arrivals, independently of handler scheduling, RPCs and cache policy.
// Hash-only identity is approximate and must never be used to serve requests.
// 按到达时间和请求哈希估算重复次数，结果只用于指标，不能据此合并请求。
class MetadataRequestObserver {
 public:
  // 按名称查找和按节点取属性分别统计，即使输入哈希相同也会再混入操作类型。
  enum class Op { Lookup, Getattr };
  // 把请求散到 32 个独立加锁的分片，减少不同键的登记竞争。
  static constexpr size_t kShards = 32;
  // 每片轮用十个槽，保留多个时间桶以接纳延迟登记的请求。
  static constexpr size_t kBuckets = 10;
  // 每桶是固定的 100 毫秒区间，哪怕两次到达只差一毫秒，跨桶也不判重。
  static constexpr auto kBucketWidth = std::chrono::milliseconds(100);

  // 把到达时的分类随协程带到应答处，无须一直持有分片或锁。
  class Ticket {
   public:
    // 禁止复制构造，避免两个凭据各自上报同一回复。
    Ticket(const Ticket &) = delete;
    // 禁止复制赋值，防止覆盖未完成的观测状态。
    Ticket &operator=(const Ticket &) = delete;
    // 移动时保留到达分类，并将唯一一次上报资格交给新对象。
    Ticket(Ticket &&other) noexcept
        : op_(other.op_),
          tracked_(other.tracked_),
          repeated_(other.repeated_),
          // 取走源对象的有效位，移动已失效的凭据不会重新激活它。
          active_(std::exchange(other.active_, false)) {}

    // 返回是否参与本桶的判重，未跟踪的请求仍可统计回复。
    bool tracked() const { return tracked_; }
    // 返回登记时是否已见同一哈希，与后续 RPC 次数无关。
    bool repeated() const { return repeated_; }
    // Exactly once; errno=0 means success. Error replies have unknown type.
    // 回复路径须显式结算，未调用 finish 就销毁的凭据不会计入 requests。
    void finish(int error, mode_t mode = 0);

   private:
    // 仅允许观察器从分片登记结果构造初始凭据。
    friend class MetadataRequestObserver;
    // 把操作类型、是否跟踪和重复判定固化为本次请求的快照。
    Ticket(Op op, bool tracked, bool repeated)
        : op_(op),
          tracked_(tracked),
          repeated_(repeated) {}
    // 保存操作类型，完成时无需再次访问原始请求。
    Op op_;
    // 过期或满桶拒绝新键时为假，仍可在回复时上报结果。
    bool tracked_;
    // 命中当时桶内已有哈希时为真，桶被回收后仍保留此结论。
    bool repeated_;
    // 首次结算或移出后置假，依靠单一持有者顺序使用。
    bool active_ = true;
  };

  // Default upper bound: 32 * 10 * 16384 hashes (about 90 MiB with table overhead).
  // A skewed hash distribution can fill an individual shard before this bound.
  // 限制每个分片中每桶的不同哈希数，传零会拒绝所有新键。
  explicit MetadataRequestObserver(size_t maxKeysPerShardBucket = 16384)
      : capacity_(maxKeysPerShardBucket) {}
  // 按入口时间登记并返回独占凭据，调用方无需等待处理协程启动。
  Ticket begin(Op op, uint64_t keyHash, SteadyTime arrival = SteadyClock::now());
  // Release expired table allocations; return remaining table bytes, excluding
  // the fixed shard/bucket objects and any allocator-retained free memory.
  // 供周期任务回收过期表并上报仍占用的哈希表字节数。
  size_t expire(SteadyTime now = SteadyClock::now());

 private:
  // 环形数组的一个槽只表示一段到达时间，换代时清除旧键。
  struct Bucket {
    // 绝对桶号用于识别绕环复用，全一表示槽尚未使用或已被回收。
    uint64_t epoch = UINT64_MAX;
    // 仅保存混入操作类型的哈希，碰撞可能使不同请求被计为重复。
    robin_hood::unordered_flat_set<uint64_t> hashes;
  };
  // 将时间进度与一整圈桶放在同一锁域内，供登记和回收共同维护。
  struct Shard {
    // 保护本片最新桶号和所有槽，避免插入时表被清空或移走。
    std::mutex mutex;
    // 取请求登记和周期回收见过的最大桶号，迟到请求不能回拨回收边界。
    uint64_t newest = 0;
    // 按绝对桶号取余寻址，不跨槽搜索重复键。
    std::array<Bucket, kBuckets> buckets;
  };
  // 构造后固定的单片单桶容量，各片之间不借用剩余额度。
  const size_t capacity_;
  // 按组合哈希选择分片，周期回收时逐片加锁。
  std::array<Shard, kShards> shards_;
};

}  // namespace hf3fs::fuse
