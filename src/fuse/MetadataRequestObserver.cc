#include "MetadataRequestObserver.h"

#include <algorithm>
#include <cerrno>
#include <folly/hash/Hash.h>

#include "common/monitor/Recorder.h"

namespace hf3fs::fuse {
namespace {
// 统计调用完成接口的请求，包括未能参与判重的请求。
monitor::CountRecorder requests("fuse.metadata_observer.requests");
// 只统计到达时已命中同桶哈希且随后结算的请求。
monitor::CountRecorder repeatedRequests("fuse.metadata_observer.repeated");
// 登记阶段按过期和容量不足分别计数，无须等处理器回包。
monitor::CountRecorder untracked("fuse.metadata_observer.untracked");

// 将操作枚举转换为登记和完成指标共用的标签值。
std::string opName(MetadataRequestObserver::Op op) {
  // 按名称查找使用 lookup，另一种按节点取属性的操作使用 getattr。
  return op == MetadataRequestObserver::Op::Lookup ? "lookup" : "getattr";
}
}  // namespace

// 在回调线程判定同桶重复，锁内只维护时间进度与哈希集合。
MetadataRequestObserver::Ticket MetadataRequestObserver::begin(Op op, uint64_t keyHash, SteadyTime arrival) {
  // 以单调时钟到达时间计算绝对桶号，排队耗时不会改变归属。
  const uint64_t epoch = arrival.time_since_epoch() / kBucketWidth;
  // 混入操作种类，避免把查目录项与取属性当作同类访问。
  const uint64_t hash = folly::hash::hash_combine(static_cast<int>(op), keyHash);
  // 同一组合哈希总是落在同一片，判重只需锁住该片。
  auto &shard = shards_[hash % kShards];
  // 空指针表示尚无跳过原因，出锁后据此决定是否上报漏记。
  const char *skipReason = nullptr;
  // 新键与未跟踪请求默认都不计为重复。
  bool isRepeated = false;
  {
    // 把推进时间、换槽和查插放在同一临界区，阻止并发登记或回收插入其间。
    std::lock_guard lock(shard.mutex);
    // 保留较新的时间进度，兼容先到达的回调较晚取得锁。
    shard.newest = std::max(shard.newest, epoch);
    // 落后一整圈的旧请求可能和新桶共用槽位，不能让它清空新记录。
    if (shard.newest - epoch >= kBuckets) {
      // 将迟到归为过期，仅放弃判重，文件系统请求仍继续。
      skipReason = "expired";  // A callback was descheduled for a full ring.
    // 仍在保留范围内的请求可回填各自的历史桶。
    } else {
      // 按环长取余复用固定槽位，槽内另存绝对桶号。
      auto &bucket = shard.buckets[epoch % kBuckets];
      // 第一次使用或绕环换代时，槽内旧哈希不属于本次到达区间。
      if (bucket.epoch != epoch) {
        // 清空旧键后再登记，防止把上一圈的访问误判成重复。
        bucket.hashes.clear();
        // 标明该槽现在对应的绝对时间段。
        bucket.epoch = epoch;
      }
      // 先查已有键，使已满的桶仍能识别重复访问。
      if (bucket.hashes.contains(hash)) {
        // 保留命中结论，无需再次占用容量。
        isRepeated = true;
      // 只有新哈希才受单片单桶容量限制。
      } else if (bucket.hashes.size() >= capacity_) {
        // 满桶时保留已有记录，放弃跟踪这个新键。
        skipReason = "capacity";
      // 未命中且仍有空间时建立本桶的首次访问记录。
      } else {
        // 在锁内插入，使后续同桶请求即使早于本次应答也能识别重复。
        bucket.hashes.insert(hash);
      }
    }
  }
  // 离开分片锁后才上报未跟踪原因，缩短其他请求的等待。
  if (skipReason) {
    // 按操作和跳过原因累计一次，不把未跟踪当作业务错误。
    untracked.addSample(1, {{monitor::TagKey::kIo, opName(op)}, {monitor::TagKey::kTag, skipReason}});
  }
  // 即使没有登记哈希也返回有效凭据，以便后续统计回复结果。
  return Ticket(op, skipReason == nullptr, isRepeated);
}

// 按当前时间逐片摘除整圈以前的表，并统计留下的表空间。
size_t MetadataRequestObserver::expire(SteadyTime now) {
  // 用与到达登记相同的桶宽确定回收边界。
  const uint64_t epoch = now.time_since_epoch() / kBucketWidth;
  // 按字节累加保留表的分配量，不含固定的分片对象。
  size_t bytes = 0;
  // 每轮只锁一片，其他片可继续登记，因此汇总并非全局瞬时快照。
  for (auto &shard : shards_) {
    // Destroy the detached tables after releasing the lock, so freeing a large
    // bucket does not hold up request admission on this shard.
    // 为本片各槽准备空表，交换出的旧存储在本轮结束时析构。
    std::array<robin_hood::unordered_flat_set<uint64_t>, kBuckets> expired;
    {
      // 与 begin 共用分片锁，在检查代次到换出存储之间禁止插入。
      std::lock_guard lock(shard.mutex);
      // 即使本片没有新请求也推进时间，同时保留并发登记得到的更大桶号。
      shard.newest = std::max(shard.newest, epoch);
      // 逐槽检查，既回收过期表也核算未过期表的空间。
      for (size_t i = 0; i < kBuckets; ++i) {
        // 保留槽引用，交换之后从同一位置读取当前表。
        auto &bucket = shard.buckets[i];
        // 跳过空槽，只回收距最新桶至少一整圈的已用槽。
        if (bucket.epoch != UINT64_MAX && shard.newest - bucket.epoch >= kBuckets) {
          // 把旧表的存储交换给锁外存活的局部对象，避免在锁内释放大块内存。
          bucket.hashes.swap(expired[i]);
          // 重置代次标记，下一次登记会重新指定此槽的时间段。
          bucket.epoch = UINT64_MAX;
        }
        // 取交换后的表，已摘除的分配不进入保留量。
        const auto &hashes = bucket.hashes;
        // 只有存在底层表空间时才按掩码推算槽位数。
        if (hashes.mask()) {
          // 从掩码还原容量，再计入哈希表缓冲区和布局开销。
          bytes += hashes.calcNumBytesTotal(hashes.calcNumElementsWithBuffer(hashes.mask() + 1));
        }
      }
    }
  }
  // 返回剩余表字节数，由客户端周期任务更新内存指标。
  return bytes;
}

// 依据拟回复的错误码和节点模式结算到达凭据，不等待内核接收结果。
void MetadataRequestObserver::Ticket::finish(int error, mode_t mode) {
  // 先撤销有效位，移出后的源对象或重复调用都不再上报。
  if (!std::exchange(active_, false)) return;
  // 错误回复缺少可靠的文件类型，默认归入未知。
  std::string type = "unknown";
  // 只有成功回复才解释模式位，避免从错误路径的默认零值推断类型。
  if (!error) {
    // 分别标记普通文件、目录和符号链接，其余成功类型合并统计。
    type = S_ISREG(mode) ? "file" : S_ISDIR(mode) ? "dir" : S_ISLNK(mode) ? "symlink" : "other";
  }
  // 以操作、类型和结果共同分组，单列未找到以区分其他错误。
  const monitor::TagSet tags{{monitor::TagKey::kIo, opName(op_)},
                             {monitor::TagKey::kTag, type},
                             {monitor::TagKey::kStatusCode,
                              !error            ? "success"
                              : error == ENOENT ? "not_found"
                                                : "error"}};
  // 所有有效凭据都计入总数，包括因迟到或满桶未跟踪的请求。
  requests.addSample(1, tags);
  // 只给到达时已判重的请求追加同标签样本，便于和总数比较。
  if (repeated_) repeatedRequests.addSample(1, tags);
}

}  // namespace hf3fs::fuse
