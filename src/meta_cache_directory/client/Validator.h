#pragma once

#include <span>
#include <vector>

#include "meta_cache_directory/client/ControlView.h"
#include "meta_cache_directory/client/Directory.h"

namespace hf3fs::meta_cache_directory::client {

// One cached value to validate: the bucket of its dependency and the read
// version at which the value was loaded.
// 一条探测把缓存副本的版本与它依赖的全局桶号配对。
struct Probe {
  // 由点键或前缀依赖映射而来，越界时拒绝使用缓存。
  uint64_t bucket = 0;
  // 回源副本携带快照版本，直接回填的点写携带提交版本，两者都要覆盖分片下限和桶上界。
  uint64_t readVersion = 0;
};

// 将缓存校验结果直接交给 MetaCache 决定是否回源。
enum class Verdict : uint8_t {
  // 当前观察允许使用该版本的副本。
  Valid,        // every write that may have touched the bucket is visible at readVersion
  // 副本早于分片下限或目录记录的写入上界。
  Stale,        // a later write committed, or the value predates the shard's cache floor
  // 桶内仍有未关闭的登记，MetaCache 点查会回源并禁止该项回填。
  Locked,       // a write is in flight; reload now and do not cache the result
  // 许可、通信或编码检查失败，无法证明副本有效。
  Unavailable,  // the shard is not readable now, or the read failed
};

// An unlocked bucket's conservative stamp, including its shard incarnation's
// floor. Only Valid carries a stamp. A value loaded after this observation may
// be cached at cacheStamp if its actual read version is at least cacheStamp;
// subsequent use must still validate against the directory.
// Valid 表示取得了可比较的版本门槛，副本能否通过还要由 verdictOf 比较版本。
struct Observation {
  // 默认拒绝缓存命中，只有成功读取或已知下限时才显式赋值。
  Verdict verdict = Verdict::Unavailable;
  // 实读成功且未锁定时取桶上界与分片下限的较大值，锁定或不可用时忽略。
  uint64_t cacheStamp = 0;
};

// Read side of the directory protocol. A probe is Valid when its shard is
// ACTIVE, readVersion >= floor, and the published word is a
// version <= readVersion. Probes are independent: nothing here relates two
// probes to one snapshot. Directory and ControlView must outlive this object.
//
// Each call pins one control snapshot and borrows its permits and descriptors
// until the reads complete. A batch looks up each shard's permit once, reads
// each distinct bucket once in one directory call, and treats a shard with any
// failed read as unavailable.
// 根据控制许可和目录公开字校验缓存，各桶独立观察，不提供跨桶原子快照。
class Validator {
 public:
  // 借用目录和控制视图，两者必须覆盖所有异步观察。
  Validator(Directory &directory, ControlView &view)
      : directory_(directory),
        view_(view) {}

  // Whether a value loaded now from `shard` could ever validate; callers skip
  // caching when this is false.
  // 填充前快速检查分片当前是否有未过期的 ACTIVE 许可。
  bool readable(uint32_t shard) const { return view_.snapshot()->readPermitRef(shard) != nullptr; }
  // One probe. Never fails: every problem is a verdict.
  // 校验单个候选，通信失败通过判定值返回。
  CoTask<Verdict> validateOne(Probe probe);
  // Aligned with `probes`. Never fails as a whole: every problem is a verdict.
  // 接管探测数组并按原顺序逐项返回判定，允许部分分片不可用。
  CoTask<std::vector<Verdict>> validate(std::vector<Probe> probes);
  // Observe one bucket before loading data. Returns Valid, Locked or Unavailable.
  // 列目录用父前缀桶的观察值匹配缓存区间，回源快照也须达到该门槛才可缓存。
  CoTask<Observation> observe(uint64_t bucket);
  // observe() for many buckets in one directory call, aligned with `buckets`.
  // A probe at readVersion R is Valid exactly when the observation is Valid
  // and cacheStamp <= R, so one read can judge several versions of a value.
  // MetaCache 批量核对客户端版本标签时先观察各桶，同桶的多个标签共用一次读取。
  CoTask<std::vector<Observation>> observe(std::span<const uint64_t> buckets);
  // The verdict validate() would give a probe at `readVersion`, judged from an
  // observation already made.
  // 用既有观察判断指定读版本，避免为不同副本重复访问目录。
  static Verdict verdictOf(const Observation &observed, uint64_t readVersion) {
    // 锁定和不可用没有可比较的版本，直接沿用原判定。
    if (observed.verdict != Verdict::Valid) return observed.verdict;
    // 等于下限即可通过，只有更旧的副本需重新加载。
    return observed.cacheStamp <= readVersion ? Verdict::Valid : Verdict::Stale;
  }

 private:
  // observe() for several buckets. With `readVersions` (aligned), one below its
  // shard's floor is observed as the floor without a read.
  // 可选版本数组与桶号逐项对齐，传空数组时禁用低版本短路。
  CoTask<std::vector<Observation>> observeMany(std::span<const uint64_t> buckets,
                                               std::span<const uint64_t> readVersions);

  // 目录实现负责把远端公开字或读取错误填回指定位置。
  Directory &directory_;
  // 每轮校验从这里取得持有许可和描述符的快照。
  ControlView &view_;
};

}  // namespace hf3fs::meta_cache_directory::client
