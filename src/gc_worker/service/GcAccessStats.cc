#include "GcAccessStats.h"

#include <cmath>
#include <folly/stats/DigestBuilder.h>
#include <folly/stats/TDigest.h>

namespace hf3fs::gc_worker::server {
namespace {

// 表和热点都用 TDigest 估计分位数，零访问占比另用整数计数求得。
using DigestBuilder = folly::DigestBuilder<folly::TDigest>;
// 各分布共用同一批量缓冲参数，按需构建可减少同时持有的缓冲区。
constexpr size_t kDigestBufferSize = 512_KB;
// 给每个摘要传入相同的规模参数，样本总数另行累计。
constexpr size_t kDigestSize = 512;

// 计算对象在最近一次访问时已经存在了多少秒，访问时间由调用方按统计口径选择。
double reuseAgeSeconds(UtcTime accessTime, UtcTime createTime) {
  // 创建时间缺失或访问不晚于创建时，无法得到正的复用时长。
  if (createTime == UtcTime{} || accessTime <= createTime) {
    // 保留一条零秒样本，避免丢掉已有访问计数的对象。
    return 0.0;
  }
  // 两个时间分别转为整秒再相减，摘要接收的是秒数而非绝对时间。
  return static_cast<double>(accessTime.toSeconds() - createTime.toSeconds());
}

/// Fill MIN/P25/P50/P75/P90/P99/MAX, rounded to one decimal place.
// 将非空样本集一次汇总为链状态协议中的七个分布字段。
void fillDistribution(DigestBuilder &builder, gc_worker::Distribution &dist) {
  // 所有分位点从同一次构建的摘要读取，避免为每个点重新汇总。
  auto digest = builder.build();
  // 先按协议字段转成单精度，再按十分之一为单位取整。
  auto round1 = [](double v) { return std::round(static_cast<float>(v) * 10.0f) / 10.0f; };
  // 下界取摘要记录的最小样本值。
  dist.min = round1(digest.min());
  // 下四分位点反映较小的四分之一样本所处的范围。
  dist.p25 = round1(digest.estimateQuantile(0.25));
  // 中位数给出样本的中间水平，少量极大值对它的影响通常小于对均值的影响。
  dist.p50 = round1(digest.estimateQuantile(0.5));
  // 上四分位点与下四分位点共同界定中间一半样本的大致范围。
  dist.p75 = round1(digest.estimateQuantile(0.75));
  // 九成分位点给出高值尾部约一成样本的分界。
  dist.p90 = round1(digest.estimateQuantile(0.9));
  // 再取更靠近上界的百分之九十九分位点，保留尾部差异。
  dist.p99 = round1(digest.estimateQuantile(0.99));
  // 上界单独记录最大样本值，避免用高分位估计代替极值。
  dist.max = round1(digest.max());
}

// 一个入选热点独占一组累加器，同名根来自不同物理表时分别结算。
struct HotspotBuilders {
  // 统计从有效访问到扫描开始的间隔秒数，与从创建算起的复用时长不同。
  DigestBuilder age{kDigestBufferSize, kDigestSize};
  // 每个热点成员贡献一次跨副本合并后的访问次数。
  DigestBuilder accessCount{kDigestBufferSize, kDigestSize};
  // 已收到的成员数既是零访问占比的分母，也是判断热点收齐的依据。
  uint64_t sampleCount = 0;
  // 只累计该热点内访问次数为零的对象数。
  uint64_t zeroAccessCount = 0;
};

// 每个映射表在本次链扫描中独立积累样本，空分布无需分配摘要。
struct TableBuilders {
  // 区分尚未看到对象和确实读到零时间戳，后者也能成为最早访问时间。
  bool hasAccessTime = false;
  // 收录访问次数为正的对象，以有效访问时间计算复用秒数。
  std::optional<DigestBuilder> reuseAge;
  // 仅收录有访问的 STATE，按主时间戳单独计算复用秒数。
  std::optional<DigestBuilder> stateReuseAge;
  // 汇总全表访问次数，未访问对象也占一个样本。
  std::optional<DigestBuilder> accessCount;
  /// Samples for the table-level access-count distribution and its zero share.
  /// Every scanned blob contributes, including blobs never accessed anywhere.
  // 保留淘汰前分母，跨链合并占比时不能改用淘汰后剩余数量。
  uint64_t accessCountSamples = 0;
  // 按对象累计零次访问的数量，避免从近似分位数反推零值占比。
  uint64_t zeroAccessCount = 0;
  // 槽位与本表热点数组逐项对应，尚未开始和已经结算的槽位都为空。
  std::vector<std::optional<HotspotBuilders>> hotspots;
};

/// Exact ratio of zero samples, avoiding integer division surprises.
// 表和热点共用相同的零访问比例口径，结果是零到一之间的小数。
float zeroRatio(uint64_t zeroCount, uint64_t sampleCount) {
  // 空集约定返回零，有样本时先用双精度相除再转为协议浮点类型。
  return sampleCount == 0 ? 0.0f : static_cast<float>(static_cast<double>(zeroCount) / sampleCount);
}

}  // namespace

// 在链内同步遍历合并后的清单，返回后由调用方收集结果并持链状态写锁发布快照。
void computeAccessStats(const BlobEntries &allBlobs,
                        UtcTime now,
                        Duration secondaryValidDuration,
                        robin_hood::unordered_map<std::string, gc_worker::GcTableStats> &tableAccum) {
  // 累加器只属于当前调用，按映射表名隔离，不与状态查询方共享可变缓冲区。
  robin_hood::unordered_map<std::string, TableBuilders> builders;
  // 保留列举阶段的大小、数量和热点成员信息，只重置表级访问统计。
  for (auto &[table, ts] : tableAccum) {
    // 空表没有最早访问时间，首个样本到来时再建立下界。
    ts.oldestAccessTime = UtcTime{};
    // 以零为访问时间上界的初值，后续逐条取最大值。
    ts.newestAccessTime = UtcTime{};
    // 没有正访问次数时通用复用分布保持全零。
    ts.reuseAgeDistribution = {};
    // 单独清空 STATE 分布，避免无合格样本时沿用旧值。
    ts.stateReuseAgeDistribution = {};
    // 访问次数分布等待全表样本收齐后一次写回。
    ts.accessCountDistribution = {};
    // 无样本表的零访问占比从零开始。
    ts.zeroAccessCountRatio = 0;
    // 本轮分母由实际遍历的对象数确定。
    ts.accessCountSamples = 0;
    // 按已选热点数预留槽位，沿用列举时回填的下标而无需再按根键分组。
    builders[table].hotspots.resize(ts.hotspots.size());
  }

  // 每个头副本清单条目只贡献一份样本，其他副本的观测已经按字段取最大值。
  for (const auto &entry : allBlobs) {
    // 依赖列举阶段已创建对应映射表，缺项时不会临时补出没有热点信息的表。
    auto &ts = tableAccum.at(entry.table);
    // 用相同的表名定位临时摘要，确保跨物理表映射的样本汇入同一表。
    auto &tb = builders.at(entry.table);
    // 以固定扫描时刻判断次时间戳是否仍有效，过期后仅采用主时间戳。
    auto accessTime = latestAccessTime(entry.accessTimestamp, now, secondaryValidDuration);
    // 首条记录无条件建立下界，之后只有更早的有效访问才能替换它。
    if (!tb.hasAccessTime || accessTime < ts.oldestAccessTime) {
      // 记录的是访问时刻本身，供调用方比较保留对象的时间范围。
      ts.oldestAccessTime = accessTime;
    }
    // 上界同样使用有效访问时刻，包含仍在有效期内的检查操作。
    ts.newestAccessTime = std::max(ts.newestAccessTime, accessTime);
    // 即使本次时间戳为零，下一条也必须按已有下界比较。
    tb.hasAccessTime = true;

    // The merged access count covers every scanned blob, so blobs never
    // accessed on any queried replica stay in the sample as count 0.
    // 首次遇到该表的对象时才为访问次数分配摘要。
    if (!tb.accessCount) {
      // 即使首条访问次数为零，也要建立全表分布。
      tb.accessCount.emplace(kDigestBufferSize, kDigestSize);
    }
    // 直接追加合并后的最大次数，避免把副本数计入访问量。
    tb.accessCount->append(static_cast<double>(entry.accessCount));
    // 分母按对象递增一次，与该对象被访问多少次无关。
    ++tb.accessCountSamples;
    // 仅当已合并的所有观测均为零时才计入分子。
    if (entry.accessCount == 0) {
      // 单独保留零值个数，分位数取整不影响这个计数。
      ++tb.zeroAccessCount;
    }

    // Include blobs accessed on any replica, using the merged count. Missing
    // createTime or createTime after the effective access time contributes zero.
    // 零次访问对象已计入次数分布，但没有可供统计的复用事件。
    if (entry.accessCount > 0) {
      // 仅在第一次出现正访问次数时初始化复用摘要。
      if (!tb.reuseAge) {
        // 同一表的 BLOCK 和 STATE 共用这份通用分布。
        tb.reuseAge.emplace(kDigestBufferSize, kDigestSize);
      }
      // 以有效访问时刻减创建时刻，仍有效的检查操作也可能延长该间隔。
      tb.reuseAge->append(reuseAgeSeconds(accessTime, entry.createTime));

      // 有访问的 STATE 同时贡献通用样本和仅按主时间计算的专用样本。
      if (entry.blobType == BlobType::STATE) {
        // 只有本表确实出现符合条件的 STATE 才需要第二份摘要。
        if (!tb.stateReuseAge) {
          // 专用摘要与通用摘要分开，避免混入其他对象类型。
          tb.stateReuseAge.emplace(kDigestBufferSize, kDigestSize);
        }
        // 从合并时间戳中单取主访问秒数，排除检查操作带来的延长。
        auto primaryAccessTime = UtcTime::fromSeconds(entry.accessTimestamp.primaryTs());
        // 主访问时间缺失或早于创建时间时仍向 STATE 分布追加零秒。
        tb.stateReuseAge->append(reuseAgeSeconds(primaryAccessTime, entry.createTime));
      }
    }

    // 未入选热点的对象到此已完成表级统计，不能用哨兵值索引数组。
    if (entry.hotspotIndex != BlobEntry::kNoHotspot) {
      // 按列举时的槽位找回物理表内的热点，避免误合并同名根。
      auto &hb = tb.hotspots.at(entry.hotspotIndex);
      // 首个成员到达时才为该槽位创建两份摘要和计数器。
      if (!hb) {
        // 从零开始接收本热点的样本，其他槽位不受影响。
        hb.emplace();
      }
      // 热点年龄直接用扫描秒数减有效访问秒数，晚于扫描开始的访问可能得到负值。
      hb->age.append(static_cast<double>(now.toSeconds() - accessTime.toSeconds()));
      // 热点也纳入零次访问的成员，保持与列举时成员数一致。
      hb->accessCount.append(static_cast<double>(entry.accessCount));
      // 检查当前成员是否属于热点内从未访问的那部分对象。
      if (entry.accessCount == 0) {
        // 此处分子只对应当前槽位，不能复用整个映射表的零值计数。
        ++hb->zeroAccessCount;
      }
      // 写回目标和临时缓冲区使用同一下标，成员总数来自列举阶段。
      auto &hotspot = ts.hotspots[entry.hotspotIndex];
      // 先计入当前成员，恰好收齐才结算，若成员不足则不会在表级收尾时补算。
      if (++hb->sampleCount == hotspot.blobCount) {
        // 把该根所有成员的空闲秒数汇总到热点记录。
        fillDistribution(hb->age, hotspot.ageDistribution);
        // 同一批成员的访问次数独立生成分位数。
        fillDistribution(hb->accessCount, hotspot.accessCountDistribution);
        // 释放缓冲区前用实际收齐的成员数计算零访问占比。
        hotspot.zeroAccessCountRatio = zeroRatio(hb->zeroAccessCount, hb->sampleCount);
        // Phase 1 lists physical tables contiguously. Release completed roots
        // here instead of keeping all tables' sample buffers until the end.
        // 销毁当前热点的两份摘要，保留槽位以免改变后续热点下标。
        hb.reset();
      }
    }
  }

  // 不同物理表可能继续向同一映射表贡献样本，因此表级分布在全链遍历后结算。
  for (auto &[table, tb] : builders) {
    // 将当前表的临时结果写回调用方持有的统计记录。
    auto &ts = tableAccum.at(table);
    // 只有表内至少一个对象的合并访问次数为正，才有通用复用样本。
    if (tb.reuseAge) {
      // 保存包含有效次时间戳影响的通用复用时长分布。
      fillDistribution(*tb.reuseAge, ts.reuseAgeDistribution);
    }
    // 有通用样本也可能没有被访问过的 STATE，需独立判断。
    if (tb.stateReuseAge) {
      // 将仅使用主时间戳的结果写到 STATE 专用字段。
      fillDistribution(*tb.stateReuseAge, ts.stateReuseAgeDistribution);
    }
    // 只要表内有对象就输出次数分布，包括全为零的情形。
    if (tb.accessCount) {
      // 次数分布描述淘汰前的清单，后续条件删除不会重算这些分位点。
      fillDistribution(*tb.accessCount, ts.accessCountDistribution);
    }
    // 按整表的实际计数求比例，不能直接平均各热点的占比。
    ts.zeroAccessCountRatio = zeroRatio(tb.zeroAccessCount, tb.accessCountSamples);
    // 同步输出淘汰前分母，让消费者能按样本数加权合并多条链的占比。
    ts.accessCountSamples = tb.accessCountSamples;
  }
}

}  // namespace hf3fs::gc_worker::server
