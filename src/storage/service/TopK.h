#pragma once

#include <algorithm>
#include <atomic>
#include <cstring>
#include <folly/Likely.h>
#include <folly/Random.h>
#include <folly/concurrency/ConcurrentHashMap.h>
#include <folly/logging/xlog.h>
#include <folly/small_vector.h>
#include <memory>
#include <string>
#include <vector>

#include "common/utils/ConfigBase.h"
#include "common/utils/Duration.h"
#include "common/utils/MurmurHash3.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage {

// Lock-free top-k read statistics based on a count-min sketch (CMS).
//
// `add()` samples the read and then performs `cms_depth` relaxed fetch_add's on the
// sketch -- no lock, no string formatting, no heap allocation on the hot path, so it is
// safe and cheap to call from IO-path coroutines under high concurrency. `count()` is a
// pure read of the sketch (min over rows, scaled back by the sampling rate) and reflects
// reads of the *current* interval immediately, so hot chunk cache admission no longer
// waits for an interval rollover.
//
// For the periodic top-k log, a key whose estimate crosses the candidate threshold is
// recorded once in a small concurrent map (a rare event: at most once per hot key per
// interval, deduplicated by a lock-free find). `log()` re-estimates all candidates from
// the sketch, prints the top-k, then resets the sketch and the candidate map for the
// next interval. The reset races benignly with concurrent `add()`s: a few samples may be
// lost or attributed to the next interval, which is fine for statistics.
// 按链和块估算本周期的读热度，缓存准入直接查计数表，周期日志只遍历候选块。
class TopK {
 public:
  // 排名和采样参数可随周期更新，计数表的形状在构造时固定。
  struct Config : ConfigBase<Config> {
    // 日志最多保留前 k 名，取零还会关闭读路径的计数和查询，校验要求小于一千。
    CONFIG_HOT_UPDATED_ITEM(k, 10u, [](auto v) { return v < 1000; });
    // 默认抽取四分之一的读，查询时按同一概率折算访问量。
    CONFIG_HOT_UPDATED_ITEM(sample, 0.25);
    // 日志常规门槛作用于折算后的次数，前十个输出还可按固定门槛入选。
    CONFIG_HOT_UPDATED_ITEM(threshold, 10000u);
    // CheckWorker 用此间隔判断何时汇总并清零。
    CONFIG_HOT_UPDATED_ITEM(interval, 60_s);
    // count-min sketch geometry, fixed at construction. memory = cms_width * cms_depth *
    // 4 bytes (1 MB with the defaults). width must be a power of two.
    // 每行至少有一千零二十四列，二次幂宽度才能用低位掩码选列。
    CONFIG_ITEM(cms_width, 1u << 16, [](auto v) { return v >= 1024 && (v & (v - 1)) == 0; });
    // 每次采样更新一至八行，增加行数可降低各行同时碰撞的机会。
    CONFIG_ITEM(cms_depth, 4u, [](auto v) { return 1u <= v && v <= 8u; });
  };

  // 默认对象没有计数表，即使后来刷新配置也不会分配表。
  TopK() = default;
  // Components 按配置一次分配整张表，行数和列数决定原子计数器总数。
  explicit TopK(const Config &cfg)
      : width_(cfg.cms_width()),
        depth_(cfg.cms_depth()),
        table_(std::make_unique<std::atomic<uint32_t>[]>(size_t(width_) * depth_)) {
    // 首次汇总前就按初始排名上限决定是否采样。
    k_ = cfg.k();
    // 保存本周期用于抽样和反推总次数的概率。
    sample_ = cfg.sample();
    // 预先换算样本门槛，避免每次读都做浮点换算。
    candidateRawThreshold_ = candidateThreshold(cfg);
  }

  // batchRead 跳过内联数据和缓存命中，在磁盘准入前采样，其余作业即使准备失败也可能计入。
  void add(ChainId chainId, const ChunkId &chunkId) {
    // 排名关闭或未分配表时直接跳过，连随机采样也不做。
    if (!k_.load(std::memory_order_relaxed) || table_ == nullptr) {
      return;
    }
    // 概率上限为一，未抽中的读不会影响计数或候选集。
    if (!folly::Random::randBool(std::min(sample_.load(std::memory_order_relaxed), 1.0))) {
      return;
    }
    // 把链号纳入键，区分不同链上的同名块。
    auto key = makeRawKey(chainId, chunkId);
    // 视图只借用本次调用的缓冲区，跨调用保留时必须复制。
    auto view = std::string_view(key.data(), key.size());

    // add to the sketch: one relaxed fetch_add per row, entirely lock-free.
    // 宽度减一得到列号掩码，行偏移另算。
    const uint32_t mask = width_ - 1;
    // 以最大值起步，使第一行的计数也能参与取最小值。
    uint32_t est = std::numeric_limits<uint32_t>::max();
    // 每行用不同种子定位同一块，分散其他块带来的碰撞。
    for (uint32_t d = 0; d < depth_; ++d) {
      // 只保留哈希值中能覆盖本行列号的低位。
      auto idx = hash(view, d) & mask;
      // 原子加一返回旧值，各行各自更新，不要求整张表同时可见。
      auto prev = table_[size_t(d) * width_ + idx].fetch_add(1, std::memory_order_relaxed);
      // 用包含本次采样的新值取最小值，减轻个别行碰撞造成的高估。
      est = std::min(est, prev + 1);
    }

    // the estimate only grows within an interval, so every key that becomes hot is
    // guaranteed to be observed crossing the threshold by one of its own adds.
    // 样本估计达到候选门槛才访问并发表，普通读到此结束。
    if (UNLIKELY(est >= candidateRawThreshold_.load(std::memory_order_relaxed))) {
      // 尝试登记日志候选，即使登记失败也保留刚才的计数。
      maybeAddCandidate(chainId, chunkId, view);
    }
  }

  // Returns the estimated read count of the chunk in the current interval (the sampled
  // CMS estimate scaled back by the sampling rate). The lookup is lock-free (relaxed
  // atomic loads only) and never contends with `add()`. Being a count-min sketch the
  // estimate never undercounts a sampled key; it may overcount on hash collisions,
  // bounded by the sketch width. Returns 0 if topk is disabled.
  // 读取比例门槛非正时，batchRead 在 add 之后比较估计次数与填充门槛，本次若被抽中即可贡献热度。
  size_t count(ChainId chainId, const ChunkId &chunkId) const {
    // 禁用统计或没有表时无法提供热度证据。
    if (!k_.load(std::memory_order_relaxed) || table_ == nullptr) {
      return 0;
    }
    // 与抽样路径一样将超过一的概率按全量处理。
    auto sample = std::min(sample_.load(std::memory_order_relaxed), 1.0);
    // 非正概率无法用于还原总量，返回零以避免除零。
    if (sample <= 0.0) {
      return 0;
    }
    // 复用写入时的二进制布局，确保每行查到相同位置。
    auto key = makeRawKey(chainId, chunkId);
    // 直接查表，无须等该块进入日志候选集。
    auto raw = rawEstimate(std::string_view(key.data(), key.size()));
    // 按采样概率反推访问量，转为整数时舍去小数。
    return size_t(raw / sample);
  }

  // Called by CheckWorker every `interval`: logs the top-k hot chunks of the finished
  // interval, applies hot-updated config items, and resets the sketch for the next one.
  // 汇总当前候选并重置周期，读协程在汇总期间仍可更新计数。
  void log(const Config &cfg) {
    // 只有构造时分配过表才有可汇总和清零的计数器。
    if (table_ != nullptr) {
      // 用上一周期实际保存的采样率解释旧样本。
      auto sample = std::min(sample_.load(std::memory_order_relaxed), 1.0);
      // 概率非正时沿用原始值，避免计算无效倒数。
      double scale = sample > 0.0 ? 1.0 / sample : 1.0;

      // re-estimate all candidates from the sketch and keep the top-k.
      // 临时保存可读块名和折算次数，排序无需再次访问并发表。
      std::vector<std::pair<std::string, size_t>> top;
      // 逐个重估已登记的块，未入选的块不会出现在日志中。
      for (auto it = candidates_.cbegin(); it != candidates_.cend(); ++it) {
        // 用候选保存的原始字节查询入选后继续增长的计数。
        auto raw = rawEstimate(it->second->rawKey);
        // 把折算结果复制到本次汇总的本地列表。
        top.emplace_back(it->second->display, size_t(raw * scale));
      }
      // 按估算次数从高到低排列，同次数没有额外排序规则。
      std::sort(top.begin(), top.end(), [](const auto &a, const auto &b) { return a.second > b.second; });
      // 按本周期保存的 k 截榜，随后用汇总时配置的 threshold 筛选，二者可能来自不同版本。
      if (auto k = k_.load(std::memory_order_relaxed); top.size() > k) {
        // 后续过滤即使淘汰前面的块也不再补入榜外候选。
        top.resize(k);
      }

      // 单独记录通过门槛的条目，前十名额按已输出数量计算。
      std::vector<std::string> filtered;
      // 顺着降序列表筛选，优先占用名额的是更热的块。
      for (const auto &[chunk, cnts] : top) {
        // 前十项可凭超过五千次入选，任何位置超过当前配置门槛也可入选。
        if ((filtered.size() < 10 && cnts > kMinLogCount) || cnts > cfg.threshold()) {
          // 只有通过筛选的条目才占用一个输出名额。
          filtered.push_back(fmt::format("{}: {}", chunk, cnts));
        }
      }
      // 没有达标块时不打印空榜，仍继续清零。
      if (!filtered.empty()) {
        auto msg = fmt::join(filtered.begin(), filtered.end(), ", ");
        XLOGF(INFO2, "topk chunks: {}", msg);
      }

      // reset the sketch for the next interval.
      // 逐格重置全部行，周期切换没有阻塞并发采样。
      for (size_t i = 0, n = size_t(width_) * depth_; i < n; ++i) {
        // 并发加一若先于该格清零会被覆盖，统计允许跨周期误差。
        table_[i].store(0, std::memory_order_relaxed);
      }
    }

    // apply hot-updated config items and clear the candidates.
    // 旧榜处理完再启用新的排名上限。
    k_ = cfg.k();
    // 下一周期的抽样与查询改用新概率。
    sample_ = cfg.sample();
    // 根据新概率和日志阈值重新计算入选所需的样本数。
    candidateRawThreshold_ = candidateThreshold(cfg);
    // 清表与清候选之间登记的块也可能被移除，后续采样达标时可再次登记。
    candidates_.clear();
  }

 private:
  // raw key bytes: chain id (4 bytes) + chunk id bytes. built on the stack, no heap
  // allocation for ordinary chunk ids.
  // 常见键可放在六十四字节的内联空间，过长时容器可扩展。
  using KeyBuf = folly::small_vector<char, 64>;

  // 拼接本机表示的链号和原始块号，专供进程内统计。
  static KeyBuf makeRawKey(ChainId chainId, const ChunkId &chunkId) {
    // 先取链号底层整数，避免把包装类型的额外布局纳入哈希。
    auto chain = chainId.toUnderType();
    // 借用块号原始数据，避免在每次读时格式化。
    const auto &chunk = chunkId.data();
    // 按两部分的确切字节数分配，键中可含零字节。
    KeyBuf key(sizeof(chain) + chunk.size());
    // 前缀固定为链号的字节表示。
    std::memcpy(key.data(), &chain, sizeof(chain));
    // 紧接链号复制完整块号，不附加字符串终止符。
    std::memcpy(key.data() + sizeof(chain), chunk.data(), chunk.size());
    return key;
  }

  // 用指定种子将任意长度的二进制键映射成三十二位值。
  static uint32_t hash(std::string_view key, uint32_t seed) {
    uint32_t h = 0;
    // 显式传入长度，嵌入的零字节也参与哈希。
    MurmurHash3_x86_32(key.data(), key.size(), seed, &h);
    return h;
  }

  // 只读取各行的最小样本数，调用方负责按概率折算。
  uint32_t rawEstimate(std::string_view key) const {
    // 查询沿用更新时的列号范围。
    const uint32_t mask = width_ - 1;
    // 最大初值不会压低任一行读出的计数。
    uint32_t est = std::numeric_limits<uint32_t>::max();
    // 遍历所有行，任一行较小的值都能收紧估计。
    for (uint32_t d = 0; d < depth_; ++d) {
      // 行号也作为种子，与采样时的定位规则一致。
      auto idx = hash(key, d) & mask;
      // 分行原子读取允许看到不同更新时刻，结果只用于近似统计。
      est = std::min(est, table_[size_t(d) * width_ + idx].load(std::memory_order_relaxed));
    }
    return est;
  }

  // the minimum raw (sampled) count that makes a key worth logging: `log()` only prints
  // entries whose scaled count exceeds min(kMinLogCount, threshold).
  // 把两个日志门槛中较宽松的一个换算为候选登记门槛。
  static uint32_t candidateThreshold(const Config &cfg) {
    // 换算前将概率限制在零到一之间。
    double sample = std::clamp(cfg.sample(), 0.0, 1.0);
    // 兼顾前十名的例外规则，避免只按常规阈值漏掉候选。
    double minLogged = std::min<double>(kMinLogCount, cfg.threshold());
    // 向下取整允许提前登记，但至少要观察到一个样本。
    return std::max<uint32_t>(1, uint32_t(minLogged * sample));
  }

  // 为尚未登记的达标指纹尝试保存重估和打印所需的数据。
  void maybeAddCandidate(ChainId chainId, const ChunkId &chunkId, std::string_view rawKey) {
    // 64-bit fingerprint for deduplication; a collision only affects the periodic log.
    // 将两个不同种子的结果拼成指纹，碰撞只会合并日志候选。
    auto key64 = (uint64_t(hash(rawKey, kSeedHi)) << 32) | hash(rawKey, kSeedLo);
    // 已登记的热块再次命中时跳过分配和格式化。
    if (candidates_.find(key64) != candidates_.cend()) {
      return;  // lock-free fast path: hot keys land here on every add after crossing.
    }
    // 容量检查和插入分开进行，并发下这里只是软上限。
    if (candidates_.size() >= kMaxCandidates) {
      return;
    }
    // 新建独立对象供并发表持有，读取方只看到发布后的内容。
    auto candidate = std::make_shared<Candidate>();
    // 复制临时视图的字节，使周期汇总不依赖读协程的栈。
    candidate->rawKey.assign(rawKey.begin(), rawKey.end());
    // 提前生成日志名称，汇总时无需再持有原块对象。
    candidate->display = fmt::format("{}/{}", chainId, chunkId.toString());
    // 同指纹并发插入由容器去重，已有条目不会被覆盖。
    candidates_.insert(key64, std::move(candidate));
  }

  // 输出不足十项时，超过此值即可入选，配置门槛更低时仍可按配置入选。
  static constexpr size_t kMinLogCount = 5000;
  // 限制候选存储与周期排序开销，满时仍更新计数表。
  static constexpr size_t kMaxCandidates = 1024;
  // 指纹高半部使用独立于行号的种子。
  static constexpr uint32_t kSeedHi = 0x9E3779B9;
  // 指纹低半部另选种子以区分高半部碰撞的键。
  static constexpr uint32_t kSeedLo = 0x85EBCA6B;

  // 候选保存两种键表示，次数在汇总时重新读取。
  struct Candidate {
    // 拥有查表所需的完整二进制键。
    std::string rawKey;   // to re-estimate from the sketch at log time.
    // 保存链号和可读块号组成的日志文本。
    std::string display;  // human-readable "chain/chunk" for the log.
  };

  // 零值使默认对象在读路径直接跳过统计。
  std::atomic<size_t> k_{0};
  // 原子保存采样概率供读协程与周期汇总共享。
  std::atomic<double> sample_{0.0};
  // 初值取最大值，配置生效后改为未折算的样本门槛。
  std::atomic<uint32_t> candidateRawThreshold_{std::numeric_limits<uint32_t>::max()};
  // 每行列数同时决定选列掩码和行间跨度。
  uint32_t width_{0};
  // 行数决定每次访问需读写多少个计数器。
  uint32_t depth_{0};
  // 实例独占按行连续排列的计数器数组，默认构造时为空。
  std::unique_ptr<std::atomic<uint32_t>[]> table_;  // cms_depth rows x cms_width counters.
  // 按指纹共享只读候选，周期清理与读路径登记可并发进行。
  folly::ConcurrentHashMap<uint64_t, std::shared_ptr<const Candidate>> candidates_;
};

}  // namespace hf3fs::storage
