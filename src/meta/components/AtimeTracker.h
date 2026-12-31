#pragma once

#include <atomic>
#include <folly/container/F14Set.h>
#include <memory>
#include <utility>
#include <vector>

#include "common/kv/IKVEngine.h"
#include "common/kv/TransactionRetry.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/CPUExecutorGroup.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/Shards.h"
#include "common/utils/UtcTime.h"
#include "fbs/meta/Common.h"

namespace hf3fs::meta::server {

// Batch best-effort atime updates and deduplicate recently accessed inodes
// to reduce metadata writes.

// 汇集本机负责或转发失败的访问记录，让读请求无需等待访问时间写入元数据。
class AtimeTracker {
 public:
  // 分别控制接收、内存去重、定期写回和跨节点分发。
  struct Config : ConfigBase<Config> {
    // 关闭时请求入口直接应答，定时任务也不发起写回。
    CONFIG_HOT_UPDATED_ITEM(enable, false);
    // Collect metrics and samples without writing to FDB.
    // 演练时照常取走缓冲并登记去重，但跳过数据库事务。
    CONFIG_HOT_UPDATED_ITEM(dry_run, false);

    // Flush thresholds and concurrency
    // 周期从本轮检查开始算，写回耗时计入其中，间隔换算为零微秒时本轮后退出。
    CONFIG_HOT_UPDATED_ITEM(check_interval, 50_ms);
    // 缓冲条目达到此数即可触发定时写回。
    CONFIG_HOT_UPDATED_ITEM(flush_min_count, 1024u);
    // 从上轮定时写回结束计时，长时间空闲后首个编号可在下次检查时直接触发写回。
    CONFIG_HOT_UPDATED_ITEM(flush_max_delay, 30_s);
    // 限制同一分片中单个读写事务容纳的编号数。
    CONFIG_HOT_UPDATED_ITEM(flush_batch_size, 50u, ConfigCheckers::checkPositive);
    // 限制一轮内同时处理的非空缓冲分片数。
    CONFIG_HOT_UPDATED_ITEM(flush_concurrency, 4u, ConfigCheckers::checkPositive);
    // 限制每个事务内并行加载 inode 的任务数。
    CONFIG_HOT_UPDATED_ITEM(flush_load_concurrency, 8u, ConfigCheckers::checkPositive);

    // Timestamp precision
    // 将本轮开始时的服务端时间向下对齐到此粒度。
    CONFIG_HOT_UPDATED_ITEM(atime_granularity, 1_h);
    // Skip inodes with a recent atime during flush.
    // 候选时间要比现有访问、修改、状态变更时间的最大值至少晚这么久。
    CONFIG_HOT_UPDATED_ITEM(relatime_threshold, 3_h);
    // Duration of each deduplication window.
    // 样本桶和去重桶共用窗口宽度，计算桶号时最少按一秒处理。
    CONFIG_HOT_UPDATED_ITEM(dedup_interval, 1_h);

    // Memory limits
    // 总预算均分到各缓冲分片，余数不会分给热点分片。
    CONFIG_HOT_UPDATED_ITEM(max_buffer_entries, (1ll << 20), ConfigCheckers::checkPositive);
    // 单个去重桶按近似计数限流，设为零时所有登记都被拒绝。
    CONFIG_HOT_UPDATED_ITEM(max_dedup_entries, (1ll << 30));

    // Cardinality estimation
    // 仅选取编号哈希能被该正数整除的文件，估算时乘回此倍数。
    CONFIG_HOT_UPDATED_ITEM(sampling_rate, 1000ll, ConfigCheckers::checkPositive);
    // 每个样本桶在加锁前检查预算，并发插入可能同时通过检查。
    CONFIG_HOT_UPDATED_ITEM(max_sample_entries, (100ll << 20));

    // FDB transaction retries
    // 常规写回默认允许三次重试，停机尾批另行禁用重试。
    CONFIG_OBJ(retry_transaction, kv::TransactionRetry, [](auto &c) { c.set_max_retry_count(3); });

    // Forwarding
    // 允许入口按 inode 归属转发，已转发的请求直接在接收端处理。
    CONFIG_HOT_UPDATED_ITEM(enable_forward, true);
    // 限制单次远端转发等待时间，失败后由入口节点接手。
    CONFIG_HOT_UPDATED_ITEM(forward_timeout, 3_s);
  };

  // 借用服务配置并持有引擎，构造后还需显式启动周期任务。
  AtimeTracker(const Config &config, std::shared_ptr<kv::IKVEngine> kvEngine)
      : config_(config),
        kvEngine_(std::move(kvEngine)) {}

  // 析构时等待已启动的任务结束并尝试写回剩余记录。
  ~AtimeTracker() { stopAndJoin(); }

  // 在外部执行器上注册周期检查，任务捕获当前对象。
  void start(CPUExecutorGroup &exec);
  // 同步停止周期任务并尝试最后一次写回，不保证每个编号都已更新。
  void stopAndJoin();

  // MetaOperator 已检查开关，转发超时后也会交回本机，两个节点可能都收到同一编号。
  void addInodes(const std::vector<InodeId> &inodes);

  // 供请求入口决定是否按目标 Meta 拆分本批。
  bool enableForward() const { return config_.enable_forward(); }
  // 供同一批远端转发共用一次读取的超时时长。
  Duration forwardTimeout() const { return config_.forward_timeout(); }

 private:
  // 缓冲和每个时间桶各自划分为固定数量的独立锁区。
  static constexpr size_t kNumShards = 83;

  // Rotation clears a bucket in place, so references stay valid. A concurrent
  // insert may land in a reused bucket and extend deduplication slightly.
  // 用两个可复用的桶容纳相邻窗口，按需轮换而无需定时搬移所有编号。
  template <typename Bucket>
  class RollingBuckets {
   public:
    // 获取目标窗口的桶，返回的引用不会阻止后续轮换。
    Bucket &current(int64_t curBucketId) {
      // 先遍历固定槽位，命中时不争用轮换锁。
      for (auto &b : buckets_) {
        // 获取发布后的桶号即可复用该槽，集合内容另有分片锁。
        if (b.bucketId.load(std::memory_order_acquire) == curBucketId) return b;
      }
      // 串行选择和清空待复用槽，防止两个轮换者同时改写桶号。
      std::lock_guard lock(mtx_);
      // 等锁时其他请求可能已经完成轮换，必须重新查找。
      for (auto &b : buckets_) {
        // 若目标桶已就绪就直接返回，避免清掉刚加入的编号。
        if (b.bucketId.load(std::memory_order_acquire) == curBucketId) return b;
      }
      // 保留紧邻目标窗口的前一桶，供跨窗口去重。
      auto prevId = curBucketId - 1;
      // 仅当首槽存放前一窗口时才覆盖第二槽。
      auto &victim = (buckets_[0].bucketId.load(std::memory_order_relaxed) != prevId) ? buckets_[0] : buckets_[1];
      // 在原对象上逐片清空，旧引用仍可能与本次清理交错。
      victim.clear();
      // 在清理完成后发布桶号，供无轮换锁的查找路径识别。
      victim.bucketId.store(curBucketId, std::memory_order_release);
      // 返回固定槽位的引用，退出时释放轮换锁。
      return victim;
    }

    // 对已启用的桶执行同步回调，窗口有效性由调用方判断。
    template <typename F>
    void forEach(F &&f) {
      // 逐槽查看桶号，两次观察之间可能发生轮换。
      for (auto &b : buckets_) {
        // 负桶号表示尚未分配窗口，不纳入查找或统计。
        if (b.bucketId.load(std::memory_order_acquire) >= 0) f(b);
      }
    }

   private:
    // 只保护轮换者的复查、选槽和发布，不覆盖普通插入。
    std::mutex mtx_;
    // 两个槽位常驻对象内，复用时改变内容和桶号。
    std::array<Bucket, 2> buckets_;
  };

  // --- Buffer ---
  // 每个缓冲分片按 inode 编号合并尚未取走的访问。
  using BufferSet = folly::F14FastSet<InodeId>;

  // 逐片加锁求和，结果供触发判断使用，允许并发插入造成偏差。
  size_t bufferSize();

  // Time buckets shared by deduplication and sampling
  // 每个时间桶分片只保存不同的文件编号。
  using InodeSet = folly::F14FastSet<InodeId>;

  // 将窗口身份、分片集合和快速容量估计放在同一个可复用槽内。
  struct TimeBucket {
    // 初始负值让遍历者跳过尚未发布的槽位。
    std::atomic<int64_t> bucketId{-1};
    // 同一编号总落在同一把分片锁下，查询和插入互斥。
    Shards<InodeSet, kNumShards> shards;
    // 提供跨片容量预检和统计，轮换期间可能与实际集合大小不同步。
    std::atomic<size_t> count{0};

    // 轮换时清空各片并重置计数，不一次持有所有分片锁。
    void clear() {
      // 每片独占清理，已经清过的片可再次接收并发插入。
      shards.iterate([](auto &set) { set.clear(); });
      // 已清分片若在归零前又插入编号，集合会保留该编号，但这次增量会被抹去。
      count.store(0, std::memory_order_relaxed);
    }

    // 判断该窗口内是否已登记指定文件。
    bool contains(InodeId id) {
      // 按编号定位并锁住单片，避免读取正在插入或清空的集合。
      return shards.withLock([&](InodeSet &set) { return set.count(id) > 0; }, id);
    }

    // 仅首次插入返回真，超过预算和重复编号都返回假。
    bool insert(InodeId id, size_t maxEntries) {
      // 容量检查先于分片锁，各片可能同时看到尚有余量。
      if (count.load(std::memory_order_relaxed) >= maxEntries) return false;
      // 默认按未新增处理，只有集合确认插入后才改变结果。
      bool inserted = false;
      // 在目标片内把判重和计数增加连在一起，排除同片清理。
      shards.withLock(
          [&](InodeSet &set) {
            // 用集合返回值区分本次新增与已有编号。
            auto [_, ins] = set.insert(id);
            // 重复访问不会占用第二份计数。
            if (ins) {
              // 各片共用原子计数，避免不同分片的增量相互覆盖。
              count.fetch_add(1, std::memory_order_relaxed);
              // 将成功新增的结果带出锁内回调。
              inserted = true;
            }
          },
          id);
      // 离开分片锁后返回本次是否真正增加条目。
      return inserted;
    }
  };

  // 按服务端时间和配置窗口计算整数桶号。
  int64_t getBucketId(UtcTime t) const;
  // 只设前一窗口这个下界，时钟回拨后桶号较大的槽仍可命中。
  bool isDedupRecent(InodeId id);
  // 将处理过的编号登记到本轮开始时间所属的窗口。
  void markDeduped(InodeId id, UtcTime now);

  // 根据编号稳定采样，让同一文件的重复访问得到相同选择。
  bool shouldSample(InodeId id) const;
  // 将通过采样的编号放入接收时刻所属的样本桶。
  void addToSample(InodeId id, UtcTime now);
  // 只取当前窗口的样本数量，未建桶时返回零。
  size_t currentSampleSize();

  // --- Tick / Flush ---
  // 周期采集各项计数，满足门槛后等待整轮写回结束。
  CoTask<void> tick();
  // 取走所有分片，停机调用可要求各批不重试。
  CoTask<void> doFlush(bool bestEffort = false);
  // 接管一个分片并串行处理其事务批次。
  CoTask<void> flushSet(BufferSet inodes, UtcTime flushAtime, UtcTime now, bool bestEffort);
  // 借用批次直到事务结束，成功后整批尝试登记去重，最终失败的批次不重新入队。
  CoTask<void> flushBatch(const std::vector<InodeId> &batch, UtcTime flushAtime, UtcTime now, bool bestEffort);

  // 服务持有配置，接收路径和周期任务都可读取热更新值。
  const Config &config_;
  // 持有共享引擎直到最后一轮事务结束。
  std::shared_ptr<kv::IKVEngine> kvEngine_;

  // 请求线程和写回任务按片互斥插入或交换集合。
  Shards<BufferSet, kNumShards> buffer_;
  // 记录演练或成功批次处理过的编号，用于入口和写回前两次过滤。
  RollingBuckets<TimeBucket> dedupBuckets_;
  // 独立统计抽中的不同编号，缓冲丢弃也可能留下样本。
  RollingBuckets<TimeBucket> sampleBuckets_;

  // 保存上次定时写回结束的 UTC 微秒数，初始零值以纪元为起点。
  std::atomic<int64_t> lastFlushTimeUs_{0};
  // 独占周期任务管理器，停止后置空以免重复执行尾批。
  std::unique_ptr<BackgroundRunner> runner_;
};

}  // namespace hf3fs::meta::server
