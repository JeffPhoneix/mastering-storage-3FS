#include "meta/components/AtimeTracker.h"

#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/hash/Hash.h>
#include <folly/logging/xlog.h>

#include "common/kv/WithTransaction.h"
#include "common/monitor/Recorder.h"
#include "fdb/FDBRetryStrategy.h"
#include "meta/store/Inode.h"

namespace hf3fs::meta::server {

namespace {
// Incoming updates
// 统计送到本机缓冲入口的编号总数，包含随后被过滤的项。
monitor::CountRecorder atimeReceived("meta_server.atime_received");
// 只统计入口命中近期窗口的次数，不包括集合内部合并。
monitor::CountRecorder atimeDedupFiltered("meta_server.atime_dedup_filtered");
// 记录分片已满时被拒绝的输入次数。
monitor::CountRecorder atimeBufferDropped("meta_server.atime_buffer_dropped");

// Flush metrics
// 统计满足定时写回门槛的轮数，停机尾批不走此处。
monitor::CountRecorder atimeFlushTotal("meta_server.atime_flush_total");
// 统计从缓冲取走的编号，包含演练和二次过滤的项。
monitor::CountRecorder atimeFlushedInodes("meta_server.atime_flushed_inodes");
// 仅汇总成功事务中执行了访问时间写入的条目。
monitor::CountRecorder atimeUpdated("meta_server.atime_updated");
// 这一项同时计入加载错误和查无记录两种情况。
monitor::CountRecorder atimeSkippedNotFound("meta_server.atime_skipped_not_found");
// 记录未达到相对时间门槛的文件数。
monitor::CountRecorder atimeSkippedRecent("meta_server.atime_skipped_recent");
// 按成功提交的事务批次计数，即使其中没有实际更新。
monitor::CountRecorder atimeBatchCommitted("meta_server.atime_batch_committed");
// 记录事务最终失败的批次，单项加载失败可被单独跳过。
monitor::CountRecorder atimeBatchFailed("meta_server.atime_batch_failed");
// 计量定时写回从取缓冲到所有分片任务结束的耗时。
monitor::LatencyRecorder atimeFlushLatency("meta_server.atime_flush_latency");

// Buffer and deduplication gauges
// 记录周期检查时尚在缓冲中的不同编号数。
monitor::ValueRecorder atimeBufferSize("meta_server.atime_buffer_size");
// 汇总有效去重桶计数，跨桶不再求并集。
monitor::ValueRecorder atimeDedupSize("meta_server.atime_dedup_size");
// 估算本窗口通过入口去重的不同编号数，包含采样后因缓冲已满被丢弃的项。
monitor::ValueRecorder atimeEstimatedUnique("meta_server.atime_estimated_unique");
}  // namespace

// --- Buffer ---

// 汇总各片待处理的编号数量，用于决定是否提前写回。
size_t AtimeTracker::bufferSize() {
  // 从空缓冲开始累计各片观察值。
  size_t total = 0;
  // 每次只锁一片取大小，先统计的分片随后仍可接收上报。
  buffer_.iterate([&](BufferSet &set) { total += set.size(); });
  // 返回近似总数，真正取走的数量由写回时重新计算。
  return total;
}

// 将本地上报和转发失败的编号合并到分片缓冲。
void AtimeTracker::addInodes(const std::vector<InodeId> &inodes) {
  // 整除分配每片容量，总预算小于分片数时各片都没有可用名额。
  auto maxPerShard = config_.max_buffer_entries() / kNumShards;
  // 本批采样共用接收时刻，近期去重则逐项读取当前时间。
  auto now = UtcClock::now();

  // 在去重和容量检查之前记录原始输入量。
  atimeReceived.addSample(inodes.size());

  // 先用本次调用私有的分组收集编号，减少重复获取同一把锁。
  std::array<std::vector<InodeId>, kNumShards> perShard;
  // 本批命中近期桶的次数最后合并上报。
  size_t dedupFiltered = 0;
  // 逐个筛选输入，尚在缓冲中的重复编号稍后由集合合并。
  for (auto id : inodes) {
    // 已在近期窗口处理过的文件无需再次采样和排队。
    if (isDedupRecent(id)) {
      // 累加过滤次数，保留原始访问频次信息。
      ++dedupFiltered;
      // 跳过本编号，继续检查同批其余文件。
      continue;
    }
    // 在检查缓冲容量前采样，满片丢弃的编号也能被统计。
    addToSample(id, now);
    // 使用与分片锁相同的定位函数，稍后可直接按下标加锁。
    perShard[buffer_.position(id)].push_back(id);
  }
  // 一次记录本批被近期窗口拦下的输入量。
  atimeDedupFiltered.addSample(dedupFiltered);

  // 每个分片只申请一次锁，批量合入属于它的编号。
  for (size_t i = 0; i < kNumShards; i++) {
    // 空组不与正在交换缓冲的写回任务争锁。
    if (perShard[i].empty()) continue;
    // 将容量判断和整组插入放在同一片锁内，写回只能在组外换走集合。
    buffer_.withLockAt(
        [&](BufferSet &set) {
          // 逐项检查剩余空间，前一次新增会影响下一项的准入。
          for (auto id : perShard[i]) {
            // 先判断容量再尝试去重，满片时重复编号也按丢弃计。
            if (set.size() >= maxPerShard) {
              // 本机不为超出容量的输入安排补写。
              atimeBufferDropped.addSample(1);
              // 放弃当前编号，仍按输入逐项统计后续丢弃。
              continue;
            }
            // 同一片内相同编号只保留一次，缓冲中不保存客户端访问时刻。
            set.insert(id);
          }
        },
        i);
  }
}

// --- Dedup ---

// 把 UTC 时间映射到采样和去重共用的窗口编号。
int64_t AtimeTracker::getBucketId(UtcTime t) const {
  // 窗口长度截为整秒且至少为一，避免零除。
  auto intervalSecs =
      std::max(int64_t{1}, std::chrono::duration_cast<std::chrono::seconds>(config_.dedup_interval()).count());
  // 使用绝对秒数划分窗口，边界与进程启动时间无关。
  return t.toSeconds() / intervalSecs;
}

// 判断编号是否已在近期窗口登记，供接收和写回两处过滤。
bool AtimeTracker::isDedupRecent(InodeId id) {
  // 下界包含前一窗口，切换窗口时仍能识别刚处理过的文件。
  auto minBucketId = getBucketId(UtcClock::now()) - 1;
  // 没有已发布的桶时默认允许本次访问通过。
  bool found = false;
  // 遍历两个已启用的槽，久未轮换的旧桶可能仍留在内存。
  dedupBuckets_.forEach([&](TimeBucket &bucket) {
    // 只查不早于下界的桶，命中后不再获取其他桶的分片锁。
    if (!found && bucket.bucketId.load(std::memory_order_relaxed) >= minBucketId) found = bucket.contains(id);
  });
  // 返回任一有效桶是否命中，不检查待写缓冲。
  return found;
}

// 用写回开始时刻算桶号，窗口宽度仍取登记时的热更新值。
void AtimeTracker::markDeduped(InodeId id, UtcTime now) {
  // 桶满时放弃标记，后续同一文件仍可能再次进入缓冲。
  dedupBuckets_.current(getBucketId(now)).insert(id, config_.max_dedup_entries());
}

// --- Sampling ---

// 哈希取模为零才抽样，使重复读取不会增加该文件被选中的机会。
bool AtimeTracker::shouldSample(InodeId id) const { return std::hash<InodeId>{}(id) % config_.sampling_rate() == 0; }

// 按上报时刻维护独立的文件样本集合。
void AtimeTracker::addToSample(InodeId id, UtcTime now) {
  // 未抽中的编号不触发样本桶轮换。
  if (!shouldSample(id)) return;
  // 同一窗口按编号去重，达到样本上限后估算可能偏低。
  sampleBuckets_.current(getBucketId(now)).insert(id, config_.max_sample_entries());
}

// 统计当前窗口的样本规模，不累计上一窗口。
size_t AtimeTracker::currentSampleSize() {
  // 本窗口还没有采样时估算基数为零。
  size_t size = 0;
  // 按查询时刻确定窗口，旧样本不会因没有新上报而延长有效期。
  auto curBucketId = getBucketId(UtcClock::now());
  // 在已发布的槽位中定位与当前时刻匹配的桶。
  sampleBuckets_.forEach([&](TimeBucket &sb) {
    // 只读取匹配桶的近似计数，无需遍历所有样本。
    if (sb.bucketId.load(std::memory_order_relaxed) == curBucketId) size = sb.count.load(std::memory_order_relaxed);
  });
  return size;
}

// --- Lifecycle ---

// 将定时检查交给外部执行器上的后台协程。
void AtimeTracker::start(CPUExecutorGroup &exec) {
  XLOGF(INFO, "AtimeTracker start");
  // 从执行器组选择运行周期任务的执行器。
  runner_ = std::make_unique<BackgroundRunner>(&exec.pickNext());
  // 每轮等待本次检查结束，调度间隔通过配置读取器取得。
  runner_->start("AtimeFlush", [this]() -> CoTask<void> { co_await tick(); }, config_.check_interval_getter());
}

// 先停止周期写回再同步处理剩余缓冲，避免两个写回者争用尾批。
void AtimeTracker::stopAndJoin() {
  // 未启动或已停止时跳过整个收尾过程。
  if (runner_) {
    XLOGF(INFO, "AtimeTracker stopping, flushing remaining buffer");
    // 阻塞调用线程直到后台任务退出，不再有周期任务换走分片。
    folly::coro::blockingWait(runner_->stopAll());
    // 释放调度器并标明后续析构无需再执行尾批。
    runner_.reset();

    try {
      // 即使中途关闭 enable 也取走剩余项，仍遵守 dry_run，实际写回时不重试。
      folly::coro::blockingWait(doFlush(/*bestEffort=*/true));
    // 尾批抛出的标准异常只记录告警，已取走的编号不会恢复。
    } catch (const std::exception &e) {
      XLOGF(WARN, "AtimeTracker final flush failed: {}", e.what());
    }
    XLOGF(INFO, "AtimeTracker stopped");
  }
}

// --- Tick / Flush ---

// 周期检查缓冲和时间条件，即使不写回也更新观测值。
CoTask<void> AtimeTracker::tick() {
  // 取本轮判断延迟和去重桶有效期的时间基准。
  auto now = UtcClock::now();
  // 按分片估算等待写回的不同编号数。
  auto count = bufferSize();
  // 首轮从纪元零值算起，启用写回且沿用默认延迟时，首次发现非空缓冲就满足时间条件。
  auto lastFlush = UtcTime::fromMicroseconds(lastFlushTimeUs_.load(std::memory_order_relaxed));
  // 开启后数量达标即可写回，数量不足则要求缓冲非空且距上轮结束足够久。
  bool shouldFlush = config_.enable() && ((count >= config_.flush_min_count()) ||
                                          (count > 0 && (now - lastFlush) >= config_.flush_max_delay()));

  // 记录取走缓冲前的数量，便于观察积压。
  atimeBufferSize.set(count);
  // 将当前样本数乘采样倍率，得到本窗口的估计规模。
  atimeEstimatedUnique.set(currentSampleSize() * config_.sampling_rate());
  // 从零开始累加符合时间条件的桶计数。
  size_t dedupSize = 0;
  // 与入口判重使用相同的前一窗口下界。
  auto minBucketId = getBucketId(now) - 1;
  // 逐槽统计仍参与过滤的条目。
  dedupBuckets_.forEach([&](TimeBucket &b) {
    // 排除过期桶，两个桶中相同的编号可能分别计数。
    if (b.bucketId.load(std::memory_order_relaxed) >= minBucketId) dedupSize += b.count.load(std::memory_order_relaxed);
  });
  // 发布有效桶计数之和，供评估去重内存占用。
  atimeDedupSize.set(dedupSize);

  // 未达到门槛时保留现有缓冲和上次写回时间。
  if (!shouldFlush) co_return;

  // 按触发次数计量，即使后续批次失败也算一轮。
  atimeFlushTotal.addSample(1);
  // 用单调时钟测量耗时，避免系统时间调整影响延迟。
  auto begin = SteadyClock::now();
  // 等待本轮各分片结束后再安排下一轮检查。
  co_await doFlush();
  // 把并行分片的整体耗时作为一个样本。
  atimeFlushLatency.addSample(SteadyClock::now() - begin);
  // 记录本轮结束而非最后成功提交的时间，批次失败也重置延迟起点。
  lastFlushTimeUs_.store(UtcClock::now().toMicroseconds(), std::memory_order_relaxed);
}

// 逐片取走当前缓冲，随后在锁外演练或并发执行事务。
CoTask<void> AtimeTracker::doFlush(bool bestEffort) {
  // 所有分片共用本轮开始时刻作为候选时间和去重窗口依据。
  auto now = UtcClock::now();
  // 固定本轮同时运行的分片任务上限。
  auto concurrency = config_.flush_concurrency();

  // 累加实际换出的编号数，可能与先前的触发估计不同。
  size_t total = 0;
  // 在协程内持有换出的集合，后续数据库等待不占用缓冲锁。
  std::vector<BufferSet> drainedShards;
  // 按片依次交接，已换走的片可立即接收下一轮访问。
  for (size_t i = 0; i < kNumShards; i++) {
    // 准备空集合替换请求线程当前使用的缓冲。
    BufferSet shard;
    // 在单片锁内交换所有权，随后到达该片的编号留给下轮。
    buffer_.withLockAt([&](BufferSet &set) { shard.swap(set); }, i);
    // 空片无需创建后续任务。
    if (shard.empty()) continue;
    // 先读取集合大小再移交所有权。
    total += shard.size();
    // 移入待处理列表，避免复制整片编号。
    drainedShards.push_back(std::move(shard));
  }

  // 没有实际取到条目就无需建立事务或更新去重桶。
  if (drainedShards.empty()) co_return;

  // 先统计取走量，后面的跳过和失败不会扣回。
  atimeFlushedInodes.addSample(total);

  // Dry runs drain the buffer and still deduplicate updates, but skip FDB writes.
  // 演练仍会消耗本轮缓冲并影响随后上报的过滤。
  if (config_.dry_run()) {
    XLOGF(INFO, "atime flush (dry_run): {} inodes drained", total);
    // 遍历所有换出的非空分片，模拟处理整轮数据。
    for (auto &shard : drainedShards) {
      // 每个不同编号都尝试登记到去重桶。
      for (auto id : shard) {
        // 按本轮开始时刻登记，不读取数据库中的时间字段。
        markDeduped(id, now);
      }
    }
    // 演练到此结束，跳过实际事务路径。
    co_return;
  }

  // 将服务端写回时刻向下对齐，所有批次使用相同候选访问时间。
  auto flushAtime = now.castGranularity(config_.atime_granularity());
  XLOGF(INFO, "atime flush: {} inodes, atime={}", total, flushAtime);

  // 先收集分片协程，再由并发窗口限制执行数量。
  std::vector<CoTask<void>> tasks;
  // 每个非空分片独立拆批，片内事务依次执行。
  for (auto &shard : drainedShards) {
    // 集合所有权移入协程，停机标志随任务传到事务重试策略。
    tasks.push_back(flushSet(std::move(shard), flushAtime, now, bestEffort));
  }

  // 等所有分片任务返回，单批失败由批处理函数自行记录。
  co_await folly::coro::collectAllWindowed(std::move(tasks), concurrency);
}

// 将独占的分片集合拆成有限大小的事务批次。
CoTask<void> AtimeTracker::flushSet(BufferSet inodes, UtcTime flushAtime, UtcTime now, bool bestEffort) {
  // 在本片处理期间固定每批最大编号数。
  auto batchSize = config_.flush_batch_size();

  // 复用同一向量暂存通过二次去重的编号。
  std::vector<InodeId> batch;
  // 按批次上限预留空间，避免每轮填充时反复扩容。
  batch.reserve(batchSize);

  // 遍历本轮从该片取出的不同文件。
  for (auto inodeId : inodes) {
    // 上轮换走该片后到登记去重前，同一编号可能再次入队，因此组批前要复查。
    if (isDedupRecent(inodeId)) continue;
    // 仅将尚未处理的编号加入当前事务。
    batch.push_back(inodeId);

    // 达到上限立即执行，以限制单次事务的读写规模。
    if (batch.size() >= batchSize) {
      // 等待事务结束，期间被借用的向量保持不变。
      co_await flushBatch(batch, flushAtime, now, bestEffort);
      // 即使本批最终失败也清空暂存，继续处理剩余编号。
      batch.clear();
    }
  }

  // 最后一批不足上限时仍需写回，整除时不发空事务。
  if (!batch.empty()) {
    // 等待尾批处理完毕后才释放本片及其批次向量。
    co_await flushBatch(batch, flushAtime, now, bestEffort);
  }
}

// 在一个可重试事务中并发加载文件，按相对时间条件筛选后写回。
CoTask<void> AtimeTracker::flushBatch(const std::vector<InodeId> &batch,
                                      UtcTime flushAtime,
                                      UtcTime now,
                                      bool bestEffort) {
  // 固定各次尝试适用的最小时间间隔。
  auto minInterval = config_.relatime_threshold();
  // 单事务的读取并发度与外层分片并发度分别限制。
  auto loadConcurrency = config_.flush_load_concurrency();
  // 读取常规写回事务的退避和重试参数。
  auto &retryConfig = config_.retry_transaction();
  // 停机仍执行首次尝试，但不再等待失败重试。
  auto retryCount = bestEffort ? 0u : retryConfig.max_retry_count();
  // 最后一项设为 false，提交结果不明时不重放本批，即使还有重试额度。
  auto strategy = kv::FDBRetryStrategy({retryConfig.max_backoff(), retryCount, false});
  // 为本批创建独立读写事务，不跨批共享提交结果。
  auto txn = kvEngine_->createReadWriteTransaction();

  // 记录当前尝试已暂存写入的数量，提交成功后才上报。
  size_t updated = 0;
  // 将读取失败和记录不存在合并为同一跳过计数。
  size_t skippedNotFound = 0;
  // 单独统计时间间隔不足的条目。
  size_t skippedRecent = 0;

  // 由事务包装器在回调成功后提交，允许重试的错误会重新执行回调。
  auto result = co_await kv::WithTransaction(strategy).run(
      // 移交事务对象，确保各次尝试和异步提交期间对象存活。
      std::move(txn),
      // 每次进入回调都以本次读取结果重新决定哪些文件需要更新。
      [&](kv::IReadWriteTransaction &txn) -> CoTryTask<Void> {
        // 清除上次尝试的数据，避免冲突重试重复计数。
        updated = 0;
        // 只保留本次读取未取得文件的数量。
        skippedNotFound = 0;
        // 时间条件也要按重读的 inode 重新统计。
        skippedRecent = 0;

        // 每个加载结果都区分事务错误、记录缺失和有效 inode。
        std::vector<CoTryTask<std::optional<Inode>>> loadTasks;
        // 预留与输入等长的任务列表，保持编号与结果逐项对应。
        loadTasks.reserve(batch.size());
        // 为本批每个编号安排一次同事务读取。
        for (auto id : batch) {
          // 普通读把 inode 纳入冲突检查，提交冲突获准重试时整批重读。
          loadTasks.push_back(Inode::load(txn, id));
        }
        // 等所有加载结束并按任务顺序收集结果，再串行修改元数据。
        auto loadResults = co_await folly::coro::collectAllWindowed(std::move(loadTasks), loadConcurrency);

        // 按输入下标检查结果，单项缺失不会中断整批遍历。
        for (size_t i = 0; i < batch.size(); i++) {
          // 借用对应的结果对象，后续直接修改其中的 inode。
          auto &loadResult = loadResults[i];

          // 读取错误与查无记录都走跳过路径，此处不向事务包装器传播读错误。
          if (!loadResult || !loadResult->has_value()) {
            // 两类情况都计入未找到指标，不能据此推断记录一定已删除。
            ++skippedNotFound;
            // 本项不写入，继续检查其余加载结果。
            continue;
          }

          // 在读出的完整元数据上只改访问时间。
          auto &inode = loadResult->value();
          // 候选时刻与原访问、修改、状态变更三者最新值之差不足门槛时跳过。
          if (!inode.needsAtimeUpdate(flushAtime, minInterval)) {
            // 单独记录因近期已有活动而省下的写入。
            ++skippedRecent;
            // 保留原来的时间字段，继续处理下一项。
            continue;
          }

          // 使用对齐后的统一时刻，不按各个读取任务的返回时刻赋值。
          inode.atime = flushAtime;
          // store 失败会让包装器跳过提交，本次尝试中此前暂存的修改也不会单独生效。
          CO_RETURN_ON_ERROR(co_await inode.store(txn));
          // 仅累计成功交给事务的写入，此时尚未确认提交。
          ++updated;
        }

        // 允许包装器提交本次积累的写入，包括全批跳过的情况。
        co_return Void{};
      });

  // 事务最终未获成功确认时不登记去重，也不把本批放回缓冲。
  if (!result) {
    XLOGF(WARN, "atime flush batch failed after retries: {}", result.error());
    // 记录一次失败，不把未确认的更新数计入成功指标。
    atimeBatchFailed.addSample(1);
    // 结束本批，外层仍可继续处理下一批。
    co_return;
  }

  // 收到提交成功结果后才发布本次尝试的统计。
  atimeBatchCommitted.addSample(1);
  // 只计算实际执行写入的条目，区别于整轮取走量。
  atimeUpdated.addSample(updated);
  // 汇总本次尝试未能取得 inode 的项数。
  atimeSkippedNotFound.addSample(skippedNotFound);
  // 汇总通过读取但未满足时间条件的项数。
  atimeSkippedRecent.addSample(skippedRecent);

  // 即使整批都跳过，只要提交成功也逐项尝试登记，读失败的编号可能因此暂时无法再入队。
  for (auto id : batch) {
    // 仍使用本轮起始时间定位去重桶，桶满时允许后续再次上报。
    markDeduped(id, now);
  }
}

}  // namespace hf3fs::meta::server
