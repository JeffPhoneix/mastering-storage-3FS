#pragma once

#include <algorithm>
#include <cstdint>
#include <limits.h>
#include <limits>
#include <map>
#include <string_view>

#include "analytics/StructuredTraceLog.h"
#include "client/storage/StorageClient.h"
#include "common/kv/TransactionRetry.h"
#include "common/utils/CPUExecutorGroup.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/CoroutinesPool.h"
#include "common/utils/Duration.h"
#include "common/utils/PriorityCoroutinePool.h"
#include "common/utils/Size.h"
#include "core/user/UserCache.h"
#include "fbs/meta/ValueCache.h"
#include "meta/base/Concurrency.h"
#include "meta/base/RootAccess.h"
#include "meta/components/AtimeTracker.h"
#include "meta/components/BalancedChainAllocator.h"
#include "meta/components/Distributor.h"
#include "meta/components/Forward.h"
#include "meta/components/ReadSessionConfig.h"
#include "meta/components/SessionManager.h"
#include "meta/event/Event.h"
#include "meta/store/Utils.h"
#include "meta_cache_directory/client/CacheClient.h"

namespace hf3fs::meta::server {

using kv::TransactionRetry;

// 每档把磁盘已用比例的起点映射到回收前的基础等待时间。
struct GcDelayStep : ConfigBase<GcDelayStep> {
  // Inclusive lower bound of disk usage, in [0, 1].
  // 阈值取零到一之间的比例，最大已用比例恰好达到阈值时进入本档。
  CONFIG_ITEM(used_ratio, 0.0, [](double v) { return v >= 0.0 && v <= 1.0; });
  // 本档等待时长允许为零，读会话等额外保护仍由回收流程另行施加。
  CONFIG_ITEM(delay, 5_min, [](Duration v) { return v >= 0_s; });

 public:
  // 检查整张分档表能否按使用率从低到高查找，空表用于选择旧策略。
  static bool checkSteps(const std::vector<GcDelayStep> &steps) {
    // 非空表必须从零开始，保证低于第二档的使用率也有对应延迟。
    if (!steps.empty() && steps.front().used_ratio() != 0.0) return false;
    // 按配置原序检查，回收管理器查表时遇到高于当前使用率的阈值就停止。
    for (size_t i = 0; i < steps.size(); ++i) {
      const auto &step = steps[i];
      // 要求比例同时满足上下界，NaN 也会被拒绝。
      if (!(step.used_ratio() >= 0.0 && step.used_ratio() <= 1.0) || step.delay() < 0_s) return false;
      // 阈值必须严格递增，延迟允许持平，禁止空间越紧张反而等待越久。
      if (i && (step.used_ratio() <= steps[i - 1].used_ratio() || step.delay() > steps[i - 1].delay())) return false;
    }
    // 空表或全部满足单调约束的分档表都可交给回收管理器。
    return true;
  }
};

// 统一配置从待回收记录转入执行队列、检查会话到分批删除存储块的各阶段。
struct GcConfig : ConfigBase<GcConfig> {
  // Entry/retry transfers stay bounded independently of directory walks and file tasks.
  // 转移批次最多配置四千零九十六条记录，实际扫描还受分片扫描量约束。
  static constexpr size_t kMaxTransferBatchSize = 4096;
  // 每批转移的载荷预算为 1 MiB，首条可单独超出预算，以免阻塞队首。
  static constexpr size_t kMaxTransferBatchBytes = 1024 * 1024;
  // 限制小文件任务的文件数，执行时也用此上限识别异常批次。
  static constexpr size_t kMaxFileBatchSize = 1024;
  // 目录遍历将每笔事务的回收条目预算限制在此上限内。
  static constexpr size_t kMaxDirectoryEntryBatch = 1024;

  // 为文件和普通目录分别构造默认分档，空间压力升高时逐步缩短等待。
  static std::vector<GcDelayStep> defaultDelaySteps() {
    std::vector<GcDelayStep> steps;
    // 按阈值升序写入六档，默认从十二小时逐步降到使用率达到九成五时的一分钟。
    for (auto [usedRatio, delay] :
         {std::pair{0.0, 12_h}, {0.50, 6_h}, {0.75, 1_h}, {0.85, 30_min}, {0.90, 5_min}, {0.95, 1_min}}) {
      // 每对数值构成一档，阈值本身也适用这一档的延迟。
      auto &step = steps.emplace_back();
      step.set_used_ratio(usedRatio);
      step.set_delay(delay);
    }
    return steps;
  }

  // 关闭时暂停队列扫描和新文件清理，已在队列中的任务可留待恢复后执行。
  CONFIG_HOT_UPDATED_ITEM(enable, true);
  // Base scan cadence. Empty/error scans back off up to max(scan_interval, 5s).
  // 扫描周期至少按一毫秒执行，空扫或出错后逐步延长等待。
  CONFIG_HOT_UPDATED_ITEM(scan_interval, 200_ms);
  // Tasks in flight per queue shard, not files; also the upper bound of one scan.
  // Refill near half capacity (earlier if worker concurrency is higher), rather than on every completion.
  // Keep it above gc_directory_concurrent: directory tasks rotate at their quota only for tasks
  // already dispatched to the worker pool.
  // 每个队列分片按在途任务数补充工作，一个小文件任务可以包含多个文件。
  CONFIG_HOT_UPDATED_ITEM(scan_batch, 128, ConfigCheckers::checkPositive);
  // Entry/retry and legacy transfers are independently bounded by count and a 1 MiB payload budget.
  // 入口、重试和旧队列转移时取此值与扫描批量的较小者，再检查载荷预算。
  CONFIG_HOT_UPDATED_ITEM(transfer_batch_size, 128ul, [](size_t n) { return n > 0 && n <= kMaxTransferBatchSize; });
  // 文件删块按每条链限制单轮块数，本轮成功且有链报告剩余时对当前布局再发一轮。
  CONFIG_HOT_UPDATED_ITEM(remove_chunks_batch_size, 32);
  // 文件分档为空时用作基础等待，分档启用但活跃节点采样不全时用作等待上限。
  CONFIG_HOT_UPDATED_ITEM(gc_file_delay, 5_min);
  // Read-report protection keeps this minimum for ordinary deletions, even under space pressure.
  // 开启读会话保护后，普通文件首次转移至少等这么久，给客户端留出上报时间。
  CONFIG_ITEM(normal_gc_min_delay, 10_min, [](Duration v) { return v >= 0_s; });
  // Maximum age of any GC space sample, including successful current replies. Failures never renew it.
  // Without a valid sample, active nodes trigger fallback and inactive nodes are ignored.
  // 0 disables history reuse; current replies then expire after statfs_cache_time.
  // 从成功采样时起计算有效期，零值禁用历史复用并让当前样本按文件系统统计缓存时长过期。
  CONFIG_HOT_UPDATED_ITEM(space_sample_ttl, 15_min, [](Duration v) { return v >= 0_s; });
  // Empty keeps gc_file_delay and the legacy low-free-space threshold. Missing fields
  // use the default steps, including when upgrading an older configuration. The blob lane
  // adds its extra delay to this base even with empty steps.
  // 取最大已用比例命中的最后一档，无有效比例时从首档起算，样本不全再用固定延迟封顶。
  CONFIG_HOT_UPDATED_ITEM(gc_file_delay_steps, defaultDelaySteps(), GcDelayStep::checkSteps);
  // 限制文件执行池同时处理的任务数，小文件批次内部还可并行删块。
  CONFIG_HOT_UPDATED_ITEM(gc_file_concurrent, 32ul, ConfigCheckers::checkPositive);
  // 普通目录分档为空时以此为基础延迟，有分档但样本不全时以此为基础延迟的上限。
  CONFIG_HOT_UPDATED_ITEM(gc_directory_delay, 5_min);
  // Independent policy for ordinary directories, with the same default steps as files; empty uses gc_directory_delay.
  // 目录任务可能转给内存模式节点，即使本机关闭写会话检查，入口也至少等快照有效期加宽限期。
  CONFIG_HOT_UPDATED_ITEM(gc_directory_delay_steps, defaultDelaySteps(), GcDelayStep::checkSteps);
  // 目录工作协程和遍历许可共用此并发额度，拆出的子任务也要占用许可。
  CONFIG_HOT_UPDATED_ITEM(gc_directory_concurrent, 4ul, [](size_t n) {
    // 禁止零并发，并保证转换为目录许可计数的三十二位整数时不截断。
    return n > 0 && n <= std::numeric_limits<uint32_t>::max();
  });
  // Entries reclaimed across directories in one DFS transaction (clamped to 1..1024).
  // Descents do not consume this budget; navigation steps and elapsed time are bounded separately.
  // 深度优先遍历按事务累计回收条目数，实际预算限制在 1 到 1024 条之间。
  CONFIG_HOT_UPDATED_ITEM(gc_directory_entry_batch, 256ul);
  // Entries a unit reclaims below a directory before idle permits may split that directory. A
  // smaller subtree stays with one unit: a split adds transactions for the shared directory. The
  // count is in memory, so a replan or requeue starts it again. 0 disables splitting: every tree
  // runs as a single DFS, and only different tasks run in parallel.
  // 单个遍历单元在子树内回收足够条目后才可借空闲许可拆分，零值关闭拆分。
  CONFIG_HOT_UPDATED_ITEM(gc_directory_split_threshold, 16384ul);
  // Files per chunk-removal job of a small-file batch; one worker slot drives this many concurrent
  // removals while a task from any larger class drives one.
  // 小文件批次内同时执行的删除数至少为一，其他大小类别始终逐文件执行。
  CONFIG_HOT_UPDATED_ITEM(gc_batch_job_size, 4ul);
  // Child inodes of a directory page read concurrently ahead of their mutations (at least 1).
  // 同一目录页修改前并行预读子节点，零值按一个并发读取处理。
  CONFIG_HOT_UPDATED_ITEM(gc_batch_read_concurrent, 4ul);
  // Concurrent ancestor inode/dentry reads when validating a directory task's path (at least 1).
  // 校验回收路径时并行读取祖先节点和目录项，窗口最小为一。
  CONFIG_HOT_UPDATED_ITEM(gc_directory_path_read_concurrent, 16ul);
  // Small files per execution task. Each larger file gets its own worker task.
  // 同一执行任务可合并的小文件数，较大文件各自创建任务。
  CONFIG_HOT_UPDATED_ITEM(gc_file_batch_size, 64ul, [](size_t n) { return n > 0 && n <= kMaxFileBatchSize; });
  // Work items (removals or path recoveries) across all roots in a directory task before it
  // re-queues its remaining roots, if another directory task waits for a worker, a hot shrink left
  // more permits held than allowed, or the memory-mode session snapshot has expired; otherwise the
  // quota renews, and the next batch stops the task if its queue record is gone. Walks resume from
  // the surviving directory tree.
  // 跨多个根累计回收与路径恢复工作量，达到配额后再决定续跑还是让出工作槽。
  CONFIG_HOT_UPDATED_ITEM(gc_directory_quota, 100000ul, ConfigCheckers::checkPositive);
  // Period of the event log records a directory task writes about the root it is reclaiming. A root
  // running longer logs its progress once per period; a requeue or failure always logs, however short
  // the run, and so does the end of a root that logged or ran before. Counts are totals over every
  // execution of the root, persisted at each requeue. 0 disables the records.
  // 控制长时间目录回收的进度事件间隔，零值关闭这类记录。
  CONFIG_HOT_UPDATED_ITEM(gc_directory_progress_interval, 60_s);
  // 失败任务按当前时间加此间隔重新入队，文件批次只重排失败项，交接前停机则留原批次供重启后重做。
  CONFIG_HOT_UPDATED_ITEM(retry_delay, 10_min);
  // Legacy mode: disable base delay if the least-free data disk has less than 5% free.
  // 空分档模式按百分数比较最小剩余比例，严格低于阈值才取消基础等待。
  CONFIG_HOT_UPDATED_ITEM(gc_delay_free_space_threshold, 5);
  // 控制回收前的写会话检查，客户端读会话保护另有独立开关。
  CONFIG_HOT_UPDATED_ITEM(check_session, true);
  // Memory mode relies on complete periodic session scans and the grace period below;
  // it never falls back to per-file FDB reads. Select the mode before starting Meta.
  // 启动时选择逐文件查询或完整扫描快照，内存模式缺少可用快照时不转为逐文件查询。
  CONFIG_ITEM(session_check_mode, std::string("memory"), [](const auto &v) { return v == "fdb" || v == "memory"; });
  // Cluster-wide entry/scan safety bounds. Increasing them requires draining admitted directory tasks.
  // 用内存快照检查写会话时，普通文件须在扫描开始前已删除至少这段时间，重试键则只比较到期时间与扫描起点。
  CONFIG_ITEM(session_check_grace, 30_s, [](Duration v) { return v >= 0_s; });
  // 从扫描开始用单调时钟计龄，恰好到上限仍可用，但扫描起点按墙钟看不能在未来。
  CONFIG_ITEM(session_snapshot_max_age, 2_min, [](Duration v) { return v > 0_s; });
  // FDB mode only: for files whose dynamic stripe is enabled but has not yet grown to the layout's max stripe size,
  // skip the (range-scan) client session existence check once the file has been idle long enough
  // (mtime older than the threshold). A threshold of 0 disables skipping for that size class (always
  // check). Files at or above large_file_size always check the session. Only takes effect when check_session is true.
  // FDB 模式下，动态条带未扩满的小文件仅在距上次修改严格超过非零时长时才可跳过写会话查询。
  CONFIG_HOT_UPDATED_ITEM(skip_session_check_small_file_mtime, 0_s);
  // 中等文件使用独立的空闲时长，达到大文件分界后不再享受跳过检查的条件。
  CONFIG_HOT_UPDATED_ITEM(skip_session_check_medium_file_mtime, 0_s);
  // 启用时从可写节点列表随机选取队列归属，列表为空或禁用时回到本节点。
  CONFIG_HOT_UPDATED_ITEM(distributed_gc, true);  // enqueue into any active node's writable shard

  // File execution thresholds, in ascending order. Each boundary belongs to the larger class.
  // The first two defaults correspond to the historical 32 and 128 chunks at 512KB/chunk.
  // 长度严格小于该字节数的文件进入可合批的小文件队列。
  CONFIG_HOT_UPDATED_ITEM(small_file_size, 16_MB);
  // 达到该长度就进入大文件或更大类别，并保留数据库模式的会话检查。
  CONFIG_HOT_UPDATED_ITEM(large_file_size, 64_MB);
  // 达到这一字节边界的文件进入特大文件类别。
  CONFIG_HOT_UPDATED_ITEM(xlarge_file_size, 1_GB);

  // Extra delay added to the base file delay, with at least this long after rmdir and between
  // scavenges. This is a correctness parameter (covers clients still writing with a cached
  // layout), so unlike the other GC delays it is NOT
  // disabled when free space is low. Must stay >= ~5x the fuse-side
  // blob_dir.revalidate_interval.
  // 对象目录在文件基础延迟上加保护期，不套用普通文件的读会话下限，空间紧张也保留这段保护期。
  CONFIG_HOT_UPDATED_ITEM(blob_dir_gc_delay, 30_min);

  // Concurrency is controlled by gc_file_concurrent / gc_directory_concurrent. The batch lane and
  // transaction priority of the legacy queues no longer exist.
  // recursive_perm_check: GC always requires recursive removal permission on directories, and
  // moves a directory the deleting user may not remove recursively to the orphan directory; one
  // that is empty and not immutable is removed.
  // 旧队列和权限配置名只用于兼容读取，当前并发由文件与目录各自的额度控制。
  CONFIG_DEPRECATED(workers,
                    gc_batch_threshold,
                    gc_batch_min_delay,
                    gc_batch_concurrent,
                    gc_batch_page_size,
                    gc_batch_use_capacity,
                    gc_directory_entry_concurrent,
                    txn_low_priority,
                    recursive_perm_check);
  // 回收管理器启动时用这组参数创建专用执行器，承载扫描与清理协程。
  CONFIG_OBJ(executor, CPUExecutorGroup::Config, [](auto &c) {
    // 默认提供十六个执行线程，协程并发数由各工作池另行配置。
    c.set_threadCount(16);
    // 让执行线程从共享队列取任务，线程数不等于在途文件数。
    c.set_strategy(CPUExecutorGroup::ExecutorStrategy::SHARED_QUEUE);
  });
  // 文件回收通过文件助手把这组重试参数传给存储客户端。
  CONFIG_OBJ(retry_remove_chunks, storage::client::RetryOptions, [](auto &c) {
    // 首轮额度为十秒，请求本身的耗时也计入这一轮。
    c.set_init_wait_time(10_s);
    // 后续轮次的基础额度也封顶在十秒，重试前只等扣除请求耗时后的余量。
    c.set_max_wait_time(10_s);
    // 三十秒是一次存储批量删除的初始总预算，同一文件分轮或切换布局时另计。
    c.set_max_retry_time(30_s);
  });
};

// Meta cache directory protocol. The write side is always on with FDB and MemKV: every
// write transaction tracks its INOD/DENT write set and declares fence conflicts.
// With all shards in BYPASS there are no directory registration RPCs. The read
// side is switched at runtime: with enable_read, stat and batchStat serve
// inodes and directory entries from the local cache and list serves raw
// name/value ranges from a separate cache, after validating them against the
// published per-bucket versions. Its automatic fills and the cached DataSync
// answer have their own hot switches below. The control records and
// transaction fences support both KV backends.
// 配置元数据本地缓存和目录服务客户端，读开关不影响写事务登记冲突。
struct MetaCacheConfig : ConfigBase<MetaCacheConfig> {
  // A false -> true transition first obtains a fresh, safe FDB read version
  // asynchronously; cached reads remain bypassed until it succeeds. Entries
  // below that version cannot be reused or admitted, including list/EOF and
  // negative entries. Invalidation does not synchronously free the caches.
  // Every Meta must observe false before true; toggling never resets an audit fault.
  // 重新启用后先绕过缓存，后台取得安全读版本并确认等待期间开关未再切换，才发布新的版本下界。
  CONFIG_HOT_UPDATED_ITEM(enable_read, false);
  // The following only take effect while enable_read is on, and each can be
  // switched off on its own. Values that cached reads load are always admitted.
  // Switching a fill off also drops values admitted but not yet stored.
  // Admit the inodes and directory entries ordinary transactions read.
  // 允许普通事务读取的节点和目录项进入缓存，关掉后仍可由缓存读取路径自行填充。
  CONFIG_HOT_UPDATED_ITEM(fill_on_read, true);
  // Admit the inodes and directory entries a transaction committed, without
  // reading them back. Needs directories that advertise commit-value caching.
  // 允许直接缓存已提交的写入值，依赖目录服务声明支持提交值缓存。
  CONFIG_HOT_UPDATED_ITEM(fill_on_commit, true);
  // Answer a batch of DataSyncs from the cached inode, without a transaction,
  // when that inode proves the batch would change nothing persistent.
  // 纯 DataSync 批次可凭缓存证明无需写入，异步校验后若服务转只读或已超时，仍交事务驱动裁决。
  CONFIG_HOT_UPDATED_ITEM(cached_data_sync, true);
  // Independently sample validated cache hits for a synchronous KV read on the
  // request's own transaction and directory revalidation. A confirmed mismatch
  // disables local cached reads until restart; hot updates never reset that
  // fault. Zero stops audits.
  // 按零到一的概率抽查已验证命中，确认数据不一致会使本机缓存读取停用至重启。
  CONFIG_HOT_UPDATED_ITEM(audit_sample_rate, 0.05, [](double v) { return v >= 0.0 && v <= 1.0; });
  // Audits never queue for admission; excess samples are counted as skipped.
  // 限制同时回源核验的样本数，超额样本跳过以免请求排队等待审计。
  CONFIG_HOT_UPDATED_ITEM(audit_max_concurrency, 64ul, ConfigCheckers::checkPositive);
  // UNSAFE benchmark mode: trust local hits without Directory validation or
  // read permits. Concurrent remote writes may leave stale values visible.
  // Startup-only so returning to validated mode starts with empty caches.
  CONFIG_ITEM(unsafe_skip_validation_for_benchmark, false);
  // Local value cache budget; nothing is allocated up front.
  // 节点与目录项共享这份按字节计的容量预算，启动时无需预分配全部空间。
  CONFIG_ITEM(capacity_bytes, 64_GB);
  // Value cache eviction (see ValueCache::EvictionConfig): LRU by default,
  // S3FIFO opt-in.
  // 选择本地值缓存的淘汰方式，配置回调可切换是否使用分段先进先出策略。
  CONFIG_OBJ(eviction, ValueCache::EvictionConfig);
  // 将值缓存分成正数个分片，独立于目录列表缓存的分片设置。
  CONFIG_ITEM(shards, 4096ul, ConfigCheckers::checkPositive);
  // The listing range cache has its own budget so that a few large directories
  // cannot evict the inodes and entries every lookup needs.
  // 目录范围页单独计费，避免大目录扫描挤占节点和单项查询的容量。
  CONFIG_ITEM(list_capacity_bytes, 8_GB);
  // 指定目录范围缓存的分片数，不能为零。
  CONFIG_ITEM(list_shards, 1024ul, ConfigCheckers::checkPositive);
  // Maximum entries per listing cache block and alignment for list limit
  // hints (capped at 4096 before alignment). EOF and hidden-entry filtering
  // may return a shorter page.
  // Any cursor remains valid, and servers need not use the same value.
  // Values above 4096 also enlarge the RPC page: one snapshot accumulates that
  // many entries before returning, increasing per-request memory and latency.
  // 每块最多缓存的目录项数也用于对齐列表请求上限，过滤隐藏项或到达末尾时可少于该数。
  CONFIG_ITEM(list_page_size, 32ul, ConfigCheckers::checkPositive);
  // Directory protocol client: RPC/RDMA transport, failure controller and
  // write registration maintenance.
  // 目录客户端负责校验缓存版本和登记写集合，关闭本地读命中仍保留写入协议。
  CONFIG_OBJ(client, meta_cache_directory::client::CacheClient::Config);
};

// 元数据服务从这里取得请求准入、事务执行、文件布局和后台回收共用的配置。
struct Config : ConfigBase<Config> {
  // 删除入口订阅这组策略，按传输层对端地址检查受限的超级用户请求。
  CONFIG_OBJ(root_access, RootAccessConfig);
  // 服务只读状态与用户令牌的只读限制合并，任一生效都会约束写操作。
  CONFIG_HOT_UPDATED_ITEM(readonly, false);
  // 启用后由用户存储验证请求身份，组成员判断还需排除代用身份的路径。
  CONFIG_HOT_UPDATED_ITEM(authenticate, false);
  // 允许根令牌代其他用户发请求，此时不能假设附加组已经从用户存储载入。
  CONFIG_HOT_UPDATED_ITEM(authenticate_allow_any_uid, false);
  // Historical compatibility keys are accepted but ignored.
  // 接受旧配置键以便升级，当前请求路径不再从这两个键取值。
  CONFIG_DEPRECATED(grv_cache, allow_directly_move_to_trash);

  // 向回收管理器提供队列、延迟、会话检查及存储删除参数。
  CONFIG_OBJ(gc, GcConfig);
  // 会话管理器用此子配置安排扫描与清理，清理时是否同步也由本节决定。
  CONFIG_OBJ(session_manager, SessionManager::Config);
  // 管理客户端读会话上报与有效期，启用时还须满足普通文件回收等待下限。
  CONFIG_OBJ(read_sessions, ReadSessionConfig);
  // 分配器据此判断每个 inode 归哪台 Meta 负责，批量操作在事务中复查归属。
  CONFIG_OBJ(distributor, Distributor::Config);
  // 跨 Meta 转发独立限制排队时间、在途请求数和发出后的请求超时。
  CONFIG_OBJ(forward, Forward::Config);
  // 删除等元数据操作把结构化事件交给此配置创建的跟踪日志。
  CONFIG_OBJ(event_trace_log, analytics::StructuredTraceLog<MetaEventTrace>::Config);
  // 周期任务据此输出访问频繁的节点和目录项统计。
  CONFIG_OBJ(top_inodes, TopK::Config);

  // 链接目标的中间路径再遇链接才增加嵌套深度，连续跟随末项链接复用当前层。
  CONFIG_HOT_UPDATED_ITEM(max_symlink_depth, 4L, ConfigCheckers::checkPositive);
  // 同一解析器跨层累计每一跳，即使循环引用不增加深度，超过次数也会返回 kTooManySymlinks。
  CONFIG_HOT_UPDATED_ITEM(max_symlink_count, 10L, ConfigCheckers::checkPositive);
  // 该目录深度配置只校验正值，当前路径解析器接收的是另两项符号链接限制。
  CONFIG_HOT_UPDATED_ITEM(max_directory_depth, 64L, ConfigCheckers::checkPositive);
  // 查询父目录权限时按此时长判断缓存是否可用，零值跳过缓存命中。
  CONFIG_HOT_UPDATED_ITEM(acl_cache_time, 15_s);
  // 列表请求未给出正数上限时使用该值，随后再按目录页大小对齐。
  CONFIG_HOT_UPDATED_ITEM(list_default_limit, 128);
  // 保留顶层清理同步选项，会话清理实际读取会话管理器子配置中的同名项。
  CONFIG_HOT_UPDATED_ITEM(sync_on_prune_session, false);
  // 顶层删除批量要求正数，后台文件回收另取回收子配置中的块数限制。
  CONFIG_HOT_UPDATED_ITEM(max_remove_chunks_per_request, 32u, ConfigCheckers::checkPositive);
  // 允许时按节点号查询可跳过链接计数检查，前提是节点记录仍然存在。
  CONFIG_HOT_UPDATED_ITEM(allow_stat_deleted_inodes, true);
  // Only the cached single-name stat fast path may trust caller-side parent access checks.
  // Ordinary stat, batchStatByPath and path/symlink resolution always check directory access.
  // Non-directory parent errors always remain enforced.
  // 只影响缓存单名查询是否复查父目录访问权限，父节点类型错误仍会拒绝。
  CONFIG_HOT_UPDATED_ITEM(stat_check_parent, false);
  // 开启后批量长度计算丢弃客户端长度提示，不能再以该提示作为长度依据。
  CONFIG_HOT_UPDATED_ITEM(ingore_length_hint, false);
  // Grant the writer credential at open/create(O_TRUNC) and trust the truncate of its
  // holder. Enable only after all meta servers revoke it on any other writable open.
  // 带写会话的 O_TRUNC 打开仅在登记前没有写会话时才可获授凭证，复用已有会话也会撤销旧凭证。
  // 批量创建含多个请求时不授予凭证，截断同步使用已签发的凭证还须匹配唯一写会话的客户端。
  CONFIG_HOT_UPDATED_ITEM(otrunc_completion_hint, false);
  // Accept writable open/create without a write session. Such a writer is invisible to
  // GC's write-session check, to session pruning, to the writer credential (which it only
  // revokes) and to layout migration, so do not migrate files that may be written this way.
  // 普通写打开和批量创建检查此项，禁用时拒绝无会话写并返回 kNotSupported。
  // 多级路径创建在试开时若命中普通文件目录项上的同一非零请求 UUID，会先重放创建结果，跳过此项检查。
  // 无会话写打开会撤销当前可见的独占凭证，openV2 返回本地写租约，回收和迁移却查不到对应写会话。
  CONFIG_HOT_UPDATED_ITEM(allow_sessionless_write_open, true);
  // Treat a truncate echoing the zero UUID as its caller's claim to be the only writer,
  // trusted as a valid credential is: the truncate version must match and the batch's
  // other length requests must stay within the target. The claim is not verified.
  // 允许把全零令牌当作独占写入声明，仍要求文件可变且调用者有写权限。
  CONFIG_HOT_UPDATED_ITEM(trust_zero_write_token, true);
  // Let DataSyncs asking for it leave exact EOF in the last storage chunk. Enable only
  // after all meta servers understand File::Flags::kLazyEof and storage returns
  // chunkTotalLen on the tail probe. Clients without lazy-EOF support read
  // the anchor as the length until the file is published. Turning it off publishes
  // each lazy file at its next length request. Only servers with it on fence write-session
  // removals against membership changes, so a membership change while servers disagree on
  // it (e.g. during a hot update) may leave a lazy anchor without writers until the file's
  // next length request.
  // 延迟发布期间，同一尾块内的增长可按提示值应答而保留原锚点，跨块增长才推进锚点。
  CONFIG_HOT_UPDATED_ITEM(lazy_eof, false);
  // Rounds explicit times and times sampled by meta; client clock samples are stored at 1us.
  // 显式设置的时间和服务端采样按此粒度取整，客户端自动采样按微秒保存。
  CONFIG_HOT_UPDATED_ITEM(time_granularity, 1_us);
  // Automatic client clock samples farther ahead than this use the meta clock. Older samples are
  // allowed (e.g. delayed syncs/retries). 0 allows no future samples; explicit utimens is exempt.
  // 客户端自动时间超前超过容差时改用服务端时间，零值不接受任何超前量。
  CONFIG_HOT_UPDATED_ITEM(client_time_max_ahead, 5_min, [](Duration v) { return v >= 0_s; });
  // Parent directory mtime/ctime on entry changes, at most once per this interval: each update writes
  // the parent inode and conflicts with concurrent entry changes in it. 0 turns the updates off; below
  // 100ms a busy directory would serialize on its own inode.
  // 目录项变化时限制父目录时间戳写入频率，零值关闭更新，非零至少间隔一百毫秒。
  CONFIG_HOT_UPDATED_ITEM(dir_time_granularity, 0_s, [](Duration v) { return v == 0_s || v >= 100_ms; });
  // Filesystem fallback [Q, G], applied only when allocating a NEW regular file whose
  // template has (0,0). Q is chunks per chain (1..254), G is width growth (2..254).
  // [0,0] keeps legacy allocation; [8,4] is the recommended progressive policy.
  // [255,255] forces legacy mapping; an explicit directory disable overrides the default.
  // Exactly one 255 is invalid. Materialized files always store resolved (0,0) or Q/G.
  // One atomic item prevents a hot update from exposing a mixed pair to allocators.
  // 把每链块数和宽度增长倍数作为一对热更新，避免新文件读到两次更新拼成的策略。
  CONFIG_HOT_UPDATED_ITEM(progressive_stripe_default, (std::vector<uint32_t>{0, 0}), [](const auto &v) {
    // 先确认只有两个元素，再接受继承、显式禁用或合法的配额与增长倍数组合。
    return v.size() == 2 && Layout::validStripePolicy(v[0], v[1]);
  });
  // 新建时还需客户端请求动态条带，查长和回收主布局时也会读取此开关。
  CONFIG_HOT_UPDATED_ITEM(dynamic_stripe, false);
  // 无法按字节预算换算时使用的初始条带宽度，最终仍受布局宽度限制。
  CONFIG_HOT_UPDATED_ITEM(dynamic_stripe_initial, 16u, ConfigCheckers::checkPositive);
  // When non-zero, the initial dynamic stripe is derived from this expected initial file size and
  // the file layout's chunk size (ceil(size / chunkSize)), and dynamic_stripe_initial is ignored.
  // Set to 0 to fall back to the legacy dynamic_stripe_initial behavior.
  // 按预期文件字节数选择初始宽度，零值且无后缀覆盖时回退到固定宽度。
  CONFIG_HOT_UPDATED_ITEM(dynamic_stripe_initial_file_size, 4_MB);

  // 后缀表按忽略英文大小写的顺序排列，查找时直接使用文件名中截取的末级扩展名。
  struct SuffixLess {
    // 允许用文件名中的字符串视图查找字符串键，避免额外构造后缀副本。
    using is_transparent = void;
    // 用同一比较规则处理配置键之间的排序和文件后缀的查找。
    bool operator()(std::string_view left, std::string_view right) const {
      // 仅折叠英文大写字母，其他字节保持原值，不依赖进程区域设置。
      auto lower = [](unsigned char c) { return c >= 'A' && c <= 'Z' ? c + ('a' - 'A') : c; };
      // 对两侧字节先做相同转换再比较，大小写不同的同一扩展名视为等价键。
      return std::ranges::lexicographical_compare(left, right, std::less<>{}, lower, lower);
    }
  };
  // Lowercase final extensions (including the dot) mapped to positive initial byte budgets.
  // 将带点的末级扩展名映射到初始字节预算，命中时覆盖通用文件大小。
  CONFIG_HOT_UPDATED_ITEM(dynamic_stripe_initial_file_size_by_suffix,
                          // 映射默认为空，比较器允许小写规则匹配含大写字母的文件名。
                          (std::map<std::string, Size, SuffixLess>{}),
                          // 配置更新时整体检查映射，不能只采用其中合法的规则。
                          [](const auto &rules) {
                            // 逐项核对扩展名和对应的预期大小，任一条不合格即停止。
                            for (const auto &[suffix, size] : rules) {
                              // 预算必须非零，键须以点开头且点后至少还有一个字符。
                              if (size == 0 || suffix.size() < 2 || suffix.front() != '.' ||
                                  // 去掉首点后不允许再含点、路径分隔符或英文大写字母。
                                  suffix.find_first_of("./ABCDEFGHIJKLMNOPQRSTUVWXYZ", 1) != std::string::npos)
                                // 拒绝整组不规范的覆盖项，避免无效规则进入创建路径。
                                return false;
                            }
                            // 空映射也通过校验，表示所有普通文件共用默认预算。
                            return true;
                          });
  // 普通动态条带扩宽时至少按两倍增长，渐进布局则按自身规则对齐。
  CONFIG_HOT_UPDATED_ITEM(dynamic_stripe_growth, 2u);

 public:
  // First use for a progressive file is an irreversible format upgrade: finish
  // correctness/compatibility testing and upgrade all inode-aware components first.
  // [0,0] is only a fallback; explicit Q/G can still enable progressive files.
  // Resetting defaults does not permit downgrading to versions without Q/G support.
  // 创建普通文件时将模板策略解析为实际布局，之后再由创建流程检查客户端支持情况。
  void resolveProgressiveStripe(Layout &layout) const {
    // 只有配额和增长倍数同时为零才继承默认值，显式禁用标记必须先保留。
    if (!layout.stripeQuotaChunks && !layout.stripeGrowthFactor) {
      // 一次读取成对的默认策略，后面两个字段来自同一份配置值。
      const auto policy = progressive_stripe_default();
      // 把第一项作为每条链可容纳的阶段块数。
      layout.stripeQuotaChunks = policy[0];
      // 把第二项作为进入下一阶段时的宽度增长倍数。
      layout.stripeGrowthFactor = policy[1];
    }
    // Resolve after the fallback check: explicit disable must not become "inherit".
    // 继承判断结束后才把成对的禁用标记归零，防止禁用被误解释成继承。
    layout.resolveProgressiveStripeDisable();
  }
  // UserInfo::groups come from the user store only for authenticated requests; otherwise they are what the client
  // sent, which FUSE leaves empty. A root token acting as any UID does not load them either.
  // 只有开启认证且禁用任意 UID 代用时，创建和改权限才可据组列表认定用户不属于目标组并清除置组 ID 位。
  bool userGroupsTrusted() const { return authenticate() && !authenticate_allow_any_uid(); }
  // 创建时按布局和文件名计算动态条带初值，返回宽度供新节点记录。
  uint32_t dynamicStripeInitial(const Layout &layout, std::string_view name) const {
    // 渐进布局固定从一条链开始，跳过后缀预算与传统初值计算。
    if (layout.progressiveStripe()) return 1;
    // 先使用通用预期字节数，未匹配到后缀时保持该值。
    uint64_t expectedSize = dynamic_stripe_initial_file_size();
    // 取得这次查找使用的整张后缀表，避免跨更新混用不同规则。
    const auto &rules = dynamic_stripe_initial_file_size_by_suffix();
    // 未配置覆盖项时省去文件名扫描。
    if (!rules.empty()) {
      // 从右侧查找最后一个点，多段扩展名只取最后一段。
      const auto dot = name.rfind('.');
      // 排除无点、只有首点的隐藏名及末尾空扩展名，隐藏文件仍可有后续扩展名。
      if (dot != std::string_view::npos && dot > 0 && dot + 1 < name.size()) {
        // 带点查找且忽略英文大小写，只有命中才覆盖通用预算。
        if (auto rule = rules.find(name.substr(dot)); rule != rules.end()) expectedSize = rule->second;
      }
    }
    // 按当前文件布局的块大小换算，同一后缀在不同布局下可能需要不同宽度。
    uint64_t chunkSize = layout.chunkSize;
    // 预算和块大小都非零才做除法，否则改用固定条带初值。
    if (expectedSize != 0 && chunkSize != 0) {
      // 对正字节数向上取整，先减一再除避免加上块大小时溢出。
      auto stripe = 1 + (expectedSize - 1) / chunkSize;
      // 预期文件再大也不能让初始宽度超过布局可用的条带数。
      return std::min<uint64_t>(stripe, layout.stripeSize);
    }
    // 固定初值同样要截到布局上限，避免超出已分配的链范围。
    return std::min(dynamic_stripe_initial(), layout.stripeSize);
  }
  // 限制批量节点查询和列表补取节点的并发读取数，批量查询至少使用一路。
  CONFIG_HOT_UPDATED_ITEM(batch_stat_concurrent, 8u);
  // 按路径批量查询单独限制并发度，默认逐条解析以控制同时展开的路径数。
  CONFIG_HOT_UPDATED_ITEM(batch_stat_by_path_concurrent, 1u);
  // 同一节点等待执行的下一批达到上限时直接回复繁忙，零值取消此限制。
  CONFIG_HOT_UPDATED_ITEM(max_batch_operations, 4096u);
  // Deprecated compatibility option: inode allocation never sets the reserved engine bit.
  // 兼容旧块引擎配置，节点号分配不再据此设置引擎保留位。
  CONFIG_HOT_UPDATED_ITEM(enable_new_chunk_engine, false);

  // blob directory
  // 控制是否接受新建对象目录的请求，普通目录创建不受此开关限制。
  CONFIG_HOT_UPDATED_ITEM(enable_blob_dir, true);
  // 开启后所有者可修改不可变标志，受保护的回收系统目录仍有额外约束。
  CONFIG_HOT_UPDATED_ITEM(allow_owner_change_immutable, false);

  // deperated
  // 只读打开时若节点已标记存在空洞，开启此项会返回文件有空洞错误。
  CONFIG_HOT_UPDATED_ITEM(check_file_hole, false);
  // 保留旧后台空洞检查池配置，当前打开路径直接查看节点上的空洞标记。
  CONFIG_OBJ(background_hole_checker, CoroutinesPoolBase::Config, [](CoroutinesPoolBase::Config &c) {
    // 旧池默认配置十六个协程，声明该值本身不会启动检查任务。
    c.set_coroutines_num(16);
    // 旧池队列容量以待处理任务数计，与打开请求批量上限分开。
    c.set_queue_size(4096);
  });

  // 分配节点号后在事务内读取同号记录，发现已占用时拒绝复用。
  CONFIG_HOT_UPDATED_ITEM(inodeId_check_unique, true);
  // 检出重复编号时可触发致命日志，若执行继续则返回节点号分配失败。
  CONFIG_HOT_UPDATED_ITEM(inodeId_abort_on_duplicate, false);

  // Deprecated compatibility options: accepted but ignored. O_TRUNC never replaces an inode.
  // 保留旧截断替换开关，截断打开仍沿用原节点。
  CONFIG_HOT_UPDATED_ITEM(otrunc_replace_file, true);
  // 旧替换大小阈值仅供兼容解析，不再参与截断决策。
  CONFIG_HOT_UPDATED_ITEM(otrunc_replace_file_threshold, 1_GB);

  // statfs
  // 容量统计过期时查询直接返回资源忙，由后台刷新统计，禁用历史复用时此值也限制回收样本年龄。
  CONFIG_HOT_UPDATED_ITEM(statfs_cache_time, 60_s);
  // 后台按缓存年龄决定是否刷新容量统计，缓存已过期时不能只依赖更新间隔。
  CONFIG_HOT_UPDATED_ITEM(statfs_update_interval, 5_s);
  // 节点或磁盘路径的剩余空间极差除以平均容量后按百分数比较，超限记录告警。
  CONFIG_HOT_UPDATED_ITEM(statfs_space_imblance_threshold, 5);

  // iflags
  // Deprecated: only controls acceptance of the legacy flag, not chain allocation.
  // 关闭时拒绝新增旧链分配标志，实际布局分配不依赖此位。
  CONFIG_HOT_UPDATED_ITEM(iflags_chain_allocation, false);
  // Deprecated compatibility option: the legacy engine flag is inert.
  // 兼容旧引擎标志配置，当前创建路径不据此选择块引擎。
  CONFIG_HOT_UPDATED_ITEM(iflags_chunk_engine, true);

  // recursive remove
  // Require an admin-whitelisted peer for recursive removes issued as UID 0.
  // Disabling this permits rw peers; ro peers remain blocked and root moveToTrash
  // still requires admin. User authentication and inode permissions still apply.
  // 关闭后 UID 0 可从读写连接发起递归删除，移入回收站仍要求管理员连接，两者仍受 root_access 约束。
  CONFIG_HOT_UPDATED_ITEM(recursive_remove_root_requires_admin, true);
  // 要求非超级用户拥有目标目录，关闭后带粘滞位的目录仍检查所有者。
  CONFIG_HOT_UPDATED_ITEM(recursive_remove_check_owner, true);
  // 子树预查共用取页次数，每页请求 128 项，预算耗尽便停止取页，零值仍保留目标目录权限检查。
  CONFIG_HOT_UPDATED_ITEM(recursive_remove_perm_check, (size_t)1024);

  // idempotent operation
  // 清理事务按记录年龄筛选可删除的幂等结果，过期记录由周期任务分批移除。
  CONFIG_HOT_UPDATED_ITEM(idempotent_record_expire, 30_min);
  // 控制后台启动下一轮幂等记录清理的间隔，与记录保留时间分开。
  CONFIG_HOT_UPDATED_ITEM(idempotent_record_clean, 1_min);
  // 客户端和请求 UUID 均非零时，普通删除按此开关启用去重，递归删除始终走去重路径。
  CONFIG_HOT_UPDATED_ITEM(idempotent_remove, true);
  // 普通重命名可选择记录幂等结果，交换和移入回收站另有强制去重条件。
  CONFIG_HOT_UPDATED_ITEM(idempotent_rename, false);

  // Per-server sync/close responses that queried storage length. Zero limits disable caching.
  // 每台 Meta 限制可重放的同步和关闭结果数，零值停用缓存。
  // 即使没查存储长度，带 mtime 或 timeNeutral 的请求、DataSync 和无会话写关闭成功后也可缓存。
  CONFIG_ITEM(sync_close_result_cache_max_entries, size_t{1'000'000});
  // 从首次存入起最多保留十分钟，命中不续期，零值禁用重放，提前淘汰或重启后请求仍可能重做。
  CONFIG_ITEM(sync_close_result_cache_ttl, 10_min, [](Duration ttl) { return ttl >= 0_s && ttl <= 10_min; });

  // 本地值缓存、列表页缓存和目录协议共用此配置，与同步结果重放缓存分开。
  CONFIG_OBJ(meta_cache, MetaCacheConfig);

  // 零值不设事务期限，否则各次尝试共用截止点，驱动只在每轮开始前检查，退避后到期可返回上一轮错误。
  CONFIG_HOT_UPDATED_ITEM(operation_timeout, 5_s);

  // Per-meta file length queries, including storage RPCs and retries. Match the semaphore capacity.
  // 限制单台服务同时执行的完整查长操作，许可覆盖存储查询和重试，退出时由守卫归还。
  CONFIG_HOT_UPDATED_ITEM(query_length_concurrency, 2048ul, [](size_t v) { return v > 0 && v <= kMaxMetaConcurrency; });
  // Admission has its own budget; the FileHelper operation deadline starts after admission.
  // 两类查询各自排队，零时限仍先尝试立即取许可，获取失败时在发往存储前返回 kOperationTimeout。
  CONFIG_HOT_UPDATED_ITEM(query_length_queue_timeout, 1_s, [](Duration v) { return v >= 0_s; });
  // Tail-chunk point reads of lazy-EOF files have their own permits, so a backlog of
  // full length queries cannot starve them. Admission uses query_length_queue_timeout.
  // 尾块点查独占一组许可，显式更新长度时探测失败会中止本轮。
  // 若只清理最后的写会话，探测失败仍可删除会话并保留锚点，同批事务重试不再做这次可选探测。
  CONFIG_HOT_UPDATED_ITEM(query_tail_concurrency, 2048ul, [](size_t v) { return v > 0 && v <= kMaxMetaConcurrency; });

  // only for test
  CONFIG_HOT_UPDATED_ITEM(test_random_layout_version, false);

  // 事务驱动读取最大退避和重试次数，用户存储也复用这组事务重试配置。
  CONFIG_OBJ(retry_transaction, TransactionRetry);
  // 顶层保留独立的删除重试参数，回收队列使用回收子配置中的同名对象。
  CONFIG_OBJ(retry_remove_chunks, storage::client::RetryOptions, [](auto &c) {
    // 将顶层删除重试的初始等待设为十秒。
    c.set_init_wait_time(10_s);
    // 将顶层退避等待限制在十秒以内。
    c.set_max_wait_time(10_s);
    // 顶层重试时间预算为三十秒，与元数据事务的重试次数分开。
    c.set_max_retry_time(30_s);
  });

  // 用户存储据此缓存身份信息，认证和用户查询共用该存储。
  CONFIG_OBJ(user_cache, core::UserCache::Config);
  // 创建文件时由链分配器校验已有布局或为空布局选择存储链。
  CONFIG_OBJ(balanced_chain_allocator, BalancedChainAllocator::Config);

  // 访问时间跟踪器按此配置收集和处理节点访问时间更新。
  CONFIG_OBJ(atime, AtimeTracker::Config);

 public:
  // 在配置项各自通过检查后，核对普通文件回收与读会话保护的跨项约束。
  Result<Void> overallValidate() const override {
    // 仅启用读会话时要求回收等待覆盖读者上报及有效期窗口。
    if (read_sessions().enable() &&
        // 最低延迟必须严格大于会话有效期、报告最大年龄与十秒余量之和，相等也不通过。
        gc().normal_gc_min_delay() <= read_sessions().ttl() + read_sessions().max_report_age() + 10_s) {
      // 把不满足保护窗口的原因作为配置校验错误返回给配置更新方。
      return makeError(StatusCode::kConfigValidateFailed,
                       "normal_gc_min_delay must exceed read-session ttl + max_report_age + 10s");
    }
    // 未启用读会话或保护时间充足时通过这项联合校验。
    return Void{};
  }
};

}  // namespace hf3fs::meta::server
