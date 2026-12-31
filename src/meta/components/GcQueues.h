#pragma once

#include <atomic>
#include <cstddef>
#include <folly/Function.h>
#include <folly/Synchronized.h>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "common/app/NodeId.h"
#include "common/utils/BackgroundRunner.h"
#include "fbs/meta/Schema.h"
#include "meta/store/Inode.h"

namespace hf3fs::meta::server {

// 回收配置决定等待时长、文件分档及各阶段批量限制。
struct GcConfig;
// 管理器持有队列并提供事务、工作池和存储访问能力。
class GcManager;
// 会话视图把一次准入所用的检查模式和扫描快照带到执行阶段。
struct GcSessionView;

// Persistent GC queues, stored in their own key space (`KeyPrefix::GcQueue`) instead of directories
// under InodeId::gcRoot(). Every logical queue has its own contiguous key range:
//
//   GCQU | node(u32 BE) | type(u8) | shard(u8) | 0x00 | index(u32 BE)  padding value
//   GCQU | node         | type     | shard     | 0x01 | order           task
//
// The order suffix carries the task's identity and scheduling order:
//
//   entry-file / entry-dir / entry-blob   time(u64 BE us) | versionstamp(10) | seq(u32 BE)
//   retry                                 time(u64 BE us) | kind(u8) | versionstamp | seq
//   exec-dir                              versionstamp | seq
//   exec-file                             priority(u8) | versionstamp | seq
//
// Timed queues are scanned up to "now - delay"; the versionstamp makes every key unique, so a key
// is a task's identity. Execution payloads also store their enqueue time for metrics, without
// affecting ordering. The file execution queue is a
// priority queue: the priority byte sorts large batches ahead of small ones. Each queue type stores
// exactly one payload type (GcPendingFile, GcFileBatch, GcDirectory, GcBlob); only the retry queue
// mixes them, tagged by `kind`.
//
// A task is one unit of reclamation. Directory tasks also retain progress in the surviving tree;
// their DFS stack is not persisted. Pending files keep their inode (nlink == 0) until transfer
// to execution checks sessions and deletes the inode. FDB mode checks in the same transaction;
// memory mode uses a complete scan admitted by the entry delay. Execution only removes chunks.
// Ownership stays per node: a queue is writable while its node is active, and shard counts are
// compile-time constants.
//
// CLI-written padding helps keep manually split FDB ranges from merging again; physical FDB
// shards need not map one-to-one to queues. Meta never touches padding, and no task lives there. Storage
// removal and permission helpers come from GcManager; the pre-v2 `GC-Node-*` directories are
// handled by GcLegacyQueues.
// 管理按节点和分片持久化的回收任务，衔接元数据删除与异步清块。
class GcQueues {
 public:
  // 队列类型决定键的排序方式以及由扫描器转移还是交给工作池。
  using Type = GcQueueType;
  // 任务种类标识值的编码，重试队列需要在键中额外保存它。
  using Kind = GcTaskKind;
  // 备选顺序须与任务种类枚举一致，写键和分派都按下标取种类。
  using Payload = std::variant<GcPendingFile, GcFileBatch, GcDirectory, GcBlob>;

  // Identifies one queue. Ordering follows the key layout.
  // 三个字段共同确定一个连续键区间，同一节点可有多个同类分片。
  struct QueueId {
    // 目标节点负责扫描该队列，写入者可以是其他节点。
    flat::NodeId node;
    // 类型区分等待、执行和重试阶段。
    Type type;
    // 从零开始的逻辑分片号，在持久化键中占一个字节。
    size_t shard;

    // 按节点、类型、分片的声明顺序比较，供本地队列表索引。
    auto operator<=>(const QueueId &o) const = default;
  };

  // A persisted task: its owning queue, full FDB key and encoded ordering within that queue.
  // 一条解码记录独立持有键和值，可随工作回调离开扫描事务。
  struct Entry {
    // 标明来源队列，暂停后可将执行任务放回原分片。
    QueueId queueId;
    // 完整键用于事务内复查、添加读冲突及精确删除。
    std::string taskKey;  // Full FDB key, used for reads, conflict checks and deletion.
    // 去掉任务前缀后的字节串，也是本分片在途集合的去重依据。
    std::string sortKey;  // Priority/time + versionstamp + sequence; unique within queueId.
    // 文件待查时只存编号，清块批次自带布局，目录根保存累计统计而不保存遍历栈。
    Payload payload;

    // 从当前值的备选下标还原任务种类，避免另存一份可能失配的标签。
    Kind kind() const { return static_cast<Kind>(payload.index()); }
    // 调用者须先根据队列或任务种类确定所取类型。
    template <typename P>
    const P &as() const {
      // 返回对记录内部值的引用，使用期受记录生命周期约束。
      return std::get<P>(payload);
    }
  };

  // 管理器负责维持依赖的生命周期，构造时尚未启动扫描。
  explicit GcQueues(GcManager &manager)
      : manager_(manager) {}
  // 建立本节点全部逻辑队列并初始化可写节点列表。
  void init();
  // 为每个本地分片注册扫描回调，另行刷新路由和上报积压。
  void start(CPUExecutorGroup &executor);
  // 等待后台扫描退出，已交付的工作由管理器另外停止。
  void stopAndJoin();
  // Queue an inode that just lost its last link: files wait in entry-file, directories in
  // entry-dir or entry-blob.
  // 调用方负责保留零链接 inode，add 只在同一事务登记入口任务，不复查链接数。
  CoTryTask<void> add(IReadWriteTransaction &txn, const Inode &inode, GcInfo info);

  // Shard count of one queue type. Fixed at compile time: changing it is a format change, because
  // existing tasks stay in the queues they were written to.
  // 返回持久化格式为该类型固定的每节点分片数。
  static size_t shards(Type type);
  // 提供扫描任务名和指标标签共用的稳定类型名。
  static std::string_view typeName(Type type);
  // Entry queues store enqueue time (plus their delay to become due); retry stores its due time.
  // Execution queues return their payload's enqueue time, absent on older records.
  // `versionstampOf` is the commit stamp of any entry, not a wall-clock timestamp.
  // 入口取入队时间，重试取到期时间，执行记录可能没有计时字段。
  static std::optional<UtcTime> timeOf(const Entry &entry);
  static kv::Versionstamp versionstampOf(const Entry &entry);

  // Key helpers, shared with the admin CLI (`gc-queue-list`, `gc-queue-pad`).
  // 生成节点、类型和分片共有的键前缀，尚未区分填充和任务。
  static std::string queuePrefix(QueueId id);
  static std::string paddingPrefix(QueueId id);
  static std::string paddingKey(QueueId id, uint32_t index);

  // Up to `limit` entries of one queue, continuing short FDB pages in the same snapshot. `after`
  // must be inside this queue's task range; `until` is an exclusive upper bound of the order suffix.
  // 在同一快照内从完整游标之后读取，排序后缀上界不包含在结果内。
  static CoTryTask<std::vector<Entry>> list(IReadOnlyTransaction &txn,
                                            QueueId id,
                                            std::string_view after,
                                            std::string_view until,
                                            size_t limit);
  // Rebuild an entry from a raw key/value pair, e.g. a listing read by the admin CLI.
  // 校验键布局和值类型，返回不依赖输入缓冲区的任务。
  static Result<Entry> decode(std::string_view key, std::string_view value);

  // One raw, conflict-reading page without decoding task values. `after` is a full task key.
  // 读取一页参与冲突检测的原始任务，供跨节点搬移使用。
  static CoTryTask<IReadOnlyTransaction::GetRangeResult> listRaw(IReadOnlyTransaction &txn,
                                                                 QueueId source,
                                                                 size_t limit,
                                                                 std::string_view after = {});

  // Move one bounded raw page to other nodes, replacing only the queue's node prefix.
  // Values and ordering suffixes are opaque. The caller commits/retries the transaction;
  // a short page is progress, and only an empty page returns zero. Stop on ambiguous
  // commits rather than retrying another page and exceeding the requested limit.
  // 保留分片、顺序和任务值，只在调用者事务内变更归属节点。
  static CoTryTask<size_t> move(IReadWriteTransaction &txn,
                                QueueId source,
                                std::span<const flat::NodeId> targets,
                                size_t limit,
                                size_t targetOffset = 0);
  // 一次搬移最多选取一百二十八条任务。
  static constexpr size_t kMoveBatchSize = 128;
  // 搬移按键值及额外开销估算，首条就超过 1 MiB 时整批报错。
  static constexpr size_t kMoveBatchBytes = 1024 * 1024;

  // Target serialized size of a small-file execution batch.
  // 再加一条会使描述符总量超过 48 KiB 时先写出已有批次，单条超限仍可独立成批。
  static constexpr size_t kMaxBatchBytes = 48 * 1024;

 private:
  // 目录遍历在自己的事务里复用文件回收、分批和续排逻辑。
  friend class GcDirectoryTask;
  friend class TestGcQueues;
  friend class TestGcDirectoryBatch;
  friend class TestFileHelperStatFs;
  // 一个本地分片共享一份运行状态，扫描器和工作回调共同持有。
  struct Queue {
    // 运行状态只对应此编号下的任务区间。
    QueueId id;
    // Dispatched tasks, counted as tasks rather than files. Each scan copies this set before
    // opening its transaction, so completion during that read cannot redispatch an old entry.
    // 从派发登记到 execute 退出，每个后缀占一个分片名额，排队中的整批文件也只占一个。
    folly::Synchronized<std::set<std::string>, std::mutex> inflight;
    // Only the serial scanner updates these. Empty/error scans back off; useful work resets it.
    // 记录下一轮优先补足保留名额的文件档位下标。
    size_t nextFileLane = 0;            // First lane to replenish on the next exec-file scan.
    // 小窗口中为真时轮转选档，为假时从最高优先级选起。
    bool nextFileSlotReserved = false;  // Tiny file windows alternate priority and round-robin slots.
    // 单调时间达到此值后才再次扫描，零值表示无需等待。
    RelativeTime nextScan = RelativeTime::zero();
    // 空读或出错后的轮询间隔，有进展时清零。
    Duration idleBackoff = 0_s;
    // 上次观察到的入口延迟，用于发现缩短等待后提前到期的任务。
    Duration lastDelay = 0_s;
  };
  // Files deleted from the store, grouped by priority, waiting to be packed into batches.
  // 按优先级暂存本事务已安排删除 inode 的文件描述符。
  using Batches = std::map<uint8_t, std::vector<GcFile>>;
  // 每个优先级对应文件数，区别于打包后的任务数。
  using FileCounts = std::map<uint8_t, size_t>;
  // 在打包移走描述符前保存各档文件数。
  static FileCounts countFiles(const Batches &batches);
  // 成功提交后按来源和文件档位记录入队量。
  static void recordEnqueuedFiles(const FileCounts &counts, std::string_view source);
  // 每种队列共用一份固定的键格式和执行策略。
  struct Spec;
  // 仅接受已识别的队列类型，返回静态表中的对应项。
  static const Spec &spec(Type type);

  // 把载荷种类转成错配日志使用的名称。
  static std::string_view kindName(Kind kind);
  // 判断是否需要用键首时间限制可见的任务范围。
  static bool timed(Type type);
  // 按文件字节长度和当前阈值选取持久化优先级。
  static uint8_t filePriority(uint64_t length, const GcConfig &config);
  // 给扫描和监控提供一致的文件优先级区间边界。
  static const auto &fileLaneBounds();
  // 生成只覆盖真实任务的前缀，排除同分片的填充键。
  static std::string taskPrefix(QueueId id);
  // 依据键确定的任务种类反序列化值，失败交给上层附加键信息。
  static Result<Payload> decodePayload(Kind kind, std::string_view value);

  // 读取相应入口的当前等待时长，重试键已含到期时间。
  Duration entryDelay(Type type) const;
  // 按分布式开关选择可写节点，再随机选择该类型的分片。
  QueueId pick(Type type) const;
  // Write one task. `time` is required by timed queues and ignored by execution queues.
  // 将一条带版本戳占位符的写入交给事务，指定队列时沿用其归属。
  CoTryTask<void> append(IReadWriteTransaction &txn,
                         Type type,
                         Payload payload,
                         std::optional<UtcTime> time = std::nullopt,
                         std::optional<QueueId> queue = std::nullopt);
  // Pack files into execution batches by priority, count and serialized size.
  // 在当前事务内按文件档位切批，成功后清空临时描述符。
  CoTryTask<void> flush(IReadWriteTransaction &txn, Batches &batches);
  // 把原载荷写入重试队列，到期后重新转移。
  CoTryTask<void> retry(IReadWriteTransaction &txn, const Payload &payload);
  // Return true after removing the inode; busy files keep it and enter retry individually.
  // 返回真表示已安排删除 inode，返回假表示仍忙且已安排重试。
  CoTryTask<bool> reclaim(IReadWriteTransaction &txn,
                          const Inode &inode,
                          Batches &batches,
                          const GcSessionView &sessions);
  // 用路由中的活跃元数据节点更新候选集，始终保留本节点。
  void refreshWritable();
  // 每个分片只启动一条串行扫描循环。
  void startQueue(const std::shared_ptr<Queue> &queue);
  // 按退避时间和在途水位决定本轮是否转移或派发任务。
  CoTryTask<void> scan(const std::shared_ptr<Queue> &queue);
  // 在分片窗口内兼顾文件优先级和轮转，排除已派发的排序后缀。
  static CoTryTask<std::vector<Entry>> listFileWindow(IReadOnlyTransaction &txn,
                                                      Queue &queue,
                                                      const std::set<std::string> &exclude,
                                                      size_t limit);
  // 把可执行任务交给工作池，返回本次派发数。
  CoTryTask<size_t> dispatch(const std::shared_ptr<Queue> &queue);
  // 返回本次成功尝试交接的源键数，忙文件转重试也计入，缺读会话答复而跳过的文件不计。
  CoTryTask<size_t> transfer(const Queue &queue);
  // False leaves this task untouched when its expanded file descriptor exceeds the remaining budget.
  // The first task may exceed that budget so a single large descriptor can still make progress.
  // 转换单个任务并更新字节预算，返回假时调用者须保留源键。
  CoTryTask<bool> transferOne(IReadWriteTransaction &txn,
                              const Entry &entry,
                              Batches &batches,
                              const GcSessionView &sessions,
                              size_t &bytes,
                              bool first);
  // 工作回调持有任务和会话视图，退出时归还分片名额。
  CoTryTask<void> execute(const std::shared_ptr<Queue> &queue, Entry entry, GcSessionView sessions);
  // Retire the source and optionally persist its successor in one transaction. Keep ownership
  // until the commit is confirmed, or the worker observes shutdown and leaves recovery to restart.
  // 仅在源键仍存在时重放交接并同事务清源，停机也可返回成功，此时源键可能仍在。
  CoTryTask<void> finish(const Entry &entry, folly::Function<CoTryTask<void>(IReadWriteTransaction &)> handoff);
  // 正常收尾时把全部失败文件合成一个重试批次，再向工作池返回首个文件错误。
  CoTryTask<void> files(const Entry &entry);
  // On failure, `current` receives the root being reclaimed with the progress to persist.
  // 由目录遍历实现推进各根，失败时可向调用者交还当前根进度。
  CoTryTask<void> directory(const Entry &entry,
                            GcSessionView sessions,
                            std::optional<GcDirectoryItem> *current = nullptr);
  // Move the task's current durable payload. `root` replaces the progress of the first root if it
  // is still that root.
  // 重读已提交的目录任务，仅在首根仍匹配时覆盖其进度。
  CoTryTask<void> requeueDirectory(const Entry &entry, Type type, const GcDirectoryItem *root = nullptr);
  // 用持久化尝试标记保护对象目录清扫，空扫后才移除墓碑。
  CoTryTask<void> blob(const Entry &entry);
  // The first task with an order suffix in [from, until) (empty `until`: to the end of the range).
  // 在指定排序区间取首条记录，空区间与读取失败分别返回。
  static CoTryTask<std::optional<Entry>> head(IReadOnlyTransaction &txn,
                                              QueueId id,
                                              std::string_view from,
                                              std::string_view until);
  // Report, per execution lane, how long its oldest stored task has been waiting.
  // 汇总本节点各执行档位跨分片的最大队首等待时间。
  CoTask<void> reportHeadAges();
  // 按完整键登记清除，调用者负责冲突保护与提交。
  static CoTryTask<void> erase(IReadWriteTransaction &txn, const Entry &entry) { return txn.clear(entry.taskKey); }
  // 在交接事务内确认这条具体任务是否仍需处理。
  static CoTryTask<bool> exists(IReadOnlyTransaction &txn, const Entry &entry) {
    // The complete versionstamped key is the task's identity.
    // 普通点读使并发清源能触发事务冲突。
    auto value = co_await txn.get(entry.taskKey);
    // 读取错误不能当成已经成功交接。
    CO_RETURN_ON_ERROR(value);
    // 值缺失表示该源键已不再需要本轮回调。
    co_return value->has_value();
  }

  // 借用管理器访问配置、会话、工作池和存储客户端。
  GcManager &manager_;
  // Queues owned by this node, one per type and shard.
  // 初始化时按队列编号建立共享对象，供扫描器和执行回调引用。
  std::map<QueueId, std::shared_ptr<Queue>> local_;
  // Nodes whose queues accept new tasks, refreshed from routing info. No key is read for this.
  // 读锁保护随机选点，写锁一次替换完整候选列表。
  folly::Synchronized<std::vector<flat::NodeId>> writable_;
  // Distinguishes keys written by one transaction, which all get the same versionstamp.
  // 原子递增序号区分共享提交版本戳的多次写入。
  std::atomic<uint32_t> seq_{0};
  // 独占扫描和监控调度器，工作池由管理器另行持有。
  std::unique_ptr<BackgroundRunner> runner_;
};

}  // namespace hf3fs::meta::server
