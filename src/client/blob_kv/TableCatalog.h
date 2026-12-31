#pragma once

#include "client/blob_kv/BlobKVTypes.h"
#include "client/blob_kv/KeyStore.h"
#include "client/blob_kv/TableEvent.h"
#include "client/blob_kv/TableFeatures.h"
#include "client/blob_kv/TableStats.h"

namespace hf3fs::blob_kv {

// 表名按字节计长，编码时另加的终止字节不占这 255 字节。
inline constexpr size_t kMaxTableNameBytes = 255;
// 单页最多返回 256 条表记录，跨链预取也要共享这个限额。
inline constexpr uint32_t kMaxCatalogPageSize = 256;
// Fixed UUID used only to seed chain routing: Catalog prefix byte followed by zeros.
// Not a user table ID and not encoded in Catalog keys.
// 目录点查和写入用此固定种子配合完整键选 SSD 链，按名查表时还不知道用户表的 UUID。
inline constexpr Uuid kCatalogTableRouting = {{static_cast<uint8_t>(storage::ChunkIdPrefix::BlobKvCatalog)}};

// 目录命名空间后的第二字节决定键尾的解释方式和可扫描范围。
enum class CatalogKeyKind : uint8_t {
  // 表名加终止符定位主记录，同名创建在这个键上竞争。
  TableByName = 1,
  // 表 UUID 定位扫描统计和可选的增量日志状态。
  TableStats = 2,
  // 同一表的各轮泄漏巡检共用一个进度键。
  TableLeakSweep = 3,
  // 事件键以事件 ID 区分各次变更，移除表名时保留审计历史。
  TableEvent = 4,
};

// Where a table is in its lifecycle. Records of binaries that predate it lack the field and decode as active; those
// binaries read every table as active.
// 状态随表记录一起条件更新，旧记录缺少该字段时沿用活跃默认值。
enum class TableState : uint8_t {
  // 新开的句柄可按特性权限读写，常规维护也可选中该表。
  kActive = 0,    // Read-write and maintained.
  // 归档保留读入口，新开的 SDK 句柄拒绝写入。
  kArchived = 1,  // Read-only for SDK clients and not maintained.
  // SDK 隐藏已删除的表，清理标记写入前仍可恢复。
  kDeleted = 2,   // Hidden from SDK clients and not maintained; reversible until purged.
  // 已进入不可逆清理阶段，目录中仍有记录时维护进程可以接续清理。
  kPurged = 3,    // Purge has started (irreversible); removed from Catalog once data cleanup completes.
};

// 将持久化枚举转换为管理命令展示的状态名。
constexpr std::string_view tableStateName(TableState state) noexcept {
  switch (state) {
    case TableState::kActive:
      return "active";
    case TableState::kArchived:
      return "archived";
    // 即使保留期已过，在清理标记写入前仍显示为已删除。
    case TableState::kDeleted:
      return "deleted";
    // 此名称表示清理已启动，不能据此断定数据已全部回收。
    case TableState::kPurged:
      return "purged";
  }
  // 未知值可展示为兜底名称，记录校验仍会拒绝该状态。
  return "unknown";
}

// The shortest time a deleted table waits before it can be purged: requests admitted before the delete, and maintenance
// steps on a table discovered before it, finish well within it.
// 删除请求的保留期至少为一小时，从发起目录读取前算起，给在途请求和维护任务留出收尾时间。
inline constexpr Duration kMinDeleteRetention = 1_h;

// 状态和两个时间戳必须满足同一组约束，转换时整体替换。
struct TableLifecycle {
  // 默认构造也用于解归档和撤销删除，恢复到活跃态。
  SERDE_STRUCT_FIELD(state, TableState::kActive);
  // 记录进入当前非活跃状态的 UTC 微秒时刻，标记清理时会更新。
  SERDE_STRUCT_FIELD(sinceUs, uint64_t{});     // When the table entered the state; 0 while active.
  // 删除时算出的最早清理时刻，转入清理后仍保留以核对时间顺序。
  SERDE_STRUCT_FIELD(expireAtUs, uint64_t{});  // Deleted/purged tables: earliest time purge may start.
};

// Immutable table identity and placement, not service config or credentials.
// Fields are positional on disk; future fields must be appended.
// 按字段位置持久化建表身份、布局和后续变更，新字段只能追加到末尾。
struct TableRecord {
  // 建表时生成非零 UUID，防止旧管理请求改到复用同名的新表。
  SERDE_STRUCT_FIELD(id, Uuid::zero());
  // 保存原始表名字节，读回时必须与目录键中的名字一致。
  SERDE_STRUCT_FIELD(name, std::string{});
  // 打开时核对 SSD 键所在集群，避免在另一套部署上解释路由。
  SERDE_STRUCT_FIELD(keyCluster, std::string{});
  // HDD 集群未单独配置时，建表端填入键集群标识。
  SERDE_STRUCT_FIELD(chunkCluster, std::string{});
  // 指定存放用户键元数据的 SSD 链表。
  SERDE_STRUCT_FIELD(keyChainTableId, Varint32{});
  // 固定 SSD 链表版本，配合映射器重建键的落点。
  SERDE_STRUCT_FIELD(keyChainTableVersion, Varint32{});
  // 指定 Blob 数据所在的 HDD 链表，清理时需覆盖其各个版本。
  SERDE_STRUCT_FIELD(chunkChainTableId, Varint32{});
  // Creation version; new writes use the runtime's HDD version.
  // 保留创建时的 HDD 版本，后续写入使用运行时版本。
  SERDE_STRUCT_FIELD(chunkChainTableVersion, Varint32{});
  // 记录将用户键映射到 SSD 链的算法名。
  SERDE_STRUCT_FIELD(keyChainMapper, std::string{});
  // 记录选择 HDD 数据链的映射算法名。
  SERDE_STRUCT_FIELD(chunkChainMapper, std::string{});
  // 数据块的配置字节上限，包含尾部预留区，启用自适应块长后实际写入可更短。
  SERDE_STRUCT_FIELD(chunkSize, uint64_t{});
  // 从块容量扣除的尾部字节数，必须能容纳尾标且给载荷留空间。
  SERDE_STRUCT_FIELD(footerReserved, uint64_t{});
  // 单个用户值的字节上限，扩容时据此估算最多分片数。
  SERDE_STRUCT_FIELD(maxValueSize, uint64_t{});
  // SDK 生成建表记录时的 UTC 微秒时间，也用于初始化统计快照和增量日志。
  SERDE_STRUCT_FIELD(createdAtUs, uint64_t{});
  // SDK 打开和维护发现分别按此状态决定可见性与后续操作。
  SERDE_STRUCT_FIELD(lifecycle, TableLifecycle{});
  // 记录读取或改写表数据需要理解的格式特性，关闭新内联写仍须兼容旧值。
  SERDE_STRUCT_FIELD(features, TableFeatures{});
  // Max total MetaChunk size (KeyRecord + inline payload) stored inline in SSD KeyStore; 0 disables inlining.
  // 限制键记录与内联载荷的总字节数，改回零只影响采用新配置的写入。
  SERDE_STRUCT_FIELD(maxInlineMetaChunkSize, uint32_t{0});
  // Max user key length in bytes; 0 means default kMaxKeyLen (128). Values > kMaxKeyLen require incompat:long_keys.
  // 零编码默认键长，显式长键上限须与长键特性同时存在。
  SERDE_STRUCT_FIELD(maxKeyLen, uint32_t{0});
};

// 只有活跃表允许修改容量和键长等写入限制。
inline bool isActive(const TableRecord &record) { return record.lifecycle.state == TableState::kActive; }
// 将磁盘上的零还原成运行时校验用户键所用的字节上限。
inline uint32_t effectiveMaxKeyLen(const TableRecord &record) noexcept {
  // 旧表也按默认上限接受键，不能直接把零用作长度限制。
  return record.maxKeyLen != 0 ? record.maxKeyLen : kMaxKeyLen;
}

// 校验非空表名的字节长度并排除会截断目录键的内嵌零字节。
Result<Void> validateTableName(std::string_view name);

// TableByName keys are namespace + kind + name + NUL; names cannot contain NUL.
// 构造创建、打开和条件更新共用的表名键。
Result<ChunkId> tableCatalogKey(std::string_view name);
// 返回借用输入键存储的名称视图，调用者须保持键有效。
Result<std::string_view> parseTableCatalogKey(const ChunkId &key);
// Range of TableByName records, excluding other catalog kinds.
// 返回只覆盖表名键的左闭右开区间，供各 SSD 链分别列举。
std::pair<ChunkId, ChunkId> tableCatalogRange();

// 检查记录自身的一致性，部署匹配和特性支持由运行时另行判断。
Result<Void> validateTableRecord(const TableRecord &record);
// 拒绝无效或超出目录内联容量的待写记录。
Result<std::string> encodeTableRecord(const TableRecord &record);
// 将超长、无法解码或字段矛盾的持久化内容统一报告为数据损坏。
Result<TableRecord> decodeTableRecord(std::string_view bytes);
// Validate a proposed increase without IO. Identity and physical layout stay unchanged.
// keyRecordBudget is the deployment's key_max_meta_chunk_size, which must hold the largest KeyRecord.
// 在副本上核对 UUID 和活跃状态，按空标签估算最大值的全部分片位置能否装入键记录。
Result<TableRecord> prepareTableMaxValueSizeIncrease(TableRecord record,
                                                     Uuid expectedId,
                                                     uint64_t maxValueSize,
                                                     uint32_t keyRecordBudget);
// Validate a proposed maxInlineMetaChunkSize update without IO. Enabling (> 0) monotonically adds
// `TableFeatures::kInlineValues`; setting back to 0 disables new inline writes while preserving the feature bit.
// Values above `kInlineValueMaxSize` (4096) require `allowExternalMetaChunk = true` and still stay <= keyRecordBudget.
// 计算新内联阈值及所需特性，允许外置元数据时仍受部署预算限制。
Result<TableRecord> prepareTableMaxInlineMetaChunkSize(TableRecord record,
                                                       Uuid expectedId,
                                                       uint32_t maxInlineMetaChunkSize,
                                                       uint32_t keyRecordBudget,
                                                       bool allowExternalMetaChunk);
// Validate a proposed maxKeyLen increase without IO. Values > kMaxKeyLen monotonically add `TableFeatures::kLongKeys`
// and cannot be decreased; values == kMaxKeyLen keep maxKeyLen = 0 on default tables.
// 按有效键长检查单调扩容，并验证现有尾部空间能容纳长键。
Result<TableRecord> prepareTableMaxKeyLenIncrease(TableRecord record, Uuid expectedId, uint32_t maxKeyLen);

/// Where a leak sweep is on an HDD chain of its window.
// 记录巡检窗口中一条 HDD 链的断点，重启后按链号匹配。
struct LeakSweepChainCursor {
  // 持久化真实链号，避免跨版本链列表变化后按旧下标续扫。
  SERDE_STRUCT_FIELD(chainId, Varint32{});
  // 保存上页最后一个 Blob 键作为下一页排他上界，空串从头列举。
  SERDE_STRUCT_FIELD(end, std::string{});  // Last listed Blob ID; empty before the first page.
  // 窗口内已完成或本轮跳过的链无需再次列举。
  SERDE_STRUCT_FIELD(done, bool{false});
};

/// The leak sweep in progress on a table.
// 将本轮巡检的链位置和累计结果一起保存，供下一步恢复。
struct LeakSweepProgress {
  // 非零表示已有在途轮次，恢复时无需再等待轮间间隔。
  SERDE_STRUCT_FIELD(startedAtUs, int64_t{});  // 0: no sweep in progress.
  // Kept small whatever the chain count: chains are swept in chain ID order through a window of the first unfinished
  // ones (twice leak_sweep.concurrency), so every chain below doneBelow is finished and only the window's chains keep
  // a position.
  // 保存首条未完成链的链号，更小的链本轮不再访问，全部结束时归零。
  SERDE_STRUCT_FIELD(doneBelow, Varint32{});
  // 仅保存当前窗口中已推进或已结束的链，控制进度记录大小。
  SERDE_STRUCT_FIELD(cursors, std::vector<LeakSweepChainCursor>{});
  // 累计本轮已核查的块尾条目数。
  SERDE_STRUCT_FIELD(entries, uint64_t{});  // Footer entries checked so far.
  // 累计本轮确认失去引用并退役的条目数。
  SERDE_STRUCT_FIELD(retired, uint64_t{});  // Entries retired so far.
  // 核查失败和候选记录冲突都会影响下一轮等待时间。
  SERDE_STRUCT_FIELD(errors, uint64_t{});  // Chunks and chains it failed to check so far, Candidate conflicts included.
};

/// A table's periodic leak sweep, kept in the Catalog so a sweep outlives a maintenance process. A sweep lists the
/// table's HDD Blobs and retires the Footer entries no KeyRecord references: entries whose RemoveRef was lost.
// 按表保存巡检调度、当前断点和上一轮结果，维护进程重启后可重新读取。
struct TableLeakSweepRecord {
  // 从上次结束到下次启动的等待微秒数，调度时按当前配置限幅。
  SERDE_STRUCT_FIELD(intervalUs, int64_t{});  // From one sweep's end to the next sweep's start.
  // 轮次结束后清空当前进度，下一轮重新建立链窗口。
  SERDE_STRUCT_FIELD(current, LeakSweepProgress{});
  // 最近一次完成的 UTC 微秒时刻，用于判断等待时间是否已满。
  SERDE_STRUCT_FIELD(lastCompletedAtUs, int64_t{});
  // 上轮核查总数在当前进度清零前复制到这里。
  SERDE_STRUCT_FIELD(lastEntries, uint64_t{});
  // 保留上轮实际退役的条目数，区别于核查总量。
  SERDE_STRUCT_FIELD(lastRetired, uint64_t{});
};

// 返回按链依次收集的表和续扫位置，调用方自行筛选生命周期状态。
struct TableCatalogPage {
  // 每项都已解码并核对键名，列表不保证跨链按表名全局排序。
  std::vector<TableRecord> tables;
  // 非空时原样传回下一次列举，空串表示所有链均已处理完。
  std::string next;  // Empty means the scan is complete.
};

// Object counts removed during the completing `TablePurger` run (accumulated in memory across rounds of that service
// instance; a lower bound if the service restarted mid-purge).
// 由完成清理的维护实例汇总移除量，重启前的计数可能缺失。
struct PurgeSummary {
  // 跨轮累计已移除的 HDD Blob 个数，写入移除事件。
  uint64_t hddBlobsRemoved;
  // 统计清理阶段移除的 SSD 数据记录，不含随后删除的目录辅助键。
  uint64_t ssdRecordsRemoved;
};

// 同步接收坏键及错误，回调若需保留参数应在返回前复制。
using CorruptEntryCallback = std::function<void(const ChunkId &, const Status &)>;

// 通过共享的 SSD 键存储管理表目录，各键独立提交，跨键操作可能部分成功。
class TableCatalog {
 public:
  // The started store and its fixed route must outlive this catalog.
  // 借用已启动且路由固定的存储，调用方须让它覆盖目录和在途操作的生命周期。
  explicit TableCatalog(KeyStore &store)
      // 主记录和辅助记录共用调用方提供的存储。
      : store_(store),
        // 事件日志也通过同一存储独立追加。
        events_(store) {}

  // 返回目录内嵌的事件日志引用，其生命周期随目录结束。
  TableEventLog &events() noexcept { return events_; }
  // 只读目录仍能查询事件历史。
  const TableEventLog &events() const noexcept { return events_; }

  // Conditional creation. Errors can have an unknown outcome; no implicit open/retry. Starts the table's stats
  // journal first, best-effort.
  // 先尝试初始化新 UUID 的统计，再排他创建表名键，超时后不能据此断定表名仍空闲。
  CoTryTask<void> create(const TableRecord &record, const flat::UserInfo &user, Deadline deadline);
  // 读出任意状态的目录记录，由 SDK 或维护端决定是否可用。
  CoTryTask<TableRecord> open(std::string_view name, const flat::UserInfo &user, Deadline deadline);
  // Equal limits are a no-op. CAS conflicts are returned without retrying.
  // Existing readers/writers and maintenance must reload before larger values are written.
  // 仅对预期 UUID 的活跃表放宽值大小，已有 SDK 句柄保留旧上限，需重新打开表。
  CoTryTask<void> increaseMaxValueSize(std::string_view name,
                                       Uuid expectedId,
                                       uint64_t maxValueSize,
                                       const flat::UserInfo &user,
                                       Deadline deadline);
  // Set `TableRecord.maxInlineMetaChunkSize` (0 disables new inline writes). Enabling (> 0) monotonically sets
  // `TableFeatures::kInlineValues`. Equal values are a no-op; CAS conflicts are returned without retrying.
  // 为指定表设置内联总预算，超过 SSD 内联上限须显式允许外置存储。
  CoTryTask<void> setMaxInlineMetaChunkSize(std::string_view name,
                                            Uuid expectedId,
                                            uint32_t maxInlineMetaChunkSize,
                                            bool allowExternalMetaChunk,
                                            const flat::UserInfo &user,
                                            Deadline deadline);
  // Increase `TableRecord.maxKeyLen` up to `kMaxConfigurableKeyLen`. Raising above `kMaxKeyLen` monotonically sets
  // `TableFeatures::kLongKeys`. Equal limits are a no-op; CAS conflicts are returned without retrying.
  // 提高用户键字节上限，首次超过默认值时同步声明长键格式。
  CoTryTask<void> increaseMaxKeyLen(std::string_view name,
                                    Uuid expectedId,
                                    uint32_t maxKeyLen,
                                    const flat::UserInfo &user,
                                    Deadline deadline);
  // Newer scan starts win; equal timestamps preserve the existing result. An existing journal is kept; the record's
  // journal starts one only for a table without it.
  // 本次扫描的开始时间不晚于已存快照时，跳过写入并返回成功，需回读统计才能确认日志已启用。
  CoTryTask<void> updateStats(Uuid table,
                              const TableStatsRecord &record,
                              const flat::UserInfo &user,
                              Deadline deadline);
  // Adds maintenance's journal changes to a journaled table's counts; tables without a journal are left to scans.
  // Tables with `TableFeatures::kInlineValues` apply only HDD deltas; `liveKeys`/`logicalBytes` are calibrated by
  // scans. CAS conflicts are retried a few times, then returned; the caller decides whether to keep the changes.
  // 统计键缺失或未启用日志时直接返回成功，增量本身不能建立计数基线。
  CoTryTask<void> mergeStats(Uuid table,
                             const TableFeatures &features,
                             const TableStatsDelta &delta,
                             const flat::UserInfo &user,
                             Deadline deadline);
  // Removes the Catalog record and best-effort removes stats and leak sweep records after data has been cleaned up.
  // Drain scans too; this does not fence existing handles.
  // 调用方须先清空数据并排空扫描，此入口核对可读特性和 UUID，删除时传入读到的 ETag，不要求清理态。
  CoTryTask<void> remove(std::string_view name, Uuid expectedId, const flat::UserInfo &user, Deadline deadline);
  // Finalizes automatic table purge: requires the record to be in `kPurged` state, removes Catalog entries, and records
  // the reclaimed object counts in the audit log.
  // 由 TablePurger 验空后调用，目录复核清理态并释放表名，事件和辅助键清理失败不影响返回。
  CoTryTask<void> removePurged(std::string_view name,
                               Uuid expectedId,
                               PurgeSummary summary,
                               const flat::UserInfo &user,
                               Deadline deadline);

  // Operator lifecycle transitions under `name`, each a single conditional write guarded by `expectedId`.
  // SDK clients check the state only when they open a table.
  // 将活跃表归档，返回写入的新状态供管理端展示。
  CoTryTask<TableRecord> archive(std::string_view name, Uuid expectedId, const flat::UserInfo &user, Deadline deadline);
  // 仅将归档表恢复为活跃表，同时清除归档时刻。
  CoTryTask<TableRecord> unarchive(std::string_view name,
                                   Uuid expectedId,
                                   const flat::UserInfo &user,
                                   Deadline deadline);
  // 从活跃或归档态进入可恢复删除期，保留时长决定最早清理时刻。
  CoTryTask<TableRecord> deleteTable(std::string_view name,
                                     Uuid expectedId,
                                     Duration retention,
                                     const flat::UserInfo &user,
                                     Deadline deadline);
  // 只要尚未标记清理，已删除表仍可直接恢复为活跃表。
  CoTryTask<TableRecord> undelete(std::string_view name,
                                  Uuid expectedId,
                                  const flat::UserInfo &user,
                                  Deadline deadline);
  // Marks an expired deleted table (`now >= expireAtUs`) as purged before its data is removed; idempotent when already
  // purged.
  // 到期后先持久化不可逆标记，再由清理器删除数据，重复标记可成功返回。
  CoTryTask<TableRecord> markPurged(std::string_view name,
                                    Uuid expectedId,
                                    const flat::UserInfo &user,
                                    Deadline deadline);

  /// TEST ONLY: accept delete retentions down to `retention`, so tests can purge without waiting kMinDeleteRetention.
  void TEST_setMinDeleteRetention(Duration retention) { minDeleteRetention_ = retention; }
  // Cursors belong to this deployment's fixed key route. When `onCorrupt` is non-empty, unreadable entries are reported
  // to it and skipped; when empty (`{}`), unreadable entries abort the scan.
  // 并发度限制每批预取的链数，页大小只计有效表，跨链列举和随后的批读不共享快照。
  CoTryTask<TableCatalogPage> list(std::string_view cursor,
                                   uint32_t limit,
                                   uint32_t concurrency,
                                   const flat::UserInfo &user,
                                   Deadline deadline,
                                   const CorruptEntryCallback &onCorrupt);

  // The stored statistics; a missing record returns kChunkNotFound, an undecodable one kDataCorruption. A journal
  // marks a table counted by the journal.
  // 维护端对缺失或损坏的统计改用扫描，其他读错则沿用同一 UUID 的旧分类，无历史时标为未知。
  CoTryTask<TableStatsRecord> readStats(Uuid table, const flat::UserInfo &user, Deadline deadline);

  // 将可选进度与存储版本分开，区分从未写入和已有内容损坏。
  struct StoredLeakSweep {
    // 缺失或解码失败时均无可续用的断点，维护端将开启新一轮。
    std::optional<TableLeakSweepRecord> record;  // nullopt: never swept, or unreadable (the etag allows replacing it).
    // 保留损坏记录的版本以便有条件修复，缺失时使用空标签创建。
    storage::ETag etag;
  };
  // 按表读取最近断点，除记录缺失和解码失败外的读取错误直接上报。
  CoTryTask<StoredLeakSweep> readLeakSweep(Uuid table, const flat::UserInfo &user, Deadline deadline);
  // CAS on `etag`; an empty one creates. Returns the new ETag; a conflict fails with the write's code.
  // 按上次版本保存整份进度，成功返回下一次写入所需的新标签。
  CoTryTask<storage::ETag> writeLeakSweep(Uuid table,
                                          const TableLeakSweepRecord &record,
                                          const storage::ETag &etag,
                                          const flat::UserInfo &user,
                                          Deadline deadline);

 private:
  // 变更回调就地修改记录，并单独告诉公共写路径是否需要提交及记录什么。
  struct RecordUpdate {
    // 为假时跳过条件写和事件追加，直接返回当前记录。
    bool changed;
    // 保存此次变动的审计详情，只有主记录写成功后才消费。
    std::string eventDetail;
  };
  // 在核对表身份后执行同步变更回调，再用读取时的版本防止覆盖并发修改。
  template <typename ChangeFn>
  CoTryTask<TableRecord> updateRecord(std::string_view name,
                                      Uuid expectedId,
                                      TableEventKind eventKind,
                                      ChangeFn &&change,
                                      const flat::UserInfo &user,
                                      Deadline deadline);
  // 两种移除入口共享身份检查，自动清理额外要求清理态并携带回收详情。
  CoTryTask<void> removeImpl(std::string_view name,
                             Uuid expectedId,
                             bool requirePurged,
                             std::string detail,
                             const flat::UserInfo &user,
                             Deadline deadline);

  // 非拥有引用，目录不负责启动、停止或切换键存储路由。
  KeyStore &store_;
  // 独立事件写入失败只告警，不回滚已经完成的目录变更。
  TableEventLog events_;
  // 删除请求按实例的保留时长下限验参，生产默认值为一小时。
  Duration minDeleteRetention_ = kMinDeleteRetention;
};

}  // namespace hf3fs::blob_kv
